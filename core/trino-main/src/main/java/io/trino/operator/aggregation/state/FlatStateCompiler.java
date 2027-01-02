/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.operator.aggregation.state;

import com.google.common.collect.ImmutableList;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.FieldDefinition;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.Statement;
import io.airlift.classfile.Variable;
import io.airlift.slice.SizeOf;
import io.trino.array.LongBigArray;
import io.trino.operator.FixedSizeRecords;
import io.trino.operator.aggregation.state.FlatStateFactory.PendingAdd;
import io.trino.operator.aggregation.state.FlatStateFactory.ViewClass;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AccumulatorState;
import io.trino.spi.function.GroupedAccumulatorState;
import io.trino.spi.function.InOut;
import io.trino.spi.function.InternalDataAccessor;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.SqlTypeExpression;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodType;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static com.google.common.base.CaseFormat.LOWER_CAMEL;
import static com.google.common.base.CaseFormat.UPPER_CAMEL;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.classfile.BytecodeExpressions.boundMethodHandle;
import static io.airlift.classfile.BytecodeExpressions.constantClass;
import static io.airlift.classfile.BytecodeExpressions.constantFalse;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantLong;
import static io.airlift.classfile.BytecodeExpressions.constantNull;
import static io.airlift.classfile.BytecodeExpressions.constantTrue;
import static io.airlift.classfile.BytecodeExpressions.defaultValue;
import static io.airlift.classfile.BytecodeExpressions.getStatic;
import static io.airlift.classfile.BytecodeExpressions.inlineIf;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.BytecodeExpressions.newInstance;
import static io.airlift.classfile.BytecodeExpressions.setStatic;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.operator.VariableWidthData.EMPTY_CHUNK;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.FLAT;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.BLOCK_BUILDER;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FLAT_RETURN;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.sql.gen.SqlTypeExpression.constantType;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static io.trino.util.Reflection.constructorMethodHandle;
import static io.trino.util.Reflection.methodHandle;
import static java.lang.constant.ConstantDescs.CD_VarHandle;
import static java.lang.invoke.MethodHandles.insertArguments;
import static java.lang.invoke.MethodType.methodType;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.lang.reflect.AccessFlag.STATIC;
import static java.util.Objects.requireNonNull;

/**
 * Generates grouped state classes that keep their fields in each
 * {@link FlatStateRows} row. The offsets of the state's wide and narrow parts in the
 * row are instance fields, so one class serves every placement of the state in any row layout;
 * field offsets within each part are constants.
 * <p>
 * This class also generates <em>views</em>: a view is the state of one row, with the row's slab and
 * the offsets of the state's wide and narrow parts in it as final fields, and every field offset
 * within a part a constant. A fused update loop creates a view per row and passes it to the
 * aggregation's input function; once the JIT inlines the function and the accessors it calls,
 * escape analysis removes the view, leaving loads and stores at constant offsets from the row. If
 * the input function has a copy that reads and writes the row without the accessors, the loop calls
 * the copy instead (see {@link RowInputFunctionCompiler}).
 * <p>
 * A state interface must have one view class that lives as long as the interface. When a class that
 * an input function called accessors of is unloaded, HotSpot drops the counts it recorded for that
 * class at those calls. A compiled function no longer records new ones, so C2 can then find the
 * calls too rare to inline into loops compiled later.
 * <p>
 * To keep the view removable, a view accessor reads and writes the slab itself rather than calling
 * a helper the JIT may not inline. {@link InOut} states, such as those of min and max, have no
 * views: on x86, C2 did not remove their views, and updating them through views was slower in every
 * shape measured. {@link ConditionallyUpdated} states have no views either, since the JIT may judge
 * their accessors too rare to inline.
 */
final class FlatStateCompiler
{
    // see FlatStateFactory.ViewClass#constructor
    private static final MethodType VIEW_CONSTRUCTOR_TYPE = methodType(AccumulatorState.class, byte[].class, int.class, int.class, int.class, GroupedAccumulatorState.class);

    private FlatStateCompiler() {}

    /**
     * Generates a flat implementation of a state interface whose getters and setters
     * map one to one onto {@code fields} in the row and the {@code long} fields named in
     * {@code rarelyNonZeroFields}, which are kept outside the row.
     *
     * @return the constructor of the class, typed {@code (FlatStateRows, int, int)GroupedAccumulatorState}
     */
    static MethodHandle generateFlatStateClass(
            Class<? extends AccumulatorState> stateInterface,
            List<FlatStateField> fields,
            List<String> rarelyNonZeroFields)
    {
        FlatStateClass flatClass = new FlatStateClass("Flat" + stateInterface.getSimpleName(), stateInterface, rarelyNonZeroFields);
        return flatClass.constructor(flatClass.define(fields));
    }

    /**
     * Generates the view class of a state interface. The getters and setters map one to one onto
     * {@code fields} in the row and the {@code long} fields named in {@code rarelyNonZeroFields},
     * which are kept outside the row.
     *
     * @return the view's constructor and pending adds, see {@link FlatStateFactory.ViewClass}
     */
    static ViewClass generateFlatStateView(
            Class<? extends AccumulatorState> stateInterface,
            List<FlatStateField> fields,
            List<String> rarelyNonZeroFields)
    {
        FlatViewClass view = new FlatViewClass("Flat" + stateInterface.getSimpleName() + "View", stateInterface, rarelyNonZeroFields);
        return view.viewClass(view.define(fields));
    }

    /**
     * Returns the name of the method of a state interface that adds to a field kept outside the row, if it has one.
     */
    static Optional<String> pendingAdder(Class<? extends AccumulatorState> stateInterface, List<String> rarelyNonZeroFields)
    {
        List<String> adders = rarelyNonZeroFields.stream()
                .filter(fieldName -> hasAdder(stateInterface, fieldName))
                .map(fieldName -> "add" + fieldName)
                .collect(toImmutableList());
        // a view has one pending sum
        checkArgument(adders.size() <= 1, "%s has more than one method that adds to a @RarelyNonZero field: %s", stateInterface.getName(), adders);
        return adders.stream().findFirst();
    }

    private static boolean hasAdder(Class<?> stateInterface, String fieldName)
    {
        return Arrays.stream(stateInterface.getMethods())
                .filter(Method::isDefault)
                .anyMatch(method -> method.getName().equals("add" + fieldName) && method.getReturnType() == void.class && Arrays.equals(method.getParameterTypes(), new Class<?>[] {long.class}));
    }

    /**
     * Generates a flat {@link InOut} for a type whose Java type is {@code long},
     * {@code double}, or {@code boolean}. The value is at {@code valueField} and the null flag
     * at {@code nullField}.
     *
     * @return the constructor of the class, typed {@code (FlatStateRows, int, int)GroupedAccumulatorState}
     */
    static MethodHandle generatePrimitiveInOutFlatStateClass(Type type, FlatStateField valueField, FlatStateField nullField)
    {
        Class<?> javaType = type.getJavaType();
        checkArgument(javaType == long.class || javaType == double.class || javaType == boolean.class, "unsupported InOut java type: %s", javaType);
        checkArgument(valueField.type() == javaType, "value field type %s does not match %s", valueField.type(), javaType);
        checkArgument(nullField.type() == boolean.class, "null field must be boolean: %s", nullField.type());

        FlatStateClass flatClass = inOutFlatStateClass(type, nullField);
        ClassDefinition definition = flatClass.definition();
        SqlTypeExpression sqlType = constantType(type);

        String valueGetterName = StateCompiler.inOutGetterName(type);
        MethodDefinition valueGetter = definition.method(valueGetterName, javaType).access(PUBLIC);
        valueGetter.body().ret(flatClass.read(valueGetter.thisVariable(), valueField));

        Parameter blockBuilder = arg("blockBuilder", BlockBuilder.class);
        MethodDefinition get = definition.method("get", void.class, blockBuilder).access(PUBLIC);
        get.body()
                .append(IfStatement.builder()
                        .condition(flatClass.read(get.thisVariable(), nullField))
                        .then(blockBuilder.invoke("appendNull", BlockBuilder.class).pop())
                        .otherwise(sqlType.writeValue(blockBuilder, flatClass.read(get.thisVariable(), valueField)))
                        .build())
                .ret();

        Parameter block = arg("block", Block.class);
        Parameter position = arg("position", int.class);
        MethodDefinition setFromBlock = definition.method("set", void.class, block, position).access(PUBLIC);
        setFromBlock.body()
                .append(IfStatement.builder()
                        .condition(block.invoke("isNull", boolean.class, position))
                        .then(setNull(flatClass, setFromBlock.thisVariable(), valueField, nullField))
                        .otherwise(setValue(flatClass, setFromBlock.thisVariable(), valueField, nullField, sqlType.getValue(block, position)))
                        .build())
                .ret();

        Parameter otherState = arg("otherState", InOut.class);
        MethodDefinition setFromState = definition.method("set", void.class, otherState).access(PUBLIC);
        setFromState.body()
                .append(IfStatement.builder()
                        .condition(otherState.invoke("isNull", boolean.class))
                        .then(setNull(flatClass, setFromState.thisVariable(), valueField, nullField))
                        .otherwise(setValue(
                                flatClass,
                                setFromState.thisVariable(),
                                valueField,
                                nullField,
                                otherState.cast(InternalDataAccessor.class).invoke(valueGetterName, javaType)))
                        .build())
                .ret();

        Class<?> stateClass = defineHiddenClass(definition.build(), InOut.class);
        return flatClass.constructor(stateClass);
    }

    /**
     * Generates a flat {@link InOut} for a type whose values have a fixed-size flat form,
     * kept in the row from {@code valueField} on, with the null flag at {@code nullField}. The
     * type's flat read and write operators copy values between the row and blocks or values.
     *
     * @return the constructor of the class, typed {@code (FlatStateRows, int, int)GroupedAccumulatorState}
     */
    static MethodHandle generateObjectInOutFlatStateClass(Type type, FlatValueOperators operators, FlatStateField valueField, FlatStateField nullField)
    {
        checkArgument(!type.isFlatVariableWidth(), "type is not fixed-width: %s", type);
        checkArgument(nullField.type() == boolean.class, "null field must be boolean: %s", nullField.type());

        FlatStateClass flatClass = inOutFlatStateClass(type, nullField);
        ClassDefinition definition = flatClass.definition();

        // for an IN_OUT argument of an operator; a value may alias the row's slab, so it
        // holds only until the next write to the state or the next rows are added
        MethodDefinition getObjectValue = definition.method("getObjectValue", Object.class).access(PUBLIC);
        getObjectValue.body().ret(inlineIf(
                flatClass.read(getObjectValue.thisVariable(), nullField),
                constantNull(Object.class),
                boundMethodHandle(operators.read()).invoke(
                        flatClass.slab(getObjectValue.thisVariable()),
                        flatClass.fieldOffset(getObjectValue.thisVariable(), valueField))));

        Parameter blockBuilder = arg("blockBuilder", BlockBuilder.class);
        MethodDefinition get = definition.method("get", void.class, blockBuilder).access(PUBLIC);
        get.body()
                .append(IfStatement.builder()
                        .condition(flatClass.read(get.thisVariable(), nullField))
                        .then(blockBuilder.invoke("appendNull", BlockBuilder.class).pop())
                        .otherwise(boundMethodHandle(operators.readToBlock()).invoke(
                                flatClass.slab(get.thisVariable()),
                                flatClass.fieldOffset(get.thisVariable(), valueField),
                                blockBuilder))
                        .build())
                .ret();

        Parameter block = arg("block", Block.class);
        Parameter position = arg("position", int.class);
        MethodDefinition setFromBlock = definition.method("set", void.class, block, position).access(PUBLIC);
        setFromBlock.body()
                .append(IfStatement.builder()
                        .condition(block.invoke("isNull", boolean.class, position))
                        .then(flatClass.write(setFromBlock.thisVariable(), nullField, constantTrue()))
                        .otherwise(CodeBlock.blockBuilder()
                                .append(flatClass.write(setFromBlock.thisVariable(), nullField, constantFalse()))
                                .append(boundMethodHandle(operators.writeFromBlock()).invoke(
                                        block,
                                        position,
                                        flatClass.slab(setFromBlock.thisVariable()),
                                        flatClass.fieldOffset(setFromBlock.thisVariable(), valueField)))
                                .build())
                        .build())
                .ret();

        Parameter otherState = arg("otherState", InOut.class);
        MethodDefinition setFromState = definition.method("set", void.class, otherState).access(PUBLIC);
        setFromState.body()
                .append(IfStatement.builder()
                        .condition(otherState.invoke("isNull", boolean.class))
                        .then(flatClass.write(setFromState.thisVariable(), nullField, constantTrue()))
                        .otherwise(CodeBlock.blockBuilder()
                                .append(flatClass.write(setFromState.thisVariable(), nullField, constantFalse()))
                                .append(boundMethodHandle(operators.write()).invoke(
                                        otherState.cast(InternalDataAccessor.class).invoke("getObjectValue", Object.class),
                                        flatClass.slab(setFromState.thisVariable()),
                                        flatClass.fieldOffset(setFromState.thisVariable(), valueField)))
                                .build())
                        .build())
                .ret();

        Class<?> stateClass = defineHiddenClass(definition.build(), InOut.class);
        return flatClass.constructor(stateClass);
    }

    /**
     * Starts a flat {@link InOut} class for {@code type}, with the null flag at {@code nullField}:
     * the class and its {@code getType} and {@code isNull} methods.
     */
    private static FlatStateClass inOutFlatStateClass(Type type, FlatStateField nullField)
    {
        FlatStateClass flatClass = new FlatStateClass("FlatInOut" + type.getJavaType().getSimpleName(), InOut.class, ImmutableList.of());
        ClassDefinition definition = flatClass.definition().addInterface(InternalDataAccessor.class);

        definition.method("getType", Type.class)
                .access(PUBLIC)
                .body()
                .ret(constantType(type).expression());

        MethodDefinition isNull = definition.method("isNull", boolean.class).access(PUBLIC);
        isNull.body().ret(flatClass.read(isNull.thisVariable(), nullField));
        return flatClass;
    }

    /**
     * The flat read and write operators of a type whose flat form is fixed-size, taking only the
     * chunk and offset of that form: the variable-width chunk and offset are bound to an empty
     * chunk, since such a value has nothing in it. {@code read} and {@code write} type the value
     * as {@code Object}.
     *
     * @param readToBlock {@code (byte[], int, BlockBuilder)void}
     * @param writeFromBlock {@code (Block, int, byte[], int)void}
     * @param read {@code (byte[], int)Object}
     * @param write {@code (Object, byte[], int)void}
     */
    record FlatValueOperators(MethodHandle readToBlock, MethodHandle writeFromBlock, MethodHandle read, MethodHandle write)
    {
        FlatValueOperators
        {
            requireNonNull(readToBlock, "readToBlock is null");
            requireNonNull(writeFromBlock, "writeFromBlock is null");
            requireNonNull(read, "read is null");
            requireNonNull(write, "write is null");
        }

        static FlatValueOperators create(TypeOperators typeOperators, Type type)
        {
            return new FlatValueOperators(
                    insertArguments(typeOperators.getReadValueOperator(type, simpleConvention(BLOCK_BUILDER, FLAT)), 2, EMPTY_CHUNK, 0),
                    insertArguments(typeOperators.getReadValueOperator(type, simpleConvention(FLAT_RETURN, BLOCK_POSITION_NOT_NULL)), 4, EMPTY_CHUNK, 0),
                    insertArguments(typeOperators.getReadValueOperator(type, simpleConvention(FAIL_ON_NULL, FLAT)), 2, EMPTY_CHUNK, 0)
                            .asType(methodType(Object.class, byte[].class, int.class)),
                    insertArguments(typeOperators.getReadValueOperator(type, simpleConvention(FLAT_RETURN, NEVER_NULL)), 3, EMPTY_CHUNK, 0)
                            .asType(methodType(void.class, Object.class, byte[].class, int.class)));
        }
    }

    private static Statement setNull(FlatStateClass flatClass, BytecodeExpression thisVariable, FlatStateField valueField, FlatStateField nullField)
    {
        return CodeBlock.blockBuilder()
                .append(flatClass.write(thisVariable, nullField, constantTrue()))
                .append(flatClass.write(thisVariable, valueField, defaultValue(valueField.type())))
                .build();
    }

    private static Statement setValue(FlatStateClass flatClass, BytecodeExpression thisVariable, FlatStateField valueField, FlatStateField nullField, BytecodeExpression value)
    {
        return CodeBlock.blockBuilder()
                .append(flatClass.write(thisVariable, nullField, constantFalse()))
                .append(flatClass.write(thisVariable, valueField, value))
                .build();
    }

    /**
     * A flat class being generated: a state class or a view. Both read and write the flat fields
     * in a row, each in its own way, and share the generation of the getters and setters of
     * those fields.
     */
    private abstract static class FlatClass
    {
        private final Class<?> stateInterface;
        private final ClassDefinition definition;

        FlatClass(String name, Class<?> stateInterface)
        {
            this.stateInterface = stateInterface;
            definition = ClassDefinition.define(makeClassDesc(name))
                    .access(PUBLIC, FINAL)
                    .addInterface(stateInterface);
        }

        ClassDefinition definition()
        {
            return definition;
        }

        /**
         * Generates the getter and setter of each of {@code fields} and defines the class.
         */
        Class<?> define(List<FlatStateField> fields)
        {
            generateFieldAccessors(fields);

            // the generated class implements the plugin-defined state interface
            return defineHiddenClass(definition.build(), stateInterface, stateInterface);
        }

        /**
         * Generates the getter and setter of each of {@code fields}, which read and write the
         * field in the row.
         */
        private void generateFieldAccessors(List<FlatStateField> fields)
        {
            for (FlatStateField field : fields) {
                String getterName = field.getterName().orElseThrow();
                String setterName = field.setterName().orElseThrow();

                MethodDefinition getter = definition.method(getterName, field.type()).access(PUBLIC);
                getter.body().ret(read(getter.thisVariable(), field));

                Parameter value = arg("value", field.type());
                MethodDefinition setter = definition.method(setterName, void.class, value).access(PUBLIC);
                setter.body()
                        .append(write(setter.thisVariable(), field, value))
                        .ret();
            }
        }

        abstract BytecodeExpression read(BytecodeExpression thisVariable, FlatStateField field);

        abstract BytecodeExpression write(BytecodeExpression thisVariable, FlatStateField field, BytecodeExpression value);
    }

    /**
     * Generates a state class, whose members are the rows and their records, the offsets of
     * the state's wide and narrow parts in a row, the row addressing constants copied from the
     * records, and the current group. A state with fields that are almost always zero also
     * keeps one array per such field outside the row, created when the field is first set to a
     * value other than zero.
     */
    private static final class FlatStateClass
            extends FlatClass
    {
        private final FieldDefinition rowsField;
        private final FieldDefinition recordsField;
        private final FieldDefinition wideOffsetField;
        private final FieldDefinition narrowOffsetField;
        private final FieldDefinition rowSizeField;
        private final FieldDefinition shiftField;
        private final FieldDefinition maskField;
        private final FieldDefinition groupIdField;

        FlatStateClass(String name, Class<?> stateInterface, List<String> rarelyNonZeroFields)
        {
            super(name, stateInterface);
            definition().addInterface(GroupedAccumulatorState.class);

            rowsField = definition().field("rows", FlatStateRows.class).access(PRIVATE, FINAL).build();
            recordsField = definition().field("records", FixedSizeRecords.class).access(PRIVATE, FINAL).build();
            wideOffsetField = definition().field("wideOffset", int.class).access(PRIVATE, FINAL).build();
            narrowOffsetField = definition().field("narrowOffset", int.class).access(PRIVATE, FINAL).build();
            rowSizeField = definition().field("rowSize", int.class).access(PRIVATE, FINAL).build();
            shiftField = definition().field("shift", int.class).access(PRIVATE, FINAL).build();
            maskField = definition().field("mask", int.class).access(PRIVATE, FINAL).build();
            groupIdField = definition().field("groupId", int.class).access(PRIVATE).build();

            FieldDefinition instanceSize = definition().field("INSTANCE_SIZE", long.class).access(PRIVATE, STATIC, FINAL).build();
            definition().classInitializer()
                    .body()
                    .append(setStatic(instanceSize, invokeStatic(SizeOf.class, "instanceSize", int.class, constantClass(definition().type())).cast(long.class)))
                    .ret();

            Parameter rows = arg("rows", FlatStateRows.class);
            Parameter wideOffset = arg("wideOffset", int.class);
            Parameter narrowOffset = arg("narrowOffset", int.class);
            MethodDefinition constructor = definition().constructor(rows, wideOffset, narrowOffset).access(PUBLIC);
            BytecodeExpression records = constructor.thisVariable().getField(recordsField);
            constructor.body()
                    .invokeSuperConstructor()
                    .append(constructor.thisVariable().setField(rowsField, rows))
                    .append(constructor.thisVariable().setField(recordsField, rows.invoke("records", FixedSizeRecords.class)))
                    .append(constructor.thisVariable().setField(wideOffsetField, wideOffset))
                    .append(constructor.thisVariable().setField(narrowOffsetField, narrowOffset))
                    .append(constructor.thisVariable().setField(rowSizeField, rows.invoke("rowSize", int.class)))
                    .append(constructor.thisVariable().setField(shiftField, records.invoke("shift", int.class)))
                    .append(constructor.thisVariable().setField(maskField, records.invoke("mask", int.class)))
                    .ret();

            // Only the group id is stored on each setGroupId; every accessor finds the slab again.
            // Caching the row's slab here would store a reference on each setGroupId of every
            // aggregate, and the GC write barrier on that store (on G1, a StoreLoad fence once the
            // state is old and the slab is in another region) costs far more than finding the
            // slab again.
            Parameter groupId = arg("groupId", int.class);
            MethodDefinition setGroupId = definition().method("setGroupId", void.class, groupId).access(PUBLIC);
            setGroupId.body()
                    .append(setGroupId.thisVariable().setField(groupIdField, groupId))
                    .ret();

            Parameter size = arg("size", int.class);
            MethodDefinition ensureCapacity = definition().method("ensureCapacity", void.class, size).access(PUBLIC);
            CodeBlock.Builder ensureCapacityBody = ensureCapacity.body().append(ensureCapacity.thisVariable().getField(rowsField).invoke("ensureCapacity", void.class, size));

            // several states can share the rows, so the hash aggregation that creates them
            // accounts for them; the arrays of fields kept outside the row belong to this state alone
            MethodDefinition getEstimatedSize = definition().method("getEstimatedSize", long.class).access(PUBLIC);
            CodeBlock.Builder getEstimatedSizeBody = getEstimatedSize.body();
            Variable estimatedSize = getEstimatedSizeBody.declare("estimatedSize", getStatic(instanceSize));

            if (!rarelyNonZeroFields.isEmpty()) {
                // the capacity seen so far, so an array created later covers every group
                FieldDefinition capacityField = definition().field("capacity", int.class).access(PRIVATE).build();
                ensureCapacityBody.append(ensureCapacity.thisVariable().setField(
                        capacityField,
                        invokeStatic(Math.class, "max", int.class, ensureCapacity.thisVariable().getField(capacityField), size)));
                for (String fieldName : rarelyNonZeroFields) {
                    FieldDefinition valuesField = definition().field(UPPER_CAMEL.to(LOWER_CAMEL, fieldName) + "Values", LongBigArray.class).access(PRIVATE).build();
                    generateRarelyNonZeroAccessors(fieldName, valuesField, capacityField);

                    BytecodeExpression values = ensureCapacity.thisVariable().getField(valuesField);
                    ensureCapacityBody.append(IfStatement.builder()
                            .condition(values.isNotNull())
                            .then(values.invoke("ensureCapacity", void.class, size.cast(long.class)))
                            .build());

                    BytecodeExpression sizedValues = getEstimatedSize.thisVariable().getField(valuesField);
                    getEstimatedSizeBody.append(IfStatement.builder()
                            .condition(sizedValues.isNotNull())
                            .then(estimatedSize.set(estimatedSize.add(sizedValues.invoke("sizeOf", long.class))))
                            .build());
                }
            }

            ensureCapacityBody.ret();
            getEstimatedSizeBody.ret(estimatedSize);
        }

        /**
         * Generates the getter and setter of a {@code long} field that is almost always zero. The
         * values live in an array created when the field is first set to a value other than zero,
         * so until then the field costs nothing per group.
         */
        private void generateRarelyNonZeroAccessors(String fieldName, FieldDefinition valuesField, FieldDefinition capacityField)
        {
            MethodDefinition getter = definition().method("get" + fieldName, long.class).access(PUBLIC);
            BytecodeExpression getterValues = getter.thisVariable().getField(valuesField);
            getter.body()
                    .append(IfStatement.builder()
                            .condition(getterValues.isNull())
                            .then(defaultValue(long.class).ret())
                            .build())
                    .ret(getterValues.invoke("get", long.class, getter.thisVariable().getField(groupIdField).cast(long.class)));

            Parameter value = arg("value", long.class);
            MethodDefinition setter = definition().method("set" + fieldName, void.class, value).access(PUBLIC);
            BytecodeExpression thisVariable = setter.thisVariable();
            BytecodeExpression values = thisVariable.getField(valuesField);
            setter.body()
                    .append(IfStatement.builder()
                            .condition(values.isNull())
                            .then(CodeBlock.blockBuilder()
                                    .append(IfStatement.builder()
                                            .condition(value.equal(defaultValue(long.class)))
                                            .then(CodeBlock.blockBuilder().ret().build())
                                            .build())
                                    // the array reference is stored once, when the array is created,
                                    // never on each setGroupId
                                    .append(thisVariable.setField(valuesField, newInstance(LongBigArray.class)))
                                    .append(values.invoke("ensureCapacity", void.class, thisVariable.getField(capacityField).cast(long.class)))
                                    .build())
                            .build())
                    .append(values.invoke("set", void.class, thisVariable.getField(groupIdField).cast(long.class), value))
                    .ret();
        }

        /**
         * Returns the constructor of the generated class, typed {@code (FlatStateRows, int, int)GroupedAccumulatorState}.
         */
        MethodHandle constructor(Class<?> stateClass)
        {
            return constructorMethodHandle(stateClass, FlatStateRows.class, int.class, int.class)
                    .asType(methodType(GroupedAccumulatorState.class, FlatStateRows.class, int.class, int.class));
        }

        @Override
        BytecodeExpression read(BytecodeExpression thisVariable, FlatStateField field)
        {
            return invokeStatic(FlatStateRows.class, "get" + accessorSuffix(field.type()), field.type(), slab(thisVariable), fieldOffset(thisVariable, field));
        }

        @Override
        BytecodeExpression write(BytecodeExpression thisVariable, FlatStateField field, BytecodeExpression value)
        {
            return invokeStatic(
                    FlatStateRows.class,
                    "set" + accessorSuffix(field.type()),
                    void.class,
                    slab(thisVariable),
                    fieldOffset(thisVariable, field),
                    value.cast(field.type()));
        }

        BytecodeExpression slab(BytecodeExpression thisVariable)
        {
            // the slabs array is read on every access, since adding rows can replace it
            return thisVariable.getField(recordsField)
                    .invoke("slabs", byte[][].class)
                    .getElement(thisVariable.getField(groupIdField).shiftRightUnsigned(thisVariable.getField(shiftField)));
        }

        BytecodeExpression fieldOffset(BytecodeExpression thisVariable, FlatStateField field)
        {
            BytecodeExpression partOffset = thisVariable.getField(groupIdField).bitwiseAnd(thisVariable.getField(maskField))
                    .multiply(thisVariable.getField(rowSizeField))
                    .add(thisVariable.getField(field.wide() ? wideOffsetField : narrowOffsetField));
            if (field.offset() == 0) {
                return partOffset;
            }
            return partOffset.add(constantInt(field.offset()));
        }

        private static String accessorSuffix(Class<?> type)
        {
            return LOWER_CAMEL.to(UPPER_CAMEL, type.getSimpleName());
        }
    }

    /**
     * Generates a view, whose members are the row's slab and the offsets of the state's wide and
     * narrow parts in it; the field offsets in each part are constants. It reads and writes a
     * field kept outside the row through the state that keeps it, its owner, moving the owner to
     * the view's group. Its adds to such a field only go to a pending sum of the view, which
     * whoever created the view passes on to the owner.
     */
    private static final class FlatViewClass
            extends FlatClass
    {
        // the fields a view adds to without the owner, see generateOwnerAccessors
        private final List<String> pendingAddFields = new ArrayList<>();

        FlatViewClass(String name, Class<?> stateInterface, List<String> rarelyNonZeroFields)
        {
            super(name, stateInterface);

            definition().superClass(FlatStateView.class);

            Parameter slab = arg("slab", byte[].class);
            Parameter wideOffset = arg("wideOffset", int.class);
            Parameter narrowOffset = arg("narrowOffset", int.class);
            Parameter groupId = arg("groupId", int.class);
            Parameter owner = arg("owner", GroupedAccumulatorState.class);
            MethodDefinition constructor = definition().constructor(slab, wideOffset, narrowOffset, groupId, owner).access(PUBLIC);
            CodeBlock.Builder constructorBody = constructor.body()
                    .invokeSuperConstructor(slab, wideOffset, narrowOffset);

            if (!rarelyNonZeroFields.isEmpty()) {
                FieldDefinition groupIdField = definition().field("groupId", int.class).access(PRIVATE, FINAL).build();
                FieldDefinition ownerField = definition().field("owner", GroupedAccumulatorState.class).access(PRIVATE, FINAL).build();
                constructorBody
                        .append(constructor.thisVariable().setField(groupIdField, groupId))
                        .append(constructor.thisVariable().setField(ownerField, owner));
                for (String fieldName : rarelyNonZeroFields) {
                    generateOwnerAccessors(stateInterface, fieldName, ownerField, groupIdField);
                }
            }
            constructorBody.ret();

            // a view is created and dropped per row, and is never accounted
            definition().method("getEstimatedSize", long.class)
                    .access(PUBLIC)
                    .body()
                    .ret(constantLong(0));
        }

        /**
         * Generates the accessors of a view's {@code long} field that is almost always zero,
         * which read and write the field of the row's group through the flat state that keeps it,
         * moving that state to the row's group. The getter and setter call only the owner, never
         * passing the view, and stay small enough to inline.
         * <p>
         * If the state declares {@code void add<Field>(long)} (see {@link RarelyNonZero}), the view
         * overrides it to add to a pending sum of its own, with no branch or call that could make the
         * view escape. The inherited default would call the view's own getter and setter when the
         * addend is not zero, and a call the JIT leaves out of line in a loop also costs the loop its
         * strip mining and range check elimination. The getter includes the pending sum, and the setter
         * replaces it, so the view's accessors agree. Whoever creates the view passes a pending sum
         * other than zero to the owner through the static {@code add<Field>ToOwner}, which takes the
         * owner and the group rather than the view (see {@link FlatStateFactory.PendingAdd}).
         */
        private void generateOwnerAccessors(Class<?> stateInterface, String fieldName, FieldDefinition ownerField, FieldDefinition groupIdField)
        {
            String adderName = "add" + fieldName;
            boolean hasAdder = hasAdder(stateInterface, fieldName);

            MethodDefinition getter = definition().method("get" + fieldName, long.class).access(PUBLIC);
            BytecodeExpression getterOwner = getter.thisVariable().getField(ownerField);
            BytecodeExpression ownerValue = getterOwner.cast(stateInterface).invoke("get" + fieldName, long.class);
            if (hasAdder) {
                ownerValue = ownerValue.add(getter.thisVariable().getField(FlatStateView.class, "pending"));
            }
            getter.body()
                    .append(getterOwner.invoke("setGroupId", void.class, getter.thisVariable().getField(groupIdField)))
                    .ret(ownerValue);

            Parameter value = arg("value", long.class);
            MethodDefinition setter = definition().method("set" + fieldName, void.class, value).access(PUBLIC);
            BytecodeExpression setterOwner = setter.thisVariable().getField(ownerField);
            CodeBlock.Builder setterBody = setter.body();
            if (hasAdder) {
                setterBody.append(setter.thisVariable().setField(FlatStateView.class, "pending", constantLong(0)));
            }
            setterBody
                    .append(setterOwner.invoke("setGroupId", void.class, setter.thisVariable().getField(groupIdField)))
                    .append(setterOwner.cast(stateInterface).invoke("set" + fieldName, void.class, value))
                    .ret();

            if (!hasAdder) {
                return;
            }
            pendingAddFields.add(fieldName);

            Parameter owner = arg("owner", GroupedAccumulatorState.class);
            Parameter ownerGroupId = arg("groupId", int.class);
            Parameter ownerAddend = arg("addend", long.class);
            definition().method(adderName + "ToOwner", void.class, owner, ownerGroupId, ownerAddend)
                    .access(PUBLIC, STATIC)
                    .body()
                    .append(owner.invoke("setGroupId", void.class, ownerGroupId))
                    .append(owner.cast(stateInterface).invoke(adderName, void.class, ownerAddend))
                    .ret();

            Parameter addend = arg("addend", long.class);
            MethodDefinition adder = definition().method(adderName, void.class, addend).access(PUBLIC);
            BytecodeExpression pending = adder.thisVariable().getField(FlatStateView.class, "pending");
            adder.body()
                    .append(adder.thisVariable().setField(FlatStateView.class, "pending", pending.add(addend)))
                    .ret();

            MethodDefinition pendingGetter = definition().method("pending" + fieldName, long.class).access(PUBLIC);
            pendingGetter.body().ret(pendingGetter.thisVariable().getField(FlatStateView.class, "pending"));
        }

        /**
         * Returns the constructor and pending adds of {@code definedClass}, the class defined from
         * this view's definition.
         */
        ViewClass viewClass(Class<?> definedClass)
        {
            return new ViewClass(
                    constructor(definedClass),
                    pendingAddFields.stream()
                            .map(fieldName -> new PendingAdd(
                                    methodHandle(definedClass, "pending" + fieldName).asType(methodType(long.class, AccumulatorState.class)),
                                    methodHandle(definedClass, "add" + fieldName + "ToOwner", GroupedAccumulatorState.class, int.class, long.class)))
                            .collect(toImmutableList()));
        }

        /**
         * Returns the constructor of the generated class, typed {@link #VIEW_CONSTRUCTOR_TYPE}.
         */
        private MethodHandle constructor(Class<?> stateClass)
        {
            return constructorMethodHandle(stateClass, byte[].class, int.class, int.class, int.class, GroupedAccumulatorState.class).asType(VIEW_CONSTRUCTOR_TYPE);
        }

        @Override
        BytecodeExpression read(BytecodeExpression thisVariable, FlatStateField field)
        {
            return readSlab(slab(thisVariable), fieldOffset(thisVariable, field), field.type());
        }

        @Override
        BytecodeExpression write(BytecodeExpression thisVariable, FlatStateField field, BytecodeExpression value)
        {
            return writeSlab(slab(thisVariable), fieldOffset(thisVariable, field), field.type(), value.cast(field.type()));
        }

        // The same accesses as FlatStateRows's accessors, through its handles, so nothing below a
        // view's accessor waits on a call profile before the JIT inlines it.
        private static BytecodeExpression readSlab(BytecodeExpression slab, BytecodeExpression offset, Class<?> type)
        {
            if (type == byte.class) {
                return slab.getElement(offset);
            }
            if (type == boolean.class) {
                return slab.getElement(offset).cast(int.class).notEqual(constantInt(0));
            }
            return varHandle(type).invokeVirtual(
                    CD_VarHandle,
                    "get",
                    methodType(type, byte[].class, int.class).describeConstable().orElseThrow(),
                    slab,
                    offset);
        }

        private static BytecodeExpression writeSlab(BytecodeExpression slab, BytecodeExpression offset, Class<?> type, BytecodeExpression value)
        {
            if (type == byte.class) {
                return slab.setElement(offset, value);
            }
            if (type == boolean.class) {
                return slab.setElement(offset, inlineIf(value, constantInt(1), constantInt(0)).cast(byte.class));
            }
            return varHandle(type).invokeVirtual(
                    CD_VarHandle,
                    "set",
                    methodType(void.class, byte[].class, int.class, type).describeConstable().orElseThrow(),
                    slab,
                    offset,
                    value);
        }

        private static BytecodeExpression varHandle(Class<?> type)
        {
            if (type == long.class) {
                return getStatic(FlatStateRows.class, "LONG_HANDLE");
            }
            if (type == double.class) {
                return getStatic(FlatStateRows.class, "DOUBLE_HANDLE");
            }
            if (type == int.class) {
                return getStatic(FlatStateRows.class, "INT_HANDLE");
            }
            throw new IllegalArgumentException("no byte array view of " + type);
        }

        private BytecodeExpression slab(BytecodeExpression thisVariable)
        {
            return thisVariable.getField(FlatStateView.class, "slab");
        }

        private BytecodeExpression fieldOffset(BytecodeExpression thisVariable, FlatStateField field)
        {
            BytecodeExpression partOffset = thisVariable.getField(FlatStateView.class, field.wide() ? "wideOffset" : "narrowOffset");
            if (field.offset() == 0) {
                return partOffset;
            }
            return partOffset.add(constantInt(field.offset()));
        }
    }
}
