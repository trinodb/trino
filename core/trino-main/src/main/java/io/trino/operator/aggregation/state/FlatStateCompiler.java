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
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AccumulatorState;
import io.trino.spi.function.GroupedAccumulatorState;
import io.trino.spi.function.InOut;
import io.trino.spi.function.InternalDataAccessor;
import io.trino.spi.type.Type;
import io.trino.sql.gen.SqlTypeExpression;

import java.lang.invoke.MethodHandle;
import java.util.List;

import static com.google.common.base.CaseFormat.LOWER_CAMEL;
import static com.google.common.base.CaseFormat.UPPER_CAMEL;
import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.classfile.BytecodeExpressions.constantClass;
import static io.airlift.classfile.BytecodeExpressions.constantFalse;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantTrue;
import static io.airlift.classfile.BytecodeExpressions.defaultValue;
import static io.airlift.classfile.BytecodeExpressions.getStatic;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.BytecodeExpressions.newInstance;
import static io.airlift.classfile.BytecodeExpressions.setStatic;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.sql.gen.SqlTypeExpression.constantType;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static io.trino.util.Reflection.constructorMethodHandle;
import static java.lang.invoke.MethodType.methodType;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.lang.reflect.AccessFlag.STATIC;

/**
 * Generates grouped state classes that keep their fields in each
 * {@link FlatStateRows} row. The offsets of the state's wide and narrow parts in the
 * row are instance fields, so one class serves every placement of the state in any row layout;
 * field offsets within each part are constants.
 */
final class FlatStateCompiler
{
    private FlatStateCompiler() {}

    /**
     * Generates a flat implementation of a state interface whose getters and setters
     * map one to one onto {@code fields} in the row and the {@code long} fields named in
     * {@code rarelyNonZeroFields}, which are kept outside the row.
     *
     * @return the constructor of the class, typed {@code (FlatStateRows, int, int)GroupedAccumulatorState}
     */
    static MethodHandle generateFlatStateClass(Class<? extends AccumulatorState> stateInterface, List<FlatStateField> fields, List<String> rarelyNonZeroFields)
    {
        FlatStateClass flatClass = new FlatStateClass("Flat" + stateInterface.getSimpleName(), stateInterface, rarelyNonZeroFields);
        ClassDefinition definition = flatClass.definition();
        for (FlatStateField field : fields) {
            String getterName = field.getterName().orElseThrow();
            String setterName = field.setterName().orElseThrow();

            MethodDefinition getter = definition.method(getterName, field.type()).access(PUBLIC);
            getter.body().ret(flatClass.read(getter.thisVariable(), field));

            Parameter value = arg("value", field.type());
            MethodDefinition setter = definition.method(setterName, void.class, value).access(PUBLIC);
            setter.body()
                    .append(flatClass.write(setter.thisVariable(), field, value))
                    .ret();
        }

        // the state class implements the plugin-defined state interface
        Class<?> stateClass = defineHiddenClass(definition.build(), stateInterface, stateInterface);
        return constructor(stateClass);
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

        FlatStateClass flatClass = new FlatStateClass("FlatInOut" + javaType.getSimpleName(), InOut.class, ImmutableList.of());
        ClassDefinition definition = flatClass.definition().addInterface(InternalDataAccessor.class);
        SqlTypeExpression sqlType = constantType(type);

        definition.method("getType", Type.class)
                .access(PUBLIC)
                .body()
                .ret(sqlType.expression());

        MethodDefinition isNull = definition.method("isNull", boolean.class).access(PUBLIC);
        isNull.body().ret(flatClass.read(isNull.thisVariable(), nullField));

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
        return constructor(stateClass);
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

    private static MethodHandle constructor(Class<?> stateClass)
    {
        return constructorMethodHandle(stateClass, FlatStateRows.class, int.class, int.class)
                .asType(methodType(GroupedAccumulatorState.class, FlatStateRows.class, int.class, int.class));
    }

    /**
     * The members every flat state class shares: the rows and their records, the offsets of
     * the state's wide and narrow parts in a row, the row addressing constants copied from the
     * records, and the current group. A state with fields that are almost always zero also
     * keeps one array per such field outside the row, created when the field is first set to a
     * value other than zero.
     */
    private static final class FlatStateClass
    {
        private final ClassDefinition definition;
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
            definition = ClassDefinition.define(makeClassDesc(name))
                    .access(PUBLIC, FINAL)
                    .addInterface(stateInterface)
                    .addInterface(GroupedAccumulatorState.class);

            rowsField = definition.field("rows", FlatStateRows.class).access(PRIVATE, FINAL).build();
            recordsField = definition.field("records", FixedSizeRecords.class).access(PRIVATE, FINAL).build();
            wideOffsetField = definition.field("wideOffset", int.class).access(PRIVATE, FINAL).build();
            narrowOffsetField = definition.field("narrowOffset", int.class).access(PRIVATE, FINAL).build();
            rowSizeField = definition.field("rowSize", int.class).access(PRIVATE, FINAL).build();
            shiftField = definition.field("shift", int.class).access(PRIVATE, FINAL).build();
            maskField = definition.field("mask", int.class).access(PRIVATE, FINAL).build();
            groupIdField = definition.field("groupId", int.class).access(PRIVATE).build();

            FieldDefinition instanceSize = definition.field("INSTANCE_SIZE", long.class).access(PRIVATE, STATIC, FINAL).build();
            definition.classInitializer()
                    .body()
                    .append(setStatic(instanceSize, invokeStatic(SizeOf.class, "instanceSize", int.class, constantClass(definition.type())).cast(long.class)))
                    .ret();

            Parameter rows = arg("rows", FlatStateRows.class);
            Parameter wideOffset = arg("wideOffset", int.class);
            Parameter narrowOffset = arg("narrowOffset", int.class);
            MethodDefinition constructor = definition.constructor(rows, wideOffset, narrowOffset).access(PUBLIC);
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
            MethodDefinition setGroupId = definition.method("setGroupId", void.class, groupId).access(PUBLIC);
            setGroupId.body()
                    .append(setGroupId.thisVariable().setField(groupIdField, groupId))
                    .ret();

            Parameter size = arg("size", int.class);
            MethodDefinition ensureCapacity = definition.method("ensureCapacity", void.class, size).access(PUBLIC);
            CodeBlock.Builder ensureCapacityBody = ensureCapacity.body().append(ensureCapacity.thisVariable().getField(rowsField).invoke("ensureCapacity", void.class, size));

            // the rows are shared by several states, so the hash aggregation that creates them
            // accounts for them; the arrays of fields kept outside the row belong to this state alone
            MethodDefinition getEstimatedSize = definition.method("getEstimatedSize", long.class).access(PUBLIC);
            CodeBlock.Builder getEstimatedSizeBody = getEstimatedSize.body();
            Variable estimatedSize = getEstimatedSizeBody.declare("estimatedSize", getStatic(instanceSize));

            if (!rarelyNonZeroFields.isEmpty()) {
                // the capacity seen so far, so an array created later covers every group
                FieldDefinition capacityField = definition.field("capacity", int.class).access(PRIVATE).build();
                ensureCapacityBody.append(ensureCapacity.thisVariable().setField(
                        capacityField,
                        invokeStatic(Math.class, "max", int.class, ensureCapacity.thisVariable().getField(capacityField), size)));
                for (String fieldName : rarelyNonZeroFields) {
                    FieldDefinition valuesField = definition.field(UPPER_CAMEL.to(LOWER_CAMEL, fieldName) + "Values", LongBigArray.class).access(PRIVATE).build();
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
            MethodDefinition getter = definition.method("get" + fieldName, long.class).access(PUBLIC);
            BytecodeExpression getterValues = getter.thisVariable().getField(valuesField);
            getter.body()
                    .append(IfStatement.builder()
                            .condition(getterValues.isNull())
                            .then(defaultValue(long.class).ret())
                            .build())
                    .ret(getterValues.invoke("get", long.class, getter.thisVariable().getField(groupIdField).cast(long.class)));

            Parameter value = arg("value", long.class);
            MethodDefinition setter = definition.method("set" + fieldName, void.class, value).access(PUBLIC);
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

        ClassDefinition definition()
        {
            return definition;
        }

        BytecodeExpression read(BytecodeExpression thisVariable, FlatStateField field)
        {
            return invokeStatic(FlatStateRows.class, "get" + accessorSuffix(field.type()), field.type(), slab(thisVariable), fieldOffset(thisVariable, field));
        }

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

        // the slabs array is read on every access, since adding rows can replace it
        private BytecodeExpression slab(BytecodeExpression thisVariable)
        {
            return thisVariable.getField(recordsField)
                    .invoke("slabs", byte[][].class)
                    .getElement(thisVariable.getField(groupIdField).shiftRightUnsigned(thisVariable.getField(shiftField)));
        }

        private BytecodeExpression fieldOffset(BytecodeExpression thisVariable, FlatStateField field)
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
}
