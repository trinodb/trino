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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Ordering;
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
import io.airlift.slice.Slice;
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.array.BlockBigArray;
import io.trino.array.BooleanBigArray;
import io.trino.array.ByteBigArray;
import io.trino.array.CompactableBigArray;
import io.trino.array.DoubleBigArray;
import io.trino.array.IntBigArray;
import io.trino.array.LongBigArray;
import io.trino.array.ObjectBigArray;
import io.trino.array.SliceBigArray;
import io.trino.array.SqlMapBigArray;
import io.trino.array.SqlRowBigArray;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.aggregation.state.FlatAggregationStateLayout.StatePlacement;
import io.trino.operator.aggregation.state.FlatStateCompiler.FlatValueOperators;
import io.trino.operator.aggregation.state.FlatStateFactory.ViewClass;
import io.trino.operator.aggregation.state.FlatStateField.UnplacedField;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.RowValueBuilder;
import io.trino.spi.block.SqlMap;
import io.trino.spi.block.SqlRow;
import io.trino.spi.function.AccumulatorState;
import io.trino.spi.function.AccumulatorStateFactory;
import io.trino.spi.function.AccumulatorStateMetadata;
import io.trino.spi.function.AccumulatorStateSerializer;
import io.trino.spi.function.GroupedAccumulatorState;
import io.trino.spi.function.InOut;
import io.trino.spi.function.InternalDataAccessor;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TrinoNumber;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.SqlTypeExpression;
import io.trino.type.TypeOperatorsCache;

import java.lang.annotation.Annotation;
import java.lang.constant.MethodTypeDesc;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodType;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;

import static com.google.common.base.CaseFormat.LOWER_CAMEL;
import static com.google.common.base.CaseFormat.UPPER_CAMEL;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.classfile.BytecodeExpressions.constantBoolean;
import static io.airlift.classfile.BytecodeExpressions.constantClass;
import static io.airlift.classfile.BytecodeExpressions.constantFalse;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantLong;
import static io.airlift.classfile.BytecodeExpressions.constantNull;
import static io.airlift.classfile.BytecodeExpressions.constantNumber;
import static io.airlift.classfile.BytecodeExpressions.constantString;
import static io.airlift.classfile.BytecodeExpressions.constantTrue;
import static io.airlift.classfile.BytecodeExpressions.defaultValue;
import static io.airlift.classfile.BytecodeExpressions.getStatic;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.BytecodeExpressions.newInstance;
import static io.airlift.classfile.BytecodeExpressions.setStatic;
import static io.airlift.classfile.CodeBlock.blockBuilder;
import static io.airlift.classfile.DescriptorUtils.methodType;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.operator.FixedSizeRecords.MAX_SLAB_BYTES;
import static io.trino.operator.aggregation.state.FlatStateCompiler.generateFlatStateClass;
import static io.trino.operator.aggregation.state.FlatStateCompiler.generateFlatStateView;
import static io.trino.operator.aggregation.state.FlatStateCompiler.generateObjectInOutFlatStateClass;
import static io.trino.operator.aggregation.state.FlatStateCompiler.generatePrimitiveInOutFlatStateClass;
import static io.trino.spi.StandardErrorCode.FUNCTION_NOT_FOUND;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.sql.gen.ExpressionCompilerUtils.castIfNeeded;
import static io.trino.sql.gen.LambdaMetafactoryGenerator.generateMetafactory;
import static io.trino.sql.gen.SqlTypeExpression.constantType;
import static io.trino.type.UnknownType.UNKNOWN;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.isClassDumpEnabled;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static io.trino.util.Reflection.constructorMethodHandle;
import static java.lang.Math.ceilDiv;
import static java.lang.String.format;
import static java.lang.constant.ConstantDescs.CD_void;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.lang.reflect.AccessFlag.STATIC;
import static java.util.Collections.nCopies;
import static java.util.Objects.requireNonNull;

public final class StateCompiler
{
    // Flat operators resolve from the type's own declaration, so this instance behaves like the
    // engine's, and declaring them as a dependency would fail for plugin types without them.
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators(new TypeOperatorsCache());

    // Many aggregations share a state class, and the factory and serializer generated for it have no state of their own
    private static final ClassValue<AccumulatorStateSerializer<?>> STATE_SERIALIZERS = new ClassValue<>()
    {
        @Override
        protected AccumulatorStateSerializer<?> computeValue(Class<?> type)
        {
            return generateStateSerializer(type.asSubclass(AccumulatorState.class), ImmutableMap.of());
        }
    };
    private static final ClassValue<AccumulatorStateFactory<?>> STATE_FACTORIES = new ClassValue<>()
    {
        @Override
        protected AccumulatorStateFactory<?> computeValue(Class<?> type)
        {
            return generateStateFactory(type.asSubclass(AccumulatorState.class), ImmutableMap.of());
        }
    };

    private StateCompiler() {}

    private static boolean isCompactable(Class<?> bigArrayType)
    {
        return CompactableBigArray.class.isAssignableFrom(bigArrayType);
    }

    private static Class<?> getBigArrayType(Class<?> type)
    {
        if (type.equals(long.class)) {
            return LongBigArray.class;
        }
        if (type.equals(byte.class)) {
            return ByteBigArray.class;
        }
        if (type.equals(double.class)) {
            return DoubleBigArray.class;
        }
        if (type.equals(boolean.class)) {
            return BooleanBigArray.class;
        }
        if (type.equals(int.class)) {
            return IntBigArray.class;
        }
        if (type.equals(Slice.class)) {
            return SliceBigArray.class;
        }
        if (type.equals(Block.class)) {
            return BlockBigArray.class;
        }
        if (type.equals(SqlMap.class)) {
            return SqlMapBigArray.class;
        }
        if (type.equals(SqlRow.class)) {
            return SqlRowBigArray.class;
        }
        return ObjectBigArray.class;
    }

    private static Class<?> bigArrayElementType(Class<?> bigArrayType)
    {
        if (bigArrayType.equals(LongBigArray.class)) {
            return long.class;
        }
        if (bigArrayType.equals(ByteBigArray.class)) {
            return byte.class;
        }
        if (bigArrayType.equals(DoubleBigArray.class)) {
            return double.class;
        }
        if (bigArrayType.equals(BooleanBigArray.class)) {
            return boolean.class;
        }
        if (bigArrayType.equals(IntBigArray.class)) {
            return int.class;
        }
        if (bigArrayType.equals(SliceBigArray.class)) {
            return Slice.class;
        }
        if (bigArrayType.equals(BlockBigArray.class)) {
            return Block.class;
        }
        if (bigArrayType.equals(SqlMapBigArray.class)) {
            return SqlMap.class;
        }
        if (bigArrayType.equals(SqlRowBigArray.class)) {
            return SqlRow.class;
        }
        if (bigArrayType.equals(ObjectBigArray.class)) {
            return Object.class;
        }
        throw new IllegalArgumentException("Unsupported bigArrayType: " + bigArrayType.getName());
    }

    public static <T extends AccumulatorState> AccumulatorStateSerializer<T> generateStateSerializer(Class<T> clazz)
    {
        //noinspection unchecked
        return (AccumulatorStateSerializer<T>) STATE_SERIALIZERS.get(clazz);
    }

    /**
     * Checks that a factory can be generated for the state, without generating it.
     */
    public static void checkStateClass(Class<? extends AccumulatorState> clazz)
    {
        enumerateFields(clazz, ImmutableMap.of());
    }

    /**
     * Returns the serialized type of a state that does not declare a serializer, without generating the serializer.
     */
    public static Type getGeneratedSerializedType(Class<? extends AccumulatorState> clazz)
    {
        return getSerializedType(enumerateFields(clazz, ImmutableMap.of()));
    }

    @VisibleForTesting
    static <T extends AccumulatorState> AccumulatorStateSerializer<T> generateStateSerializer(Class<T> clazz, Map<String, Type> fieldTypes)
    {
        AccumulatorStateMetadata metadata = getMetadataAnnotation(clazz);
        if (metadata != null && metadata.stateSerializerClass() != AccumulatorStateSerializer.class) {
            try {
                //noinspection unchecked
                return (AccumulatorStateSerializer<T>) metadata.stateSerializerClass().getConstructor().newInstance();
            }
            catch (InstantiationException | IllegalAccessException | NoSuchMethodException | InvocationTargetException e) {
                throw new RuntimeException(e);
            }
        }

        ClassDefinition definition = ClassDefinition.define(makeClassDesc(clazz.getSimpleName() + "Serializer"))
                .access(PUBLIC, FINAL)
                .addInterface(AccumulatorStateSerializer.class);
        definition.defaultConstructor().access(PUBLIC);

        List<StateField> fields = enumerateFields(clazz, fieldTypes);
        generateGetSerializedType(definition, fields);
        generateSerialize(definition, clazz, fields);
        generateDeserialize(definition, clazz, fields);

        // the serializer may reference the plugin-defined state interface by name
        Class<?> serializerClass = defineHiddenClass(definition.build(), AccumulatorStateSerializer.class, clazz);
        try {
            //noinspection unchecked
            return (AccumulatorStateSerializer<T>) serializerClass.getConstructor().newInstance();
        }
        catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }

    private static void generateGetSerializedType(ClassDefinition definition, List<StateField> fields)
    {
        Type type = getSerializedType(fields);
        CodeBlock.Builder body = definition.method("getSerializedType", Type.class)
                .access(PUBLIC)
                .body();
        if (isClassDumpEnabled()) {
            body.comment("return " + type.getTypeDescriptor());
        }
        body.ret(constantType(type).expression());
    }

    private static Type getSerializedType(List<StateField> fields)
    {
        if (fields.size() > 1) {
            List<Type> types = fields.stream().map(StateField::getSqlType).collect(toImmutableList());
            return RowType.anonymous(types);
        }
        if (fields.size() == 1) {
            return getOnlyElement(fields).getSqlType();
        }
        return UNKNOWN;
    }

    public static <T> AccumulatorStateMetadata getMetadataAnnotation(Class<T> clazz)
    {
        AccumulatorStateMetadata metadata = clazz.getAnnotation(AccumulatorStateMetadata.class);
        if (metadata != null) {
            return metadata;
        }
        // If the annotation wasn't found, then search the super classes
        for (Class<?> superInterface : clazz.getInterfaces()) {
            metadata = superInterface.getAnnotation(AccumulatorStateMetadata.class);
            if (metadata != null) {
                return metadata;
            }
        }

        return null;
    }

    private static <T extends AccumulatorState> void generateDeserialize(ClassDefinition definition, Class<T> clazz, List<StateField> fields)
    {
        Parameter block = arg("block", Block.class);
        Parameter index = arg("index", int.class);
        Parameter state = arg("state", AccumulatorState.class);
        MethodDefinition method = definition.method("deserialize", void.class, block, index, state).access(PUBLIC);
        CodeBlock.Builder deserializerBody = method.body();
        if (fields.size() == 1) {
            StateField field = getOnlyElement(fields);
            Method setter = getSetter(clazz, field);
            SqlTypeExpression sqlType = constantType(field.getSqlType());
            if (!field.isPrimitiveType()) {
                deserializerBody.append(IfStatement.builder()
                        .condition(block.invoke("isNull", boolean.class, index))
                        .then(state.cast(setter.getDeclaringClass()).invoke(setter, constantNull(field.getType())))
                        .otherwise(state.cast(setter.getDeclaringClass()).invoke(setter, castIfNeeded(sqlType.getValue(block, index), field.getType())))
                        .build());
            }
            else {
                // For primitive type, we need to cast here because we serialize byte fields with TINYINT/INTEGER (whose java type is long).
                deserializerBody.append(
                        state.cast(setter.getDeclaringClass()).invoke(
                                setter,
                                castIfNeeded(sqlType.getValue(block, index), field.getType())));
            }
        }
        else if (fields.size() > 1) {
            Variable row = deserializerBody.declare("row", constantType(getSerializedType(fields)).getValue(block, index));
            Variable rawIndex = deserializerBody.declare("rawIndex", row.invoke("getRawIndex", int.class));

            for (int position = 0; position < fields.size(); position++) {
                StateField field = fields.get(position);
                Method setter = getSetter(clazz, field);
                SqlTypeExpression sqlType = constantType(field.getSqlType());
                CodeBlock.Builder fieldBody = blockBuilder();
                Variable fieldBlock = fieldBody.declare("fieldBlock", row.invoke("getRawFieldBlock", Block.class, constantInt(position)));
                if (!field.isPrimitiveType()) {
                    fieldBody.append(IfStatement.builder()
                            .condition(fieldBlock.invoke("isNull", boolean.class, rawIndex))
                            .then(state.cast(setter.getDeclaringClass()).invoke(setter, constantNull(field.getType())))
                            .otherwise(state.cast(setter.getDeclaringClass()).invoke(setter, castIfNeeded(sqlType.getValue(fieldBlock, rawIndex), field.getType())))
                            .build());
                }
                else {
                    // For primitive type, we need to cast here because we serialize byte fields with TINYINT/INTEGER (whose java type is long).
                    fieldBody.append(
                            state.cast(setter.getDeclaringClass()).invoke(
                                    setter,
                                    castIfNeeded(sqlType.getValue(fieldBlock, rawIndex), field.getType())));
                }
                deserializerBody.append(fieldBody.build());
            }
        }
        deserializerBody.ret();
    }

    private static <T> void generateSerialize(ClassDefinition definition, Class<T> clazz, List<StateField> fields)
    {
        Parameter state = arg("state", AccumulatorState.class);
        Parameter out = arg("out", BlockBuilder.class);
        MethodDefinition method = definition.method("serialize", void.class, state, out).access(PUBLIC);
        CodeBlock.Builder serializerBody = method.body();

        if (fields.isEmpty()) {
            serializerBody.append(out.invoke("appendNull", BlockBuilder.class).pop());
        }
        else if (fields.size() == 1) {
            StateField field = getOnlyElement(fields);
            Method getter = getGetter(clazz, field);
            SqlTypeExpression sqlType = constantType(field.getSqlType());
            Variable fieldValue = serializerBody.declare("value", state.cast(getter.getDeclaringClass()).invoke(getter));
            if (!field.isPrimitiveType()) {
                serializerBody.append(IfStatement.builder()
                        .condition(fieldValue.isNull())
                        .then(out.invoke("appendNull", BlockBuilder.class).pop())
                        .otherwise(sqlType.writeValue(out, fieldValue))
                        .build());
            }
            else {
                serializerBody.append(sqlType.writeValue(out, fieldValue));
            }
        }
        else {
            MethodDefinition serializeToRow = generateSerializeToRow(definition, clazz, fields);
            BytecodeExpression rowEntryBuilder = generateMetafactory(definition.type(), RowValueBuilder.class, serializeToRow, ImmutableList.of(state));
            serializerBody.append(out.cast(RowBlockBuilder.class).invoke("buildEntry", void.class, rowEntryBuilder));
        }
        serializerBody.ret();
    }

    private static MethodDefinition generateSerializeToRow(
            ClassDefinition definition,
            Class<?> clazz,
            List<StateField> fields)
    {
        Parameter state = arg("state", AccumulatorState.class);
        Parameter fieldBuilders = arg("fieldBuilders", List.class);
        MethodDefinition method = definition.method("serialize", void.class, state, fieldBuilders).access(PRIVATE, STATIC);
        CodeBlock.Builder body = method.body();

        for (int i = 0; i < fields.size(); i++) {
            StateField field = fields.get(i);
            Method getter = getGetter(clazz, field);
            SqlTypeExpression sqlType = constantType(field.getSqlType());
            CodeBlock.Builder fieldBody = blockBuilder();
            Variable fieldValue = fieldBody.declare("fieldValue", state.cast(getter.getDeclaringClass()).invoke(getter));
            Variable fieldBuilder = fieldBody.declare("fieldBuilder", fieldBuilders.invoke("get", Object.class, constantInt(i)).cast(BlockBuilder.class));

            if (!field.isPrimitiveType()) {
                fieldBody.append(IfStatement.builder()
                        .condition(fieldValue.isNull())
                        .then(fieldBuilder.invoke("appendNull", BlockBuilder.class).pop())
                        .otherwise(sqlType.writeValue(fieldBuilder, fieldValue))
                        .build());
            }
            else {
                fieldBody.append(sqlType.writeValue(fieldBuilder, fieldValue));
            }
            body.append(fieldBody.build());
        }
        body.ret();
        return method;
    }

    private static Method getSetter(Class<?> clazz, StateField field)
    {
        try {
            return clazz.getMethod(field.getSetterName(), field.getType());
        }
        catch (NoSuchMethodException e) {
            throw new RuntimeException(e);
        }
    }

    private static Method getGetter(Class<?> clazz, StateField field)
    {
        try {
            return clazz.getMethod(field.getGetterName());
        }
        catch (NoSuchMethodException e) {
            throw new RuntimeException(e);
        }
    }

    public static AccumulatorStateFactory<InOut> generateInOutStateFactory(Type type)
    {
        Class<? extends InOut> singleStateClass = defineHiddenClass(generateInOutSingleStateClass(type).build(), InOut.class);
        Class<? extends InOut> groupedStateClass = defineHiddenClass(generateInOutGroupedStateClass(type).build(), InOut.class);

        AccumulatorStateFactory<InOut> factory = generateStateFactory(singleStateClass, groupedStateClass);

        Class<?> javaType = type.getJavaType();
        if (javaType != long.class && javaType != double.class && javaType != boolean.class) {
            return objectInOutFlatStateFactory(type, factory);
        }
        // layOut's sort is stable, so the value stays ahead of the null flag even when both are one byte
        List<FlatStateField> flatFields = FlatStateField.layOut(ImmutableList.of(
                new UnplacedField(Optional.empty(), Optional.empty(), javaType, null),
                new UnplacedField(Optional.empty(), Optional.empty(), boolean.class, true)));
        return new FlatStateFactory<>(factory, flatFields, Suppliers.memoize(() -> generatePrimitiveInOutFlatStateClass(type, flatFields.get(0), flatFields.get(1))), Optional.empty());
    }

    /**
     * Lets an {@link InOut} over object values live in a flat row when the type has a fixed-size
     * flat form, by keeping that form in the row.
     */
    private static AccumulatorStateFactory<InOut> objectInOutFlatStateFactory(Type type, AccumulatorStateFactory<InOut> factory)
    {
        // a flat form that is empty or larger than a slab cannot be kept in a row, and a row value
        // read from its flat form is rebuilt on every access, which costs more than the flat row saves
        if (type.isFlatVariableWidth() || type.getFlatFixedSize() <= 0 || type.getFlatFixedSize() > MAX_SLAB_BYTES || type instanceof RowType) {
            return factory;
        }
        // a plugin type may declare a fixed-size flat form without flat read and write operators
        FlatValueOperators operators;
        try {
            operators = FlatValueOperators.create(TYPE_OPERATORS, type);
        }
        catch (TrinoException e) {
            if (!e.getErrorCode().equals(FUNCTION_NOT_FOUND.toErrorCode())) {
                throw e;
            }
            return factory;
        }
        // the flat value takes whole 8-byte fields, which layOut's stable sort keeps in order and
        // contiguous, so the value runs from the first field on
        int valueFieldCount = ceilDiv(type.getFlatFixedSize(), Long.BYTES);
        ImmutableList.Builder<UnplacedField> fields = ImmutableList.builder();
        fields.addAll(nCopies(valueFieldCount, new UnplacedField(Optional.empty(), Optional.empty(), long.class, null)));
        fields.add(new UnplacedField(Optional.empty(), Optional.empty(), boolean.class, true));
        List<FlatStateField> flatFields = FlatStateField.layOut(fields.build());
        return new FlatStateFactory<>(
                factory,
                flatFields,
                Suppliers.memoize(() -> generateObjectInOutFlatStateClass(type, operators, flatFields.get(0), flatFields.get(valueFieldCount))),
                Optional.empty());
    }

    private static ClassDefinition generateInOutSingleStateClass(Type type)
    {
        ClassDefinition definition = ClassDefinition.define(makeClassDesc("SingleInOut"))
                .access(PUBLIC, FINAL)
                .addInterface(InOut.class)
                .addInterface(InternalDataAccessor.class);

        estimatedSize(definition);

        // Generate constructor
        MethodDefinition constructor = definition.constructor().access(PUBLIC);
        constructor.body().invokeSuperConstructor();

        // Generate fields
        FieldDefinition valueField = definition.field("value", inOutGetterReturnType(type)).access(PRIVATE).build();
        Function<Variable, BytecodeExpression> valueGetter = thisVariable -> thisVariable.getField(valueField);

        Optional<FieldDefinition> nullField;
        Function<Variable, BytecodeExpression> nullGetter;
        if (type.getJavaType().isPrimitive()) {
            FieldDefinition valueIsNullField = definition.field("valueIsNull", boolean.class).access(PRIVATE).build();
            nullField = Optional.of(valueIsNullField);
            constructor.body().append(constructor.thisVariable().setField(valueIsNullField, constantTrue()));
            nullGetter = thisVariable -> thisVariable.getField(valueIsNullField);
        }
        else {
            nullField = Optional.empty();
            nullGetter = thisVariable -> valueGetter.apply(thisVariable).isNull();
        }

        constructor.body().ret();

        inOutSingleCopy(definition, valueField, nullField);

        Function<Variable, Statement> setNullGenerator = thisVariable -> {
            CodeBlock.Builder body = blockBuilder();
            nullField.ifPresent(field -> body.append(thisVariable.setField(field, constantTrue())));
            body.append(thisVariable.setField(valueField, defaultValue(valueField.type())));
            return body.build();
        };

        BiFunction<Variable, BytecodeExpression, Statement> setValueGenerator = (thisVariable, value) -> {
            CodeBlock.Builder body = blockBuilder();
            nullField.ifPresent(field -> body.append(thisVariable.setField(field, constantFalse())));
            body.append(thisVariable.setField(valueField, value));
            return body.build();
        };

        generateInOutMethods(type, definition, valueGetter, nullGetter, setNullGenerator, setValueGenerator);
        return definition;
    }

    private static ClassDefinition generateInOutGroupedStateClass(Type type)
    {
        Class<?> bigArrayType = getBigArrayType(type.getJavaType());
        boolean compactable = isCompactable(bigArrayType);
        ClassDefinition definition = ClassDefinition.define(makeClassDesc("GroupedInOut"))
                .access(PUBLIC, FINAL)
                .addInterface(InOut.class)
                .addInterface(compactable ? CompactableGroupedState.class : GroupedAccumulatorState.class)
                .addInterface(InternalDataAccessor.class);

        MethodDefinition constructor = definition.constructor().access(PUBLIC);
        constructor.body().invokeSuperConstructor();

        ImmutableList.Builder<FieldDefinition> fieldDefinitions = ImmutableList.builder();
        FieldDefinition groupIdField = definition.field("groupId", int.class).access(PRIVATE).build();
        Class<?> valueElementType = bigArrayElementType(bigArrayType);
        FieldDefinition valueField = definition.field("value", bigArrayType).access(PRIVATE, FINAL).build();
        fieldDefinitions.add(valueField);
        constructor.body().append(constructor.thisVariable().setField(valueField, newInstance(bigArrayType)));
        Function<Variable, BytecodeExpression> valueGetter = thisVariable -> thisVariable.getField(valueField).invoke(
                "get",
                methodType(valueElementType, long.class),
                thisVariable.getField(groupIdField).cast(long.class));

        Optional<FieldDefinition> nullField;
        Function<Variable, BytecodeExpression> nullGetter;
        if (type.getJavaType().isPrimitive()) {
            FieldDefinition valueIsNullDefinition = definition.field("valueIsNull", BooleanBigArray.class).access(PRIVATE, FINAL).build();
            nullField = Optional.of(valueIsNullDefinition);
            fieldDefinitions.add(valueIsNullDefinition);
            constructor.body().append(constructor.thisVariable().setField(valueIsNullDefinition, newInstance(BooleanBigArray.class, constantTrue())));
            nullGetter = thisVariable -> thisVariable.getField(valueIsNullDefinition).invoke("get", boolean.class, thisVariable.getField(groupIdField).cast(long.class));
        }
        else {
            nullField = Optional.empty();
            nullGetter = thisVariable -> valueGetter.apply(thisVariable).isNull();
        }

        constructor.body().ret();

        // Generate getEstimatedSize
        estimatedSize(definition, fieldDefinitions.build());
        if (compactable) {
            generateCompactIfNecessary(definition, ImmutableList.of(valueField));
        }

        inOutGroupedSetGroupId(definition, groupIdField);
        inOutGroupedEnsureCapacity(definition, valueField, nullField);
        inOutGroupedCopy(definition, valueField, nullField);

        Function<Variable, Statement> setNullGenerator = thisVariable -> {
            CodeBlock.Builder body = blockBuilder();
            nullField.ifPresent(field -> body.append(thisVariable.getField(field).invoke("set", void.class, thisVariable.getField(groupIdField).cast(long.class), constantTrue())));
            body.append(thisVariable.getField(valueField).invoke(
                    "set",
                    methodType(void.class, long.class, valueElementType),
                    thisVariable.getField(groupIdField).cast(long.class),
                    defaultValue(valueElementType)));
            return body.build();
        };
        BiFunction<Variable, BytecodeExpression, Statement> setValueGenerator = (thisVariable, value) -> {
            CodeBlock.Builder body = blockBuilder();
            nullField.ifPresent(field -> body.append(thisVariable.getField(field).invoke("set", void.class, thisVariable.getField(groupIdField).cast(long.class), constantFalse())));
            body.append(thisVariable.getField(valueField).invoke(
                    "set",
                    methodType(void.class, long.class, valueElementType),
                    thisVariable.getField(groupIdField).cast(long.class),
                    castIfNeeded(value, valueElementType)));
            return body.build();
        };

        generateInOutMethods(type, definition, valueGetter, nullGetter, setNullGenerator, setValueGenerator);

        return definition;
    }

    private static void generateInOutMethods(
            Type type,
            ClassDefinition definition,
            Function<Variable, BytecodeExpression> valueGetter,
            Function<Variable, BytecodeExpression> nullGetter,
            Function<Variable, Statement> setNullGenerator,
            BiFunction<Variable, BytecodeExpression, Statement> setValueGenerator)
    {
        SqlTypeExpression sqlType = constantType(type);

        generateInOutGetType(definition, sqlType);
        generateInOutIsNull(definition, nullGetter);
        generateInOutGetBlockBuilder(definition, sqlType, valueGetter);
        generateInOutSetBlockPosition(definition, sqlType, setNullGenerator, setValueGenerator);
        generateInOutSetInOut(definition, type, setNullGenerator, setValueGenerator);
        generateInOutGetValue(definition, type, valueGetter);
    }

    private static void estimatedSize(ClassDefinition definition)
    {
        FieldDefinition instanceSize = generateInstanceSize(definition);

        // Add getter for class size
        definition.method("getEstimatedSize", long.class)
                .access(PUBLIC)
                .body()
                .ret(getStatic(instanceSize));
    }

    private static void estimatedSize(ClassDefinition definition, List<FieldDefinition> fieldDefinitions)
    {
        FieldDefinition instanceSize = generateInstanceSize(definition);

        MethodDefinition getEstimatedSize = definition.method("getEstimatedSize", long.class).access(PUBLIC);
        CodeBlock.Builder body = getEstimatedSize.body();
        Variable size = body.declare("size", getStatic(instanceSize));

        // add field to size
        for (FieldDefinition field : fieldDefinitions) {
            body.append(size.set(size.add(getEstimatedSize.thisVariable().getField(field).invoke("sizeOf", long.class))));
        }

        // return size
        body.ret(size);
    }

    private static void generateCompactIfNecessary(ClassDefinition definition, List<FieldDefinition> fieldDefinitions)
    {
        Parameter memoryContext = arg("memoryContext", LocalMemoryContext.class);
        MethodDefinition method = definition.method("compactIfNecessary", void.class, memoryContext).access(PUBLIC);
        CodeBlock.Builder body = method.body();
        for (FieldDefinition field : fieldDefinitions) {
            body.append(invokeStatic(
                    StateCompiler.class,
                    "reserveAndCompact",
                    methodType(void.class, CompactableBigArray.class, LocalMemoryContext.class),
                    method.thisVariable().getField(field),
                    memoryContext));
        }
        body.ret();
    }

    @UsedByGeneratedCode
    public static void reserveAndCompact(CompactableBigArray<?> array, LocalMemoryContext memoryContext)
    {
        long bytes = array.requiredCompactionMemory();
        if (bytes == 0 || !memoryContext.trySetBytes(bytes)) {
            return;
        }

        try {
            array.compact();
        }
        finally {
            memoryContext.setBytes(0);
        }
    }

    private static void inOutSingleCopy(ClassDefinition definition, FieldDefinition valueField, Optional<FieldDefinition> nullField)
    {
        MethodDefinition copy = definition.method("copy", AccumulatorState.class).access(PUBLIC);
        Variable thisVariable = copy.thisVariable();
        CodeBlock.Builder body = copy.body();

        Variable copyVariable = body.declare("copy", newInstance(definition.type(), MethodTypeDesc.of(CD_void)));
        body.append(copyVariable.setField(valueField, thisVariable.getField(valueField)));
        nullField.ifPresent(field -> body.append(copyVariable.setField(field, thisVariable.getField(field))));
        body.ret(copyVariable);
    }

    private static void inOutGroupedSetGroupId(ClassDefinition definition, FieldDefinition groupIdField)
    {
        Parameter groupIdArg = arg("groupId", int.class);
        MethodDefinition method = definition.method("setGroupId", void.class, groupIdArg).access(PUBLIC);
        method.body()
                .append(method.thisVariable().setField(groupIdField, groupIdArg))
                .ret();
    }

    private static void inOutGroupedEnsureCapacity(ClassDefinition definition, FieldDefinition valueField, Optional<FieldDefinition> nullField)
    {
        Parameter size = arg("size", int.class);
        MethodDefinition method = definition.method("ensureCapacity", void.class, size).access(PUBLIC);
        Variable thisVariable = method.thisVariable();
        CodeBlock.Builder body = method.body();

        body.append(thisVariable.getField(valueField).invoke("ensureCapacity", void.class, size.cast(long.class)));
        nullField.ifPresent(field -> body.append(thisVariable.getField(field).invoke("ensureCapacity", void.class, size.cast(long.class))));
        body.ret();
    }

    private static void inOutGroupedCopy(ClassDefinition definition, FieldDefinition valueField, Optional<FieldDefinition> nullField)
    {
        MethodDefinition copy = definition.method("copy", AccumulatorState.class).access(PUBLIC);
        Variable thisVariable = copy.thisVariable();
        CodeBlock.Builder body = copy.body();

        Variable copyVariable = body.declare("copy", newInstance(definition.type(), MethodTypeDesc.of(CD_void)));
        copyBigArray(body, thisVariable, copyVariable, valueField);
        nullField.ifPresent(field -> copyBigArray(body, thisVariable, copyVariable, field));
        body.ret(copyVariable);
    }

    private static void copyBigArray(CodeBlock.Builder body, Variable source, Variable destination, FieldDefinition bigArrayField)
    {
        body.append(destination.getField(bigArrayField).invoke("ensureCapacity", void.class, source.getField(bigArrayField).invoke("getCapacity", long.class)));
        body.append(source.getField(bigArrayField).invoke(
                "copyTo",
                void.class,
                constantLong(0),
                destination.getField(bigArrayField),
                constantLong(0),
                source.getField(bigArrayField).invoke("getCapacity", long.class)));
    }

    private static void generateInOutGetType(ClassDefinition definition, SqlTypeExpression sqlType)
    {
        definition.method("getType", Type.class)
                .access(PUBLIC)
                .body()
                .ret(sqlType.expression());
    }

    private static void generateInOutIsNull(ClassDefinition definition, Function<Variable, BytecodeExpression> nullGetter)
    {
        MethodDefinition isNullMethod = definition.method("isNull", boolean.class).access(PUBLIC);
        isNullMethod.body().ret(nullGetter.apply(isNullMethod.thisVariable()));
    }

    private static void generateInOutGetBlockBuilder(ClassDefinition definition, SqlTypeExpression sqlType, Function<Variable, BytecodeExpression> valueGetter)
    {
        Parameter blockBuilderArg = arg("blockBuilder", BlockBuilder.class);
        MethodDefinition getBlockBuilderMethod = definition.method("get", void.class, blockBuilderArg).access(PUBLIC);
        Variable thisVariable = getBlockBuilderMethod.thisVariable();
        CodeBlock.Builder body = getBlockBuilderMethod.body();

        body.append(IfStatement.builder()
                .condition(thisVariable.invoke("isNull", boolean.class))
                .then(blockBuilderArg.invoke("appendNull", BlockBuilder.class).pop())
                .otherwise(sqlType.writeValue(blockBuilderArg, valueGetter.apply(thisVariable)))
                .build());
        body.ret();
    }

    private static void generateInOutSetBlockPosition(
            ClassDefinition definition,
            SqlTypeExpression sqlType,
            Function<Variable, Statement> setNullGenerator,
            BiFunction<Variable, BytecodeExpression, Statement> setValueGenerator)
    {
        Parameter blockArg = arg("block", Block.class);
        Parameter positionArg = arg("position", int.class);
        MethodDefinition setBlockBuilderMethod = definition.method("set", void.class, blockArg, positionArg).access(PUBLIC);
        Variable thisVariable = setBlockBuilderMethod.thisVariable();
        CodeBlock.Builder body = setBlockBuilderMethod.body();

        body.append(IfStatement.builder()
                .condition(blockArg.invoke("isNull", boolean.class, positionArg))
                .then(setNullGenerator.apply(thisVariable))
                .otherwise(setValueGenerator.apply(thisVariable, sqlType.getValue(blockArg, positionArg)))
                .build());
        body.ret();
    }

    private static void generateInOutSetInOut(
            ClassDefinition definition,
            Type type,
            Function<Variable, Statement> setNullGenerator,
            BiFunction<Variable, BytecodeExpression, Statement> setValueGenerator)
    {
        Parameter otherState = arg("otherState", InOut.class);
        MethodDefinition setter = definition.method("set", void.class, otherState).access(PUBLIC);
        Variable thisVariable = setter.thisVariable();
        CodeBlock.Builder body = setter.body();

        body.append(IfStatement.builder()
                .condition(otherState.invoke("isNull", boolean.class))
                .then(setNullGenerator.apply(thisVariable))
                .otherwise(setValueGenerator.apply(thisVariable, otherState.cast(InternalDataAccessor.class).invoke(inOutGetterName(type), inOutGetterReturnType(type))))
                .build());
        body.ret();
    }

    private static void generateInOutGetValue(ClassDefinition definition, Type type, Function<Variable, BytecodeExpression> valueGetter)
    {
        Class<?> returnType = inOutGetterReturnType(type);
        MethodDefinition getter = definition.method(inOutGetterName(type), returnType).access(PUBLIC);
        getter.body().ret(castIfNeeded(valueGetter.apply(getter.thisVariable()), returnType));
    }

    private static Class<?> inOutGetterReturnType(Type type)
    {
        Class<?> javaType = type.getJavaType();
        if (javaType.equals(boolean.class)) {
            return boolean.class;
        }
        if (javaType.equals(long.class)) {
            return long.class;
        }
        if (javaType.equals(double.class)) {
            return double.class;
        }
        return Object.class;
    }

    static String inOutGetterName(Type type)
    {
        Class<?> javaType = type.getJavaType();
        if (javaType.equals(boolean.class)) {
            return "getBooleanValue";
        }
        if (javaType.equals(long.class)) {
            return "getLongValue";
        }
        if (javaType.equals(double.class)) {
            return "getDoubleValue";
        }
        return "getObjectValue";
    }

    public static <T extends AccumulatorState> AccumulatorStateFactory<T> generateStateFactory(Class<T> clazz)
    {
        //noinspection unchecked
        return (AccumulatorStateFactory<T>) STATE_FACTORIES.get(clazz);
    }

    @VisibleForTesting
    static <T extends AccumulatorState> AccumulatorStateFactory<T> generateStateFactory(Class<T> clazz, Map<String, Type> fieldTypes)
    {
        AccumulatorStateMetadata metadata = getMetadataAnnotation(clazz);
        if (metadata != null && metadata.stateFactoryClass() != AccumulatorStateFactory.class) {
            AccumulatorStateFactory<T> factory;
            try {
                //noinspection unchecked
                factory = (AccumulatorStateFactory<T>) metadata.stateFactoryClass().getConstructor().newInstance();
            }
            catch (InstantiationException | IllegalAccessException | NoSuchMethodException | InvocationTargetException e) {
                throw new RuntimeException(e);
            }
            return withFlatStates(clazz, factory.getClass()).apply(factory);
        }

        Class<? extends T> singleStateClass = generateSingleStateClass(clazz, fieldTypes);
        Class<? extends T> groupedStateClass = generateGroupedStateClass(clazz, fieldTypes);

        AccumulatorStateFactory<T> factory = generateStateFactory(singleStateClass, groupedStateClass);

        List<StateField> fields = enumerateFields(clazz, fieldTypes);
        if (!fields.stream().allMatch(StateCompiler::isFlatField) || updatesInDefaultMethod(clazz)) {
            return factory;
        }
        return flatStateFactories(clazz).apply(factory);
    }

    /**
     * Returns a function that leaves the factories of a state factory class unchanged, or, for a
     * {@link FlattenableStateFactory}, wraps each so its states can also live in a flat row. Every
     * factory of the state interface shares one flat class, generated on first use.
     */
    public static <T extends AccumulatorState> Function<AccumulatorStateFactory<T>, AccumulatorStateFactory<T>> withFlatStates(Class<T> clazz, Class<?> factoryClass)
    {
        if (!FlattenableStateFactory.class.isAssignableFrom(factoryClass)) {
            return Function.identity();
        }
        for (StateField field : enumerateFields(clazz, ImmutableMap.of())) {
            checkArgument(isFlatField(field), "%s field %s is not fixed-width: %s", clazz.getName(), field.getName(), field.getType());
        }
        return flatStateFactories(clazz);
    }

    private static boolean isFlatField(StateField field)
    {
        return FlatStateField.isFixedWidthType(field.getType());
    }

    private static <T extends AccumulatorState> Function<AccumulatorStateFactory<T>, AccumulatorStateFactory<T>> flatStateFactories(Class<T> clazz)
    {
        FlatStateDefinition definition = FlatStateDefinition.BY_STATE_INTERFACE.get(clazz);
        Optional<Function<StatePlacement, ViewClass>> viewGenerator;
        if (clazz.isAnnotationPresent(ConditionallyUpdated.class)) {
            viewGenerator = Optional.empty();
        }
        else {
            viewGenerator = Optional.of(definition.viewGenerator());
        }
        return factory -> new FlatStateFactory<>(factory, definition.fields(), definition.constructor(), viewGenerator);
    }

    private static FlatStateDefinition flatStateDefinition(Class<? extends AccumulatorState> clazz)
    {
        List<StateField> fields = enumerateFields(clazz, ImmutableMap.of());
        List<FlatStateField> flatFields = FlatStateField.layOut(fields.stream()
                .filter(field -> !field.isRarelyNonZero())
                .map(field -> new UnplacedField(Optional.of(field.getGetterName()), Optional.of(field.getSetterName()), field.getType(), field.initialValue))
                .collect(toImmutableList()));
        // a field that is almost always zero stays out of the row, so the row is no wider than the per-field state
        List<String> rarelyNonZeroFields = fields.stream()
                .filter(StateField::isRarelyNonZero)
                .map(StateField::getName)
                .collect(toImmutableList());
        return new FlatStateDefinition(
                flatFields,
                Suppliers.memoize(() -> generateFlatStateClass(clazz, flatFields, rarelyNonZeroFields)),
                placement -> generateFlatStateView(clazz, flatFields, rarelyNonZeroFields, placement));
    }

    /**
     * Returns whether a state interface has a default method that takes values, such as the update of a variance.
     * Every class of the state shares that method, and once two classes reach it, the JIT compiles it on its own,
     * which can leave it too big to inline into the loop that adds input. Fused, the view of the row then escapes,
     * and every position allocates one. Flat state makes such a refusal more likely, because the flat class compiles
     * larger and each placement in a fused loop has its own view class, so such a state is kept per field. The update
     * can still be refused with per-field state, as it could before flat state. A default method that takes only
     * another state, such as {@code set} or {@code merge}, serves the combine function, not the input.
     */
    private static boolean updatesInDefaultMethod(Class<? extends AccumulatorState> stateInterface)
    {
        return Arrays.stream(stateInterface.getMethods())
                .filter(Method::isDefault)
                .anyMatch(method -> Arrays.stream(method.getParameterTypes()).anyMatch(type -> !AccumulatorState.class.isAssignableFrom(type)));
    }

    /**
     * The flat fields of a state interface, the constructor of its flat class, and the generator of
     * its views, shared by every factory of the interface.
     */
    private record FlatStateDefinition(List<FlatStateField> fields, Supplier<MethodHandle> constructor, Function<StatePlacement, ViewClass> viewGenerator)
    {
        // Every aggregation over a state interface shares one flat class, so aggregations do not
        // multiply the classes the interface's default methods see. The flat fields depend only on
        // the interface, and a ClassValue, unlike a static map, does not pin the class loader of a
        // plugin's interface.
        private static final ClassValue<FlatStateDefinition> BY_STATE_INTERFACE = new ClassValue<>()
        {
            @Override
            protected FlatStateDefinition computeValue(Class<?> type)
            {
                return flatStateDefinition(type.asSubclass(AccumulatorState.class));
            }
        };

        private FlatStateDefinition
        {
            fields = ImmutableList.copyOf(requireNonNull(fields, "fields is null"));
            requireNonNull(constructor, "constructor is null");
            requireNonNull(viewGenerator, "viewGenerator is null");
        }
    }

    private static <T extends AccumulatorState> AccumulatorStateFactory<T> generateStateFactory(
            Class<? extends T> singleStateClass,
            Class<? extends T> groupedStateClass)
    {
        return new GeneratedStateFactory<>(stateConstructor(singleStateClass), stateConstructor(groupedStateClass));
    }

    /**
     * Creates states of generated classes, which are hidden, so they cannot be instantiated by name.
     */
    private record GeneratedStateFactory<T extends AccumulatorState>(MethodHandle singleConstructor, MethodHandle groupedConstructor)
            implements AccumulatorStateFactory<T>
    {
        private GeneratedStateFactory
        {
            requireNonNull(singleConstructor, "singleConstructor is null");
            requireNonNull(groupedConstructor, "groupedConstructor is null");
        }

        @Override
        public T createSingleState()
        {
            return create(singleConstructor);
        }

        @Override
        public T createGroupedState()
        {
            return create(groupedConstructor);
        }

        @SuppressWarnings("unchecked")
        private static <T extends AccumulatorState> T create(MethodHandle constructor)
        {
            try {
                return (T) (AccumulatorState) constructor.invokeExact();
            }
            catch (Throwable t) {
                throwIfUnchecked(t);
                throw new RuntimeException(t);
            }
        }
    }

    private static MethodHandle stateConstructor(Class<? extends AccumulatorState> stateClass)
    {
        return constructorMethodHandle(stateClass).asType(MethodType.methodType(AccumulatorState.class));
    }

    private static <T> Class<? extends T> generateSingleStateClass(Class<T> clazz, Map<String, Type> fieldTypes)
    {
        ClassDefinition definition = ClassDefinition.define(makeClassDesc("Single" + clazz.getSimpleName()))
                .access(PUBLIC, FINAL)
                .addInterface(clazz);

        FieldDefinition instanceSize = generateInstanceSize(definition);

        // Add getter for class size
        definition.method("getEstimatedSize", long.class)
                .access(PUBLIC)
                .body()
                .ret(getStatic(instanceSize));

        // Generate constructor
        MethodDefinition constructor = definition.constructor().access(PUBLIC);
        constructor.body().invokeSuperConstructor();

        // Generate fields
        List<StateField> fields = enumerateFields(clazz, fieldTypes);
        List<FieldDefinition> fieldDefinitions = new ArrayList<>();
        for (StateField field : fields) {
            fieldDefinitions.add(generateField(definition, constructor, field));
        }

        constructor.body().ret();

        generateCopy(definition, fields, fieldDefinitions);

        // the state class implements the plugin-defined state interface
        return defineHiddenClass(definition.build(), clazz, clazz);
    }

    private static void generateCopy(ClassDefinition definition, List<StateField> fields, List<FieldDefinition> fieldDefinitions)
    {
        MethodDefinition copy = definition.method("copy", AccumulatorState.class).access(PUBLIC);
        Variable thisVariable = copy.thisVariable();
        CodeBlock.Builder body = copy.body();

        List<BytecodeExpression> fieldCopyExpressions = new ArrayList<>();
        for (int i = 0; i < fields.size(); i++) {
            Optional<BytecodeExpression> fieldCopy = copyField(thisVariable, fieldDefinitions.get(i), fields.get(i).getType());
            if (fieldCopy.isEmpty()) {
                body.throwObject(newInstance(
                        UnsupportedOperationException.class,
                        constantString(format("copy not supported for %s (cannot copy field of type %s)", definition.type().displayName(), fields.get(i).getType()))));

                return;
            }

            fieldCopyExpressions.add(fieldCopy.get());
        }

        Variable instanceCopy = body.declare("instanceCopy", newInstance(definition.type(), MethodTypeDesc.of(CD_void)));

        for (int i = 0; i < fieldDefinitions.size(); i++) {
            FieldDefinition fieldDefinition = fieldDefinitions.get(i);
            if (fields.get(i).isPrimitiveType()) {
                body.append(instanceCopy.setField(fieldDefinition, fieldCopyExpressions.get(i)));
            }
            else {
                body.append(IfStatement.builder()
                        .description("if field value is null")
                        .condition(thisVariable.getField(fieldDefinition).isNull())
                        .then(instanceCopy.setField(fieldDefinition, thisVariable.getField(fieldDefinition)))
                        .otherwise(instanceCopy.setField(fieldDefinition, fieldCopyExpressions.get(i)))
                        .build());
            }
        }
        body.ret(instanceCopy);
    }

    private static Optional<BytecodeExpression> copyField(Variable thisVariable, FieldDefinition fieldDefinition, Class<?> type)
    {
        if (type == long.class || type == double.class || type == boolean.class || type == byte.class || type == int.class) {
            return Optional.of(thisVariable.getField(fieldDefinition));
        }

        if (type == Block.class) {
            return Optional.of(thisVariable.getField(fieldDefinition).invoke("copyRegion", Block.class, constantInt(0), thisVariable.getField(fieldDefinition).invoke("getPositionCount", int.class)));
        }

        return Optional.empty();
    }

    private static FieldDefinition generateInstanceSize(ClassDefinition definition)
    {
        // Store instance size in static field
        FieldDefinition instanceSize = definition.field("INSTANCE_SIZE", long.class).access(PRIVATE, STATIC, FINAL).build();
        definition.classInitializer()
                .body()
                .append(setStatic(instanceSize, invokeStatic(SizeOf.class, "instanceSize", int.class, constantClass(definition.type())).cast(long.class)))
                .ret();
        return instanceSize;
    }

    private static <T> Class<? extends T> generateGroupedStateClass(Class<T> clazz, Map<String, Type> fieldTypes)
    {
        List<StateField> fields = enumerateFields(clazz, fieldTypes);
        boolean compactable = fields.stream().anyMatch(field -> isCompactable(getBigArrayType(field.getType())));
        ClassDefinition definition = ClassDefinition.define(makeClassDesc("Grouped" + clazz.getSimpleName()))
                .access(PUBLIC, FINAL)
                .superClass(AbstractGroupedAccumulatorState.class);
        if (compactable) {
            definition.addInterface(CompactableGroupedState.class);
        }
        definition.addInterface(clazz);

        // Create constructor
        MethodDefinition constructor = definition.constructor().access(PUBLIC);
        constructor.body().invokeSuperConstructor();

        // Create ensureCapacity
        Parameter size = arg("size", int.class);
        MethodDefinition ensureCapacity = definition.method("ensureCapacity", void.class, size).access(PUBLIC);

        // Generate fields, constructor, and ensureCapacity
        List<FieldDefinition> fieldDefinitions = new ArrayList<>();
        List<FieldDefinition> compactableFields = new ArrayList<>();
        for (StateField field : fields) {
            FieldDefinition fieldDefinition = generateGroupedField(definition, constructor, ensureCapacity, size, field);
            fieldDefinitions.add(fieldDefinition);
            if (isCompactable(getBigArrayType(field.getType()))) {
                compactableFields.add(fieldDefinition);
            }
        }

        constructor.body().ret();
        ensureCapacity.body().ret();

        // Generate getEstimatedSize
        estimatedSize(definition, fieldDefinitions);
        if (compactable) {
            generateCompactIfNecessary(definition, compactableFields);
        }

        // the state class implements the plugin-defined state interface
        return defineHiddenClass(definition.build(), clazz, clazz);
    }

    private static FieldDefinition generateField(ClassDefinition definition, MethodDefinition constructor, StateField stateField)
    {
        FieldDefinition field = definition.field(UPPER_CAMEL.to(LOWER_CAMEL, stateField.getName()) + "Value", stateField.getType())
                .access(PRIVATE)
                .build();

        // Generate getter
        MethodDefinition getter = definition.method(stateField.getGetterName(), stateField.getType()).access(PUBLIC);
        getter.body().ret(getter.thisVariable().getField(field));

        // Generate setter
        Parameter value = arg("value", stateField.getType());
        MethodDefinition setter = definition.method(stateField.getSetterName(), void.class, value).access(PUBLIC);
        setter.body()
                .append(setter.thisVariable().setField(field, value))
                .ret();

        if (stateField.hasInitialValue()) {
            constructor.body()
                    .append(constructor.thisVariable().setField(field, stateField.initialValueExpression()));
        }

        return field;
    }

    private static FieldDefinition generateGroupedField(ClassDefinition definition, MethodDefinition constructor, MethodDefinition ensureCapacity, Parameter size, StateField stateField)
    {
        Class<?> bigArrayType = getBigArrayType(stateField.getType());
        Class<?> elementType = bigArrayElementType(bigArrayType);
        FieldDefinition field = definition.field(UPPER_CAMEL.to(LOWER_CAMEL, stateField.getName()) + "Values", bigArrayType)
                .access(PRIVATE, FINAL)
                .build();

        // Generate getter
        MethodDefinition getter = definition.method(stateField.getGetterName(), stateField.getType()).access(PUBLIC);
        getter.body().ret(castIfNeeded(
                getter.thisVariable().getField(field).invoke(
                        "get",
                        methodType(elementType, long.class),
                        getter.thisVariable().invoke("getGroupId", int.class).cast(long.class)),
                stateField.getType()));

        // Generate setter
        Parameter value = arg("value", stateField.getType());
        MethodDefinition setter = definition.method(stateField.getSetterName(), void.class, value).access(PUBLIC);
        setter.body()
                .append(setter.thisVariable().getField(field).invoke(
                        "set",
                        methodType(void.class, long.class, elementType),
                        setter.thisVariable().invoke("getGroupId", int.class).cast(long.class),
                        castIfNeeded(value, elementType)))
                .ret();

        ensureCapacity.body()
                .append(ensureCapacity.thisVariable().getField(field).invoke("ensureCapacity", void.class, size.cast(long.class)));

        // Initialize field in constructor; use no-arg constructor when there is no explicit initial value
        // so plugin-type ObjectBigArray fields do not resolve plugin types via reflective constructor matching
        BytecodeExpression bigArray = stateField.hasInitialValue()
                ? newInstance(bigArrayType, stateField.initialValueExpression())
                : newInstance(bigArrayType);
        constructor.body()
                .append(constructor.thisVariable().setField(field, bigArray));

        return field;
    }

    /**
     * Enumerates all the fields in this state interface.
     *
     * @param clazz a subclass of AccumulatorState
     * @param fieldTypes a map of field name and Type
     * @return list of state fields. Ordering is guaranteed to be stable, and have all primitive fields at the beginning.
     */
    private static List<StateField> enumerateFields(Class<?> clazz, Map<String, Type> fieldTypes)
    {
        ImmutableList.Builder<StateField> builder = ImmutableList.builder();
        for (Method method : clazz.getMethods()) {
            // ignore default methods
            if (method.isDefault() || method.getName().equals("getEstimatedSize")) {
                continue;
            }
            if (method.getName().startsWith("get")) {
                Class<?> type = method.getReturnType();
                String name = method.getName().substring(3);
                builder.add(new StateField(name, type, getInitialValue(method), isRarelyNonZero(method), method.getName(), Optional.ofNullable(fieldTypes.get(name))));
            }
            if (method.getName().startsWith("is")) {
                Class<?> type = method.getReturnType();
                checkArgument(type == boolean.class, "Only boolean is support for 'is' methods");
                String name = method.getName().substring(2);
                builder.add(new StateField(name, type, getInitialValue(method), isRarelyNonZero(method), method.getName(), Optional.of(BOOLEAN)));
            }
        }

        // We need this ordering because the serializer and deserializer are on different machines, and so the ordering of fields must be stable
        // NOTE min_max_by depends on this exact ordering, so any changes here will break it
        // TODO remove this when transition from state classes to multiple intermediates is complete
        Ordering<StateField> ordering = new Ordering<>()
        {
            @Override
            public int compare(StateField left, StateField right)
            {
                return left.getName().compareTo(right.getName());
            }
        };
        List<StateField> fields = ordering.sortedCopy(builder.build());
        checkInterface(clazz, fields);

        return fields;
    }

    private static Object getInitialValue(Method method)
    {
        Object value = null;

        for (Annotation annotation : method.getAnnotations()) {
            if (annotation instanceof InitialLongValue initialValue) {
                checkArgument(value == null, "%s has multiple initialValue annotations", method.getName());
                checkArgument(method.getReturnType() == long.class, "%s does not return a long, but is annotated with @InitialLongValue", method.getName());
                value = initialValue.value();
            }
            else if (annotation instanceof InitialDoubleValue initialValue) {
                checkArgument(value == null, "%s has multiple initialValue annotations", method.getName());
                checkArgument(method.getReturnType() == double.class, "%s does not return a double, but is annotated with @InitialDoubleValue", method.getName());
                value = initialValue.value();
            }
            else if (annotation instanceof InitialBooleanValue initialValue) {
                checkArgument(value == null, "%s has multiple initialValue annotations", method.getName());
                checkArgument(method.getReturnType() == boolean.class, "%s does not return a boolean, but is annotated with @InitialBooleanValue", method.getName());
                value = initialValue.value();
            }
        }

        return value;
    }

    private static boolean isRarelyNonZero(Method method)
    {
        if (!method.isAnnotationPresent(RarelyNonZero.class)) {
            return false;
        }
        checkArgument(method.getReturnType() == long.class, "%s does not return a long, but is annotated with @RarelyNonZero", method.getName());
        checkArgument(getInitialValue(method) == null, "%s is annotated with @RarelyNonZero, so it cannot have an initial value", method.getName());
        return true;
    }

    private static void checkInterface(Class<?> clazz, List<StateField> fields)
    {
        checkArgument(clazz.isInterface(), "%s is not an interface", clazz.getName());
        Set<String> setters = new HashSet<>();
        Set<String> getters = new HashSet<>();
        Set<String> isGetters = new HashSet<>();

        Map<String, Class<?>> fieldTypes = new HashMap<>();
        for (StateField field : fields) {
            fieldTypes.put(field.getName(), field.getType());
        }

        for (Method method : clazz.getMethods()) {
            // ignore static and default methods
            if (Modifier.isStatic(method.getModifiers()) || method.isDefault()) {
                continue;
            }

            if (method.getName().equals("copy")) {
                checkArgument(method.getParameterTypes().length == 0, "copy may not have parameters");
                continue;
            }

            if (method.getName().equals("getEstimatedSize")) {
                checkArgument(method.getReturnType().equals(long.class), "getEstimatedSize must return long");
                checkArgument(method.getParameterTypes().length == 0, "getEstimatedSize may not have parameters");
                continue;
            }

            if (method.getName().startsWith("get")) {
                String name = method.getName().substring(3);
                checkArgument(fieldTypes.get(name).equals(method.getReturnType()),
                        "Expected %s to return type %s, but found %s",
                        method.getName(),
                        fieldTypes.get(name),
                        method.getReturnType());
                checkArgument(method.getParameterTypes().length == 0, "Expected %s to have zero parameters", method.getName());
                getters.add(name);
            }
            else if (method.getName().startsWith("is")) {
                String name = method.getName().substring(2);
                checkArgument(fieldTypes.get(name) == boolean.class,
                        "Expected %s to have type boolean, but found %s",
                        name,
                        fieldTypes.get(name));
                checkArgument(method.getParameterTypes().length == 0, "Expected %s to have zero parameters", method.getName());
                checkArgument(method.getReturnType() == boolean.class, "Expected %s to return boolean", method.getName());
                isGetters.add(name);
            }
            else if (method.getName().startsWith("set")) {
                String name = method.getName().substring(3);
                checkArgument(method.getParameterTypes().length == 1, "Expected setter to have one parameter");
                checkArgument(fieldTypes.get(name).equals(method.getParameterTypes()[0]),
                        "Expected %s to accept type %s, but found %s",
                        method.getName(),
                        fieldTypes.get(name),
                        method.getParameterTypes()[0]);
                checkArgument(getInitialValue(method) == null, "initial value annotation not allowed on setter");
                checkArgument(!method.isAnnotationPresent(RarelyNonZero.class), "@RarelyNonZero not allowed on setter");
                checkArgument(method.getReturnType().equals(void.class), "%s may not return a value", method.getName());
                setters.add(name);
            }
            else {
                throw new IllegalArgumentException("Cannot generate implementation for method: " + method.getName());
            }
        }
        checkArgument(getters.size() + isGetters.size() == setters.size() && setters.size() == fields.size(), "Wrong number of getters/setters");
    }

    private static final class StateField
    {
        private final String name;
        private final String getterName;
        private final Class<?> type;
        private final Object initialValue;
        private final boolean rarelyNonZero;
        private final Optional<Type> sqlType;

        private StateField(String name, Class<?> type, Object initialValue, boolean rarelyNonZero, String getterName, Optional<Type> sqlType)
        {
            this.name = requireNonNull(name, "name is null");
            checkArgument(!name.isEmpty(), "name is empty");
            this.type = requireNonNull(type, "type is null");
            this.getterName = requireNonNull(getterName, "getterName is null");
            this.initialValue = initialValue;
            this.rarelyNonZero = rarelyNonZero;
            requireNonNull(sqlType, "sqlType is null");
            if (sqlType.isPresent()) {
                checkArgument(
                        type.isAssignableFrom(sqlType.get().getJavaType()) ||
                                ((type == byte.class) && TINYINT.equals(sqlType.get())) ||
                                ((type == int.class) && INTEGER.equals(sqlType.get())),
                        "Stack type (%s) and provided sql type (%s) are incompatible",
                        type.getName(),
                        sqlType.get().getDisplayName());
            }
            else {
                sqlType = sqlTypeFromStackType(type);
            }
            this.sqlType = sqlType;
        }

        private static Optional<Type> sqlTypeFromStackType(Class<?> stackType)
        {
            if (stackType == long.class) {
                return Optional.of(BIGINT);
            }
            if (stackType == double.class) {
                return Optional.of(DOUBLE);
            }
            if (stackType == boolean.class) {
                return Optional.of(BOOLEAN);
            }
            if (stackType == byte.class) {
                return Optional.of(TINYINT);
            }
            if (stackType == int.class) {
                return Optional.of(INTEGER);
            }
            if (stackType == Slice.class) {
                return Optional.of(VARBINARY);
            }
            if (stackType == TrinoNumber.class) {
                return Optional.of(NUMBER);
            }
            return Optional.empty();
        }

        String getGetterName()
        {
            return getterName;
        }

        String getSetterName()
        {
            return "set" + getName();
        }

        public String getName()
        {
            return name;
        }

        public Class<?> getType()
        {
            return type;
        }

        /**
         * Returns whether the field is almost always zero, so a flat state keeps it outside the row.
         */
        boolean isRarelyNonZero()
        {
            return rarelyNonZero;
        }

        Type getSqlType()
        {
            return sqlType.orElseThrow(() -> new IllegalArgumentException("Unsupported type: " + type));
        }

        boolean isPrimitiveType()
        {
            Class<?> type = getType();
            return (type == long.class || type == double.class || type == boolean.class || type == byte.class || type == int.class);
        }

        boolean hasInitialValue()
        {
            return initialValue != null;
        }

        public BytecodeExpression initialValueExpression()
        {
            return switch (initialValue) {
                case Number number -> constantNumber(number);
                case Boolean booleanValue -> constantBoolean(booleanValue);
                default -> throw new IllegalArgumentException("Unsupported initial value type: " + initialValue.getClass());
            };
        }
    }
}
