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
package io.trino.operator;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.common.collect.ImmutableList;
import com.google.inject.Inject;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.FieldDefinition;
import io.airlift.classfile.ForLoop;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.Variable;
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.cache.CacheStatsMBean;
import io.trino.operator.scalar.CombineHashFunction;
import io.trino.spi.BlocksHashFactory;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import jakarta.annotation.Nullable;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.lang.invoke.MethodHandle;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.Predicate;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.classfile.BytecodeExpressions.boundConstant;
import static io.airlift.classfile.BytecodeExpressions.boundMethodHandle;
import static io.airlift.classfile.BytecodeExpressions.constantBoolean;
import static io.airlift.classfile.BytecodeExpressions.constantFalse;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantLong;
import static io.airlift.classfile.BytecodeExpressions.constantNull;
import static io.airlift.classfile.BytecodeExpressions.constantTrue;
import static io.airlift.classfile.BytecodeExpressions.inlineIf;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.CodeBlock.block;
import static io.airlift.classfile.CodeBlock.blockBuilder;
import static io.airlift.classfile.DescriptorUtils.methodType;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.operator.HashGenerator.INITIAL_HASH_VALUE;
import static io.trino.operator.InterpretedHashGenerator.createPagePrefixHashGenerator;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.FLAT;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.VALUE_BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.BLOCK_BUILDER;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.DEFAULT_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FLAT_RETURN;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.type.TypeUtils.NULL_HASH_CODE;
import static io.trino.util.CompilerUtils.accessibleValueBlockClass;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.lang.reflect.AccessFlag.STATIC;
import static java.util.Objects.requireNonNull;

public final class FlatHashStrategyCompiler
{
    // A key of up to this many strings has a FlatStringSlot for each, and any other key a FlatStringLength. A slot keeps a
    // string of up to 12 bytes in the record, which saves reading other memory to compare it, but a null, an empty, or a
    // longer string takes 12 bytes more than with a length. How long the strings are is not known here, so the limit is a
    // compromise between comparing short strings faster and wasting less memory, which at 3 slots is at most 28 bytes a
    // group, or 36 when another column needs the shared pointer anyway.
    @VisibleForTesting
    static final int MAX_STRING_SLOTS = 3;

    private final LoadingCache<List<Type>, FlatHashStrategy> flatHashStrategies;
    private final LoadingCache<List<Type>, FlatJoinKeyStrategy> flatJoinKeyStrategies;
    private final LoadingCache<List<Type>, FlatRowCodec> flatRowCodecs;
    private final NullSafeHashCompiler nullSafeHashCompiler;

    @Inject
    public FlatHashStrategyCompiler(TypeOperators typeOperators, NullSafeHashCompiler nullSafeHashCompiler)
    {
        requireNonNull(typeOperators, "typeOperators is null");
        this.nullSafeHashCompiler = requireNonNull(nullSafeHashCompiler, "nullSafeHashCompiler is null");
        this.flatHashStrategies = buildNonEvictableCache(
                CacheBuilder.newBuilder()
                        .recordStats()
                        .maximumSize(1000),
                CacheLoader.from(key -> compileFlatHashStrategy(key, typeOperators)));
        this.flatJoinKeyStrategies = buildNonEvictableCache(
                CacheBuilder.newBuilder()
                        .recordStats()
                        .maximumSize(1000),
                CacheLoader.from(key -> compileFlatJoinKeyStrategy(key, typeOperators)));
        this.flatRowCodecs = buildNonEvictableCache(
                CacheBuilder.newBuilder()
                        .recordStats()
                        .maximumSize(1000),
                CacheLoader.from(key -> compileFlatRowCodec(key, typeOperators)));
    }

    public FlatHashStrategy getFlatHashStrategy(List<Type> types)
    {
        return flatHashStrategies.getUnchecked(ImmutableList.copyOf(types));
    }

    public FlatJoinKeyStrategy getFlatJoinKeyStrategy(List<Type> types)
    {
        return flatJoinKeyStrategies.getUnchecked(ImmutableList.copyOf(types));
    }

    public FlatRowCodec getFlatRowCodec(List<Type> types)
    {
        return flatRowCodecs.getUnchecked(ImmutableList.copyOf(types));
    }

    public InterpretedHashGenerator getInterpretedHashGenerator(List<Type> types)
    {
        return createPagePrefixHashGenerator(types, nullSafeHashCompiler);
    }

    public BlocksHashFactory createBlocksHashFactory()
    {
        return (types, cacheHashValue, expectedSize) -> new FlatHash(getFlatHashStrategy(types), cacheHashValue, expectedSize, UpdateMemory.NOOP);
    }

    @Managed
    @Nested
    public CacheStatsMBean getFlatHashStrategiesStats()
    {
        return new CacheStatsMBean(flatHashStrategies);
    }

    @Managed
    @Nested
    public CacheStatsMBean getFlatJoinKeyStrategiesStats()
    {
        return new CacheStatsMBean(flatJoinKeyStrategies);
    }

    @Managed
    @Nested
    public CacheStatsMBean getFlatRowCodecsStats()
    {
        return new CacheStatsMBean(flatRowCodecs);
    }

    @VisibleForTesting
    public static FlatHashStrategy compileFlatHashStrategy(List<Type> types, TypeOperators typeOperators)
    {
        return compile(types, typeOperators, Mode.IDENTICAL, FlatHashStrategy.class);
    }

    @VisibleForTesting
    public static FlatJoinKeyStrategy compileFlatJoinKeyStrategy(List<Type> types, TypeOperators typeOperators)
    {
        return compile(types, typeOperators, Mode.EQUAL, FlatJoinKeyStrategy.class);
    }

    @VisibleForTesting
    public static FlatRowCodec compileFlatRowCodec(List<Type> types, TypeOperators typeOperators)
    {
        return compile(types, typeOperators, Mode.CODEC, FlatRowCodec.class);
    }

    private static <T> T compile(List<Type> types, TypeOperators typeOperators, Mode mode, Class<T> strategyType)
    {
        requireNonNull(types, "types is null");
        requireNonNull(typeOperators, "typeOperators is null");

        boolean useStringSlots = types.stream().filter(FlatHashStrategyCompiler::isVarcharOrVarbinary).count() <= MAX_STRING_SLOTS;
        List<KeyField> keyFields = new ArrayList<>();
        int fixedOffset = 0;
        for (int i = 0; i < types.size(); i++) {
            Type type = types.get(i);
            // a codec only reads and writes, so it binds no operator that a non-comparable type lacks
            MethodHandle hashBlockMethod = mode == Mode.CODEC ? null : typeOperators.getHashCodeOperator(type, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL));
            if (mode.usesStringStorage() && useStringSlots && isVarcharOrVarbinary(type)) {
                // the slot itself records a null
                keyFields.add(new KeyField(i, type, Storage.STRING_SLOT, fixedOffset, fixedOffset, hashBlockMethod, Optional.empty()));
                fixedOffset += FlatStringSlot.SIZE;
            }
            else if (mode.usesStringStorage() && isVarcharOrVarbinary(type)) {
                // the length itself records a null
                keyFields.add(new KeyField(i, type, Storage.STRING_LENGTH, fixedOffset, fixedOffset, hashBlockMethod, Optional.empty()));
                fixedOffset += FlatStringLength.SIZE;
            }
            else {
                FlatOperators flatOperators = new FlatOperators(
                        typeOperators.getReadValueOperator(type, simpleConvention(BLOCK_BUILDER, FLAT)),
                        typeOperators.getReadValueOperator(type, simpleConvention(FLAT_RETURN, VALUE_BLOCK_POSITION_NOT_NULL)),
                        switch (mode) {
                            case CODEC -> null;
                            case IDENTICAL -> typeOperators.getIdenticalOperator(type, simpleConvention(FAIL_ON_NULL, FLAT, VALUE_BLOCK_POSITION_NOT_NULL));
                            case EQUAL -> typeOperators.getEqualOperator(type, simpleConvention(DEFAULT_ON_NULL, FLAT, VALUE_BLOCK_POSITION_NOT_NULL));
                        },
                        mode == Mode.EQUAL ? typeOperators.getEqualOperator(type, simpleConvention(DEFAULT_ON_NULL, FLAT, FLAT)) : null,
                        mode == Mode.CODEC ? null : typeOperators.getHashCodeOperator(type, simpleConvention(FAIL_ON_NULL, FLAT)));
                keyFields.add(new KeyField(i, type, Storage.FLAT_TYPE, fixedOffset, fixedOffset + 1, hashBlockMethod, Optional.of(flatOperators)));
                fixedOffset += 1 + type.getFlatFixedSize();
            }
        }
        List<FieldRun> fieldRuns = partitionIntoRuns(keyFields);

        ClassDefinition definition = ClassDefinition.define(makeClassDesc(strategyType.getSimpleName()))
                .access(PUBLIC, FINAL)
                .addInterface(strategyType);

        // the 'types' field is not used, but it makes debugging easier
        // this is an instance field because a static field doesn't seem to show up in the IntelliJ debugger
        FieldDefinition typesField = definition.field("types", List.class).access(PRIVATE, FINAL).build();
        MethodDefinition constructor = definition.constructor().access(PUBLIC);
        constructor.body()
                .invokeSuperConstructor()
                .append(constructor.thisVariable().setField(typesField, boundConstant(ImmutableList.copyOf(types), List.class)))
                .ret();

        boolean usesSharedPointer = keyFields.stream().anyMatch(KeyField::usesSharedPointer);
        if (mode == Mode.IDENTICAL) {
            definition.method("usesVariableWidthData", boolean.class).access(PUBLIC).body()
                    .ret(constantBoolean(types.stream().anyMatch(Type::isFlatVariableWidth)));
            definition.method("usesSharedPointer", boolean.class).access(PUBLIC).body()
                    .ret(constantBoolean(usesSharedPointer));
        }
        else {
            // every variable width field uses the shared pointer
            definition.method("isAnyVariableWidth", boolean.class).access(PUBLIC).body()
                    .ret(constantBoolean(usesSharedPointer));
        }

        definition.method("getTotalFlatFixedLength", int.class).access(PUBLIC).body()
                .ret(constantInt(fixedOffset));

        generateGetTotalVariableWidth(definition, fieldRuns, usesSharedPointer);
        generateReadFlat(definition, fieldRuns, mode);
        generateWriteFlat(definition, fieldRuns, mode);
        if (mode != Mode.CODEC) {
            generateCompareMethod(definition, fieldRuns, mode);
            generateHashBlock(definition, fieldRuns);
            generateHashFlat(definition, fieldRuns, mode);
        }
        if (mode == Mode.EQUAL) {
            generateEqualFlatFlat(definition, fieldRuns);
        }

        try {
            return defineHiddenClass(definition.build(), strategyType)
                    .getDeclaredConstructor()
                    .newInstance();
        }
        catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }

    private static boolean isVarcharOrVarbinary(Type type)
    {
        return type instanceof VarcharType || type instanceof VarbinaryType;
    }

    /**
     * The parameter for the store that holds the bytes of string slots, or null if the mode has no string slots.
     */
    @Nullable
    private static Parameter variableWidthDataParameter(Mode mode)
    {
        return mode.usesStringStorage() ? arg("variableWidthData", AppendOnlyVariableWidthData.class) : null;
    }

    private static Parameter[] presentParameters(Parameter... parameters)
    {
        return Stream.of(parameters)
                .filter(Objects::nonNull)
                .toArray(Parameter[]::new);
    }

    private static void generateGetTotalVariableWidth(ClassDefinition definition, List<FieldRun> fieldRuns, boolean usesSharedPointer)
    {
        Parameter blocks = arg("blocks", Block[].class);
        Parameter position = arg("position", int.class);
        MethodDefinition method = definition.method("getTotalVariableWidth", int.class, blocks, position)
                .access(PUBLIC);
        CodeBlock.Builder body = method.body();
        if (!usesSharedPointer) {
            body.ret(constantInt(0));
            return;
        }

        Variable variableWidth = body.declare("variableWidth", constantLong(0));
        Map<Type, MethodDefinition> variableWidthMethods = new HashMap<>();
        emitChannelRuns(
                body,
                fieldRuns,
                run -> run.first().usesSharedPointer(),
                (keyField, channel) -> {
                    BytecodeExpression block = blocks.getElement(channel);
                    BytecodeExpression fieldVariableWidth = switch (keyField.storage()) {
                        case STRING_SLOT -> throw new IllegalArgumentException("field does not use the shared pointer");
                        case STRING_LENGTH -> invokeStatic(FlatStringLength.class, "variableWidth", int.class, block, position).cast(long.class);
                        case FLAT_TYPE -> {
                            MethodDefinition variableWidthMethod = variableWidthMethods.computeIfAbsent(keyField.type(), type -> generateVariableWidthMethod(definition, type, variableWidthMethods.size()));
                            yield invokeStatic(variableWidthMethod, block, position);
                        }
                    };
                    return block(variableWidth.set(variableWidth.add(fieldVariableWidth)));
                });
        body.ret(invokeStatic(Math.class, "toIntExact", int.class, variableWidth));
    }

    private static MethodDefinition generateVariableWidthMethod(ClassDefinition definition, Type type, int typeId)
    {
        Parameter block = arg("block", Block.class);
        Parameter position = arg("position", int.class);
        MethodDefinition method = definition.method("getVariableWidthType" + typeId, long.class, block, position)
                .access(PRIVATE, STATIC);
        CodeBlock.Builder body = method.body();
        ValuePosition value = resolveValuePosition(body, type, block, position);

        // if (valueBlock.isNull(valuePosition)) {
        //     return 0;
        // }
        body.append(IfStatement.builder()
                .condition(value.isNull())
                .then(constantLong(0).ret())
                .build());
        body.ret(boundConstant(type, Type.class)
                .invoke("getFlatVariableWidthSize", methodType(int.class, Block.class, int.class), value.valueBlock(), value.valuePosition())
                .cast(long.class));
        return method;
    }

    private static void generateReadFlat(ClassDefinition definition, List<FieldRun> fieldRuns, Mode mode)
    {
        Parameter fixedChunk = arg("fixedChunk", byte[].class);
        Parameter fixedOffset = arg("fixedOffset", int.class);
        Parameter variableWidthData = variableWidthDataParameter(mode);
        Parameter variableChunk = arg("variableChunk", byte[].class);
        Parameter variableOffset = arg("variableOffset", int.class);
        Parameter blockBuilders = arg("blockBuilders", BlockBuilder[].class);
        MethodDefinition method = definition.method("readFlat", void.class, presentParameters(fixedChunk, fixedOffset, variableWidthData, variableChunk, variableOffset, blockBuilders))
                .access(PUBLIC);
        CodeBlock.Builder body = method.body();
        Variable currentVariableOffset = body.declare("currentVariableOffset", variableOffset);
        emitOffsetRuns(
                body,
                fieldRuns,
                fixedOffset,
                (keyField, channel, fieldFixedOffset, fieldIsNullOffset) -> readFlatField(
                        keyField,
                        fieldFixedOffset,
                        fieldIsNullOffset,
                        blockBuilders.getElement(channel),
                        fixedChunk,
                        variableWidthData,
                        variableChunk,
                        currentVariableOffset));
        body.ret();
    }

    private static CodeBlock readFlatField(
            KeyField keyField,
            BytecodeExpression fieldFixedOffset,
            BytecodeExpression fieldIsNullOffset,
            BytecodeExpression blockBuilder,
            Parameter fixedChunk,
            @Nullable Parameter variableWidthData,
            Parameter variableChunk,
            Variable variableOffset)
    {
        return switch (keyField.storage()) {
            case STRING_SLOT -> block(invokeStatic(
                    FlatStringSlot.class,
                    "append",
                    void.class,
                    fixedChunk,
                    fieldFixedOffset,
                    variableWidthData,
                    blockBuilder.cast(VariableWidthBlockBuilder.class)));
            case STRING_LENGTH -> block(variableOffset.set(invokeStatic(
                    FlatStringLength.class,
                    "append",
                    int.class,
                    fixedChunk,
                    fieldFixedOffset,
                    variableChunk,
                    variableOffset,
                    blockBuilder.cast(VariableWidthBlockBuilder.class))));
            case FLAT_TYPE -> {
                CodeBlock.Builder readNonNull = blockBuilder()
                        .append(boundMethodHandle(keyField.flatOperators().orElseThrow().readFlatMethod()).invoke(
                                fixedChunk,
                                fieldFixedOffset,
                                variableChunk,
                                variableOffset,
                                blockBuilder));
                if (keyField.usesSharedPointer()) {
                    readNonNull.append(variableOffset.set(variableOffset.add(
                            boundConstant(keyField.type(), Type.class).invoke(
                                    "getFlatVariableWidthLength",
                                    int.class,
                                    fixedChunk,
                                    fieldFixedOffset))));
                }
                yield block(IfStatement.builder()
                        .condition(fixedChunk.getElement(fieldIsNullOffset).cast(int.class).notEqual(constantInt(0)))
                        .then(block(blockBuilder.invoke("appendNull", BlockBuilder.class)))
                        .otherwise(readNonNull.build())
                        .build());
            }
        };
    }

    private static void generateWriteFlat(ClassDefinition definition, List<FieldRun> fieldRuns, Mode mode)
    {
        Parameter blocks = arg("blocks", Block[].class);
        Parameter position = arg("position", int.class);
        Parameter fixedChunk = arg("fixedChunk", byte[].class);
        Parameter fixedOffset = arg("fixedOffset", int.class);
        Parameter variableWidthData = variableWidthDataParameter(mode);
        Parameter variableChunk = arg("variableChunk", byte[].class);
        Parameter variableOffset = arg("variableOffset", int.class);
        MethodDefinition method = definition.method("writeFlat", void.class, presentParameters(blocks, position, fixedChunk, fixedOffset, variableWidthData, variableChunk, variableOffset))
                .access(PUBLIC);
        CodeBlock.Builder body = method.body();
        Variable currentVariableOffset = body.declare("currentVariableOffset", variableOffset);
        Map<Type, MethodDefinition> writeFlatMethods = new HashMap<>();
        emitOffsetRuns(
                body,
                fieldRuns,
                fixedOffset,
                (keyField, channel, fieldFixedOffset, fieldIsNullOffset) -> {
                    BytecodeExpression block = blocks.getElement(channel);
                    return block(switch (keyField.storage()) {
                        case STRING_SLOT -> invokeStatic(FlatStringSlot.class, "write", void.class, block, position, fixedChunk, fieldFixedOffset, variableWidthData);
                        case STRING_LENGTH -> currentVariableOffset.set(invokeStatic(FlatStringLength.class, "write", int.class, block, position, fixedChunk, fieldFixedOffset, variableChunk, currentVariableOffset));
                        case FLAT_TYPE -> {
                            MethodDefinition writeFlatMethod = writeFlatMethods.computeIfAbsent(keyField.type(), _ -> generateWriteFlatMethod(definition, keyField, writeFlatMethods.size()));
                            yield currentVariableOffset.set(invokeStatic(writeFlatMethod, block, position, fixedChunk, fieldFixedOffset, fieldIsNullOffset, variableChunk, currentVariableOffset));
                        }
                    });
                });
        body.ret();
    }

    private static MethodDefinition generateWriteFlatMethod(ClassDefinition definition, KeyField keyField, int typeId)
    {
        Parameter block = arg("block", Block.class);
        Parameter position = arg("position", int.class);
        Parameter fixedChunk = arg("fixedChunk", byte[].class);
        Parameter fieldFixedOffset = arg("fieldFixedOffset", int.class);
        Parameter fieldIsNullOffset = arg("fieldIsNullOffset", int.class);
        Parameter variableChunk = arg("variableChunk", byte[].class);
        Parameter variableOffset = arg("variableOffset", int.class);
        MethodDefinition method = definition.method("writeFlatType" + typeId, int.class, block, position, fixedChunk, fieldFixedOffset, fieldIsNullOffset, variableChunk, variableOffset)
                .access(PRIVATE, STATIC);
        CodeBlock.Builder body = method.body();
        ValuePosition value = resolveValuePosition(body, keyField.type(), block, position);

        // if (valueBlock.isNull(valuePosition)) {
        //     fixedChunk[fieldIsNullOffset] = 1;
        //     return variableOffset;
        // }
        body.append(IfStatement.builder()
                .condition(value.isNull())
                .then(block(
                        fixedChunk.setElement(fieldIsNullOffset, constantInt(1).cast(byte.class)),
                        variableOffset.ret()))
                .build());

        body.append(fixedChunk.setElement(fieldIsNullOffset, constantInt(0).cast(byte.class)));
        body.append(boundMethodHandle(keyField.flatOperators().orElseThrow().writeFlatMethod()).invoke(
                value.valueBlock(),
                value.valuePosition(),
                fixedChunk,
                fieldFixedOffset,
                variableChunk,
                variableOffset));
        if (keyField.usesSharedPointer()) {
            // return variableOffset + type.getFlatVariableWidthLength(fixedChunk, fieldFixedOffset);
            body.ret(variableOffset.add(boundConstant(keyField.type(), Type.class).invoke(
                    "getFlatVariableWidthLength",
                    int.class,
                    fixedChunk,
                    fieldFixedOffset)));
        }
        else {
            body.ret(variableOffset);
        }
        return method;
    }

    private static void generateCompareMethod(ClassDefinition definition, List<FieldRun> fieldRuns, Mode mode)
    {
        Parameter leftFixedChunk = arg("leftFixedChunk", byte[].class);
        Parameter leftFixedOffset = arg("leftFixedOffset", int.class);
        Parameter variableWidthData = variableWidthDataParameter(mode);
        Parameter leftVariableChunk = arg("leftVariableChunk", byte[].class);
        Parameter leftVariableChunkOffset = arg("leftVariableChunkOffset", int.class);
        Parameter rightBlocks = arg("rightBlocks", Block[].class);
        Parameter rightPosition = arg("rightPosition", int.class);
        MethodDefinition method = definition.method(mode.compareMethodName(), boolean.class, presentParameters(leftFixedChunk, leftFixedOffset, variableWidthData, leftVariableChunk, leftVariableChunkOffset, rightBlocks, rightPosition))
                .access(PUBLIC);
        CodeBlock.Builder body = method.body();
        Variable currentVariableChunkOffset = body.declare(
                "currentVariableChunkOffset",
                invokeStatic(FlatHashStrategyCompiler.class, "checkVariableWidthOffsetArgument", int.class, leftVariableChunkOffset));
        // compare methods are generated once per type and take the field offsets as
        // arguments, so runs of same-typed fields share a single helper
        Map<Type, MethodDefinition> compareMethods = new HashMap<>();
        emitOffsetRuns(
                body,
                fieldRuns,
                leftFixedOffset,
                (keyField, channel, fieldFixedOffset, fieldIsNullOffset) -> compareField(
                        definition,
                        mode,
                        compareMethods,
                        keyField,
                        fieldFixedOffset,
                        fieldIsNullOffset,
                        rightBlocks.getElement(channel),
                        leftFixedChunk,
                        variableWidthData,
                        leftVariableChunk,
                        currentVariableChunkOffset,
                        rightPosition));
        body.ret(constantTrue());
    }

    private static CodeBlock compareField(
            ClassDefinition definition,
            Mode mode,
            Map<Type, MethodDefinition> compareMethods,
            KeyField keyField,
            BytecodeExpression fieldFixedOffset,
            BytecodeExpression fieldIsNullOffset,
            BytecodeExpression inputBlock,
            Parameter leftFixedChunk,
            @Nullable Parameter variableWidthData,
            Parameter leftVariableChunk,
            Variable variableChunkOffset,
            Parameter rightPosition)
    {
        BytecodeExpression matches = switch (keyField.storage()) {
            case STRING_SLOT -> invokeStatic(FlatStringSlot.class, "identical", boolean.class, leftFixedChunk, fieldFixedOffset, variableWidthData, inputBlock, rightPosition);
            case STRING_LENGTH -> invokeStatic(FlatStringLength.class, "identical", int.class, leftFixedChunk, fieldFixedOffset, leftVariableChunk, variableChunkOffset, inputBlock, rightPosition);
            case FLAT_TYPE -> {
                if (keyField.usesSharedPointer()) {
                    MethodDefinition compareMethod = compareMethods.computeIfAbsent(keyField.type(), _ -> generateVariableWidthCompareMethod(definition, mode, keyField, compareMethods.size()));
                    yield invokeStatic(compareMethod, leftFixedChunk, fieldFixedOffset, fieldIsNullOffset, leftVariableChunk, variableChunkOffset, inputBlock, rightPosition);
                }
                MethodDefinition compareMethod = compareMethods.computeIfAbsent(keyField.type(), _ -> generateFixedWidthCompareMethod(definition, mode, keyField, compareMethods.size()));
                yield invokeStatic(compareMethod, leftFixedChunk, fieldFixedOffset, fieldIsNullOffset, inputBlock, rightPosition);
            }
        };

        // The compare method of a field that uses the shared pointer returns -1 when the values differ, and otherwise the
        // variableChunkOffset of the next field, which is >= 0. The method of any other field returns a boolean.
        if (keyField.usesSharedPointer()) {
            // variableChunkOffset = matches(...);
            // if (variableChunkOffset < 0) {
            //   return false;
            // }
            return block(
                    variableChunkOffset.set(matches),
                    IfStatement.builder()
                            .condition(variableChunkOffset.lessThan(constantInt(0)))
                            .then(constantFalse().ret())
                            .build());
        }
        // if (!matches(...)) {
        //   return false;
        // }
        return block(IfStatement.builder()
                .condition(matches.not())
                .then(constantFalse().ret())
                .build());
    }

    private static MethodDefinition generateFixedWidthCompareMethod(ClassDefinition definition, Mode mode, KeyField keyField, int typeId)
    {
        checkArgument(!keyField.type().isFlatVariableWidth(), "type is not fixed width");

        Parameter leftFixedChunk = arg("leftFixedChunk", byte[].class);
        Parameter fieldFixedOffset = arg("fieldFixedOffset", int.class);
        Parameter fieldIsNullOffset = arg("fieldIsNullOffset", int.class);
        Parameter rightBlock = arg("rightBlock", Block.class);
        Parameter rightPosition = arg("rightPosition", int.class);
        MethodDefinition method = definition.method(mode.compareMethodName() + "Type" + typeId, boolean.class, leftFixedChunk, fieldFixedOffset, fieldIsNullOffset, rightBlock, rightPosition)
                .access(PRIVATE, STATIC);
        CodeBlock.Builder body = method.body();

        Variable leftIsNull = body.declare("leftIsNull", leftFixedChunk.getElement(fieldIsNullOffset).cast(int.class).notEqual(constantInt(0)));
        ValuePosition right = resolveValuePosition(body, keyField.type(), rightBlock, rightPosition);
        Variable rightIsNull = body.declare("rightIsNull", right.isNull());

        // if (leftIsNull) {
        //     return rightIsNull; // or false when null does not match null
        // }
        body.append(IfStatement.builder()
                .condition(leftIsNull)
                .then((mode.nullMatchesNull() ? rightIsNull : constantFalse()).ret())
                .build());

        // if (rightIsNull) {
        //     return false;
        // }
        body.append(IfStatement.builder()
                .condition(rightIsNull)
                .then(constantFalse().ret())
                .build());

        body.ret(boundMethodHandle(keyField.flatOperators().orElseThrow().compareFlatBlockMethod()).invoke(
                leftFixedChunk,
                fieldFixedOffset,
                constantNull(byte[].class),
                constantInt(0),
                right.valueBlock(),
                right.valuePosition()));
        return method;
    }

    private static MethodDefinition generateVariableWidthCompareMethod(ClassDefinition definition, Mode mode, KeyField keyField, int typeId)
    {
        checkArgument(keyField.storage() == Storage.FLAT_TYPE, "field is not stored in the flat format of its type");
        checkArgument(keyField.type().isFlatVariableWidth(), "type is not variable width");

        Parameter leftFixedChunk = arg("leftFixedChunk", byte[].class);
        Parameter fieldFixedOffset = arg("fieldFixedOffset", int.class);
        Parameter fieldIsNullOffset = arg("fieldIsNullOffset", int.class);
        Parameter leftVariableChunk = arg("leftVariableChunk", byte[].class);
        Parameter leftVariableChunkOffset = arg("leftVariableChunkOffset", int.class);
        Parameter rightBlock = arg("rightBlock", Block.class);
        Parameter rightPosition = arg("rightPosition", int.class);
        MethodDefinition method = definition.method(mode.compareMethodName() + "Type" + typeId, int.class, leftFixedChunk, fieldFixedOffset, fieldIsNullOffset, leftVariableChunk, leftVariableChunkOffset, rightBlock, rightPosition)
                .access(PRIVATE, STATIC);
        CodeBlock.Builder body = method.body();

        Variable leftIsNull = body.declare("leftIsNull", leftFixedChunk.getElement(fieldIsNullOffset).cast(int.class).notEqual(constantInt(0)));
        ValuePosition right = resolveValuePosition(body, keyField.type(), rightBlock, rightPosition);
        Variable rightIsNull = body.declare("rightIsNull", right.isNull());

        // if (leftIsNull) {
        //    return rightIsNull ? leftVariableChunkOffset : -1; // or -1 when null does not match null
        // }
        body.append(IfStatement.builder()
                .condition(leftIsNull)
                .then((mode.nullMatchesNull() ? inlineIf(rightIsNull, leftVariableChunkOffset, constantInt(-1)) : constantInt(-1)).ret())
                .build());

        // if (rightIsNull) {
        //     return -1;
        // }
        body.append(IfStatement.builder()
                .condition(rightIsNull)
                .then(constantInt(-1).ret())
                .build());

        // if (matches(leftFixedChunk, fieldFixedOffset, leftVariableChunk, leftVariableOffset, rightValueBlock, rightValuePosition)) {
        //   return leftVariableOffset + type.getFlatVariableWidthLength(leftFixedChunk, fieldFixedOffset);
        // }
        // else {
        //   return -1;
        // }
        body.append(IfStatement.builder()
                .condition(boundMethodHandle(keyField.flatOperators().orElseThrow().compareFlatBlockMethod()).invoke(
                        leftFixedChunk,
                        fieldFixedOffset,
                        leftVariableChunk,
                        leftVariableChunkOffset,
                        right.valueBlock(),
                        right.valuePosition()))
                .then(leftVariableChunkOffset.add(boundConstant(keyField.type(), Type.class).invoke(
                        "getFlatVariableWidthLength",
                        int.class,
                        leftFixedChunk,
                        fieldFixedOffset)).ret())
                .otherwise(constantInt(-1).ret())
                .build());
        return method;
    }

    private static void generateEqualFlatFlat(ClassDefinition definition, List<FieldRun> fieldRuns)
    {
        Parameter leftFixedChunk = arg("leftFixedChunk", byte[].class);
        Parameter leftFixedOffset = arg("leftFixedOffset", int.class);
        Parameter leftVariableChunk = arg("leftVariableChunk", byte[].class);
        Parameter leftVariableChunkOffset = arg("leftVariableChunkOffset", int.class);
        Parameter rightFixedChunk = arg("rightFixedChunk", byte[].class);
        Parameter rightFixedOffset = arg("rightFixedOffset", int.class);
        Parameter rightVariableChunk = arg("rightVariableChunk", byte[].class);
        Parameter rightVariableChunkOffset = arg("rightVariableChunkOffset", int.class);
        MethodDefinition method = definition.method(
                        "flatValueEqual",
                        boolean.class,
                        leftFixedChunk,
                        leftFixedOffset,
                        leftVariableChunk,
                        leftVariableChunkOffset,
                        rightFixedChunk,
                        rightFixedOffset,
                        rightVariableChunk,
                        rightVariableChunkOffset)
                .access(PUBLIC);
        CodeBlock.Builder body = method.body();
        FlatFlatSides sides = new FlatFlatSides(
                leftFixedChunk,
                leftFixedOffset,
                leftVariableChunk,
                body.declare(
                        "currentLeftVariableChunkOffset",
                        invokeStatic(FlatHashStrategyCompiler.class, "checkVariableWidthOffsetArgument", int.class, leftVariableChunkOffset)),
                rightFixedChunk,
                rightFixedOffset,
                rightVariableChunk,
                body.declare(
                        "currentRightVariableChunkOffset",
                        invokeStatic(FlatHashStrategyCompiler.class, "checkVariableWidthOffsetArgument", int.class, rightVariableChunkOffset)));

        // walk the offsets of the fields within a row, which both rows share
        emitOffsetRuns(
                body,
                fieldRuns,
                constantInt(0),
                (keyField, _, fieldFixedOffset, fieldIsNullOffset) -> equalFlatFlatField(keyField, fieldFixedOffset, fieldIsNullOffset, sides));
        body.ret(constantTrue());
    }

    private static CodeBlock equalFlatFlatField(
            KeyField keyField,
            BytecodeExpression fieldFixedOffset,
            BytecodeExpression fieldIsNullOffset,
            FlatFlatSides sides)
    {
        BytecodeExpression leftFieldFixedOffset = sides.leftFixedOffset().add(fieldFixedOffset);
        BytecodeExpression rightFieldFixedOffset = sides.rightFixedOffset().add(fieldFixedOffset);
        CodeBlock.Builder field = blockBuilder();
        // a NULL never equals anything
        field.append(IfStatement.builder()
                .condition(sides.leftFixedChunk().getElement(sides.leftFixedOffset().add(fieldIsNullOffset)).cast(int.class).notEqual(constantInt(0)))
                .then(block(constantFalse().ret()))
                .build());
        field.append(IfStatement.builder()
                .condition(sides.rightFixedChunk().getElement(sides.rightFixedOffset().add(fieldIsNullOffset)).cast(int.class).notEqual(constantInt(0)))
                .then(block(constantFalse().ret()))
                .build());
        field.append(IfStatement.builder()
                .condition(boundMethodHandle(keyField.flatOperators().orElseThrow().equalFlatFlatMethod()).invoke(
                                sides.leftFixedChunk(),
                                leftFieldFixedOffset,
                                sides.leftVariableChunk(),
                                sides.leftVariableChunkOffset(),
                                sides.rightFixedChunk(),
                                rightFieldFixedOffset,
                                sides.rightVariableChunk(),
                                sides.rightVariableChunkOffset())
                        .not())
                .then(block(constantFalse().ret()))
                .build());
        if (keyField.type().isFlatVariableWidth()) {
            // equal values are never NULL, so both sides hold variable width data to step over
            field.append(stepOverVariableWidth(sides.leftVariableChunkOffset(), keyField, sides.leftFixedChunk(), leftFieldFixedOffset));
            field.append(stepOverVariableWidth(sides.rightVariableChunkOffset(), keyField, sides.rightFixedChunk(), rightFieldFixedOffset));
        }
        return field.build();
    }

    // Moves a variable width offset past the value of one non-null field
    private static BytecodeExpression stepOverVariableWidth(
            Variable variableOffset,
            KeyField keyField,
            BytecodeExpression fixedChunk,
            BytecodeExpression fieldFixedOffset)
    {
        return variableOffset.set(variableOffset.add(boundConstant(keyField.type(), Type.class).invoke(
                "getFlatVariableWidthLength",
                int.class,
                fixedChunk,
                fieldFixedOffset)));
    }

    private static void generateHashBlock(ClassDefinition definition, List<FieldRun> fieldRuns)
    {
        Parameter blocks = arg("blocks", Block[].class);
        Parameter position = arg("position", int.class);
        MethodDefinition method = definition.method("hash", long.class, blocks, position)
                .access(PUBLIC);
        CodeBlock.Builder body = method.body();

        Variable result = body.declare("result", constantLong(INITIAL_HASH_VALUE));
        Map<Type, MethodDefinition> hashBlockMethods = new HashMap<>();
        emitChannelRuns(
                body,
                fieldRuns,
                _ -> true,
                (keyField, channel) -> {
                    MethodDefinition hashBlockMethod = hashBlockMethods.computeIfAbsent(keyField.type(), _ -> generateHashBlockMethod(definition, keyField, hashBlockMethods.size()));
                    return block(result.set(invokeStatic(CombineHashFunction.class, "getHash", long.class, result, invokeStatic(hashBlockMethod, blocks.getElement(channel), position))));
                });
        body.ret(result);
    }

    private static MethodDefinition generateHashBlockMethod(ClassDefinition definition, KeyField keyField, int typeId)
    {
        Parameter block = arg("block", Block.class);
        Parameter position = arg("position", int.class);
        MethodDefinition method = definition.method("hashBlockType" + typeId, long.class, block, position)
                .access(PRIVATE, STATIC);
        CodeBlock.Builder body = method.body();
        ValuePosition value = resolveValuePosition(body, keyField.type(), block, position);

        // if (valueBlock.isNull(valuePosition)) {
        //     return NULL_HASH_CODE;
        // }
        body.append(IfStatement.builder()
                .condition(value.isNull())
                .then(constantLong(NULL_HASH_CODE).ret())
                .build());
        body.ret(boundMethodHandle(keyField.hashBlockMethod()).invoke(value.valueBlock(), value.valuePosition()));
        return method;
    }

    private static void generateHashFlat(ClassDefinition definition, List<FieldRun> fieldRuns, Mode mode)
    {
        Parameter fixedChunk = arg("fixedChunk", byte[].class);
        Parameter fixedOffset = arg("fixedOffset", int.class);
        Parameter variableWidthData = variableWidthDataParameter(mode);
        Parameter variableChunk = arg("variableChunk", byte[].class);
        Parameter variableChunkOffset = arg("variableChunkOffset", int.class);
        MethodDefinition method = definition.method("hash", long.class, presentParameters(fixedChunk, fixedOffset, variableWidthData, variableChunk, variableChunkOffset))
                .access(PUBLIC);
        CodeBlock.Builder body = method.body();

        Variable result = body.declare("result", constantLong(INITIAL_HASH_VALUE));
        Variable currentVariableChunkOffset = body.declare("currentVariableChunkOffset", variableChunkOffset);
        emitOffsetRuns(
                body,
                fieldRuns,
                fixedOffset,
                (keyField, _, fieldFixedOffset, fieldIsNullOffset) -> hashFlatField(
                        keyField,
                        fieldFixedOffset,
                        fieldIsNullOffset,
                        fixedChunk,
                        variableWidthData,
                        variableChunk,
                        currentVariableChunkOffset,
                        result));
        body.ret(result);
    }

    private static CodeBlock hashFlatField(
            KeyField keyField,
            BytecodeExpression fieldFixedOffset,
            BytecodeExpression fieldIsNullOffset,
            Parameter fixedChunk,
            @Nullable Parameter variableWidthData,
            Parameter variableChunk,
            Variable variableChunkOffset,
            Variable result)
    {
        return switch (keyField.storage()) {
            case STRING_SLOT -> block(result.set(invokeStatic(
                    CombineHashFunction.class,
                    "getHash",
                    long.class,
                    result,
                    invokeStatic(FlatStringSlot.class, "hash", long.class, fixedChunk, fieldFixedOffset, variableWidthData))));
            case STRING_LENGTH -> block(
                    result.set(invokeStatic(
                            CombineHashFunction.class,
                            "getHash",
                            long.class,
                            result,
                            invokeStatic(FlatStringLength.class, "hash", long.class, fixedChunk, fieldFixedOffset, variableChunk, variableChunkOffset))),
                    // variableChunkOffset += FlatStringLength.variableWidth(fixedChunk, fieldFixedOffset);
                    variableChunkOffset.set(variableChunkOffset.add(invokeStatic(FlatStringLength.class, "variableWidth", int.class, fixedChunk, fieldFixedOffset))));
            case FLAT_TYPE -> {
                CodeBlock.Builder field = blockBuilder();
                Variable hash = field.declare(long.class, "hash");
                CodeBlock.Builder hashNonNull = blockBuilder().append(hash.set(boundMethodHandle(keyField.flatOperators().orElseThrow().hashFlatMethod()).invoke(
                        fixedChunk,
                        fieldFixedOffset,
                        variableChunk,
                        variableChunkOffset)));
                if (keyField.usesSharedPointer()) {
                    hashNonNull.append(variableChunkOffset.set(variableChunkOffset.add(boundConstant(keyField.type(), Type.class).invoke(
                            "getFlatVariableWidthLength",
                            int.class,
                            fixedChunk,
                            fieldFixedOffset))));
                }
                field.append(IfStatement.builder()
                        .condition(fixedChunk.getElement(fieldIsNullOffset).cast(int.class).notEqual(constantInt(0)))
                        .then(block(hash.set(constantLong(NULL_HASH_CODE))))
                        .otherwise(hashNonNull.build())
                        .build());
                field.append(result.set(invokeStatic(CombineHashFunction.class, "getHash", long.class, result, hash)));
                yield field.build();
            }
        };
    }

    /**
     * Declares variables for the value block and position that hold the value of {@code block} at {@code position}, and
     * appends the code that sets them. A dictionary or run length encoded block is resolved to its value block. If
     * generated code can load the class of the value blocks of the type, the value block variable has that class, so calls on
     * it can be inlined. Otherwise it is a {@link ValueBlock}.
     */
    private static ValuePosition resolveValuePosition(CodeBlock.Builder body, Type type, Parameter block, Parameter position)
    {
        Class<? extends ValueBlock> valueBlockClass = accessibleValueBlockClass(type);
        Variable valueBlock = body.declare(valueBlockClass, "valueBlock");
        Variable valuePosition = body.declare(int.class, "valuePosition");

        // if (block instanceof LongArrayBlock) {
        //     valueBlock = (LongArrayBlock) block;
        //     valuePosition = position;
        // }
        // else {
        //     valueBlock = (LongArrayBlock) block.getUnderlyingValueBlock();
        //     valuePosition = block.getUnderlyingValuePosition(position);
        // }
        body.append(IfStatement.builder()
                .condition(block.instanceOf(valueBlockClass))
                .then(block(
                        valueBlock.set(block.cast(valueBlockClass)),
                        valuePosition.set(position)))
                .otherwise(block(
                        valueBlock.set(block.invoke("getUnderlyingValueBlock", ValueBlock.class).cast(valueBlockClass)),
                        valuePosition.set(block.invoke("getUnderlyingValuePosition", int.class, position))))
                .build());
        return new ValuePosition(valueBlock, valuePosition);
    }

    private record ValuePosition(Variable valueBlock, Variable valuePosition)
    {
        BytecodeExpression isNull()
        {
            return valueBlock.invoke("isNull", boolean.class, valuePosition);
        }
    }

    private static void emitChannelRuns(
            CodeBlock.Builder body,
            List<FieldRun> fieldRuns,
            Predicate<FieldRun> include,
            BiFunction<KeyField, BytecodeExpression, CodeBlock> emitter)
    {
        for (FieldRun run : fieldRuns) {
            if (!include.test(run)) {
                continue;
            }
            if (run.size() < LOOP_THRESHOLD) {
                for (KeyField keyField : run.fields()) {
                    body.append(emitter.apply(keyField, constantInt(keyField.index())));
                }
            }
            else {
                CodeBlock.Builder loopScope = blockBuilder();
                Variable channel = loopScope.declare(int.class, "channel");
                loopScope.append(ForLoop.builder()
                        .initialize(channel.set(constantInt(run.first().index())))
                        .condition(channel.lessThan(constantInt(run.first().index() + run.size())))
                        .update(channel.increment())
                        .body(emitter.apply(run.first(), channel))
                        .build());
                body.append(loopScope.build());
            }
        }
    }

    private static void emitOffsetRuns(
            CodeBlock.Builder body,
            List<FieldRun> fieldRuns,
            BytecodeExpression fixedOffset,
            OffsetFieldEmitter emitter)
    {
        for (FieldRun run : fieldRuns) {
            if (run.size() < LOOP_THRESHOLD) {
                for (KeyField keyField : run.fields()) {
                    body.append(emitter.emit(
                            keyField,
                            constantInt(keyField.index()),
                            fixedOffset.add(constantInt(keyField.fieldFixedOffset())),
                            fixedOffset.add(constantInt(keyField.fieldIsNullOffset()))));
                }
            }
            else {
                CodeBlock.Builder loopScope = blockBuilder();
                Variable channel = loopScope.declare(int.class, "channel");
                Variable fieldOffset = loopScope.declare(int.class, "fieldOffset");
                loopScope.append(ForLoop.builder()
                        .initialize(blockBuilder()
                                .append(channel.set(constantInt(run.first().index())))
                                .append(fieldOffset.set(fixedOffset.add(constantInt(run.first().fieldFixedOffset()))))
                                .build())
                        .condition(channel.lessThan(constantInt(run.first().index() + run.size())))
                        .update(blockBuilder()
                                .append(channel.increment())
                                .append(fieldOffset.set(fieldOffset.add(constantInt(run.fixedOffsetStride()))))
                                .build())
                        .body(emitter.emit(
                                run.first(),
                                channel,
                                fieldOffset,
                                fieldOffset.add(constantInt(run.isNullOffsetDelta()))))
                        .build());
                body.append(loopScope.build());
            }
        }
    }

    @FunctionalInterface
    private interface OffsetFieldEmitter
    {
        CodeBlock emit(
                KeyField keyField,
                BytecodeExpression channel,
                BytecodeExpression fieldFixedOffset,
                BytecodeExpression fieldIsNullOffset);
    }

    @UsedByGeneratedCode
    public static int checkVariableWidthOffsetArgument(int variableWidthOffset)
    {
        if (variableWidthOffset < 0) {
            throw new IllegalStateException("variableWidthOffset must be >= 0, found: " + variableWidthOffset);
        }
        return variableWidthOffset;
    }

    /**
     * Consecutive fields with the same type, consecutive channels, and uniform offset
     * strides. Long runs are generated as loops over incremented offsets, so generated
     * code scales with the number of runs instead of the number of fields.
     */
    private record FieldRun(List<KeyField> fields)
    {
        KeyField first()
        {
            return fields.getFirst();
        }

        int size()
        {
            return fields.size();
        }

        int fixedOffsetStride()
        {
            return fields.size() == 1 ? 0 : fields.get(1).fieldFixedOffset() - fields.getFirst().fieldFixedOffset();
        }

        int isNullOffsetDelta()
        {
            return first().fieldIsNullOffset() - first().fieldFixedOffset();
        }
    }

    // shorter runs are emitted field by field with constant offsets
    private static final int LOOP_THRESHOLD = 4;

    private static List<FieldRun> partitionIntoRuns(List<KeyField> keyFields)
    {
        List<FieldRun> runs = new ArrayList<>();
        int start = 0;
        while (start < keyFields.size()) {
            int end = start + 1;
            while (end < keyFields.size() && extendsRun(keyFields, start, end)) {
                end++;
            }
            runs.add(new FieldRun(keyFields.subList(start, end)));
            start = end;
        }
        return runs;
    }

    private static boolean extendsRun(List<KeyField> keyFields, int start, int candidate)
    {
        KeyField first = keyFields.get(start);
        KeyField previous = keyFields.get(candidate - 1);
        KeyField field = keyFields.get(candidate);
        if (!field.type().equals(first.type()) || field.index() != previous.index() + 1) {
            return false;
        }
        // both offsets must advance by the stride established by the first pair
        int stride = candidate - start == 1
                ? field.fieldFixedOffset() - first.fieldFixedOffset()
                : keyFields.get(start + 1).fieldFixedOffset() - first.fieldFixedOffset();
        return field.fieldFixedOffset() - previous.fieldFixedOffset() == stride &&
                field.fieldIsNullOffset() - previous.fieldIsNullOffset() == stride &&
                field.fieldIsNullOffset() - field.fieldFixedOffset() == first.fieldIsNullOffset() - first.fieldFixedOffset();
    }

    /**
     * What a compiled strategy does beyond reading and writing flat rows, and how it stores strings.
     */
    private enum Mode
    {
        /**
         * Reads and writes only, so it works for any type.
         */
        CODEC,
        /**
         * Hashes and compares with {@code IS NOT DISTINCT FROM}: NULL matches NULL, at the top level and nested, and NaN
         * matches NaN.
         */
        IDENTICAL,
        /**
         * Hashes and compares with SQL {@code =}, as a join matches keys: a NULL at any level makes the comparison NULL,
         * which does not match, and NaN matches nothing.
         */
        EQUAL;

        /**
         * Whether strings are stored as a {@link FlatStringSlot} or a {@link FlatStringLength}. A join computes the offsets
         * within its rows itself and copies them as raw bytes, so it stores every field in the flat format of its type.
         */
        boolean usesStringStorage()
        {
            return this == IDENTICAL;
        }

        String compareMethodName()
        {
            return switch (this) {
                case CODEC -> throw new IllegalStateException("a codec does not compare");
                case IDENTICAL -> "valueIdentical";
                case EQUAL -> "valueEqual";
            };
        }

        boolean nullMatchesNull()
        {
            return this == IDENTICAL;
        }
    }

    private enum Storage
    {
        // FlatStringSlot
        STRING_SLOT,
        // FlatStringLength
        STRING_LENGTH,
        // a null byte, and the flat format of the type
        FLAT_TYPE,
    }

    private record KeyField(
            int index,
            Type type,
            Storage storage,
            int fieldIsNullOffset,
            int fieldFixedOffset,
            // null for a codec
            @Nullable MethodHandle hashBlockMethod,
            // only for FLAT_TYPE
            Optional<FlatOperators> flatOperators)
    {
        boolean usesSharedPointer()
        {
            return switch (storage) {
                case STRING_SLOT -> false;
                case STRING_LENGTH -> true;
                case FLAT_TYPE -> type.isFlatVariableWidth();
            };
        }
    }

    /**
     * The compare, equal, and hash operators are null when the mode does not use them.
     */
    private record FlatOperators(
            MethodHandle readFlatMethod,
            MethodHandle writeFlatMethod,
            @Nullable MethodHandle compareFlatBlockMethod,
            @Nullable MethodHandle equalFlatFlatMethod,
            @Nullable MethodHandle hashFlatMethod) {}

    private record FlatFlatSides(
            Parameter leftFixedChunk,
            Parameter leftFixedOffset,
            Parameter leftVariableChunk,
            Variable leftVariableChunkOffset,
            Parameter rightFixedChunk,
            Parameter rightFixedOffset,
            Parameter rightVariableChunk,
            Variable rightVariableChunkOffset) {}
}
