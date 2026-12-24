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
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.lang.invoke.MethodHandle;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Predicate;

import static io.airlift.classfile.BytecodeExpressions.boundConstant;
import static io.airlift.classfile.BytecodeExpressions.boundMethodHandle;
import static io.airlift.classfile.BytecodeExpressions.constantBoolean;
import static io.airlift.classfile.BytecodeExpressions.constantFalse;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantLong;
import static io.airlift.classfile.BytecodeExpressions.constantTrue;
import static io.airlift.classfile.BytecodeExpressions.inlineIf;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.CodeBlock.block;
import static io.airlift.classfile.CodeBlock.blockBuilder;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.operator.HashGenerator.INITIAL_HASH_VALUE;
import static io.trino.operator.InterpretedHashGenerator.createPagePrefixHashGenerator;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.FLAT;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.BLOCK_BUILDER;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FLAT_RETURN;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.type.TypeUtils.NULL_HASH_CODE;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PRIVATE;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.util.Objects.requireNonNull;

public final class FlatHashStrategyCompiler
{
    private final LoadingCache<List<Type>, FlatHashStrategy> flatHashStrategies;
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
    }

    public FlatHashStrategy getFlatHashStrategy(List<Type> types)
    {
        return flatHashStrategies.getUnchecked(ImmutableList.copyOf(types));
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

    @VisibleForTesting
    public static FlatHashStrategy compileFlatHashStrategy(List<Type> types, TypeOperators typeOperators)
    {
        requireNonNull(types, "types is null");
        requireNonNull(typeOperators, "typeOperators is null");

        List<KeyField> keyFields = new ArrayList<>();
        int fixedOffset = 0;
        for (int i = 0; i < types.size(); i++) {
            Type type = types.get(i);
            keyFields.add(new KeyField(
                    i,
                    type,
                    fixedOffset,
                    fixedOffset + 1,
                    typeOperators.getReadValueOperator(type, simpleConvention(BLOCK_BUILDER, FLAT)),
                    typeOperators.getReadValueOperator(type, simpleConvention(FLAT_RETURN, BLOCK_POSITION_NOT_NULL)),
                    typeOperators.getIdenticalOperator(type, simpleConvention(FAIL_ON_NULL, FLAT, BLOCK_POSITION_NOT_NULL)),
                    typeOperators.getHashCodeOperator(type, simpleConvention(FAIL_ON_NULL, FLAT)),
                    typeOperators.getHashCodeOperator(type, simpleConvention(FAIL_ON_NULL, BLOCK_POSITION_NOT_NULL))));
            fixedOffset += 1 + type.getFlatFixedSize();
        }
        List<FieldRun> fieldRuns = partitionIntoRuns(keyFields);

        ClassDefinition definition = ClassDefinition.define(makeClassDesc("FlatHashStrategy"))
                .access(PUBLIC, FINAL)
                .addInterface(FlatHashStrategy.class);

        // the 'types' field is not used, but it makes debugging easier
        // this is an instance field because a static field doesn't seem to show up in the IntelliJ debugger
        FieldDefinition typesField = definition.field("types", List.class).access(PRIVATE, FINAL).build();
        MethodDefinition constructor = definition.constructor().access(PUBLIC);
        constructor.body()
                .invokeSuperConstructor()
                .append(constructor.thisVariable().setField(typesField, boundConstant(ImmutableList.copyOf(types), List.class)))
                .ret();

        boolean anyVariableWidth = types.stream().anyMatch(Type::isFlatVariableWidth);
        definition.method("isAnyVariableWidth", boolean.class).access(PUBLIC).body()
                .ret(constantBoolean(anyVariableWidth));

        definition.method("getTotalFlatFixedLength", int.class).access(PUBLIC).body()
                .ret(constantInt(fixedOffset));

        generateGetTotalVariableWidth(definition, fieldRuns, anyVariableWidth);
        generateReadFlat(definition, fieldRuns);
        generateWriteFlat(definition, fieldRuns);
        generateIdenticalMethod(definition, fieldRuns);
        generateHashBlock(definition, fieldRuns);
        generateHashFlat(definition, fieldRuns);

        try {
            return defineHiddenClass(definition.build(), FlatHashStrategy.class)
                    .getDeclaredConstructor()
                    .newInstance();
        }
        catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }

    private static void generateGetTotalVariableWidth(ClassDefinition definition, List<FieldRun> fieldRuns, boolean anyVariableWidth)
    {
        Parameter blocks = arg("blocks", Block[].class);
        Parameter position = arg("position", int.class);
        MethodDefinition method = definition.method("getTotalVariableWidth", int.class, blocks, position)
                .access(PUBLIC);
        CodeBlock.Builder body = method.body();
        if (!anyVariableWidth) {
            body.ret(constantInt(0));
            return;
        }

        Variable variableWidth = body.declare("variableWidth", constantLong(0));
        emitChannelRuns(
                body,
                fieldRuns,
                run -> run.first().type().isFlatVariableWidth(),
                (keyField, channel) -> totalVariableWidthField(keyField.type(), blocks.getElement(channel), position, variableWidth));
        body.ret(invokeStatic(Math.class, "toIntExact", int.class, variableWidth));
    }

    private static CodeBlock totalVariableWidthField(Type type, BytecodeExpression inputBlock, Parameter position, Variable variableWidth)
    {
        CodeBlock.Builder field = blockBuilder();
        Variable block = field.declare("block", inputBlock);
        field.append(IfStatement.builder()
                .condition(block.invoke("isNull", boolean.class, position).not())
                .then(block(variableWidth.set(variableWidth.add(
                        boundConstant(type, Type.class).invoke("getFlatVariableWidthSize", int.class, block, position).cast(long.class)))))
                .build());
        return field.build();
    }

    private static void generateReadFlat(ClassDefinition definition, List<FieldRun> fieldRuns)
    {
        Parameter fixedChunk = arg("fixedChunk", byte[].class);
        Parameter fixedOffset = arg("fixedOffset", int.class);
        Parameter variableChunk = arg("variableChunk", byte[].class);
        Parameter variableOffset = arg("variableOffset", int.class);
        Parameter blockBuilders = arg("blockBuilders", BlockBuilder[].class);
        MethodDefinition method = definition.method("readFlat", void.class, fixedChunk, fixedOffset, variableChunk, variableOffset, blockBuilders)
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
            Parameter variableChunk,
            Variable variableOffset)
    {
        CodeBlock.Builder readNonNull = blockBuilder()
                .append(boundMethodHandle(keyField.readFlatMethod()).invoke(
                        fixedChunk,
                        fieldFixedOffset,
                        variableChunk,
                        variableOffset,
                        blockBuilder));
        if (keyField.type().isFlatVariableWidth()) {
            readNonNull.append(variableOffset.set(variableOffset.add(
                    boundConstant(keyField.type(), Type.class).invoke(
                            "getFlatVariableWidthLength",
                            int.class,
                            fixedChunk,
                            fieldFixedOffset))));
        }
        return block(IfStatement.builder()
                .condition(fixedChunk.getElement(fieldIsNullOffset).cast(int.class).notEqual(constantInt(0)))
                .then(block(blockBuilder.invoke("appendNull", BlockBuilder.class)))
                .otherwise(readNonNull.build())
                .build());
    }

    private static void generateWriteFlat(ClassDefinition definition, List<FieldRun> fieldRuns)
    {
        Parameter blocks = arg("blocks", Block[].class);
        Parameter position = arg("position", int.class);
        Parameter fixedChunk = arg("fixedChunk", byte[].class);
        Parameter fixedOffset = arg("fixedOffset", int.class);
        Parameter variableChunk = arg("variableChunk", byte[].class);
        Parameter variableOffset = arg("variableOffset", int.class);
        MethodDefinition method = definition.method("writeFlat", void.class, blocks, position, fixedChunk, fixedOffset, variableChunk, variableOffset)
                .access(PUBLIC);
        CodeBlock.Builder body = method.body();
        Variable currentVariableOffset = body.declare("currentVariableOffset", variableOffset);
        emitOffsetRuns(
                body,
                fieldRuns,
                fixedOffset,
                (keyField, channel, fieldFixedOffset, fieldIsNullOffset) -> writeFlatField(
                        keyField,
                        fieldFixedOffset,
                        fieldIsNullOffset,
                        blocks.getElement(channel),
                        position,
                        fixedChunk,
                        variableChunk,
                        currentVariableOffset));
        body.ret();
    }

    private static CodeBlock writeFlatField(
            KeyField keyField,
            BytecodeExpression fieldFixedOffset,
            BytecodeExpression fieldIsNullOffset,
            BytecodeExpression inputBlock,
            Parameter position,
            Parameter fixedChunk,
            Parameter variableChunk,
            Variable variableOffset)
    {
        CodeBlock.Builder field = blockBuilder();
        Variable block = field.declare("block", inputBlock);
        CodeBlock.Builder writeNonNullFlat = blockBuilder()
                .append(fixedChunk.setElement(fieldIsNullOffset, constantInt(0).cast(byte.class)))
                .append(boundMethodHandle(keyField.writeFlatMethod()).invoke(
                        block,
                        position,
                        fixedChunk,
                        fieldFixedOffset,
                        variableChunk,
                        variableOffset));
        if (keyField.type().isFlatVariableWidth()) {
            writeNonNullFlat.append(variableOffset.set(variableOffset.add(boundConstant(keyField.type(), Type.class).invoke(
                    "getFlatVariableWidthLength",
                    int.class,
                    fixedChunk,
                    fieldFixedOffset))));
        }
        field.append(IfStatement.builder()
                .condition(block.invoke("isNull", boolean.class, position))
                .then(block(fixedChunk.setElement(fieldIsNullOffset, constantInt(1).cast(byte.class))))
                .otherwise(writeNonNullFlat.build())
                .build());
        return field.build();
    }

    private static void generateIdenticalMethod(ClassDefinition definition, List<FieldRun> fieldRuns)
    {
        Parameter leftFixedChunk = arg("leftFixedChunk", byte[].class);
        Parameter leftFixedOffset = arg("leftFixedOffset", int.class);
        Parameter leftVariableChunk = arg("leftVariableChunk", byte[].class);
        Parameter leftVariableChunkOffset = arg("leftVariableChunkOffset", int.class);
        Parameter rightBlocks = arg("rightBlocks", Block[].class);
        Parameter rightPosition = arg("rightPosition", int.class);
        MethodDefinition method = definition.method("valueIdentical", boolean.class, leftFixedChunk, leftFixedOffset, leftVariableChunk, leftVariableChunkOffset, rightBlocks, rightPosition)
                .access(PUBLIC);
        CodeBlock.Builder body = method.body();
        Variable currentVariableChunkOffset = body.declare(
                "currentVariableChunkOffset",
                invokeStatic(FlatHashStrategyCompiler.class, "checkVariableWidthOffsetArgument", int.class, leftVariableChunkOffset));
        emitOffsetRuns(
                body,
                fieldRuns,
                leftFixedOffset,
                (keyField, channel, fieldFixedOffset, fieldIsNullOffset) -> identicalField(
                        keyField,
                        fieldFixedOffset,
                        fieldIsNullOffset,
                        rightBlocks.getElement(channel),
                        leftFixedChunk,
                        leftVariableChunk,
                        currentVariableChunkOffset,
                        rightPosition));
        body.ret(constantTrue());
    }

    private static CodeBlock identicalField(
            KeyField keyField,
            BytecodeExpression fieldFixedOffset,
            BytecodeExpression fieldIsNullOffset,
            BytecodeExpression inputBlock,
            Parameter leftFixedChunk,
            Parameter leftVariableChunk,
            Variable variableChunkOffset,
            Parameter rightPosition)
    {
        CodeBlock.Builder identical = blockBuilder();
        Variable rightBlock = identical.declare("rightBlock", inputBlock);
        Variable leftIsNull = identical.declare("leftIsNull", leftFixedChunk.getElement(fieldIsNullOffset).cast(int.class).notEqual(constantInt(0)));
        Variable rightIsNull = identical.declare("rightIsNull", rightBlock.invoke("isNull", boolean.class, rightPosition));

        CodeBlock.Builder compareNonNull = blockBuilder();
        compareNonNull.append(IfStatement.builder()
                .condition(boundMethodHandle(keyField.identicalFlatBlockMethod()).invoke(
                                leftFixedChunk,
                                fieldFixedOffset,
                                leftVariableChunk,
                                variableChunkOffset,
                                rightBlock,
                                rightPosition)
                        .not())
                .then(block(constantFalse().ret()))
                .build());
        if (keyField.type().isFlatVariableWidth()) {
            compareNonNull.append(variableChunkOffset.set(variableChunkOffset.add(boundConstant(keyField.type(), Type.class).invoke(
                    "getFlatVariableWidthLength",
                    int.class,
                    leftFixedChunk,
                    fieldFixedOffset))));
        }

        identical.append(IfStatement.builder()
                .condition(leftIsNull)
                .then(block(IfStatement.builder()
                        .condition(rightIsNull.not())
                        .then(block(constantFalse().ret()))
                        .build()))
                .otherwise(block(IfStatement.builder()
                        .condition(rightIsNull)
                        .then(block(constantFalse().ret()))
                        .otherwise(compareNonNull.build())
                        .build()))
                .build());

        return identical.build();
    }

    private static void generateHashBlock(ClassDefinition definition, List<FieldRun> fieldRuns)
    {
        Parameter blocks = arg("blocks", Block[].class);
        Parameter position = arg("position", int.class);
        MethodDefinition method = definition.method("hash", long.class, blocks, position)
                .access(PUBLIC);
        CodeBlock.Builder body = method.body();

        Variable result = body.declare("result", constantLong(INITIAL_HASH_VALUE));
        emitChannelRuns(
                body,
                fieldRuns,
                _ -> true,
                (keyField, channel) -> hashBlockField(keyField, blocks.getElement(channel), position, result));
        body.ret(result);
    }

    private static CodeBlock hashBlockField(KeyField keyField, BytecodeExpression inputBlock, Parameter position, Variable result)
    {
        CodeBlock.Builder field = blockBuilder();
        Variable block = field.declare("block", inputBlock);
        Variable hash = field.declare("hash", inlineIf(
                block.invoke("isNull", boolean.class, position),
                constantLong(NULL_HASH_CODE),
                boundMethodHandle(keyField.hashBlockMethod()).invoke(block, position)));
        field.append(result.set(invokeStatic(CombineHashFunction.class, "getHash", long.class, result, hash)));
        return field.build();
    }

    private static void generateHashFlat(ClassDefinition definition, List<FieldRun> fieldRuns)
    {
        Parameter fixedChunk = arg("fixedChunk", byte[].class);
        Parameter fixedOffset = arg("fixedOffset", int.class);
        Parameter variableChunk = arg("variableChunk", byte[].class);
        Parameter variableChunkOffset = arg("variableChunkOffset", int.class);
        MethodDefinition method = definition.method("hash", long.class, fixedChunk, fixedOffset, variableChunk, variableChunkOffset)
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
            Parameter variableChunk,
            Variable variableChunkOffset,
            Variable result)
    {
        CodeBlock.Builder field = blockBuilder();
        Variable hash = field.declare(long.class, "hash");
        CodeBlock.Builder hashNonNull = blockBuilder().append(hash.set(boundMethodHandle(keyField.hashFlatMethod()).invoke(
                fixedChunk,
                fieldFixedOffset,
                variableChunk,
                variableChunkOffset)));
        if (keyField.type().isFlatVariableWidth()) {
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
        return field.build();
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
            Parameter fixedOffset,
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

    private record KeyField(
            int index,
            Type type,
            int fieldIsNullOffset,
            int fieldFixedOffset,
            MethodHandle readFlatMethod,
            MethodHandle writeFlatMethod,
            MethodHandle identicalFlatBlockMethod,
            MethodHandle hashFlatMethod,
            MethodHandle hashBlockMethod) {}
}
