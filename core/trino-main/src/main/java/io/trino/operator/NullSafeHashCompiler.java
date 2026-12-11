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
import com.google.inject.Inject;
import io.airlift.classfile.BytecodeExpression;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.ForLoop;
import io.airlift.classfile.IfStatement;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.Variable;
import io.trino.operator.scalar.CombineHashFunction;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;

import java.lang.invoke.MethodHandle;
import java.util.Objects;
import java.util.function.BinaryOperator;

import static io.airlift.classfile.BytecodeExpressions.boundMethodHandle;
import static io.airlift.classfile.BytecodeExpressions.constantInt;
import static io.airlift.classfile.BytecodeExpressions.constantLong;
import static io.airlift.classfile.BytecodeExpressions.inlineIf;
import static io.airlift.classfile.BytecodeExpressions.invokeStatic;
import static io.airlift.classfile.CodeBlock.block;
import static io.airlift.classfile.CodeBlock.blockBuilder;
import static io.airlift.classfile.Parameter.arg;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.VALUE_BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.type.TypeUtils.NULL_HASH_CODE;
import static io.trino.sql.gen.SqlTypeExpression.constantType;
import static io.trino.util.CompilerUtils.defineHiddenClass;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.util.Objects.requireNonNull;

public final class NullSafeHashCompiler
{
    private final LoadingCache<Type, NullSafeHash> nullSafeHashes;

    @Inject
    public NullSafeHashCompiler(TypeOperators typeOperators)
    {
        requireNonNull(typeOperators, "typeOperators is null");
        this.nullSafeHashes = buildNonEvictableCache(
                CacheBuilder.newBuilder()
                        .maximumSize(1000),
                CacheLoader.from(key -> compileNullSafeHash(key, typeOperators)));
    }

    public NullSafeHash compileHash(Type type)
    {
        return nullSafeHashes.getUnchecked(requireNonNull(type, "type is null"));
    }

    @VisibleForTesting
    public static NullSafeHash compileNullSafeHash(Type type, TypeOperators typeOperators)
    {
        requireNonNull(type, "type is null");
        requireNonNull(typeOperators, "typeOperators is null");

        ClassDefinition definition = ClassDefinition.define(makeClassDesc("NullSafeHash$" + type.getTypeDescriptor()))
                .access(PUBLIC, FINAL)
                .addInterface(NullSafeHash.class);

        definition.defaultConstructor().access(PUBLIC);

        BinaryOperator<BytecodeExpression> hashNonNull = createHashNonNull(type, typeOperators);
        generateHashBlock(definition, hashNonNull);
        generateHashBlocksBatched("hashBatched", definition, hashNonNull, false);
        generateHashBlocksBatched("hashBatchedWithCombine", definition, hashNonNull, true);
        generateHashBlocksDictionary("hashBatchedDictionary", definition, hashNonNull, false);
        generateHashBlocksDictionary("hashBatchedDictionaryWithCombine", definition, hashNonNull, true);
        generateHashNonNullPositions("hashNonNullPositions", definition, hashNonNull, false);
        generateHashNonNullPositions("hashNonNullPositionsWithCombine", definition, hashNonNull, true);
        generateHashNonNullPositionsDictionary("hashNonNullPositionsDictionary", definition, hashNonNull, false);
        generateHashNonNullPositionsDictionary("hashNonNullPositionsDictionaryWithCombine", definition, hashNonNull, true);

        try {
            return defineHiddenClass(definition.build(), NullSafeHash.class)
                    .getDeclaredConstructor()
                    .newInstance();
        }
        catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }

    private static void generateHashBlock(ClassDefinition definition, BinaryOperator<BytecodeExpression> hashNonNull)
    {
        Parameter block = arg("block", ValueBlock.class);
        Parameter position = arg("position", int.class);
        MethodDefinition method = definition.method("hash", long.class, block, position)
                .access(PUBLIC);
        method.body().ret(computeHash(block, position, hashNonNull, true));
    }

    private static void generateHashBlocksBatched(String methodName, ClassDefinition definition, BinaryOperator<BytecodeExpression> hashNonNull, boolean combineHash)
    {
        Parameter block = arg("block", ValueBlock.class);
        Parameter hashes = arg("hashes", long[].class);
        Parameter offset = arg("offset", int.class);
        Parameter length = arg("length", int.class);

        MethodDefinition method = definition.method(methodName, void.class, block, hashes, offset, length)
                .access(PUBLIC);
        CodeBlock.Builder body = method.body();

        Variable position = body.declare("position", invokeStatic(
                Objects.class,
                "checkFromIndexSize",
                int.class,
                offset,
                length,
                block.invoke("getPositionCount", int.class)));
        body.append(invokeStatic(Objects.class, "checkFromIndexSize", int.class, constantInt(0), length, hashes.length()));

        Variable index = body.declare(int.class, "index");

        body.append(IfStatement.builder()
                .condition(block.invoke("mayHaveNull", boolean.class))
                .then(hashBlocksBatchedLoop(block, position, hashes, index, length, hashNonNull, combineHash, true))
                .otherwise(hashBlocksBatchedLoop(block, position, hashes, index, length, hashNonNull, combineHash, false))
                .build());
        body.ret();
    }

    private static CodeBlock hashBlocksBatchedLoop(
            Parameter block,
            Variable position,
            Parameter hashes,
            Variable index,
            Parameter length,
            BinaryOperator<BytecodeExpression> hashNonNull,
            boolean combineHash,
            boolean mayHaveNull)
    {
        CodeBlock.Builder loopBody = blockBuilder();
        Variable hash = loopBody.declare("hash", computeHash(block, position, hashNonNull, mayHaveNull));
        loopBody.append(setHashExpression(hashes, index, hash, combineHash));
        loopBody.append(position.increment());

        return block(ForLoop.builder()
                .initialize(index.set(constantInt(0)))
                .condition(index.lessThan(length))
                .update(index.increment())
                .body(loopBody.build())
                .build());
    }

    private static void generateHashBlocksDictionary(String methodName, ClassDefinition definition, BinaryOperator<BytecodeExpression> hashNonNull, boolean combineHash)
    {
        Parameter dictionaryBlock = arg("dictionaryBlock", DictionaryBlock.class);
        Parameter hashes = arg("hashes", long[].class);
        Parameter offset = arg("offset", int.class);
        Parameter length = arg("length", int.class);

        MethodDefinition method = definition.method(methodName, void.class, dictionaryBlock, hashes, offset, length)
                .access(PUBLIC);
        CodeBlock.Builder body = method.body();

        body.append(invokeStatic(
                Objects.class,
                "checkFromIndexSize",
                int.class,
                offset,
                length,
                dictionaryBlock.invoke("getPositionCount", int.class)));
        body.append(invokeStatic(Objects.class, "checkFromIndexSize", int.class, constantInt(0), length, hashes.length()));

        Variable valueBlock = body.declare("valueBlock", dictionaryBlock.invoke("getUnderlyingValueBlock", ValueBlock.class));
        Variable rawIds = body.declare("rawIds", dictionaryBlock.invoke("getRawIds", int[].class));
        Variable rawIdsOffset = body.declare("rawIdsOffset", dictionaryBlock.invoke("getRawIdsOffset", int.class).add(offset));
        Variable index = body.declare(int.class, "index");

        body.append(IfStatement.builder()
                .condition(valueBlock.invoke("mayHaveNull", boolean.class))
                .then(hashBlocksDictionaryLoop(valueBlock, rawIds, rawIdsOffset, hashes, index, length, hashNonNull, combineHash, true))
                .otherwise(hashBlocksDictionaryLoop(valueBlock, rawIds, rawIdsOffset, hashes, index, length, hashNonNull, combineHash, false))
                .build());
        body.ret();
    }

    private static CodeBlock hashBlocksDictionaryLoop(
            Variable valueBlock,
            Variable rawIds,
            Variable rawIdsOffset,
            Parameter hashes,
            Variable index,
            Parameter length,
            BinaryOperator<BytecodeExpression> hashNonNull,
            boolean combineHash,
            boolean mayHaveNull)
    {
        CodeBlock.Builder loopBody = blockBuilder();
        Variable position = loopBody.declare("position", rawIds.getElement(rawIdsOffset.add(index)));
        Variable hash = loopBody.declare("hash", computeHash(valueBlock, position, hashNonNull, mayHaveNull));
        loopBody.append(setHashExpression(hashes, index, hash, combineHash));

        return block(ForLoop.builder()
                .initialize(index.set(constantInt(0)))
                .condition(index.lessThan(length))
                .update(index.increment())
                .body(loopBody.build())
                .build());
    }

    private static void generateHashNonNullPositions(String methodName, ClassDefinition definition, BinaryOperator<BytecodeExpression> hashNonNull, boolean combineHash)
    {
        Parameter block = arg("block", ValueBlock.class);
        Parameter hashes = arg("hashes", long[].class);
        Parameter positions = arg("positions", int[].class);

        MethodDefinition method = definition.method(methodName, void.class, block, hashes, positions)
                .access(PUBLIC);
        CodeBlock.Builder body = method.body();

        body.append(invokeStatic(Objects.class, "checkFromIndexSize", int.class, constantInt(0), block.invoke("getPositionCount", int.class), hashes.length()));

        Variable index = body.declare(int.class, "index");

        CodeBlock.Builder loopBody = blockBuilder();
        Variable position = loopBody.declare("position", positions.getElement(index));
        Variable hash = loopBody.declare("hash", hashNonNull.apply(block, position));
        loopBody.append(setHashExpression(hashes, position, hash, combineHash));

        body.append(ForLoop.builder()
                .initialize(index.set(constantInt(0)))
                .condition(index.lessThan(positions.length()))
                .update(index.increment())
                .body(loopBody.build())
                .build());
        body.ret();
    }

    private static void generateHashNonNullPositionsDictionary(String methodName, ClassDefinition definition, BinaryOperator<BytecodeExpression> hashNonNull, boolean combineHash)
    {
        Parameter dictionaryBlock = arg("dictionaryBlock", DictionaryBlock.class);
        Parameter hashes = arg("hashes", long[].class);
        Parameter positions = arg("positions", int[].class);

        MethodDefinition method = definition.method(methodName, void.class, dictionaryBlock, hashes, positions)
                .access(PUBLIC);
        CodeBlock.Builder body = method.body();

        body.append(invokeStatic(
                Objects.class,
                "checkFromIndexSize",
                int.class,
                constantInt(0),
                dictionaryBlock.invoke("getPositionCount", int.class),
                hashes.length()));

        Variable valueBlock = body.declare("valueBlock", dictionaryBlock.invoke("getUnderlyingValueBlock", ValueBlock.class));
        Variable index = body.declare(int.class, "index");

        CodeBlock.Builder loopBody = blockBuilder();
        Variable position = loopBody.declare("position", positions.getElement(index));
        Variable hash = loopBody.declare("hash", hashNonNull.apply(
                valueBlock,
                dictionaryBlock.invoke("getUnderlyingValuePosition", int.class, position)));
        loopBody.append(setHashExpression(hashes, position, hash, combineHash));

        body.append(ForLoop.builder()
                .initialize(index.set(constantInt(0)))
                .condition(index.lessThan(positions.length()))
                .update(index.increment())
                .body(loopBody.build())
                .build());
        body.ret();
    }

    /**
     * Returns a function from a value block and a non-null position to the hash of the value.
     */
    private static BinaryOperator<BytecodeExpression> createHashNonNull(Type type, TypeOperators typeOperators)
    {
        if (type.getJavaType().isPrimitive()) {
            MethodHandle hashMethod = typeOperators.getHashCodeOperator(type, simpleConvention(FAIL_ON_NULL, NEVER_NULL));
            return (block, position) -> boundMethodHandle(hashMethod).invoke(constantType(type).getValue(block.cast(Block.class), position));
        }
        MethodHandle hashMethod = typeOperators.getHashCodeOperator(type, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL));
        return (block, position) -> boundMethodHandle(hashMethod).invoke(block, position);
    }

    private static BytecodeExpression computeHash(BytecodeExpression block, BytecodeExpression position, BinaryOperator<BytecodeExpression> hashNonNull, boolean mayHaveNull)
    {
        if (!mayHaveNull) {
            return hashNonNull.apply(block, position);
        }
        return inlineIf(
                block.invoke("isNull", boolean.class, position),
                constantLong(NULL_HASH_CODE),
                hashNonNull.apply(block, position));
    }

    private static BytecodeExpression setHashExpression(Parameter hashes, Variable index, Variable hash, boolean combineHash)
    {
        if (combineHash) {
            return hashes.setElement(index, invokeStatic(CombineHashFunction.class, "getHash", long.class, hashes.getElement(index), hash));
        }
        return hashes.setElement(index, hash);
    }
}
