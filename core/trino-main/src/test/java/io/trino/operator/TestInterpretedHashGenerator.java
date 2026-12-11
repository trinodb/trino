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

import com.google.common.collect.ImmutableList;
import io.trino.operator.scalar.CombineHashFunction;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;
import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;

import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createRandomBlockForType;
import static io.trino.block.BlockAssertions.createRandomDictionaryBlock;
import static io.trino.operator.HashGenerator.INITIAL_HASH_VALUE;
import static io.trino.operator.InterpretedHashGenerator.createPagePrefixHashGenerator;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_NANOS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_PICOS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_SECONDS;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.IpAddressType.IPADDRESS;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestInterpretedHashGenerator
{
    private final TypeOperators typeOperators = new TypeOperators();
    private final NullSafeHashCompiler compiler = new NullSafeHashCompiler(typeOperators);

    @Test
    void testHashPosition()
    {
        List<Type> bigTypeSet = createTestingTypes(typeOperators);
        MethodHandle[] bigHashOperators = createHashOperators(bigTypeSet);
        for (int typeCount : List.of(1, 500, 501, 999, 1000, 1001, 2000, 2001)) {
            List<Type> types = bigTypeSet.subList(0, typeCount);
            MethodHandle[] hashOperators = Arrays.copyOf(bigHashOperators, typeCount);
            InterpretedHashGenerator hashGenerator = createPagePrefixHashGenerator(types, compiler);

            Block[] blocks = createRandomData(types, 10, 0.0f);
            for (int position : List.of(0, 5, 9)) {
                long expectedHash = manualHash(types, hashOperators, blocks, position);
                assertThat(hashGenerator.hashPosition(position, new Page(blocks))).isEqualTo(expectedHash);

                // Convert all blocks to RunLengthEncoded and re-check result matches
                Block[] rleBlocks = new Block[blocks.length];
                for (int i = 0; i < blocks.length; i++) {
                    rleBlocks[i] = RunLengthEncodedBlock.create(blocks[i].getSingleValueBlock(position), 10);
                }
                assertThat(hashGenerator.hashPosition(position, new Page(rleBlocks))).isEqualTo(expectedHash);

                // Convert all blocks to Dictionary and check result matches
                Block[] dictionaryBlocks = new Block[blocks.length];
                for (int i = 0; i < blocks.length; i++) {
                    dictionaryBlocks[i] = createRandomDictionaryBlock(blocks[i], 10);
                }
                assertThat(hashGenerator.hashPosition(position, new Page(dictionaryBlocks))).isEqualTo(manualHash(types, hashOperators, dictionaryBlocks, position));
            }
        }
    }

    @Test
    void testBatchedRawHashesMatchSinglePositionHashes()
    {
        List<Type> types = createTestingTypes(typeOperators);
        MethodHandle[] hashOperators = createHashOperators(types);
        InterpretedHashGenerator hashGenerator = createPagePrefixHashGenerator(types, compiler);

        int positionCount = 1024;
        Block[] blocks = createRandomData(types, positionCount, 0.25f);

        int[] allPositions = IntStream.range(0, positionCount).toArray();
        assertBatchedAndPageHashesEqual(types, hashOperators, blocks, allPositions, positionCount, hashGenerator);

        // Convert all blocks to RunLengthEncoded and re-check result matches
        Block[] rleBlocks = new Block[blocks.length];
        for (int i = 0; i < blocks.length; i++) {
            rleBlocks[i] = RunLengthEncodedBlock.create(blocks[i].getSingleValueBlock(0), positionCount);
        }
        assertBatchedAndPageHashesEqual(types, hashOperators, rleBlocks, allPositions, positionCount, hashGenerator);

        // Convert all blocks to Dictionary and check result matches
        Block[] dictionaryBlocks = new Block[blocks.length];
        for (int i = 0; i < blocks.length; i++) {
            // Effective dictionaries
            dictionaryBlocks[i] = createRandomDictionaryBlock(blocks[i].getRegion(0, 6), positionCount + 1);
            // Add an ids offset to the dictionary blocks for better test coverage
            dictionaryBlocks[i] = dictionaryBlocks[i].getRegion(1, positionCount);
        }
        assertBatchedAndPageHashesEqual(types, hashOperators, dictionaryBlocks, allPositions, positionCount, hashGenerator);

        for (int i = 0; i < blocks.length; i++) {
            // In-effective dictionaries
            dictionaryBlocks[i] = createRandomDictionaryBlock(blocks[i], positionCount + 1);
            // Add an ids offset to the dictionary blocks for better test coverage
            dictionaryBlocks[i] = dictionaryBlocks[i].getRegion(1, positionCount);
        }
        assertBatchedAndPageHashesEqual(types, hashOperators, dictionaryBlocks, allPositions, positionCount, hashGenerator);
    }

    @Test
    void testBatchedDictionaryHashesWithPositionOffset()
    {
        InterpretedHashGenerator hashGenerator = createPagePrefixHashGenerator(ImmutableList.of(BIGINT, BIGINT), compiler);
        Page page = new Page(createSlicedDictionary(), createSlicedDictionary());

        int positionOffset = 3;
        long[] hashes = new long[7];
        hashGenerator.hash(page, positionOffset, hashes.length, hashes);
        for (int i = 0; i < hashes.length; i++) {
            assertThat(hashes[i]).isEqualTo(hashGenerator.hashPosition(positionOffset + i, page));
        }
    }

    @Test
    void testDictionaryHashesOutsideOfBlock()
    {
        InterpretedHashGenerator hashGenerator = createPagePrefixHashGenerator(ImmutableList.of(BIGINT, BIGINT), compiler);
        Block dictionary = createSlicedDictionary();
        Block longer = RunLengthEncodedBlock.create(BIGINT, 1L, 20);

        // the ids array has more ids after the last position of the block
        for (Block[] blocks : List.of(new Block[] {dictionary, longer}, new Block[] {longer, dictionary})) {
            assertThatThrownBy(() -> hashGenerator.hashBlocksBatched(blocks, new long[7], 4, 7))
                    .isInstanceOf(IndexOutOfBoundsException.class);
            assertThatThrownBy(() -> hashGenerator.hashNonNulls(blocks, new int[] {7, 8, 9, 10}, new long[20]))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    /**
     * 10 positions taken from the middle of 20 dictionary ids
     */
    private static Block createSlicedDictionary()
    {
        int[] ids = IntStream.range(0, 20).map(i -> (i / 3) % 2).toArray();
        return DictionaryBlock.create(ids.length, createLongsBlock(11, 22), ids).getRegion(5, 10);
    }

    private void assertBatchedAndPageHashesEqual(
            List<Type> types,
            MethodHandle[] hashOperators,
            Block[] blocks,
            int[] positions,
            int positionCount,
            InterpretedHashGenerator hashGenerator)
    {
        long[] batchedHashes = new long[positionCount];
        long[] pageHashes = new long[positionCount];
        hashGenerator.hashBlocksBatched(blocks, batchedHashes, 0, positionCount);
        hashGenerator.hash(new Page(blocks), 0, positionCount, pageHashes);
        assertHashesEqual(types, hashOperators, blocks, batchedHashes, positions, hashGenerator);
        assertThat(pageHashes).containsExactly(batchedHashes);
    }

    @Test
    void testBatchedNonNullPositionsHashesMatchSinglePositionHashes()
    {
        List<Type> types = createTestingTypes(typeOperators);
        MethodHandle[] hashOperators = createHashOperators(types);
        InterpretedHashGenerator hashGenerator = createPagePrefixHashGenerator(types, compiler);

        int positionCount = 1024;
        Block[] blocks = createRandomData(types, positionCount, 0.25f);

        long[] hashes = new long[positionCount];
        int[] nonNullPositions = getNonNullPositions(blocks, positionCount);
        hashGenerator.hashNonNulls(new Page(blocks), nonNullPositions, hashes);
        assertHashesEqual(types, hashOperators, blocks, hashes, nonNullPositions, hashGenerator);

        // Convert all blocks to RunLengthEncoded and re-check result matches
        Block[] rleBlocks = new Block[blocks.length];
        for (int i = 0; i < blocks.length; i++) {
            rleBlocks[i] = RunLengthEncodedBlock.create(blocks[i].getSingleValueBlock(nonNullPositions[0]), positionCount);
        }
        int[] allPositions = IntStream.range(0, positionCount).toArray();
        hashGenerator.hashNonNulls(new Page(rleBlocks), allPositions, hashes);
        assertHashesEqual(types, hashOperators, rleBlocks, hashes, allPositions, hashGenerator);

        // Convert all blocks to Dictionary and check result matches
        Block[] dictionaryBlocks = new Block[blocks.length];
        for (int i = 0; i < blocks.length; i++) {
            // Effective dictionaries
            dictionaryBlocks[i] = createRandomDictionaryBlock(blocks[i].getRegion(0, 5), positionCount);
        }
        nonNullPositions = getNonNullPositions(dictionaryBlocks, positionCount);
        hashes = new long[positionCount];
        hashGenerator.hashNonNulls(new Page(dictionaryBlocks), nonNullPositions, hashes);
        assertHashesEqual(types, hashOperators, dictionaryBlocks, hashes, nonNullPositions, hashGenerator);

        for (int i = 0; i < blocks.length; i++) {
            // In-effective dictionaries
            dictionaryBlocks[i] = createRandomDictionaryBlock(blocks[i], positionCount);
        }
        nonNullPositions = getNonNullPositions(dictionaryBlocks, positionCount);
        hashes = new long[positionCount];
        hashGenerator.hashNonNulls(new Page(dictionaryBlocks), nonNullPositions, hashes);
        assertHashesEqual(types, hashOperators, dictionaryBlocks, hashes, nonNullPositions, hashGenerator);
    }

    @Test
    void testHashNonNullsBlockArrayMatchesPageOverload()
    {
        List<Type> types = ImmutableList.of(BIGINT, BIGINT);
        InterpretedHashGenerator hashGenerator = InterpretedHashGenerator.createChannelsHashGenerator(
                types, new int[] {0, 1}, compiler);

        int positionCount = 20;
        Block[] blocks = createRandomData(types, positionCount, 0.25f);

        int[] positions = getNonNullPositions(blocks, positionCount);
        long[] pageHashes = new long[positionCount];
        long[] blockArrayHashes = new long[positionCount];

        hashGenerator.hashNonNulls(new Page(blocks), positions, pageHashes);
        hashGenerator.hashNonNulls(blocks, positions, blockArrayHashes);

        for (int position : positions) {
            assertThat(blockArrayHashes[position]).isEqualTo(pageHashes[position]);
        }
    }

    @Test
    void testHashWithoutChannels()
    {
        // without channels every row hashes to the initial value, whatever the reused buffer held
        InterpretedHashGenerator hashGenerator = createPagePrefixHashGenerator(ImmutableList.of(), compiler);
        Page page = new Page(4);
        long[] hashes = {1, 2, 3, 4, 5};
        hashGenerator.hash(page, 0, 4, hashes);
        assertThat(hashes).containsExactly(INITIAL_HASH_VALUE, INITIAL_HASH_VALUE, INITIAL_HASH_VALUE, INITIAL_HASH_VALUE, 5);
        assertThat(hashGenerator.hashPosition(0, page)).isEqualTo(INITIAL_HASH_VALUE);
    }

    @Test
    void testBatchedRawHashesZeroLength()
    {
        List<Type> types = createTestingTypes(typeOperators);
        InterpretedHashGenerator hashGenerator = createPagePrefixHashGenerator(types, compiler);

        int positionCount = 10;
        // Attempting to touch any of the blocks would result in a NullPointerException
        assertThatCode(() -> hashGenerator.hashBlocksBatched(new Block[types.size()], new long[positionCount], 0, 0))
                .doesNotThrowAnyException();
    }

    private void assertHashesEqual(List<Type> types, MethodHandle[] hashOperators, Block[] blocks, long[] batchedHashes, int[] positions, InterpretedHashGenerator hashGenerator)
    {
        for (int position : positions) {
            long manualRowHash = manualHash(types, hashOperators, blocks, position);
            long singleRowHash = hashGenerator.hashPosition(position, new Page(blocks));
            assertThat(singleRowHash).isEqualTo(manualRowHash);
            assertThat(singleRowHash).isEqualTo(batchedHashes[position]);
        }
    }

    private static int[] getNonNullPositions(Block[] blocks, int positionCount)
    {
        int[] nonNullPositions = new int[positionCount];
        int nonNullCount = 0;
        for (int position = 0; position < positionCount; position++) {
            boolean isNull = false;
            for (Block block : blocks) {
                if (block.isNull(position)) {
                    isNull = true;
                    break;
                }
            }
            if (!isNull) {
                nonNullPositions[nonNullCount++] = position;
            }
        }
        return Arrays.copyOf(nonNullPositions, nonNullCount);
    }

    private static Block[] createRandomData(List<Type> types, int positionCount, float nullRate)
    {
        Block[] blocks = new Block[types.size()];
        for (int i = 0; i < blocks.length; i++) {
            blocks[i] = createRandomBlockForType(types.get(i), positionCount, nullRate);
        }
        return blocks;
    }

    private MethodHandle[] createHashOperators(List<Type> types)
    {
        MethodHandle[] hashOperators = new MethodHandle[types.size()];
        for (int i = 0; i < types.size(); i++) {
            hashOperators[i] = typeOperators.getHashCodeOperator(types.get(i), simpleConvention(FAIL_ON_NULL, BLOCK_POSITION));
        }
        return hashOperators;
    }

    private static long manualHash(List<Type> types, MethodHandle[] hashOperators, Block[] blocks, int position)
    {
        long manualRowHash = 0;
        for (int i = 0; i < types.size(); i++) {
            Block block = blocks[i];
            try {
                long fieldHash = 0;
                if (!block.isNull(position)) {
                    fieldHash = (long) hashOperators[i].invoke(block, position);
                }
                manualRowHash = CombineHashFunction.getHash(manualRowHash, fieldHash);
            }
            catch (Throwable e) {
                throw new RuntimeException("Error hashing field " + types.get(i), e);
            }
        }
        return manualRowHash;
    }

    private static List<Type> createTestingTypes(TypeOperators typeOperators)
    {
        List<Type> baseTypes = List.of(
                BIGINT,
                BOOLEAN,
                createCharType(5),
                createDecimalType(18),
                createDecimalType(38),
                DOUBLE,
                INTEGER,
                IPADDRESS,
                REAL,
                TIMESTAMP_SECONDS,
                TIMESTAMP_MILLIS,
                TIMESTAMP_MICROS,
                TIMESTAMP_NANOS,
                TIMESTAMP_PICOS,
                UUID,
                VARBINARY,
                VARCHAR);

        ImmutableList.Builder<Type> builder = ImmutableList.builder();
        builder.addAll(baseTypes);
        builder.add(RowType.anonymous(baseTypes));
        for (Type baseType : baseTypes) {
            builder.add(new ArrayType(baseType));
            builder.add(new MapType(baseType, baseType, typeOperators));
        }
        return nCopies(500, builder.build()).stream().flatMap(List::stream).limit(2001).toList();
    }
}
