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
import io.airlift.slice.Slice;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;

import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createArrayBigintBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.operator.UpdateMemory.NOOP;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static it.unimi.dsi.fastutil.HashCommon.invMix;
import static java.lang.Math.min;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestFlatHash
{
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final FlatHashStrategyCompiler COMPILER = new FlatHashStrategyCompiler(TYPE_OPERATORS, new NullSafeHashCompiler(TYPE_OPERATORS));

    @Test
    public void testKeysStartingInSameBucket()
    {
        int keyCount = 3_000;
        testKeysStartingInSameBucket(ImmutableList.of(BIGINT), keyCount, createLongSequenceBlock(0, keyCount));

        // two consecutive keys differ only in the last byte of the last string
        testKeysStartingInSameBucket(
                ImmutableList.of(VARCHAR, new ArrayType(BIGINT), VARCHAR),
                keyCount,
                createStringsBlock(IntStream.range(0, keyCount).mapToObj(key -> "%0100d".formatted(key / 2)).toList()),
                createArrayBigintBlock(IntStream.range(0, keyCount).mapToObj(key -> ImmutableList.of(key / 2L)).toList()),
                createStringsBlock(IntStream.range(0, keyCount).mapToObj("%0100d"::formatted).toList()));

        // the same with too many strings for slots, some of them null, empty, or short
        testKeysStartingInSameBucket(
                ImmutableList.of(VARCHAR, VARCHAR, new ArrayType(BIGINT), VARCHAR, VARCHAR),
                keyCount,
                createStringsBlock(IntStream.range(0, keyCount).mapToObj(key -> "%0100d".formatted(key / 2)).toList()),
                createStringsBlock(IntStream.range(0, keyCount).mapToObj(key -> key / 2 % 3 == 0 ? null : "x".repeat(key / 2 % 14)).toList()),
                createArrayBigintBlock(IntStream.range(0, keyCount).mapToObj(key -> ImmutableList.of(key / 2L)).toList()),
                createStringsBlock(IntStream.range(0, keyCount).mapToObj(key -> String.valueOf(key / 2)).toList()),
                createStringsBlock(IntStream.range(0, keyCount).mapToObj("%0100d"::formatted).toList()));
    }

    private static void testKeysStartingInSameBucket(List<Type> types, int keyCount, Block... blocks)
    {
        int batchSize = 100;
        FlatHash flatHash = createFlatHash(types, true, 1);
        int initialCapacity = flatHash.getCapacity();

        int[] groupIds = new int[keyCount];
        // the table grows several times during the first pass, and the second pass finds every key again
        for (int pass = 0; pass < 2; pass++) {
            Arrays.fill(groupIds, -1);
            for (int offset = 0; offset < keyCount; offset += batchSize) {
                int length = min(batchSize, keyCount - offset);
                // The bits of the mixed hash just above the low 7 pick the bucket a key starts in. They are zero for every
                // key, so all keys start in the first bucket at any capacity. Two consecutive keys have the same hash.
                long[] hashes = IntStream.range(offset, offset + length)
                        .mapToLong(key -> invMix(((long) (key / 2) << 40) | (key / 2 % 128)))
                        .toArray();
                assertThat(flatHash.ensureAvailableCapacity(length)).isTrue();
                flatHash.putIfAbsent(blocks, offset, length, hashes, groupIds);
            }
            assertThat(groupIds).isEqualTo(IntStream.range(0, keyCount).toArray());
            assertThat(flatHash.size()).isEqualTo(keyCount);
        }
        assertThat(flatHash.getCapacity()).isGreaterThan(initialCapacity * 4);

        BlockBuilder[] blockBuilders = types.stream().map(type -> type.createBlockBuilder(null, keyCount)).toArray(BlockBuilder[]::new);
        for (int groupId = 0; groupId < keyCount; groupId++) {
            flatHash.appendTo(groupId, blockBuilders);
        }
        for (int i = 0; i < blocks.length; i++) {
            assertBlockEquals(types.get(i), blockBuilders[i].build(), blocks[i]);
        }
    }

    @Test
    public void testNoRehashWithinEnsuredCapacity()
    {
        // the sizes cross the maximum fill of several capacities
        for (int size = 1; size <= 120; size++) {
            Block[] blocks = {createLongSequenceBlock(0, size * 2 + 1)};

            FlatHash expectedSize = createFlatHash(ImmutableList.of(BIGINT), false, size);
            assertNoRehash(expectedSize, blocks, 0, size);

            FlatHash ensured = createFlatHash(ImmutableList.of(BIGINT), false, 1);
            assertThat(ensured.ensureAvailableCapacity(size)).isTrue();
            assertNoRehash(ensured, blocks, 0, size);
            assertThat(ensured.ensureAvailableCapacity(size)).isTrue();
            assertNoRehash(ensured, blocks, size, size);

            for (int position = 0; position < size * 2; position++) {
                assertThat(ensured.getIfPresent(blocks, position)).isEqualTo(position);
            }
            assertThat(ensured.getIfPresent(blocks, size * 2)).isEqualTo(-1);
        }
    }

    private static void assertNoRehash(FlatHash flatHash, Block[] blocks, int offset, int length)
    {
        int capacity = flatHash.getCapacity();
        for (int position = offset; position < offset + length; position++) {
            assertThat(flatHash.putIfAbsent(blocks, position)).isEqualTo(position);
        }
        assertThat(flatHash.getCapacity()).isEqualTo(capacity);
    }

    @Test
    public void testReleaseWhileProducingOutput()
    {
        testReleaseWhileProducingOutput(ImmutableList.of(BIGINT, VARCHAR));
        // the string has its own pointer to its data, and the array uses the pointer that the record shares
        testReleaseWhileProducingOutput(ImmutableList.of(BIGINT, VARCHAR, new ArrayType(BIGINT)));
        // too many strings for slots, so all of them use the pointer that the record shares
        testReleaseWhileProducingOutput(ImmutableList.of(BIGINT, VARCHAR, VARCHAR, VARCHAR, VARCHAR));
    }

    private static void testReleaseWhileProducingOutput(List<Type> types)
    {
        FlatHash flatHash = createFlatHash(types, false, 1);
        FlatHashStrategy flatHashStrategy = COMPILER.getFlatHashStrategy(types);
        int recordSize = (flatHashStrategy.usesSharedPointer() ? AppendOnlyVariableWidthData.POINTER_SIZE : 0) + flatHashStrategy.getTotalFlatFixedLength();
        int recordsPerSlab = 1 << FixedSizeRecords.slabShift(recordSize);
        int groupCount = recordsPerSlab * 5 / 2;

        // the strings and array of the first record in each slab are empty, so it does not point to a variable width chunk
        Block stringBlock = createStringsBlock(IntStream.range(0, groupCount)
                .mapToObj(groupId -> groupId % recordsPerSlab == 0 ? "" : "%0100d".formatted(groupId))
                .toList());
        Block arrayBlock = createArrayBigintBlock(IntStream.range(0, groupCount)
                .mapToObj(groupId -> groupId % recordsPerSlab == 0 ? ImmutableList.<Long>of() : ImmutableList.of((long) groupId))
                .toList());
        Block[] blocks = new Block[types.size()];
        blocks[0] = createLongSequenceBlock(0, groupCount);
        for (int i = 1; i < blocks.length; i++) {
            blocks[i] = types.get(i) == VARCHAR ? stringBlock : arrayBlock;
        }
        for (int position = 0; position < groupCount; position++) {
            flatHash.putIfAbsent(blocks, position);
        }

        flatHash.startReleasingOutput();
        BlockBuilder[] blockBuilders = types.stream().map(type -> type.createBlockBuilder(null, groupCount)).toArray(BlockBuilder[]::new);
        for (int groupId = 0; groupId < groupCount; groupId++) {
            long sizeBefore = flatHash.getEstimatedSize();
            flatHash.appendTo(groupId, blockBuilders);
            long releasedBytes = sizeBefore - flatHash.getEstimatedSize();
            if (groupId > 0 && groupId % recordsPerSlab == 0) {
                // the previous slab, and at least half of the strings of its records
                assertThat(releasedBytes).isGreaterThan(recordsPerSlab * (recordSize + 50L));
            }
            else {
                assertThat(releasedBytes).isZero();
            }
            // the group just produced is still there
            assertThat(flatHash.hashPosition(groupId)).isEqualTo(flatHashStrategy.hash(blocks, groupId));
        }
        for (int i = 0; i < blocks.length; i++) {
            assertBlockEquals(types.get(i), blockBuilders[i].build(), blocks[i]);
        }
    }

    @Test
    public void testReleaseKeepsCurrentGroup()
    {
        List<Type> types = ImmutableList.of(VARCHAR, VARCHAR);
        FlatHash flatHash = createFlatHash(types, false, 1);
        FlatHashStrategy flatHashStrategy = COMPILER.getFlatHashStrategy(types);
        int firstGroupOfSlab = 1 << FixedSizeRecords.slabShift(flatHashStrategy.getTotalFlatFixedLength());

        // the second string of the last group is larger than any chunk before it, so it is not in the same chunk as the first
        Block[] blocks = {
                createStringsBlock(IntStream.rangeClosed(0, firstGroupOfSlab).mapToObj("%0100d"::formatted).toList()),
                createStringsBlock(IntStream.rangeClosed(0, firstGroupOfSlab).mapToObj(groupId -> groupId < firstGroupOfSlab ? "" : "x".repeat(2 * 1024 * 1024)).toList()),
        };
        for (int position = 0; position <= firstGroupOfSlab; position++) {
            flatHash.putIfAbsent(blocks, position);
        }

        flatHash.startReleasingOutput();
        long sizeBeforeOutput = flatHash.getEstimatedSize();
        BlockBuilder[] blockBuilders = {VARCHAR.createBlockBuilder(null, firstGroupOfSlab + 1), VARCHAR.createBlockBuilder(null, firstGroupOfSlab + 1)};
        for (int groupId = 0; groupId <= firstGroupOfSlab; groupId++) {
            flatHash.appendTo(groupId, blockBuilders);
        }
        // the previous slab and its strings are released, but nothing of the group just produced
        assertThat(flatHash.getEstimatedSize()).isLessThan(sizeBeforeOutput);
        assertThat(flatHash.hashPosition(firstGroupOfSlab)).isEqualTo(flatHashStrategy.hash(blocks, firstGroupOfSlab));
    }

    @Test
    public void testCopyIsIndependent()
    {
        Block[] blocks = {createLongSequenceBlock(0, 12), createStringsBlock(IntStream.range(0, 12).mapToObj("%0100d"::formatted).toList())};
        FlatHash original = createFlatHash(ImmutableList.of(BIGINT, VARCHAR), false, 100);
        for (int position = 0; position < 10; position++) {
            original.putIfAbsent(blocks, position);
        }

        FlatHash copy = original.copy();
        assertThat(copy.getEstimatedSize()).isEqualTo(original.getEstimatedSize());

        // each adds a different key under the same group id
        assertThat(original.putIfAbsent(blocks, 10)).isEqualTo(10);
        assertThat(copy.getIfPresent(blocks, 10)).isEqualTo(-1);
        assertThat(copy.putIfAbsent(blocks, 11)).isEqualTo(10);
        assertThat(original.getIfPresent(blocks, 11)).isEqualTo(-1);

        original.startReleasingOutput();
        for (int position = 0; position < 10; position++) {
            assertThat(copy.getIfPresent(blocks, position)).isEqualTo(position);
            assertGroup(original, position, position, "%0100d".formatted(position));
            assertGroup(copy, position, position, "%0100d".formatted(position));
        }
        assertGroup(original, 10, 10, "%0100d".formatted(10));
        assertGroup(copy, 10, 11, "%0100d".formatted(11));
    }

    @Test
    public void testKeyWithoutColumns()
    {
        for (boolean cacheHashValue : new boolean[] {false, true}) {
            assertThatThrownBy(() -> createFlatHash(ImmutableList.of(), cacheHashValue, 1))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("flatHashStrategy has no columns");
        }
    }

    private static void assertGroup(FlatHash flatHash, int groupId, long expectedLong, String expectedString)
    {
        BlockBuilder[] blockBuilders = {BIGINT.createFixedSizeBlockBuilder(1), VARCHAR.createBlockBuilder(null, 1)};
        flatHash.appendTo(groupId, blockBuilders);
        assertThat(BIGINT.getLong(blockBuilders[0].build(), 0)).isEqualTo(expectedLong);
        Slice string = VARCHAR.getSlice(blockBuilders[1].build(), 0);
        assertThat(string.toStringUtf8()).isEqualTo(expectedString);
    }

    private static FlatHash createFlatHash(List<Type> types, boolean cacheHashValue, int expectedSize)
    {
        return new FlatHash(COMPILER.getFlatHashStrategy(types), cacheHashValue, expectedSize, NOOP);
    }
}
