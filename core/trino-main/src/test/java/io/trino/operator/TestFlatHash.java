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
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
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
    // does not have the block builders that the tests write to, so it is never full
    private static final PageBuilder UNLIMITED_PAGE = new PageBuilder(ImmutableList.of());

    @Test
    public void testKeysStartingInSameBucket()
    {
        int keyCount = 3_000;
        testKeysStartingInSameBucket(ImmutableList.of(BIGINT), keyCount, createLongSequenceBlock(0, keyCount));

        // Two consecutive keys differ only in the last byte of the last string. The strings make the table large, so that
        // it probes for a batch in several passes.
        testKeysStartingInSameBucket(
                ImmutableList.of(VARCHAR, new ArrayType(BIGINT), VARCHAR),
                keyCount,
                createStringsBlock(IntStream.range(0, keyCount).mapToObj(key -> "%0200d".formatted(key / 2)).toList()),
                createArrayBigintBlock(IntStream.range(0, keyCount).mapToObj(key -> ImmutableList.of(key / 2L)).toList()),
                createStringsBlock(IntStream.range(0, keyCount).mapToObj("%0200d"::formatted).toList()));

        // the same with too many strings for slots, some of them null, empty, or short
        testKeysStartingInSameBucket(
                ImmutableList.of(VARCHAR, VARCHAR, new ArrayType(BIGINT), VARCHAR, VARCHAR),
                keyCount,
                createStringsBlock(IntStream.range(0, keyCount).mapToObj(key -> "%0200d".formatted(key / 2)).toList()),
                createStringsBlock(IntStream.range(0, keyCount).mapToObj(key -> key / 2 % 3 == 0 ? null : "x".repeat(key / 2 % 14)).toList()),
                createArrayBigintBlock(IntStream.range(0, keyCount).mapToObj(key -> ImmutableList.of(key / 2L)).toList()),
                createStringsBlock(IntStream.range(0, keyCount).mapToObj(key -> String.valueOf(key / 2)).toList()),
                createStringsBlock(IntStream.range(0, keyCount).mapToObj("%0200d"::formatted).toList()));
    }

    private static void testKeysStartingInSameBucket(List<Type> types, int keyCount, Block... blocks)
    {
        testKeysStartingInSameBucket(types, false, keyCount, blocks);
        testKeysStartingInSameBucket(types, true, keyCount, blocks);
    }

    private static void testKeysStartingInSameBucket(List<Type> types, boolean cacheHashValue, int keyCount, Block... blocks)
    {
        // a large table splits this into two full batches and a part of one
        int batchSize = 300;
        FlatHashStrategy flatHashStrategy = COMPILER.getFlatHashStrategy(types);
        FlatHash flatHash = createFlatHash(types, cacheHashValue, 1);
        int initialCapacity = flatHash.getCapacity();

        int[] groupIds = new int[keyCount];
        // the table grows several times during the first pass, and the second pass finds every key again
        for (int pass = 0; pass < 2; pass++) {
            Arrays.fill(groupIds, -1);
            for (int offset = 0; offset < keyCount; offset += batchSize) {
                int length = min(batchSize, keyCount - offset);
                long[] hashes = IntStream.range(offset, offset + length)
                        .mapToLong(key -> {
                            if (!cacheHashValue) {
                                // A growth computes the hashes again from the keys, so these are the real ones. Some buckets
                                // still get more keys than they have slots, and some keys share a bucket and a control byte.
                                return flatHashStrategy.hash(blocks, key);
                            }
                            // Keys 0 and 1 have the same hash, as do 2 and 3, and so on. In the mixed hash, the low 7 bits are the
                            // control byte, and the bits above them pick the bucket a key starts in. Those are zero at any
                            // capacity, so all keys start in the first bucket.
                            return invMix(((long) (key / 2) << 40) | (key / 2 % 128));
                        })
                        .toArray();
                assertThat(flatHash.ensureAvailableCapacity(length)).isTrue();
                flatHash.putIfAbsent(blocks, offset, length, hashes, groupIds);
            }
            assertThat(groupIds).isEqualTo(IntStream.range(0, keyCount).toArray());
            assertThat(flatHash.size()).isEqualTo(keyCount);
        }
        assertThat(flatHash.getCapacity()).isGreaterThan(initialCapacity * 4);
        assertThat(flatHash.hasProbedInBatches()).isEqualTo(types.contains(VARCHAR));

        BlockBuilder[] blockBuilders = types.stream().map(type -> type.createBlockBuilder(null, keyCount)).toArray(BlockBuilder[]::new);
        for (int groupId = 0; groupId < keyCount; groupId++) {
            flatHash.appendTo(groupId, 1, UNLIMITED_PAGE, blockBuilders);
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
    public void testUnavailableCapacity()
    {
        Block[] blocks = {createLongSequenceBlock(0, 100)};
        AtomicBoolean memoryAvailable = new AtomicBoolean(true);
        FlatHash flatHash = new FlatHash(COMPILER.getFlatHashStrategy(ImmutableList.of(BIGINT)), false, 1, memoryAvailable::get);
        assertThat(flatHash.putIfAbsent(blocks, 0)).isEqualTo(0);
        int capacity = flatHash.getCapacity();
        long size = flatHash.getEstimatedSize();

        // more groups than any table can hold
        assertThatThrownBy(() -> createFlatHash(ImmutableList.of(BIGINT), false, Integer.MAX_VALUE))
                .isInstanceOf(TrinoException.class)
                .hasMessage("Size of hash table cannot exceed 1 billion entries");
        assertThatThrownBy(() -> flatHash.ensureAvailableCapacity(Integer.MAX_VALUE))
                .isInstanceOf(TrinoException.class)
                .hasMessage("Size of hash table cannot exceed 1 billion entries");

        // without memory the table does not grow, and is charged for the memory it waits for
        memoryAvailable.set(false);
        assertThat(flatHash.ensureAvailableCapacity(100)).isFalse();
        assertThat(flatHash.getCapacity()).isEqualTo(capacity);
        assertThat(flatHash.getEstimatedSize()).isGreaterThan(size);
        assertThatThrownBy(() -> flatHash.putIfAbsent(blocks, 0, 100, new long[100]))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("capacity is not available for 100 positions");
        assertThatThrownBy(() -> flatHash.putIfAbsent(blocks, 0, 100, new long[100], new int[100]))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("capacity is not available for 100 positions");
        assertThat(flatHash.size()).isEqualTo(1);
        assertThat(flatHash.getIfPresent(blocks, 0)).isEqualTo(0);

        // the output needs no larger table, so it is not charged for one
        flatHash.startReleasingOutput();
        assertThat(flatHash.getEstimatedSize()).isLessThan(size);
    }

    @Test
    public void testInvalidCalls()
    {
        Block[] blocks = {createLongSequenceBlock(0, 10)};
        Block[] newBlocks = {createLongSequenceBlock(10, 20)};
        BlockBuilder[] blockBuilders = {BIGINT.createFixedSizeBlockBuilder(10)};
        FlatHash flatHash = createFlatHash(ImmutableList.of(BIGINT), false, 20);
        for (int position = 0; position < 10; position++) {
            flatHash.putIfAbsent(blocks, position);
        }

        assertThatThrownBy(() -> flatHash.appendTo(-1, 1, UNLIMITED_PAGE, blockBuilders)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> flatHash.appendTo(9, 2, UNLIMITED_PAGE, blockBuilders)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> flatHash.hashPosition(-1)).isInstanceOf(IllegalArgumentException.class).hasMessage("groupId out of range: -1");
        assertThatThrownBy(() -> flatHash.hashPosition(10)).isInstanceOf(IllegalArgumentException.class).hasMessage("groupId out of range: 10");
        // a negative offset or length, and more positions than the blocks, the hashes, or the group ids have
        for (int[] range : new int[][] {{-1, 1}, {0, -1}, {9, 2}}) {
            assertThatThrownBy(() -> flatHash.putIfAbsent(newBlocks, range[0], range[1], new long[10])).isInstanceOf(IndexOutOfBoundsException.class);
            assertThatThrownBy(() -> flatHash.putIfAbsent(newBlocks, range[0], range[1], new long[10], new int[20])).isInstanceOf(IndexOutOfBoundsException.class);
        }
        assertThatThrownBy(() -> flatHash.putIfAbsent(newBlocks, 0, 2, new long[1])).isInstanceOf(IllegalArgumentException.class).hasMessage("1 hashes for 2 positions");
        assertThatThrownBy(() -> flatHash.putIfAbsent(newBlocks, 0, 2, new long[1], new int[10])).isInstanceOf(IllegalArgumentException.class).hasMessage("1 hashes for 2 positions");
        assertThatThrownBy(() -> flatHash.putIfAbsent(newBlocks, 8, 2, new long[2], new int[9])).isInstanceOf(IndexOutOfBoundsException.class);
        assertThat(flatHash.size()).isEqualTo(10);

        flatHash.startReleasingOutput();
        for (ThrowingCallable call : ImmutableList.<ThrowingCallable>of(
                () -> flatHash.getIfPresent(blocks, 0),
                () -> flatHash.putIfAbsent(blocks, 0),
                () -> flatHash.putIfAbsent(blocks, 0, 1, new long[1]),
                () -> flatHash.putIfAbsent(blocks, 0, 1, new long[1], new int[1]),
                () -> flatHash.ensureAvailableCapacity(1),
                flatHash::startReleasingOutput)) {
            assertThatThrownBy(call)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("already releasing output");
        }
    }

    @Test
    public void testReleaseWhileProducingOutput()
    {
        testReleaseWhileProducingOutput(ImmutableList.of(BIGINT));
        testReleaseWhileProducingOutput(ImmutableList.of(BIGINT, VARCHAR));
        // the string has its own pointer to its data, and the array uses the pointer that the record shares
        testReleaseWhileProducingOutput(ImmutableList.of(BIGINT, VARCHAR, new ArrayType(BIGINT)));
        // too many strings for slots, so all of them use the pointer that the record shares
        testReleaseWhileProducingOutput(ImmutableList.of(BIGINT, VARCHAR, VARCHAR, VARCHAR, VARCHAR));
    }

    private static void testReleaseWhileProducingOutput(List<Type> types)
    {
        int recordsPerSlab = 1 << FixedSizeRecords.slabShift(recordSize(COMPILER.getFlatHashStrategy(types)));
        int groupCount = recordsPerSlab * 5 / 2;

        // The strings and array of the first record in each slab are empty, so it does not point to a variable width chunk. The
        // strings in the first record of the second slab are null instead.
        Block stringBlock = createStringsBlock(IntStream.range(0, groupCount)
                .mapToObj(groupId -> {
                    if (groupId == recordsPerSlab) {
                        return null;
                    }
                    return groupId % recordsPerSlab == 0 ? "" : "%0100d".formatted(groupId);
                })
                .toList());
        Block arrayBlock = createArrayBigintBlock(IntStream.range(0, groupCount)
                .mapToObj(groupId -> groupId % recordsPerSlab == 0 ? ImmutableList.<Long>of() : ImmutableList.of((long) groupId))
                .toList());
        Block[] blocks = new Block[types.size()];
        blocks[0] = createLongSequenceBlock(0, groupCount);
        for (int i = 1; i < blocks.length; i++) {
            blocks[i] = types.get(i) == VARCHAR ? stringBlock : arrayBlock;
        }

        // one group at a time, ranges that end at, or cross, the end of a slab, and everything at once
        for (int rangeSize : new int[] {1, 256, 1_000, groupCount}) {
            // without a limit, and with pages that a few hundred strings fill, anywhere in a slab
            for (int maxPageBytes : new int[] {Integer.MAX_VALUE, 50_000}) {
                assertReleaseWhileProducingOutput(types, blocks, rangeSize, maxPageBytes);
            }
        }
    }

    private static void assertReleaseWhileProducingOutput(List<Type> types, Block[] blocks, int rangeSize, int maxPageBytes)
    {
        FlatHashStrategy flatHashStrategy = COMPILER.getFlatHashStrategy(types);
        int recordSize = recordSize(flatHashStrategy);
        int recordsPerSlab = 1 << FixedSizeRecords.slabShift(recordSize);
        int groupCount = blocks[0].getPositionCount();
        // at least half of the strings of the records
        long variableWidthPerRecord = flatHashStrategy.usesVariableWidthData() ? 50 : 0;

        FlatHash flatHash = createFlatHash(types, false, 1);
        for (int position = 0; position < groupCount; position++) {
            flatHash.putIfAbsent(blocks, position);
        }

        flatHash.startReleasingOutput();
        PageBuilder pageBuilder = PageBuilder.withMaxPageSize(maxPageBytes, types);
        BlockBuilder[] blockBuilders = new BlockBuilder[types.size()];
        int groupId = 0;
        while (groupId < groupCount) {
            for (int i = 0; i < blockBuilders.length; i++) {
                blockBuilders[i] = pageBuilder.getBlockBuilder(i);
            }
            int maxCount = min(rangeSize, groupCount - groupId);
            long sizeBefore = flatHash.getEstimatedSize();
            int count = flatHash.appendTo(groupId, maxCount, pageBuilder, blockBuilders);
            pageBuilder.declarePositions(count);
            if (flatHashStrategy.usesVariableWidthData()) {
                // only the last group goes past the limit
                assertThat(count).isPositive();
                assertThat(count == maxCount || pageBuilder.isFull()).isTrue();
                assertThat(pageBuilder.getSizeInBytes()).isLessThan(maxPageBytes + 1_000L);
            }
            else {
                assertThat(count).isEqualTo(maxCount);
            }

            long releasedBytes = sizeBefore - flatHash.getEstimatedSize();
            int lastGroupId = groupId + count - 1;
            int startedSlabs = lastGroupId / recordsPerSlab - (groupId == 0 ? 0 : (groupId - 1) / recordsPerSlab);
            if (startedSlabs > 0) {
                // each previous slab, and the strings of its records
                assertThat(releasedBytes).isGreaterThan((recordSize + variableWidthPerRecord) * recordsPerSlab * startedSlabs);
            }
            else {
                assertThat(releasedBytes).isZero();
            }
            // the last group just produced is still there
            assertThat(flatHash.hashPosition(lastGroupId)).isEqualTo(flatHashStrategy.hash(blocks, lastGroupId));

            groupId += count;
            if (pageBuilder.isFull() || groupId == groupCount) {
                Page page = pageBuilder.build();
                for (int i = 0; i < blocks.length; i++) {
                    assertBlockEquals(types.get(i), page.getBlock(i), blocks[i].getRegion(groupId - page.getPositionCount(), page.getPositionCount()));
                }
                pageBuilder.reset();
            }
        }
    }

    private static int recordSize(FlatHashStrategy flatHashStrategy)
    {
        return (flatHashStrategy.usesSharedPointer() ? AppendOnlyVariableWidthData.POINTER_SIZE : 0) + flatHashStrategy.getTotalFlatFixedLength();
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
            flatHash.appendTo(groupId, 1, UNLIMITED_PAGE, blockBuilders);
        }
        // the previous slab and its strings are released, but nothing of the group just produced
        assertThat(flatHash.getEstimatedSize()).isLessThan(sizeBeforeOutput);
        assertThat(flatHash.hashPosition(firstGroupOfSlab)).isEqualTo(flatHashStrategy.hash(blocks, firstGroupOfSlab));
    }

    @Test
    public void testCopyIsIndependent()
    {
        testCopyIsIndependent(10, false);
        // large enough to probe in batches
        testCopyIsIndependent(10_000, true);
    }

    private static void testCopyIsIndependent(int groupCount, boolean probesInBatches)
    {
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR);
        Block[] blocks = {
                createLongSequenceBlock(0, groupCount + 2),
                createStringsBlock(IntStream.range(0, groupCount + 2).mapToObj("%0100d"::formatted).toList()),
        };
        FlatHashStrategy flatHashStrategy = COMPILER.getFlatHashStrategy(types);
        long[] hashes = IntStream.range(0, groupCount).mapToLong(position -> flatHashStrategy.hash(blocks, position)).toArray();
        FlatHash original = createFlatHash(types, false, groupCount + 2);
        // the second pass finds every key again, in batches if the table is large by then
        for (int pass = 0; pass < 2; pass++) {
            assertThat(original.ensureAvailableCapacity(groupCount)).isTrue();
            original.putIfAbsent(blocks, 0, groupCount, hashes);
        }
        assertThat(original.size()).isEqualTo(groupCount);
        assertThat(original.hasProbedInBatches()).isEqualTo(probesInBatches);

        FlatHash copy = original.copy();
        assertThat(copy.getEstimatedSize()).isEqualTo(original.getEstimatedSize());

        // each adds a different key under the same group id
        assertThat(original.putIfAbsent(blocks, groupCount)).isEqualTo(groupCount);
        assertThat(copy.getIfPresent(blocks, groupCount)).isEqualTo(-1);
        assertThat(copy.putIfAbsent(blocks, groupCount + 1)).isEqualTo(groupCount);
        assertThat(original.getIfPresent(blocks, groupCount + 1)).isEqualTo(-1);

        original.startReleasingOutput();
        assertThat(original.hasProbedInBatches()).isFalse();
        int[] groupIds = new int[groupCount];
        assertThat(copy.ensureAvailableCapacity(groupCount)).isTrue();
        copy.putIfAbsent(blocks, 0, groupCount, hashes, groupIds);
        assertThat(groupIds).isEqualTo(IntStream.range(0, groupCount).toArray());
        for (int position = 0; position < groupCount; position++) {
            assertThat(copy.getIfPresent(blocks, position)).isEqualTo(position);
        }

        // the original releases its records as it writes them, and the copy still has all of its own
        BlockBuilder[] originalOutput = types.stream().map(type -> type.createBlockBuilder(null, groupCount + 1)).toArray(BlockBuilder[]::new);
        original.appendTo(0, groupCount + 1, UNLIMITED_PAGE, originalOutput);
        BlockBuilder[] copyOutput = types.stream().map(type -> type.createBlockBuilder(null, groupCount + 1)).toArray(BlockBuilder[]::new);
        copy.appendTo(0, groupCount + 1, UNLIMITED_PAGE, copyOutput);
        // the last group of the copy has the key that the original does not have
        int[] copyPositions = IntStream.range(0, groupCount + 1).map(groupId -> groupId == groupCount ? groupCount + 1 : groupId).toArray();
        for (int i = 0; i < blocks.length; i++) {
            assertBlockEquals(types.get(i), originalOutput[i].build(), blocks[i].getRegion(0, groupCount + 1));
            assertBlockEquals(types.get(i), copyOutput[i].build(), blocks[i].copyPositions(copyPositions, 0, copyPositions.length));
        }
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

    private static FlatHash createFlatHash(List<Type> types, boolean cacheHashValue, int expectedSize)
    {
        return new FlatHash(COMPILER.getFlatHashStrategy(types), cacheHashValue, expectedSize, NOOP);
    }
}
