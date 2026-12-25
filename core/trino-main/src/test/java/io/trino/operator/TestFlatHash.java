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
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;

import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createStringSequenceBlock;
import static io.trino.operator.UpdateMemory.NOOP;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static it.unimi.dsi.fastutil.HashCommon.invMix;
import static java.lang.Math.min;
import static org.assertj.core.api.Assertions.assertThat;

public class TestFlatHash
{
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final FlatHashStrategyCompiler COMPILER = new FlatHashStrategyCompiler(TYPE_OPERATORS, new NullSafeHashCompiler(TYPE_OPERATORS));

    @Test
    public void testKeysStartingInSameBucket()
    {
        int keyCount = 3_000;
        int batchSize = 100;
        Block[] blocks = {createLongSequenceBlock(0, keyCount)};
        FlatHash flatHash = createFlatHash(ImmutableList.of(BIGINT), true, 1);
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
    public void testCopyIsIndependent()
    {
        Block[] blocks = {createLongSequenceBlock(0, 12), createStringSequenceBlock(0, 12)};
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
            assertGroup(original, position, position, String.valueOf(position));
            assertGroup(copy, position, position, String.valueOf(position));
        }
        assertGroup(original, 10, 10, "10");
        assertGroup(copy, 10, 11, "11");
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
