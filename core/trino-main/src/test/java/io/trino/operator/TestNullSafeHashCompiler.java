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

import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.operator.scalar.CombineHashFunction.getHash;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.TypeUtils.NULL_HASH_CODE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestNullSafeHashCompiler
{
    private final TypeOperators typeOperators = new TypeOperators();

    @Test
    void testCompilerCacheOwnership()
    {
        NullSafeHashCompiler firstCompiler = new NullSafeHashCompiler(typeOperators);
        NullSafeHashCompiler secondCompiler = new NullSafeHashCompiler(typeOperators);

        assertThat(firstCompiler.compileHash(BIGINT)).isSameAs(firstCompiler.compileHash(BIGINT));
        assertThat(secondCompiler.compileHash(BIGINT)).isNotSameAs(firstCompiler.compileHash(BIGINT));
    }

    @Test
    void testNestedRowTypeDescriptorSanitization()
    {
        RowType nestedType = RowType.from(List.of(
                RowType.field("first field", BIGINT),
                RowType.field("nested.row", RowType.from(List.of(
                        RowType.field("a/b", VARCHAR),
                        RowType.field("c-d", BIGINT))))));

        NullSafeHash hash = NullSafeHashCompiler.compileNullSafeHash(nestedType, typeOperators);

        RowBlockBuilder builder = nestedType.createBlockBuilder(null, 2);
        builder.buildEntry(fieldBuilders -> {
            BIGINT.writeLong(fieldBuilders.get(0), 42L);
            ((RowBlockBuilder) fieldBuilders.get(1)).buildEntry(nestedBuilders -> {
                VARCHAR.writeSlice(nestedBuilders.get(0), utf8Slice("hello"));
                BIGINT.writeLong(nestedBuilders.get(1), 99L);
            });
        });
        builder.appendNull();
        ValueBlock block = builder.buildValueBlock();

        assertThat(hash.hash(block, 1)).isEqualTo(NULL_HASH_CODE);
        long[] batched = new long[2];
        hash.hashBatched(block, batched, 0, 2);
        assertThat(batched).containsExactly(hash.hash(block, 0), NULL_HASH_CODE);
    }

    @Test
    void testScalarAndBatchedHashes()
    {
        NullSafeHash hash = NullSafeHashCompiler.compileNullSafeHash(BIGINT, typeOperators);
        ValueBlock block = createLongsBlock(11L, null, 33L, 44L);
        assertThat(block.mayHaveNull()).isTrue();
        assertThat(hash.hash(block, 1)).isEqualTo(NULL_HASH_CODE);
        long[] expected = positions(hash, block, 0, 1, 2, 3);

        long[] hashes = new long[4];
        hash.hashBatched(block, hashes, 0, 4);
        assertThat(hashes).containsExactly(expected);

        long[] combined = {1, 2, 3, 4};
        hash.hashBatchedWithCombine(block, combined, 0, 4);
        assertThat(combined).containsExactly(
                getHash(1, expected[0]),
                getHash(2, expected[1]),
                getHash(3, expected[2]),
                getHash(4, expected[3]));

        long[] region = new long[2];
        hash.hashBatched(block, region, 1, 2);
        assertThat(region).containsExactly(expected[1], expected[2]);

        // Zero-length batched calls leave hashes untouched
        long[] untouched = {77, 88};
        hash.hashBatched(block, untouched, 4, 0);
        hash.hashBatchedWithCombine(block, untouched, 2, 0);
        assertThat(untouched).containsExactly(77, 88);

        // Block with !mayHaveNull exercises the fast non-null branch
        ValueBlock nonNullBlock = createLongsBlock(11L, 22L, 33L, 44L);
        assertThat(nonNullBlock.mayHaveNull()).isFalse();
        long[] nonNullExpected = positions(hash, nonNullBlock, 0, 1, 2, 3);

        long[] nonNullHashes = new long[4];
        hash.hashBatched(nonNullBlock, nonNullHashes, 0, 4);
        assertThat(nonNullHashes).containsExactly(nonNullExpected);

        long[] nonNullCombined = {10, 20, 30, 40};
        hash.hashBatchedWithCombine(nonNullBlock, nonNullCombined, 0, 4);
        assertThat(nonNullCombined).containsExactly(
                getHash(10, nonNullExpected[0]),
                getHash(20, nonNullExpected[1]),
                getHash(30, nonNullExpected[2]),
                getHash(40, nonNullExpected[3]));
    }

    @Test
    void testDictionaryHashesWithIdsOffset()
    {
        NullSafeHash hash = NullSafeHashCompiler.compileNullSafeHash(BIGINT, typeOperators);
        ValueBlock values = createLongsBlock(11L, null, 33L);
        assertThat(values.mayHaveNull()).isTrue();
        DictionaryBlock dictionary = (DictionaryBlock) DictionaryBlock.create(6, values, new int[] {0, 2, 0, 1, 2, 1})
                .getRegion(1, 4);
        assertThat(dictionary.getRawIdsOffset()).isEqualTo(1);
        long[] expected = positions(hash, values, 2, 0, 1, 2);

        long[] hashes = new long[4];
        hash.hashBatchedDictionary(dictionary, hashes, 0, 4);
        assertThat(hashes).containsExactly(expected);

        long[] combined = {1, 2, 3, 4};
        hash.hashBatchedDictionaryWithCombine(dictionary, combined, 0, 4);
        assertThat(combined).containsExactly(
                getHash(1, expected[0]),
                getHash(2, expected[1]),
                getHash(3, expected[2]),
                getHash(4, expected[3]));

        // Non-zero offset on top of non-zero idsOffset
        long[] subRegion = new long[2];
        hash.hashBatchedDictionary(dictionary, subRegion, 1, 2);
        assertThat(subRegion).containsExactly(expected[1], expected[2]);

        // Zero-length dictionary batched calls leave hashes untouched
        long[] untouched = {55, 66};
        hash.hashBatchedDictionary(dictionary, untouched, 4, 0);
        hash.hashBatchedDictionaryWithCombine(dictionary, untouched, 2, 0);
        assertThat(untouched).containsExactly(55, 66);

        // Dictionary over !mayHaveNull underlying value block
        ValueBlock nonNullValues = createLongsBlock(11L, 22L, 33L);
        assertThat(nonNullValues.mayHaveNull()).isFalse();
        DictionaryBlock nonNullDictionary = (DictionaryBlock) DictionaryBlock.create(5, nonNullValues, new int[] {2, 1, 0, 2, 1})
                .getRegion(1, 3);
        long[] nonNullExpected = positions(hash, nonNullValues, 1, 0, 2);

        long[] nonNullHashes = new long[3];
        hash.hashBatchedDictionary(nonNullDictionary, nonNullHashes, 0, 3);
        assertThat(nonNullHashes).containsExactly(nonNullExpected);

        long[] nonNullCombined = {5, 6, 7};
        hash.hashBatchedDictionaryWithCombine(nonNullDictionary, nonNullCombined, 0, 3);
        assertThat(nonNullCombined).containsExactly(
                getHash(5, nonNullExpected[0]),
                getHash(6, nonNullExpected[1]),
                getHash(7, nonNullExpected[2]));
    }

    @Test
    void testHashNonNullPositions()
    {
        NullSafeHash hash = NullSafeHashCompiler.compileNullSafeHash(BIGINT, typeOperators);
        ValueBlock block = createLongsBlock(11L, null, 33L, null, 55L);
        int[] nonNullPositions = {0, 2, 4};

        long[] hashes = {101, 102, 103, 104, 105};
        hash.hashNonNullPositions(block, hashes, nonNullPositions);
        assertThat(hashes).containsExactly(
                hash.hash(block, 0),
                102,
                hash.hash(block, 2),
                104,
                hash.hash(block, 4));

        long[] combined = {101, 102, 103, 104, 105};
        hash.hashNonNullPositionsWithCombine(block, combined, nonNullPositions);
        assertThat(combined).containsExactly(
                getHash(101, hash.hash(block, 0)),
                102,
                getHash(103, hash.hash(block, 2)),
                104,
                getHash(105, hash.hash(block, 4)));

        // Empty positions array leaves all slots untouched
        long[] untouched = {1, 2, 3, 4, 5};
        hash.hashNonNullPositions(block, untouched, new int[0]);
        hash.hashNonNullPositionsWithCombine(block, untouched, new int[0]);
        assertThat(untouched).containsExactly(1, 2, 3, 4, 5);
    }

    @Test
    void testHashNonNullPositionsDictionary()
    {
        NullSafeHash hash = NullSafeHashCompiler.compileNullSafeHash(BIGINT, typeOperators);
        ValueBlock values = createLongsBlock(11L, null, 33L);
        // Region [1..6) has underlying value indices: [0 (11L), 1 (null), 2 (33L), 1 (null), 0 (11L)]
        DictionaryBlock dictionary = (DictionaryBlock) DictionaryBlock.create(7, values, new int[] {1, 0, 1, 2, 1, 0, 2})
                .getRegion(1, 5);
        assertThat(dictionary.getRawIdsOffset()).isEqualTo(1);
        int[] nonNullPositions = {0, 2, 4};

        long[] hashes = {201, 202, 203, 204, 205};
        hash.hashNonNullPositionsDictionary(dictionary, hashes, nonNullPositions);
        assertThat(hashes).containsExactly(
                hash.hash(values, 0),
                202,
                hash.hash(values, 2),
                204,
                hash.hash(values, 0));

        long[] combined = {201, 202, 203, 204, 205};
        hash.hashNonNullPositionsDictionaryWithCombine(dictionary, combined, nonNullPositions);
        assertThat(combined).containsExactly(
                getHash(201, hash.hash(values, 0)),
                202,
                getHash(203, hash.hash(values, 2)),
                204,
                getHash(205, hash.hash(values, 0)));

        // Empty positions array leaves all slots untouched
        long[] untouched = {11, 12, 13, 14, 15};
        hash.hashNonNullPositionsDictionary(dictionary, untouched, new int[0]);
        hash.hashNonNullPositionsDictionaryWithCombine(dictionary, untouched, new int[0]);
        assertThat(untouched).containsExactly(11, 12, 13, 14, 15);
    }

    @Test
    void testBoundsChecksPrecedeAccess()
    {
        NullSafeHash hash = NullSafeHashCompiler.compileNullSafeHash(BIGINT, typeOperators);
        ValueBlock block = createLongsBlock(11L, 22L);
        DictionaryBlock dictionary = (DictionaryBlock) DictionaryBlock.create(3, block, new int[] {0, 1, 0})
                .getRegion(1, 2);

        assertThatThrownBy(() -> hash.hashBatched(block, new long[2], -1, 1))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> hash.hashBatched(block, new long[2], 0, -1))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> hash.hashBatched(block, new long[2], Integer.MAX_VALUE, 1))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> hash.hashBatched(block, new long[2], 1, Integer.MAX_VALUE))
                .isInstanceOf(IndexOutOfBoundsException.class);
        long[] shortHashes = {99L};
        assertThatThrownBy(() -> hash.hashBatched(block, shortHashes, 0, 2))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThat(shortHashes).containsExactly(99L);
        assertThatThrownBy(() -> hash.hashBatchedWithCombine(block, shortHashes, 0, 2))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThat(shortHashes).containsExactly(99L);

        assertThatThrownBy(() -> hash.hashBatchedDictionary(dictionary, new long[2], -1, 1))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> hash.hashBatchedDictionary(dictionary, new long[2], Integer.MAX_VALUE, 1))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> hash.hashBatchedDictionary(dictionary, shortHashes, 0, 2))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThat(shortHashes).containsExactly(99L);
        assertThatThrownBy(() -> hash.hashBatchedDictionaryWithCombine(dictionary, shortHashes, 0, 2))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThat(shortHashes).containsExactly(99L);

        assertThatThrownBy(() -> hash.hashNonNullPositions(block, new long[1], new int[0]))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> hash.hashNonNullPositionsWithCombine(block, new long[1], new int[0]))
                .isInstanceOf(IndexOutOfBoundsException.class);

        assertThatThrownBy(() -> hash.hashNonNullPositionsDictionary(dictionary, new long[1], new int[0]))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> hash.hashNonNullPositionsDictionaryWithCombine(dictionary, new long[1], new int[0]))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> hash.hashNonNullPositionsDictionary(dictionary, new long[2], new int[] {2}))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static long[] positions(NullSafeHash hash, ValueBlock block, int... positions)
    {
        long[] hashes = new long[positions.length];
        for (int index = 0; index < positions.length; index++) {
            hashes[index] = hash.hash(block, positions[index]);
        }
        return hashes;
    }
}
