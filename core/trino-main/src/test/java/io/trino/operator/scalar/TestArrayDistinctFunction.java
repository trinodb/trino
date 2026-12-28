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
package io.trino.operator.scalar;

import com.google.common.collect.ImmutableList;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.function.SelectedPositions;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.ColumnarProjectionAssertions;
import io.trino.sql.gen.ColumnarProjectionAssertions.Input;
import io.trino.sql.ir.Reference;
import io.trino.type.BlockTypeOperators;
import io.trino.type.BlockTypeOperators.BlockPositionHashCode;
import io.trino.type.BlockTypeOperators.BlockPositionIsIdentical;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createArrayBigintBlock;
import static io.trino.spi.function.SelectedPositions.positionsList;
import static io.trino.spi.function.SelectedPositions.positionsRange;
import static io.trino.spi.type.BigintType.BIGINT;
import static org.assertj.core.api.Assertions.assertThat;

public class TestArrayDistinctFunction
{
    private static final ArrayType BIGINT_ARRAY = new ArrayType(BIGINT);
    private static final BlockTypeOperators BLOCK_TYPE_OPERATORS = new BlockTypeOperators(new TypeOperators());
    private static final BlockPositionIsIdentical BIGINT_IDENTICAL = BLOCK_TYPE_OPERATORS.getIdenticalOperator(BIGINT);
    private static final BlockPositionHashCode BIGINT_HASH_CODE = BLOCK_TYPE_OPERATORS.getHashCodeOperator(BIGINT);
    private static final ColumnarProjectionAssertions COLUMNAR = new ColumnarProjectionAssertions(new TestingFunctionResolution());

    @Test
    public void testBigintSmallLengthsNullsAndSentinels()
    {
        Block input = arrays(
                null,
                ImmutableList.of(),
                ImmutableList.of(42L),
                ImmutableList.of(0L),
                Arrays.asList((Long) null),
                ImmutableList.of(Long.MIN_VALUE),
                ImmutableList.of(Long.MAX_VALUE),
                // length == 2 fast path combinations
                Arrays.asList(null, null),
                Arrays.asList(null, 0L),
                Arrays.asList(0L, null),
                ImmutableList.of(0L, 0L),
                ImmutableList.of(Long.MIN_VALUE, Long.MIN_VALUE),
                ImmutableList.of(Long.MIN_VALUE, Long.MAX_VALUE),
                ImmutableList.of(5L, 5L),
                ImmutableList.of(5L, 6L),
                Arrays.asList(null, 5L),
                Arrays.asList(5L, null),
                // length == 3 hash set combinations including 0L sentinel and SQL NULL
                Arrays.asList(0L, null, 0L),
                Arrays.asList(null, 0L, null),
                Arrays.asList(null, null, null),
                ImmutableList.of(0L, 0L, 0L),
                ImmutableList.of(Long.MIN_VALUE, 0L, Long.MAX_VALUE),
                ImmutableList.of(Long.MIN_VALUE, Long.MAX_VALUE, Long.MIN_VALUE),
                Arrays.asList(1L, 0L, null));

        Block expected = arrays(
                null,
                ImmutableList.of(),
                ImmutableList.of(42L),
                ImmutableList.of(0L),
                Arrays.asList((Long) null),
                ImmutableList.of(Long.MIN_VALUE),
                ImmutableList.of(Long.MAX_VALUE),
                Arrays.asList((Long) null),
                Arrays.asList(null, 0L),
                Arrays.asList(0L, null),
                ImmutableList.of(0L),
                ImmutableList.of(Long.MIN_VALUE),
                ImmutableList.of(Long.MIN_VALUE, Long.MAX_VALUE),
                ImmutableList.of(5L),
                ImmutableList.of(5L, 6L),
                Arrays.asList(null, 5L),
                Arrays.asList(5L, null),
                Arrays.asList(0L, null),
                Arrays.asList(null, 0L),
                Arrays.asList((Long) null),
                ImmutableList.of(0L),
                ImmutableList.of(Long.MIN_VALUE, 0L, Long.MAX_VALUE),
                ImmutableList.of(Long.MIN_VALUE, Long.MAX_VALUE),
                Arrays.asList(1L, 0L, null));

        Block actual = distinctColumnar(input);
        assertBlockEquals(BIGINT_ARRAY, actual, expected);
        assertParityWithGenericAndScalar(input);
    }

    @Test
    public void testNoDuplicatesReturnsInputUnchanged()
    {
        Block input = arrays(
                null,
                ImmutableList.of(),
                ImmutableList.of(0L),
                Arrays.asList((Long) null),
                Arrays.asList(0L, null),
                Arrays.asList(null, 0L),
                ImmutableList.of(Long.MIN_VALUE, Long.MAX_VALUE),
                Arrays.asList(Long.MIN_VALUE, 0L, null, Long.MAX_VALUE),
                ImmutableList.of(1L, 2L, 3L));

        Block result = distinctColumnar(input);
        assertThat(result).isSameAs(input);
        assertParityWithGenericAndScalar(input);
    }

    @Test
    public void testZeroSentinelResetAcrossBucketReuse()
    {
        // Repeatedly exercise 0L (fastutil's internal null-key sentinel) and SQL NULL across bucket sizes,
        // including a leading spike, exact bucket boundaries (3, 4, 6, 7, 12, 13, 24, 25, 12288, 12289),
        // large-set re-acquisition after smaller rows, and large-set replacement across different sizes.
        int[] lengths = {
                15_000, 0, 1, 2, 3, 3, 3, 4, 6, 7, 12, 13, 24, 25,
                12_288, 12_288, 12_289, 12_289, 20_000, 20_000,
                3, 3, 12_289, 25_000, 3, 25_000, 15_000, 0, 1, 2, 3,
        };
        ArrayBlockBuilder builder = BIGINT_ARRAY.createBlockBuilder(null, lengths.length * 2);
        for (int idx = 0; idx < lengths.length; idx++) {
            int length = lengths[idx];
            // First row exercises 0L, NULL, Long.MIN_VALUE, and (for length > 3) Long.MAX_VALUE and duplicates
            builder.buildEntry(elements -> {
                for (int i = 0; i < length; i++) {
                    if (i == 0) {
                        BIGINT.writeLong(elements, 0L);
                    }
                    else if (i == 1) {
                        elements.appendNull();
                    }
                    else if (i == 2) {
                        BIGINT.writeLong(elements, Long.MIN_VALUE);
                    }
                    else if (i == length - 1) {
                        BIGINT.writeLong(elements, Long.MAX_VALUE);
                    }
                    else if (i % 5 == 0) {
                        BIGINT.writeLong(elements, 0L);
                    }
                    else if (i % 7 == 0) {
                        elements.appendNull();
                    }
                    else {
                        BIGINT.writeLong(elements, i % 11);
                    }
                }
            });
            // Second row in the same bucket alternates between all-null rows (leaving the set empty for the
            // next row) and distinct rows starting with 0L (verifying clear() resets fastutil's 0L sentinel)
            boolean allNulls = idx % 2 == 0;
            builder.buildEntry(elements -> {
                if (allNulls) {
                    for (int i = 0; i < length; i++) {
                        elements.appendNull();
                    }
                }
                else {
                    for (int i = 0; i < length; i++) {
                        BIGINT.writeLong(elements, i == 0 ? 0L : (long) i * 2 + 1);
                    }
                }
            });
        }
        Block input = builder.build();
        assertParityWithGenericAndScalar(input);
    }

    @Test
    public void testSelectedPositionsAndEncodedBlocks()
    {
        Block input = arrays(
                Arrays.asList(1L, 1L, 2L),
                null,
                Arrays.asList(0L, null),
                Arrays.asList(null, null),
                Arrays.asList(3L, 4L, 3L, 0L, null, 0L));

        // SelectedPositions subset in non-monotonic order
        SelectedPositions subset = positionsList(new int[] {4, 1, 3, 2}, 0, 4);
        Block subsetResult = ArrayDistinctFunction.distinctColumnar(BIGINT, BIGINT_ARRAY, BIGINT_IDENTICAL, BIGINT_HASH_CODE, subset, input);
        assertBlockEquals(
                BIGINT_ARRAY,
                subsetResult,
                arrays(
                        Arrays.asList(3L, 4L, 0L, null),
                        null,
                        Arrays.asList((Long) null),
                        Arrays.asList(0L, null)));

        // Dictionary-encoded input
        Block dictionary = DictionaryBlock.create(4, input, new int[] {4, 3, 1, 0});
        assertParityWithGenericAndScalar(dictionary);

        // Region slice input
        assertParityWithGenericAndScalar(input.getRegion(1, 3));

        // RunLengthEncodedBlock (null and non-null)
        Block nullRle = RunLengthEncodedBlock.create(BIGINT_ARRAY, null, 5);
        Block nullRleResult = distinctColumnar(nullRle);
        assertBlockEquals(BIGINT_ARRAY, nullRleResult, nullRle);

        Block nonNullRle = RunLengthEncodedBlock.create(input.getSingleValueBlock(4), 4);
        assertParityWithGenericAndScalar(nonNullRle);
    }

    private static Block distinctColumnar(Block input)
    {
        return ArrayDistinctFunction.distinctColumnar(
                BIGINT,
                BIGINT_ARRAY,
                BIGINT_IDENTICAL,
                BIGINT_HASH_CODE,
                positionsRange(0, input.getPositionCount()),
                input);
    }

    private static void assertParityWithGenericAndScalar(Block input)
    {
        // Verify columnar matches scalar via ColumnarProjectionAssertions
        COLUMNAR.assertEquivalent(
                COLUMNAR.function("array_distinct", new Reference(BIGINT_ARRAY, "input")),
                new Input("input", BIGINT_ARRAY, input));

        // Also verify direct parity with the generic BlockSet-based distinct() path row by row
        ArrayDistinctFunction function = new ArrayDistinctFunction(BIGINT);
        Block columnarResult = distinctColumnar(input);
        assertThat(columnarResult.getPositionCount()).isEqualTo(input.getPositionCount());
        for (int i = 0; i < input.getPositionCount(); i++) {
            if (input.isNull(i)) {
                assertThat(columnarResult.isNull(i)).isTrue();
                continue;
            }
            assertThat(columnarResult.isNull(i)).isFalse();
            Block expectedElementBlock = function.distinct(BIGINT_IDENTICAL, BIGINT_HASH_CODE, BIGINT_ARRAY.getObject(input, i));
            Block actualElementBlock = BIGINT_ARRAY.getObject(columnarResult, i);
            assertBlockEquals(BIGINT, actualElementBlock, expectedElementBlock);
        }
    }

    @SafeVarargs
    private static Block arrays(List<Long>... values)
    {
        List<List<Long>> list = new ArrayList<>(values.length);
        list.addAll(Arrays.asList(values));
        return createArrayBigintBlock(list);
    }
}
