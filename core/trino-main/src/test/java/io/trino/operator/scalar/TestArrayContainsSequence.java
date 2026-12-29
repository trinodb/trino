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

import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.sql.query.QueryAssertions;
import io.trino.type.BlockTypeOperators;
import io.trino.type.BlockTypeOperators.BlockPositionIsIdentical;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.Random;
import java.util.StringJoiner;
import java.util.concurrent.atomic.AtomicLong;

import static io.trino.block.BlockAssertions.createLongRepeatBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.operator.scalar.ArrayContainsSequence.KMP_MIN_WASTED_COMPARISONS;
import static io.trino.spi.type.BigintType.BIGINT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestArrayContainsSequence
{
    private static final BlockTypeOperators BLOCK_TYPE_OPERATORS = new BlockTypeOperators();

    private QueryAssertions assertions;

    @BeforeAll
    public void init()
    {
        assertions = new QueryAssertions();
    }

    @AfterAll
    public void teardown()
    {
        assertions.close();
        assertions = null;
    }

    @Test
    public void testBasic()
    {
        assertThat(assertions.function("contains_sequence", "ARRAY[1, 2, 3, 4, 5, 6]", "ARRAY[1, 2]"))
                .isEqualTo(true);

        assertThat(assertions.function("contains_sequence", "ARRAY[1, 2, 3, 4, 5, 6]", "ARRAY[3, 4]"))
                .isEqualTo(true);

        assertThat(assertions.function("contains_sequence", "ARRAY[1, 2, 3, 4, 5, 6]", "ARRAY[5, 6]"))
                .isEqualTo(true);

        assertThat(assertions.function("contains_sequence", "ARRAY[1, 2, 3, 4, 5, 6]", "ARRAY[1, 2, 4]"))
                .isEqualTo(false);

        assertThat(assertions.function("contains_sequence", "ARRAY[1, 2, 3, NULL, 4, 5, 6]", "ARRAY[3, NULL, 4]"))
                .isEqualTo(true);

        assertThat(assertions.function("contains_sequence", "ARRAY[1, 2, 3, 4, 5, 6]", "ARRAY[1, 2, 3, 4, 5, 6]"))
                .isEqualTo(true);

        assertThat(assertions.function("contains_sequence", "ARRAY[1, 2, 3, 4, 5, 6]", "ARRAY[]"))
                .isEqualTo(true);

        assertThat(assertions.function("contains_sequence", "ARRAY['1', '2', '3']", "ARRAY['1', '2']"))
                .isEqualTo(true);

        assertThat(assertions.function("contains_sequence", "ARRAY[1.1, 2.2, 3.3]", "ARRAY[1.1, 2.2]"))
                .isEqualTo(true);

        assertThat(assertions.function("contains_sequence", "ARRAY[ARRAY[1,2], ARRAY[3], ARRAY[4,5]]", "ARRAY[ARRAY[1,2], ARRAY[3]]"))
                .isEqualTo(true);

        assertThat(assertions.function("contains_sequence", "ARRAY[ARRAY[1,2], ARRAY[3], ARRAY[4,5]]", "ARRAY[ARRAY[1,2], ARRAY[4]]"))
                .isEqualTo(false);

        for (int i = 1; i <= 6; i++) {
            assertThat(assertions.function("contains_sequence", "ARRAY[1, 2, 3, 4, 5, 6]", "ARRAY[%d]".formatted(i)))
                    .isEqualTo(true);
        }

        assertThat(assertions.function("contains_sequence", "ARRAY[1, 2, 3]", "ARRAY[2, 3]"))
                .neverFails();
        assertThat(assertions.function("contains_sequence", "ARRAY[ARRAY[1, NULL], ARRAY[3]]", "ARRAY[ARRAY[1, NULL]]"))
                .neverFails();
        assertThat(assertions.function("contains_sequence", "ARRAY[ROW(1, NULL), ROW(1, 2), ROW(2, NULL)]", "ARRAY[ROW(1, 2)]"))
                .neverFails();
    }

    @Test
    public void testBoundaryAndKmpCases()
    {
        // Empty and length boundary cases
        assertThat(assertions.function("contains_sequence", "ARRAY[]", "ARRAY[]"))
                .isEqualTo(true);
        assertThat(assertions.function("contains_sequence", "CAST(ARRAY[] AS ARRAY(INTEGER))", "ARRAY[1]"))
                .isEqualTo(false);
        assertThat(assertions.function("contains_sequence", "ARRAY[1, 2]", "ARRAY[1, 2, 3]"))
                .isEqualTo(false);
        assertThat(assertions.function("contains_sequence", "CAST(NULL AS ARRAY(INTEGER))", "ARRAY[1]"))
                .isNull();
        assertThat(assertions.function("contains_sequence", "ARRAY[1]", "CAST(NULL AS ARRAY(INTEGER))"))
                .isNull();

        // Repetitive SQL queries exercising lazy KMP end-to-end
        assertThat(assertions.function("contains_sequence", "repeat(1, 200)", "concat(repeat(1, 50), ARRAY[2])"))
                .isEqualTo(false);
        assertThat(assertions.function("contains_sequence", "concat(repeat(1, 200), ARRAY[2])", "concat(repeat(1, 50), ARRAY[2])"))
                .isEqualTo(true);

        // Match starts at position 9, inside the 16 elements already matched when switching to KMP
        assertThat(assertions.function(
                "contains_sequence",
                "concat(repeat(1, 7), ARRAY[2], repeat(1, 8), ARRAY[2], repeat(1, 8), ARRAY[3])",
                "concat(repeat(1, 7), ARRAY[2], repeat(1, 8), ARRAY[3])"))
                .isEqualTo(true);

        // Prefix-table pattern self-comparison must not fail on map keys containing NULL
        assertThat(assertions.query(
                """
                SELECT contains_sequence(repeat(CAST(NULL AS map(array(integer), integer)), 21), ARRAY[NULL, m, NULL, m, NULL])
                FROM (VALUES (map_from_entries(ARRAY[ROW(ARRAY[CAST(NULL AS integer)], 1)]))) AS t(m)
                """))
                .matches("VALUES false");
    }

    @Test
    public void testOracleFuzz()
    {
        Random random = new Random(20261229L);
        BlockPositionIsIdentical bigintIdentical = BLOCK_TYPE_OPERATORS.getIdenticalOperator(BIGINT);

        // Seeded randomized fuzzing across small alphabets (with nulls) and array slices
        for (int trial = 0; trial < 400; trial++) {
            int arrayLength = trial < 80 ? random.nextInt(15) : 15 + random.nextInt(150);
            int valueLength = trial < 80 ? random.nextInt(10) : random.nextInt(60);
            int alphabetSize = switch (trial % 4) {
                case 0 -> 1;
                case 1 -> 2;
                case 2 -> 3;
                default -> 6;
            };

            Block array = buildRandomBigintBlock(random, arrayLength, alphabetSize);
            Block pattern = buildRandomBigintBlock(random, valueLength, alphabetSize);
            assertMatchesNaiveOracle(bigintIdentical, "trial %d (random)".formatted(trial), array, pattern);

            if (valueLength > 0 && valueLength <= arrayLength) {
                int sliceStart = random.nextInt(arrayLength - valueLength + 1);
                Block slicePattern = array.getRegion(sliceStart, valueLength);
                assertMatchesNaiveOracle(bigintIdentical, "trial %d (slice start=%d)".formatted(trial, sliceStart), array, slicePattern);
            }
        }

        // Targeted periodic & partial-match boundary patterns (around threshold and near-end matches)
        for (int period = 1; period <= 7; period++) {
            Block periodicArray = buildPeriodicBigintBlock(200, period, false);
            Block modifiedEndArray = buildPeriodicBigintBlock(200, period, true);
            for (int patternLength : new int[] {1, 2, 3, 4, 15, 16, 17, 32, 64}) {
                Block pattern = buildPeriodicBigintBlock(patternLength, period, true);
                assertMatchesNaiveOracle(
                        bigintIdentical,
                        "periodic(period=%d, patternLength=%d, modifiedEnd=false)".formatted(period, patternLength),
                        periodicArray,
                        pattern);
                assertMatchesNaiveOracle(
                        bigintIdentical,
                        "periodic(period=%d, patternLength=%d, modifiedEnd=true)".formatted(period, patternLength),
                        modifiedEndArray,
                        pattern);
            }
        }
    }

    @Test
    public void testLinearComplexity()
    {
        BlockPositionIsIdentical bigintIdentical = BLOCK_TYPE_OPERATORS.getIdenticalOperator(BIGINT);

        // 50k repetitive array of 1s vs 10k pattern [1, ..., 1, 2] (no match)
        // Naive requires ~400,010,000 comparisons; lazy KMP must stay O(N + M)
        int arrayLength = 50_000;
        int patternLength = 10_000;
        Block repetitiveArray = createLongRepeatBlock(1, arrayLength);
        Block pattern = buildRepeatedThenValueBlock(patternLength, 1L, 2L);

        AtomicLong comparisons = new AtomicLong();
        BlockPositionIsIdentical counting = (left, leftPosition, right, rightPosition) -> {
            comparisons.incrementAndGet();
            return bigintIdentical.isIdentical(left, leftPosition, right, rightPosition);
        };
        assertThat(ArrayContainsSequence.containsSequence(counting, repetitiveArray, pattern)).isFalse();
        assertThat(comparisons.get()).isLessThanOrEqualTo(maxKmpComparisons(arrayLength, patternLength));

        // 50k repetitive array with match at the very end [1, ..., 1, 2]
        Block matchAtEndArray = buildRepeatedThenValueBlock(arrayLength, 1L, 2L);
        comparisons.set(0);
        assertThat(ArrayContainsSequence.containsSequence(counting, matchAtEndArray, pattern)).isTrue();
        assertThat(comparisons.get()).isLessThanOrEqualTo(maxKmpComparisons(arrayLength, patternLength));

        // Short repetitive pattern [1, 1, 1, 2] inside 50k array of 1s
        Block shortPattern = buildRepeatedThenValueBlock(4, 1L, 2L);
        comparisons.set(0);
        assertThat(ArrayContainsSequence.containsSequence(counting, repetitiveArray, shortPattern)).isFalse();
        assertThat(comparisons.get()).isLessThanOrEqualTo(maxKmpComparisons(arrayLength, 4));

        // Periodic pattern (0, 1, 2, 3, 4) repeated, with the last pattern element changed to 15
        Block periodicArray = buildPeriodicBigintBlock(arrayLength, 5, false);
        Block periodicPattern = buildPeriodicBigintBlock(patternLength, 5, true);
        comparisons.set(0);
        assertThat(ArrayContainsSequence.containsSequence(counting, periodicArray, periodicPattern)).isFalse();
        assertThat(comparisons.get()).isLessThanOrEqualTo(maxKmpComparisons(arrayLength, patternLength));

        // Control: distinct array stays on the linear fast path without building the prefix table
        Block distinctArray = createLongSequenceBlock(0, 10_000);
        Block distinctPattern = createLongsBlock(9_997, 9_998, 9_999);
        comparisons.set(0);
        assertThat(ArrayContainsSequence.containsSequence(counting, distinctArray, distinctPattern)).isTrue();
        assertThat(comparisons.get()).isLessThanOrEqualTo(10_000L);
    }

    private static long maxKmpComparisons(int arrayLength, int patternLength)
    {
        return 2L * arrayLength + 3L * patternLength + KMP_MIN_WASTED_COMPARISONS;
    }

    private static void assertMatchesNaiveOracle(BlockPositionIsIdentical identical, String description, Block arrayBlock, Block value)
    {
        boolean expected = naiveContainsSequence(identical, arrayBlock, value);
        Boolean actual = ArrayContainsSequence.containsSequence(identical, arrayBlock, value);
        assertThat(actual)
                .as("%s: arrayLength=%d, valueLength=%d, array=%s, value=%s",
                        description,
                        arrayBlock.getPositionCount(),
                        value.getPositionCount(),
                        formatBigintBlock(arrayBlock),
                        formatBigintBlock(value))
                .isEqualTo(expected);
    }

    private static boolean naiveContainsSequence(BlockPositionIsIdentical identical, Block arrayBlock, Block value)
    {
        int arrayLimit = arrayBlock.getPositionCount() - value.getPositionCount();
        for (int arrayPosition = 0; arrayPosition <= arrayLimit; arrayPosition++) {
            boolean match = true;
            for (int valuePosition = 0; valuePosition < value.getPositionCount(); valuePosition++) {
                if (!identical.isIdentical(arrayBlock, arrayPosition + valuePosition, value, valuePosition)) {
                    match = false;
                    break;
                }
            }
            if (match) {
                return true;
            }
        }
        return false;
    }

    private static String formatBigintBlock(Block block)
    {
        StringJoiner joiner = new StringJoiner(", ", "[", "]");
        for (int i = 0; i < block.getPositionCount(); i++) {
            joiner.add(block.isNull(i) ? "NULL" : Long.toString(BIGINT.getLong(block, i)));
        }
        return joiner.toString();
    }

    private static Block buildRandomBigintBlock(Random random, int length, int alphabetSize)
    {
        BlockBuilder builder = BIGINT.createFixedSizeBlockBuilder(length);
        for (int i = 0; i < length; i++) {
            int pick = random.nextInt(alphabetSize + 1);
            if (pick == alphabetSize) {
                builder.appendNull();
            }
            else {
                BIGINT.writeLong(builder, pick);
            }
        }
        return builder.build();
    }

    private static Block buildRepeatedThenValueBlock(int length, long prefixValue, long lastValue)
    {
        BlockBuilder builder = BIGINT.createFixedSizeBlockBuilder(length);
        for (int i = 0; i < length - 1; i++) {
            BIGINT.writeLong(builder, prefixValue);
        }
        BIGINT.writeLong(builder, lastValue);
        return builder.build();
    }

    private static Block buildPeriodicBigintBlock(int length, int period, boolean changeLastElement)
    {
        BlockBuilder builder = BIGINT.createFixedSizeBlockBuilder(length);
        for (int i = 0; i < length; i++) {
            if (changeLastElement && i == length - 1) {
                BIGINT.writeLong(builder, period + 10L);
            }
            else {
                BIGINT.writeLong(builder, i % period);
            }
        }
        return builder.build();
    }
}
