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
package io.trino.operator.window;

import com.google.common.collect.ImmutableList;
import io.trino.operator.PagesIndex;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.ValueWindowFunction;
import io.trino.spi.function.WindowFunction;
import io.trino.sql.planner.plan.FrameExclusion;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.function.IntFunction;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.MaterializedResult.resultBuilder;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static org.assertj.core.api.Assertions.assertThat;

public class TestFirstValueFunction
        extends AbstractTestWindowFunction
{
    @Test
    public void testFirstValueUnbounded()
    {
        assertWindowQuery("first_value(orderdate) OVER (PARTITION BY orderstatus ORDER BY orderkey)",
                resultBuilder(INTEGER, VARCHAR, VARCHAR)
                        .row(3, "F", "1993-10-14")
                        .row(5, "F", "1993-10-14")
                        .row(6, "F", "1993-10-14")
                        .row(33, "F", "1993-10-14")
                        .row(1, "O", "1996-01-02")
                        .row(2, "O", "1996-01-02")
                        .row(4, "O", "1996-01-02")
                        .row(7, "O", "1996-01-02")
                        .row(32, "O", "1996-01-02")
                        .row(34, "O", "1996-01-02")
                        .build());
        assertWindowQueryWithNulls("first_value(orderdate) OVER (PARTITION BY orderstatus ORDER BY orderkey)",
                resultBuilder(BIGINT, VARCHAR, VARCHAR)
                        .row(3L, "F", "1993-10-14")
                        .row(5L, "F", "1993-10-14")
                        .row(6L, "F", "1993-10-14")
                        .row(null, "F", "1993-10-14")
                        .row(34L, "O", "1998-07-21")
                        .row(null, "O", "1998-07-21")
                        .row(1L, null, null)
                        .row(7L, null, null)
                        .row(null, null, null)
                        .row(null, null, null)
                        .build());

        assertWindowQuery("first_value(orderkey) OVER (PARTITION BY orderstatus ORDER BY orderkey)",
                resultBuilder(INTEGER, VARCHAR, INTEGER)
                        .row(3, "F", 3)
                        .row(5, "F", 3)
                        .row(6, "F", 3)
                        .row(33, "F", 3)
                        .row(1, "O", 1)
                        .row(2, "O", 1)
                        .row(4, "O", 1)
                        .row(7, "O", 1)
                        .row(32, "O", 1)
                        .row(34, "O", 1)
                        .build());
        assertWindowQueryWithNulls("first_value(orderkey) OVER (PARTITION BY orderstatus ORDER BY orderkey)",
                resultBuilder(BIGINT, VARCHAR, BIGINT)
                        .row(3L, "F", 3L)
                        .row(5L, "F", 3L)
                        .row(6L, "F", 3L)
                        .row(null, "F", 3L)
                        .row(34L, "O", 34L)
                        .row(null, "O", 34L)
                        .row(1L, null, 1L)
                        .row(7L, null, 1L)
                        .row(null, null, 1L)
                        .row(null, null, 1L)
                        .build());

        // Timestamp
        assertWindowQuery("date_format(first_value(cast(orderdate as TIMESTAMP)) OVER (PARTITION BY orderstatus ORDER BY orderkey), '%Y-%m-%d')",
                resultBuilder(INTEGER, VARCHAR, VARCHAR)
                        .row(3, "F", "1993-10-14")
                        .row(5, "F", "1993-10-14")
                        .row(6, "F", "1993-10-14")
                        .row(33, "F", "1993-10-14")
                        .row(1, "O", "1996-01-02")
                        .row(2, "O", "1996-01-02")
                        .row(4, "O", "1996-01-02")
                        .row(7, "O", "1996-01-02")
                        .row(32, "O", "1996-01-02")
                        .row(34, "O", "1996-01-02")
                        .build());
    }

    @Test
    public void testFirstValueBounded()
    {
        assertWindowQuery(
                "first_value(orderkey) OVER (PARTITION BY orderstatus ORDER BY orderkey " +
                        "ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING)",
                resultBuilder(INTEGER, VARCHAR, INTEGER)
                        .row(3, "F", 3)
                        .row(5, "F", 3)
                        .row(6, "F", 3)
                        .row(33, "F", 5)
                        .row(1, "O", 1)
                        .row(2, "O", 1)
                        .row(4, "O", 1)
                        .row(7, "O", 2)
                        .row(32, "O", 4)
                        .row(34, "O", 7)
                        .build());
        assertWindowQueryWithNulls(
                "first_value(orderkey) OVER (PARTITION BY orderstatus ORDER BY orderkey " +
                        "ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING)",
                resultBuilder(BIGINT, VARCHAR, BIGINT)
                        .row(3L, "F", 3L)
                        .row(5L, "F", 3L)
                        .row(6L, "F", 3L)
                        .row(null, "F", 5L)
                        .row(34L, "O", 34L)
                        .row(null, "O", 34L)
                        .row(1L, null, 1L)
                        .row(7L, null, 1L)
                        .row(null, null, 1L)
                        .row(null, null, 7L)
                        .build());
    }

    @Test
    public void testFirstValueUnboundedIgnoreNulls()
    {
        assertWindowQuery("first_value(orderdate) IGNORE NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey)",
                resultBuilder(INTEGER, VARCHAR, VARCHAR)
                        .row(3, "F", "1993-10-14")
                        .row(5, "F", "1993-10-14")
                        .row(6, "F", "1993-10-14")
                        .row(33, "F", "1993-10-14")
                        .row(1, "O", "1996-01-02")
                        .row(2, "O", "1996-01-02")
                        .row(4, "O", "1996-01-02")
                        .row(7, "O", "1996-01-02")
                        .row(32, "O", "1996-01-02")
                        .row(34, "O", "1996-01-02")
                        .build());
        assertWindowQueryWithNulls("first_value(orderdate) IGNORE NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey)",
                resultBuilder(BIGINT, VARCHAR, VARCHAR)
                        .row(3L, "F", "1993-10-14")
                        .row(5L, "F", "1993-10-14")
                        .row(6L, "F", "1993-10-14")
                        .row(null, "F", "1993-10-14")
                        .row(34L, "O", "1998-07-21")
                        .row(null, "O", "1998-07-21")
                        .row(1L, null, null)
                        .row(7L, null, "1996-01-10")
                        .row(null, null, "1996-01-10")
                        .row(null, null, "1996-01-10")
                        .build());
        assertWindowQueryWithNulls(
                "first_value(orderdate) IGNORE NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey " +
                        "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)",
                resultBuilder(BIGINT, VARCHAR, VARCHAR)
                        .row(3L, "F", "1993-10-14")
                        .row(5L, "F", "1993-10-14")
                        .row(6L, "F", "1993-10-14")
                        .row(null, "F", "1993-10-14")
                        .row(34L, "O", "1998-07-21")
                        .row(null, "O", "1998-07-21")
                        .row(1L, null, "1996-01-10")
                        .row(7L, null, "1996-01-10")
                        .row(null, null, "1996-01-10")
                        .row(null, null, "1996-01-10")
                        .build());

        assertWindowQuery("first_value(orderkey) IGNORE NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey)",
                resultBuilder(INTEGER, VARCHAR, INTEGER)
                        .row(3, "F", 3)
                        .row(5, "F", 3)
                        .row(6, "F", 3)
                        .row(33, "F", 3)
                        .row(1, "O", 1)
                        .row(2, "O", 1)
                        .row(4, "O", 1)
                        .row(7, "O", 1)
                        .row(32, "O", 1)
                        .row(34, "O", 1)
                        .build());
        assertWindowQueryWithNulls("first_value(orderkey) IGNORE NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey)",
                resultBuilder(BIGINT, VARCHAR, BIGINT)
                        .row(3L, "F", 3L)
                        .row(5L, "F", 3L)
                        .row(6L, "F", 3L)
                        .row(null, "F", 3L)
                        .row(34L, "O", 34L)
                        .row(null, "O", 34L)
                        .row(1L, null, 1L)
                        .row(7L, null, 1L)
                        .row(null, null, 1L)
                        .row(null, null, 1L)
                        .build());
        assertWindowQueryWithNulls(
                "first_value(orderkey) IGNORE NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey NULLS FIRST " +
                        "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)",
                resultBuilder(BIGINT, VARCHAR, BIGINT)
                        .row(null, "F", 3L)
                        .row(3L, "F", 3L)
                        .row(5L, "F", 3L)
                        .row(6L, "F", 3L)
                        .row(null, "O", 34L)
                        .row(34L, "O", 34L)
                        .row(null, null, 1L)
                        .row(null, null, 1L)
                        .row(1L, null, 1L)
                        .row(7L, null, 1L)
                        .build());

        // Timestamp
        assertWindowQuery("date_format(first_value(cast(orderdate as TIMESTAMP)) IGNORE NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey), '%Y-%m-%d')",
                resultBuilder(INTEGER, VARCHAR, VARCHAR)
                        .row(3, "F", "1993-10-14")
                        .row(5, "F", "1993-10-14")
                        .row(6, "F", "1993-10-14")
                        .row(33, "F", "1993-10-14")
                        .row(1, "O", "1996-01-02")
                        .row(2, "O", "1996-01-02")
                        .row(4, "O", "1996-01-02")
                        .row(7, "O", "1996-01-02")
                        .row(32, "O", "1996-01-02")
                        .row(34, "O", "1996-01-02")
                        .build());
    }

    @Test
    public void testFirstValueBoundedIgnoreNulls()
    {
        assertWindowQuery(
                "first_value(orderkey) IGNORE NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey " +
                        "ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING)",
                resultBuilder(INTEGER, VARCHAR, INTEGER)
                        .row(3, "F", 3)
                        .row(5, "F", 3)
                        .row(6, "F", 3)
                        .row(33, "F", 5)
                        .row(1, "O", 1)
                        .row(2, "O", 1)
                        .row(4, "O", 1)
                        .row(7, "O", 2)
                        .row(32, "O", 4)
                        .row(34, "O", 7)
                        .build());
        assertWindowQueryWithNulls(
                "first_value(orderkey) IGNORE NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey NULLS FIRST " +
                        "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)",
                resultBuilder(BIGINT, VARCHAR, BIGINT)
                        .row(null, "F", 3L)
                        .row(3L, "F", 3L)
                        .row(5L, "F", 3L)
                        .row(6L, "F", 5L)
                        .row(null, "O", 34L)
                        .row(34L, "O", 34L)
                        .row(null, null, null)
                        .row(null, null, 1L)
                        .row(1L, null, 1L)
                        .row(7L, null, 1L)
                        .build());
    }

    @Test
    public void testFirstValueUnboundedRespectNulls()
    {
        assertWindowQuery("first_value(orderdate) RESPECT NULLS  OVER (PARTITION BY orderstatus ORDER BY orderkey)",
                resultBuilder(INTEGER, VARCHAR, VARCHAR)
                        .row(3, "F", "1993-10-14")
                        .row(5, "F", "1993-10-14")
                        .row(6, "F", "1993-10-14")
                        .row(33, "F", "1993-10-14")
                        .row(1, "O", "1996-01-02")
                        .row(2, "O", "1996-01-02")
                        .row(4, "O", "1996-01-02")
                        .row(7, "O", "1996-01-02")
                        .row(32, "O", "1996-01-02")
                        .row(34, "O", "1996-01-02")
                        .build());
        assertWindowQueryWithNulls("first_value(orderdate) RESPECT NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey)",
                resultBuilder(BIGINT, VARCHAR, VARCHAR)
                        .row(3L, "F", "1993-10-14")
                        .row(5L, "F", "1993-10-14")
                        .row(6L, "F", "1993-10-14")
                        .row(null, "F", "1993-10-14")
                        .row(34L, "O", "1998-07-21")
                        .row(null, "O", "1998-07-21")
                        .row(1L, null, null)
                        .row(7L, null, null)
                        .row(null, null, null)
                        .row(null, null, null)
                        .build());
        assertWindowQueryWithNulls(
                "first_value(orderdate) RESPECT NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey " +
                        "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)",
                resultBuilder(BIGINT, VARCHAR, VARCHAR)
                        .row(3L, "F", "1993-10-14")
                        .row(5L, "F", "1993-10-14")
                        .row(6L, "F", "1993-10-14")
                        .row(null, "F", "1993-10-14")
                        .row(34L, "O", "1998-07-21")
                        .row(null, "O", "1998-07-21")
                        .row(1L, null, null)
                        .row(7L, null, null)
                        .row(null, null, null)
                        .row(null, null, null)
                        .build());

        assertWindowQuery("first_value(orderkey) RESPECT NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey)",
                resultBuilder(INTEGER, VARCHAR, INTEGER)
                        .row(3, "F", 3)
                        .row(5, "F", 3)
                        .row(6, "F", 3)
                        .row(33, "F", 3)
                        .row(1, "O", 1)
                        .row(2, "O", 1)
                        .row(4, "O", 1)
                        .row(7, "O", 1)
                        .row(32, "O", 1)
                        .row(34, "O", 1)
                        .build());
        assertWindowQueryWithNulls("first_value(orderkey) RESPECT NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey)",
                resultBuilder(BIGINT, VARCHAR, BIGINT)
                        .row(3L, "F", 3L)
                        .row(5L, "F", 3L)
                        .row(6L, "F", 3L)
                        .row(null, "F", 3L)
                        .row(34L, "O", 34L)
                        .row(null, "O", 34L)
                        .row(1L, null, 1L)
                        .row(7L, null, 1L)
                        .row(null, null, 1L)
                        .row(null, null, 1L)
                        .build());
        assertWindowQueryWithNulls(
                "first_value(orderkey) RESPECT NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey NULLS FIRST " +
                        "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)",
                resultBuilder(BIGINT, VARCHAR, BIGINT)
                        .row(null, "F", null)
                        .row(3L, "F", null)
                        .row(5L, "F", null)
                        .row(6L, "F", null)
                        .row(null, "O", null)
                        .row(34L, "O", null)
                        .row(null, null, null)
                        .row(null, null, null)
                        .row(1L, null, null)
                        .row(7L, null, null)
                        .build());

        // Timestamp
        assertWindowQuery("date_format(first_value(cast(orderdate as TIMESTAMP)) RESPECT NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey), '%Y-%m-%d')",
                resultBuilder(INTEGER, VARCHAR, VARCHAR)
                        .row(3, "F", "1993-10-14")
                        .row(5, "F", "1993-10-14")
                        .row(6, "F", "1993-10-14")
                        .row(33, "F", "1993-10-14")
                        .row(1, "O", "1996-01-02")
                        .row(2, "O", "1996-01-02")
                        .row(4, "O", "1996-01-02")
                        .row(7, "O", "1996-01-02")
                        .row(32, "O", "1996-01-02")
                        .row(34, "O", "1996-01-02")
                        .build());
    }

    @Test
    public void testFirstValueBoundedRespectNulls()
    {
        assertWindowQuery(
                "first_value(orderkey) RESPECT NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey " +
                        "ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING)",
                resultBuilder(INTEGER, VARCHAR, INTEGER)
                        .row(3, "F", 3)
                        .row(5, "F", 3)
                        .row(6, "F", 3)
                        .row(33, "F", 5)
                        .row(1, "O", 1)
                        .row(2, "O", 1)
                        .row(4, "O", 1)
                        .row(7, "O", 2)
                        .row(32, "O", 4)
                        .row(34, "O", 7)
                        .build());
        assertWindowQueryWithNulls(
                "first_value(orderkey) RESPECT NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey NULLS FIRST " +
                        "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)",
                resultBuilder(BIGINT, VARCHAR, BIGINT)
                        .row(null, "F", null)
                        .row(3L, "F", null)
                        .row(5L, "F", 3L)
                        .row(6L, "F", 5L)
                        .row(null, "O", null)
                        .row(34L, "O", null)
                        .row(null, null, null)
                        .row(null, null, null)
                        .row(1L, null, null)
                        .row(7L, null, 1L)
                        .build());
    }

    @Test
    public void testFirstValueExclusionMatchesOracle()
    {
        Random random = new Random(42);
        int[] partitionSizes = {1, 2, 5, 25, 64};

        for (boolean ignoreNulls : new boolean[] {false, true}) {
            // reuse one function across all inputs/sequences, as WindowOperator does across partitions
            WindowFunction function = new FirstValueFunction(ImmutableList.of(0), ignoreNulls);
            WindowFunction oracle = new BruteForceFirstValueFunction(ignoreNulls);

            for (int partitionSize : partitionSizes) {
                List<Input> inputs = inputs(partitionSize, random);
                PeerGroups peerGroups = peerGroups(partitionSize, random);
                List<FrameSequence> sequences = frameSequences(partitionSize, peerGroups, random);

                for (FrameSequence sequence : sequences) {
                    for (FrameExclusion exclusion : FrameExclusion.values()) {
                        for (Input input : inputs) {
                            Block actual = evaluate(function, input, peerGroups, sequence, exclusion);
                            Block expected = evaluate(oracle, input, peerGroups, sequence, exclusion);
                            assertThat(actual.getPositionCount()).isEqualTo(expected.getPositionCount());
                            for (int row = 0; row < expected.getPositionCount(); row++) {
                                assertThat(BIGINT.getObjectValue(actual, row))
                                        .describedAs(
                                                "first_value(%s) of %s (size %s), row %s of %s frames: %s, exclude %s",
                                                ignoreNulls ? "IGNORE NULLS" : "RESPECT NULLS",
                                                input.name(),
                                                partitionSize,
                                                row,
                                                sequence.name(),
                                                sequence.frames().get(row),
                                                exclusion)
                                        .isEqualTo(BIGINT.getObjectValue(expected, row));
                            }
                        }
                    }
                }
            }
        }
    }

    @Test
    public void testFirstValueExcludeLinearIsNullCalls()
    {
        int n = 20_000;
        int groupSize = 5_000;
        int firstNonNull = n / 4;
        int secondNonNull = 12_500;
        int thirdNonNull = (3 * n) / 4;
        int fourthNonNull = n - 1;

        List<Long> values = new ArrayList<>(Collections.nCopies(n, null));
        for (int position : new int[] {firstNonNull, secondNonNull, thirdNonNull, fourthNonNull}) {
            values.set(position, position + 1L);
        }

        PeerGroups peerGroups = uniformPeerGroups(n, groupSize);
        FrameSequence fullFrame = new FrameSequence("whole partition", frames(n, _ -> new Frame(0, n - 1)));
        FrameSequence slidingFrame = new FrameSequence("sliding", frames(n, row -> new Frame(row, min(n - 1, row + 6_000))));
        FirstValueFunction ignoreNullsFunction = new FirstValueFunction(ImmutableList.of(0), true);

        // For monotonic frames and exclusions, primaryCache probes each position at most once (<= n),
        // postExclusionCache probes each position at most once (<= n), and keptRow is checked at most
        // once per row (<= n), giving at most 3n isNull calls in total.

        // Full frame EXCLUDE CURRENT ROW with IGNORE NULLS
        CountingWindowIndex currentRowIndex = createWindowIndex(values);
        Block result = evaluate(ignoreNullsFunction, new Input("sparse", currentRowIndex), peerGroups, fullFrame, FrameExclusion.CURRENT_ROW);
        assertThat(currentRowIndex.isNullCalls()).isLessThanOrEqualTo(3L * n);
        assertThat(BIGINT.getLong(result, 0)).isEqualTo(firstNonNull + 1L);
        assertThat(BIGINT.getLong(result, firstNonNull)).isEqualTo(secondNonNull + 1L);
        assertThat(BIGINT.getLong(result, n - 1)).isEqualTo(firstNonNull + 1L);

        // Full frame EXCLUDE GROUP (peer groups of 5,000) with IGNORE NULLS.
        // secondNonNull sits well past the excluded group [5_000, 9_999] so removing postExclusionCache
        // would rescan 2,500 nulls per row (~12.5M probes) and fail this bound.
        CountingWindowIndex groupIndex = createWindowIndex(values);
        result = evaluate(ignoreNullsFunction, new Input("sparse", groupIndex), peerGroups, fullFrame, FrameExclusion.GROUP);
        assertThat(groupIndex.isNullCalls()).isLessThanOrEqualTo(3L * n);
        assertThat(BIGINT.getLong(result, firstNonNull)).isEqualTo(secondNonNull + 1L);
        assertThat(BIGINT.getLong(result, 0)).isEqualTo(firstNonNull + 1L);

        // Full frame EXCLUDE TIES (peer groups of 5,000) with IGNORE NULLS
        CountingWindowIndex tiesIndex = createWindowIndex(values);
        result = evaluate(ignoreNullsFunction, new Input("sparse", tiesIndex), peerGroups, fullFrame, FrameExclusion.TIES);
        assertThat(tiesIndex.isNullCalls()).isLessThanOrEqualTo(3L * n);
        assertThat(BIGINT.getLong(result, firstNonNull)).isEqualTo(firstNonNull + 1L);
        assertThat(BIGINT.getLong(result, firstNonNull + 1)).isEqualTo(secondNonNull + 1L);

        // Sliding frame EXCLUDE CURRENT ROW with IGNORE NULLS.
        // The null run between firstNonNull (5,000) and secondNonNull (12,500) is longer than the
        // sliding window width (6,001), exercising null-run reuse in the cache.
        CountingWindowIndex slidingIndex = createWindowIndex(values);
        result = evaluate(ignoreNullsFunction, new Input("sparse", slidingIndex), peerGroups, slidingFrame, FrameExclusion.CURRENT_ROW);
        assertThat(slidingIndex.isNullCalls()).isLessThanOrEqualTo(3L * n);
        assertThat(BIGINT.getLong(result, 0)).isEqualTo(firstNonNull + 1L);
        assertThat(result.isNull(firstNonNull)).isTrue();
        assertThat(BIGINT.getLong(result, secondNonNull - 6_000)).isEqualTo(secondNonNull + 1L);
    }

    private static List<Input> inputs(int rows, Random random)
    {
        return ImmutableList.of(
                createInput("no nulls", rows, 0.0, random),
                createInput("50% nulls", rows, 0.5, random),
                createInput("90% nulls", rows, 0.9, random),
                createInput("all nulls", rows, 1.0, random));
    }

    private static Input createInput(String name, int rows, double nullProbability, Random random)
    {
        List<Long> values = new ArrayList<>(rows);
        for (int i = 0; i < rows; i++) {
            values.add(random.nextDouble() < nullProbability ? null : i * 1000L + random.nextInt(1000));
        }
        return new Input(name, createWindowIndex(values));
    }

    private static PeerGroups peerGroups(int rows, Random random)
    {
        int[] starts = new int[rows];
        int[] ends = new int[rows];
        int position = 0;
        while (position < rows) {
            int groupSize = 1 + random.nextInt(min(8, rows - position));
            for (int row = position; row < position + groupSize; row++) {
                starts[row] = position;
                ends[row] = position + groupSize - 1;
            }
            position += groupSize;
        }
        return new PeerGroups(starts, ends);
    }

    private static PeerGroups uniformPeerGroups(int rows, int groupSize)
    {
        int[] starts = new int[rows];
        int[] ends = new int[rows];
        for (int row = 0; row < rows; row++) {
            int start = (row / groupSize) * groupSize;
            starts[row] = start;
            ends[row] = min(rows - 1, start + groupSize - 1);
        }
        return new PeerGroups(starts, ends);
    }

    private static List<FrameSequence> frameSequences(int rows, PeerGroups peerGroups, Random random)
    {
        int last = rows - 1;
        int lookback = random.nextInt(max(1, rows / 2));
        int lookahead = random.nextInt(max(1, rows / 2));
        return ImmutableList.of(
                new FrameSequence("whole partition", frames(rows, _ -> new Frame(0, last))),
                new FrameSequence("growing", frames(rows, row -> new Frame(0, peerGroups.end(row)))),
                new FrameSequence("shrinking", frames(rows, row -> new Frame(peerGroups.start(row), last))),
                new FrameSequence("sliding", frames(rows, row -> new Frame(max(0, row - lookback), min(last, row + lookahead)))),
                new FrameSequence("following", frames(rows, row -> new Frame(row + 2, min(last, row + 2 + lookahead)))),
                new FrameSequence("preceding", frames(rows, row -> new Frame(max(0, row - 2 - lookback), row - 2))),
                new FrameSequence("sometimes empty", frames(rows, row -> (row % 10 == 5) ? Frame.EMPTY : new Frame(max(0, row - 4), row))),
                new FrameSequence("variable offset", frames(rows, row -> new Frame(max(0, row - random.nextInt(10)), min(last, row + random.nextInt(10))))),
                new FrameSequence("non-monotonic random", frames(rows, _ -> {
                    if (random.nextInt(8) == 0) {
                        return Frame.EMPTY;
                    }
                    int start = random.nextInt(rows);
                    int end = random.nextInt(rows);
                    return new Frame(min(start, end), max(start, end));
                })));
    }

    private static List<Frame> frames(int rows, IntFunction<Frame> frame)
    {
        return IntStream.range(0, rows)
                .mapToObj(frame)
                .map(value -> value.start() < 0 || value.start() > value.end() ? Frame.EMPTY : value)
                .collect(toImmutableList());
    }

    private static Block evaluate(WindowFunction function, Input input, PeerGroups peerGroups, FrameSequence sequence, FrameExclusion exclusion)
    {
        function.reset(input.windowIndex());
        List<Frame> frames = sequence.frames();
        BlockBuilder output = BIGINT.createFixedSizeBlockBuilder(frames.size());
        for (int row = 0; row < frames.size(); row++) {
            processRow(function, output, row, peerGroups.start(row), peerGroups.end(row), frames.get(row), exclusion);
        }
        return output.build();
    }

    // excludes rows as RegularWindowPartition.exclusion() does
    private static void processRow(
            WindowFunction function,
            BlockBuilder output,
            int row,
            int peerGroupStart,
            int peerGroupEnd,
            Frame frame,
            FrameExclusion exclusion)
    {
        int excludedStart = 0;
        int excludedEnd = -1;
        int keptRow = -1;
        if (frame.start() >= 0 && exclusion != FrameExclusion.NO_OTHERS) {
            if (exclusion == FrameExclusion.CURRENT_ROW) {
                excludedStart = row;
                excludedEnd = row;
            }
            else {
                excludedStart = peerGroupStart;
                excludedEnd = peerGroupEnd;
                if (exclusion == FrameExclusion.TIES) {
                    keptRow = row;
                }
            }
            excludedStart = max(excludedStart, frame.start());
            excludedEnd = min(excludedEnd, frame.end());
            if (excludedStart > excludedEnd) {
                excludedStart = 0;
                excludedEnd = -1;
                keptRow = -1;
            }
            else {
                if (keptRow < frame.start() || keptRow > frame.end()) {
                    keptRow = -1;
                }
                if (excludedStart == excludedEnd && excludedEnd == keptRow) {
                    excludedStart = 0;
                    excludedEnd = -1;
                    keptRow = -1;
                }
            }
        }
        function.processRow(output, peerGroupStart, peerGroupEnd, frame.start(), frame.end(), excludedStart, excludedEnd, keptRow);
    }

    private static CountingWindowIndex createWindowIndex(List<Long> values)
    {
        BlockBuilder blockBuilder = BIGINT.createFixedSizeBlockBuilder(values.size());
        for (Long value : values) {
            if (value == null) {
                blockBuilder.appendNull();
            }
            else {
                BIGINT.writeLong(blockBuilder, value);
            }
        }
        PagesIndex pagesIndex = new PagesIndex.TestingFactory(false).newPagesIndex(ImmutableList.of(BIGINT), values.size());
        pagesIndex.addPage(new Page(blockBuilder.build()));
        return new CountingWindowIndex(pagesIndex, 0, values.size());
    }

    private record Input(String name, CountingWindowIndex windowIndex) {}

    private record PeerGroups(int[] starts, int[] ends)
    {
        public int start(int row)
        {
            return starts[row];
        }

        public int end(int row)
        {
            return ends[row];
        }
    }

    private record FrameSequence(String name, List<Frame> frames) {}

    private record Frame(int start, int end)
    {
        public static final Frame EMPTY = new Frame(-1, -1);
    }

    private static final class BruteForceFirstValueFunction
            extends ValueWindowFunction
    {
        private final boolean ignoreNulls;

        public BruteForceFirstValueFunction(boolean ignoreNulls)
        {
            this.ignoreNulls = ignoreNulls;
        }

        @Override
        public void processRow(BlockBuilder output, int frameStart, int frameEnd, int currentPosition, int excludedStart, int excludedEnd, int keptRow)
        {
            if (frameStart < 0) {
                output.appendNull();
                return;
            }
            for (int position = frameStart; position <= frameEnd; position++) {
                boolean excluded = position >= excludedStart && position <= excludedEnd && position != keptRow;
                if (!excluded && (!ignoreNulls || !windowIndex.isNull(0, position))) {
                    windowIndex.appendTo(0, position, output);
                    return;
                }
            }
            output.appendNull();
        }
    }

    private static final class CountingWindowIndex
            extends PagesWindowIndex
    {
        private long isNullCalls;

        public CountingWindowIndex(PagesIndex pagesIndex, int start, int end)
        {
            super(pagesIndex, start, end);
        }

        public long isNullCalls()
        {
            return isNullCalls;
        }

        @Override
        public boolean isNull(int channel, int position)
        {
            isNullCalls++;
            return super.isNull(channel, position);
        }
    }
}
