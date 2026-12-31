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
import io.trino.Session;
import io.trino.operator.PagesIndex;
import io.trino.operator.window.WindowFunctionTestUtils.CountingWindowIndex;
import io.trino.operator.window.WindowFunctionTestUtils.Frame;
import io.trino.operator.window.WindowFunctionTestUtils.FrameSequence;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.WindowFunction;
import io.trino.spi.function.WindowIndex;
import io.trino.sql.planner.plan.FrameExclusion;
import io.trino.testing.MaterializedResult;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.stream.IntStream;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.operator.window.WindowFunctionTestUtils.createBigintPagesIndex;
import static io.trino.operator.window.WindowFunctionTestUtils.createBigintWindowIndex;
import static io.trino.operator.window.WindowFunctionTestUtils.createFrameSequences;
import static io.trino.operator.window.WindowFunctionTestUtils.frames;
import static io.trino.operator.window.WindowFunctionTestUtils.processRow;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.MaterializedResult.resultBuilder;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static org.assertj.core.api.Assertions.assertThat;

public class TestNthValueFunction
        extends AbstractTestWindowFunction
{
    @Test
    public void testNthValueUnbounded()
    {
        // constant offset
        assertUnboundedWindowQuery("nth_value(orderkey, 2) OVER (PARTITION BY orderstatus ORDER BY orderkey)",
                resultBuilder(INTEGER, VARCHAR, VARCHAR)
                        .row(3, "F", 5)
                        .row(5, "F", 5)
                        .row(6, "F", 5)
                        .row(33, "F", 5)
                        .row(1, "O", 2)
                        .row(2, "O", 2)
                        .row(4, "O", 2)
                        .row(7, "O", 2)
                        .row(32, "O", 2)
                        .row(34, "O", 2)
                        .build());
        assertUnboundedWindowQueryWithNulls("nth_value(orderkey, 2) OVER (PARTITION BY orderstatus ORDER BY orderkey)",
                resultBuilder(BIGINT, VARCHAR, VARCHAR)
                        .row(3L, "F", 5L)
                        .row(5L, "F", 5L)
                        .row(6L, "F", 5L)
                        .row(null, "F", 5L)
                        .row(34L, "O", null)
                        .row(null, "O", null)
                        .row(1L, null, 7L)
                        .row(7L, null, 7L)
                        .row(null, null, 7L)
                        .row(null, null, 7L)
                        .build());

        // variable offset
        assertUnboundedWindowQuery("nth_value(orderkey, orderkey) OVER (PARTITION BY orderstatus ORDER BY orderkey)",
                resultBuilder(INTEGER, VARCHAR, VARCHAR)
                        .row(3, "F", 6)
                        .row(5, "F", null)
                        .row(6, "F", null)
                        .row(33, "F", null)
                        .row(1, "O", 1)
                        .row(2, "O", 2)
                        .row(4, "O", 7)
                        .row(7, "O", null)
                        .row(32, "O", null)
                        .row(34, "O", null)
                        .build());
        assertUnboundedWindowQueryWithNulls(
                "nth_value(orderkey, orderkey) OVER (PARTITION BY orderstatus ORDER BY orderkey DESC NULLS FIRST)",
                resultBuilder(BIGINT, VARCHAR, VARCHAR)
                        .row(3L, "F", 5L)
                        .row(5L, "F", null)
                        .row(6L, "F", null)
                        .row(null, "F", null)
                        .row(34L, "O", null)
                        .row(null, "O", null)
                        .row(1L, null, null)
                        .row(7L, null, null)
                        .row(null, null, null)
                        .row(null, null, null)
                        .build());

        // null offset
        assertUnboundedWindowQuery("nth_value(orderkey, null) OVER (PARTITION BY orderstatus ORDER BY orderkey)",
                resultBuilder(INTEGER, VARCHAR, VARCHAR)
                        .row(3, "F", null)
                        .row(5, "F", null)
                        .row(6, "F", null)
                        .row(33, "F", null)
                        .row(1, "O", null)
                        .row(2, "O", null)
                        .row(4, "O", null)
                        .row(7, "O", null)
                        .row(32, "O", null)
                        .row(34, "O", null)
                        .build());

        // huge offset (larger than an int)
        assertUnboundedWindowQuery("nth_value(orderkey, BIGINT '8' * 1000 * 1000 * 1000) OVER (PARTITION BY orderstatus ORDER BY orderkey)",
                resultBuilder(INTEGER, VARCHAR, VARCHAR)
                        .row(3, "F", null)
                        .row(5, "F", null)
                        .row(6, "F", null)
                        .row(33, "F", null)
                        .row(1, "O", null)
                        .row(2, "O", null)
                        .row(4, "O", null)
                        .row(7, "O", null)
                        .row(32, "O", null)
                        .row(34, "O", null)
                        .build());
    }

    @Test
    public void testNthValueUnboundedIgnoreNulls()
    {
        assertUnboundedWindowQueryWithNulls("nth_value(orderkey, 3) IGNORE NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey)",
                resultBuilder(BIGINT, VARCHAR, VARCHAR)
                        .row(3L, "F", 6L)
                        .row(5L, "F", 6L)
                        .row(6L, "F", 6L)
                        .row(null, "F", 6L)
                        .row(34L, "O", null)
                        .row(null, "O", null)
                        .row(1L, null, null)
                        .row(7L, null, null)
                        .row(null, null, null)
                        .row(null, null, null)
                        .build());
    }

    @Test
    public void testNthValueUnboundedRespectNulls()
    {
        assertUnboundedWindowQueryWithNulls("nth_value(orderkey, 3) RESPECT NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey)",
                resultBuilder(BIGINT, VARCHAR, VARCHAR)
                        .row(3L, "F", 6L)
                        .row(5L, "F", 6L)
                        .row(6L, "F", 6L)
                        .row(null, "F", 6L)
                        .row(34L, "O", null)
                        .row(null, "O", null)
                        .row(1L, null, null)
                        .row(7L, null, null)
                        .row(null, null, null)
                        .row(null, null, null)
                        .build());
    }

    @Test
    public void testNthValueBounded()
    {
        assertWindowQuery(
                "nth_value(orderkey, 4) OVER (PARTITION BY orderstatus ORDER BY orderkey " +
                        "ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING)",
                resultBuilder(INTEGER, VARCHAR, BIGINT)
                        .row(3, "F", null)
                        .row(5, "F", 33)
                        .row(6, "F", 33)
                        .row(33, "F", null)
                        .row(1, "O", null)
                        .row(2, "O", 7)
                        .row(4, "O", 7)
                        .row(7, "O", 32)
                        .row(32, "O", 34)
                        .row(34, "O", null)
                        .build());
        assertWindowQueryWithNulls(
                "nth_value(orderkey, 4) OVER (PARTITION BY orderstatus ORDER BY orderkey " +
                        "ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING)",
                resultBuilder(BIGINT, VARCHAR, BIGINT)
                        .row(3L, "F", null)
                        .row(5L, "F", null)
                        .row(6L, "F", null)
                        .row(null, "F", null)
                        .row(34L, "O", null)
                        .row(null, "O", null)
                        .row(1L, null, null)
                        .row(7L, null, null)
                        .row(null, null, null)
                        .row(null, null, null)
                        .build());

        // Timestamp
        assertWindowQuery("date_format(nth_value(cast(orderdate as TIMESTAMP), 2) OVER (PARTITION BY orderstatus ORDER BY orderkey), '%Y-%m-%d')",
                resultBuilder(INTEGER, VARCHAR, VARCHAR)
                        .row(3, "F", null)
                        .row(5, "F", "1994-07-30")
                        .row(6, "F", "1994-07-30")
                        .row(33, "F", "1994-07-30")
                        .row(1, "O", null)
                        .row(2, "O", "1996-12-01")
                        .row(4, "O", "1996-12-01")
                        .row(7, "O", "1996-12-01")
                        .row(32, "O", "1996-12-01")
                        .row(34, "O", "1996-12-01")
                        .build());
    }

    @Test
    public void testNthValueBoundedIgnoreNulls()
    {
        assertWindowQueryWithNulls(
                "nth_value(orderkey, 3) IGNORE NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey " +
                        "ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING)",
                resultBuilder(BIGINT, VARCHAR, BIGINT)
                        .row(3L, "F", 6L)
                        .row(5L, "F", 6L)
                        .row(6L, "F", 6L)
                        .row(null, "F", null)
                        .row(34L, "O", null)
                        .row(null, "O", null)
                        .row(1L, null, null)
                        .row(7L, null, null)
                        .row(null, null, null)
                        .row(null, null, null)
                        .build());
    }

    @Test
    public void testNthValueBoundedRespectNulls()
    {
        assertWindowQueryWithNulls(
                "nth_value(orderkey, 4) RESPECT NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey " +
                        "ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING)",
                resultBuilder(BIGINT, VARCHAR, BIGINT)
                        .row(3L, "F", null)
                        .row(5L, "F", null)
                        .row(6L, "F", null)
                        .row(null, "F", null)
                        .row(34L, "O", null)
                        .row(null, "O", null)
                        .row(1L, null, null)
                        .row(7L, null, null)
                        .row(null, null, null)
                        .row(null, null, null)
                        .build());
    }

    @Test
    public void testNthValueIgnoreNullsSqlFramesAndDynamicOffsets()
    {
        // A single driver processes all partitions with the same function instance
        Session singleDriver = Session.builder(TEST_SESSION)
                .setSystemProperty(TASK_CONCURRENCY, "1")
                .build();

        // ROWS and GROUPS frames, dynamic offsets, huge Long.MAX_VALUE offset, and reuse across partitions
        MaterializedResult framesAndOffsets = queryRunner.execute(singleDriver,
                """
                SELECT p, k, id,
                    nth_value(v, 2) IGNORE NULLS OVER (PARTITION BY p ORDER BY k, id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
                    nth_value(v, off) IGNORE NULLS OVER (PARTITION BY p ORDER BY k, id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
                    nth_value(v, 2) IGNORE NULLS OVER (PARTITION BY p ORDER BY k GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING),
                    nth_value(v, 9223372036854775807) IGNORE NULLS OVER (PARTITION BY p ORDER BY k, id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
                    nth_value(v, 9223372036854775807) RESPECT NULLS OVER (PARTITION BY p ORDER BY k, id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
                FROM (VALUES
                    (1, 1, 1, 10, BIGINT '1'),
                    (1, 2, 2, CAST(NULL AS INTEGER), BIGINT '2'),
                    (1, 2, 3, 20, BIGINT '1'),
                    (1, 3, 4, 30, BIGINT '3'),
                    (1, 4, 5, CAST(NULL AS INTEGER), BIGINT '2'),
                    (1, 5, 6, 50, CAST(NULL AS BIGINT)),
                    (2, 1, 1, CAST(NULL AS INTEGER), BIGINT '1'),
                    (2, 2, 2, CAST(NULL AS INTEGER), BIGINT '1')
                ) t(p, k, id, v, off)
                """);
        assertEqualsIgnoreOrder(
                framesAndOffsets.getMaterializedRows(),
                resultBuilder(INTEGER, INTEGER, INTEGER, INTEGER, INTEGER, INTEGER, INTEGER, INTEGER)
                        .row(1, 1, 1, null, 10, 20, null, null)
                        .row(1, 2, 2, null, null, 20, null, null)
                        .row(1, 2, 3, 20, 10, 20, null, null)
                        .row(1, 3, 4, 20, 30, 30, null, null)
                        .row(1, 4, 5, 20, 20, 50, null, null)
                        .row(1, 5, 6, 20, null, null, null, null)
                        .row(2, 1, 1, null, null, null, null, null)
                        .row(2, 2, 2, null, null, null, null, null)
                        .build().getMaterializedRows());
    }

    @Test
    public void testInvalidOffsetValidation()
    {
        for (boolean ignoreNulls : ImmutableList.of(true, false)) {
            WindowFunction function = new NthValueFunction(ImmutableList.of(0, 1), ignoreNulls);
            WindowIndex index = createBigintWindowIndex(ImmutableList.of(10L, 20L, 30L), ImmutableList.of(0L, 0L, -5L));
            function.reset(index);

            // Empty frame must output null without failing on non-positive offset
            BlockBuilder emptyFrameOut = BIGINT.createBlockBuilder(null, 1);
            function.processRow(emptyFrameOut, 0, 0, -1, -1, 0, -1, -1);
            assertThat(emptyFrameOut.build().isNull(0)).isTrue();

            // Non-empty frame with offset 0 or negative must throw INVALID_FUNCTION_ARGUMENT
            BlockBuilder zeroOut = BIGINT.createBlockBuilder(null, 1);
            assertTrinoExceptionThrownBy(() -> function.processRow(zeroOut, 1, 1, 0, 1, 0, -1, -1))
                    .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                    .hasMessage("Offset must be at least 1");

            BlockBuilder negativeOut = BIGINT.createBlockBuilder(null, 1);
            assertTrinoExceptionThrownBy(() -> function.processRow(negativeOut, 2, 2, 0, 2, 0, -1, -1))
                    .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                    .hasMessage("Offset must be at least 1");
        }
    }

    @Test
    public void testMatchesBruteForceReference()
    {
        for (boolean ignoreNulls : ImmutableList.of(true, false)) {
            // Reuse one instance across all partitions, inputs, offsets, frames, and exclusions to verify reset()
            WindowFunction function = new NthValueFunction(ImmutableList.of(0, 1), ignoreNulls);

            for (int rows : ImmutableList.of(1, 2, 17, 100)) {
                List<ValueSeries> valueSeriesList = createValueSeries(rows);
                List<OffsetSeries> offsetSeriesList = createOffsetSeries(rows);
                List<FrameSequence> sequences = createFrameSequences(rows, 99L + rows);

                for (OffsetSeries offsetSeries : offsetSeriesList) {
                    for (ValueSeries valueSeries : valueSeriesList) {
                        WindowIndex windowIndex = createBigintWindowIndex(valueSeries.values(), offsetSeries.offsets());
                        String inputLabel = "values=" + valueSeries.name() + ", offsets=" + offsetSeries.name();

                        for (FrameSequence sequence : sequences) {
                            for (FrameExclusion exclusion : FrameExclusion.values()) {
                                assertMatchesOracle(function, ignoreNulls, inputLabel, valueSeries.values(), offsetSeries.offsets(), windowIndex, sequence, exclusion);
                            }
                        }
                    }
                }
            }
        }
    }

    @Test
    public void testLinearNullChecks()
    {
        int rows = 2_000;
        int last = rows - 1;
        int slidingWindow = 200;
        int peerGroupSize = 50;
        Random random = new Random(123);

        List<Long> sparse = new ArrayList<>(rows);
        List<Long> allNull = new ArrayList<>(rows);
        List<Long> halfNull = new ArrayList<>(rows);
        List<Long> offsets = new ArrayList<>(rows);
        for (int i = 0; i < rows; i++) {
            sparse.add(random.nextInt(100) == 0 ? (long) (i + 1) : null);
            allNull.add(null);
            halfNull.add(random.nextBoolean() ? (long) (i + 1) : null);
            offsets.add(5L);
        }

        List<ValueSeries> largeInputs = ImmutableList.of(
                new ValueSeries("sparse_99pct", sparse),
                new ValueSeries("all_null", allNull),
                new ValueSeries("half_null", halfNull));
        List<FrameSequence> largeSequences = ImmutableList.of(
                new FrameSequence("growing", frames(rows, row -> new Frame(0, row))),
                new FrameSequence("sliding", frames(rows, row -> new Frame(max(0, row - slidingWindow), row))),
                new FrameSequence("full_partition", frames(rows, _ -> new Frame(0, last))));

        WindowFunction function = new NthValueFunction(ImmutableList.of(0, 1), true);
        for (ValueSeries input : largeInputs) {
            PagesIndex pagesIndex = createBigintPagesIndex(input.values(), offsets);

            for (FrameSequence sequence : largeSequences) {
                for (FrameExclusion exclusion : FrameExclusion.values()) {
                    CountingWindowIndex countingIndex = new CountingWindowIndex(pagesIndex, 0);
                    function.reset(countingIndex);
                    BlockBuilder output = BIGINT.createBlockBuilder(null, rows);

                    for (int row = 0; row < rows; row++) {
                        processRow(function, output, row, rows, sequence.frames().get(row), exclusion, peerGroupSize);
                    }

                    Block result = output.build();
                    // Each cursor checks each position at most twice (entering rangeEnd and leaving rangeStart), plus keptRow
                    assertThat(countingIndex.nullChecks())
                            .describedAs("value isNull calls for %s / %s / %s", input.name(), sequence.name(), exclusion)
                            .isLessThanOrEqualTo(5L * rows);

                    for (int row : new int[] {0, last}) {
                        Long expected = referenceNthValue(input.values(), offsets, true, row, sequence.frames().get(row), exclusion, peerGroupSize);
                        Long actual = result.isNull(row) ? null : BIGINT.getLong(result, row);
                        assertThat(actual)
                                .describedAs("row %s for %s / %s / %s", row, input.name(), sequence.name(), exclusion)
                                .isEqualTo(expected);
                    }
                }
            }
        }
    }

    private static void assertMatchesOracle(
            WindowFunction function,
            boolean ignoreNulls,
            String inputLabel,
            List<Long> values,
            List<Long> offsets,
            WindowIndex windowIndex,
            FrameSequence sequence,
            FrameExclusion exclusion)
    {
        function.reset(windowIndex);
        List<Frame> frames = sequence.frames();
        BlockBuilder output = BIGINT.createBlockBuilder(null, frames.size());
        int peerGroupSize = 3;

        for (int row = 0; row < frames.size(); row++) {
            processRow(function, output, row, frames.size(), frames.get(row), exclusion, peerGroupSize);
        }

        Block block = output.build();
        for (int row = 0; row < frames.size(); row++) {
            Long expected = referenceNthValue(values, offsets, ignoreNulls, row, frames.get(row), exclusion, peerGroupSize);
            Long actual = block.isNull(row) ? null : BIGINT.getLong(block, row);
            assertThat(actual)
                    .describedAs(
                            "ignoreNulls=%s, %s, sequence=%s, exclusion=%s, row=%s, frame=%s",
                            ignoreNulls,
                            inputLabel,
                            sequence.name(),
                            exclusion,
                            row,
                            frames.get(row))
                    .isEqualTo(expected);
        }
    }

    private static Long referenceNthValue(
            List<Long> values,
            List<Long> offsets,
            boolean ignoreNulls,
            int row,
            Frame frame,
            FrameExclusion exclusion,
            int peerGroupSize)
    {
        if (frame.start() < 0 || offsets.get(row) == null) {
            return null;
        }
        long offset = offsets.get(row);
        int peerGroupStart = row - (row % peerGroupSize);
        int peerGroupEnd = min(values.size() - 1, peerGroupStart + peerGroupSize - 1);

        int excludedStart = 0;
        int excludedEnd = -1;
        int keptRow = -1;
        switch (exclusion) {
            case NO_OTHERS -> {}
            case CURRENT_ROW -> {
                excludedStart = row;
                excludedEnd = row;
            }
            case GROUP -> {
                excludedStart = peerGroupStart;
                excludedEnd = peerGroupEnd;
            }
            case TIES -> {
                excludedStart = peerGroupStart;
                excludedEnd = peerGroupEnd;
                keptRow = row;
            }
        }

        long count = 0;
        for (int position = frame.start(); position <= frame.end(); position++) {
            boolean excluded = position >= excludedStart && position <= excludedEnd && position != keptRow;
            if (excluded || (ignoreNulls && values.get(position) == null)) {
                continue;
            }
            count++;
            if (count == offset) {
                return values.get(position);
            }
        }
        return null;
    }

    private static List<ValueSeries> createValueSeries(int rows)
    {
        Random random = new Random(55 + rows);
        return ImmutableList.of(
                new ValueSeries("all_null", IntStream.range(0, rows).mapToObj(_ -> (Long) null).toList()),
                new ValueSeries("no_null", IntStream.range(0, rows).mapToObj(i -> (long) (i + 1)).toList()),
                new ValueSeries("alternating", IntStream.range(0, rows).mapToObj(i -> i % 2 == 0 ? (long) (i + 1) : null).toList()),
                new ValueSeries("random_50pct_null", IntStream.range(0, rows).mapToObj(i -> random.nextDouble() < 0.5 ? null : (long) (i + 1)).toList()),
                new ValueSeries("random_90pct_null", IntStream.range(0, rows).mapToObj(i -> random.nextDouble() < 0.9 ? null : (long) (i + 1)).toList()),
                new ValueSeries("random_97pct_null", IntStream.range(0, rows).mapToObj(i -> random.nextDouble() < 0.97 ? null : (long) (i + 1)).toList()));
    }

    private static List<OffsetSeries> createOffsetSeries(int rows)
    {
        Random random = new Random(88 + rows);
        return ImmutableList.of(
                new OffsetSeries("const_1", IntStream.range(0, rows).mapToObj(_ -> 1L).toList()),
                new OffsetSeries("const_3", IntStream.range(0, rows).mapToObj(_ -> 3L).toList()),
                new OffsetSeries("const_max_long", IntStream.range(0, rows).mapToObj(_ -> Long.MAX_VALUE).toList()),
                new OffsetSeries("increasing", IntStream.range(0, rows).mapToObj(i -> (long) (i % 15 + 1)).toList()),
                new OffsetSeries("decreasing", IntStream.range(0, rows).mapToObj(i -> (long) (15 - (i % 15))).toList()),
                new OffsetSeries("oscillating", IntStream.range(0, rows).mapToObj(i -> (i % 2 == 0) ? 1L : 10L).toList()),
                new OffsetSeries("random_mixed", IntStream.range(0, rows).mapToObj(_ -> {
                    int r = random.nextInt(12);
                    if (r == 0) {
                        return null;
                    }
                    if (r == 1) {
                        return Long.MAX_VALUE;
                    }
                    return (long) (random.nextInt(20) + 1);
                }).toList()));
    }

    private record ValueSeries(String name, List<Long> values) {}

    private record OffsetSeries(String name, List<Long> offsets) {}
}
