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
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.MaterializedResult.resultBuilder;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static org.assertj.core.api.Assertions.assertThat;

public class TestLastValueFunction
        extends AbstractTestWindowFunction
{
    @Test
    public void testLastValueUnbounded()
    {
        assertUnboundedWindowQuery("last_value(orderdate) OVER (PARTITION BY orderstatus ORDER BY orderkey)",
                resultBuilder(INTEGER, VARCHAR, VARCHAR)
                        .row(3, "F", "1993-10-27")
                        .row(5, "F", "1993-10-27")
                        .row(6, "F", "1993-10-27")
                        .row(33, "F", "1993-10-27")
                        .row(1, "O", "1998-07-21")
                        .row(2, "O", "1998-07-21")
                        .row(4, "O", "1998-07-21")
                        .row(7, "O", "1998-07-21")
                        .row(32, "O", "1998-07-21")
                        .row(34, "O", "1998-07-21")
                        .build());
        assertUnboundedWindowQueryWithNulls("last_value(orderdate) OVER (PARTITION BY orderstatus ORDER BY orderkey)",
                resultBuilder(BIGINT, VARCHAR, VARCHAR)
                        .row(3L, "F", "1993-10-27")
                        .row(5L, "F", "1993-10-27")
                        .row(6L, "F", "1993-10-27")
                        .row(null, "F", "1993-10-27")
                        .row(34L, "O", "1996-12-01")
                        .row(null, "O", "1996-12-01")
                        .row(1L, null, "1995-07-16")
                        .row(7L, null, "1995-07-16")
                        .row(null, null, "1995-07-16")
                        .row(null, null, "1995-07-16")
                        .build());

        assertUnboundedWindowQuery("last_value(orderkey) OVER (PARTITION BY orderstatus ORDER BY orderkey)",
                resultBuilder(INTEGER, VARCHAR, INTEGER)
                        .row(3, "F", 33)
                        .row(5, "F", 33)
                        .row(6, "F", 33)
                        .row(33, "F", 33)
                        .row(1, "O", 34)
                        .row(2, "O", 34)
                        .row(4, "O", 34)
                        .row(7, "O", 34)
                        .row(32, "O", 34)
                        .row(34, "O", 34)
                        .build());
        assertUnboundedWindowQueryWithNulls("last_value(orderkey) OVER (PARTITION BY orderstatus ORDER BY orderkey)",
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
        assertWindowQuery("date_format(last_value(cast(orderdate as TIMESTAMP)) OVER (PARTITION BY orderstatus ORDER BY orderkey), '%Y-%m-%d')",
                resultBuilder(INTEGER, VARCHAR, VARCHAR)
                        .row(3, "F", "1993-10-14")
                        .row(5, "F", "1994-07-30")
                        .row(6, "F", "1992-02-21")
                        .row(33, "F", "1993-10-27")
                        .row(1, "O", "1996-01-02")
                        .row(2, "O", "1996-12-01")
                        .row(4, "O", "1995-10-11")
                        .row(7, "O", "1996-01-10")
                        .row(32, "O", "1995-07-16")
                        .row(34, "O", "1998-07-21")
                        .build());
    }

    @Test
    public void testLastValueUnboundedIgnoreNulls()
    {
        assertUnboundedWindowQueryWithNulls("last_value(orderkey) IGNORE NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey)",
                resultBuilder(BIGINT, VARCHAR, BIGINT)
                        .row(3L, "F", 6L)
                        .row(5L, "F", 6L)
                        .row(6L, "F", 6L)
                        .row(null, "F", 6L)
                        .row(34L, "O", 34L)
                        .row(null, "O", 34L)
                        .row(1L, null, 7L)
                        .row(7L, null, 7L)
                        .row(null, null, 7L)
                        .row(null, null, 7L)
                        .build());
    }

    @Test
    public void testLastValueUnboundedRespectNulls()
    {
        assertUnboundedWindowQueryWithNulls("last_value(orderkey) RESPECT NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey)",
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
    public void testLastValueBounded()
    {
        assertWindowQuery(
                "last_value(orderkey) OVER (PARTITION BY orderstatus ORDER BY orderkey " +
                        "ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING)",
                resultBuilder(INTEGER, VARCHAR, INTEGER)
                        .row(3, "F", 6)
                        .row(5, "F", 33)
                        .row(6, "F", 33)
                        .row(33, "F", 33)
                        .row(1, "O", 4)
                        .row(2, "O", 7)
                        .row(4, "O", 32)
                        .row(7, "O", 34)
                        .row(32, "O", 34)
                        .row(34, "O", 34)
                        .build());
        assertWindowQueryWithNulls(
                "last_value(orderkey) OVER (PARTITION BY orderstatus ORDER BY orderkey " +
                        "ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING)",
                resultBuilder(BIGINT, VARCHAR, BIGINT)
                        .row(3L, "F", 6L)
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
    public void testLastValueBoundedIgnoreNulls()
    {
        assertWindowQueryWithNulls(
                "last_value(orderkey) IGNORE NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey " +
                        "ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING)",
                resultBuilder(BIGINT, VARCHAR, BIGINT)
                        .row(3L, "F", 6L)
                        .row(5L, "F", 6L)
                        .row(6L, "F", 6L)
                        .row(null, "F", 6L)
                        .row(34L, "O", 34L)
                        .row(null, "O", 34L)
                        .row(1L, null, 7L)
                        .row(7L, null, 7L)
                        .row(null, null, 7L)
                        .row(null, null, 7L)
                        .build());
        assertWindowQueryWithNulls(
                "last_value(orderkey) IGNORE NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey " +
                        "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)",
                resultBuilder(BIGINT, VARCHAR, BIGINT)
                        .row(3L, "F", 5L)
                        .row(5L, "F", 6L)
                        .row(6L, "F", 6L)
                        .row(null, "F", 6L)
                        .row(34L, "O", 34L)
                        .row(null, "O", 34L)
                        .row(1L, null, 7L)
                        .row(7L, null, 7L)
                        .row(null, null, 7L)
                        .row(null, null, null)
                        .build());
    }

    @Test
    public void testLastValueBoundedRespectNulls()
    {
        assertWindowQueryWithNulls(
                "last_value(orderkey) RESPECT NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey " +
                        "ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING)",
                resultBuilder(BIGINT, VARCHAR, BIGINT)
                        .row(3L, "F", 6L)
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
        assertWindowQueryWithNulls(
                "last_value(orderkey) RESPECT NULLS OVER (PARTITION BY orderstatus ORDER BY orderkey " +
                        "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)",
                resultBuilder(BIGINT, VARCHAR, BIGINT)
                        .row(3L, "F", 5L)
                        .row(5L, "F", 6L)
                        .row(6L, "F", null)
                        .row(null, "F", null)
                        .row(34L, "O", null)
                        .row(null, "O", null)
                        .row(1L, null, 7L)
                        .row(7L, null, null)
                        .row(null, null, null)
                        .row(null, null, null)
                        .build());
    }

    @Test
    public void testLastValueIgnoreNullsSqlFrames()
    {
        // A single driver processes all partitions with the same function instance
        Session singleDriver = Session.builder(TEST_SESSION)
                .setSystemProperty(TASK_CONCURRENCY, "1")
                .build();

        // SQL-built RANGE, ROWS, and GROUPS frames across multiple partitions
        MaterializedResult forwardFill = queryRunner.execute(singleDriver,
                """
                SELECT p, k, id,
                    last_value(v) IGNORE NULLS OVER (PARTITION BY p ORDER BY k),
                    last_value(v) IGNORE NULLS OVER (PARTITION BY p ORDER BY k, id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
                    last_value(v) IGNORE NULLS OVER (PARTITION BY p ORDER BY k GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING)
                FROM (VALUES
                    (1, 1, 1, 10),
                    (1, 2, 2, CAST(NULL AS INTEGER)),
                    (1, 2, 3, 20),
                    (1, 3, 4, CAST(NULL AS INTEGER)),
                    (1, 4, 5, CAST(NULL AS INTEGER)),
                    (2, 1, 1, CAST(NULL AS INTEGER)),
                    (2, 2, 2, CAST(NULL AS INTEGER)),
                    (3, 1, 1, 99)
                ) t(p, k, id, v)
                """);
        assertEqualsIgnoreOrder(
                forwardFill.getMaterializedRows(),
                resultBuilder(INTEGER, INTEGER, INTEGER, INTEGER, INTEGER, INTEGER)
                        .row(1, 1, 1, 10, 10, 20)
                        .row(1, 2, 2, 20, 10, 20)
                        .row(1, 2, 3, 20, 20, 20)
                        .row(1, 3, 4, 20, 20, 20)
                        .row(1, 4, 5, 20, 20, null)
                        .row(2, 1, 1, null, null, null)
                        .row(2, 2, 2, null, null, null)
                        .row(3, 1, 1, 99, 99, 99)
                        .build().getMaterializedRows());

        // Column-valued per-row frame bounds (shrinking, expanding, jumping, empty)
        MaterializedResult dynamicBounds = queryRunner.execute(singleDriver,
                """
                SELECT k,
                    last_value(v) IGNORE NULLS OVER (ORDER BY k ROWS BETWEEN s PRECEDING AND e PRECEDING)
                FROM (VALUES
                    (1, 10, 0, 0),
                    (2, CAST(NULL AS INTEGER), 1, 0),
                    (3, 30, 0, 1),
                    (4, CAST(NULL AS INTEGER), 3, 2),
                    (5, CAST(NULL AS INTEGER), 4, 1),
                    (6, 60, 0, 0)
                ) t(k, v, s, e)
                """);
        assertEqualsIgnoreOrder(
                dynamicBounds.getMaterializedRows(),
                resultBuilder(INTEGER, INTEGER)
                        .row(1, 10)
                        .row(2, 10)
                        .row(3, null)
                        .row(4, 10)
                        .row(5, 30)
                        .row(6, 60)
                        .build().getMaterializedRows());
    }

    @Test
    public void testMatchesBruteForceReference()
    {
        for (boolean ignoreNulls : ImmutableList.of(true, false)) {
            // Reuse one instance across all partitions, inputs, frame sequences, and exclusions to verify reset()
            WindowFunction function = new LastValueFunction(ImmutableList.of(0), ignoreNulls);

            for (int rows : ImmutableList.of(1, 2, 17, 120)) {
                List<Input> inputs = createInputs(rows);
                List<FrameSequence> sequences = createFrameSequences(rows, 77L + rows);

                for (FrameSequence sequence : sequences) {
                    for (FrameExclusion exclusion : FrameExclusion.values()) {
                        for (Input input : inputs) {
                            assertMatchesOracle(function, ignoreNulls, input, sequence, exclusion);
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
        Random random = new Random(99);

        List<Long> sparse = new ArrayList<>(rows);
        List<Long> allNull = new ArrayList<>(rows);
        List<Long> leadingOnly = new ArrayList<>(rows);
        for (int i = 0; i < rows; i++) {
            sparse.add(random.nextInt(100) == 0 ? (long) (i + 1) : null);
            allNull.add(null);
            leadingOnly.add(i == 0 ? 42L : null);
        }

        List<LargeInput> largeInputs = ImmutableList.of(
                new LargeInput("sparse_99pct", sparse, createBigintPagesIndex(sparse)),
                new LargeInput("all_null", allNull, createBigintPagesIndex(allNull)),
                new LargeInput("leading_only", leadingOnly, createBigintPagesIndex(leadingOnly)));

        List<FrameSequence> largeSequences = ImmutableList.of(
                new FrameSequence("growing", frames(rows, row -> new Frame(0, row))),
                new FrameSequence("sliding", frames(rows, row -> new Frame(max(0, row - slidingWindow), row))),
                new FrameSequence("full_partition", frames(rows, _ -> new Frame(0, last))));

        WindowFunction function = new LastValueFunction(ImmutableList.of(0), true);
        for (LargeInput input : largeInputs) {
            for (FrameSequence sequence : largeSequences) {
                for (FrameExclusion exclusion : FrameExclusion.values()) {
                    assertLinearNullChecks(function, input, sequence, exclusion, peerGroupSize, rows);
                }
            }

            // Alternates between plain frames (not containing row) and excluded frames (containing row with a right segment),
            // pinning that the right-of-hole segment does not overwrite mainCache
            FrameSequence alternating = new FrameSequence("alternating_plain_and_excluded", frames(rows, row ->
                    (row % 2 == 0)
                            ? new Frame(0, row - 1)
                            : new Frame(row, min(row + slidingWindow, last))));
            assertLinearNullChecks(function, input, alternating, FrameExclusion.CURRENT_ROW, peerGroupSize, rows);
        }
    }

    private static void assertLinearNullChecks(
            WindowFunction function,
            LargeInput input,
            FrameSequence sequence,
            FrameExclusion exclusion,
            int peerGroupSize,
            int rows)
    {
        CountingWindowIndex countingIndex = new CountingWindowIndex(input.pagesIndex(), 0);
        function.reset(countingIndex);
        BlockBuilder output = BIGINT.createBlockBuilder(null, rows);

        for (int row = 0; row < rows; row++) {
            processRow(function, output, row, rows, sequence.frames().get(row), exclusion, peerGroupSize);
        }

        Block result = output.build();
        // Each position is checked at most once by main/right cache, once by left exclusion cache, and once as keptRow
        assertThat(countingIndex.nullChecks())
                .describedAs("isNull calls for %s / %s / %s", input.name(), sequence.name(), exclusion)
                .isLessThanOrEqualTo(3L * rows);

        for (int row : new int[] {0, rows - 1}) {
            Long expected = referenceLastValue(input.values(), true, row, sequence.frames().get(row), exclusion, peerGroupSize);
            Long actual = result.isNull(row) ? null : BIGINT.getLong(result, row);
            assertThat(actual)
                    .describedAs("row %s for %s / %s / %s", row, input.name(), sequence.name(), exclusion)
                    .isEqualTo(expected);
        }
    }

    private static void assertMatchesOracle(
            WindowFunction function,
            boolean ignoreNulls,
            Input input,
            FrameSequence sequence,
            FrameExclusion exclusion)
    {
        function.reset(input.windowIndex());
        List<Frame> frames = sequence.frames();
        BlockBuilder output = BIGINT.createBlockBuilder(null, frames.size());
        int peerGroupSize = 3;

        for (int row = 0; row < frames.size(); row++) {
            processRow(function, output, row, frames.size(), frames.get(row), exclusion, peerGroupSize);
        }

        Block block = output.build();
        for (int row = 0; row < frames.size(); row++) {
            Long expected = referenceLastValue(input.values(), ignoreNulls, row, frames.get(row), exclusion, peerGroupSize);
            Long actual = block.isNull(row) ? null : BIGINT.getLong(block, row);
            assertThat(actual)
                    .describedAs(
                            "ignoreNulls=%s, input=%s, sequence=%s, exclusion=%s, row=%s, frame=%s",
                            ignoreNulls,
                            input.name(),
                            sequence.name(),
                            exclusion,
                            row,
                            frames.get(row))
                    .isEqualTo(expected);
        }
    }

    private static Long referenceLastValue(List<Long> values, boolean ignoreNulls, int row, Frame frame, FrameExclusion exclusion, int peerGroupSize)
    {
        if (frame.start() < 0) {
            return null;
        }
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

        for (int position = frame.end(); position >= frame.start(); position--) {
            boolean excluded = position >= excludedStart && position <= excludedEnd && position != keptRow;
            if (!excluded && (!ignoreNulls || values.get(position) != null)) {
                return values.get(position);
            }
        }
        return null;
    }

    private static List<Input> createInputs(int rows)
    {
        Random random = new Random(42 + rows);
        ImmutableList.Builder<Input> builder = ImmutableList.builder();
        builder.add(input("all_null", IntStream.range(0, rows).mapToObj(_ -> (Long) null).toList()));
        builder.add(input("no_null", IntStream.range(0, rows).mapToObj(i -> (long) (i + 1)).toList()));
        builder.add(input("leading_only", IntStream.range(0, rows).mapToObj(i -> i == 0 ? 100L : null).toList()));
        builder.add(input("trailing_only", IntStream.range(0, rows).mapToObj(i -> i == rows - 1 ? 200L : null).toList()));
        builder.add(input("middle_only", IntStream.range(0, rows).mapToObj(i -> i == rows / 2 ? 300L : null).toList()));
        builder.add(input("alternating", IntStream.range(0, rows).mapToObj(i -> i % 2 == 0 ? (long) (i + 1) : null).toList()));
        builder.add(input("random_50pct_null", IntStream.range(0, rows).mapToObj(i -> random.nextDouble() < 0.5 ? null : (long) (i + 1)).toList()));
        builder.add(input("random_90pct_null", IntStream.range(0, rows).mapToObj(i -> random.nextDouble() < 0.9 ? null : (long) (i + 1)).toList()));
        builder.add(input("random_98pct_null", IntStream.range(0, rows).mapToObj(i -> random.nextDouble() < 0.98 ? null : (long) (i + 1)).toList()));
        return builder.build();
    }

    private static Input input(String name, List<Long> values)
    {
        return new Input(name, values, createBigintWindowIndex(values));
    }

    private record Input(String name, List<Long> values, WindowIndex windowIndex) {}

    private record LargeInput(String name, List<Long> values, PagesIndex pagesIndex) {}
}
