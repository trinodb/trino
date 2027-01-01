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
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.PagesIndex;
import io.trino.operator.window.WindowFunctionTestUtils.CountingWindowIndex;
import io.trino.operator.window.WindowFunctionTestUtils.Frame;
import io.trino.operator.window.WindowFunctionTestUtils.FrameSequence;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.function.WindowFunction;
import io.trino.spi.function.WindowIndex;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.FrameExclusion;
import io.trino.type.BlockTypeOperators;
import io.trino.type.BlockTypeOperators.ValueBlockPositionComparison;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.operator.window.WindowFunctionTestUtils.createBigintPagesIndex;
import static io.trino.operator.window.WindowFunctionTestUtils.createBigintWindowIndex;
import static io.trino.operator.window.WindowFunctionTestUtils.frames;
import static io.trino.operator.window.WindowFunctionTestUtils.processRow;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static org.assertj.core.api.Assertions.assertThat;

public class TestMinMaxWindowFunction
{
    private static final int POSITIONS_PER_PAGE = 16;
    private static final int PEER_GROUP_SIZE = 3;
    private static final List<Integer> PEER_GROUP_SIZES = ImmutableList.of(PEER_GROUP_SIZE, 19);

    private final TestingFunctionResolution functionResolution = new TestingFunctionResolution();
    private final BlockTypeOperators blockTypeOperators = new BlockTypeOperators();

    @Test
    public void testMatchesAggregation()
    {
        int rows = 115;
        for (String name : ImmutableList.of("min", "max")) {
            assertMatchesAggregation(name, DOUBLE, doubleInputs(rows), frameSequences(rows));
            for (Type type : ImmutableList.of(VARCHAR, createDecimalType(38, 2), RowType.anonymous(ImmutableList.of(DOUBLE, VARCHAR)))) {
                assertMatchesAggregation(name, type, inputs(type, rows), frameSequences(rows));
            }
        }
    }

    private void assertMatchesAggregation(String name, Type type, List<Input> inputs, List<FrameSequence> sequences)
    {
        // each function processes all inputs, as it does for the partitions of a query
        WindowFunction function = new MinMaxWindowFunction(comparison(name, type), name.equals("min"));
        WindowFunction aggregation = createAggregation(name, type);
        for (FrameSequence sequence : sequences) {
            for (FrameExclusion exclusion : FrameExclusion.values()) {
                for (int peerGroupSize : PEER_GROUP_SIZES) {
                    for (Input input : inputs) {
                        List<Object> actual = evaluate(function, type, input.windowIndex(), sequence, exclusion, peerGroupSize);
                        List<Object> expected = evaluate(aggregation, type, input.windowIndex(), sequence, exclusion, peerGroupSize);
                        for (int row = 0; row < expected.size(); row++) {
                            // object values distinguish 0.0 from -0.0, so this also verifies which of the equal values is returned
                            assertThat(actual.get(row))
                                    .describedAs("%s of %s %s, row %s of %s frames: %s, exclude %s, peerGroupSize %s", name, input.name(), type, row, sequence.name(), sequence.frames().get(row), exclusion, peerGroupSize)
                                    .isEqualTo(expected.get(row));
                        }
                    }
                }
            }
        }
    }

    @Test
    public void testLinearComparisons()
    {
        int rows = 1_000;
        List<FrameSequence> sequences = ImmutableList.of(
                new FrameSequence("sliding", frames(rows, row -> new Frame(row, min(row + 199, rows - 1)))),
                new FrameSequence("shrinking", frames(rows, row -> new Frame(row, rows - 1))));
        for (Input input : inputs(DOUBLE, rows)) {
            for (FrameSequence sequence : sequences) {
                for (String name : ImmutableList.of("min", "max")) {
                    AtomicLong comparisons = new AtomicLong();
                    ValueBlockPositionComparison countingComparison = countingComparison(comparison(name, DOUBLE), comparisons);

                    evaluate(new MinMaxWindowFunction(countingComparison, name.equals("min")), DOUBLE, input.windowIndex(), sequence, FrameExclusion.NO_OTHERS, PEER_GROUP_SIZE);
                    // A row is compared at most once before the first best row leaves the frame. After that it is
                    // compared at most once when it is kept as a candidate, and once when a better row removes it.
                    assertThat(comparisons.get())
                            .describedAs("comparisons for %s of %s values over %s frames", name, input.name(), sequence.name())
                            .isLessThanOrEqualTo(3L * rows);
                }
            }
        }
    }

    @Test
    public void testAlternatingEmptyAndFullFrames()
    {
        int rows = 1_000;
        WindowIndex index = createBigintWindowIndex(LongStream.range(0, rows).boxed().toList());
        FrameSequence sequence = new FrameSequence("alternating empty and full", frames(rows, row -> (row % 2 == 0) ? Frame.EMPTY : new Frame(0, rows - 1)));
        AtomicLong comparisons = new AtomicLong();
        WindowFunction function = new MinMaxWindowFunction(countingComparison(comparison("min", BIGINT), comparisons), true);
        List<Object> result = evaluate(function, BIGINT, index, sequence, FrameExclusion.NO_OTHERS, 1);

        // Only the first full frame needs a scan.
        assertThat(comparisons.get()).isEqualTo(rows - 1);
        assertThat(result.getFirst()).isNull();
        assertThat(result.get(1)).isEqualTo(0L);
        assertThat(result.getLast()).isEqualTo(0L);
    }

    @Test
    public void testLinearComparisonsWithExclusion()
    {
        int rows = 50_000;
        ValueBlockPositionComparison maxComparison = comparison("max", BIGINT);
        ValueBlockPositionComparison minComparison = comparison("min", BIGINT);

        // 1. Ascending MAX with growing frame and EXCLUDE CURRENT ROW
        WindowIndex ascendingIndex = createBigintWindowIndex(IntStream.range(0, rows).mapToObj(Long::valueOf).toList());
        FrameSequence growing = new FrameSequence("growing", frames(rows, row -> new Frame(0, row)));
        AtomicLong comparisons = new AtomicLong();
        List<Object> growingResult = evaluate(
                new MinMaxWindowFunction(countingComparison(maxComparison, comparisons), false),
                BIGINT,
                ascendingIndex,
                growing,
                FrameExclusion.CURRENT_ROW,
                1);
        // Neither the full frame nor the before-exclusion range shrinks, so each row is compared at most once in each tracker.
        assertThat(comparisons.get()).isLessThanOrEqualTo(2L * rows);
        assertThat(growingResult.getFirst()).isNull();
        assertThat(growingResult.get(rows - 1)).isEqualTo((long) rows - 2);

        // 2. Full-partition MIN with EXCLUDE GROUP and EXCLUDE TIES (large peer groups)
        int peerGroupSize = 10_000;
        WindowIndex peerIndex = createBigintWindowIndex(IntStream.range(0, rows).mapToObj(i -> (i / peerGroupSize) * 100_000L + (i % peerGroupSize)).toList());
        FrameSequence full = new FrameSequence("full", frames(rows, _ -> new Frame(0, rows - 1)));

        comparisons.set(0);
        List<Object> groupResult = evaluate(
                new MinMaxWindowFunction(countingComparison(minComparison, comparisons), true),
                BIGINT,
                peerIndex,
                full,
                FrameExclusion.GROUP,
                peerGroupSize);
        // The full-frame and post-exclusion trackers each scan their rows once and reuse the result across the peer group.
        assertThat(comparisons.get()).isLessThanOrEqualTo(2L * rows);
        assertThat(groupResult.getFirst()).isEqualTo(100_000L);
        assertThat(groupResult.get(peerGroupSize)).isEqualTo(0L);

        comparisons.set(0);
        List<Object> tiesResult = evaluate(
                new MinMaxWindowFunction(countingComparison(minComparison, comparisons), true),
                BIGINT,
                peerIndex,
                full,
                FrameExclusion.TIES,
                peerGroupSize);
        // Same as EXCLUDE GROUP, plus one comparison per row in the winning peer group for keptRow.
        assertThat(comparisons.get()).isLessThanOrEqualTo(3L * rows);
        assertThat(tiesResult.get(5)).isEqualTo(5L);
        assertThat(tiesResult.get(peerGroupSize)).isEqualTo(0L);

        // 3. Sliding window ascending MAX with EXCLUDE CURRENT ROW
        FrameSequence sliding = new FrameSequence("sliding", frames(rows, row -> new Frame(max(0, row - 4_999), row)));
        comparisons.set(0);
        List<Object> slidingResult = evaluate(
                new MinMaxWindowFunction(countingComparison(maxComparison, comparisons), false),
                BIGINT,
                ascendingIndex,
                sliding,
                FrameExclusion.CURRENT_ROW,
                1);
        // Both the full-frame and before-exclusion trackers do at most 3N comparisons (as in testLinearComparisons).
        assertThat(comparisons.get()).isLessThanOrEqualTo(6L * rows);
        assertThat(slidingResult.getFirst()).isNull();
        assertThat(slidingResult.get(rows - 1)).isEqualTo((long) rows - 2);

        // 4. Sliding window ascending MIN with EXCLUDE CURRENT ROW exercises the after-exclusion candidate queue on every row
        FrameSequence slidingFollowing = new FrameSequence("sliding following", frames(rows, row -> new Frame(row, min(rows - 1, row + 4_999))));
        comparisons.set(0);
        List<Object> slidingMinResult = evaluate(
                new MinMaxWindowFunction(countingComparison(minComparison, comparisons), true),
                BIGINT,
                ascendingIndex,
                slidingFollowing,
                FrameExclusion.CURRENT_ROW,
                1);
        // Both the full-frame and after-exclusion trackers do at most 3N comparisons (as in testLinearComparisons).
        assertThat(comparisons.get()).isLessThanOrEqualTo(6L * rows);
        assertThat(slidingMinResult.getFirst()).isEqualTo(1L);
        assertThat(slidingMinResult.get(rows - 1)).isNull();

        // 5. Centered sliding window with EXCLUDE TIES exercising both before- and after-exclusion trackers simultaneously
        WindowIndex middleMinIndex = createBigintWindowIndex(IntStream.range(0, rows)
                .mapToObj(i -> (i >= 20_000 && i < 30_000) ? (long) (i - 20_000) : 100_000L + i)
                .toList());
        FrameSequence centered = new FrameSequence("centered", frames(rows, row -> new Frame(max(0, row - 15_000), min(rows - 1, row + 15_000))));
        comparisons.set(0);
        List<Object> centeredResult = evaluate(
                new MinMaxWindowFunction(countingComparison(minComparison, comparisons), true),
                BIGINT,
                middleMinIndex,
                centered,
                FrameExclusion.TIES,
                peerGroupSize);
        // Up to 3N comparisons in each of the three trackers, plus up to 2N comparisons combining before, keptRow, and after.
        assertThat(comparisons.get()).isLessThanOrEqualTo(11L * rows);
        assertThat(centeredResult.get(20_005)).isEqualTo(5L);
        assertThat(centeredResult.get(30_000)).isEqualTo(0L);

        // 6. All-null non-excluded sub-range must not be rescanned on every row of the excluded peer group
        List<Long> singleNonNull = new ArrayList<>(rows);
        singleNonNull.add(42L);
        for (int i = 1; i < rows; i++) {
            singleNonNull.add(null);
        }
        CountingWindowIndex countingIndex = new CountingWindowIndex(createBigintPagesIndex(singleNonNull), 0);
        List<Object> allNullExcludedResult = evaluate(
                new MinMaxWindowFunction(minComparison, true),
                BIGINT,
                countingIndex,
                full,
                FrameExclusion.GROUP,
                peerGroupSize);
        // The full-frame and post-exclusion trackers each read their rows once and reuse the all-null result across the peer group.
        assertThat(countingIndex.rawBlockReads()).isLessThanOrEqualTo(2L * rows);
        assertThat(allNullExcludedResult.getFirst()).isNull();
        assertThat(allNullExcludedResult.get(peerGroupSize)).isEqualTo(42L);
    }

    @Test
    public void testSegmentTreeTieBreaking()
    {
        // With seven leaves the query for [1, 6] visits [5, 6] before [1, 4].
        WindowIndex index = createDoubleWindowIndex(ImmutableList.of(0.0, 0.0, 0.0, 0.0, 0.0, -0.0, -0.0));
        FrameSequence sequence = new FrameSequence("equal zeros", frames(7, row -> {
            if (row == 6) {
                return new Frame(1, 6);
            }
            return row % 2 == 0 ? new Frame(0, 6) : new Frame(1, 5);
        }));
        assertTreeSwitch(DOUBLE, index, sequence, FrameExclusion.NO_OTHERS, 1, 3);
    }

    @Test
    public void testSwitchBeforeExcludedRows()
    {
        // Row 15 wins the frame but is excluded for rows 10 through 14. The range before the
        // peers scans 10 + 9 + 10 + 9 rows starting at row 11, exceeding 32 on row 14.
        WindowIndex index = createBigintWindowIndex(LongStream.range(0, 16).map(row -> row < 10 ? row : -row).boxed().toList());
        FrameSequence sequence = new FrameSequence("varying start", frames(16, row -> new Frame(row >= 10 && row % 2 == 0 ? 1 : 0, 15)));
        assertTreeSwitch(BIGINT, index, sequence, FrameExclusion.TIES, 10, 14);
    }

    @Test
    public void testSwitchAfterExcludedRows()
    {
        // On odd rows the first peer is excluded. The range after the peers scans 19 + 1 + 16 + 14
        // rows starting at row 3, exceeding 48 on row 9. The whole frame scans only 21 + 3 + 18.
        WindowIndex index = createBigintWindowIndex(LongStream.range(0, 24).boxed().toList());
        FrameSequence sequence = new FrameSequence("varying end", frames(24, row -> switch (row / 2) {
            case 1 -> new Frame(2, 22);
            case 2 -> new Frame(4, 6);
            default -> new Frame(row - row % 2, 23);
        }));
        assertTreeSwitch(BIGINT, index, sequence, FrameExclusion.TIES, 2, 9);
    }

    private void assertTreeSwitch(Type type, WindowIndex index, FrameSequence sequence, FrameExclusion exclusion, int peerGroupSize, int switchRow)
    {
        List<Object> expected = evaluate(createAggregation("min", type), type, index, sequence, exclusion, peerGroupSize);
        MinMaxWindowFunction function = new MinMaxWindowFunction(comparison("min", type), true);
        function.reset(index);
        BlockBuilder output = type.createBlockBuilder(null, index.size());
        for (int row = 0; row < index.size(); row++) {
            processRow(function, output, row, index.size(), sequence.frames().get(row), exclusion, peerGroupSize);
            assertThat(function.hasSegmentTree())
                    .describedAs("tree after row %s of %s", row, sequence.name())
                    .isEqualTo(row >= switchRow && row < index.size() - 1);
        }
        Block block = output.build();
        for (int row = 0; row < index.size(); row++) {
            assertThat(type.getObjectValue(block, row)).describedAs("row %s of %s", row, sequence.name()).isEqualTo(expected.get(row));
        }
    }

    @Test
    public void testSingleBackwardJump()
    {
        int rows = 1_000;
        WindowIndex index = createBigintWindowIndex(LongStream.range(0, rows).boxed().toList());
        for (int jumpRow : new int[] {10, rows / 2}) {
            FrameSequence sequence = new FrameSequence("single backward jump", frames(rows, row -> new Frame(0, row == jumpRow ? 0 : row)));
            AtomicLong comparisons = new AtomicLong();
            WindowFunction function = new MinMaxWindowFunction(countingComparison(comparison("min", BIGINT), comparisons), true);
            List<Object> result = evaluate(function, BIGINT, index, sequence, FrameExclusion.NO_OTHERS, 1);
            // Each growing prefix compares each new row once, starting over at the jump.
            assertThat(comparisons.get()).isEqualTo(jumpRow - 1L + rows - 1);
            assertThat(result).isEqualTo(evaluate(createAggregation("min", BIGINT), BIGINT, index, sequence, FrameExclusion.NO_OTHERS, 1));
        }
    }

    @Test
    public void testComparisonsWithBackwardMoves()
    {
        int rows = 2_000;
        Random random = new Random(2026);
        PagesIndex pagesIndex = createBigintPagesIndex(withNulls(random.longs(rows, 0, 10_000)));
        FrameSequence varying = new FrameSequence("varying offsets", frames(rows, row ->
                new Frame(max(0, row - random.nextInt(rows / 2)), min(rows - 1, row + random.nextInt(rows / 2)))));

        // Allow two nodes per level for 11 levels, one build and five comparisons per row for tracker scans.
        assertWorkBound(pagesIndex, varying, FrameExclusion.NO_OTHERS, 28);
        // Allow two queries (44), two comparisons with the kept row, one build and 13 for tracker scans.
        assertWorkBound(pagesIndex, varying, FrameExclusion.TIES, 60);

        // Adversarial alternating sequences exercising every post-backward budget check in RangeBest.update:
        //    - [0, 10], [0, rows - 1]: best stays in range (updateBest forward extension)
        //    - [0, 0], [1, rows - 1]: disjoint jump forward (start > currentEnd)
        //    - [0, 1], [1, rows - 1]: best leaves range (candidate queue rebuild)
        //    - [0, 1], [1, 2], [1, rows - 1]: active candidates queue extended forward
        PagesIndex ascendingPagesIndex = createBigintPagesIndex(LongStream.range(0, rows).boxed().toList());
        List<FrameSequence> adversarialSequences = ImmutableList.of(
                new FrameSequence("alternating extend", frames(rows, row -> (row & 1) == 0 ? new Frame(0, 10) : new Frame(0, rows - 1))),
                new FrameSequence("alternating disjoint", frames(rows, row -> (row & 1) == 0 ? new Frame(0, 0) : new Frame(1, rows - 1))),
                new FrameSequence("alternating best left", frames(rows, row -> (row & 1) == 0 ? new Frame(0, 1) : new Frame(1, rows - 1))),
                new FrameSequence("alternating candidates", frames(rows, row -> switch (row % 3) {
                    case 0 -> new Frame(0, 1);
                    case 1 -> new Frame(1, 2);
                    default -> new Frame(1, rows - 1);
                })));
        for (FrameSequence sequence : adversarialSequences) {
            assertWorkBound(ascendingPagesIndex, sequence, FrameExclusion.NO_OTHERS, 28);
        }
    }

    private void assertWorkBound(PagesIndex pagesIndex, FrameSequence sequence, FrameExclusion exclusion, int comparisonsPerRow)
    {
        int rows = pagesIndex.getPositionCount();
        AtomicLong comparisons = new AtomicLong();
        CountingWindowIndex index = new CountingWindowIndex(pagesIndex, 0);
        WindowFunction function = new MinMaxWindowFunction(countingComparison(comparison("min", BIGINT), comparisons), true);
        List<Object> actual = evaluate(function, BIGINT, index, sequence, exclusion, 8);
        assertThat(comparisons.get()).describedAs("comparisons for %s, exclude %s", sequence.name(), exclusion)
                .isLessThanOrEqualTo((long) comparisonsPerRow * rows);
        // Two raw blocks per comparison, plus scans of nulls and the first value of each range.
        assertThat(index.rawBlockReads()).describedAs("reads for %s, exclude %s", sequence.name(), exclusion)
                .isLessThanOrEqualTo((2L * comparisonsPerRow + 12) * rows);
        assertThat(actual).describedAs("%s, exclude %s", sequence.name(), exclusion)
                .isEqualTo(evaluate(createAggregation("min", BIGINT), BIGINT, index, sequence, exclusion, 8));
    }

    private static ValueBlockPositionComparison countingComparison(ValueBlockPositionComparison delegate, AtomicLong counter)
    {
        return (left, leftPosition, right, rightPosition) -> {
            counter.incrementAndGet();
            return delegate.compare(left, leftPosition, right, rightPosition);
        };
    }

    private static List<Input> doubleInputs(int rows)
    {
        return ImmutableList.<Input>builder()
                .addAll(inputs(DOUBLE, rows))
                .add(new Input("equal zeros", createDoubleWindowIndex(equalZeros(rows))))
                .add(new Input("nan and nulls", createDoubleWindowIndex(nanAndNulls(rows))))
                .build();
    }

    // Equal values (+0.0 and -0.0) across the partition with excluded peaks at rows 33 and 70 so tie-breaking
    // is verified within ranges, between before and keptRow/after, and between keptRow and after
    private static List<Double> equalZeros(int rows)
    {
        List<Double> values = new ArrayList<>(rows);
        for (int row = 0; row < rows; row++) {
            if (row == 0 || row == 71) {
                values.add(0.0);
            }
            else if (row == 17 || row == 34 || row == 40 || row == 73) {
                values.add(-0.0);
            }
            else if (row == 33 || row == 70) {
                values.add(1.0);
            }
            else {
                values.add(-1.0);
            }
        }
        return values;
    }

    // A long run (> 32 rows) holding only NaN and nulls next to a finite value that gets excluded
    private static List<Double> nanAndNulls(int rows)
    {
        List<Double> values = new ArrayList<>(rows);
        values.add(1.0);
        for (int row = 1; row < rows; row++) {
            values.add(row % 3 == 0 ? null : Double.NaN);
        }
        return values;
    }

    private static List<Input> inputs(Type type, int rows)
    {
        Random random = new Random(42);
        return ImmutableList.of(
                new Input("ascending", createWindowIndex(type, withNulls(IntStream.range(0, rows).mapToLong(row -> (row - (rows / 2)) / 4)))),
                new Input("descending", createWindowIndex(type, withNulls(IntStream.range(0, rows).mapToLong(row -> ((rows / 2) - row) / 4)))),
                new Input("random", createWindowIndex(type, withNulls(random.longs(rows, -10, 10)))));
    }

    // adds scattered nulls, and a run of nulls that is longer than the sliding frames
    private static List<Long> withNulls(LongStream values)
    {
        List<Long> result = new ArrayList<>(values.boxed().toList());
        int nullRunStart = result.size() * 60 / 100;
        int nullRunEnd = result.size() * 85 / 100;
        for (int row = 0; row < result.size(); row++) {
            if (row % 7 == 0 || (row >= nullRunStart && row < nullRunEnd)) {
                result.set(row, null);
            }
        }
        return result;
    }

    private static List<FrameSequence> frameSequences(int rows)
    {
        int last = rows - 1;
        Random random = new Random(42);
        return ImmutableList.of(
                new FrameSequence("whole partition", frames(rows, _ -> new Frame(0, last))),
                new FrameSequence("sliding", frames(rows, row -> new Frame(max(row - 5, 0), min(row + 5, last)))),
                new FrameSequence("wide sliding", frames(rows, row -> new Frame(max(row - 40, 0), min(row + 40, last)))),
                new FrameSequence("growing", frames(rows, row -> new Frame(0, row))),
                new FrameSequence("shrinking", frames(rows, row -> new Frame(row, last))),
                new FrameSequence("following", frames(rows, row -> new Frame(row + 3, min(row + 8, last)))),
                // slides over the first rows of every ten, then jumps forward and skips the others
                new FrameSequence("jumping", frames(rows, row -> {
                    int start = row - (row % 10) + min(row % 10, 3);
                    return new Frame(start, min(start + 2, last));
                })),
                new FrameSequence("sometimes empty", frames(rows, row -> (row % 20 == 10) ? Frame.EMPTY : new Frame(max(row - 5, 0), row))),
                new FrameSequence("variable offset", frames(rows, row -> new Frame(max(row - random.nextInt(10), 0), min(row + random.nextInt(10), last)))),
                new FrameSequence("random", frames(rows, _ -> {
                    if (random.nextInt(10) == 0) {
                        return Frame.EMPTY;
                    }
                    int a = random.nextInt(rows);
                    int b = random.nextInt(rows);
                    return new Frame(min(a, b), max(a, b));
                })));
    }

    private static List<Object> evaluate(WindowFunction function, Type type, WindowIndex windowIndex, FrameSequence sequence, FrameExclusion exclusion, int peerGroupSize)
    {
        function.reset(windowIndex);
        List<Frame> frames = sequence.frames();
        BlockBuilder output = type.createBlockBuilder(null, frames.size());
        for (int row = 0; row < frames.size(); row++) {
            processRow(function, output, row, frames.size(), frames.get(row), exclusion, peerGroupSize);
        }
        Block block = output.build();
        // the values contain nulls
        return IntStream.range(0, block.getPositionCount())
                .mapToObj(position -> type.getObjectValue(block, position))
                .toList();
    }

    private WindowFunction createAggregation(String name, Type type)
    {
        ResolvedFunction function = functionResolution.resolveFunction(name, fromTypes(type));
        return new AggregationWindowFunctionSupplier(
                function.signature(),
                functionResolution.getPlannerContext().getFunctionManager().getAggregationImplementation(function),
                function.functionNullability())
                .createWindowFunction(false, ImmutableList.of());
    }

    private ValueBlockPositionComparison comparison(String name, Type type)
    {
        return MinMaxWindowFunction.selectComparison(blockTypeOperators, type, name.equals("min"));
    }

    private static WindowIndex createDoubleWindowIndex(List<Double> values)
    {
        BlockBuilder blockBuilder = DOUBLE.createBlockBuilder(null, values.size());
        for (Double value : values) {
            if (value == null) {
                blockBuilder.appendNull();
            }
            else {
                DOUBLE.writeDouble(blockBuilder, value);
            }
        }
        return createPagesWindowIndex(DOUBLE, blockBuilder.build());
    }

    private static WindowIndex createWindowIndex(Type type, List<Long> values)
    {
        BlockBuilder blockBuilder = type.createBlockBuilder(null, values.size());
        for (int row = 0; row < values.size(); row++) {
            writeValue(type, blockBuilder, values.get(row), row);
        }
        return createPagesWindowIndex(type, blockBuilder.build());
    }

    private static WindowIndex createPagesWindowIndex(Type type, Block block)
    {
        int rows = block.getPositionCount();
        PagesIndex pagesIndex = new PagesIndex.TestingFactory(false).newPagesIndex(ImmutableList.of(type), rows);
        for (int start = 0; start < rows; start += POSITIONS_PER_PAGE) {
            int end = min(start + POSITIONS_PER_PAGE, rows);
            Block pageBlock = block.getRegion(start, end - start);
            if (pagesIndex.getPositionCount() % (2 * POSITIONS_PER_PAGE) == 0) {
                // every other page is dictionary encoded
                pageBlock = DictionaryBlock.create(end - start, block, IntStream.range(start, end).toArray());
            }
            pagesIndex.addPage(new Page(pageBlock));
        }
        return new PagesWindowIndex(pagesIndex, 0, rows);
    }

    private static void writeValue(Type type, BlockBuilder blockBuilder, Long value, int row)
    {
        if (value == null) {
            blockBuilder.appendNull();
        }
        else if (type == DOUBLE) {
            DOUBLE.writeDouble(blockBuilder, toDouble(value, row));
        }
        else if (type instanceof DecimalType decimalType) {
            decimalType.writeObject(blockBuilder, Int128.valueOf(value));
        }
        else if (type instanceof RowType) {
            ((RowBlockBuilder) blockBuilder).buildEntry(fields -> {
                DOUBLE.writeDouble(fields.get(0), toDouble(value, row));
                VARCHAR.writeSlice(fields.get(1), utf8Slice("row " + (row % 4)));
            });
        }
        else {
            VARCHAR.writeSlice(blockBuilder, utf8Slice("value %03d".formatted(value + 500)));
        }
    }

    private static double toDouble(long value, int row)
    {
        if (value == 0) {
            return row % 2 == 0 ? 0.0 : -0.0;
        }
        if (value % 5 == 0) {
            return Double.NaN;
        }
        return value;
    }

    private record Input(String name, WindowIndex windowIndex) {}
}
