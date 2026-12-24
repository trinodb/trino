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
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.function.WindowFunction;
import io.trino.spi.function.WindowIndex;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.FrameExclusion;
import io.trino.type.BlockTypeOperators;
import io.trino.type.BlockTypeOperators.ValueBlockPositionComparison;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntFunction;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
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

    private final TestingFunctionResolution functionResolution = new TestingFunctionResolution();
    private final BlockTypeOperators blockTypeOperators = new BlockTypeOperators();

    @Test
    public void testMatchesAggregation()
    {
        int rows = 90;
        for (String name : ImmutableList.of("min", "max")) {
            assertMatchesAggregation(name, DOUBLE, inputs(DOUBLE, rows), frameSequences(rows));
            assertMatchesAggregation(name, VARCHAR, inputs(VARCHAR, rows), frameSequences(rows));
        }
    }

    private void assertMatchesAggregation(String name, Type type, List<Input> inputs, List<FrameSequence> sequences)
    {
        // each function processes all inputs, as it does for the partitions of a query
        WindowFunction function = new MinMaxWindowFunction(comparison(name, type), name.equals("min"));
        WindowFunction aggregation = createAggregation(name, type);
        for (FrameSequence sequence : sequences) {
            for (FrameExclusion exclusion : FrameExclusion.values()) {
                for (Input input : inputs) {
                    List<Object> actual = evaluate(function, type, input, sequence, exclusion);
                    List<Object> expected = evaluate(aggregation, type, input, sequence, exclusion);
                    for (int row = 0; row < expected.size(); row++) {
                        // object values distinguish 0.0 from -0.0, so this also verifies which of the equal values is returned
                        assertThat(actual.get(row))
                                .describedAs("%s of %s %s, row %s of %s frames: %s, exclude %s", name, input.name(), type, row, sequence.name(), sequence.frames().get(row), exclusion)
                                .isEqualTo(expected.get(row));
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
                    ValueBlockPositionComparison comparison = comparison(name, DOUBLE);
                    ValueBlockPositionComparison countingComparison = (left, leftPosition, right, rightPosition) -> {
                        comparisons.incrementAndGet();
                        return comparison.compare(left, leftPosition, right, rightPosition);
                    };

                    evaluate(new MinMaxWindowFunction(countingComparison, name.equals("min")), DOUBLE, input, sequence, FrameExclusion.NO_OTHERS);
                    // A row is compared at most once before the first best row leaves the frame. After that it is
                    // compared at most once when it is kept as a candidate, and once when a better row removes it.
                    assertThat(comparisons.get())
                            .describedAs("comparisons for %s of %s values over %s frames", name, input.name(), sequence.name())
                            .isLessThanOrEqualTo(3L * rows);
                }
            }
        }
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
                new FrameSequence("growing", frames(rows, row -> new Frame(0, row))),
                new FrameSequence("shrinking", frames(rows, row -> new Frame(row, last))),
                new FrameSequence("following", frames(rows, row -> new Frame(row + 3, min(row + 8, last)))),
                // slides over the first rows of every ten, then jumps forward and skips the others
                new FrameSequence("jumping", frames(rows, row -> {
                    int start = row - (row % 10) + min(row % 10, 3);
                    return new Frame(start, min(start + 2, last));
                })),
                new FrameSequence("sometimes empty", frames(rows, row -> (row % 20 == 10) ? Frame.EMPTY : new Frame(max(row - 5, 0), row))),
                new FrameSequence("variable offset", frames(rows, row -> new Frame(max(row - random.nextInt(10), 0), min(row + random.nextInt(10), last)))));
    }

    private static List<Frame> frames(int rows, IntFunction<Frame> frame)
    {
        return IntStream.range(0, rows)
                .mapToObj(frame)
                .map(value -> value.start() > value.end() ? Frame.EMPTY : value)
                .collect(toImmutableList());
    }

    private static List<Object> evaluate(WindowFunction function, Type type, Input input, FrameSequence sequence, FrameExclusion exclusion)
    {
        function.reset(input.windowIndex());
        List<Frame> frames = sequence.frames();
        BlockBuilder output = type.createBlockBuilder(null, frames.size());
        for (int row = 0; row < frames.size(); row++) {
            processRow(function, output, row, frames.get(row), exclusion);
        }
        Block block = output.build();
        // the values contain nulls
        return IntStream.range(0, block.getPositionCount())
                .mapToObj(position -> type.getObjectValue(block, position))
                .toList();
    }

    // excludes rows as RegularWindowPartition does
    private static void processRow(WindowFunction function, BlockBuilder output, int row, Frame frame, FrameExclusion exclusion)
    {
        int peerGroupStart = row - (row % PEER_GROUP_SIZE);
        int peerGroupEnd = peerGroupStart + PEER_GROUP_SIZE - 1;

        int excludedStart = peerGroupStart;
        int excludedEnd = peerGroupEnd;
        if (exclusion == FrameExclusion.CURRENT_ROW) {
            excludedStart = row;
            excludedEnd = row;
        }
        excludedStart = max(excludedStart, frame.start());
        excludedEnd = min(excludedEnd, frame.end());

        int keptRow = -1;
        if (exclusion == FrameExclusion.TIES && row >= frame.start() && row <= frame.end()) {
            keptRow = row;
        }

        if (exclusion == FrameExclusion.NO_OTHERS || excludedStart > excludedEnd) {
            // nothing to exclude within the frame
            excludedStart = 0;
            excludedEnd = -1;
            keptRow = -1;
        }
        function.processRow(output, peerGroupStart, peerGroupEnd, frame.start(), frame.end(), excludedStart, excludedEnd, keptRow);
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

    private static WindowIndex createWindowIndex(Type type, List<Long> values)
    {
        BlockBuilder blockBuilder = type.createBlockBuilder(null, values.size());
        for (int row = 0; row < values.size(); row++) {
            writeValue(type, blockBuilder, values.get(row), row);
        }
        Block block = blockBuilder.build();

        PagesIndex pagesIndex = new PagesIndex.TestingFactory(false).newPagesIndex(ImmutableList.of(type), values.size());
        for (int start = 0; start < values.size(); start += POSITIONS_PER_PAGE) {
            int end = min(start + POSITIONS_PER_PAGE, values.size());
            Block pageBlock = block.getRegion(start, end - start);
            if (pagesIndex.getPositionCount() % (2 * POSITIONS_PER_PAGE) == 0) {
                // every other page is dictionary encoded
                pageBlock = DictionaryBlock.create(end - start, block, IntStream.range(start, end).toArray());
            }
            pagesIndex.addPage(new Page(pageBlock));
        }
        return new PagesWindowIndex(pagesIndex, 0, values.size());
    }

    private static void writeValue(Type type, BlockBuilder blockBuilder, Long value, int row)
    {
        if (value == null) {
            blockBuilder.appendNull();
        }
        else if (type == DOUBLE) {
            DOUBLE.writeDouble(blockBuilder, toDouble(value, row));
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

    private record FrameSequence(String name, List<Frame> frames) {}

    private record Frame(int start, int end)
    {
        public static final Frame EMPTY = new Frame(-1, -1);
    }
}
