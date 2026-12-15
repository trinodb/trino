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
import io.trino.RowPagesBuilder;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.PagesIndex;
import io.trino.operator.aggregation.CountAggregation.CountWindowAccumulator;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.function.WindowAccumulator;
import io.trino.spi.function.WindowFunction;
import io.trino.spi.function.WindowIndex;
import io.trino.spi.type.Int128;
import io.trino.spi.type.TrinoNumber;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.FrameExclusion;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.List;
import java.util.Objects;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntFunction;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntervalField.DAY;
import static io.trino.spi.type.IntervalField.SECOND;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.type.IntervalDayTimeType.createIntervalDayTimeType;
import static io.trino.type.IntervalYearMonthType.INTERVAL_YEAR_MONTH;
import static io.trino.type.TDigestType.TDIGEST;
import static java.lang.Math.abs;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static org.assertj.core.api.Assertions.assertThat;

public class TestWindowSegmentTree
{
    private static final int PEER_GROUP_SIZE = 3;
    // the second partition is smaller than a leaf of the segment tree
    private static final List<Integer> PARTITION_SIZES = ImmutableList.of(400, 10, 333);

    private static final FrameSequence SLIDING_FRAMES = new FrameSequence("sliding", (row, last) -> new Frame(max(row - 100, 0), min(row + 100, last)));
    private static final List<FrameSequence> FRAME_SEQUENCES = ImmutableList.of(
            SLIDING_FRAMES,
            new FrameSequence("shrinking at end", (row, last) -> new Frame(0, last - row)),
            new FrameSequence("sometimes empty", (row, _) -> (row % 20 == 10) ? Frame.EMPTY : new Frame(max(row - 150, 0), row)),
            // a frame that is exactly a node grows, and the same node is used again later
            new FrameSequence("growing from a node", (row, last) -> {
                int start = (row / 10 % 3) * 64;
                return new Frame(start, min(start + 63 + row % 10, last));
            }),
            new FrameSequence("jumping", (row, last) -> {
                Random random = new Random(row);
                int start = random.nextInt(last + 1);
                return new Frame(start, start + random.nextInt(last + 1 - start));
            }));

    private static final BigInteger LARGE_DECIMAL = BigInteger.TEN.pow(37).multiply(BigInteger.valueOf(9));

    private final TestingFunctionResolution functionResolution = new TestingFunctionResolution();

    @Test
    public void testFrames()
    {
        // the first argument shows which of the rows with equal keys is selected
        assertIsCloseToFreshAggregation(
                "min_by",
                0,
                FRAME_SEQUENCES,
                ImmutableList.copyOf(FrameExclusion.values()),
                new Column(BIGINT, row -> (long) row),
                new Column(BIGINT, withNulls(row -> random(row, 5))));
    }

    @Test
    public void testAggregations()
    {
        assertMatchesFreshAggregation("any_value", new Column(BIGINT, withNulls(row -> (long) row)));
        assertMatchesFreshAggregation("max", new Column(BIGINT, withNulls(row -> random(row, 1000))));
        assertMatchesFreshAggregation("max", new Column(NUMBER, withNulls(row -> TrinoNumber.from(BigDecimal.valueOf(random(row, 1000), 2)))));
        assertMatchesFreshAggregation("max_by", new Column(BIGINT, row -> (long) row), new Column(BIGINT, withNulls(row -> random(row, 1000))));
        assertMatchesFreshAggregation("min", new Column(VARCHAR, withNulls(row -> utf8Slice("value %03d".formatted(random(row, 1000))))));
        assertMatchesFreshAggregation("bool_or", new Column(BOOLEAN, withNulls(row -> random(row, 100) == 0)));
        // every 16th row clears a bit of its own
        assertMatchesFreshAggregation("bitwise_and_agg", new Column(BIGINT, withNulls(row -> row % 16 == 0 ? ~(1L << (row / 16)) : -1L)));
        assertMatchesFreshAggregation("sum", new Column(INTERVAL_YEAR_MONTH, withNulls(row -> random(row, 1000))));
        assertMatchesFreshAggregation("checksum", new Column(VARCHAR, withNulls(row -> utf8Slice("value %03d".formatted(random(row, 1000))))));
        // the sum of a few values overflows 128 bits
        assertMatchesFreshAggregation("avg", new Column(createDecimalType(38), withNulls(row -> Int128.valueOf(LARGE_DECIMAL.add(BigInteger.valueOf(random(row, 1000)))))));
    }

    @Test
    public void testRoundingAggregations()
    {
        // the values are skewed, so that no result is close to zero
        Column x = new Column(DOUBLE, withNulls(row -> 0.1 + Math.pow(random(row, 1000), 8)));
        Column y = new Column(DOUBLE, withNulls(row -> 0.1 + Math.pow(random(row, 1000), 2)));
        for (String name : ImmutableList.of("var_pop", "skewness", "kurtosis", "geometric_mean")) {
            assertIsCloseToFreshAggregation(name, 1e-12, x);
        }
        for (String name : ImmutableList.of("covar_pop", "corr", "regr_slope")) {
            assertIsCloseToFreshAggregation(name, 1e-12, y, x);
        }
        assertIsCloseToFreshAggregation("avg", 1e-12, new Column(BIGINT, withNulls(row -> Long.MAX_VALUE / (1 + random(row, 1000)))));

        // the variance of equal values is exactly zero, and a result that is divided by it is undefined
        Column equalValues = new Column(DOUBLE, withNulls(_ -> 0.3));
        assertMatchesFreshAggregation("var_pop", equalValues);
        assertMatchesFreshAggregation("skewness", equalValues);
        assertMatchesFreshAggregation("corr", y, equalValues);
        assertMatchesFreshAggregation("regr_slope", y, equalValues);
    }

    @Test
    public void testPeersHaveEqualResults()
    {
        // the rows of a peer group have the same frame, so even the last digits of their results are equal
        int rows = 400;
        WindowIndex partition = new PagesWindowIndex(createPagesIndex(rows, new Column(DOUBLE, row -> 0.1 + random(row, 1000))), 0, rows);
        ResolvedFunction variance = resolveFunction("var_pop", DOUBLE);
        WindowFunction function = createSupplier(variance, variance.signature()).createWindowFunction(false, ImmutableList.of());
        List<Object> results = evaluate(function, DOUBLE, partition, createFrames(rows, (_, last) -> new Frame(0, last)), FrameExclusion.GROUP);
        for (int row = 0; row < rows; row++) {
            assertThat(results.get(row)).describedAs("row %s", row).isEqualTo(results.get(row - (row % PEER_GROUP_SIZE)));
        }
    }

    private void assertMatchesFreshAggregation(String name, Column... columns)
    {
        assertIsCloseToFreshAggregation(name, 0, columns);
    }

    private void assertIsCloseToFreshAggregation(String name, double relativeTolerance, Column... columns)
    {
        assertIsCloseToFreshAggregation(name, relativeTolerance, ImmutableList.of(SLIDING_FRAMES), ImmutableList.of(FrameExclusion.NO_OTHERS, FrameExclusion.CURRENT_ROW), columns);
    }

    private void assertIsCloseToFreshAggregation(String name, double relativeTolerance, List<FrameSequence> sequences, List<FrameExclusion> exclusions, Column... columns)
    {
        ResolvedFunction resolvedFunction = resolveFunction(name, Stream.of(columns).map(Column::type).toArray(Type[]::new));
        AggregationWindowFunctionSupplier supplier = createSupplier(resolvedFunction, resolvedFunction.signature());
        assertThat(isCombinable(supplier)).isTrue();

        // the function processes all partitions, as it does in a query
        WindowFunction function = supplier.createWindowFunction(false, ImmutableList.of());
        Type outputType = resolvedFunction.signature().getReturnType();
        PagesIndex pagesIndex = createPagesIndex(PARTITION_SIZES.stream().mapToInt(Integer::intValue).sum(), columns);
        for (FrameSequence sequence : sequences) {
            for (FrameExclusion exclusion : exclusions) {
                int partitionStart = 0;
                for (int partitionSize : PARTITION_SIZES) {
                    WindowIndex partition = new PagesWindowIndex(pagesIndex, partitionStart, partitionStart + partitionSize);
                    partitionStart += partitionSize;

                    List<Frame> frames = createFrames(partitionSize, sequence.function());
                    List<Object> actual = evaluate(function, outputType, partition, frames, exclusion);
                    List<Object> expected = evaluateFresh(() -> supplier.createWindowAccumulator(ImmutableList.of()), outputType, partition, frames, exclusion);
                    assertThat(actual)
                            .describedAs("%s over %s frames of %s rows, exclude %s", name, sequence.name(), partitionSize, exclusion)
                            .usingElementComparator((left, right) -> isClose(left, right, relativeTolerance) ? 0 : 1)
                            .containsExactlyElementsOf(expected);
                }
            }
        }
    }

    private static boolean isClose(Object actual, Object expected, double relativeTolerance)
    {
        if (relativeTolerance > 0 && actual instanceof Double actualDouble && expected instanceof Double expectedDouble) {
            return abs(actualDouble - expectedDouble) <= abs(expectedDouble) * relativeTolerance;
        }
        return Objects.equals(actual, expected);
    }

    @Test
    public void testWorkPerRow()
    {
        int rows = 10_000;

        // frames that only grow add each row once
        assertThat(countWork(rows, (row, _) -> new Frame(0, row), FrameExclusion.NO_OTHERS)).isEqualTo(new Work(rows, 0));
        assertThat(countWork(rows, (_, last) -> new Frame(0, last), FrameExclusion.NO_OTHERS)).isEqualTo(new Work(rows, 0));

        // frames that are narrower than a leaf are read row by row
        assertThat(countWork(rows, (row, last) -> new Frame(max(row - 5, 0), min(row + 5, last)), FrameExclusion.NO_OTHERS).combines()).isZero();

        // other frames read less than a leaf at each end of a range, and an exclusion splits the frame into two ranges
        assertWorkPerRow(countWork(rows, (row, last) -> new Frame(max(row - 2_000, 0), min(row + 2_000, last)), FrameExclusion.NO_OTHERS), rows, 1);
        assertWorkPerRow(countWork(rows, (row, last) -> new Frame(row, last), FrameExclusion.NO_OTHERS), rows, 1);
        assertWorkPerRow(countWork(rows, (_, last) -> new Frame(0, last), FrameExclusion.CURRENT_ROW), rows, 2);
    }

    private static void assertWorkPerRow(Work work, int rows, int ranges)
    {
        // each row is also added once to a leaf, and once to the first frame
        assertThat(work.addedRows()).isLessThan(rows * (2 * 16L * ranges + 2));
        assertThat(work.combines()).isLessThan(rows * (2 * 10L * ranges));
    }

    private static Work countWork(int rows, FrameFunction frames, FrameExclusion exclusion)
    {
        AtomicLong addedRows = new AtomicLong();
        AtomicLong combines = new AtomicLong();
        WindowFunction function = new AggregateWindowFunction(() -> new CountingAccumulator(addedRows, combines), false, BIGINT);
        WindowIndex partition = new PagesWindowIndex(createPagesIndex(rows, new Column(BIGINT, row -> (long) row)), 0, rows);
        evaluate(function, BIGINT, partition, createFrames(rows, frames), exclusion);
        return new Work(addedRows.get(), combines.get());
    }

    @Test
    public void testMemoryUsage()
    {
        int rows = 20_000;
        AtomicLong addedRows = new AtomicLong();
        AtomicLong combines = new AtomicLong();
        AggregateWindowFunction function = new AggregateWindowFunction(() -> new CountingAccumulator(addedRows, combines), false, BIGINT);
        AtomicLong reportedSize = new AtomicLong();
        function.setMemoryUpdater(() -> reportedSize.set(function.getEstimatedSize()));
        function.reset(new PagesWindowIndex(createPagesIndex(rows, new Column(BIGINT, row -> (long) row)), 0, rows));
        BlockBuilder output = BIGINT.createBlockBuilder(null, rows);

        // the first frame does not use the tree, and the next two build a leaf each
        processRow(function, output, 0, new Frame(1, 1));
        processRow(function, output, 1, new Frame(0, 15));
        long sizeWithLeaf = function.getEstimatedSize();
        processRow(function, output, 2, new Frame(16, 31));
        assertThat(function.getEstimatedSize()).isEqualTo(sizeWithLeaf + CountingAccumulator.ESTIMATED_SIZE);
        processRow(function, output, 3, new Frame(0, 31));
        assertThat(function.getEstimatedSize()).isEqualTo(sizeWithLeaf + 2 * CountingAccumulator.ESTIMATED_SIZE);

        processRow(function, output, 4, new Frame(4, rows - 1));
        assertThat(reportedSize.get()).isGreaterThan(rows / 16 * CountingAccumulator.ESTIMATED_SIZE / 2);

        for (int row = 5; row < rows; row++) {
            processRow(function, output, row, new Frame(row, rows - 1));
        }
        assertThat(function.getEstimatedSize()).isEqualTo(CountingAccumulator.ESTIMATED_SIZE);
    }

    private static void processRow(WindowFunction function, BlockBuilder output, int row, Frame frame)
    {
        function.processRow(output, row, row, frame.start(), frame.end(), 0, -1, -1);
    }

    @Test
    public void testMemoryUsageOfSharedResult()
    {
        int rows = 1000;
        ResolvedFunction arrayAgg = resolveFunction("array_agg", BIGINT);
        AggregateWindowFunction function = (AggregateWindowFunction) createSupplier(arrayAgg, arrayAgg.signature()).createWindowFunction(false, ImmutableList.of());
        function.reset(new PagesWindowIndex(createPagesIndex(rows, new Column(BIGINT, row -> (long) row)), 0, rows));
        BlockBuilder output = arrayAgg.signature().getReturnType().createBlockBuilder(null, rows);

        Frame frame = new Frame(0, rows - 1);
        processRow(function, output, 0, frame);
        long sizeWithoutResult = function.getEstimatedSize();
        processRow(function, output, 1, frame);
        assertThat(function.getEstimatedSize()).isGreaterThanOrEqualTo(sizeWithoutResult + (long) rows * Long.BYTES);

        for (int row = 2; row < rows; row++) {
            processRow(function, output, row, frame);
        }
        assertThat(function.getEstimatedSize()).isEqualTo(sizeWithoutResult);
    }

    @Test
    public void testRestoringExcludedRowsDoesNotUpdateMemory()
    {
        int rows = 20_000;
        AggregateWindowFunction function = new AggregateWindowFunction(CountWindowAccumulator::new, true, BIGINT);
        AtomicLong memoryUpdates = new AtomicLong();
        function.setMemoryUpdater(memoryUpdates::incrementAndGet);
        function.reset(new PagesWindowIndex(createPagesIndex(rows, new Column(BIGINT, row -> (long) row)), 0, rows));
        BlockBuilder output = BIGINT.createBlockBuilder(null, 3);

        function.processRow(output, 0, rows - 1, 0, rows - 1, 0, rows - 1, -1);
        long updates = memoryUpdates.get();
        function.processRow(output, 0, rows - 1, 0, rows - 1, 0, rows - 1, 10_000);
        function.processRow(output, 0, rows - 1, 0, rows - 1, 0, rows - 1, -1);
        assertThat(memoryUpdates.get()).isEqualTo(updates);
    }

    @Test
    public void testCombinableAggregations()
    {
        assertThat(isCombinable("min_by", VARCHAR, BIGINT)).isTrue();
        assertThat(isCombinable("arbitrary", VARCHAR)).isTrue();

        // the state grows with the number of rows
        assertThat(isCombinable("array_agg", BIGINT)).isFalse();
        // the state is a large object
        assertThat(isCombinable("approx_distinct", BIGINT)).isFalse();
        assertThat(isCombinable("any_value", TDIGEST)).isFalse();
        // these sums have a window accumulator that removes rows instead
        assertThat(isCombinable("sum", BIGINT)).isFalse();
        assertThat(isCombinable("sum", DOUBLE)).isFalse();
        assertThat(isCombinable("sum", REAL)).isFalse();
        // the sum of a part of the frame can overflow
        assertThat(isCombinable("sum", createIntervalDayTimeType(DAY, SECOND, 9, 12))).isFalse();

        // a combine function of a plugin may not accept an empty state, or may change the other state
        ResolvedFunction min = resolveFunction("min", BIGINT);
        for (CatalogSchemaFunctionName pluginFunction : ImmutableList.of(builtinFunctionName("plugin_min"), new CatalogSchemaFunctionName("plugin", "functions", "min"))) {
            BoundSignature signature = new BoundSignature(pluginFunction, min.signature().getReturnType(), min.signature().getArgumentTypes());
            assertThat(isCombinable(createSupplier(min, signature))).isFalse();
        }
    }

    private boolean isCombinable(String name, Type... argumentTypes)
    {
        ResolvedFunction function = resolveFunction(name, argumentTypes);
        return isCombinable(createSupplier(function, function.signature()));
    }

    private static boolean isCombinable(AggregationWindowFunctionSupplier supplier)
    {
        return supplier.createWindowAccumulator(ImmutableList.of()) instanceof CombinableWindowAccumulator;
    }

    private static List<Frame> createFrames(int rows, FrameFunction function)
    {
        return IntStream.range(0, rows)
                .mapToObj(row -> function.frame(row, rows - 1))
                .map(frame -> frame.start() > frame.end() ? Frame.EMPTY : frame)
                .collect(toImmutableList());
    }

    // adds scattered nulls, and a run of nulls that leaves some nodes without any value
    private static IntFunction<Object> withNulls(IntFunction<Object> values)
    {
        return row -> row % 7 == 3 || (row >= 120 && row < 330) ? null : values.apply(row);
    }

    private static long random(int row, int bound)
    {
        return new Random(row * 31L).nextInt(bound);
    }

    private static List<Object> evaluate(WindowFunction function, Type outputType, WindowIndex partition, List<Frame> frames, FrameExclusion exclusion)
    {
        function.reset(partition);
        BlockBuilder output = outputType.createBlockBuilder(null, frames.size());
        for (int row = 0; row < frames.size(); row++) {
            Frame frame = frames.get(row);
            Hole hole = Hole.create(row, frame, exclusion);
            int peerGroupStart = row - (row % PEER_GROUP_SIZE);
            function.processRow(output, peerGroupStart, peerGroupStart + PEER_GROUP_SIZE - 1, frame.start(), frame.end(), hole.start(), hole.end(), hole.keptRow());
        }
        return toObjects(outputType, output.build());
    }

    private static List<Object> evaluateFresh(Supplier<WindowAccumulator> accumulatorFactory, Type outputType, WindowIndex partition, List<Frame> frames, FrameExclusion exclusion)
    {
        BlockBuilder output = outputType.createBlockBuilder(null, frames.size());
        for (int row = 0; row < frames.size(); row++) {
            Frame frame = frames.get(row);
            Hole hole = Hole.create(row, frame, exclusion);
            WindowAccumulator accumulator = accumulatorFactory.get();
            for (int position = max(frame.start(), 0); position <= frame.end(); position++) {
                if (position < hole.start() || position > hole.end() || position == hole.keptRow()) {
                    accumulator.addInput(partition, position, position);
                }
            }
            accumulator.output(output);
        }
        return toObjects(outputType, output.build());
    }

    private static List<Object> toObjects(Type type, Block block)
    {
        // the values contain nulls
        return IntStream.range(0, block.getPositionCount())
                .mapToObj(position -> type.getObjectValue(block, position))
                .toList();
    }

    private ResolvedFunction resolveFunction(String name, Type... argumentTypes)
    {
        return functionResolution.resolveFunction(name, fromTypes(argumentTypes));
    }

    private AggregationWindowFunctionSupplier createSupplier(ResolvedFunction function, BoundSignature signature)
    {
        return new AggregationWindowFunctionSupplier(
                signature,
                functionResolution.getPlannerContext().getFunctionManager().getAggregationImplementation(function),
                function.functionNullability());
    }

    private static PagesIndex createPagesIndex(int rows, Column... columns)
    {
        List<Type> types = Stream.of(columns).map(Column::type).collect(toImmutableList());
        RowPagesBuilder pages = rowPagesBuilder(types);
        for (int row = 0; row < rows; row++) {
            int position = row;
            pages.row(Stream.of(columns).map(column -> column.values().apply(position)).toArray());
        }
        PagesIndex pagesIndex = new PagesIndex.TestingFactory(false).newPagesIndex(types, rows);
        pages.build().forEach(pagesIndex::addPage);
        return pagesIndex;
    }

    private record Column(Type type, IntFunction<Object> values) {}

    private record FrameSequence(String name, FrameFunction function) {}

    private interface FrameFunction
    {
        Frame frame(int row, int last);
    }

    private record Frame(int start, int end)
    {
        public static final Frame EMPTY = new Frame(-1, -1);
    }

    private record Hole(int start, int end, int keptRow)
    {
        // excludes rows as RegularWindowPartition does
        public static Hole create(int row, Frame frame, FrameExclusion exclusion)
        {
            int start = row;
            int end = row;
            if (exclusion != FrameExclusion.CURRENT_ROW) {
                start = row - (row % PEER_GROUP_SIZE);
                end = start + PEER_GROUP_SIZE - 1;
            }
            start = max(start, frame.start());
            end = min(end, frame.end());
            if (exclusion == FrameExclusion.NO_OTHERS || start > end) {
                return new Hole(0, -1, -1);
            }

            boolean keepsRow = exclusion == FrameExclusion.TIES && row >= frame.start() && row <= frame.end();
            return new Hole(start, end, keepsRow ? row : -1);
        }
    }

    private record Work(long addedRows, long combines) {}

    private record CountingAccumulator(AtomicLong addedRows, AtomicLong combines)
            implements CombinableWindowAccumulator
    {
        private static final long ESTIMATED_SIZE = 100;

        @Override
        public long getEstimatedSize()
        {
            return ESTIMATED_SIZE;
        }

        @Override
        public WindowAccumulator copy()
        {
            return this;
        }

        @Override
        public void addInput(WindowIndex index, int startPosition, int endPosition)
        {
            addedRows.addAndGet(endPosition - startPosition + 1);
        }

        @Override
        public void combine(CombinableWindowAccumulator other)
        {
            combines.incrementAndGet();
        }

        @Override
        public void output(BlockBuilder blockBuilder)
        {
            blockBuilder.appendNull();
        }
    }
}
