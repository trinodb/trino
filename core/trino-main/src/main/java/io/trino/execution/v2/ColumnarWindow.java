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
package io.trino.execution.v2;

import io.airlift.slice.Slice;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.SqlFunction;
import io.trino.operator.PagesHashStrategy;
import io.trino.operator.aggregation.BigintAverageAggregations;
import io.trino.operator.aggregation.BigintSumAggregation;
import io.trino.operator.aggregation.CountAggregation;
import io.trino.operator.aggregation.CountColumn;
import io.trino.operator.aggregation.DecimalAverageAggregation;
import io.trino.operator.aggregation.DecimalSumAggregation;
import io.trino.operator.aggregation.DoubleAverageAggregations;
import io.trino.operator.aggregation.DoubleSumAggregation;
import io.trino.operator.aggregation.MaxAggregationFunction;
import io.trino.operator.aggregation.MinAggregationFunction;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowAndLongState;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowAndLongStateFactory;
import io.trino.operator.window.DenseRankFunction;
import io.trino.operator.window.FrameInfo;
import io.trino.operator.window.RankFunction;
import io.trino.operator.window.RowNumberFunction;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShortArrayBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.function.FunctionId;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import io.trino.sql.planner.plan.FrameExclusion;
import io.trino.type.BigintOperators;
import jakarta.annotation.Nullable;

import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.IntFunction;
import java.util.function.LongConsumer;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.primitives.Ints.toArray;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.operator.aggregation.AggregationFromAnnotationsParser.parseFunctionDefinitions;
import static io.trino.operator.window.WindowAnnotationsParser.parseFunctionDefinition;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.Int128Math.addWithOverflow;
import static io.trino.sql.planner.plan.FrameBoundType.CURRENT_ROW;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_FOLLOWING;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_PRECEDING;
import static io.trino.sql.planner.plan.WindowFrameType.ROWS;
import static java.lang.Double.doubleToLongBits;
import static java.lang.Math.ceilDiv;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.multiplyExact;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

/// Evaluates window functions over pages of rows in window order, a column at a time. The blocks of
/// the sorted pages become output columns as they are, and each function reads its argument and
/// writes its values in loops of its own, where a regular window partition appends each row to the
/// output and frames each function for it through a window index.
///
/// The functions are `row_number`, `rank` and `dense_rank`, and `count`, `sum`, `avg`, `min` and
/// `max` over a frame without exclusion that starts at `UNBOUNDED PRECEDING` and ends at
/// `CURRENT ROW` or `UNBOUNDED FOLLOWING`. Such a frame only grows, so each function keeps one
/// running value for the partition.
///
/// A frame that ends with the partition, or with the current row's peer group, has its value once
/// that group of rows ends. Its function then writes the value for all of them, so the pages of an
/// unfinished group wait here, and count in [#retainedBytes()].
///
/// The running values follow the window accumulators of the same functions: a `bigint` sum fails
/// on overflow at the row that overflows, a decimal sum counts its 128-bit overflows and fails
/// at a row whose sum is out of range, a `double` sum adds the values in row order, and a function
/// over no non-null value yet is null.
final class ColumnarWindow
{
    enum Kind
    {
        RANK,
        DENSE_RANK,
        COUNT,
        SUM_BIGINT,
        SUM_DOUBLE,
        SUM_DECIMAL,
        AVG_BIGINT,
        AVG_DOUBLE,
        AVG_DECIMAL,
        MIN_LONG,
        MAX_LONG,
        MIN_LONG_DECIMAL,
        MAX_LONG_DECIMAL,
    }

    /// The rows that share one frame, and so one value. A frame ends with them.
    enum FrameGroup
    {
        ROW,
        PEERS,
        PARTITION,
    }

    /// A window function that can be evaluated by column. The argument channel is -1 for a function without an
    /// argument, such as the count of rows.
    record ColumnarFunction(Kind kind, int argumentChannel, @Nullable Type argumentType, FrameGroup frameGroup)
    {
        ColumnarFunction
        {
            requireNonNull(kind, "kind is null");
            requireNonNull(frameGroup, "frameGroup is null");
        }

        // Whether rows wait for its value, which the end of their peer group or partition gives
        private boolean waitsForGroup()
        {
            return frameGroup != FrameGroup.ROW;
        }

        private long valueBytes(long rows)
        {
            long bytesPerRow = hasDecimalValues() ? 2 * Long.BYTES : Long.BYTES;
            if (kind == Kind.MIN_LONG || kind == Kind.MAX_LONG) {
                bytesPerRow += switch (argumentType) {
                    case IntegerType _, DateType _ -> Integer.BYTES;
                    case SmallintType _ -> Short.BYTES;
                    case TinyintType _ -> Byte.BYTES;
                    default -> 0;
                };
            }
            return multiplyExact(rows, bytesPerRow) + ceilDiv(rows, Long.SIZE) * Long.BYTES;
        }

        // Whether the values are long decimals, in two longs each
        private boolean hasDecimalValues()
        {
            return switch (kind) {
                case SUM_DECIMAL, MIN_LONG_DECIMAL, MAX_LONG_DECIMAL -> true;
                case AVG_DECIMAL -> !((DecimalType) argumentType).isShort();
                default -> false;
            };
        }
    }

    // The built-in functions evaluated here. Plugins can add functions with the same
    // names, such as an overload of `max` for a type, to the same catalog.
    private static final Set<FunctionId> BUILT_IN_FUNCTIONS = Stream.concat(
                    Stream.of(RowNumberFunction.class, RankFunction.class, DenseRankFunction.class)
                            .flatMap(clazz -> parseFunctionDefinition(clazz).stream())
                            .map(SqlFunction::getFunctionMetadata),
                    Stream.of(
                                    CountAggregation.class,
                                    CountColumn.class,
                                    BigintSumAggregation.class,
                                    DoubleSumAggregation.class,
                                    DecimalSumAggregation.class,
                                    BigintAverageAggregations.class,
                                    DoubleAverageAggregations.class,
                                    DecimalAverageAggregation.class,
                                    MinAggregationFunction.class,
                                    MaxAggregationFunction.class)
                            .flatMap(clazz -> parseFunctionDefinitions(clazz).stream())
                            .map(SqlFunction::getFunctionMetadata))
            .map(FunctionMetadata::getFunctionId)
            .collect(toImmutableSet());

    private final List<ColumnarFunction> functions;
    private final int[] outputChannels;
    private final KeyColumns partitionKeys;
    private final KeyColumns orderKeys;
    private final Evaluation[] evaluations;

    // Pages not returned yet, in order
    private final Deque<WindowPage> pages = new ArrayDeque<>();
    // The bytes of these pages and the page returned last
    private long retainedBytes;
    private long deliveredBytes;
    private long rowCount;

    // Receives the number of rows of each partition once it ends
    private final LongConsumer partitionRowCounts;
    private long partitionStart;

    // Working memory of addPage: whether each row of its page starts a partition, or a peer group
    private boolean[] startsPartition = new boolean[0];
    private boolean[] startsPeerGroup = new boolean[0];
    // The positions of the rows that do
    private int[] partitionStarts = new int[0];
    private int[] peerGroupStarts = new int[0];

    /// @param types the types of the sorted pages
    /// @param keyStrategies compares rows by one channel, in pages of only this channel
    /// @param partitionRowCounts receives the number of rows of each partition once it ends
    ColumnarWindow(
            List<ColumnarFunction> functions,
            int[] outputChannels,
            List<Type> types,
            List<Integer> partitionChannels,
            List<Integer> orderChannels,
            IntFunction<PagesHashStrategy> keyStrategies,
            LongConsumer partitionRowCounts)
    {
        checkArgument(!functions.isEmpty(), "No window functions");
        this.functions = List.copyOf(functions);
        this.outputChannels = requireNonNull(outputChannels, "outputChannels is null");
        partitionKeys = new KeyColumns(types, partitionChannels, keyStrategies);
        orderKeys = new KeyColumns(types, orderChannels, keyStrategies);
        evaluations = functions.stream().map(ColumnarWindow::createEvaluation).toArray(Evaluation[]::new);
        this.partitionRowCounts = requireNonNull(partitionRowCounts, "partitionRowCounts is null");
    }

    /// How to evaluate a built-in window or aggregate function over a frame by column, if it can be. The caller
    /// checks that the function is from the global catalog, as function ids are only unique within a catalog, and
    /// that it is called without `DISTINCT`, `IGNORE NULLS` or an ordering of its arguments.
    static Optional<ColumnarFunction> columnarFunction(ResolvedFunction function, List<Integer> argumentChannels, FrameInfo frame)
    {
        if (!BUILT_IN_FUNCTIONS.contains(function.functionId())) {
            return Optional.empty();
        }
        String name = function.name().functionName();
        List<Type> argumentTypes = function.signature().getArgumentTypes();
        // The ranking functions ignore the frame.
        Optional<Kind> ranking = switch (name) {
            case "row_number" -> Optional.of(Kind.COUNT);
            case "rank" -> Optional.of(Kind.RANK);
            case "dense_rank" -> Optional.of(Kind.DENSE_RANK);
            default -> Optional.empty();
        };
        if (ranking.isPresent()) {
            return argumentTypes.isEmpty() ? Optional.of(new ColumnarFunction(ranking.get(), -1, null, FrameGroup.ROW)) : Optional.empty();
        }
        if (frame.getStartType() != UNBOUNDED_PRECEDING || frame.getExclusion() != FrameExclusion.NO_OTHERS) {
            return Optional.empty();
        }
        FrameGroup frameGroup;
        if (frame.getEndType() == UNBOUNDED_FOLLOWING) {
            frameGroup = FrameGroup.PARTITION;
        }
        else if (frame.getEndType() == CURRENT_ROW) {
            frameGroup = frame.getType() == ROWS ? FrameGroup.ROW : FrameGroup.PEERS;
        }
        else {
            return Optional.empty();
        }
        if (name.equals("count") && argumentTypes.isEmpty()) {
            return Optional.of(new ColumnarFunction(Kind.COUNT, -1, null, frameGroup));
        }
        if (argumentTypes.size() != 1) {
            return Optional.empty();
        }
        Type type = argumentTypes.getFirst();
        int channel = argumentChannels.getFirst();
        Optional<Kind> kind = switch (name) {
            case "count" -> Optional.of(Kind.COUNT);
            case "sum" -> switch (type) {
                case BigintType _ -> Optional.of(Kind.SUM_BIGINT);
                case DoubleType _ -> Optional.of(Kind.SUM_DOUBLE);
                case DecimalType _ -> Optional.of(Kind.SUM_DECIMAL);
                default -> Optional.empty();
            };
            case "avg" -> switch (type) {
                case BigintType _ -> Optional.of(Kind.AVG_BIGINT);
                case DoubleType _ -> Optional.of(Kind.AVG_DOUBLE);
                case DecimalType _ -> Optional.of(Kind.AVG_DECIMAL);
                default -> Optional.empty();
            };
            case "min", "max" -> {
                boolean min = name.equals("min");
                if (isSignedLong(type)) {
                    yield Optional.of(min ? Kind.MIN_LONG : Kind.MAX_LONG);
                }
                if (type instanceof DecimalType decimal && !decimal.isShort()) {
                    yield Optional.of(min ? Kind.MIN_LONG_DECIMAL : Kind.MAX_LONG_DECIMAL);
                }
                yield Optional.empty();
            }
            default -> Optional.empty();
        };
        return kind.map(value -> new ColumnarFunction(value, channel, type, frameGroup));
    }

    /// Whether pages can wait here for the value of a function, which the end of a peer group or partition gives
    static boolean holdsGroups(List<ColumnarFunction> functions)
    {
        return functions.stream().anyMatch(ColumnarFunction::waitsForGroup);
    }

    /// The memory of the function values of this many rows, assuming that every function has a null value.
    /// A minimum or maximum of a type narrower than a long is copied to an array of that type as its page
    /// is returned, while the page still holds the longs.
    static long valueBytes(List<ColumnarFunction> functions, long rows)
    {
        return functions.stream().mapToLong(function -> function.valueBytes(rows)).sum();
    }

    // Types whose values order as their signed long representation
    private static boolean isSignedLong(Type type)
    {
        return type instanceof BigintType
                || type instanceof IntegerType
                || type instanceof SmallintType
                || type instanceof TinyintType
                || type instanceof DateType
                || (type instanceof DecimalType decimal && decimal.isShort());
    }

    private static Evaluation createEvaluation(ColumnarFunction function)
    {
        return switch (function.kind()) {
            case RANK, DENSE_RANK -> new Ranking(function.kind() == Kind.DENSE_RANK);
            case COUNT -> new Count();
            case SUM_BIGINT -> new BigintSum();
            case SUM_DOUBLE, AVG_DOUBLE, AVG_BIGINT -> new DoubleSum(function.kind());
            case SUM_DECIMAL -> new DecimalSum(Optional.empty());
            case AVG_DECIMAL -> new DecimalSum(Optional.of((DecimalType) function.argumentType()));
            case MIN_LONG, MAX_LONG -> new LongExtreme(function.argumentType(), function.kind() == Kind.MIN_LONG);
            case MIN_LONG_DECIMAL, MAX_LONG_DECIMAL -> new DecimalExtreme(function.kind() == Kind.MIN_LONG_DECIMAL);
        };
    }

    /// The most rows to add in one page, so that their function values take about the bytes of a full page
    int maxPageRows()
    {
        // Rows that fill a word of null bits have the exact bytes per row
        return toIntExact(max(1, (long) DEFAULT_MAX_PAGE_SIZE_IN_BYTES * Long.SIZE / valueBytes(functions, Long.SIZE)));
    }

    /// Evaluates the functions for the next rows in window order, at least one and at most [#maxPageRows()].
    /// The blocks of the page become output.
    ///
    /// @param pageBytes the memory of these blocks, or 0 when a later page has the same blocks and counts them
    void addPage(Page page, long pageBytes)
    {
        int count = page.getPositionCount();
        WindowPage windowPage = new WindowPage(page, pageBytes, rowCount, functions);
        pages.addLast(windowPage);
        retainedBytes += windowPage.retainedBytes;

        if (startsPartition.length < count) {
            startsPartition = new boolean[count];
            startsPeerGroup = new boolean[count];
            partitionStarts = new int[count];
            peerGroupStarts = new int[count];
        }
        Arrays.fill(startsPartition, 0, count, false);
        startsPartition[0] = rowCount == 0;
        partitionKeys.markChanges(page, startsPartition);
        System.arraycopy(startsPartition, 0, startsPeerGroup, 0, count);
        orderKeys.markChanges(page, startsPeerGroup);
        int partitions = positions(startsPartition, count, partitionStarts);
        int peerGroups = positions(startsPeerGroup, count, peerGroupStarts);
        for (int i = 0; i < partitions; i++) {
            endPartition(rowCount + partitionStarts[i]);
        }

        for (int i = 0; i < evaluations.length; i++) {
            ColumnarFunction function = functions.get(i);
            Block argument = function.argumentChannel() < 0 ? null : page.getBlock(function.argumentChannel());
            switch (evaluations[i]) {
                case Ranking ranking -> ranking.rank(windowPage.outputs[i], peerGroupStarts, peerGroups, startsPartition, count);
                case Aggregate aggregate -> {
                    switch (function.frameGroup()) {
                        case ROW -> evaluateRows(aggregate, argument, windowPage.outputs[i], partitions, count);
                        case PEERS -> evaluateGroups(i, argument, windowPage, peerGroupStarts, peerGroups);
                        case PARTITION -> evaluateGroups(i, argument, windowPage, partitionStarts, partitions);
                    }
                }
            }
        }
        rowCount += count;
    }

    /// Ends the last partition
    void finish()
    {
        for (int i = 0; i < evaluations.length; i++) {
            if (functions.get(i).waitsForGroup()) {
                endGroup(i, rowCount);
            }
        }
        endPartition(rowCount);
    }

    // Ends the partition before this row, if there is one
    private void endPartition(long end)
    {
        if (end > partitionStart) {
            partitionRowCounts.accept(end - partitionStart);
            partitionStart = end;
        }
    }

    /// The next page whose values are all written, or null if there is none yet. It counts as retained here
    /// until the next call.
    @Nullable
    Page nextPage()
    {
        retainedBytes -= deliveredBytes;
        deliveredBytes = 0;
        WindowPage page = pages.peekFirst();
        if (page == null) {
            return null;
        }
        for (int i = 0; i < evaluations.length; i++) {
            if (functions.get(i).waitsForGroup() && ((Aggregate) evaluations[i]).groupStart < page.end()) {
                return null;
            }
        }
        pages.removeFirst();
        deliveredBytes = page.retainedBytes;
        Block[] blocks = new Block[outputChannels.length + evaluations.length];
        for (int i = 0; i < outputChannels.length; i++) {
            blocks[i] = page.page.getBlock(outputChannels[i]);
        }
        for (int i = 0; i < evaluations.length; i++) {
            blocks[outputChannels.length + i] = page.outputs[i].toBlock();
        }
        return new Page(page.count(), blocks);
    }

    /// The pages not returned yet and the page returned last, with their function values, and the working
    /// memory of a page
    long retainedBytes()
    {
        return retainedBytes
                + sizeOf(startsPartition) + sizeOf(startsPeerGroup)
                + sizeOf(partitionStarts) + sizeOf(peerGroupStarts)
                + partitionKeys.retainedBytes() + orderKeys.retainedBytes();
    }

    private static int positions(boolean[] selected, int count, int[] positions)
    {
        int size = 0;
        for (int position = 0; position < count; position++) {
            if (selected[position]) {
                positions[size] = position;
                size++;
            }
        }
        return size;
    }

    private void evaluateRows(Aggregate aggregate, @Nullable Block argument, Output output, int partitions, int count)
    {
        int from = 0;
        for (int i = 0; i < partitions; i++) {
            int start = partitionStarts[i];
            if (start > from) {
                aggregate.add(argument, from, start, output);
            }
            aggregate.reset();
            from = start;
        }
        aggregate.add(argument, from, count, output);
    }

    private void evaluateGroups(int function, @Nullable Block argument, WindowPage page, int[] groupStarts, int groups)
    {
        Aggregate aggregate = (Aggregate) evaluations[function];
        int from = 0;
        for (int i = 0; i < groups; i++) {
            int start = groupStarts[i];
            if (start > from) {
                aggregate.add(argument, from, start, null);
            }
            if (aggregate.groupStart < page.firstRow) {
                endGroup(function, page.firstRow + start);
            }
            else if (start > from) {
                // The whole group is in this page
                aggregate.write(page.outputs[function], from, start);
                aggregate.groupStart = page.firstRow + start;
            }
            if (startsPartition[start]) {
                aggregate.reset();
            }
            from = start;
        }
        aggregate.add(argument, from, page.count(), null);
    }

    // Writes the value of the group of rows that ends before this row, which can lie in several pages
    private void endGroup(int function, long end)
    {
        Aggregate aggregate = (Aggregate) evaluations[function];
        long start = aggregate.groupStart;
        Iterator<WindowPage> lastPages = pages.descendingIterator();
        while (lastPages.hasNext()) {
            WindowPage page = lastPages.next();
            int from = (int) max(0, start - page.firstRow);
            int to = (int) min(page.count(), end - page.firstRow);
            if (from < to) {
                aggregate.write(page.outputs[function], from, to);
            }
            if (page.firstRow <= start) {
                break;
            }
        }
        aggregate.groupStart = end;
    }

    /// A page of rows in window order and the function values of its rows
    private static final class WindowPage
    {
        private final Page page;
        private final long firstRow;
        private final Output[] outputs;
        private final long retainedBytes;

        private WindowPage(Page page, long pageBytes, long firstRow, List<ColumnarFunction> functions)
        {
            this.page = page;
            this.firstRow = firstRow;
            outputs = new Output[functions.size()];
            for (int i = 0; i < outputs.length; i++) {
                outputs[i] = new Output(functions.get(i), page.getPositionCount());
            }
            retainedBytes = pageBytes + valueBytes(functions, page.getPositionCount());
        }

        private int count()
        {
            return page.getPositionCount();
        }

        private long end()
        {
            return firstRow + count();
        }
    }

    /// The values of a function for the rows of a page
    private static final class Output
    {
        private final int count;
        private final boolean decimals;
        // The type of a minimum or maximum, which can be narrower than a long
        @Nullable
        private final Type type;
        private final long[] values;
        @Nullable
        private long[] valueIsValid;

        private Output(ColumnarFunction function, int count)
        {
            this.count = count;
            decimals = function.hasDecimalValues();
            type = function.kind() == Kind.MIN_LONG || function.kind() == Kind.MAX_LONG ? function.argumentType() : null;
            values = new long[decimals ? 2 * count : count];
        }

        private void set(int from, int to, long value)
        {
            if (to - from == 1) {
                values[from] = value;
            }
            else {
                Arrays.fill(values, from, to, value);
            }
        }

        private void set(int from, int to, long high, long low)
        {
            for (int position = from; position < to; position++) {
                values[2 * position] = high;
                values[2 * position + 1] = low;
            }
        }

        private void setNull(int from, int to)
        {
            if (valueIsValid == null) {
                valueIsValid = Bitmap.allocateWords(count, true);
            }
            Bitmap.clearBits(valueIsValid, 0, from, to - from);
        }

        private Block toBlock()
        {
            Optional<long[]> valueIsValid = Optional.ofNullable(this.valueIsValid);
            if (decimals) {
                return new Int128ArrayBlock(count, valueIsValid, values);
            }
            return switch (type) {
                case IntegerType _, DateType _ -> {
                    int[] integers = new int[count];
                    for (int position = 0; position < count; position++) {
                        integers[position] = (int) values[position];
                    }
                    yield new IntArrayBlock(count, valueIsValid, integers);
                }
                case SmallintType _ -> {
                    short[] shorts = new short[count];
                    for (int position = 0; position < count; position++) {
                        shorts[position] = (short) values[position];
                    }
                    yield new ShortArrayBlock(count, valueIsValid, shorts);
                }
                case TinyintType _ -> {
                    byte[] bytes = new byte[count];
                    for (int position = 0; position < count; position++) {
                        bytes[position] = (byte) values[position];
                    }
                    yield new ByteArrayBlock(count, valueIsValid, bytes);
                }
                case null, default -> new LongArrayBlock(count, valueIsValid, values);
            };
        }
    }

    private sealed interface Evaluation
            permits Ranking, Aggregate {}

    /// Writes the value of a peer group where it starts, so no row waits for the end of its group
    private static final class Ranking
            implements Evaluation
    {
        private final boolean dense;
        private long rows;
        private long peerGroups;
        private long rank;

        private Ranking(boolean dense)
        {
            this.dense = dense;
        }

        private void rank(Output output, int[] peerGroupStarts, int groups, boolean[] startsPartition, int count)
        {
            int from = 0;
            for (int i = 0; i < groups; i++) {
                int start = peerGroupStarts[i];
                // The rows of the group before this one
                if (start > from) {
                    output.set(from, start, rank);
                    rows += start - from;
                }
                if (startsPartition[start]) {
                    rows = 0;
                    peerGroups = 0;
                }
                peerGroups++;
                rank = dense ? peerGroups : rows + 1;
                from = start;
            }
            output.set(from, count, rank);
            rows += count - from;
        }
    }

    /// The running value of an aggregate function over the rows of a partition
    private abstract static sealed class Aggregate
            implements Evaluation
            permits BigintSum,
                    Count,
                    DecimalExtreme,
                    DecimalSum,
                    DoubleSum,
                    LongExtreme
    {
        // The first row whose value is not written yet, for a frame that ends with a group of rows
        private long groupStart;
        // The non-null values added
        protected long count;

        /// Starts a partition
        void reset()
        {
            count = 0;
        }

        /// Adds the rows `[from, to)` of the argument. With an output, writes the value after each row.
        abstract void add(@Nullable Block argument, int from, int to, @Nullable Output output);

        /// Writes the value for the rows `[from, to)`
        abstract void write(Output output, int from, int to);
    }

    private static final class Count
            extends Aggregate
    {
        @Override
        void add(@Nullable Block argument, int from, int to, @Nullable Output output)
        {
            boolean mayHaveNull = argument != null && argument.mayHaveNull();
            if (output == null && !mayHaveNull) {
                count += to - from;
                return;
            }
            for (int position = from; position < to; position++) {
                if (!mayHaveNull || !argument.isNull(position)) {
                    count++;
                }
                if (output != null) {
                    output.values[position] = count;
                }
            }
        }

        @Override
        void write(Output output, int from, int to)
        {
            output.set(from, to, count);
        }
    }

    private static final class BigintSum
            extends Aggregate
    {
        private long sum;

        @Override
        void reset()
        {
            super.reset();
            sum = 0;
        }

        @Override
        void add(Block argument, int from, int to, @Nullable Output output)
        {
            boolean mayHaveNull = argument.mayHaveNull();
            for (int position = from; position < to; position++) {
                if (!mayHaveNull || !argument.isNull(position)) {
                    sum = BigintOperators.add(sum, BIGINT.getLong(argument, position));
                    count++;
                }
                if (output != null) {
                    write(output, position, position + 1);
                }
            }
        }

        @Override
        void write(Output output, int from, int to)
        {
            if (count == 0) {
                output.setNull(from, to);
            }
            else {
                output.set(from, to, sum);
            }
        }
    }

    /// The sum of doubles, or the average of doubles or longs, which both add up doubles
    private static final class DoubleSum
            extends Aggregate
    {
        private final boolean average;
        private final boolean longs;
        private double sum;

        private DoubleSum(Kind kind)
        {
            average = kind != Kind.SUM_DOUBLE;
            longs = kind == Kind.AVG_BIGINT;
        }

        @Override
        void reset()
        {
            super.reset();
            sum = 0;
        }

        @Override
        void add(Block argument, int from, int to, @Nullable Output output)
        {
            boolean mayHaveNull = argument.mayHaveNull();
            for (int position = from; position < to; position++) {
                if (!mayHaveNull || !argument.isNull(position)) {
                    if (longs) {
                        sum += BIGINT.getLong(argument, position);
                    }
                    else {
                        sum += DOUBLE.getDouble(argument, position);
                    }
                    count++;
                }
                if (output != null) {
                    write(output, position, position + 1);
                }
            }
        }

        @Override
        void write(Output output, int from, int to)
        {
            if (count == 0) {
                output.setNull(from, to);
            }
            else {
                output.set(from, to, doubleToLongBits(average ? sum / count : sum));
            }
        }
    }

    private static final class DecimalSum
            extends Aggregate
    {
        @Nullable
        private final DecimalType averageType;
        private final LongDecimalWithOverflowAndLongState averageState = new LongDecimalWithOverflowAndLongStateFactory().createSingleState();
        private final long[] sum = new long[2];
        private long overflow;

        private DecimalSum(Optional<DecimalType> averageType)
        {
            this.averageType = averageType.orElse(null);
        }

        @Override
        void reset()
        {
            super.reset();
            sum[0] = 0;
            sum[1] = 0;
            overflow = 0;
        }

        @Override
        void add(Block argument, int from, int to, @Nullable Output output)
        {
            boolean mayHaveNull = argument.mayHaveNull();
            Block valueBlock = argument.getUnderlyingValueBlock();
            Int128ArrayBlock decimals = valueBlock instanceof Int128ArrayBlock block ? block : null;
            LongArrayBlock shortDecimals = valueBlock instanceof LongArrayBlock block ? block : null;
            for (int position = from; position < to; position++) {
                if (!mayHaveNull || !argument.isNull(position)) {
                    int valuePosition = argument.getUnderlyingValuePosition(position);
                    if (decimals != null) {
                        overflow += addWithOverflow(sum[0], sum[1], decimals.getInt128High(valuePosition), decimals.getInt128Low(valuePosition), sum, 0);
                    }
                    else {
                        long value = shortDecimals.getLong(valuePosition);
                        overflow += addWithOverflow(sum[0], sum[1], value >> 63, value, sum, 0);
                    }
                    count++;
                }
                if (output != null) {
                    write(output, position, position + 1);
                }
            }
        }

        @Override
        void write(Output output, int from, int to)
        {
            if (count == 0) {
                output.setNull(from, to);
                return;
            }
            if (averageType == null) {
                if (overflow != 0 || Decimals.overflows(sum[0], sum[1])) {
                    throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Decimal overflow");
                }
                output.set(from, to, sum[0], sum[1]);
                return;
            }
            averageState.setLong(count);
            averageState.setDecimal(sum[0], sum[1]);
            averageState.setOverflow(overflow);
            Int128 average = DecimalAverageAggregation.average(averageState, averageType);
            if (averageType.isShort()) {
                output.set(from, to, average.toLongExact());
            }
            else {
                output.set(from, to, average.getHigh(), average.getLow());
            }
        }
    }

    private static final class LongExtreme
            extends Aggregate
    {
        private final Type type;
        private final boolean min;
        private long extreme;

        private LongExtreme(Type type, boolean min)
        {
            this.type = requireNonNull(type, "type is null");
            this.min = min;
        }

        @Override
        void add(Block argument, int from, int to, @Nullable Output output)
        {
            boolean mayHaveNull = argument.mayHaveNull();
            LongArrayBlock longs = argument instanceof LongArrayBlock block ? block : null;
            for (int position = from; position < to; position++) {
                if (!mayHaveNull || !argument.isNull(position)) {
                    long value = longs == null ? type.getLong(argument, position) : longs.getLong(position);
                    if (count == 0 || (min ? value < extreme : value > extreme)) {
                        extreme = value;
                    }
                    count++;
                }
                if (output != null) {
                    write(output, position, position + 1);
                }
            }
        }

        @Override
        void write(Output output, int from, int to)
        {
            if (count == 0) {
                output.setNull(from, to);
            }
            else {
                output.set(from, to, extreme);
            }
        }
    }

    private static final class DecimalExtreme
            extends Aggregate
    {
        private final boolean min;
        private long high;
        private long low;

        private DecimalExtreme(boolean min)
        {
            this.min = min;
        }

        @Override
        void add(Block argument, int from, int to, @Nullable Output output)
        {
            boolean mayHaveNull = argument.mayHaveNull();
            Int128ArrayBlock decimals = (Int128ArrayBlock) argument.getUnderlyingValueBlock();
            for (int position = from; position < to; position++) {
                if (!mayHaveNull || !argument.isNull(position)) {
                    int valuePosition = argument.getUnderlyingValuePosition(position);
                    long valueHigh = decimals.getInt128High(valuePosition);
                    long valueLow = decimals.getInt128Low(valuePosition);
                    int comparison = count == 0 ? 0 : Int128.compare(valueHigh, valueLow, high, low);
                    if (count == 0 || (min ? comparison < 0 : comparison > 0)) {
                        high = valueHigh;
                        low = valueLow;
                    }
                    count++;
                }
                if (output != null) {
                    write(output, position, position + 1);
                }
            }
        }

        @Override
        void write(Output output, int from, int to)
        {
            if (count == 0) {
                output.setNull(from, to);
            }
            else {
                output.set(from, to, high, low);
            }
        }
    }

    /// Finds the rows whose keys differ from the row before, one key column after another
    private static final class KeyColumns
    {
        private final int[] channels;
        private final Type[] types;
        // Compares single-column pages of each key
        private final PagesHashStrategy[] strategies;
        // The keys of the last row of the previous page
        @Nullable
        private Page previousKeys;

        private KeyColumns(List<Type> types, List<Integer> channels, IntFunction<PagesHashStrategy> keyStrategies)
        {
            this.channels = toArray(channels);
            this.types = channels.stream().map(types::get).toArray(Type[]::new);
            strategies = Arrays.stream(this.channels).mapToObj(keyStrategies).toArray(PagesHashStrategy[]::new);
        }

        private long retainedBytes()
        {
            return previousKeys == null ? 0 : previousKeys.getRetainedSizeInBytes();
        }

        private void markChanges(Page page, boolean[] changes)
        {
            if (channels.length == 0) {
                return;
            }
            Page keys = page.getColumns(channels);
            int count = page.getPositionCount();
            for (int i = 0; i < channels.length; i++) {
                if (previousKeys != null && !changes[0]) {
                    changes[0] = !strategies[i].rowIdenticalToRow(0, previousKeys.getColumns(i), 0, keys.getColumns(i));
                }
                markChanges(types[i], keys.getBlock(i), strategies[i], count, changes);
            }
            previousKeys = keys.getSingleValuePage(count - 1);
        }

        private static void markChanges(Type type, Block block, PagesHashStrategy strategy, int count, boolean[] changes)
        {
            if (block instanceof RunLengthEncodedBlock) {
                return;
            }
            boolean mayHaveNull = block.mayHaveNull();
            // For the types of these three cases, values are identical when their bits are
            if (block instanceof LongArrayBlock longs && (type instanceof BigintType || type instanceof DecimalType || type instanceof TimestampType)) {
                for (int position = 1; position < count; position++) {
                    boolean identical = longs.getLong(position - 1) == longs.getLong(position);
                    changes[position] |= mayHaveNull ? differs(longs, position, identical) : !identical;
                }
                return;
            }
            if (block instanceof IntArrayBlock integers && (type instanceof IntegerType || type instanceof DateType)) {
                for (int position = 1; position < count; position++) {
                    boolean identical = integers.getInt(position - 1) == integers.getInt(position);
                    changes[position] |= mayHaveNull ? differs(integers, position, identical) : !identical;
                }
                return;
            }
            if (block instanceof VariableWidthBlock values && (type instanceof VarcharType || type instanceof VarbinaryType)) {
                Slice bytes = values.getRawSlice();
                for (int position = 1; position < count; position++) {
                    int length = values.getSliceLength(position);
                    boolean identical = values.getSliceLength(position - 1) == length &&
                            bytes.equals(values.getRawSliceOffset(position - 1), length, bytes, values.getRawSliceOffset(position), length);
                    changes[position] |= mayHaveNull ? differs(values, position, identical) : !identical;
                }
                return;
            }
            Page page = new Page(block);
            for (int position = 1; position < count; position++) {
                changes[position] |= !strategy.rowIdenticalToRow(position - 1, page, position, page);
            }
        }

        // Whether a row differs from the one before, given whether their values are identical where neither is null
        private static boolean differs(Block block, int position, boolean identicalValues)
        {
            boolean isNull = block.isNull(position);
            return isNull != block.isNull(position - 1) || (!isNull && !identicalValues);
        }
    }
}
