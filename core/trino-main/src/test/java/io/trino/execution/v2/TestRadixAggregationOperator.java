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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableMultiset;
import com.google.common.collect.Multiset;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.units.DataSize;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.v2.FailingSpillStorage.SpillFailure;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.spill.LocalSpillStorage;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.memory.MemoryPool;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.PipelineContext;
import io.trino.operator.TaskContext;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.operator.aggregation.TestingAggregationFunction;
import io.trino.operator.exchange.LocalExchange;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.Int128;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.spiller.SpillerStats;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ValuesNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongConsumer;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMultiset.toImmutableMultiset;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.concurrent.MoreFutures.getDone;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.buffer.CompressionCodec.LZ4;
import static io.trino.execution.v2.RadixAggregation.COMPACTION_SIZE;
import static io.trino.execution.v2.RadixAggregation.PARTITION_BITS;
import static io.trino.execution.v2.TestingHashAggregation.hashAggregation;
import static io.trino.execution.v2.V2DriverHarness.closeLeaseAfterRelease;
import static io.trino.execution.v2.V2DriverHarness.executionContext;
import static io.trino.execution.v2.V2DriverHarness.operator;
import static io.trino.execution.v2.V2DriverHarness.sink;
import static io.trino.execution.v2.V2DriverHarness.source;
import static io.trino.execution.v2.V2DriverHarness.values;
import static io.trino.execution.v2.memory.ReclaimPriority.EVACUATION;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.AggregationNode.singleAggregation;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Collections.nCopies;
import static java.util.Collections.synchronizedList;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

/// Partial aggregations make the states that the radix aggregation and the ordinary final
/// aggregation read, and both must give the same rows, down to the bits of each double.
// The rows of many tests at a time would take a lot of memory
@Execution(SAME_THREAD)
@Timeout(60)
final class TestRadixAggregationOperator
{
    private static final PlanNodeId ID = new PlanNodeId("radix");
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final NullSafeHashCompiler HASH_COMPILER = new NullSafeHashCompiler(TYPE_OPERATORS);
    private static final FlatHashStrategyCompiler HASH_STRATEGY_COMPILER = new FlatHashStrategyCompiler(TYPE_OPERATORS, HASH_COMPILER);
    private static final DataSize MAX_PARTIAL_MEMORY = DataSize.of(64, MEGABYTE);
    private static final int PRODUCERS = 4;
    private static final int CONSUMERS = 4;
    private static final int PAGE_ROWS = 2_000;
    // Replaces few buffered rows with their groups already
    private static final DataSize SMALL_COMPACTION = DataSize.of(1, MEGABYTE);
    private static final DataSize NO_COMPACTION = DataSize.of(1, GIGABYTE);
    // More than a driver keeps to read its file
    private static final long MAX_READER_BYTES = DataSize.of(1, MEGABYTE).toBytes();

    @TempDir
    private Path spillPath;

    // Above those of the harness
    private int nextPipeline = 1_000;

    private final V2DriverHarness harness = V2DriverHarness.create(DataSize.of(4, GIGABYTE), TEST_SESSION, PRODUCERS + CONSUMERS);

    @AfterEach
    void tearDown()
    {
        harness.close();
    }

    /// An aggregation of one channel of the input
    ///
    /// @param stateFunction writes the states
    /// @param aggregation the final step in the plan
    /// @param function reads the states
    private record Call(TestingAggregationFunction stateFunction, Aggregation aggregation, TestingAggregationFunction function) {}

    private static Call call(String name, Type type)
    {
        return call(name, type, type);
    }

    private static Call call(String name, Type stateArgument, Type argument)
    {
        TestingAggregationFunction function = FUNCTIONS.getAggregateFunction(name, fromTypes(argument));
        Reference state = new Reference(function.getIntermediateType(), "state");
        return new Call(
                FUNCTIONS.getAggregateFunction(name, fromTypes(stateArgument)),
                new Aggregation(FUNCTIONS.resolveFunction(name, fromTypes(argument)), ImmutableList.of(state), false, Optional.empty(), Optional.empty(), Optional.empty()),
                function);
    }

    private interface Input
    {
        /// The values of the key and of the argument of each aggregation
        List<Object> row(int producer, int group);
    }

    @ParameterizedTest
    // Groups that fit in the local tables, and groups that do not
    @ValueSource(ints = {10, 50_000})
    void testLargeDecimals(int groups)
            throws Exception
    {
        Type small = createDecimalType(9, 0);
        Type large = createDecimalType(38, 0);
        // Billions of rows make a sum of small decimals pass 64 bits. The state of a sum does not
        // depend on the precision, so a few large decimals make the same one.
        List<Call> calls = ImmutableList.of(call("sum", large, small), call("avg", large, small), call("avg", large));
        BigInteger sum = BigInteger.TEN.pow(30);
        assertSameRows(groups, calls, (producer, group) -> {
            BigInteger value = sum.add(BigInteger.valueOf(group));
            return Arrays.asList(
                    (long) group,
                    Int128.valueOf(value),
                    // These average to half of the group
                    Int128.valueOf(producer % 2 == 0 ? value : sum.negate()),
                    // The sum of these passes 128 bits
                    Int128.valueOf(Decimals.MAX_UNSCALED_DECIMAL.toBigInteger().subtract(BigInteger.valueOf((long) group * producer))));
        });
    }

    @ParameterizedTest
    @ValueSource(ints = {10, 50_000})
    void testNullsAndSpecialDoubles(int groups)
            throws Exception
    {
        List<Call> calls = ImmutableList.of(
                call("sum", DOUBLE),
                call("avg", DOUBLE),
                call("sum", BIGINT),
                call("max", BIGINT),
                call("count", BIGINT),
                call("avg", createDecimalType(38, 0)));
        List<Double> doubles = Arrays.asList(Double.NaN, -0.0, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, Double.MIN_VALUE, null);
        assertSameRows(groups, calls, (producer, group) -> {
            Double real = doubles.get((producer % 2 == 0 ? group : group / doubles.size()) % doubles.size());
            Long integer = null;
            // All of these are null in every third group, which has the null key too, so their states are null
            if (group % 3 > 0 && (group + producer) % 2 == 0) {
                integer = (long) group;
            }
            Int128 decimal = integer == null ? null : Int128.valueOf(integer);
            return Arrays.asList(group == 0 ? null : (long) group, real, real, integer, integer, integer, decimal);
        });
    }

    @Test
    void testOverflow()
            throws Exception
    {
        Type decimal = createDecimalType(38, 0);
        assertOverflow(call("sum", BIGINT), Long.MAX_VALUE, "bigint addition overflow");
        assertOverflow(call("sum", decimal), Decimals.MAX_UNSCALED_DECIMAL, "Decimal overflow");
    }

    // The rows of a group are too far apart for the local tables, so only the groups of the buffered rows are few
    @Test
    void testCompaction()
            throws Exception
    {
        int groups = 50_000;
        Type decimal = createDecimalType(18, 0);
        Type large = createDecimalType(38, 0);
        Int128 value = Int128.valueOf(BigInteger.TEN.pow(30));
        List<Call> calls = ImmutableList.of(call("sum", large, decimal), call("sum", BIGINT), call("avg", DOUBLE), call("count", BIGINT), call("max", BIGINT));
        List<List<Page>> states = partialStates(groups, calls, (producer, group) -> {
            Long key = group == 0 ? null : (long) group;
            Long counted = group % 3 == 0 ? null : 1L;
            return Arrays.asList(key, value, (long) group, (double) group, counted, (long) group * producer);
        }).stream()
                .map(pages -> flatten(nCopies(25, pages)))
                .collect(toImmutableList());
        Multiset<List<Object>> expected = finalRows(calls, flatten(states));

        RadixRun compacting = radixAggregation(harness.task(), calls, states, SMALL_COMPACTION);
        assertThat(rows(calls, compacting.pages())).isEqualTo(expected);

        // The rows take more than half of the memory the query can have, which would hand them over, and the default
        // size for all consumers is even larger
        DataSize limit = DataSize.of(400, MEGABYTE);
        assertThat(limit.toBytes() / 2).isLessThan(CONSUMERS * COMPACTION_SIZE.toBytes());
        RadixRun buffering = radixAggregation(harness.task(), calls, states, NO_COMPACTION);
        assertThat(rows(calls, buffering.pages())).isEqualTo(expected);
        assertThat(buffering.peakBytes()).isGreaterThan(limit.toBytes() / 2);
        TaskContext limited = budgetedTask(limit, DataSize.of(4, GIGABYTE));
        RadixRun run = radixAggregation(limited, calls, states, COMPACTION_SIZE);
        assertThat(rows(calls, run.pages())).isEqualTo(expected);
        assertThat(run.fallbackRows()).isZero();
    }

    @Test
    void testCompactionNearFinish()
    {
        // A driver has a checkpoint after every partition except the last
        int allPartitions = (1 << PARTITION_BITS) - 1;
        // With drivers to come, a driver groups all partitions
        assertThat(compactionCheckpoints(2_000_000, Integer.MAX_VALUE)).isEqualTo(allPartitions);
        // The last driver leaves them to the consumers, which have more cores
        assertThat(compactionCheckpoints(2_000_000, 0)).isZero();
        assertThat(compactionCheckpoints(2_000_000, 10)).isEqualTo(10);
        assertThat(compactionCheckpoints(2_000_000, 4_000)).isEqualTo(4_000);
        // Unless it has so many rows that they would take too much memory
        assertThat(compactionCheckpoints(6_000_000, 0)).isGreaterThanOrEqualTo(allPartitions);
    }

    // The rows do not fit in memory, so the ordinary aggregation takes them. Some have been put aside for a
    // compaction before, which finds that every row is a group or groups the repeats.
    @ParameterizedTest
    @CsvSource({
            "0,  64MB",
            "80, 144MB",
    })
    void testMemoryPressure(int repeats, DataSize budget)
            throws Exception
    {
        List<Call> calls = ImmutableList.of(call("sum", createDecimalType(38, 0)), call("max", BIGINT), call("avg", DOUBLE));
        Input input = (producer, group) -> {
            // The producers have no group in common, and no value is small
            long key = ((long) group * PRODUCERS + producer) * 0x9E37_79B9_7F4A_7C15L;
            return Arrays.asList(key, Int128.valueOf(BigInteger.valueOf(key).multiply(BigInteger.TEN.pow(12))), key, (double) group);
        };
        List<List<Page>> repeated = partialStates(10_000, calls, input);
        List<List<Page>> distinct = partialStates(300_000, calls, input);
        List<List<Page>> states = IntStream.range(0, PRODUCERS)
                .mapToObj(producer -> encode(flatten(ImmutableList.of(flatten(nCopies(repeats, repeated.get(producer))), distinct.get(producer)))))
                .collect(toImmutableList());

        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        TaskContext task = budgetedTask(budget, DataSize.of(256, MEGABYTE), spillSpace);
        RadixRun run = radixAggregation(task, calls, states, SMALL_COMPACTION);
        assertThat(run.fallbackRows()).isPositive();
        if (repeats > 0) {
            // A compaction has grouped some of the rows before. How many depends on the speed of each producer.
            assertThat(run.fallbackRows()).isLessThan(rowCount(flatten(states)) * 9 / 10);
        }
        assertThat(rows(calls, run.pages())).isEqualTo(finalRows(calls, flatten(states)));
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertThat(spillSpace.getCurrentBytes()).isZero();
    }

    // One fallback finds all that the drivers can hold at that time
    @ParameterizedTest
    // The busy driver has part of a local table, or scatters its rows. The late driver has nothing yet, or takes
    // over the rows of one of the finished drivers.
    @CsvSource({
            "2,  0",
            "20, 2",
    })
    void testFallback(int busyPages, int finishedDrivers)
            throws Exception
    {
        List<Call> calls = ImmutableList.of(call("sum", createDecimalType(38, 0)), call("count", BIGINT));
        // Every row is a group, so a driver scatters them once it has filled its local table
        List<List<Page>> states = partialStates(100_000, calls, (producer, group) -> Arrays.asList((long) group, Int128.valueOf(producer + 1), (long) group)).stream()
                .map(pages -> encode(split(pages)))
                .collect(toImmutableList());
        List<Page> finishedInput = states.getFirst();
        Iterator<Page> partlyFilledInput = states.get(1).iterator();
        Iterator<Page> busyInput = states.get(2).iterator();
        Iterator<Page> lateInput = states.get(3).iterator();

        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        TaskContext task = budgetedTask(DataSize.of(64, MEGABYTE), DataSize.of(256, MEGABYTE), spillSpace);
        LocalMemoryContext otherMemory = task.aggregateUserMemoryContext().newLocalMemoryContext("other");
        LocalMemoryContext memory = task.aggregateUserMemoryContext().newLocalMemoryContext("radix");
        RadixAggregation radix = createRadixAggregation(calls, createSpillStorage(), COMPACTION_SIZE, memory);
        List<Page> sent = new ArrayList<>();
        EndpointFactory<Sink> sinks = radix.sinkFactory(1, ID, inputChannels(calls), sink(1, _ -> batch -> sent.add(TestingBatches.copy(batch))));
        radix.noMoreOperators();
        PipelineContext pipeline = task.addPipelineContext(0, true, false, false);
        List<ExecutionContext> contexts = IntStream.range(0, 3 + finishedDrivers)
                .mapToObj(_ -> executionContext(pipeline.addDriverContext()))
                .collect(toImmutableList());
        List<Sink> finished = contexts.stream().skip(3).map(sinks::create).collect(toImmutableList());
        try (Sink partlyFilled = sinks.create(contexts.get(0));
                Sink busy = sinks.create(contexts.get(1));
                Sink late = sinks.create(contexts.get(2))) {
            partlyFilled.emit(Batch.stable(sinkInput(partlyFilledInput.next())));
            for (int i = 0; i < busyPages; i++) {
                busy.emit(Batch.stable(sinkInput(busyInput.next())));
            }
            finishedInput.forEach(page -> finished.forEach(sink -> sink.emit(Batch.stable(sinkInput(page)))));
            finished.forEach(Sink::finish);
            finished.forEach(Sink::close);
            assertThat(sent).isEmpty();
            // The busy driver has taken a batch when another one finds no memory for its rows
            AtomicInteger latePages = new AtomicInteger();
            Page page = sinkInput(busyInput.next());
            busy.emit(Batch.source(page.getPositionCount(), page.getChannelCount(), _ -> false, channel -> {
                if (otherMemory.getBytes() == 0) {
                    otherMemory.setBytes(DataSize.of(40, MEGABYTE).toBytes());
                    while (sent.isEmpty()) {
                        late.emit(Batch.stable(sinkInput(lateInput.next())));
                        latePages.incrementAndGet();
                    }
                }
                return page.getBlock(channel);
            }));
            // The late driver buffers rows only if it has taken over those of another one
            assertThat(latePages.get() > 1).isEqualTo(finishedDrivers > 0);
            long bytesBeforeLastSpill = memory.getBytes();
            partlyFilled.emit(TestingBatches.fromPage(sinkInput(partlyFilledInput.next())));
            // The rows are in files
            assertThat(memory.getBytes()).isLessThan(min(bytesBeforeLastSpill, 3 * MAX_READER_BYTES));
            assertThat(spillSpace.getCurrentBytes()).isPositive();

            partlyFilledInput.forEachRemaining(next -> partlyFilled.emit(TestingBatches.fromPage(sinkInput(next))));
            busyInput.forEachRemaining(next -> busy.emit(Batch.stable(sinkInput(next))));
            lateInput.forEachRemaining(next -> late.emit(Batch.stable(sinkInput(next))));
            partlyFilled.finish();
            busy.finish();
            late.finish();
            assertThat(memory.getBytes()).isZero();
            assertThat(spillSpace.getCurrentBytes()).isZero();
        }
        sinks.close();
        otherMemory.close();
        contexts.forEach(V2DriverHarness::closeLeaseAfterRelease);

        List<Page> input = flatten(ImmutableList.<List<Page>>builder()
                .addAll(nCopies(finishedDrivers, finishedInput))
                .addAll(states.subList(1, PRODUCERS))
                .build());
        // Once for each row, buffered or not
        assertThat(contexts.stream().mapToLong(context -> context.stats().toOperatorStats().getOutputPositions()).sum())
                .isEqualTo(rowCount(input));
        assertThat(exchangedRows(calls, sent)).isEqualTo(finalRows(calls, input));
    }

    // Other queries take more than all memory while the producers hold rows, so nothing gets memory until they
    // give up most of it. They must not wait for the consumers, which have no memory for their first group yet.
    @Test
    void testFullPool()
            throws Exception
    {
        List<Call> calls = ImmutableList.of(call("sum", createDecimalType(38, 0)), call("count", BIGINT));
        // Too many groups for the local tables, and few enough that the consumers need little memory
        BigInteger value = BigInteger.TEN.pow(30);
        Input input = (_, group) -> Arrays.asList((long) group, Int128.valueOf(value.add(BigInteger.valueOf(group))), (long) group);
        List<List<Page>> states = partialStates(40_000, calls, input).stream()
                .map(pages -> flatten(nCopies(20, pages)))
                .collect(toImmutableList());
        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        TaskContext task = budgetedTask(DataSize.of(1, GIGABYTE), DataSize.of(256, MEGABYTE), spillSpace);
        MemoryPool pool = task.getQueryContext().getMemoryPool();
        TaskId otherTask = new TaskId(new StageId("other", 0), 0, 0);
        AtomicLong otherBytes = new AtomicLong();
        RadixRun run = radixAggregation(task, calls, states, NO_COMPACTION, bytes -> {
            if (bytes > DataSize.of(60, MEGABYTE).toBytes() && otherBytes.get() == 0) {
                otherBytes.set(pool.getFreeBytes() + DataSize.of(30, MEGABYTE).toBytes());
                pool.reserve(otherTask, otherBytes.get());
            }
        });
        assertThat(otherBytes.get()).isPositive();
        pool.free(otherTask, otherBytes.get());
        assertThat(run.fallbackRows()).isPositive();
        assertThat(rows(calls, run.pages())).isEqualTo(finalRows(calls, flatten(states)));
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertThat(spillSpace.getCurrentBytes()).isZero();
    }

    // The consumers could not spill the rows, so they only get them with the memory to group them
    @Test
    void testFinishWithoutMemory()
            throws Exception
    {
        List<Call> calls = ImmutableList.of(call("sum", createDecimalType(38, 0)), call("count", BIGINT));
        List<Page> states = partialStates(50_000, calls, (_, group) -> Arrays.asList((long) group, Int128.valueOf(group), (long) group)).getFirst();
        DataSize limit = DataSize.of(256, MEGABYTE);
        TaskContext task = budgetedTask(limit, limit);
        LocalMemoryContext memory = task.aggregateUserMemoryContext().newLocalMemoryContext("radix");
        RadixAggregation radix = createRadixAggregation(calls, createSpillStorage(), COMPACTION_SIZE, memory);
        List<Page> sent = new ArrayList<>();
        EndpointFactory<Sink> sinks = radix.sinkFactory(1, ID, inputChannels(calls), sink(1, _ -> batch -> sent.add(TestingBatches.copy(batch))));
        radix.noMoreOperators();
        ExecutionContext context = executionContext(task.addPipelineContext(0, true, false, false).addDriverContext());
        LocalMemoryContext otherMemory = task.aggregateUserMemoryContext().newLocalMemoryContext("other");
        try (Sink sink = sinks.create(context)) {
            states.forEach(page -> sink.emit(Batch.stable(sinkInput(page))));
            assertThat(sent).isEmpty();
            otherMemory.setBytes(limit.toBytes() - memory.getBytes());
            sink.finish();
            assertThat(memory.getBytes()).isZero();
        }
        otherMemory.close();
        sinks.close();
        closeLeaseAfterRelease(context);
        assertThat(exchangedRows(calls, sent)).isEqualTo(finalRows(calls, states));
    }

    // The rows cannot spill once the consumers have them, so these need no more memory than the last producer reserved
    @ParameterizedTest
    // The groups are in a local table. Or the first partition has many rows of one group, so the table is too small
    // for the next one.
    @CsvSource({
            "10_000,  0",
            "200_000, 100",
    })
    void testFinishWithReservedMemory(int groups, int repeatedPages)
            throws Exception
    {
        List<Call> calls = ImmutableList.of(call("count", BIGINT), call("sum", BIGINT), call("max", BIGINT));
        // Later groups have larger and larger values
        List<Page> distinct = partialStates(groups, calls, (_, group) -> {
            long value = 1L << min(40, group / 250);
            return Arrays.asList((long) group, (long) group, value, -value);
        }).getFirst();
        Page repeated = mapBlocks(distinct.getFirst(), block -> RunLengthEncodedBlock.create(block.getSingleValueBlock(0), PAGE_ROWS));
        List<Page> states = flatten(ImmutableList.of(distinct, nCopies(repeatedPages, repeated)));
        DataSize limit = DataSize.of(256, MEGABYTE);
        TaskContext task = budgetedTask(limit, limit);
        LocalMemoryContext memory = task.aggregateUserMemoryContext().newLocalMemoryContext("radix");
        RadixAggregation radix = createRadixAggregation(calls, createSpillStorage(), COMPACTION_SIZE, memory);
        EndpointFactory<Sink> sinks = radix.sinkFactory(1, ID, inputChannels(calls), sink(1, _ -> _ -> true));
        OperatorFactory operators = radix.operatorFactory(1, ID, operator(1, _ -> {
            throw new AssertionError("Unexpected fallback");
        }));
        PipelineContext pipeline = task.addPipelineContext(0, true, true, false);
        ExecutionContext producer = executionContext(pipeline.addDriverContext());
        ExecutionContext consumer = executionContext(pipeline.addDriverContext());
        LocalMemoryContext otherMemory = task.aggregateUserMemoryContext().newLocalMemoryContext("other");
        List<Page> output = new ArrayList<>();
        try (Operator operator = operators.createOperator(consumer)) {
            radix.noMoreOperators();
            try (Sink sink = sinks.create(producer)) {
                states.forEach(page -> sink.emit(Batch.stable(sinkInput(page))));
                sink.finish();
            }
            sinks.close();
            otherMemory.setBytes(limit.toBytes() - task.getMemoryReservation().toBytes());
            operator.finish(batch -> output.add(TestingBatches.copy(batch)));
        }
        otherMemory.close();
        closeLeaseAfterRelease(producer);
        closeLeaseAfterRelease(consumer);
        assertThat(consumer.stats().toOperatorStats().getInputPositions()).isGreaterThanOrEqualTo(groups);
        assertThat(rows(calls, output)).isEqualTo(finalRows(calls, states));
    }

    private enum Ending
    {
        FINISH,
        CANCEL,
        FAILED_WRITE,
        FAILED_READ,
    }

    // A driver that waits for input spills its rows when the query has to give up memory
    @ParameterizedTest
    @EnumSource(Ending.class)
    void testReclaim(Ending ending)
            throws Exception
    {
        List<Call> calls = ImmutableList.of(call("sum", createDecimalType(38, 0)), call("count", BIGINT));
        List<List<Page>> states = partialStates(100_000, calls, (producer, group) -> Arrays.asList((long) group, Int128.valueOf(producer + 1), (long) group));
        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        MaintenanceHeadroom headroom = createHeadroom();
        DataSize limit = DataSize.of(256, MEGABYTE);
        TaskContext task = harness.budgetedTask(limit, limit, headroom, spillSpace);
        DynamicQueryBudget budget = task.getQueryContext().getDynamicQueryBudget().orElseThrow();
        LocalMemoryContext memory = task.aggregateUserMemoryContext().newLocalMemoryContext("radix");
        FailingSpillStorage spillStorage = new FailingSpillStorage(createSpillStorage(), ending == Ending.FAILED_WRITE ? SpillFailure.APPEND : SpillFailure.READ);
        RadixAggregation radix = createRadixAggregation(calls, spillStorage, COMPACTION_SIZE, memory);
        List<Page> sent = new ArrayList<>();
        EndpointFactory<Sink> sinks = radix.sinkFactory(1, ID, inputChannels(calls), sink(1, _ -> batch -> sent.add(TestingBatches.copy(batch))));
        radix.noMoreOperators();
        PipelineContext pipeline = task.addPipelineContext(0, true, false, false);

        // This leaves rows to the next driver
        List<Page> finishedInput = states.getFirst().stream().map(TestRadixAggregationOperator::sinkInput).collect(toImmutableList());
        TestingExchangeDriver.submit(harness.scheduler(), pipeline.addDriverContext(), values(finishedInput), sinks, () -> {})
                .awaitSuccess();
        SettableFuture<Void> moreInput = SettableFuture.create();
        EndpointFactory<Source> source = source(context -> output -> {
            states.get(1).forEach(page -> output.emit(Batch.stable(sinkInput(page))));
            context.await(moreInput, BlockedReason.SOURCE);
            states.get(2).forEach(page -> output.emit(Batch.stable(sinkInput(page))));
        });
        TestingExchangeDriver driver = TestingExchangeDriver.submit(harness.scheduler(), pipeline.addDriverContext(), source, sinks, () -> {});
        driver.assertBlocked(BlockedReason.SOURCE);
        assertThat(memory.getBytes()).isGreaterThan(MAX_READER_BYTES);
        assertThat(sent).isEmpty();

        if (ending == Ending.FAILED_WRITE) {
            spillStorage.arm();
        }
        budget.setBudget(1, EVACUATION);
        if (ending == Ending.FAILED_WRITE) {
            driver.assertFailedWith(spillStorage.failure());
        }
        else {
            assertEventually(() -> assertThat(memory.getBytes()).isBetween(1L, MAX_READER_BYTES));
            assertThat(spillSpace.getCurrentBytes()).isPositive();
            budget.setBudget(limit.toBytes(), EVACUATION);
            switch (ending) {
                case FINISH -> {
                    moreInput.set(null);
                    driver.awaitSuccess();
                    assertThat(exchangedRows(calls, sent)).isEqualTo(finalRows(calls, flatten(states.subList(0, 3))));
                }
                case CANCEL -> driver.cancel();
                case FAILED_READ -> {
                    spillStorage.arm();
                    moreInput.set(null);
                    driver.assertFailedWith(spillStorage.failure());
                }
                case FAILED_WRITE -> throw new AssertionError();
            }
        }
        sinks.close();
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertThat(headroom.availableBytes()).isEqualTo(headroom.maxBytes());
        assertThat(spillSpace.getCurrentBytes()).isZero();
        try (Stream<Path> files = Files.walk(spillPath)) {
            assertThat(files.filter(Files::isRegularFile)).isEmpty();
        }
    }

    private void assertOverflow(Call call, Object value, String message)
            throws Exception
    {
        List<Call> calls = ImmutableList.of(call);
        List<List<Page>> states = partialStates(10, calls, (_, group) -> Arrays.asList((long) group, value));
        assertThatThrownBy(() -> finalRows(calls, flatten(states))).hasMessageContaining(message);
        assertThatThrownBy(() -> radixAggregation(harness.task(), calls, states, COMPACTION_SIZE)).hasMessageContaining(message);
    }

    private void assertSameRows(int groups, List<Call> calls, Input input)
            throws Exception
    {
        List<List<Page>> states = partialStates(groups, calls, input);
        assertThat(rows(calls, radixAggregation(harness.task(), calls, states, COMPACTION_SIZE).pages()))
                .hasSize(groups)
                .isEqualTo(finalRows(calls, flatten(states)));
    }

    private TaskContext budgetedTask(DataSize budget, DataSize pool)
    {
        return budgetedTask(budget, pool, new SpillSpaceTracker(DataSize.of(1, GIGABYTE)));
    }

    private TaskContext budgetedTask(DataSize budget, DataSize pool, SpillSpaceTracker spillSpace)
    {
        return harness.budgetedTask(budget, pool, createHeadroom(), spillSpace);
    }

    private static MaintenanceHeadroom createHeadroom()
    {
        return new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
    }

    // What the ordinary aggregation makes of the states
    private Multiset<List<Object>> finalRows(List<Call> calls, List<Page> states)
            throws Exception
    {
        return rows(calls, harness.run(states, aggregation(FINAL, calls)));
    }

    // What the ordinary aggregation makes of the states that a fallback sent through the exchange
    private Multiset<List<Object>> exchangedRows(List<Call> calls, List<Page> sent)
            throws Exception
    {
        return rows(calls, harness.run(sent, exchangeAggregation(calls, Optional.empty())));
    }

    // The states that each producer gets, over one row for each group
    private List<List<Page>> partialStates(int groups, List<Call> calls, Input input)
            throws Exception
    {
        List<Type> types = ImmutableList.<Type>builder()
                .add(BIGINT)
                .addAll(calls.stream().flatMap(call -> call.stateFunction().getParameterTypes().stream()).iterator())
                .build();
        ImmutableList.Builder<List<Page>> states = ImmutableList.builder();
        for (int producer = 0; producer < PRODUCERS; producer++) {
            List<Page> pages = new ArrayList<>();
            PageBuilder builder = new PageBuilder(types);
            for (int group = 0; group < groups; group++) {
                List<Object> row = input.row(producer, group);
                builder.declarePosition();
                for (int channel = 0; channel < types.size(); channel++) {
                    writeNativeValue(types.get(channel), builder.getBlockBuilder(channel), row.get(channel));
                }
                if (builder.getPositionCount() == PAGE_ROWS || group == groups - 1) {
                    pages.add(builder.build());
                    builder.reset();
                }
            }
            states.add(harness.run(pages, aggregation(PARTIAL, calls)));
        }
        return states.build();
    }

    private SpillStorage createSpillStorage()
    {
        return new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), ImmutableList.of(spillPath), 1.0, LZ4, false);
    }

    private static List<Page> split(List<Page> pages)
    {
        return pages.stream()
                .flatMap(page -> IntStream.iterate(0, position -> position < page.getPositionCount(), position -> position + PAGE_ROWS)
                        .mapToObj(position -> page.getRegion(position, min(PAGE_ROWS, page.getPositionCount() - position))))
                .collect(toImmutableList());
    }

    // Some of the pages with dictionaries, and more pages that repeat one row
    private static List<Page> encode(List<Page> pages)
    {
        ImmutableList.Builder<Page> encoded = ImmutableList.builder();
        for (int index = 0; index < pages.size(); index++) {
            Page page = pages.get(index);
            int positions = page.getPositionCount();
            if (index % 2 == 0) {
                encoded.add(page);
                encoded.add(mapBlocks(page, block -> RunLengthEncodedBlock.create(block.getSingleValueBlock(0), 10)));
            }
            else {
                int[] ids = IntStream.range(0, positions).map(position -> positions - 1 - position).toArray();
                encoded.add(mapBlocks(page, block -> DictionaryBlock.create(positions, block, ids)));
            }
        }
        return encoded.build();
    }

    private static Page mapBlocks(Page page, UnaryOperator<Block> mapper)
    {
        return new Page(IntStream.range(0, page.getChannelCount())
                .mapToObj(channel -> mapper.apply(page.getBlock(channel)))
                .toArray(Block[]::new));
    }

    // The input of the radix sink has the states in reverse order before the key, after a channel that nothing reads
    private static Page sinkInput(Page page)
    {
        int channels = page.getChannelCount();
        Block[] blocks = new Block[channels + 1];
        blocks[0] = page.getBlock(channels - 1);
        for (int channel = 0; channel < channels; channel++) {
            blocks[channels - channel] = page.getBlock(channel);
        }
        return new Page(blocks);
    }

    private static int[] inputChannels(List<Call> calls)
    {
        return IntStream.rangeClosed(0, calls.size()).map(column -> calls.size() + 1 - column).toArray();
    }

    // The exchange has the states before the key
    private static OperatorFactory exchangeAggregation(List<Call> calls, Optional<SpillStorage> spillStorage)
    {
        return aggregation(FINAL, calls, calls.size(), 0, spillStorage);
    }

    private static OperatorFactory aggregation(Step step, List<Call> calls)
    {
        return aggregation(step, calls, 0, 1, Optional.empty());
    }

    private static OperatorFactory aggregation(Step step, List<Call> calls, int keyChannel, int firstChannel, Optional<SpillStorage> spillStorage)
    {
        List<AggregatorFactory> factories = IntStream.range(0, calls.size())
                .mapToObj(call -> {
                    TestingAggregationFunction function = step == PARTIAL ? calls.get(call).stateFunction() : calls.get(call).function();
                    return function.createAggregatorFactory(step, ImmutableList.of(firstChannel + call), OptionalInt.empty());
                })
                .collect(toImmutableList());
        return hashAggregation(
                1,
                ID,
                ImmutableList.of(BIGINT),
                ImmutableList.of(keyChannel),
                step,
                factories,
                100,
                MAX_PARTIAL_MEMORY,
                HASH_STRATEGY_COMPILER,
                spillStorage.orElse(null));
    }

    /// @param peakBytes the most memory that the buffered rows and their tables took
    /// @param fallbackRows the rows that the ordinary aggregation took
    private record RadixRun(List<Page> pages, long peakBytes, long fallbackRows) {}

    private static RadixAggregationLayout createLayout(List<Call> calls)
    {
        ImmutableMap.Builder<Symbol, Aggregation> aggregations = ImmutableMap.builder();
        for (int call = 0; call < calls.size(); call++) {
            aggregations.put(new Symbol(calls.get(call).function().getFinalType(), "result" + call), calls.get(call).aggregation());
        }
        return RadixAggregationLayout.create(
                singleAggregation(ID, new ValuesNode(ID, 0), aggregations.buildOrThrow(), singleGroupingSet(ImmutableList.of(new Symbol(BIGINT, "key")))),
                calls.stream().map(call -> call.function().getIntermediateType()).collect(toImmutableList())).orElseThrow();
    }

    private static RadixAggregation createRadixAggregation(List<Call> calls, SpillStorage spillStorage, DataSize compactionSize, LocalMemoryContext memory)
    {
        List<Integer> stateChannels = IntStream.rangeClosed(0, calls.size())
                .mapToObj(channel -> channel == calls.size() ? 0 : channel + 1)
                .collect(toImmutableList());
        return new RadixAggregation(createLayout(calls), stateChannels, spillStorage, CONSUMERS, compactionSize, memory);
    }

    private RadixRun radixAggregation(TaskContext task, List<Call> calls, List<List<Page>> states, DataSize compactionSize)
            throws Exception
    {
        return radixAggregation(task, calls, states, compactionSize, _ -> {});
    }

    private RadixRun radixAggregation(TaskContext task, List<Call> calls, List<List<Page>> states, DataSize compactionSize, LongConsumer onReserve)
            throws Exception
    {
        LocalExchange exchange = new LocalExchange(
                new PartitionFunctionProvider(HASH_COMPILER, _ -> {
                    throw new AssertionError("Unexpected connector partitioning");
                }),
                task.getSession(),
                CONSUMERS,
                FIXED_HASH_DISTRIBUTION,
                OptionalInt.empty(),
                ImmutableList.of(calls.size()),
                ImmutableList.of(BIGINT),
                DataSize.of(1, MEGABYTE),
                task.aggregateUserMemoryContext(),
                HASH_COMPILER,
                DataSize.of(32, MEGABYTE),
                () -> task.getMemoryReservation().toBytes());
        ObservedMemoryContext memory = new ObservedMemoryContext(task.aggregateUserMemoryContext().newLocalMemoryContext("radix"), onReserve);
        SpillStorage spillStorage = createSpillStorage();
        RadixAggregation radix = createRadixAggregation(calls, spillStorage, compactionSize, memory);
        OperatorFactory operator = radix.operatorFactory(1, ID, checkMemory(exchangeAggregation(calls, Optional.of(spillStorage)), memory));
        EndpointFactory<Sink> exchangeSink = LocalExchangeEndpoints.sink(1, ID, exchange, page -> page, false);
        List<EndpointFactory<Sink>> sinks = EndpointFactory.views(radix.sinkFactory(1, ID, inputChannels(calls), exchangeSink), states.size());
        List<EndpointFactory<Source>> sources = EndpointFactory.views(LocalExchangeEndpoints.source(0, ID, exchange), CONSUMERS);

        PipelineContext producerPipeline = task.addPipelineContext(nextPipeline++, true, false, false);
        PipelineContext consumerPipeline = task.addPipelineContext(nextPipeline++, false, true, false);
        List<TestingExchangeDriver> drivers = new ArrayList<>();
        for (int producer = 0; producer < states.size(); producer++) {
            EndpointFactory<Sink> sink = sinks.get(producer);
            List<Page> pages = states.get(producer).stream().map(TestRadixAggregationOperator::sinkInput).collect(toImmutableList());
            // Every second producer owns its pages only until the sink returns
            EndpointFactory<Source> source = producer % 2 == 0 ? values(pages) : source(_ -> output -> {
                for (Page page : pages) {
                    if (!output.emit(TestingBatches.fromPage(page))) {
                        return;
                    }
                }
            });
            drivers.add(TestingExchangeDriver.submit(harness.scheduler(), producerPipeline.addDriverContext(), source, sink, sink::close));
        }
        List<Page> output = synchronizedList(new ArrayList<>());
        AtomicInteger uncreated = new AtomicInteger(CONSUMERS);
        for (EndpointFactory<Source> source : sources) {
            EndpointFactory<Sink> results = sink(2, _ -> batch -> output.add(TestingBatches.copy(batch)));
            drivers.add(TestingExchangeDriver.submit(harness.scheduler(), consumerPipeline.addDriverContext(), source, ImmutableList.of(operator), results, () -> {
                source.close();
                if (uncreated.decrementAndGet() == 0) {
                    radix.noMoreOperators();
                }
            }));
        }
        for (TestingExchangeDriver driver : drivers) {
            driver.done().get(30, SECONDS);
        }
        // Once for each row, buffered or not
        assertThat(drivers.stream()
                .limit(states.size())
                .mapToLong(driver -> driver.driver().getOperatorStats().getLast().getOutputPositions())
                .sum())
                .isEqualTo(rowCount(flatten(states)));
        long fallbackRows = drivers.stream()
                .skip(states.size())
                .mapToLong(driver -> driver.driver().getOperatorStats().getFirst().getOutputPositions())
                .sum();
        return new RadixRun(ImmutableList.copyOf(output), memory.peakBytes, fallbackRows);
    }

    // The final aggregation of a fallback has all rows once it finishes
    private static OperatorFactory checkMemory(OperatorFactory finalAggregation, LocalMemoryContext radixMemory)
    {
        return operator(1, context -> {
            Operator delegate = finalAggregation.createOperator(context);
            return new Operator()
            {
                @Override
                public boolean process(Batch input, OperatorOutput output)
                {
                    return delegate.process(input, output);
                }

                @Override
                public void finish(OperatorOutput output)
                {
                    assertThat(radixMemory.getBytes()).isZero();
                    delegate.finish(output);
                }

                @Override
                public void close()
                {
                    delegate.close();
                }
            };
        });
    }

    private static final class ObservedMemoryContext
            implements LocalMemoryContext
    {
        private final LocalMemoryContext delegate;
        private final LongConsumer onReserve;
        private volatile long peakBytes;

        private ObservedMemoryContext(LocalMemoryContext delegate, LongConsumer onReserve)
        {
            this.onReserve = requireNonNull(onReserve, "onReserve is null");
            this.delegate = requireNonNull(delegate, "delegate is null");
        }

        @Override
        public long getBytes()
        {
            return delegate.getBytes();
        }

        @Override
        public ListenableFuture<Void> setBytes(long bytes)
        {
            peakBytes = max(peakBytes, bytes);
            return delegate.setBytes(bytes);
        }

        @Override
        public ListenableFuture<Void> addBytes(long delta)
        {
            return setBytes(getBytes() + delta);
        }

        @Override
        public boolean trySetBytes(long bytes)
        {
            boolean reserved = delegate.trySetBytes(bytes);
            if (reserved) {
                peakBytes = max(peakBytes, bytes);
                onReserve.accept(bytes);
            }
            return reserved;
        }

        @Override
        public void close()
        {
            delegate.close();
        }
    }

    // Returns the checkpoints of one driver in compactions, when no more drivers come after some of them
    private int compactionCheckpoints(int rows, int checkpointsBeforeLastDriver)
    {
        int groups = 200_000;
        List<Call> calls = ImmutableList.of(call("count", BIGINT));
        DataSize limit = DataSize.of(1, GIGABYTE);
        TaskContext task = budgetedTask(limit, limit);
        PipelineContext pipeline = task.addPipelineContext(0, true, true, false);
        LocalMemoryContext otherMemory = task.aggregateUserMemoryContext().newLocalMemoryContext("other");
        LocalMemoryContext memory = task.aggregateUserMemoryContext().newLocalMemoryContext("radix");
        RadixAggregation radix = createRadixAggregation(calls, createSpillStorage(), DataSize.of(4, MEGABYTE), memory);
        EndpointFactory<Sink> sinks = radix.sinkFactory(1, ID, inputChannels(calls), sink(1, _ -> _ -> true));
        OperatorFactory operators = radix.operatorFactory(1, ID, operator(1, _ -> {
            throw new AssertionError("Unexpected fallback");
        }));
        radix.noMoreOperators();

        AtomicInteger checkpoints = new AtomicInteger();
        ExecutionContext producer = executionContext(pipeline.addDriverContext(), new DriverControl()
        {
            @Override
            public void checkpoint()
            {
                if (checkpoints.incrementAndGet() == checkpointsBeforeLastDriver) {
                    sinks.close();
                }
            }

            @Override
            public void await(ListenableFuture<?> future, BlockedReason reason)
            {
                getDone(future);
            }

            @Override
            public void observe(ListenableFuture<?> future) {}
        });
        ExecutionContext consumer = executionContext(pipeline.addDriverContext());
        Multiset<List<Object>> results;
        try (Sink sink = sinks.create(producer); Operator operator = operators.createOperator(consumer)) {
            if (checkpointsBeforeLastDriver == 0) {
                sinks.close();
            }
            sink.start(OptionalInt.empty());
            for (int row = 0; row < rows; row += PAGE_ROWS) {
                long[] keys = new long[PAGE_ROWS];
                long[] counts = new long[PAGE_ROWS];
                for (int i = 0; i < PAGE_ROWS; i++) {
                    keys[i] = (row + i) % groups;
                    counts[i] = 1;
                }
                Page page = new Page(new LongArrayBlock(PAGE_ROWS, Optional.empty(), keys), new LongArrayBlock(PAGE_ROWS, Optional.empty(), counts));
                sink.emit(Batch.stable(sinkInput(page)));
            }
            sink.finish();
            sinks.close();
            // The last producer has reserved all that the consumer needs
            otherMemory.setBytes(limit.toBytes() - task.getMemoryReservation().toBytes());
            List<Page> output = new ArrayList<>();
            operator.finish(batch -> output.add(TestingBatches.copy(batch)));
            results = rows(calls, output);
        }
        otherMemory.close();
        closeLeaseAfterRelease(producer);
        closeLeaseAfterRelease(consumer);
        assertThat(results).isEqualTo(LongStream.range(0, groups)
                .mapToObj(group -> Arrays.<Object>asList(group, (long) rows / groups))
                .collect(toImmutableMultiset()));
        return checkpoints.get();
    }

    private static long rowCount(List<Page> pages)
    {
        return pages.stream().mapToLong(Page::getPositionCount).sum();
    }

    private static List<Page> flatten(List<List<Page>> pages)
    {
        return pages.stream().flatMap(List::stream).collect(toImmutableList());
    }

    private static Multiset<List<Object>> rows(List<Call> calls, List<Page> pages)
    {
        List<Type> types = ImmutableList.<Type>builder()
                .add(BIGINT)
                .addAll(calls.stream().map(call -> call.function().getFinalType()).iterator())
                .build();
        ImmutableMultiset.Builder<List<Object>> rows = ImmutableMultiset.builder();
        for (Page page : pages) {
            for (int position = 0; position < page.getPositionCount(); position++) {
                Object[] row = new Object[types.size()];
                for (int channel = 0; channel < row.length; channel++) {
                    row[channel] = types.get(channel).getObjectValue(page.getBlock(channel), position);
                }
                rows.add(Arrays.asList(row));
            }
        }
        return rows.build();
    }
}
