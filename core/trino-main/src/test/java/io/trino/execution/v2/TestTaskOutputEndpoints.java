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
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.client.spooling.DataAttributes;
import io.trino.connector.CatalogServiceProvider;
import io.trino.cost.StatsAndCosts;
import io.trino.execution.OutputSkewReport.HotKey;
import io.trino.execution.SaltedKeys;
import io.trino.execution.SaltedKeys.SaltedKey;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.buffer.OutputBufferStateMachine;
import io.trino.execution.buffer.PageDeserializer;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.execution.buffer.PartitionedOutputBuffer;
import io.trino.execution.buffer.PipelinedBufferInfo;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.memory.SpillableOwner;
import io.trino.execution.v2.scheduler.DriverScheduler;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.memory.context.SimpleLocalMemoryContext;
import io.trino.operator.DriverContext;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.OperatorStats;
import io.trino.operator.TaskContext;
import io.trino.operator.exchange.PageChannelSelector;
import io.trino.operator.output.PartitionedOutputOperator.PartitionedOutputInfo;
import io.trino.plugin.base.util.Lazy;
import io.trino.plugin.tpch.TpchConnectorFactory;
import io.trino.plugin.tpch.TpchPartitioningHandle;
import io.trino.plugin.tpch.TpchTransactionHandle;
import io.trino.server.protocol.spooling.SpooledMetadataBlock;
import io.trino.spi.Page;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorNodePartitioningProvider;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.sql.planner.MergePartitioningHandle;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.testing.TestingConnectorContext;
import io.trino.type.BlockTypeOperators;
import jakarta.annotation.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getDone;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.SKEWED_PARTITION_MIN_DATA_PROCESSED_REBALANCE_THRESHOLD;
import static io.trino.SystemSessionProperties.WRITER_SCALING_MIN_DATA_PROCESSED;
import static io.trino.SystemSessionProperties.getFilterAndProjectMinOutputPageRowCount;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.execution.v2.V2DriverHarness.v2TaskContext;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.server.protocol.spooling.SpooledMetadataBlockSerde.serialize;
import static io.trino.spi.transaction.IsolationLevel.READ_UNCOMMITTED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.SystemPartitioningHandle.COORDINATOR_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_BROADCAST_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SCALED_WRITER_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SOURCE_DISTRIBUTION;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static java.lang.Math.min;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Collections.nCopies;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(30)
public class TestTaskOutputEndpoints
{
    private static final Symbol KEY = new Symbol(BIGINT, "key");
    private static final Symbol VALUE = new Symbol(BIGINT, "value");
    // Pipeline pages hold (value, key). The output repeats the key after the value.
    private static final List<Symbol> OUTPUT_LAYOUT = ImmutableList.of(KEY, VALUE, KEY);
    private static final Function<Page, Page> OUTPUT_CHANNELS = new PageChannelSelector(1, 0, 1);
    private static final PagesSerdeFactory SERDE_FACTORY = createTestingPagesSerdeFactory();
    private static final DataSize LARGE = DataSize.of(32, MEGABYTE);
    // The tiny orders table, as TPC-H partitions it on the order key
    private static final TpchPartitioningHandle ORDERS = new TpchPartitioningHandle("orders", 15000);

    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-task-output-%s"));
    private final TaskContext task = v2TaskContext(directExecutor(), executor, TEST_SESSION);
    private final DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();

    @AfterEach
    public void tearDown()
    {
        executor.shutdownNow();
    }

    @Test
    public void testSupportedPartitioning()
    {
        PartitioningHandle connector = new PartitioningHandle(Optional.of(TEST_CATALOG_HANDLE), Optional.of(new TpchTransactionHandle()), ORDERS);
        PartitioningHandle scaledWriters = new PartitioningHandle(Optional.of(TEST_CATALOG_HANDLE), Optional.of(new TpchTransactionHandle()), ORDERS, true);
        // A merge routes each change to the connector's insert or update layout
        PartitioningHandle merge = new PartitioningHandle(Optional.empty(), Optional.empty(), new MergePartitioningHandle(Optional.of(scheme(connector, false, 1)), Optional.empty()));
        for (PartitioningHandle handle : ImmutableList.of(
                SINGLE_DISTRIBUTION,
                COORDINATOR_DISTRIBUTION,
                FIXED_BROADCAST_DISTRIBUTION,
                FIXED_ARBITRARY_DISTRIBUTION,
                FIXED_HASH_DISTRIBUTION,
                connector,
                merge,
                SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION,
                SCALED_WRITER_HASH_DISTRIBUTION,
                scaledWriters)) {
            assertThat(TaskOutputEndpoints.unsupportedReason(fragment(scheme(handle, false, 1), OptionalInt.empty()))).isEmpty();
        }
        // Scaled writers rebalance skewed partitions
        for (PartitioningHandle handle : ImmutableList.of(SCALED_WRITER_HASH_DISTRIBUTION, scaledWriters)) {
            assertThat(TaskOutputEndpoints.unsupportedReason(fragment(scheme(handle, false, 2), OptionalInt.of(4)))).isEmpty();
        }
        // Hash, connector and merge output need the bucket mapping the scheduler assigns before tasks start
        for (PartitioningHandle handle : ImmutableList.of(FIXED_HASH_DISTRIBUTION, connector, merge, SCALED_WRITER_HASH_DISTRIBUTION)) {
            PartitioningScheme unassigned = new PartitioningScheme(Partitioning.create(handle, ImmutableList.of(KEY)), OUTPUT_LAYOUT);
            assertThat(TaskOutputEndpoints.unsupportedReason(fragment(unassigned, OptionalInt.empty())))
                    .contains("Missing output bucket mapping");
        }
    }

    /**
     * TPC-H buckets orders by row number, so the bucket mapping alone decides each key's destination.
     */
    @Test
    public void testConnectorRouting()
    {
        Connector tpch = new TpchConnectorFactory().create("tpch", ImmutableMap.of(), new TestingConnectorContext());
        PartitioningHandle handle = new PartitioningHandle(Optional.of(TEST_CATALOG_HANDLE), Optional.of(tpch.beginTransaction(READ_UNCOMMITTED, true, true)), ORDERS);
        // Four buckets of 3750 rows go to three destinations
        PartitioningScheme scheme = new PartitioningScheme(
                Partitioning.create(handle, ImmutableList.of(KEY)),
                OUTPUT_LAYOUT,
                false,
                Optional.of(new int[] {1, 0, 2, 1}),
                OptionalInt.empty(),
                OptionalInt.empty());
        // Order keys run 1-7, 32-39 and so on, so rows 3749 and 3750 have keys 14982 and 14983, and the last row has 60000
        Map<Long, Integer> keyPartitions = ImmutableMap.of(1L, 1, 14982L, 1, 14983L, 0, 29989L, 2, 44995L, 1, 60000L, 1);
        List<Long> keys = new ArrayList<>(keyPartitions.keySet());
        keys.add(null);

        int partitions = 3;
        PartitionedOutputBuffer buffer = outputBuffer(partitions, LARGE);
        EndpointFactory<Sink> factory = endpoints(LARGE, _ -> tpch.getNodePartitioningProvider()).sink(0, task, fragment(scheme, OptionalInt.empty()), OUTPUT_CHANNELS, ImmutableList.of(1, 0, 1), SERDE_FACTORY, buffer);
        try (Sink sink = factory.create(V2DriverHarness.executionContext(driver, 0, new PlanNodeId("output"), factory.name(), new UnblockedControl()))) {
            sink.start();
            assertThat(sink.emit(Batch.stable(new Page(createLongsBlock(LongStream.range(0, keys.size()).boxed().toList()), createLongsBlock(keys))))).isTrue();
            sink.finish();
        }
        factory.close();
        tpch.shutdown();

        Map<Long, Integer> actual = new HashMap<>();
        List<Integer> nullKeyPartitions = new ArrayList<>();
        for (int partition = 0; partition < partitions; partition++) {
            for (Page page : read(buffer, partition, 0)) {
                for (int position = 0; position < page.getPositionCount(); position++) {
                    if (page.getBlock(0).isNull(position)) {
                        nullKeyPartitions.add(partition);
                    }
                    else {
                        assertThat(actual.put(BIGINT.getLong(page.getBlock(0), position), partition)).isNull();
                    }
                }
            }
        }
        assertThat(actual).isEqualTo(keyPartitions);
        // A null key falls in the first bucket
        assertThat(nullKeyPartitions).containsExactly(1);
    }

    /**
     * Two drivers write rows with the same keys. A third has no rows.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testHashRouting(boolean replicateNulls)
    {
        int partitions = 3;
        PartitionedOutputBuffer buffer = outputBuffer(partitions, LARGE);
        EndpointFactory<Sink> factory = endpoints(LARGE).sink(0, task, fragment(scheme(FIXED_HASH_DISTRIBUTION, replicateNulls, partitions), OptionalInt.empty()), OUTPUT_CHANNELS, ImmutableList.of(1, 0, 1), SERDE_FACTORY, buffer);
        List<V2OperatorStats> operators = new ArrayList<>();
        List<Sink> sinks = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            ExecutionContext context = V2DriverHarness.executionContext(driver, i, new PlanNodeId("output"), factory.name(), new UnblockedControl());
            operators.add(context.stats());
            sinks.add(factory.create(context));
        }
        sinks.forEach(Sink::start);
        for (int producer = 0; producer < 2; producer++) {
            for (int page = 0; page < 10; page++) {
                // A partitioner replicates its first row anyway, so a later null key exercises the null channel
                assertThat(sinks.get(producer).emit(Batch.stable(page(producer * 100 + page * 10, 10, replicateNulls && page % 5 == 0)))).isTrue();
            }
        }
        assertThat(sinks.get(2).emit(Batch.stable(page(0, 0, false)))).isTrue();
        sinks.forEach(Sink::finish);
        sinks.forEach(Sink::close);

        // Partial pages remain charged in the pooled partitioners until the pipeline closes its factory
        assertThat(buffer.getInfo().totalBufferedPages()).isZero();
        long buffered = task.getMemoryReservation().toBytes();
        PartitionedOutputInfo bufferedInfo = (PartitionedOutputInfo) pipelineStats().getInfo();
        assertThat(bufferedInfo.getPagePartitionersMemoryUsage()).isPositive().isEqualTo(buffered);
        assertThat(bufferedInfo.getPagePartitionersPeakMemoryUsage()).isGreaterThanOrEqualTo(buffered);
        assertThat(pipelineStats().getPipelineMetrics().getMetrics()).isEmpty();
        factory.close();
        PartitionedOutputInfo closedInfo = (PartitionedOutputInfo) pipelineStats().getInfo();
        assertThat(closedInfo.getPagePartitionersMemoryUsage()).isZero();
        assertThat(closedInfo.getPagePartitionersPeakMemoryUsage()).isGreaterThanOrEqualTo(bufferedInfo.getPagePartitionersPeakMemoryUsage());
        // The pool writes the partial pages when it closes, after every driver has reported its metrics
        assertThat(pipelineStats().getPipelineMetrics().getMetrics()).isNotEmpty();
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertThat(operators.getLast().toOperatorStats().getOutputPositions()).isZero();

        Map<Long, Set<Integer>> keyPartitions = new HashMap<>();
        Map<Long, Set<Integer>> nullKeyValuePartitions = new HashMap<>();
        List<Long> values = new ArrayList<>();
        for (int partition = 0; partition < partitions; partition++) {
            for (Page page : read(buffer, partition, 0)) {
                for (int position = 0; position < page.getPositionCount(); position++) {
                    long value = BIGINT.getLong(page.getBlock(1), position);
                    assertThat(page.getBlock(2).isNull(position)).isEqualTo(page.getBlock(0).isNull(position));
                    if (page.getBlock(0).isNull(position)) {
                        nullKeyValuePartitions.computeIfAbsent(value, _ -> new HashSet<>()).add(partition);
                        continue;
                    }
                    long key = BIGINT.getLong(page.getBlock(0), position);
                    assertThat(BIGINT.getLong(page.getBlock(2), position)).isEqualTo(key).isEqualTo(value % 10);
                    keyPartitions.computeIfAbsent(key, _ -> new HashSet<>()).add(partition);
                    values.add(value);
                }
            }
        }
        Set<Long> nullKeyValues = replicateNulls ? ImmutableSet.of(0L, 50L, 100L, 150L) : ImmutableSet.of();
        assertEqualsIgnoreOrder(values, LongStream.range(0, 200)
                .filter(value -> !nullKeyValues.contains(value))
                .boxed()
                .collect(toImmutableList()));
        assertThat(keyPartitions.values()).allSatisfy(keyPartition -> assertThat(keyPartition).hasSize(1));
        assertThat(keyPartitions.values().stream().flatMap(Set::stream).distinct()).hasSize(partitions);
        assertThat(nullKeyValuePartitions.keySet()).isEqualTo(nullKeyValues);
        assertThat(nullKeyValuePartitions.values()).allSatisfy(nullPartitions -> assertThat(nullPartitions).hasSize(partitions));
    }

    private OperatorStats pipelineStats()
    {
        return driver.getPipelineContext().getPipelineStats().getOperatorSummaries().getFirst();
    }

    // Scaled writers spread a skewed partition over another task while the buffer is full, as on the stock engine
    @Test
    public void testSkewedPartitionRebalancing()
    {
        Session session = Session.builder(TEST_SESSION)
                .setSystemProperty(WRITER_SCALING_MIN_DATA_PROCESSED, "1kB")
                .setSystemProperty(SKEWED_PARTITION_MIN_DATA_PROCESSED_REBALANCE_THRESHOLD, "1kB")
                .build();
        TaskContext skewedTask = v2TaskContext(directExecutor(), executor, session);
        PartitionedOutputBuffer buffer = outputBuffer(2, DataSize.ofBytes(1));
        EndpointFactory<Sink> factory = endpoints(DataSize.ofBytes(1)).sink(0, skewedTask, fragment(scheme(SCALED_WRITER_HASH_DISTRIBUTION, false, 2), OptionalInt.of(8)), OUTPUT_CHANNELS, ImmutableList.of(1, 0, 1), SERDE_FACTORY, buffer);
        DriverContext skewedDriver = skewedTask.addPipelineContext(0, true, true, false).addDriverContext();
        ExecutionContext skewedContext = V2DriverHarness.executionContext(skewedDriver, 0, new PlanNodeId("output"), factory.name(), new UnblockedControl());
        long[] tokens = new long[2];
        List<List<Long>> rows = new ArrayList<>();
        try (Sink sink = factory.create(skewedContext)) {
            sink.start();
            for (int page = 0; page < 3; page++) {
                // Every row has the same key. The page fills the one-byte buffer, and the reader then drains it.
                sink.emit(Batch.stable(new Page(createLongsBlock(nCopies(100, 1L)), createLongsBlock(nCopies(100, 7L)))));
                rows.add(buffer.getInfo().pipelinedBufferStates().orElseThrow().stream().map(PipelinedBufferInfo::rowsAdded).toList());
                for (int partition = 0; partition < 2; partition++) {
                    var pages = buffer.get(new OutputBufferId(partition), tokens[partition], LARGE);
                    if (pages.isDone()) {
                        tokens[partition] = getDone(pages).nextToken();
                        buffer.acknowledge(new OutputBufferId(partition), tokens[partition]);
                    }
                }
            }
            sink.finish();
        }
        factory.close();
        V2DriverHarness.closeLeaseAfterRelease(skewedContext);
        // The key's own task takes the first page, and both tasks share the rest
        assertThat(rows.getFirst()).containsOnly(0L, 100L);
        assertThat(rows.getLast()).doesNotContain(0L);
        assertThat(skewedTask.getMemoryReservation().toBytes()).isZero();
    }

    // The sink reports the key that has every row, and spreads its rows once the coordinator salts it
    @Test
    public void testSaltedKey()
    {
        int partitions = 3;
        int rows = 9000;
        PartitioningScheme scheme = scheme(FIXED_HASH_DISTRIBUTION, false, partitions);
        PlanFragment fragment = fragment(scheme, OptionalInt.empty()).withOutputPartitioning(scheme.getBucketToPartition(), OptionalInt.empty(), true);
        PartitionedOutputBuffer buffer = outputBuffer(partitions, LARGE);
        EndpointFactory<Sink> factory = endpoints(LARGE).sink(0, task, fragment, OUTPUT_CHANNELS, ImmutableList.of(1, 0, 1), SERDE_FACTORY, buffer);
        ExecutionContext context = V2DriverHarness.executionContext(driver, 0, new PlanNodeId("output"), factory.name(), new UnblockedControl());
        Page page = new Page(createLongsBlock(LongStream.range(0, rows).boxed().toList()), createLongsBlock(nCopies(rows, 7L)));
        HotKey hotKey;
        try (Sink sink = factory.create(context)) {
            sink.start();
            sink.emit(Batch.stable(page));
            hotKey = getOnlyElement(task.getHotKeyTracker().getReport().orElseThrow().hotKeys());
            task.getHotKeyTracker().setSaltedKeys(new SaltedKeys(1, ImmutableList.of(new SaltedKey(hotKey.key(), hotKey.homePartition(), ImmutableList.of(0, 1, 2)))));
            sink.emit(Batch.stable(page));
            sink.finish();
        }
        factory.close();
        for (int partition = 0; partition < partitions; partition++) {
            long expectedRows = rows / partitions + (partition == hotKey.homePartition() ? rows : 0);
            assertThat(read(buffer, partition, 0).stream().mapToLong(Page::getPositionCount).sum()).isEqualTo(expectedRows);
        }
    }

    public static Stream<Arguments> testCredit()
    {
        return Stream.of(SINGLE_DISTRIBUTION, FIXED_HASH_DISTRIBUTION)
                .flatMap(handle -> Stream.of(true, false).map(cancel -> Arguments.of(handle, cancel)));
    }

    /**
     * A one-byte buffer is full after each page. The driver must yield its only scheduler
     * slot until the reader acknowledges, including after the last page before finishing.
     */
    @ParameterizedTest
    @MethodSource
    public void testCredit(PartitioningHandle handle, boolean cancel)
            throws Exception
    {
        DataSize oneByte = DataSize.ofBytes(1);
        PartitionedOutputBuffer buffer = outputBuffer(1, oneByte);
        EndpointFactory<Sink> factory = endpoints(oneByte).sink(0, task, fragment(scheme(handle, false, 1), OptionalInt.empty()), OUTPUT_CHANNELS, ImmutableList.of(1, 0, 1), SERDE_FACTORY, buffer);
        List<Page> input = ImmutableList.of(page(0, 3, false), page(3, 2, false));
        List<Page> output = input.stream().map(OUTPUT_CHANNELS).collect(toImmutableList());

        try (var scheduler = FairScheduler.newInstance(1)) {
            BlockingQueue<BlockedReason> waits = new LinkedBlockingQueue<>();
            AtomicReference<DriverScheduler> owner = new AtomicReference<>();
            ListenableFuture<Void> result = scheduler.submit(scheduler.createGroup("output"), 0, context -> {
                try (var control = new DriverScheduler(driver, context, reason -> {
                    waits.add(reason);
                    return () -> {};
                }, _ -> {});
                        var lease = task.getV2TaskMemory().newDriverLease(control::isHoldingHeadroom)) {
                    var accounting = new V2DriverAccounting(driver, lease);
                    driver.setV2Accounting(accounting);
                    control.bindMemoryLease(lease);
                    V2OperatorStats stats = accounting.addOperator(0, new PlanNodeId("output"), Optional.empty(), factory.name());
                    try (Sink sink = factory.create(new ExecutionContext(driver, stats, control))) {
                        owner.set(control);
                        sink.start();
                        for (Page page : input) {
                            sink.emit(Batch.stable(page));
                            sink.flush();
                        }
                        sink.finish();
                    }
                }
            });

            assertThat(waits.poll(10, SECONDS)).isEqualTo(OUTPUT);
            scheduler.submit(scheduler.createGroup("peer"), 0, _ -> assertThat(driver.isFullyBlocked()).isTrue()).get(10, SECONDS);
            // The task reports the full buffer the scaled writer scheduler polls
            assertThat(buffer.getStatus().overutilized()).isTrue();
            assertPages(read(buffer, 0, 0), output.getFirst());

            if (cancel) {
                owner.get().cancel();
                assertThatThrownBy(() -> result.get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                // The page published before cancellation stays deliverable, and the waiting page is dropped
                buffer.acknowledge(new OutputBufferId(0), 1);
                assertThat(buffer.getInfo().totalBufferedPages()).isZero();
            }
            else {
                buffer.acknowledge(new OutputBufferId(0), 1);
                // The last page fills the buffer again, so finish waits for credit
                assertThat(waits.poll(10, SECONDS)).isEqualTo(OUTPUT);
                assertThat(result.isDone()).isFalse();
                assertPages(read(buffer, 0, 1), output.getLast());
                buffer.acknowledge(new OutputBufferId(0), 2);
                result.get(10, SECONDS);

                // The sink records the bytes of its output layout, which repeats a channel
                long outputBytes = output.stream().mapToLong(Page::getSizeInBytes).sum();
                assertThat(driver.getOperatorStats().getFirst().getOutputDataSize().toBytes())
                        .isEqualTo(outputBytes)
                        .isGreaterThan(input.stream().mapToLong(Page::getSizeInBytes).sum());
                assertThat(driver.getOperatorStats().getFirst().getOutputPositions()).isEqualTo(5);
            }
        }
        factory.close();
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testBatchCreditBeforeLoading(boolean cancel)
            throws Exception
    {
        var buffer = outputBuffer(1, DataSize.ofBytes(1));
        var id = new OutputBufferId(0);
        var loads = new AtomicInteger();
        var source = new EndpointFactory<Source>(0, new PlanNodeId("source"), "source", context -> output -> {
            assertThat(context.emitOwned(output, page(10, 1, false))).isTrue();
            output.flush();

            long[] values = {21, 22};
            Batch input = Batch.source(2, 2, _ -> false, channel -> {
                assertThat(channel).isZero();
                assertThat(loads.incrementAndGet()).isEqualTo(2);
                return new LongArrayBlock(2, Optional.empty(), values);
            });
            try {
                // Output repeats the appended key and omits the second reader column.
                Batch keys = input.append(_ -> {
                    assertThat(loads.incrementAndGet()).isOne();
                    return createLongsBlock(1, 2);
                });
                assertThat(output.emitFinal(keys.project(0, 2, 1))).isTrue();
                assertThat(pendingBytes(driver.getV2Accounting().operators().getLast())).isPositive();
                values[0] = -1;
            }
            finally {
                input.release();
            }
        });
        var fragment = fragment(scheme(SINGLE_DISTRIBUTION, false, 1), OptionalInt.empty());
        try (source;
                var sink = endpoints(LARGE).sink(1, task, fragment, OUTPUT_CHANNELS, ImmutableList.of(1, 0, 1), SERDE_FACTORY, buffer);
                var scheduler = FairScheduler.newInstance(1)) {
            var running = TestingExchangeDriver.submit(scheduler, driver, source, sink, () -> {});
            running.assertBlocked(OUTPUT);
            assertThat(loads).hasValue(0);
            assertPages(read(buffer, 0, 0), OUTPUT_CHANNELS.apply(page(10, 1, false)));
            if (cancel) {
                getDone(running.owner()).cancel();
                assertThatThrownBy(() -> running.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                assertThat(loads).hasValue(0);
            }
            else {
                buffer.acknowledge(id, 1);
                var result = buffer.get(id, 1, LARGE).get(10, SECONDS);
                PageDeserializer deserializer = SERDE_FACTORY.createDeserializer(Optional.empty());
                assertPages(result.serializedPages().stream().map(deserializer::deserialize).collect(toImmutableList()), OUTPUT_CHANNELS.apply(page(21, 2, false)));
                assertThat(loads).hasValue(2);
                buffer.acknowledge(id, 2);
                running.awaitSuccess();
            }
        }
        finally {
            buffer.destroy();
        }
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    @Test
    public void testBatchWithoutKnownChannels()
    {
        var buffer = outputBuffer(1, LARGE);
        var fragment = fragment(scheme(SINGLE_DISTRIBUTION, false, 1), OptionalInt.empty());
        Page input = page(20, 2, false);
        Batch batch = TestingBatches.fromPage(input);
        try (var factory = endpoints(LARGE).sink(0, task, fragment, OUTPUT_CHANNELS, ImmutableList.of(1, 0, 1), SERDE_FACTORY, buffer);
                var sink = factory.create(V2DriverHarness.executionContext(driver, 0, new PlanNodeId("output"), "output", new UnblockedControl()))) {
            sink.start();
            assertThat(sink.emit(batch)).isTrue();
            sink.finish();
            assertPages(read(buffer, 0, 0), OUTPUT_CHANNELS.apply(input));
        }
        finally {
            batch.release();
            buffer.destroy();
        }
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testBatchLayoutCheckedBeforeLoad(boolean missingChannel)
    {
        var buffer = outputBuffer(1, LARGE);
        var fragment = fragment(scheme(SINGLE_DISTRIBUTION, false, 1), OptionalInt.empty());
        var failure = new IllegalStateException("first column failed");
        Batch input = Batch.source(1, missingChannel ? 1 : 2, _ -> false, channel -> {
            assertThat(channel).isZero();
            throw failure;
        });
        try (var factory = endpoints(LARGE).sink(0, task, fragment, new PageChannelSelector(0, 1, 0), ImmutableList.of(0, 1, 0), SERDE_FACTORY, buffer);
                var sink = factory.create(V2DriverHarness.executionContext(driver, 0, new PlanNodeId("output"), "output", new UnblockedControl()))) {
            sink.start();
            if (missingChannel) {
                assertThatThrownBy(() -> sink.emit(input)).isInstanceOf(IndexOutOfBoundsException.class);
            }
            else {
                assertThatThrownBy(() -> sink.emit(input)).isSameAs(failure);
            }
            assertThat(buffer.getInfo().totalBufferedPages()).isZero();
        }
        finally {
            input.release();
            buffer.destroy();
        }
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    /**
     * Small batches load only the output columns and stay copied and charged until a
     * flush, a larger batch or finish publishes them in order. A driver that never
     * finishes publishes nothing more and releases its copies.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testLateMerge(boolean finish)
    {
        PartitionedOutputBuffer buffer = outputBuffer(1, LARGE);
        EndpointFactory<Sink> factory = endpoints(LARGE).sink(0, task, fragment(scheme(SINGLE_DISTRIBUTION, false, 1), OptionalInt.empty()), OUTPUT_CHANNELS, ImmutableList.of(1, 0, 1), SERDE_FACTORY, buffer);
        ExecutionContext context = V2DriverHarness.executionContext(driver, 0, new PlanNodeId("output"), factory.name(), new UnblockedControl());
        V2OperatorStats operator = context.stats();
        int enough = getFilterAndProjectMinOutputPageRowCount(TEST_SESSION);
        try (Sink sink = factory.create(context)) {
            sink.start();
            assertThat(sink.emit(batch(0, 3))).isTrue();
            assertThat(sink.emit(batch(3, 2))).isTrue();
            assertThat(buffer.getInfo().totalBufferedPages()).isZero();
            assertThat(pendingBytes(operator)).isPositive();

            // A source about to wait makes the delivered rows readable
            sink.flush();
            assertThat(buffer.getInfo().totalBufferedPages()).isOne();
            assertThat(pendingBytes(operator)).isZero();

            assertThat(sink.emit(batch(5, 1))).isTrue();
            assertThat(sink.emit(batch(6, enough))).isTrue();
            assertThat(sink.emit(batch(6 + enough, 1))).isTrue();
            if (finish) {
                sink.finish();
            }
        }
        assertThat(pendingBytes(operator)).isZero();
        factory.close();
        assertThat(task.getMemoryReservation().toBytes()).isZero();

        List<Page> pages = read(buffer, 0, 0);
        assertThat(pages).extracting(Page::getPositionCount)
                .isEqualTo(finish ? ImmutableList.of(5, 1, enough, 1) : ImmutableList.of(5, 1, enough));
        List<Long> values = new ArrayList<>();
        for (Page page : pages) {
            for (int position = 0; position < page.getPositionCount(); position++) {
                long value = BIGINT.getLong(page.getBlock(1), position);
                assertThat(BIGINT.getLong(page.getBlock(0), position)).isEqualTo(BIGINT.getLong(page.getBlock(2), position)).isEqualTo(value % 10);
                values.add(value);
            }
        }
        assertThat(values).isEqualTo(LongStream.range(0, finish ? 7 + enough : 6 + enough).boxed().toList());
    }

    /**
     * A spooled root sends one small row per segment, which stands for the whole segment. The
     * client can read each as soon as it arrives, as stock sends it.
     */
    @Test
    public void testSpooledOutputPublishesEachSegment()
    {
        PartitionedOutputBuffer buffer = outputBuffer(1, LARGE);
        EndpointFactory<Sink> factory = TaskOutputEndpoints.spooledSink(0, task, fragment(scheme(SINGLE_DISTRIBUTION, false, 1), OptionalInt.empty()), SERDE_FACTORY, buffer);
        try (Sink sink = factory.create(V2DriverHarness.executionContext(driver, 0, new PlanNodeId("output"), factory.name(), new UnblockedControl()))) {
            sink.start();
            assertThat(sink.emit(Batch.stable(serialize(SpooledMetadataBlock.forInlineData(DataAttributes.empty(), Slices.utf8Slice("segment")))))).isTrue();
            assertThat(read(buffer, 0, 0)).extracting(Page::getPositionCount).containsExactly(1);
        }
        factory.close();
    }

    /**
     * The partitioner copies flat values but keeps the dictionaries and run-length values it
     * receives until a partition flushes, including those inside a row. A borrowed batch is
     * partitioned within its call: the sink charges its owned copies of those while the
     * partitioner reads them, never copies a flat column, copies a column that is also a row
     * field once, and no output reads the reader storage after the call.
     */
    @Test
    public void testBatchPartitionsBorrowedStorage()
    {
        Symbol name = new Symbol(VARCHAR, "name");
        Symbol tags = new Symbol(new ArrayType(BIGINT), "tags");
        Symbol field = new Symbol(BIGINT, "field");
        Symbol pair = new Symbol(RowType.anonymous(ImmutableList.of(BIGINT)), "pair");
        List<Symbol> layout = ImmutableList.of(KEY, name, tags, field, pair);
        int partitions = 2;
        PartitionedOutputBuffer buffer = outputBuffer(partitions, LARGE);
        EndpointFactory<Sink> factory = partitionedSink(layout, partitions, ImmutableList.of(0, 1, 2, 3, 4), buffer);
        MemoryWaits control = new MemoryWaits();
        ExecutionContext context = V2DriverHarness.executionContext(driver, 0, new PlanNodeId("output"), factory.name(), control);
        V2OperatorStats operator = context.stats();
        control.operator = operator;

        int rows = 8;
        int[] ids = {0, 1, 2, 0, 1, 2, 0, 1};
        ReaderStorage encoded = new ReaderStorage(rows);
        ReaderStorage flat = new ReaderStorage(rows);
        DictionaryBlock names = (DictionaryBlock) DictionaryBlock.create(rows, encoded.strings("name"), ids);
        ArrayBlock tag = encoded.array();
        // A column that is also the row's field, as the same block
        DictionaryBlock fields = (DictionaryBlock) DictionaryBlock.create(rows, encoded.keys(100), ids);
        Block flatFields = flat.keys(200);
        Page encodedPage = new Page(encoded.keys(0), names, RunLengthEncodedBlock.create(tag, rows), fields, RowBlock.fromFieldBlocks(rows, new Block[] {fields}));
        Page flatPage = new Page(flat.keys(rows), flat.strings("name"), flat.arrays(), flatFields, RowBlock.fromFieldBlocks(rows, new Block[] {flatFields}));
        List<Type> types = layout.stream().map(Symbol::type).collect(toImmutableList());
        List<List<Object>> expected = ImmutableList.<List<Object>>builder()
                .addAll(rows(types, encodedPage))
                .addAll(rows(types, flatPage))
                .build();
        // The compacted dictionaries and the run-length value, copied as the sink copies them
        long owned = BatchCopy.copyDictionary(names, positionsRange(0, rows), 0, _ -> {}).getRetainedSizeInBytes() +
                RunLengthEncodedBlock.create(BatchCopy.copy(tag, new int[] {0}, 0, 1), rows).getRetainedSizeInBytes() +
                BatchCopy.copy(fields, IntStream.range(0, rows).toArray(), 0, rows).getRetainedSizeInBytes();

        try (Sink sink = factory.create(context)) {
            sink.start();
            emit(sink, TestingBatches.fromPage(encodedPage));
            // The partitioner reads the copies charged at exactly their size, and keeps its rows after the call
            assertThat(control.charges.getLast()).isEqualTo(owned);
            assertThat(operator.operatorMemory().usedBytesOpaque()).isZero();
            assertThat(task.getMemoryReservation().toBytes()).isPositive();
            encoded.poison();

            // Appending flat values flattens the dictionaries and run-length values the partitioner keeps
            control.charges.clear();
            emit(sink, TestingBatches.fromPage(flatPage));
            assertThat(control.charges).isNotEmpty().containsOnly(0L);
            flat.poison();
            sink.finish();
        }
        assertThat(buffer.getInfo().totalBufferedPages()).isZero();
        factory.close();
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertEqualsIgnoreOrder(read(buffer, partitions, types), expected);
    }

    /**
     * A scan lends dictionaries its connector never writes again. The sink hands such a dictionary
     * to the partitioner as it is, so the partitions keep it across calls and ship it encoded, and
     * charges it once, from its first lend until the partitioner returns to the pool. The reader
     * may still reuse its ids.
     */
    @Test
    public void testBatchKeepsStableReaderDictionaries()
    {
        Symbol name = new Symbol(VARCHAR, "name");
        List<Symbol> layout = ImmutableList.of(KEY, name);
        int partitions = 2;
        PartitionedOutputBuffer buffer = outputBuffer(partitions, LARGE);
        EndpointFactory<Sink> factory = partitionedSink(layout, partitions, ImmutableList.of(0, 1), buffer);
        MemoryWaits control = new MemoryWaits();
        ExecutionContext context = V2DriverHarness.executionContext(driver, 0, new PlanNodeId("output"), factory.name(), control);
        V2OperatorStats operator = context.stats();
        control.operator = operator;

        int length = 64;
        BlockBuilder values = VARCHAR.createBlockBuilder(null, 5);
        for (int value = 0; value < 5; value++) {
            VARCHAR.writeSlice(values, Slices.utf8Slice(String.valueOf((char) ('a' + value)).repeat(length)));
        }
        ValueBlock dictionary = values.buildValueBlock();
        int rows = 64;
        int[] ids = IntStream.range(0, rows).map(position -> position * 3 % 5).toArray();
        Page first = new Page(createLongsBlock(LongStream.range(0, rows).boxed().toList()), DictionaryBlock.create(rows, dictionary, ids));
        List<Type> types = layout.stream().map(Symbol::type).collect(toImmutableList());
        List<List<Object>> expected = new ArrayList<>(rows(types, first));

        try (Sink sink = factory.create(context)) {
            sink.start();
            emit(sink, stableDictionaries(first));
            // The partitions keep the dictionary itself, charged at its size beyond the call
            assertThat(control.charges.getLast()).isEqualTo(dictionary.getRetainedSizeInBytes());
            assertThat(operator.operatorMemory().usedBytesOpaque()).isEqualTo(dictionary.getRetainedSizeInBytes());

            // The reader reuses its ids for the next rows of the same dictionary
            Arrays.setAll(ids, position -> position * 2 % 5);
            Page second = new Page(createLongsBlock(LongStream.range(rows, 2L * rows).boxed().toList()), DictionaryBlock.create(rows, dictionary, ids));
            expected.addAll(rows(types, second));
            control.charges.clear();
            emit(sink, stableDictionaries(second));
            assertThat(control.charges).isNotEmpty().containsOnly(dictionary.getRetainedSizeInBytes());
            sink.finish();
            assertThat(operator.operatorMemory().usedBytesOpaque()).isZero();
        }
        // Each partition shipped a compact dictionary, smaller than the flat values alone
        long shipped = 0;
        for (int partition = 0; partition < partitions; partition++) {
            for (Slice page : getDone(buffer.get(new OutputBufferId(partition), 0, LARGE)).serializedPages()) {
                shipped += page.length();
            }
        }
        assertThat(shipped).isLessThan(2L * rows * length);
        factory.close();
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertEqualsIgnoreOrder(read(buffer, partitions, types), expected);
    }

    /**
     * The sink lends the partitioner only a dictionary the reader itself lends, also for selected
     * rows. It copies within the call a view of selected rows of a flat reader column, a dictionary
     * built after the scan, and a reader dictionary of rows, since the partitioner can keep the
     * dictionaries of row fields after it returns to the pool.
     */
    @Test
    public void testBatchLendsOnlyReaderDictionaries()
    {
        int rows = 8;
        int[] ids = {0, 1, 2, 0, 1, 2, 0, 1};
        int[] selected = {1, 2, 4, 7};
        Function<Page, Batch> reader = TestTaskOutputEndpoints::stableDictionaries;

        ReaderStorage flat = new ReaderStorage(rows);
        assertLends(0, VARCHAR, flat, new Page(flat.keys(0), flat.strings("name")), reader, selected, false);

        ReaderStorage computed = new ReaderStorage(rows);
        Page appended = new Page(computed.keys(0), DictionaryBlock.create(rows, computed.strings("name"), ids));
        assertLends(1, VARCHAR, computed, appended, page -> stableDictionaries(page.getColumns(0)).append(Batch.Column.fixed(page.getBlock(1))).acquire(true), null, false);

        ReaderStorage nested = new ReaderStorage(rows);
        Block pairs = RowBlock.fromFieldBlocks(rows, new Block[] {DictionaryBlock.create(rows, nested.strings("field"), ids)});
        assertLends(2, RowType.anonymous(ImmutableList.of(VARCHAR)), nested, new Page(nested.keys(0), DictionaryBlock.create(rows, pairs, ids)), reader, null, false);

        ReaderStorage encoded = new ReaderStorage(rows);
        assertLends(3, VARCHAR, encoded, new Page(encoded.keys(0), DictionaryBlock.create(rows, encoded.strings("name"), ids)), reader, selected, true);
    }

    /**
     * A connector can lend a new dictionary on every page. Until the sink returns the partitioner,
     * it lends at most the partitioning buffer size of them and copies the rest within the call.
     */
    @Test
    public void testBatchCapsLentDictionaries()
    {
        Symbol name = new Symbol(VARCHAR, "name");
        List<Symbol> layout = ImmutableList.of(KEY, name);
        List<Type> types = layout.stream().map(Symbol::type).collect(toImmutableList());
        int partitions = 2;
        int rows = 8;
        int[] ids = {0, 1, 2, 0, 1, 2, 0, 1};
        long dictionary = new ReaderStorage(rows).strings("name").getRetainedSizeInBytes();
        PartitionedOutputBuffer buffer = outputBuffer(partitions, LARGE);
        // Room for three dictionaries
        EndpointFactory<Sink> factory = partitionedSink(layout, partitions, ImmutableList.of(0, 1), buffer, DataSize.ofBytes(3 * dictionary + dictionary / 2));
        ExecutionContext context = V2DriverHarness.executionContext(driver, 0, new PlanNodeId("output"), factory.name(), new UnblockedControl());
        V2OperatorStats operator = context.stats();

        List<List<Object>> expected = new ArrayList<>();
        try (Sink sink = factory.create(context)) {
            sink.start();
            for (int page = 0; page < 5; page++) {
                ReaderStorage storage = new ReaderStorage(rows);
                Page input = new Page(storage.keys((long) page * rows), DictionaryBlock.create(rows, storage.strings("name"), ids));
                expected.addAll(rows(types, input));
                emit(sink, stableDictionaries(input));
                assertThat(operator.operatorMemory().usedBytesOpaque()).isEqualTo(min(page + 1, 3) * dictionary);
                if (page >= 3) {
                    // Copied, so nothing reads the reader storage after the call
                    storage.poison();
                }
            }
            sink.finish();
            assertThat(operator.operatorMemory().usedBytesOpaque()).isZero();
        }
        factory.close();
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertEqualsIgnoreOrder(read(buffer, partitions, types), expected);
    }

    /**
     * The sink charges a dictionary before the partitioner keeps it. A wait for that charge that
     * fails, as on cancellation, partitions no rows and leaves nothing charged.
     */
    @Test
    public void testBatchChargesLentDictionaryBeforePartitioning()
    {
        Symbol name = new Symbol(VARCHAR, "name");
        int partitions = 2;
        PartitionedOutputBuffer buffer = outputBuffer(partitions, LARGE);
        EndpointFactory<Sink> factory = partitionedSink(ImmutableList.of(KEY, name), partitions, ImmutableList.of(0, 1), buffer);
        MemoryWaits control = new MemoryWaits();
        ExecutionContext context = V2DriverHarness.executionContext(driver, 0, new PlanNodeId("output"), factory.name(), control);
        V2OperatorStats operator = context.stats();
        control.operator = operator;
        control.failCharged = true;

        int rows = 8;
        ReaderStorage storage = new ReaderStorage(rows);
        Page page = new Page(storage.keys(0), DictionaryBlock.create(rows, storage.strings("name"), new int[] {0, 1, 2, 0, 1, 2, 0, 1}));
        try (Sink sink = factory.create(context)) {
            sink.start();
            assertThatThrownBy(() -> emit(sink, stableDictionaries(page)))
                    .isInstanceOf(CancellationException.class);
        }
        assertThat(operator.operatorMemory().usedBytesOpaque()).isZero();
        factory.close();
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertThat(buffer.getInfo().totalBufferedPages()).isZero();
    }

    /**
     * A filtered batch reaches the sink as views of the selected rows. The sink copies each
     * selected column once, even when the output repeats it, with no scratch beyond the copies.
     * A wait for memory that fails, as on cancellation, releases the charge.
     */
    @Test
    public void testFilteredBatchCopiesColumnsOnce()
    {
        Symbol name = new Symbol(VARCHAR, "name");
        List<Symbol> layout = ImmutableList.of(KEY, name, name);
        int partitions = 2;
        PartitionedOutputBuffer buffer = outputBuffer(partitions, LARGE);
        EndpointFactory<Sink> factory = partitionedSink(layout, partitions, ImmutableList.of(0, 1, 2), buffer);
        MemoryWaits control = new MemoryWaits();
        ExecutionContext context = V2DriverHarness.executionContext(driver, 0, new PlanNodeId("output"), factory.name(), control);
        V2OperatorStats operator = context.stats();
        control.operator = operator;

        int rows = 8;
        int[] selected = {1, 2, 4, 7};
        ReaderStorage storage = new ReaderStorage(rows);
        Block keys = storage.keys(0);
        Block names = storage.strings("name");
        List<Type> types = layout.stream().map(Symbol::type).collect(toImmutableList());
        List<List<Object>> expected = rows(types, new Page(keys, names, names).getPositions(selected, 0, selected.length));
        long owned = keys.copyPositions(selected, 0, selected.length).getRetainedSizeInBytes() +
                names.copyPositions(selected, 0, selected.length).getRetainedSizeInBytes();

        try (Sink sink = factory.create(context)) {
            sink.start();
            emit(sink, filtered(keys, names, selected));
            assertThat(control.charges.getLast()).isEqualTo(owned);
            assertThat(control.charges).allSatisfy(bytes -> assertThat(bytes).isLessThanOrEqualTo(owned));
            assertThat(operator.operatorMemory().usedBytesOpaque()).isZero();
            storage.poison();

            control.failCharged = true;
            ReaderStorage next = new ReaderStorage(rows);
            assertThatThrownBy(() -> emit(sink, filtered(next.keys(rows), next.strings("name"), selected)))
                    .isInstanceOf(CancellationException.class);
            assertThat(operator.operatorMemory().usedBytesOpaque()).isZero();
        }
        factory.close();
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertEqualsIgnoreOrder(read(buffer, partitions, types), expected);
    }

    private EndpointFactory<Sink> partitionedSink(List<Symbol> layout, int partitions, List<Integer> outputChannels, PartitionedOutputBuffer buffer)
    {
        return partitionedSink(layout, partitions, outputChannels, buffer, LARGE);
    }

    private EndpointFactory<Sink> partitionedSink(List<Symbol> layout, int partitions, List<Integer> outputChannels, PartitionedOutputBuffer buffer, DataSize maxPartitioningBufferSize)
    {
        PartitioningScheme scheme = new PartitioningScheme(
                Partitioning.create(FIXED_HASH_DISTRIBUTION, ImmutableList.of(KEY)),
                layout,
                false,
                Optional.of(IntStream.range(0, partitions).toArray()),
                OptionalInt.empty(),
                OptionalInt.empty());
        var selector = new PageChannelSelector(outputChannels.stream().mapToInt(Integer::intValue).toArray());
        return endpoints(maxPartitioningBufferSize).sink(0, task, fragment(scheme, OptionalInt.empty()), selector, outputChannels, SERDE_FACTORY, buffer);
    }

    // Emits a reader's rows, or the selected rows, to a new sink. A dictionary the sink lends stays charged
    // until it returns the partitioner, and anything it copies survives the reader overwriting its storage.
    private void assertLends(int operatorId, Type type, ReaderStorage storage, Page page, Function<Page, Batch> reader, @Nullable int[] selected, boolean lends)
    {
        List<Type> types = ImmutableList.of(BIGINT, type);
        int partitions = 2;
        PartitionedOutputBuffer buffer = outputBuffer(partitions, LARGE);
        EndpointFactory<Sink> factory = partitionedSink(ImmutableList.of(KEY, new Symbol(type, "value")), partitions, ImmutableList.of(0, 1), buffer);
        ExecutionContext context = V2DriverHarness.executionContext(driver, operatorId, new PlanNodeId("output"), factory.name(), new UnblockedControl());
        V2OperatorStats operator = context.stats();
        Batch input = selected == null ? reader.apply(page) : reader.apply(page).select(positionsList(selected, 0, selected.length));
        Page rows = selected == null ? page : page.getPositions(selected, 0, selected.length);
        List<List<Object>> expected = rows(types, rows);
        long lent = lends ? ((DictionaryBlock) rows.getBlock(1)).getDictionary().getRetainedSizeInBytes() : 0;

        try (Sink sink = factory.create(context)) {
            sink.start();
            emit(sink, input);
            assertThat(operator.operatorMemory().usedBytesOpaque()).isEqualTo(lent);
            if (!lends) {
                storage.poison();
            }
            sink.finish();
            assertThat(operator.operatorMemory().usedBytesOpaque()).isZero();
        }
        factory.close();
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertEqualsIgnoreOrder(read(buffer, partitions, types), expected);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testPartitionerParksOnBlockedReservation(boolean spillAtBudget)
            throws Exception
    {
        int partitions = 3;
        int rowsPerBatch = 4_000;
        AtomicInteger loads = new AtomicInteger();
        try (V2DriverHarness harness = V2DriverHarness.create(DataSize.of(512, KILOBYTE), TEST_SESSION, 2)) {
            TaskContext taskContext = spillAtBudget
                    ? harness.budgetedTask(DataSize.of(384, KILOBYTE), DataSize.of(4, MEGABYTE), MaintenanceHeadroom.NONE, new SpillSpaceTracker(DataSize.of(1, GIGABYTE)))
                    : harness.task();
            PipelinedOutputBuffers buffers = PipelinedOutputBuffers.createInitial(PARTITIONED);
            for (int partition = 0; partition < partitions; partition++) {
                buffers = buffers.withBuffer(new OutputBufferId(partition), partition);
            }
            PartitionedOutputBuffer buffer = new PartitionedOutputBuffer(
                    taskContext.getTaskId().attemptId(),
                    new OutputBufferStateMachine(taskContext.getTaskId(), directExecutor()),
                    buffers.withNoMoreBufferIds(),
                    LARGE,
                    Lazy.from(() -> new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test")),
                    directExecutor());
            EndpointFactory<Source> sourceFactory = V2DriverHarness.source(_ -> output -> {
                for (int batchIndex = 0; batchIndex < 2; batchIndex++) {
                    Page inputPage = page((long) batchIndex * rowsPerBatch, rowsPerBatch, false);
                    Batch batch = Batch.source(rowsPerBatch, 2, _ -> false, channel -> {
                        if (channel == 0) {
                            loads.incrementAndGet();
                        }
                        return inputPage.getBlock(channel);
                    });
                    try {
                        assertThat(output.emitFinal(batch)).isTrue();
                    }
                    finally {
                        batch.release();
                    }
                }
            });

            try (EndpointFactory<Sink> sinkFactory = endpoints(LARGE).sink(
                    1,
                    taskContext,
                    fragment(scheme(FIXED_HASH_DISTRIBUTION, false, partitions), OptionalInt.empty()),
                    OUTPUT_CHANNELS,
                    ImmutableList.of(1, 0, 1),
                    SERDE_FACTORY,
                    buffer)) {
                if (spillAtBudget) {
                    DynamicQueryBudget budget = taskContext.getQueryContext().getDynamicQueryBudget().orElseThrow();
                    LocalMemoryContext ownerMemory = taskContext.aggregateUserMemoryContext().newLocalMemoryContext("owner");
                    long ownerBytes = DataSize.of(320, KILOBYTE).toBytes();
                    ownerMemory.setBytes(ownerBytes);
                    AtomicLong reclaimable = new AtomicLong(ownerBytes);
                    SettableFuture<Void> reclaimSignaled = SettableFuture.create();
                    DynamicQueryBudget.OwnerHandle owner = budget.registerOwner(
                            new SpillableOwner()
                            {
                                @Override
                                public long reclaimableBytes()
                                {
                                    return reclaimable.get();
                                }

                                @Override
                                public long reclaim(long targetBytes)
                                {
                                    return 0;
                                }
                            },
                            (_, _) -> reclaimSignaled.set(null));
                    try {
                        TestingExchangeDriver running = harness.submit(
                                taskContext.addPipelineContext(0, true, true, false).addDriverContext(),
                                sourceFactory,
                                ImmutableList.of(),
                                sinkFactory,
                                Optional.empty());

                        // First batch grows PagePartitioner past the 384 KiB hard cap while the peer owner is reclaimable;
                        // second batch must park on MEMORY before loading instead of dropping PagePartitioner's future.
                        reclaimSignaled.get(10, SECONDS);
                        running.assertBlocked(MEMORY);
                        assertThat(loads).hasValue(1);

                        reclaimable.set(0);
                        ownerMemory.setBytes(0);
                        owner.reclaimFinished(ownerBytes);
                        running.awaitSuccess();
                        assertThat(loads).hasValue(2);
                    }
                    finally {
                        ownerMemory.close();
                        owner.close();
                    }
                }
                else {
                    // With no spill budget (isPausedOrOverBudget == false), full-pool backpressure depends solely
                    // on tracking PagePartitioner's reservation future.
                    try (MemoryPressureFixture peer = MemoryPressureFixture.peerLeaving(taskContext, DataSize.of(64, KILOBYTE).toBytes())) {
                        TestingExchangeDriver running = harness.submit(
                                taskContext.addPipelineContext(0, true, true, false).addDriverContext(),
                                sourceFactory,
                                ImmutableList.of(),
                                sinkFactory,
                                Optional.empty());

                        running.assertBlocked(MEMORY);
                        assertThat(loads).hasValue(1);

                        peer.close();
                        running.awaitSuccess();
                        assertThat(loads).hasValue(2);
                    }
                }
            }

            List<Type> types = ImmutableList.of(BIGINT, BIGINT, BIGINT);
            assertThat(read(buffer, partitions, types)).hasSize(2 * rowsPerBatch);
            assertThat(taskContext.getMemoryReservation().toBytes()).isZero();
        }
    }

    private static void emit(Sink sink, Batch input)
    {
        try {
            assertThat(sink.emit(input)).isTrue();
        }
        finally {
            input.release();
        }
    }

    // A reader that never writes into a dictionary it has lent, as a table scan's connector does
    private static Batch stableDictionaries(Page page)
    {
        return Batch.sourceWithStableDictionaries(page.getPositionCount(), page.getChannelCount(), _ -> false, page::getBlock);
    }

    // The reader refuses to narrow, so the batch reads views of the selected rows. A third column is never loaded.
    private static Batch filtered(Block keys, Block names, int[] selected)
    {
        Batch input = Batch.source(keys.getPositionCount(), 3, _ -> false, channel -> switch (channel) {
            case 0 -> keys;
            case 1 -> names;
            default -> throw new AssertionError("Unexpected load of a column outside the output");
        });
        // Two channels read the same slot
        return input.select(positionsList(selected, 0, selected.length)).project(0, 1, 1);
    }

    private static List<List<Object>> read(PartitionedOutputBuffer buffer, int partitions, List<Type> types)
    {
        List<List<Object>> rows = new ArrayList<>();
        for (int partition = 0; partition < partitions; partition++) {
            for (Page page : read(buffer, partition, 0)) {
                rows.addAll(rows(types, page));
            }
        }
        return rows;
    }

    private static List<List<Object>> rows(List<Type> types, Page page)
    {
        List<List<Object>> rows = new ArrayList<>();
        for (int position = 0; position < page.getPositionCount(); position++) {
            List<Object> row = new ArrayList<>();
            for (int channel = 0; channel < types.size(); channel++) {
                row.add(types.get(channel).getObjectValue(page.getBlock(channel), position));
            }
            rows.add(row);
        }
        return rows;
    }

    // Arrays a reader reuses once the call returns
    private static class ReaderStorage
    {
        private final int rows;
        private final List<long[]> longs = new ArrayList<>();
        private final List<byte[]> bytes = new ArrayList<>();

        private ReaderStorage(int rows)
        {
            this.rows = rows;
        }

        private Block keys(long first)
        {
            long[] values = LongStream.range(first, first + rows).toArray();
            longs.add(values);
            return new LongArrayBlock(rows, Optional.empty(), values);
        }

        // Three-letter values: the prefix and the position
        private VariableWidthBlock strings(String prefix)
        {
            byte[] data = new byte[rows * 3];
            int[] offsets = new int[rows + 1];
            for (int position = 0; position < rows; position++) {
                byte[] value = "%s%02d".formatted(prefix.charAt(0), position).getBytes(UTF_8);
                System.arraycopy(value, 0, data, position * 3, 3);
                offsets[position + 1] = (position + 1) * 3;
            }
            bytes.add(data);
            return new VariableWidthBlock(rows, Slices.wrappedBuffer(data), offsets, Optional.empty());
        }

        // A single array value that fills its element storage, so a region copy can return it
        private ArrayBlock array()
        {
            long[] elements = {7, 8};
            longs.add(elements);
            return ArrayBlock.fromElementBlock(1, Optional.empty(), new int[] {0, 2}, new LongArrayBlock(2, Optional.empty(), elements));
        }

        private ArrayBlock arrays()
        {
            long[] elements = LongStream.range(0, rows).toArray();
            longs.add(elements);
            int[] offsets = IntStream.rangeClosed(0, rows).toArray();
            return ArrayBlock.fromElementBlock(rows, Optional.empty(), offsets, new LongArrayBlock(rows, Optional.empty(), elements));
        }

        private void poison()
        {
            longs.forEach(values -> Arrays.fill(values, -1));
            bytes.forEach(values -> Arrays.fill(values, (byte) 'z'));
        }
    }

    private static TaskOutputEndpoints endpoints(DataSize maxPartitioningBufferSize)
    {
        return endpoints(maxPartitioningBufferSize, _ -> {
            throw new UnsupportedOperationException();
        });
    }

    private static TaskOutputEndpoints endpoints(DataSize maxPartitioningBufferSize, CatalogServiceProvider<ConnectorNodePartitioningProvider> partitioningProviders)
    {
        return new TaskOutputEndpoints(
                new PartitionFunctionProvider(new NullSafeHashCompiler(new TypeOperators()), partitioningProviders),
                new BlockTypeOperators(new TypeOperators()),
                TESTING_BLOCK_ENCODING_SERDE,
                new TaskManagerConfig().setMaxPagePartitioningBufferSize(maxPartitioningBufferSize));
    }

    private static PartitioningScheme scheme(PartitioningHandle handle, boolean replicateNulls, int partitions)
    {
        return new PartitioningScheme(
                Partitioning.create(handle, ImmutableList.of(KEY)),
                OUTPUT_LAYOUT,
                replicateNulls,
                Optional.of(IntStream.range(0, partitions).toArray()),
                OptionalInt.empty(),
                OptionalInt.empty());
    }

    private static PlanFragment fragment(PartitioningScheme output, OptionalInt skewedBucketCount)
    {
        List<Symbol> symbols = output.getOutputLayout().stream().distinct().collect(toImmutableList());
        ValuesNode values = new ValuesNode(new PlanNodeId("values"), symbols);
        return new PlanFragment(
                new PlanFragmentId("fragment"),
                values,
                ImmutableSet.copyOf(symbols),
                SOURCE_DISTRIBUTION,
                OptionalInt.empty(),
                ImmutableList.of(),
                output,
                skewedBucketCount,
                StatsAndCosts.empty(),
                ImmutableList.of(),
                ImmutableMap.of());
    }

    private PartitionedOutputBuffer outputBuffer(int partitions, DataSize maxBufferSize)
    {
        PipelinedOutputBuffers buffers = PipelinedOutputBuffers.createInitial(PARTITIONED);
        for (int partition = 0; partition < partitions; partition++) {
            buffers = buffers.withBuffer(new OutputBufferId(partition), partition);
        }
        return new PartitionedOutputBuffer(
                task.getTaskId().attemptId(),
                new OutputBufferStateMachine(task.getTaskId(), directExecutor()),
                buffers.withNoMoreBufferIds(),
                maxBufferSize,
                Lazy.from(() -> new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test")),
                directExecutor());
    }

    // Rows hold (value, value % 10) starting at the first value
    private static Page page(long firstValue, int rows, boolean nullFirstKey)
    {
        List<Long> values = LongStream.range(firstValue, firstValue + rows).boxed().collect(toImmutableList());
        List<Long> keys = new ArrayList<>();
        for (long value : values) {
            keys.add(nullFirstKey && keys.isEmpty() ? null : value % 10);
        }
        return new Page(createLongsBlock(values), createLongsBlock(keys));
    }

    // Pipeline rows hold (value, value % 10) and a column outside the output layout
    private static Batch batch(long firstValue, int rows)
    {
        Page page = page(firstValue, rows, false);
        return TestingBatches.batchOf(
                rows,
                positions -> positions.select(page.getBlock(0)),
                positions -> positions.select(page.getBlock(1)),
                _ -> {
                    throw new AssertionError("Unexpected load of a column outside the output");
                });
    }

    // The serializer keeps a separate charge
    private static long pendingBytes(V2OperatorStats operator)
    {
        return operator.operatorMemory().usedBytesOpaque() - operator.operatorMemory().primarySlotBytesOpaque();
    }

    // Reading does not acknowledge, so the pages stay charged to the buffer
    private static List<Page> read(PartitionedOutputBuffer buffer, int partition, long token)
    {
        PageDeserializer deserializer = SERDE_FACTORY.createDeserializer(Optional.empty());
        List<Slice> pages = getDone(buffer.get(new OutputBufferId(partition), token, LARGE)).serializedPages();
        return pages.stream().map(deserializer::deserialize).collect(toImmutableList());
    }

    private static void assertPages(List<Page> actual, Page expected)
    {
        assertThat(actual).singleElement().satisfies(page -> {
            assertThat(page.getPositionCount()).isEqualTo(expected.getPositionCount());
            for (int channel = 0; channel < expected.getChannelCount(); channel++) {
                for (int position = 0; position < expected.getPositionCount(); position++) {
                    assertThat(BIGINT.getLong(page.getBlock(channel), position)).isEqualTo(BIGINT.getLong(expected.getBlock(channel), position));
                }
            }
        });
    }

    // Records the operator's charge at each wait for memory, and can fail a charged wait as cancellation does
    private static class MemoryWaits
            extends UnblockedControl
    {
        private V2OperatorStats operator;
        private final List<Long> charges = new ArrayList<>();
        private boolean failCharged;

        @Override
        public void await(ListenableFuture<?> future, BlockedReason reason)
        {
            if (reason == MEMORY) {
                long bytes = operator.operatorMemory().usedBytesOpaque();
                charges.add(bytes);
                if (failCharged && bytes > 0) {
                    throw new CancellationException();
                }
            }
            super.await(future, reason);
        }
    }

    private static class UnblockedControl
            implements DriverControl
    {
        @Override
        public void checkpoint() {}

        @Override
        public void await(ListenableFuture<?> future, BlockedReason reason)
        {
            assertThat(future.isDone()).isTrue();
        }

        @Override
        public void observe(ListenableFuture<?> future)
        {
            throw new AssertionError("Unexpected asynchronous operation");
        }
    }
}
