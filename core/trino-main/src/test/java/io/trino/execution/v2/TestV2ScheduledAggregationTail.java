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
import com.google.common.collect.MapMaker;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.connector.TestingColumnHandle;
import io.trino.execution.StagesInfo;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode;
import io.trino.metadata.Split;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.DriverContext;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.PipelineStats;
import io.trino.operator.TaskContext;
import io.trino.operator.aggregation.TestingAggregationFunction;
import io.trino.spi.Page;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.FixedSplitSource;
import io.trino.spi.connector.InMemoryRecordSet;
import io.trino.spi.connector.RecordPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.StandaloneQueryRunner;
import io.trino.testing.TestingSplit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.connector.MockConnector.MockConnectorSplit.MOCK_CONNECTOR_SPLIT;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.TestingV2Tasks.assertCompleted;
import static io.trino.execution.TestingV2Tasks.spans;
import static io.trino.execution.v2.TestingHashAggregation.hashAggregation;
import static io.trino.execution.v2.V2DriverHarness.sink;
import static io.trino.execution.v2.V2DriverHarness.values;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.tracing.TrinoAttributes.EXECUTION_ENGINE;
import static io.trino.tracing.TrinoAttributes.EXECUTION_FALLBACK;
import static io.trino.tracing.TrinoAttributes.V2_OPERATORS;
import static java.lang.Math.toIntExact;
import static java.util.Collections.nCopies;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.Collectors.joining;
import static java.util.stream.IntStream.range;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestV2ScheduledAggregationTail
{
    private static final Session SESSION = Session.builder(TEST_SESSION)
            .setSystemProperty(V2_EXECUTION_ENABLED, "true")
            .build();
    private static final TestingAggregationFunction SUM = new TestingFunctionResolution().getAggregateFunction("sum", fromTypes(BIGINT));
    private static final int CHANNELS = 65;
    private static final int ROWS = 8192;
    private static final int FULL_PAGE = 1793;
    private static final long RESET_BYTES = 1_169_800;
    private static final long RESET_CHARGED = roundUp64KiB(RESET_BYTES);
    private static final long SIZED_WAKE_BYTES = RESET_CHARGED - roundUp64KiB(136_040);

    private enum Scenario
    {
        BALANCED,
        HOT_KEY,
        CANCEL_HOT_KEY,
        TWO_FULL_PAGES,
        SMALL_PEER,
    }

    @ParameterizedTest
    @EnumSource(Scenario.class)
    void testBlockedDelivery(Scenario scenario)
            throws Exception
    {
        int groups = scenario == Scenario.TWO_FULL_PAGES ? 3586 : 2047;
        boolean sized = groups == 2047;
        boolean small = scenario == Scenario.SMALL_PEER;
        var input = new Input(groups, scenario != Scenario.BALANCED && scenario != Scenario.TWO_FULL_PAGES);
        var delivery = new Delivery(input, sized);
        Page largePage = peerInput(100_000);
        Page peerPage = small ? peerInput(16_384) : largePage;
        long poolBytes = largePage.getRetainedSizeInBytes() + RESET_CHARGED;

        try (var harness = V2DriverHarness.create(DataSize.ofBytes(poolBytes), SESSION, 4)) {
            var task = harness.task();
            var peerTask = task.getQueryContext().addV2TaskContext(
                    new TaskStateMachine(new TaskId(task.getTaskId().stageId(), 1, 0), directExecutor()),
                    ImmutableMap.of(),
                    SESSION,
                    () -> {},
                    false,
                    false,
                    BudgetMode.FAIL_AT_BUDGET);
            var pool = harness.memoryPool();
            var peak = new AtomicLong();
            TestingExchangeDriver producer;
            try (var observer = MemoryPressureFixture.on(task)) {
                observer.onReserve(current -> peak.accumulateAndGet(current.getReservedBytes(), Math::max));
                producer = delivery.submit(harness);
                producer.assertBlocked(OPERATOR);
            }
            long firstCharge = producer.driver().getMemoryUsage();
            assertThat(firstCharge).isGreaterThan(1_329_960);
            assertThat(peak.get()).isGreaterThanOrEqualTo(firstCharge).isLessThan(poolBytes);

            var consume = SettableFuture.<Void>create();
            var peer = submitPeer(harness, peerTask, peerPage, consume);
            var wake = new AtomicLong(-1);
            if (small) {
                // This peer fits even alongside the producer's peak.
                peer.assertBlocked(OUTPUT);
                assertThat(peak.get() + peer.driver().getMemoryUsage()).isLessThan(poolBytes);
            }
            else {
                peer.assertBlocked(MEMORY);
                assertThat(peer.driver().getMemoryUsage()).isEqualTo(peerPage.getRetainedSizeInBytes());
                assertThat(pool.getFreeBytes()).isEqualTo(RESET_CHARGED - firstCharge).isNegative();
                var pending = peer.driver().getV2Accounting().operators().getFirst().operatorMemory().blockedFuture();
                assertThat(pending.isDone()).isFalse();
                pending.addListener(() -> wake.set(pool.getFreeBytes()), directExecutor());
            }

            delivery.advance.set(null);
            producer.assertBlocked(OUTPUT);
            long tailCharge = producer.driver().getMemoryUsage();
            assertThat(tailCharge).isEqualTo(delivery.tailCharged);
            assertThat(delivery.published).isEqualTo(FULL_PAGE);
            boolean progresses = small || sized;
            if (progresses) {
                peer.assertBlocked(OUTPUT);
                assertThat(wake.get()).isEqualTo(small ? -1 : SIZED_WAKE_BYTES);
                assertThat(pool.getFreeBytes()).isEqualTo(poolBytes - delivery.tailCharged - peer.driver().getMemoryUsage()).isPositive();
                consume.set(null);
                peer.awaitSuccess();
                producer.assertBlocked(OUTPUT);
                assertThat(pool.getReservedBytes()).isEqualTo(delivery.tailCharged);
            }
            else {
                peer.assertBlocked(MEMORY);
                assertThat(wake.get()).isEqualTo(-1);
                assertThat(pool.getFreeBytes()).isZero();
            }

            boolean peerCompletedBeforeCredit = peer.done().isDone();
            assertThat(peerCompletedBeforeCredit).isEqualTo(progresses);
            if (scenario == Scenario.CANCEL_HOT_KEY) {
                producer.owner().get(10, SECONDS).cancel();
                assertThatThrownBy(() -> producer.done().get(10, SECONDS))
                        .cause().isInstanceOf(CancellationException.class)
                        .satisfies(failure -> assertThat(failure.getSuppressed()).isEmpty());
                assertThat(delivery.credit.set(null)).isTrue();
                assertThat(delivery.published).isEqualTo(FULL_PAGE);
                assertThat(delivery.finished).isFalse();
            }
            else {
                delivery.credit.set(null);
                producer.awaitSuccess();
                assertThat(delivery.published).isEqualTo(groups);
                assertThat(delivery.finished).isTrue();
            }
            if (!progresses) {
                peer.assertBlocked(OUTPUT);
                assertThat(wake.get()).isEqualTo(RESET_CHARGED);
                consume.set(null);
                peer.awaitSuccess();
            }
            assertThat(producer.driver().isFullyBlocked()).isFalse();
            assertThat(producer.driver().getMemoryUsage()).isZero();
            assertThat(peerTask.getMemoryReservation().toBytes()).isZero();
            assertThat(pool.getTaskMemoryReservations()).isEmpty();
            assertThat(pool.getQueryMemoryReservations()).isEmpty();
            assertThat(pool.getReservedRevocableBytes()).isZero();
            long extra = peer.driver().getOperatorStats().get(1).getPeakUserMemoryReservation().toBytes();
            assertThat(extra).isGreaterThan((long) peerPage.getPositionCount() * Long.BYTES).isLessThan(SIZED_WAKE_BYTES);
        }
    }

    private static long roundUp64KiB(long bytes)
    {
        return bytes == 0 ? 0 : ((bytes + 65_535L) & ~65_535L);
    }

    private static Page peerInput(int rows)
    {
        return new Page(range(0, 6)
                .mapToObj(channel -> new LongArrayBlock(rows, Optional.empty(), range(0, rows).mapToLong(row -> row + channel).toArray()))
                .toArray(LongArrayBlock[]::new));
    }

    private static TestingExchangeDriver submitPeer(V2DriverHarness harness, TaskContext task, Page input, SettableFuture<Void> consume)
    {
        var driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        var types = new TypeOperators();
        var numbers = RowNumberOperator.createOperatorFactory(
                1,
                new PlanNodeId("numbers"),
                ImmutableList.of(),
                ImmutableList.of(),
                Optional.empty(),
                new FlatHashStrategyCompiler(types, new NullSafeHashCompiler(types)));
        return harness.submit(driver, values(ImmutableList.of(input)), ImmutableList.of(numbers), sink(2, context -> batch -> {
            Page page = requireNonNull(batch.stablePage());
            long extra = Page.getInstanceSizeInBytes(7) + page.getBlock(6).getRetainedSizeInBytes();
            assertThat(driver.getMemoryUsage()).isEqualTo(input.getRetainedSizeInBytes() + extra);
            assertThat(page.getPositionCount()).isEqualTo(input.getPositionCount());
            context.await(consume, OUTPUT);
            for (int row = 0; row < page.getPositionCount(); row++) {
                assertThat(BIGINT.getLong(page.getBlock(6), row)).isEqualTo(row + 1L);
            }
            return true;
        }), Optional.empty());
    }

    private static final class Delivery
    {
        private final Input input;
        private final int tailCapacity;
        private final long tailBytes;
        private final long tailCharged;
        private final SettableFuture<Void> advance = SettableFuture.create();
        private final SettableFuture<Void> credit = SettableFuture.create();
        private final List<Integer> pages = new ArrayList<>();
        // Detect reuse without keeping the reader or previous result alive.
        private final Set<long[]> arrays = Collections.newSetFromMap(new MapMaker().weakKeys().makeMap());
        private HashAggregationOperator aggregation;
        private int published;
        private boolean finished;

        private Delivery(Input input, boolean sized)
        {
            this.input = input;
            tailCapacity = sized ? 254 : 2242;
            tailBytes = sized ? 136_040 : RESET_BYTES;
            tailCharged = roundUp64KiB(tailBytes);
        }

        private TestingExchangeDriver submit(V2DriverHarness harness)
        {
            DriverContext driver = harness.newDriver();
            var records = new InMemoryRecordSet(nCopies(CHANNELS, BIGINT), input.rows);
            var source = TableScanBatchSource.createOperatorFactory(
                    0,
                    new PlanNodeId("scan"),
                    (_, _) -> (_, _, _, _, _, _, memory) -> new RecordPageSource(records, memory)
                    {
                        @Override
                        public SourcePage getNextSourcePage()
                        {
                            SourcePage page = super.getNextSourcePage();
                            if (page != null) {
                                for (int channel = 0; channel < CHANNELS; channel++) {
                                    arrays.add(((LongArrayBlock) page.getBlock(channel)).getRawValues());
                                }
                            }
                            return page;
                        }
                    },
                    TEST_TABLE_HANDLE,
                    Optional.empty(),
                    range(0, CHANNELS).mapToObj(channel -> (ColumnHandle) new TestingColumnHandle("c" + channel)).collect(toImmutableList()),
                    nCopies(CHANNELS, BIGINT),
                    DynamicFilter.EMPTY,
                    harness.task().aggregateUserMemoryContext());
            var types = new TypeOperators();
            var hash = hashAggregation(
                    1,
                    new PlanNodeId("sums"),
                    ImmutableList.of(BIGINT),
                    ImmutableList.of(0),
                    PARTIAL,
                    range(1, CHANNELS)
                            .mapToObj(channel -> SUM.createAggregatorFactory(PARTIAL, ImmutableList.of(channel), OptionalInt.empty()))
                            .collect(toImmutableList()),
                    10_000,
                    DataSize.of(16, MEGABYTE),
                    new FlatHashStrategyCompiler(types, new NullSafeHashCompiler(types)));
            var observed = new OperatorFactory(hash.operatorId(), hash.planNodeId(), hash.name(), context -> {
                aggregation = (HashAggregationOperator) hash.createOperator(context);
                // The driver closes the flushed aggregation before the sink finishes.
                // Check the release on success, between the flush and that close.
                return new Operator()
                {
                    @Override
                    public long inputDemand(long downstream)
                    {
                        return aggregation.inputDemand(downstream);
                    }

                    @Override
                    public boolean process(Batch input, OperatorOutput output)
                    {
                        return aggregation.process(input, output);
                    }

                    @Override
                    public void finish(OperatorOutput output)
                    {
                        aggregation.finish(output);
                        aggregation.verifyReleased();
                    }

                    @Override
                    public void close()
                    {
                        aggregation.close();
                    }
                };
            });
            var output = sink(2, context -> new Sink()
            {
                @Override
                public boolean emit(Batch batch)
                {
                    Page page = requireNonNull(batch.stablePage());
                    boolean first = pages.isEmpty();
                    pages.add(page.getPositionCount());
                    assertThat(pages).hasSizeLessThanOrEqualTo(2);
                    assertThat(page.getPositionCount()).isEqualTo(first ? FULL_PAGE : input.expected.length - FULL_PAGE);
                    assertThat(page.getChannelCount()).isEqualTo(CHANNELS);
                    assertThat(page.getRetainedSizeInBytes()).isEqualTo(first ? 1_329_960 : tailBytes);
                    assertThat(aggregation.isBuilderReleased()).isEqualTo(!first);
                    assertThat(driver.getOperatorStats().get(1).getInputPositions()).isEqualTo(ROWS);
                    for (int channel = 0; channel < CHANNELS; channel++) {
                        var values = ((LongArrayBlock) page.getBlock(channel)).getRawValues();
                        assertThat(values).hasSize(first ? 2550 : tailCapacity);
                        assertThat(arrays.add(values)).as("new array for channel %s", channel).isTrue();
                    }
                    checkRows(page);
                    context.await(first ? advance : credit, first ? OPERATOR : OUTPUT);
                    checkRows(page);
                    published += page.getPositionCount();
                    return true;
                }

                @Override
                public void finish()
                {
                    assertThat(driver.getMemoryUsage()).isZero();
                    finished = true;
                }
            });
            return harness.submit(driver, source, ImmutableList.of(observed), output, Optional.of(new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit())));
        }

        private void checkRows(Page page)
        {
            for (int channel = 0; channel < CHANNELS; channel++) {
                var block = page.getBlock(channel);
                assertThat(block.mayHaveNull()).isFalse();
                for (int row = 0; row < page.getPositionCount(); row++) {
                    assertThat(BIGINT.getLong(block, row)).isEqualTo(input.expected[published + row][channel]);
                }
            }
        }
    }

    private static final class Input
    {
        private final List<List<?>> rows;
        private final long[][] expected;

        private Input(int groups, boolean skew)
        {
            expected = new long[groups][CHANNELS];
            var records = ImmutableList.<List<?>>builder();
            for (int row = 0; row < ROWS; row++) {
                int key = row % groups;
                if (skew) {
                    key = row % 4 == 0 ? (row / 4) % groups : 0;
                }
                expected[key][0] = key;
                var values = ImmutableList.<Long>builder().add((long) key);
                for (int channel = 1; channel < CHANNELS; channel++) {
                    long value = (row + 1L) * channel + key;
                    values.add(value);
                    expected[key][channel] += value;
                }
                records.add(values.build());
            }
            rows = records.build();
        }
    }

    @Test
    void testParallelPartialAggregation()
    {
        // Each mock split reads the same hot-key data. Check the actual split count and
        // output cardinality before inferring the page split from the fixed BIGINT width.
        var input = new Input(2047, true);
        int splits = 4;
        try (var runner = new StandaloneQueryRunner(SESSION, builder -> builder.addProperty("experimental.v2-execution-enabled", "true"))) {
            runner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                    .withGetColumns(_ -> range(0, CHANNELS).mapToObj(channel -> new ColumnMetadata("c" + channel, BIGINT)).collect(toImmutableList()))
                    .withSplitSources(_ -> Optional.of(new FixedSplitSource(nCopies(splits, MOCK_CONNECTOR_SPLIT))))
                    .withData(_ -> input.rows)
                    .build()));
            runner.createCatalog("mock", "mock", ImmutableMap.of());
            String sums = range(1, CHANNELS).mapToObj(channel -> "sum(c" + channel + ")").collect(joining(", "));
            var result = runner.executeWithPlan(SESSION, "SELECT c0, " + sums + " FROM mock.default.wide GROUP BY c0");
            var tasks = assertCompleted(runner, result.queryId());
            var seen = new BitSet();
            for (var row : result.result().getMaterializedRows()) {
                int key = toIntExact((long) row.getField(0));
                assertThat(seen.get(key)).isFalse();
                seen.set(key);
                for (int channel = 1; channel < CHANNELS; channel++) {
                    assertThat(row.getField(channel)).isEqualTo(splits * input.expected[key][channel]);
                }
            }
            assertThat(seen.cardinality()).isEqualTo(input.expected.length);

            var stages = StagesInfo.getAllStages(runner.getCoordinator().getQueryManager().getFullQueryInfo(result.queryId()).getStages());
            var leaf = getOnlyElement(stages.stream().filter(stage -> stage.plan().isLeaf()).toList());
            var partial = (AggregationNode) leaf.plan().getRoot();
            assertThat(partial.getStep()).isEqualTo(PARTIAL);
            assertThat(partial.getAggregations()).hasSize(CHANNELS - 1);
            assertThat(partial.getOutputSymbols()).hasSize(CHANNELS).allSatisfy(symbol -> assertThat(symbol.type()).isEqualTo(BIGINT));
            var scan = getOnlyElement(getOnlyElement(leaf.tasks()).stats().pipelines());
            assertThat(scan.getTotalDrivers()).isEqualTo(splits);
            var hash = scan.getOperatorSummaries().get(1);
            assertThat(hash.getPlanNodeId()).isEqualTo(partial.getId());
            assertThat(hash.getInputPositions()).isEqualTo((long) splits * ROWS);
            assertThat(hash.getOutputPositions()).isEqualTo((long) splits * input.expected.length);
            assertThat(hash.getOutputDataSize().toBytes()).isEqualTo(hash.getOutputPositions() * CHANNELS * LongArrayBlock.SIZE_IN_BYTES_PER_POSITION);
            assertThat(hash.getPeakUserMemoryReservation().toBytes()).isPositive().isLessThan(DataSize.of(16, MEGABYTE).toBytes());
            // Equality in the sum-of-squares bound requires exactly 2047 rows from every driver.
            var partitioned = scan.getOperatorSummaries().getLast();
            assertThat(partitioned.getTotalDrivers()).isEqualTo(splits);
            assertThat(partitioned.getInputPositions()).isEqualTo(hash.getOutputPositions());
            assertThat(partitioned.getSumSquaredInputPositions()).isEqualTo((double) splits * input.expected.length * input.expected.length);

            var root = getOnlyElement(stages.stream().filter(stage -> !stage.plan().isLeaf()).toList());
            var readers = getOnlyElement(root.tasks()).stats().pipelines();
            assertThat(readers).hasSize(2).extracting(PipelineStats::getTotalDrivers).allSatisfy(count -> assertThat(count).isGreaterThan(1));
            var outputs = readers.getLast().getOperatorSummaries();
            assertThat(outputs).extracting(operator -> operator.getOperatorType())
                    .containsExactly("LocalExchangeSource", "HashAggregationOperator", "TaskOutputSink");
            var output = outputs.getLast();
            assertThat(output.getInputPositions()).isEqualTo(input.expected.length);
            // Even one FINAL driver with a second page would contribute at least 1794 squared.
            assertThat(output.getSumSquaredInputPositions()).isLessThan((double) (FULL_PAGE + 1) * (FULL_PAGE + 1));
            assertEventually(() -> {
                assertThat(spans(runner, result, "task")).hasSize(tasks.size()).allSatisfy(task -> {
                    assertThat(task.getAttributes().get(EXECUTION_FALLBACK)).isNull();
                    assertThat(task.getAttributes().get(EXECUTION_ENGINE)).isEqualTo("v2");
                });
                assertThat(spans(runner, result, "pipeline")).anySatisfy(pipeline -> {
                    assertThat(pipeline.getAttributes().get(V2_OPERATORS))
                            .containsExactly("0:TableScanBatchSource", "1:HashAggregationOperator", "2:PartitionedOutputSink");
                    assertThat(pipeline.getEvents().stream().filter(event -> event.getName().equals("v2-driver-started"))).hasSize(splits);
                });
            });
        }
    }
}
