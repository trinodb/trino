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
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.connector.TestingColumnHandle;
import io.trino.execution.DynamicFilterConfig;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.PipelineContext;
import io.trino.operator.aggregation.TestingAggregationFunction;
import io.trino.operator.join.JoinOperatorInfo;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.predicate.Domain;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.DynamicFilters;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.OptionalInt;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.JOIN_SHORT_CIRCUIT_ENABLED;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.execution.v2.TestingHashJoins.hashJoin;
import static io.trino.execution.v2.TestingHashJoins.probeFactory;
import static io.trino.execution.v2.V2DriverHarness.sink;
import static io.trino.execution.v2.V2DriverHarness.values;
import static io.trino.operator.join.JoinType.PROBE_OUTER;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
@Timeout(30)
final class TestHashJoinInputPruning
{
    private static final PlanNodeId ID = new PlanNodeId("join");
    private static final FlatHashStrategyCompiler STRATEGY_COMPILER = new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators()));
    private static final List<Type> TYPES = ImmutableList.of(BIGINT);
    private static final TestingAggregationFunction COUNT = new TestingFunctionResolution().getAggregateFunction("count", ImmutableList.of());
    private static final Page INPUT = new Page(createLongsBlock(7, 9));
    private static final Page MATCH = new Page(createLongsBlock(7));

    private V2DriverHarness harness;
    private PipelineContext builders;
    private PipelineContext readers;

    private void createTask(boolean shortCircuit)
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(JOIN_SHORT_CIRCUIT_ENABLED, Boolean.toString(shortCircuit)).build();
        harness = V2DriverHarness.create(DataSize.of(32, MEGABYTE), session);
        builders = harness.pipeline(true, false);
        readers = harness.task().addPipelineContext(1, true, true, true);
    }

    @AfterEach
    void tearDown()
    {
        if (harness != null) {
            harness.close();
            assertThat(harness.task().getRevocableMemoryReservation().toBytes()).isZero();
            assertThat(harness.memoryPool().getReservedRevocableBytes()).isZero();
        }
    }

    private enum Probe
    {
        INNER,
        OUTER;

        OperatorFactory factory(HashJoin join, int id)
        {
            return switch (this) {
                case INNER -> probeFactory(join, id, ID, 0, ImmutableList.of(0));
                case OUTER -> probeFactory(join, id, ID, PROBE_OUTER, ImmutableList.of(0), ImmutableList.of(0));
            };
        }
    }

    @ParameterizedTest
    @CsvSource({
            "INNER, true, 0, 0",
            "INNER, false, 0, 0",
            "INNER, true, 1, 1",
            "OUTER, true, 0, 2",
    })
    void testBlockedSource(Probe probe, boolean shortCircuit, int buildRows, int count)
            throws Exception
    {
        createTask(shortCircuit);
        HashJoin join = join(1);
        var gate = SettableFuture.<Void>create();
        Reader reader = read(source(0, gate, INPUT), join::noMoreProbes, probe.factory(join, 1));
        reader.run().assertBlocked(SOURCE);
        if (buildRows == 0) {
            build(join);
        }
        else {
            build(join, MATCH);
        }

        boolean pruned = shortCircuit && buildRows == 0 && probe != Probe.OUTER;
        if (!pruned) {
            assertThat(gate.set(null)).isTrue();
        }
        reader.assertCount(count, pruned ? 0 : 2);
        reader.assertLookup(1, buildRows, pruned ? 0 : 1);
        assertThat(gate.isDone()).isEqualTo(!pruned);
    }

    @Test
    void testLaterEmptyJoinPrunesEarlierLookup()
            throws Exception
    {
        createTask(true);
        HashJoin earlier = join(1);
        HashJoin later = join(1);
        var first = Probe.INNER.factory(earlier, 1);
        var second = Probe.INNER.factory(later, 2);
        Reader peer = read(values(ImmutableList.of(INPUT)), () -> {}, first);
        peer.run().assertBlocked(OPERATOR);
        Reader reader = read(values(ImmutableList.of(INPUT)), () -> {
            earlier.noMoreProbes();
            later.noMoreProbes();
        }, first, second);
        reader.run().assertBlocked(OPERATOR);
        var pending = earlier.localBuildReady();
        var operators = reader.run().driver().getV2Accounting().operators();
        assertThat(operators.get(1).operatorType()).isEqualTo("HashJoinOperator");
        assertThat(operators.get(1).inputPositions()).isEqualTo(2);
        assertThat(operators.get(2).inputPositions()).isZero();

        // The only slot must run the builder and finish COUNT while a live peer
        // still needs the first lookup. No release of that lookup can wake us.
        build(later);
        reader.assertCount(0, 2);
        reader.assertLookup(2, 0, 0);
        assertThat(operators.get(1).outputPositions()).isZero();
        assertThat(pending.isDone()).isFalse();
        peer.run().assertBlocked(OPERATOR);
        assertThat(harness.task().getMemoryReservation().toBytes()).isEqualTo(INPUT.getRetainedSizeInBytes());

        build(earlier, MATCH);
        peer.assertCount(1, 2);
        peer.assertLookup(1, 1, 1);
    }

    @Test
    void testSharedLookupAcrossCancellationAndLateBinding()
            throws Exception
    {
        createTask(true);
        HashJoin join = join(1);
        var gate = SettableFuture.<Void>create();
        var probe = Probe.INNER.factory(join, 1);
        Reader cancelled = read(source(0, gate, INPUT), () -> {}, probe);
        cancelled.run().assertBlocked(SOURCE);
        Reader survivor = read(source(0, gate, INPUT), () -> {}, probe);
        survivor.run().assertBlocked(SOURCE);
        Reader peer = read(source(0, gate, INPUT), () -> {}, probe);
        peer.run().assertBlocked(SOURCE);
        cancelled.run().owner().get(10, SECONDS).cancel();
        cancelled.assertCancelled();

        build(join);
        survivor.assertCount(0, 0);
        survivor.assertLookup(1, 0, 0);
        peer.assertCount(0, 0);
        peer.assertLookup(1, 0, 0);
        // The factory still owns the lookup across this gap between splits.
        assertThat(harness.task().getMemoryReservation().toBytes()).isPositive();
        var unopened = V2DriverHarness.source(_ -> _ -> {
            throw new AssertionError("Read after binding an empty lookup");
        });
        Reader late = read(unopened, join::noMoreProbes, probe);
        late.assertCount(0, 0);
        late.assertLookup(1, 0, 0);
        assertThat(gate.isDone()).isFalse();
    }

    private enum Build
    {
        EMPTY,
        NONEMPTY,
        MISSING_PARTITION,
        FAILED,
        FILTER_ONLY,
    }

    private record Publication(boolean empty, boolean holdsLock) {}

    @ParameterizedTest
    @EnumSource(Build.class)
    void testEmptyProofBeforeReadiness(Build outcome)
            throws Exception
    {
        createTask(outcome != Build.FILTER_ONLY);
        var filterId = new DynamicFilterId("filter");
        var collector = JoinDomainCollector.create(harness.task(), new DynamicFilterConfig(), new TypeOperators(), ImmutableMap.of(filterId, 0), TYPES, ImmutableSet.of(), true, false);
        var join = hashJoin(STRATEGY_COMPILER, 2, TYPES, 0, ImmutableList.of(), collector);
        if (outcome == Build.FILTER_ONLY) {
            // Without short circuit, task zero still publishes the replicated domain.
            join.noMoreProbes();
        }

        // A parked driver on the only slot cannot resume between two signals
        // from the builder. A direct listener observes that exact interval.
        var ready = join.localBuildReady();
        var publication = new AtomicReference<Publication>();
        ready.addListener(() -> publication.set(new Publication(join.isLookupEmpty(), Thread.holdsLock(join))), directExecutor());
        try (var build = join.buildFactory(1, ID)) {
            publish(build, 0, INPUT.getRegion(0, 0));
            assertThat(ready.isDone()).isFalse();
            assertThat(join.isLookupEmpty()).isFalse();
            switch (outcome) {
                case EMPTY, FILTER_ONLY -> publish(build, 1);
                case NONEMPTY -> publish(build, 1, MATCH);
                case MISSING_PARTITION -> {
                    // Closing the factory with one partition missing aborts the build.
                }
                case FAILED -> {
                    var failure = new IllegalStateException("build failed");
                    var input = source(1, immediateFailedFuture(failure));
                    var publisher = TestingExchangeDriver.submit(harness.scheduler(), builders.addDriverContext(), input, build, input::close);
                    publisher.assertFailedWith(failure);
                }
            }
        }
        finally {
            join.noMoreProbes();
        }
        if (outcome == Build.MISSING_PARTITION || outcome == Build.FAILED) {
            assertThat(ready.isCancelled()).isTrue();
        }
        else {
            // A build that finishes for its filter alone also releases the scans that wait for it
            ready.get(10, SECONDS);
        }
        assertThat(publication).hasValue(new Publication(outcome == Build.EMPTY, false));
        assertThat(join.isLookupEmpty()).isEqualTo(outcome == Build.EMPTY);
        if (outcome == Build.FILTER_ONLY) {
            assertThat(harness.task().getCurrentDynamicFilterDomains().getDynamicFilterDomains()).containsEntry(filterId, Domain.none(BIGINT));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 0, 1})
    void testAllPartitionsRequired(int partitionWithNull)
            throws Exception
    {
        createTask(true);
        var filterId = new DynamicFilterId("filter");
        var key = new Symbol(BIGINT, "key");
        var filters = harness.task().getLocalDynamicFiltersCollector();
        filters.register(ImmutableSet.of(filterId));
        var filter = filters.createDynamicFilter(
                ImmutableList.of(new DynamicFilters.Descriptor(filterId, key.toSymbolReference())),
                ImmutableMap.of(key, new TestingColumnHandle("key")),
                PLANNER_CONTEXT);
        var collector = JoinDomainCollector.create(harness.task(), new DynamicFilterConfig(), new TypeOperators(), ImmutableMap.of(filterId, 0), TYPES, ImmutableSet.of(filterId), false, false);
        var join = hashJoin(STRATEGY_COMPILER, 2, TYPES, 0, ImmutableList.of(), collector);
        var gate = SettableFuture.<Void>create();
        Reader reader = read(source(0, gate, INPUT), join::noMoreProbes, Probe.INNER.factory(join, 1));
        reader.run().assertBlocked(SOURCE);
        var ready = join.localBuildReady();
        try (var build = join.buildFactory(1, ID)) {
            for (int partition = 0; partition < 2; partition++) {
                assertThat(ready.isDone()).isFalse();
                assertThat(join.isLookupEmpty()).isFalse();
                assertThat(filter.isComplete()).isFalse();
                if (partition == partitionWithNull) {
                    publish(build, partition, new Page(createLongsBlock((Long) null)));
                }
                else {
                    publish(build, partition);
                }
            }
        }
        ready.get(10, SECONDS);
        // Equality rejects null keys. Only a physically empty lookup can prune.
        assertThat(filter.isComplete()).isTrue();
        assertThat(filter.getCurrentPredicate().isNone()).isTrue();
        boolean empty = partitionWithNull == -1;
        assertThat(join.isLookupEmpty()).isEqualTo(empty);
        if (!empty) {
            assertThat(gate.set(null)).isTrue();
        }
        reader.assertCount(0, empty ? 0 : 2);
        reader.assertLookup(1, empty ? 0 : 1, empty ? 0 : 1);
        assertThat(gate.isDone()).isEqualTo(!empty);
    }

    @Test
    void testMissingPartitionDoesNotPrune()
            throws Exception
    {
        createTask(true);
        HashJoin join = join(2);
        var gate = SettableFuture.<Void>create();
        Reader reader = read(source(0, gate, INPUT), join::noMoreProbes, Probe.INNER.factory(join, 1));
        reader.run().assertBlocked(SOURCE);
        try (var build = join.buildFactory(1, ID)) {
            publish(build, 0);
        }
        assertThat(join.localBuildReady().isCancelled()).isTrue();
        assertThat(join.isLookupEmpty()).isFalse();
        assertThat(gate.set(null)).isTrue();
        reader.assertCancelled();
    }

    private static HashJoin join(int partitions)
    {
        return hashJoin(STRATEGY_COMPILER, partitions, TYPES, 0, ImmutableList.of());
    }

    private static EndpointFactory<Source> source(int partition, ListenableFuture<Void> gate, Page... pages)
    {
        return V2DriverHarness.source(context -> new Source()
        {
            private final Iterator<Page> input = ImmutableList.copyOf(pages).iterator();

            @Override
            public OptionalInt localPartition()
            {
                return OptionalInt.of(partition);
            }

            @Override
            public void produce(OperatorOutput output)
            {
                while (true) {
                    context.await(gate, SOURCE);
                    if (!input.hasNext()) {
                        return;
                    }
                    Page page = input.next();
                    context.localMemoryContext().setBytes(page.getRetainedSizeInBytes());
                    context.waitForMemory();
                    if (!output.emitPage(page)) {
                        return;
                    }
                }
            }
        });
    }

    private void build(HashJoin join, Page... pages)
            throws Exception
    {
        try (var build = join.buildFactory(1, ID)) {
            publish(build, 0, pages);
        }
    }

    private void publish(EndpointFactory<Sink> build, int partition, Page... pages)
            throws Exception
    {
        var input = source(partition, immediateVoidFuture(), pages);
        var publisher = TestingExchangeDriver.submit(harness.scheduler(), builders.addDriverContext(), input, build, input::close);
        publisher.awaitSuccess();
        assertThat(publisher.driver().getRevocableMemoryUsage()).isZero();
    }

    private Reader read(EndpointFactory<Source> input, Runnable bound, OperatorFactory... probes)
    {
        var count = GlobalAggregationOperator.createOperatorFactory(3, ID, ImmutableList.of(COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(), OptionalInt.empty())), false);
        var operators = ImmutableList.<OperatorFactory>builder().add(probes).add(count).build();
        var result = new CountSink();
        var output = sink(4, _ -> result);
        var run = TestingExchangeDriver.submit(harness.scheduler(), readers.addDriverContext(), input, operators, output, () -> {
            input.close();
            output.close();
            bound.run();
        });
        return new Reader(run, result);
    }

    private record Reader(TestingExchangeDriver run, CountSink result)
    {
        void assertCount(long expected, long sourcePositions)
                throws Exception
        {
            run.awaitSuccess();
            assertThat(run.driver().getRevocableMemoryUsage()).isZero();
            assertThat(result.rows).containsExactly(expected);
            assertThat(result.finishes).isOne();
            assertThat(result.closes).isOne();
            var operators = run.driver().getOperatorStats();
            assertThat(operators.getFirst().getOutputPositions()).isEqualTo(sourcePositions);
            var count = operators.get(operators.size() - 2);
            assertThat(count.getOperatorType()).isEqualTo(GlobalAggregationOperator.class.getSimpleName());
            assertThat(count.getInputPositions()).isEqualTo(expected);
            assertThat(count.getOutputPositions()).isOne();
        }

        void assertLookup(int index, long positions, long probes)
        {
            var info = (JoinOperatorInfo) run.driver().getOperatorStats().get(index).getInfo();
            assertThat(info.getLookupSourcePositions()).hasValue(positions);
            assertThat(info.getTotalProbes()).isEqualTo(probes);
        }

        void assertCancelled()
        {
            assertThatThrownBy(() -> run.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
            assertThat(run.driver().isFullyBlocked()).isFalse();
            assertThat(run.driver().getMemoryUsage()).isZero();
            assertThat(run.driver().getRevocableMemoryUsage()).isZero();
            assertThat(result.rows).isEmpty();
            assertThat(result.finishes).isZero();
            assertThat(result.closes).isOne();
        }
    }

    private static final class CountSink
            implements Sink
    {
        private final List<Long> rows = new ArrayList<>();
        private int finishes;
        private int closes;

        @Override
        public boolean emit(Batch batch)
        {
            assertThat(batch.channelCount()).isOne();
            assertThat(batch.positionCount()).isOne();
            Block block = batch.block(0);
            assertThat(block.isNull(0)).isFalse();
            rows.add(BIGINT.getLong(block, 0));
            return true;
        }

        @Override
        public void finish()
        {
            finishes++;
        }

        @Override
        public void close()
        {
            closes++;
        }
    }
}
