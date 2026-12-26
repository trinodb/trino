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
import io.airlift.stats.TestingGcMonitor;
import io.airlift.units.DataSize;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.trino.FeaturesConfig;
import io.trino.Session;
import io.trino.execution.SplitAssignment;
import io.trino.execution.SqlTaskExecutionFactory;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.TaskState;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.TestingPageSourceProvider;
import io.trino.execution.buffer.BufferState;
import io.trino.execution.buffer.UndecidedOutput;
import io.trino.execution.executor.dedicated.ThreadPerDriverTaskExecutor;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode;
import io.trino.execution.v2.spill.SpillRunDescriptor;
import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.execution.v2.spill.SpillRunHints;
import io.trino.execution.v2.spill.SpillRunReader;
import io.trino.execution.v2.spill.SpillRunWriter;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.execution.v2.spill.TieredSpillConfig;
import io.trino.memory.LocalMemoryManager;
import io.trino.memory.MemoryPool;
import io.trino.memory.NodeMemoryConfig;
import io.trino.memory.NodeMemoryConfig.V2BudgetMode;
import io.trino.memory.QueryContext;
import io.trino.operator.DriverYieldScanner;
import io.trino.operator.PageOrdering;
import io.trino.operator.RetryPolicy;
import io.trino.operator.output.TestPagePartitioner.TestOutputBuffer;
import io.trino.spi.QueryId;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.Type;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.ValuesNode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SystemSessionProperties.SPILL_ENABLED;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.execution.TaskTestUtils.DYNAMIC_FILTER_SOURCE_ID;
import static io.trino.execution.TaskTestUtils.PLAN_FRAGMENT;
import static io.trino.execution.TaskTestUtils.SYMBOL;
import static io.trino.execution.TaskTestUtils.TABLE_SCAN_NODE_ID;
import static io.trino.execution.TaskTestUtils.createTestingPlanner;
import static io.trino.execution.TestingV2Tasks.v2SessionPropertyManager;
import static io.trino.execution.v2.TestingV2LocalExecutionPlanner.createTestingV2Planner;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.DynamicFilters.createDynamicFilterExpression;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPLICATE;
import static io.trino.sql.planner.plan.ExchangeNode.partitionedExchange;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.TopNRankingNode.RankingType.DENSE_RANK;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.tracing.TrinoAttributes.EXECUTION_ENGINE;
import static io.trino.tracing.TrinoAttributes.EXECUTION_FALLBACK;
import static io.trino.util.EmbedVersion.testingVersionEmbedder;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

final class TestV2TaskPlanning
{
    private static final PlanNodeId BUILD_SOURCE = new PlanNodeId("remote");

    private enum Outcome
    {
        DISABLED,
        LATE_DECLINE,
        UNDECIDED_DECLINE,
        BIND_FAILURE,
        BROADCAST_PROBE_FAILURE,
        PROBE_LAYOUT_MISMATCH;

        boolean hasRemoteBuild()
        {
            return this == BROADCAST_PROBE_FAILURE || this == PROBE_LAYOUT_MISMATCH;
        }
    }

    @ParameterizedTest
    @EnumSource(Outcome.class)
    void testTaskSelection(Outcome outcome)
            throws Exception
    {
        var session = testSessionBuilder(v2SessionPropertyManager())
                .setSystemProperty(V2_EXECUTION_ENABLED, String.valueOf(outcome != Outcome.DISABLED))
                .build();
        var fragment = fragment(session, outcome);
        boolean bindingFailure = outcome == Outcome.BIND_FAILURE || outcome.hasRemoteBuild();
        var providers = new AtomicInteger();
        var failure = new IllegalStateException("V2 binding failed");
        var planner = createTestingV2Planner(memory -> {
            providers.incrementAndGet();
            memory.setBytes(1024);
            if (outcome == Outcome.BROADCAST_PROBE_FAILURE) {
                throw failure;
            }
            return new TestingPageSourceProvider();
        }, new OrderingCompiler(PLANNER_CONTEXT.getTypeOperators())
        {
            @Override
            public PageOrdering compilePageOrdering(List<Type> sortTypes, List<Integer> sortChannels, List<SortOrder> sortOrders)
            {
                throw failure;
            }
        });

        var taskExecutor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), FairScheduler.newInstance(1), 1, Integer.MAX_VALUE, 1);
        taskExecutor.start();
        var exporter = InMemorySpanExporter.create();
        try (var executor = newSingleThreadScheduledExecutor();
                var tracing = SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(exporter)).build()) {
            var state = new TaskStateMachine(new TaskId(new StageId(session.getQueryId(), 0), 0, 0), executor);
            var limit = DataSize.of(1, MEGABYTE);
            var pool = new MemoryPool(limit);
            var query = new QueryContext(session.getQueryId(), limit, pool, new TestingGcMonitor(), executor, DriverYieldScanner.NOOP, executor, limit, new SpillSpaceTracker(limit));
            var v2TaskBound = new AtomicInteger();
            var factory = new SqlTaskExecutionFactory(executor, taskExecutor, createTestingPlanner(), Optional.of(planner), noopTracer(), new TaskManagerConfig(), false, V2BudgetMode.FIXED, v2TaskBound::incrementAndGet);
            var span = tracing.get("test").spanBuilder("task").startSpan();
            try {
                if (bindingFailure) {
                    var thrown = catchThrowableOfType(IllegalStateException.class, () -> factory.create(session, span, query, state, new TestOutputBuffer(), fragment, ImmutableMap.of(), () -> {}));
                    if (outcome == Outcome.PROBE_LAYOUT_MISMATCH) {
                        assertThat(thrown).hasMessage("Unexpected probe layout for join filter at %s", fragment.getRoot().getId());
                    }
                    else {
                        assertThat(thrown).isSameAs(failure);
                    }
                    assertThat(state.getState()).isEqualTo(TaskState.FAILING);
                    assertThat(state.getFailureCauses()).containsExactly(thrown);
                    assertThat(providers).hasValue(1);
                    if (outcome.hasRemoteBuild()) {
                        var task = query.getTaskContextByTaskId(state.getTaskId());
                        if (outcome == Outcome.BROADCAST_PROBE_FAILURE) {
                            // The probe binds before the build, so a probe failure never binds the remote build.
                            assertThat(task.getAbandonedRemoteSources()).isEmpty();
                        }
                        else {
                            // The remote build was bound before the join rejected the probe layout.
                            assertThat(task.getAbandonedRemoteSources()).containsExactly(BUILD_SOURCE);
                        }
                        assertThat(task.getLocalDynamicFiltersCollector().getRegisteredDynamicFilterIds()).containsExactly(DYNAMIC_FILTER_SOURCE_ID);
                        assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEmpty();
                        var memory = task.aggregateUserMemoryContext();
                        assertThat(memory.getBytes()).isZero();
                        // A failed binding must not close the enclosing task context.
                        var sibling = memory.newLocalMemoryContext("sibling");
                        sibling.setBytes(1);
                        assertThat(pool.getReservedBytes()).isOne();
                        sibling.close();
                    }
                }
                else if (outcome == Outcome.UNDECIDED_DECLINE) {
                    // The stock engine cannot wait for the output type, so the task must not run on it
                    var buffer = new TestOutputBuffer()
                    {
                        @Override
                        public Optional<UndecidedOutput> getUndecidedOutput()
                        {
                            return Optional.of(new UndecidedOutput(limit, () -> {}));
                        }
                    };
                    assertThatThrownBy(() -> factory.create(session, span, query, state, buffer, fragment, ImmutableMap.of(), () -> {}))
                            .isInstanceOf(TrinoException.class)
                            .hasMessage("Task with an undecided output requires V2 execution: Unsupported TopNRankingNode at last");
                    assertThat(state.getState()).isEqualTo(TaskState.FAILING);
                    assertThat(providers).hasValue(0);
                }
                else {
                    factory.create(session, span, query, state, new TestOutputBuffer(), fragment, ImmutableMap.of(), () -> {});
                    assertThat(providers).hasValue(0);
                    state.cancel();
                    assertThat(state.getStateChange(TaskState.CANCELING).get(10, SECONDS)).isEqualTo(TaskState.CANCELED);
                }
                assertThat(pool.getReservedBytes()).isZero();
            }
            finally {
                span.end();
            }

            var attributes = getOnlyElement(exporter.getFinishedSpanItems()).getAttributes();
            String engine = outcome == Outcome.UNDECIDED_DECLINE ? null : bindingFailure ? "v2" : "stock";
            assertThat(attributes.get(EXECUTION_ENGINE)).isEqualTo(engine);
            assertThat(v2TaskBound).hasValue(bindingFailure ? 1 : 0);
            if (outcome == Outcome.LATE_DECLINE || outcome == Outcome.UNDECIDED_DECLINE) {
                assertThat(attributes.get(EXECUTION_FALLBACK)).isEqualTo("Unsupported TopNRankingNode at last");
            }
            else {
                assertThat(attributes.get(EXECUTION_FALLBACK)).isNull();
            }
        }
        finally {
            taskExecutor.stop();
        }
    }

    @ParameterizedTest
    @CsvSource({
            "false, false, true,  default, NONE",
            "true,  false, true,  default, FAIL_AT_BUDGET",
            "true,  true,  true,  default, SPILL_AT_BUDGET",
            "true,  true,  false, default, FAIL_AT_BUDGET",
            "true,  true,  true,  zero,    FAIL_AT_BUDGET",
    })
    void testV2BudgetModeSelection(
            boolean v2Enabled,
            boolean spillEnabled,
            boolean spillPathsConfigured,
            String headroomSetting,
            String expectedMode)
            throws Exception
    {
        var taskExecutor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), FairScheduler.newInstance(1), 1, Integer.MAX_VALUE, 1);
        taskExecutor.start();
        try (var executor = newSingleThreadScheduledExecutor()) {
            var v2Planner = createTestingV2Planner(_ -> new TestingPageSourceProvider(), new OrderingCompiler(PLANNER_CONTEXT.getTypeOperators()));
            var limit = DataSize.of(10, MEGABYTE);
            var nodeMemoryConfig = new NodeMemoryConfig()
                    .setHeapHeadroom("20MB")
                    .setMaxQueryMemoryPerNode("40MB");
            if (headroomSetting.equals("zero")) {
                nodeMemoryConfig.setMaintenanceHeadroom(DataSize.ofBytes(0));
            }
            var featuresConfig = new FeaturesConfig();
            if (spillPathsConfigured) {
                featuresConfig.setSpillerSpillPaths(ImmutableList.of("/tmp/spill"));
            }
            var memoryManager = new LocalMemoryManager(nodeMemoryConfig, new TaskManagerConfig().setV2ExecutionEnabled(true), featuresConfig, new TieredSpillConfig(), DataSize.of(100, MEGABYTE).toBytes());

            Session session = testSessionBuilder(v2SessionPropertyManager())
                    .setQueryId(new QueryId("q_" + v2Enabled + "_" + spillEnabled + "_" + spillPathsConfigured + "_" + headroomSetting))
                    .setSystemProperty(V2_EXECUTION_ENABLED, String.valueOf(v2Enabled))
                    .setSystemProperty(SPILL_ENABLED, String.valueOf(spillEnabled))
                    .build();
            var query = new QueryContext(
                    session.getQueryId(),
                    limit,
                    memoryManager.getMemoryPool(),
                    new TestingGcMonitor(),
                    executor,
                    DriverYieldScanner.NOOP,
                    executor,
                    limit,
                    new SpillSpaceTracker(limit),
                    memoryManager.getMaintenanceHeadroom());
            var v2TaskBound = new AtomicInteger();
            var budgetPublishedAtBind = new AtomicBoolean();
            var factory = new SqlTaskExecutionFactory(executor, taskExecutor, createTestingPlanner(), Optional.of(v2Planner), noopTracer(), new TaskManagerConfig(), spillPathsConfigured, V2BudgetMode.FIXED, () -> {
                budgetPublishedAtBind.set(query.getDynamicQueryBudget().isPresent());
                v2TaskBound.incrementAndGet();
            });
            var state = new TaskStateMachine(new TaskId(new StageId(session.getQueryId(), 0), 0, 0), executor);
            factory.create(session, noopTracer().spanBuilder("task").startSpan(), query, state, new TestOutputBuffer(), PLAN_FRAGMENT, ImmutableMap.of(), () -> {});

            assertThat(v2TaskBound).hasValue(v2Enabled ? 1 : 0);
            assertThat(budgetPublishedAtBind.get()).isEqualTo(v2Enabled);
            if (expectedMode.equals("NONE")) {
                assertThat(query.getDynamicQueryBudget()).isEmpty();
            }
            else {
                assertThat(query.getDynamicQueryBudget().orElseThrow().mode()).isEqualTo(BudgetMode.valueOf(expectedMode));
            }

            state.cancel();
            assertThat(state.getStateChange(TaskState.CANCELING).get(10, SECONDS)).isEqualTo(TaskState.CANCELED);
        }
        finally {
            taskExecutor.stop();
        }
    }

    @ParameterizedTest
    @EnumSource(names = {"FINISHED", "FAILED", "CANCELED"})
    void testEndedTaskDeletesItsSpillRuns(TaskState end)
            throws Exception
    {
        var deleted = new CopyOnWriteArrayList<TaskId>();
        var spillStorage = new SpillStorage()
        {
            @Override
            public long writerSerdeBufferBytes(long pageBytes)
            {
                return 0;
            }

            @Override
            public long readerSerdeBufferBytes(long pageBytes)
            {
                return 0;
            }

            @Override
            public SpillRunWriter createRun(List<Type> types, long bufferBytes, SpillRunHints hints, ExecutionContext context)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public SpillRunReader openRun(SpillRunHandle handle, List<Type> types, long bufferBytes, ExecutionContext context)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public SpillRunReader openRunRange(SpillRunHandle handle, List<Type> types, long offset, long length, long bufferBytes, ExecutionContext context)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public void deleteRun(SpillRunHandle handle)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public void deleteTaskRuns(TaskId taskId)
            {
                deleted.add(taskId);
            }

            @Override
            public boolean isRemote(SpillRunHandle handle)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public int maxRemoteMergeFanIn()
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public List<SpillRunDescriptor> publishRuns(List<SpillRunHandle> handles, ExecutionContext context)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public SpillRunHandle attachRun(SpillRunDescriptor descriptor, List<Type> types, TaskId taskId, AttachMode mode)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public void deleteQueryRuns(QueryId queryId, Collection<String> publishedRemoteKeys)
            {
                throw new UnsupportedOperationException();
            }
        };
        var taskExecutor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), FairScheduler.newInstance(1), 1, Integer.MAX_VALUE, 1);
        taskExecutor.start();
        try (var executor = newSingleThreadScheduledExecutor()) {
            Session session = testSessionBuilder(v2SessionPropertyManager())
                    .setSystemProperty(V2_EXECUTION_ENABLED, "true")
                    .setSystemProperty(SPILL_ENABLED, "true")
                    .build();
            var limit = DataSize.of(10, MEGABYTE);
            var nodeMemoryConfig = new NodeMemoryConfig()
                    .setHeapHeadroom("20MB")
                    .setMaxQueryMemoryPerNode("40MB");
            var memoryManager = new LocalMemoryManager(
                    nodeMemoryConfig,
                    new TaskManagerConfig().setV2ExecutionEnabled(true),
                    new FeaturesConfig().setSpillerSpillPaths(ImmutableList.of("/tmp/spill")),
                    new TieredSpillConfig(),
                    DataSize.of(100, MEGABYTE).toBytes());
            var query = new QueryContext(
                    session.getQueryId(),
                    limit,
                    memoryManager.getMemoryPool(),
                    new TestingGcMonitor(),
                    executor,
                    DriverYieldScanner.NOOP,
                    executor,
                    limit,
                    new SpillSpaceTracker(limit),
                    memoryManager.getMaintenanceHeadroom());
            var planner = createTestingV2Planner(_ -> new TestingPageSourceProvider(), new OrderingCompiler(PLANNER_CONTEXT.getTypeOperators()), new TaskManagerConfig(), Optional.of(spillStorage));
            var factory = new SqlTaskExecutionFactory(executor, taskExecutor, createTestingPlanner(), Optional.of(planner), noopTracer(), new TaskManagerConfig(), true, V2BudgetMode.FIXED, () -> {});
            var state = new TaskStateMachine(new TaskId(new StageId(session.getQueryId(), 0), 0, 0), executor);
            var outputBuffer = new TestOutputBuffer()
            {
                @Override
                public BufferState getState()
                {
                    return BufferState.FINISHED;
                }
            };
            var execution = factory.create(session, noopTracer().spanBuilder("task").startSpan(), query, state, outputBuffer, PLAN_FRAGMENT, ImmutableMap.of(), () -> {});
            assertThat(query.getDynamicQueryBudget().orElseThrow().mode()).isEqualTo(BudgetMode.SPILL_AT_BUDGET);
            assertThat(deleted).isEmpty();

            switch (end) {
                case FINISHED -> execution.addSplitAssignments(ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, ImmutableSet.of(), true)));
                case FAILED -> state.failed(new IllegalStateException("task failed"));
                default -> state.cancel();
            }
            assertEventually(() -> assertThat(deleted).containsExactly(state.getTaskId()));
            assertThat(state.getState()).isEqualTo(end);
        }
        finally {
            taskExecutor.stop();
        }
    }

    private static PlanFragment fragment(Session session, Outcome outcome)
    {
        if (outcome.hasRemoteBuild()) {
            var key = new Symbol(BIGINT, "key");
            var remote = new RemoteSourceNode(BUILD_SOURCE, new PlanFragmentId("build"), ImmutableList.of(key), Optional.empty(), REPLICATE, RetryPolicy.NONE);
            var build = partitionedExchange(new PlanNodeId("hash"), LOCAL, remote, ImmutableList.of(key));
            var filter = createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), DYNAMIC_FILTER_SOURCE_ID, BIGINT, SYMBOL.toSymbolReference());
            PlanNode probe = new FilterNode(new PlanNodeId("probe"), PLAN_FRAGMENT.getRoot(), filter);
            Optional<Expression> residual = Optional.empty();
            if (outcome == Outcome.PROBE_LAYOUT_MISMATCH) {
                // Simulate a binding whose probe layout omits a filter symbol claimed by getOutputSymbols().
                // The filtered scan keeps the scan's layout.
                var hidden = new Symbol(BIGINT, "hidden");
                probe = new FilterNode(new PlanNodeId("probe"), PLAN_FRAGMENT.getRoot(), filter)
                {
                    @Override
                    public List<Symbol> getOutputSymbols()
                    {
                        return ImmutableList.of(SYMBOL, hidden);
                    }
                };
                residual = Optional.of(comparison(LESS_THAN, hidden.toSymbolReference(), key.toSymbolReference()));
            }
            var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
            return PLAN_FRAGMENT.withRoot(builder.join(
                    INNER,
                    probe,
                    build,
                    ImmutableList.of(new EquiJoinClause(SYMBOL, key)),
                    ImmutableList.of(SYMBOL),
                    ImmutableList.of(),
                    residual,
                    ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, key)));
        }

        // DISABLED and BIND_FAILURE use the same fragment, which stock can run.
        // The first input acquires connector memory and compiles a TopN. The last input
        // can still decline the entire fragment before either action is allowed.
        var ordering = new OrderingScheme(ImmutableList.of(SYMBOL), ImmutableMap.of(SYMBOL, ASC_NULLS_LAST));
        var first = new TopNNode(new PlanNodeId("first"), PLAN_FRAGMENT.getRoot(), 3, ordering, TopNNode.Step.PARTIAL);
        var values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(SYMBOL));
        var last = outcome == Outcome.LATE_DECLINE || outcome == Outcome.UNDECIDED_DECLINE
                ? new TopNRankingNode(new PlanNodeId("last"), values, new DataOrganizationSpecification(ImmutableList.of(), Optional.of(ordering)), DENSE_RANK, new Symbol(BIGINT, "rank"), 3, true)
                : values;
        return PLAN_FRAGMENT.withRoot(partitionedExchange(
                new PlanNodeId("exchange"),
                LOCAL,
                ImmutableList.of(first, last),
                ImmutableList.of(first.getOutputSymbols(), last.getOutputSymbols()),
                ImmutableList.of(SYMBOL),
                ImmutableList.of(SYMBOL)));
    }
}
