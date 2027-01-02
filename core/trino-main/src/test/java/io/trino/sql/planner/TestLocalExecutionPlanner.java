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
package io.trino.sql.planner;

import com.google.common.base.Joiner;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.connector.CatalogHandle;
import io.trino.execution.QueryInfo;
import io.trino.execution.SplitAssignment;
import io.trino.memory.MemoryPool;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.Driver;
import io.trino.operator.DriverFactory;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.HashAggregationOperator;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.OperatorStats;
import io.trino.operator.PagesIndex;
import io.trino.operator.RetryPolicy;
import io.trino.operator.RuntimeConstraintRequest;
import io.trino.operator.TaskContext;
import io.trino.operator.WindowFunctionDefinition;
import io.trino.operator.output.TestPagePartitioner.TestOutputBuffer;
import io.trino.operator.window.FrameInfo;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.spi.connector.ConnectorPageSourceProvider;
import io.trino.spi.function.FunctionId;
import io.trino.spi.function.Signature;
import io.trino.spi.predicate.Domain;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.LocalExecutionPlanner.LocalExecutionPlan;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.FrameBoundType;
import io.trino.sql.planner.plan.FrameExclusion;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.sql.planner.plan.WindowNode.Frame;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.RemoteRequest;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.Source;
import io.trino.testing.NullOutputOperator.NullOutputFactory;
import io.trino.testing.QueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.testing.StandaloneQueryRunner;
import io.trino.type.BlockTypeOperators;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.ENABLE_BLOOM_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.RETRY_POLICY;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.execution.TaskTestUtils.createTestingPlanner;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.StandardErrorCode.QUERY_EXCEEDED_COMPILER_LIMIT;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.DynamicFilters.createDynamicFilterExpression;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.planner.LocalExecutionPlanner.createWindowFunctionDefinition;
import static io.trino.sql.planner.LocalExecutionPlanner.shouldUseAnyValueWindowFunction;
import static io.trino.sql.planner.LocalExecutionPlanner.shouldUseMinMaxWindowFunction;
import static io.trino.sql.planner.SchedulingOrderVisitor.scheduleOrder;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPLICATE;
import static io.trino.sql.planner.plan.FrameBoundType.CURRENT_ROW;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_FOLLOWING;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_PRECEDING;
import static io.trino.sql.planner.plan.FrameExclusion.NO_OTHERS;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.WindowFrameType.ROWS;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.util.Collections.nCopies;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestLocalExecutionPlanner
{
    private static final Session BLOOM_SESSION = Session.builder(TEST_SESSION)
            .setSystemProperty(ENABLE_BLOOM_DYNAMIC_FILTERING, "true")
            .build();

    private static final DynamicFilterId DYNAMIC_FILTER_ID = new DynamicFilterId("filter");

    private QueryRunner runner;

    @BeforeAll
    public void setUp()
    {
        runner = new StandaloneQueryRunner(TEST_SESSION);
        runner.installPlugin(new TpchPlugin());
        runner.createCatalog("tpch", "tpch", ImmutableMap.of());
        runner.createCatalog("tpch_small_pages", "tpch", ImmutableMap.of(
                "tpch.splits-per-node", "1",
                "tpch.max-rows-per-page", "100"));
    }

    @AfterAll
    public void cleanup()
    {
        runner.close();
        runner = null;
    }

    @Test
    public void testShouldUseMinMaxWindowFunction()
    {
        // query results rarely show a wrong choice, as the aggregation returns the same values, only slower
        TestingFunctionResolution functionResolution = new TestingFunctionResolution();
        ResolvedFunction min = functionResolution.resolveFunction("min", fromTypes(BIGINT));
        ResolvedFunction max = functionResolution.resolveFunction("max", fromTypes(BIGINT));
        Frame sliding = frameToPartitionEnd(CURRENT_ROW, NO_OTHERS);

        assertThat(shouldUseMinMaxWindowFunction(windowFunction(min, sliding))).isTrue();
        assertThat(shouldUseMinMaxWindowFunction(windowFunction(max, sliding))).isTrue();

        // when the frame start does not move, the aggregation is only slower if rows are excluded
        assertThat(shouldUseMinMaxWindowFunction(windowFunction(min, frameToPartitionEnd(UNBOUNDED_PRECEDING, NO_OTHERS)))).isFalse();
        assertThat(shouldUseMinMaxWindowFunction(windowFunction(min, frameToPartitionEnd(UNBOUNDED_PRECEDING, FrameExclusion.CURRENT_ROW)))).isTrue();

        assertPlainBuiltinWindowGuards(LocalExecutionPlanner::shouldUseMinMaxWindowFunction, min, "min", sliding);
    }

    @Test
    public void testShouldUseAnyValueWindowFunction()
    {
        TestingFunctionResolution functionResolution = new TestingFunctionResolution();
        ResolvedFunction anyValue = functionResolution.resolveFunction("any_value", fromTypes(BIGINT));
        ResolvedFunction arbitrary = functionResolution.resolveFunction("arbitrary", fromTypes(BIGINT));
        Frame sliding = frameToPartitionEnd(CURRENT_ROW, NO_OTHERS);

        assertThat(shouldUseAnyValueWindowFunction(windowFunction(anyValue, sliding))).isTrue();
        assertThat(shouldUseAnyValueWindowFunction(windowFunction(arbitrary, sliding))).isTrue();
        // when the frame start does not move and no rows are excluded, AggregateWindowFunction repeats shared-frame results faster
        assertThat(shouldUseAnyValueWindowFunction(windowFunction(anyValue, frameToPartitionEnd(UNBOUNDED_PRECEDING, NO_OTHERS)))).isFalse();
        assertThat(shouldUseAnyValueWindowFunction(windowFunction(anyValue, frameToPartitionEnd(UNBOUNDED_PRECEDING, FrameExclusion.CURRENT_ROW)))).isTrue();

        assertPlainBuiltinWindowGuards(LocalExecutionPlanner::shouldUseAnyValueWindowFunction, anyValue, "any_value", sliding);

        // Verify createWindowFunctionDefinition actually binds eligible any_value calls to FirstValueFunction
        Symbol valueSymbol = new Symbol(BIGINT, "value");
        WindowNode.Function plannedCall = new WindowNode.Function(
                anyValue,
                ImmutableList.of(valueSymbol.toSymbolReference()),
                Optional.empty(),
                sliding,
                false,
                false);
        FrameInfo slidingFrameInfo = new FrameInfo(
                ROWS,
                CURRENT_ROW,
                Optional.empty(),
                Optional.empty(),
                UNBOUNDED_FOLLOWING,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                NO_OTHERS);
        TypeOperators typeOperators = new TypeOperators();
        WindowFunctionDefinition definition = createWindowFunctionDefinition(
                plannedCall,
                Optional.of(slidingFrameInfo),
                ImmutableMap.of(valueSymbol, 0),
                ImmutableList.of(BIGINT),
                functionResolution.getPlannerContext(),
                TEST_SESSION,
                new BlockTypeOperators(typeOperators),
                new FlatHashStrategyCompiler(typeOperators, new NullSafeHashCompiler(typeOperators)),
                new PagesIndex.TestingFactory(false),
                _ -> {
                    throw new AssertionError("Expected FirstValueFunction instead of AggregationWindowFunctionSupplier");
                });
        assertThat(definition.createWindowFunction()).isNotNull();
    }

    private static void assertPlainBuiltinWindowGuards(
            Predicate<WindowNode.Function> predicate,
            ResolvedFunction function,
            String functionName,
            Frame frame)
    {
        Symbol symbol = new Symbol(BIGINT, "symbol");
        OrderingScheme orderingScheme = new OrderingScheme(ImmutableList.of(symbol), ImmutableMap.of(symbol, ASC_NULLS_LAST));
        assertThat(predicate.test(new WindowNode.Function(function, ImmutableList.of(), Optional.empty(), frame, false, true))).isFalse();
        assertThat(predicate.test(new WindowNode.Function(function, ImmutableList.of(), Optional.of(orderingScheme), frame, false, false))).isFalse();

        // plugins can add overloads to the system catalog, and a function in another catalog can have the same id
        FunctionId overloadId = FunctionId.toFunctionId(functionName, Signature.builder()
                .returnType(BIGINT)
                .argumentType(BIGINT)
                .build());
        assertThat(predicate.test(windowFunction(withIdentity(function, function.catalogHandle(), overloadId), frame))).isFalse();
        assertThat(predicate.test(windowFunction(withIdentity(function, TEST_CATALOG_HANDLE, function.functionId()), frame))).isFalse();
    }

    private static Frame frameToPartitionEnd(FrameBoundType startType, FrameExclusion exclusion)
    {
        return new Frame(ROWS, startType, Optional.empty(), Optional.empty(), UNBOUNDED_FOLLOWING, Optional.empty(), Optional.empty(), exclusion);
    }

    private static WindowNode.Function windowFunction(ResolvedFunction function, Frame frame)
    {
        return new WindowNode.Function(function, ImmutableList.of(), Optional.empty(), frame, false, false);
    }

    private static ResolvedFunction withIdentity(ResolvedFunction function, CatalogHandle catalogHandle, FunctionId functionId)
    {
        return new ResolvedFunction(
                function.signature(),
                catalogHandle,
                functionId,
                function.functionKind(),
                function.deterministic(),
                function.neverFails(),
                function.functionNullability(),
                function.typeDependencies(),
                function.functionDependencies());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testScanMemoryReleasedOnPlanningFailure(boolean failOnSecondProvider)
    {
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        Symbol probeKey = builder.symbol("probe", BIGINT);
        Symbol buildKey = builder.symbol("build", BIGINT);
        TableScanNode probe = builder.tableScan(ImmutableList.of(probeKey), false);
        TableScanNode build = builder.tableScan(ImmutableList.of(buildKey), false);
        JoinNode join = builder.join(INNER, PARTITIONED, builder.filter(TRUE, probe), build, new JoinNode.EquiJoinClause(probeKey, buildKey));

        try (ScheduledExecutorService executor = newSingleThreadScheduledExecutor()) {
            TaskContext taskContext = createTaskContext(executor, executor, TEST_SESSION);
            MemoryPool memoryPool = taskContext.getQueryContext().getMemoryPool();
            var providerFailure = new IllegalStateException("provider creation failed");
            var outputFailure = new IllegalStateException("output planning failed");
            var providers = new AtomicInteger();
            LocalExecutionPlanner planner = createTestingPlanner(memoryContext -> {
                memoryContext.setBytes(1024);
                if (providers.incrementAndGet() == 2) {
                    assertThat(memoryPool.getReservedBytes()).isEqualTo(2048);
                    if (failOnSecondProvider) {
                        throw providerFailure;
                    }
                }
                return new ConnectorPageSourceProvider() {};
            });

            assertThatThrownBy(() -> planner.plan(taskContext, join, join.getOutputSymbols(), scheduleOrder(join), (_, _, _, _, _) -> {
                throw outputFailure;
            })).isSameAs(failOnSecondProvider ? providerFailure : outputFailure);
            assertThat(providers.get()).isEqualTo(2);
            assertThat(memoryPool.getReservedBytes()).isZero();
        }
    }

    @Test
    public void testRuntimeConstraintsWiredOnlyWithBloomFilters()
    {
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        Symbol probeKey = builder.symbol("probe", BIGINT);
        Symbol buildKey = builder.symbol("build", BIGINT);
        JoinNode join = builder.join(INNER, PARTITIONED, builder.tableScan(ImmutableList.of(probeKey), false), builder.tableScan(ImmutableList.of(buildKey), false), new JoinNode.EquiJoinClause(probeKey, buildKey));
        Session dynamicFilteringDisabledSession = Session.builder(BLOOM_SESSION)
                .setSystemProperty(ENABLE_DYNAMIC_FILTERING, "false")
                .build();
        Session queryRetrySession = Session.builder(BLOOM_SESSION)
                .setSystemProperty(RETRY_POLICY, "QUERY")
                .build();
        Session taskRetrySession = Session.builder(BLOOM_SESSION)
                .setSystemProperty(RETRY_POLICY, "TASK")
                .build();

        try (ScheduledExecutorService executor = newSingleThreadScheduledExecutor()) {
            // without Bloom filters or dynamic filtering, or with retries, no operator is wired and the task holds no
            // runtime constraint state
            for (Session session : ImmutableList.of(TEST_SESSION, dynamicFilteringDisabledSession, queryRetrySession, taskRetrySession)) {
                TaskContext taskContext = createTaskContext(executor, executor, session);
                createTestingPlanner().plan(taskContext, join, join.getOutputSymbols(), scheduleOrder(join), new NullOutputFactory());
                assertThat(taskContext.getRuntimeConstraintManagerIfCreated()).isEmpty();
            }

            // with them, the output is wired while the task is planned, and rejects a request that none of its operators consumes
            TaskContext taskContext = createTaskContext(executor, executor, BLOOM_SESSION);
            createTestingPlanner().plan(taskContext, join, join.getOutputSymbols(), scheduleOrder(join), new NullOutputFactory());
            RuntimeConstraintRequest request = RuntimeConstraintRequest.bloomFilter(join.getId(), ImmutableList.of(0));
            taskContext.addRuntimeConstraintWiringRequests(ImmutableList.of(request));
            assertThat(taskContext.getRuntimeConstraintWiringReport().rejectedOutputRequests()).containsExactly(request);
        }
    }

    @Test
    public void testRuntimeConstraintRequestReachesProducingFragments()
    {
        // the probe side of a partitioned join gathers two remote sources: one through a projection that moves the key, and
        // one, which reads two fragments, through a local exchange input that reorders its columns
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        PlanFragmentId projectedFragment = new PlanFragmentId("1");
        List<PlanFragmentId> reorderedFragments = ImmutableList.of(new PlanFragmentId("2"), new PlanFragmentId("3"));
        Symbol firstValue = builder.symbol("first_value", BIGINT);
        Symbol firstKey = builder.symbol("first_key", BIGINT);
        Symbol projectedKey = builder.symbol("projected_key", BIGINT);
        Symbol projectedValue = builder.symbol("projected_value", BIGINT);
        Symbol secondValue = builder.symbol("second_value", BIGINT);
        Symbol secondOther = builder.symbol("second_other", BIGINT);
        Symbol secondKey = builder.symbol("second_key", BIGINT);
        Symbol probeKey = builder.symbol("probe_key", BIGINT);
        Symbol probeValue = builder.symbol("probe_value", BIGINT);
        Symbol buildKey = builder.symbol("build_key", BIGINT);
        PlanNode projection = builder.project(
                Assignments.of(projectedKey, firstKey.toSymbolReference(), projectedValue, firstValue.toSymbolReference()),
                builder.remoteSource(ImmutableList.of(projectedFragment), ImmutableList.of(firstValue, firstKey), Optional.empty(), REPARTITION, RetryPolicy.NONE));
        PlanNode reordered = builder.remoteSource(reorderedFragments, ImmutableList.of(secondValue, secondOther, secondKey), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        PlanNode probe = builder.exchange(exchange -> exchange
                .scope(LOCAL)
                .type(GATHER)
                .singleDistributionPartitioningScheme(probeKey, probeValue)
                .addSource(projection)
                .addInputsSet(projectedKey, projectedValue)
                .addSource(reordered)
                .addInputsSet(secondKey, secondValue));
        PlanNode build = builder.remoteSource(ImmutableList.of(new PlanFragmentId("4")), ImmutableList.of(buildKey), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        JoinNode join = builder.join(INNER, PARTITIONED, probe, build, new JoinNode.EquiJoinClause(probeKey, buildKey));
        try (ScheduledExecutorService executor = newSingleThreadScheduledExecutor()) {
            TaskContext taskContext = createTaskContext(executor, executor, BLOOM_SESSION);
            createTestingPlanner().plan(
                    taskContext,
                    join,
                    OptionalInt.of(4),
                    new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), join.getOutputSymbols()),
                    OptionalInt.empty(),
                    false,
                    scheduleOrder(join),
                    new TestOutputBuffer());

            RuntimeConstraintWiringReport report = taskContext.getRuntimeConstraintWiringReport();
            // the join's request on its probe key reaches the fragments of each remote source, on the channel of the key there
            assertThat(report.remoteRequests()).containsExactlyInAnyOrder(
                    new RemoteRequest(ImmutableList.of(projectedFragment), RuntimeConstraintRequest.bloomFilter(join.getId(), ImmutableList.of(1))),
                    new RemoteRequest(reorderedFragments, RuntimeConstraintRequest.bloomFilter(join.getId(), ImmutableList.of(2))));
            // the request leaves the task, so the build, whose pipeline is wired before the probe's, registers its filter
            assertThat(report.sources()).extracting(Source::sourceId).containsExactly(join.getId());
        }
    }

    @Test
    public void testReplicatedJoinReportsDynamicFilterWhenProbeFinishesFirst()
    {
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        Symbol probeKey = builder.symbol("probe", BIGINT);
        PlanNode probe = builder.filter(
                createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), DYNAMIC_FILTER_ID, BIGINT, probeKey.toSymbolReference()),
                builder.tableScan(ImmutableList.of(probeKey), false));

        // the probe of this task consumes the filter, has no rows and finishes before the build input arrives, so the build stops early
        ProbeFinishedFirst result = finishProbeOfReplicatedJoinFirst(builder, probe, probeKey);
        assertThat(result.buildFinished()).isTrue();
        // the build values are unknown, so the filter must not prune any rows
        assertThat(result.dynamicFilterDomains()).containsExactly(entry(DYNAMIC_FILTER_ID, Domain.all(BIGINT)));
    }

    @Test
    public void testReplicatedJoinKeepsBuildForRemoteProbe()
    {
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        Symbol probeKey = builder.symbol("probe", BIGINT);
        RemoteSourceNode probe = builder.remoteSource(ImmutableList.of(new PlanFragmentId("probe")), ImmutableList.of(probeKey), Optional.empty(), REPARTITION, RetryPolicy.NONE);

        // other tasks still read probe rows from the stage that the filter prunes, so this task keeps its build to report the filter
        ProbeFinishedFirst result = finishProbeOfReplicatedJoinFirst(builder, probe, probeKey);
        assertThat(result.buildFinished()).isFalse();
        assertThat(result.dynamicFilterDomains()).isEmpty();

        // a table scan that does not consume the filter leaves it pruning only scans in other stages, so this task also keeps its build
        TableScanNode scan = builder.tableScan(ImmutableList.of(probeKey), false);
        result = finishProbeOfReplicatedJoinFirst(builder, scan, probeKey);
        assertThat(result.buildFinished()).isFalse();
        assertThat(result.dynamicFilterDomains()).isEmpty();
    }

    /**
     * Plans a replicated join with a dynamic filter as the first task of its stage, the only one that reports a replicated
     * filter to the coordinator, and finishes its probe with no rows before the build input arrives.
     */
    private static ProbeFinishedFirst finishProbeOfReplicatedJoinFirst(PlanBuilder builder, PlanNode probe, Symbol probeKey)
    {
        PlanNodeId probeSourceId = searchFrom(probe).where(node -> node.getSources().isEmpty()).findOnlyElement().getId();
        Symbol buildKey = builder.symbol("build", BIGINT);
        RemoteSourceNode build = builder.remoteSource(ImmutableList.of(new PlanFragmentId("build")), ImmutableList.of(buildKey), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        JoinNode join = builder.join(
                INNER,
                probe,
                build,
                ImmutableList.of(new JoinNode.EquiJoinClause(probeKey, buildKey)),
                ImmutableList.of(probeKey),
                ImmutableList.of(),
                Optional.empty(),
                Optional.of(REPLICATED),
                ImmutableMap.of(DYNAMIC_FILTER_ID, buildKey));
        // one build driver, so the remote source pipeline feeds the build directly
        Session session = Session.builder(TEST_SESSION)
                .setSystemProperty(TASK_CONCURRENCY, "1")
                .build();

        try (ScheduledExecutorService executor = newSingleThreadScheduledExecutor()) {
            TaskContext taskContext = createTaskContext(executor, executor, session);
            LocalExecutionPlan plan = createTestingPlanner().plan(taskContext, join, join.getOutputSymbols(), scheduleOrder(join), new NullOutputFactory());
            try (Driver probeDriver = createDriver(taskContext, plan, probeSourceId);
                    Driver buildDriver = createDriver(taskContext, plan, build.getId())) {
                probeDriver.updateSplitAssignment(new SplitAssignment(probeSourceId, ImmutableSet.of(), true));
                probeDriver.processUntilBlocked();
                assertThat(probeDriver.isFinished()).isTrue();
                buildDriver.processUntilBlocked();
                return new ProbeFinishedFirst(buildDriver.isFinished(), taskContext.getCurrentDynamicFilterDomains().getDynamicFilterDomains());
            }
        }
    }

    private record ProbeFinishedFirst(boolean buildFinished, Map<DynamicFilterId, Domain> dynamicFilterDomains) {}

    private static Driver createDriver(TaskContext taskContext, LocalExecutionPlan plan, PlanNodeId sourceId)
    {
        DriverFactory driverFactory = plan.getDriverFactories().stream()
                .filter(factory -> factory.getSourceId().equals(Optional.of(sourceId)))
                .collect(onlyElement());
        Driver driver = driverFactory.createDriver(taskContext.addPipelineContext(driverFactory.getPipelineId(), driverFactory.isInputDriver(), driverFactory.isOutputDriver(), true).addDriverContext());
        driverFactory.noMoreDrivers();
        return driver;
    }

    @Test
    public void testLimitOverFilterStopsScan()
    {
        assertScansPartOfTable("SELECT partkey FROM tpch_small_pages.tiny.lineitem WHERE partkey % 500 = 7 LIMIT 2");
    }

    @Test
    public void testLimitOverProjectStopsScan()
    {
        assertScansPartOfTable("SELECT orderkey FROM tpch_small_pages.tiny.lineitem WHERE partkey % 500 = 7 LIMIT 2");
    }

    private void assertScansPartOfTable(String sql)
    {
        MaterializedResultWithPlan query = runner.executeWithPlan(TEST_SESSION, sql);
        assertThat(query.result().getRowCount()).isEqualTo(2);
        assertEventually(() -> assertThat(runner.getCoordinator().getFullQueryInfo(query.queryId()).isFinalQueryInfo()).isTrue());

        QueryInfo queryInfo = runner.getCoordinator().getFullQueryInfo(query.queryId());
        // tiny.lineitem has 60,175 rows in a single split.
        assertThat(queryInfo.getQueryStats().getPhysicalInputPositions()).isPositive().isLessThan(60_175);
    }

    @Test
    public void testLimitOverAggregationStopsAddingGroups()
    {
        assertAggregatesFewGroups("SELECT orderkey, partkey, count(*) FROM tpch_small_pages.tiny.lineitem GROUP BY orderkey, partkey LIMIT 5");
    }

    @Test
    public void testLimitOverProjectedAggregationStopsAddingGroups()
    {
        assertAggregatesFewGroups("SELECT count(*) FROM tpch_small_pages.tiny.lineitem GROUP BY orderkey, partkey LIMIT 5");
    }

    @Test
    public void testLimitAfterHaving()
    {
        // HAVING rejects the groups of the lowest order keys, which are read first, so the aggregation must not stop adding groups
        assertThat(runner.execute(TEST_SESSION, "SELECT orderkey, partkey, min(orderkey) FROM tpch_small_pages.tiny.lineitem GROUP BY orderkey, partkey HAVING min(orderkey) >= 40000 LIMIT 5").getRowCount())
                .isEqualTo(5);
    }

    @Test
    public void testLargeLimitOverAggregation()
    {
        // a limit above the largest group count is not applied to the aggregation
        String sql = "SELECT orderkey, partkey, count(*) FROM tpch_small_pages.tiny.lineitem GROUP BY orderkey, partkey";
        assertThat(runner.execute(TEST_SESSION, sql + " LIMIT 2147483648").getRowCount())
                .isEqualTo(runner.execute(TEST_SESSION, sql).getRowCount());
    }

    private void assertAggregatesFewGroups(String sql)
    {
        MaterializedResultWithPlan query = runner.executeWithPlan(TEST_SESSION, sql);
        assertThat(query.result().getRowCount()).isEqualTo(5);
        assertEventually(() -> assertThat(runner.getCoordinator().getFullQueryInfo(query.queryId()).isFinalQueryInfo()).isTrue());

        QueryInfo queryInfo = runner.getCoordinator().getFullQueryInfo(query.queryId());
        long aggregationOutputPositions = queryInfo.getQueryStats().getOperatorSummaries().stream()
                .filter(stats -> stats.getOperatorType().equals(HashAggregationOperator.class.getSimpleName()))
                .mapToLong(OperatorStats::getOutputPositions)
                .sum();
        // tiny.lineitem has about 60,000 groups of order and part in 100-row pages, and the page that reaches the limit is the last to add groups.
        // Grouping by the table partitioning key keeps the aggregation in the scan's stage, and grouping by part as well keeps it from streaming.
        assertThat(aggregationOutputPositions).isPositive().isLessThan(1_000);
    }

    @Test
    public void testProjectionCompilerFailure()
    {
        String inner = "(" + Joiner.on(" + ").join(nCopies(100, "rand()")) + ")";
        String outer = "x + x + " + Joiner.on(" + ").join(nCopies(100, inner));

        assertTrinoExceptionThrownBy(() -> runner.execute("SELECT " + outer + " FROM (VALUES rand()) t(x)"))
                .hasErrorCode(QUERY_EXCEEDED_COMPILER_LIMIT)
                .hasMessage("Failed to execute query; there may be too many columns used or expressions are too complex");
    }

    @Test
    public void testFilterCompilerFailure()
    {
        // Filter expression deep/wide enough to exceed JVM/compiler limits even with method splitting
        String inner = "(" + Joiner.on(" + ").join(nCopies(100, "rand()")) + ")";
        String outer = "c1 + " + Joiner.on(" + ").join(nCopies(100, inner));

        assertTrinoExceptionThrownBy(() -> runner.execute("SELECT * FROM (SELECT rand() AS c1) WHERE c1 = " + outer))
                .hasErrorCode(QUERY_EXCEEDED_COMPILER_LIMIT)
                .hasMessage("The filter expression is too large or complex");
    }

    @Test
    public void testExpressionCompilerFailure()
    {
        assertTrinoExceptionThrownBy(() -> runner.execute("SELECT concat(name) FROM nation"))
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessageStartingWith("There must be two or more concatenation arguments");
    }

    @Test
    public void testAggregationWindowFunctionSpecializationFailure()
    {
        assertTrinoExceptionThrownBy(() -> runner.execute("SELECT make_set_digest(1.0e0) OVER ()"))
                .hasMessageStartingWith("Unsupported type parameters");
        assertTrinoExceptionThrownBy(() -> runner.execute(
                """
                SELECT * FROM (VALUES 1.0e0) t(x)
                MATCH_RECOGNIZE (
                    MEASURES make_set_digest(x) AS m
                    PATTERN (A)
                    DEFINE A AS true
                )
                """))
                .hasMessageStartingWith("Unsupported type parameters");
    }
}
