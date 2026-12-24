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
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.cost.StatsAndCosts;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.TestingPageSourceProvider;
import io.trino.execution.buffer.OutputBufferStateMachine;
import io.trino.execution.buffer.PartitionedOutputBuffer;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.v2.V2LocalExecutionPlanner.Declined;
import io.trino.execution.v2.V2LocalExecutionPlanner.Prepared;
import io.trino.memory.context.SimpleLocalMemoryContext;
import io.trino.metadata.Split;
import io.trino.operator.RetryPolicy;
import io.trino.operator.TaskContext;
import io.trino.operator.TestScanFilterAndProjectOperator.SinglePagePageSource;
import io.trino.operator.TestingSourcePage;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.base.util.Lazy;
import io.trino.spi.Page;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.FixedPageSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.ValuesNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.COLUMNAR_FILTER_EVALUATION_ENABLED;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_ROW_FILTERING;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.SystemSessionProperties.getExchangeCompressionCodec;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.execution.TaskTestUtils.DYNAMIC_FILTER_SOURCE_ID;
import static io.trino.execution.TaskTestUtils.PLAN_FRAGMENT;
import static io.trino.execution.TaskTestUtils.SPLIT;
import static io.trino.execution.TaskTestUtils.SYMBOL;
import static io.trino.execution.TaskTestUtils.TABLE_SCAN_NODE_ID;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.execution.v2.TestingV2LocalExecutionPlanner.createTestingV2Planner;
import static io.trino.execution.v2.TestingV2Plans.assertClosed;
import static io.trino.execution.v2.V2DriverHarness.v2TaskContext;
import static io.trino.execution.v2.V2LocalExecutionPlanner.prepare;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.operator.project.PageProcessorMetrics.DYNAMIC_FILTER_OUTPUT_POSITIONS;
import static io.trino.spi.StandardErrorCode.DIVISION_BY_ZERO;
import static io.trino.spi.StandardErrorCode.SUBQUERY_MULTIPLE_ROWS;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_FIRST;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.DynamicFilters.createDynamicFilterExpression;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.IrUtils.or;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SOURCE_DISTRIBUTION;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPLICATE;
import static io.trino.sql.planner.plan.ExchangeNode.gatheringExchange;
import static io.trino.sql.planner.plan.ExchangeNode.partitionedExchange;
import static io.trino.sql.planner.plan.ExchangeNode.replicatedExchange;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static io.trino.util.StructuralTestUtil.arrayBlockOf;
import static io.trino.util.StructuralTestUtil.sqlMapOf;
import static java.lang.Math.toIntExact;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.IntStream.range;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestV2LocalExecutionPlanner
{
    static final OutputBufferId BUFFER_ID = new OutputBufferId(0);
    private static final DataSize BUFFER_SIZE = DataSize.of(1, MEGABYTE);
    static final Symbol FIRST = new Symbol(BIGINT, "first");
    static final Symbol SECOND = new Symbol(BIGINT, "second");

    @Test
    void testOutputChannels()
            throws Exception
    {
        ValuesNode values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, SECOND), ImmutableList.of(
                new Row(ImmutableList.of(new Constant(BIGINT, 10L), new Constant(BIGINT, 20L))),
                new Row(ImmutableList.of(new Constant(BIGINT, 11L), new Constant(BIGINT, 21L)))));
        LimitNode limit = new LimitNode(new PlanNodeId("limit"), values, 2, false);
        OutputNode output = new OutputNode(new PlanNodeId("output"), limit, ImmutableList.of("b", "a", "b2"), ImmutableList.of(SECOND, FIRST, SECOND));

        Page page = runValues(TEST_SESSION, fragment(output));
        assertThat(page.getChannelCount()).isEqualTo(3);
        assertThat(page.getPositionCount()).isEqualTo(2);
        assertThat(BIGINT.getLong(page.getBlock(0), 0)).isEqualTo(20);
        assertThat(BIGINT.getLong(page.getBlock(1), 0)).isEqualTo(10);
        assertThat(BIGINT.getLong(page.getBlock(2), 1)).isEqualTo(21);

        Page countOnly = runValues(TEST_SESSION, fragment(new OutputNode(new PlanNodeId("count"), values, ImmutableList.of(), ImmutableList.of())));
        assertThat(countOnly.getChannelCount()).isZero();
        assertThat(countOnly.getPositionCount()).isEqualTo(2);
    }

    @Test
    void testBatchScanFilterProjectLimit()
            throws Exception
    {
        var hidden = new Symbol(BIGINT, "hidden");
        var result = new Symbol(BIGINT, "result");
        var columns = ImmutableList.of(SECOND, SYMBOL, hidden, FIRST);
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var scan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(TABLE_SCAN_NODE_ID).setSymbols(columns).setAssignmentsForSymbols(columns));
        var filter = new FilterNode(new PlanNodeId("filter"), scan, comparison(LESS_THAN, SYMBOL.toSymbolReference(), new Constant(BIGINT, 5L)));
        var project = new ProjectNode(new PlanNodeId("project"), filter, Assignments.builder()
                .putIdentity(hidden)
                .putIdentity(FIRST)
                .put(result, new Coalesce(SECOND.toSymbolReference(), new Constant(BIGINT, -1L)))
                .build());
        // Pin the order directly. PushLimitThroughProject can transpose these nodes in SQL.
        var limit = new LimitNode(new PlanNodeId("limit"), project, 2, true);
        var output = new OutputNode(new PlanNodeId("output"), limit, ImmutableList.of("value", "id", "again"), ImmutableList.of(result, FIRST, result));
        var fragment = fragment(output, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID));
        var page = new TestingSourcePage(
                5,
                createLongsBlock(10L, null, 30L, 40L, 50L),
                createLongsBlock(9, 1, 7, 2, 3),
                null, // Forwarded through the projection, never requested by output.
                createLongsBlock(101, 102, 103, 104, 105));
        var opened = new AtomicInteger();
        var planner = pageSourcePlanner((requested, dynamicFilter, _) -> {
            opened.incrementAndGet();
            assertThat(requested).containsExactlyElementsOf(columns.stream().map(scan.getAssignments()::get).toList());
            assertThat(dynamicFilter).isSameAs(DynamicFilter.EMPTY);
            return new SinglePagePageSource(page);
        });
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, TEST_SESSION);
            var buffer = outputBuffer(task);
            var plan = planner.bind(task, prepared(task, fragment), buffer);
            assertThat(plan.partitionedSourceOrder()).containsExactly(TABLE_SCAN_NODE_ID);
            var pipeline = getOnlyElement(plan.pipelines());
            assertThat(pipeline.getSourceId()).contains(TABLE_SCAN_NODE_ID);
            assertThat(pipeline.source().planNodeId()).isEqualTo(TABLE_SCAN_NODE_ID);
            assertThat(pipeline.getDriverInstances()).isEmpty();
            assertThat(pipeline.operators()).extracting(OperatorFactory::planNodeId).containsExactly(filter.getId(), project.getId(), limit.getId());
            assertThat(pipeline.sink().planNodeId()).isEqualTo(output.getId());
            var driver = task.addPipelineContext(pipeline.getPipelineId(), true, true, true).addDriverContext(1);
            Driver.run(driver, new TestingControl(), pipeline.source(), pipeline.operators(), pipeline.sink(), Optional.of(SPLIT.split()), pipeline::noMoreDrivers);
            driver.finished();
            assertThat(driver.getV2Accounting().operators()).extracting(V2OperatorStats::operatorType)
                    .containsExactly("TableScanBatchSource", "FilterOperator", "ProjectOperator", "LimitOperator", "TaskOutputSink");
            assertThat(driver.getV2Accounting().operators()).extracting(V2OperatorStats::outputPositions).containsExactly(5L, 3L, 3L, 2L, 2L);
            assertThat(page.wasLoaded(2)).isFalse();
            assertThat(toMaterializedResult(ImmutableList.of(BIGINT, BIGINT, BIGINT), pages(buffer)).getMaterializedRows()).satisfiesExactly(
                    row -> assertThat(row.getFields()).containsExactly(-1L, 102L, -1L),
                    row -> assertThat(row.getFields()).containsExactly(40L, 104L, 40L));
            assertClosed(task, buffer, plan.pipelines());
        }

        var zero = new LimitNode(new PlanNodeId("zero"), scan, 0, true);
        assertThat(runBatchScan(planner, zero, "LimitOperator")).isEmpty();
        assertThat(opened).hasValue(1);
    }

    @Test
    void testBatchProjectionFailureBeforeLimit()
            throws Exception
    {
        var scan = PLAN_FRAGMENT.getRoot();
        var divide = PLANNER_CONTEXT.getMetadata().resolveOperator(getCharVarcharCoercion(TEST_SESSION), DIVIDE, ImmutableList.of(BIGINT, BIGINT));
        var quotient = new Call(divide, ImmutableList.of(new Constant(BIGINT, 20L), SYMBOL.toSymbolReference()));
        var project = new ProjectNode(new PlanNodeId("divide"), scan, Assignments.of(FIRST, quotient));
        var limit = new LimitNode(new PlanNodeId("limit"), project, 1, true);
        var planner = fixedPagePlanner(new Page(createLongsBlock(2, 0)));
        // The second live row must fail even though the limit would discard it.
        assertTrinoExceptionThrownBy(() -> runBatchScan(planner, limit, "ProjectOperator", "LimitOperator"))
                .hasErrorCode(DIVISION_BY_ZERO);

        var filter = new FilterNode(new PlanNodeId("positive"), scan, comparison(LESS_THAN, new Constant(BIGINT, 0L), SYMBOL.toSymbolReference()));
        var filtered = project.replaceChildren(ImmutableList.of(filter));
        Page page = getOnlyElement(runBatchScan(planner, filtered, "FilterOperator", "ProjectOperator"));
        assertThat(page.getPositionCount()).isOne();
        assertThat(BIGINT.getLong(page.getBlock(0), 0)).isEqualTo(10);
    }

    @Test
    void testBatchOptionalStages()
            throws Exception
    {
        var scan = PLAN_FRAGMENT.getRoot();
        var identity = new ProjectNode(new PlanNodeId("identity"), scan, Assignments.identity(SYMBOL));
        var planner = fixedPagePlanner(new Page(createLongsBlock(4, 9)));
        Page page = getOnlyElement(runBatchScan(planner, identity));
        assertThat(page.getPositionCount()).isEqualTo(2);
        assertThat(BIGINT.getLong(page.getBlock(0), 1)).isEqualTo(9);
        var output = new OutputNode(new PlanNodeId("empty_layout"), scan, ImmutableList.of(), ImmutableList.of());
        Page countOnly = getOnlyElement(runBatchScan(planner, output));
        assertThat(countOnly.getPositionCount()).isEqualTo(2);
        assertThat(countOnly.getChannelCount()).isZero();

        var alias = new ProjectNode(new PlanNodeId("alias"), scan, Assignments.of(FIRST, SYMBOL.toSymbolReference()));
        var filter = new FilterNode(new PlanNodeId("filter"), alias, comparison(LESS_THAN, new Constant(BIGINT, 5L), FIRST.toSymbolReference()));
        var rename = new ProjectNode(new PlanNodeId("rename"), filter, Assignments.of(SECOND, FIRST.toSymbolReference()));
        Page renamed = getOnlyElement(runBatchScan(planner, rename, "ProjectOperator", "FilterOperator", "ProjectOperator"));
        assertThat(renamed.getPositionCount()).isOne();
        assertThat(BIGINT.getLong(renamed.getBlock(0), 0)).isEqualTo(9);
    }

    private static List<Page> runBatchScan(V2LocalExecutionPlanner planner, PlanNode root, String... operators)
            throws Exception
    {
        var fragment = fragment(root, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID));
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, TEST_SESSION);
            var buffer = outputBuffer(task);
            var pipeline = getOnlyElement(planner.bind(task, prepared(task, fragment), buffer).pipelines());
            assertThat(pipeline.source().name()).isEqualTo("TableScanBatchSource");
            assertThat(pipeline.operators()).extracting(OperatorFactory::name).containsExactly(operators);
            var driver = task.addPipelineContext(pipeline.getPipelineId(), true, true, true).addDriverContext(1);
            try {
                Driver.run(driver, new TestingControl(), pipeline.source(), pipeline.operators(), pipeline.sink(), Optional.of(SPLIT.split()), pipeline::noMoreDrivers);
                driver.finished();
                return pages(buffer);
            }
            finally {
                assertClosed(task, buffer, List.of(pipeline));
                assertThat(driver.getMemoryUsage()).isZero();
            }
        }
    }

    @Test
    void testBatchPreflight()
    {
        var scan = PLAN_FRAGMENT.getRoot();
        var marker = marker(DYNAMIC_FILTER_SOURCE_ID, SYMBOL);
        var filter = new FilterNode(new PlanNodeId("filter"), scan, marker);
        assertThat(prepare(TEST_SESSION, PLAN_FRAGMENT.withRoot(filter))).isInstanceOf(Prepared.class);
        var leftover = new FilterNode(new PlanNodeId("leftover"), scan, and(marker, or(marker(new DynamicFilterId("other"), SYMBOL), new IsNull(SYMBOL.toSymbolReference()))));
        assertThat(prepare(TEST_SESSION, PLAN_FRAGMENT.withRoot(leftover))).isEqualTo(new Declined("Unsupported FilterNode at leftover"));
        var constant = createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), DYNAMIC_FILTER_SOURCE_ID, BIGINT, new Constant(BIGINT, 1L));
        assertThat(prepare(TEST_SESSION, PLAN_FRAGMENT.withRoot(new FilterNode(new PlanNodeId("constant"), scan, constant))))
                .isEqualTo(new Declined("Dynamic filter filter does not filter a column of scan tableScan"));
        var missing = new ProjectNode(new PlanNodeId("missing"), scan, Assignments.of(SYMBOL, FIRST.toSymbolReference()));
        assertThat(prepare(TEST_SESSION, PLAN_FRAGMENT.withRoot(missing))).isEqualTo(new Declined("Unsupported ProjectNode at missing"));

        var output = new OutputNode(new PlanNodeId("missing_output"), scan, ImmutableList.of("missing"), ImmutableList.of(FIRST));
        assertThat(prepare(TEST_SESSION, fragment(output, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID))))
                .isEqualTo(new Declined("Unsupported OutputNode at missing_output"));
        var partial = new LimitNode(new PlanNodeId("partial"), scan, 2, true);
        assertThat(prepare(TEST_SESSION, fragment(partial))).isEqualTo(new Declined("Missing or duplicate split source tableScan"));
        var values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST));
        assertThat(prepare(TEST_SESSION, PLAN_FRAGMENT.withRoot(values))).isEqualTo(new Declined("Missing split sources: [tableScan]"));
        var ordering = new OrderingScheme(ImmutableList.of(SYMBOL), ImmutableMap.of(SYMBOL, DESC_NULLS_FIRST));
        assertThat(prepare(TEST_SESSION, PLAN_FRAGMENT.withRoot(ExchangeNode.mergingExchange(new PlanNodeId("merge"), LOCAL, scan, ordering))))
                .isEqualTo(new Declined("Fixed producer count required above scan tableScan"));
        var routed = partitionedExchange(new PlanNodeId("routed"), LOCAL, scan, new PartitioningScheme(Partitioning.create(SOURCE_DISTRIBUTION, ImmutableList.of()), scan.getOutputSymbols()));
        assertThat(prepare(TEST_SESSION, PLAN_FRAGMENT.withRoot(routed))).isEqualTo(new Declined("Unsupported local exchange at routed"));
    }

    @Test
    void testFilterAndProject()
            throws Exception
    {
        ValuesNode values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, SECOND), ImmutableList.of(row(5, null), row(6, 9L), row(7, null)));
        FilterNode filter = new FilterNode(new PlanNodeId("filter"), values, new IsNull(SECOND.toSymbolReference()));
        ProjectNode project = new ProjectNode(new PlanNodeId("project"), filter, Assignments.of(SECOND, FIRST.toSymbolReference(), FIRST, new Constant(BIGINT, 42L)));
        Page result = runValues(TEST_SESSION, fragment(project));
        assertThat(BIGINT.getLong(result.getBlock(0), 0)).isEqualTo(5);
        assertThat(BIGINT.getLong(result.getBlock(0), 1)).isEqualTo(7);
        assertThat(BIGINT.getLong(result.getBlock(1), 1)).isEqualTo(42);

        Expression dynamic = createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), DYNAMIC_FILTER_SOURCE_ID, BIGINT, SYMBOL.toSymbolReference());
        var nested = new FilterNode(new PlanNodeId("nested"), PLAN_FRAGMENT.getRoot(), or(dynamic, new IsNull(SYMBOL.toSymbolReference())));
        assertThat(prepare(TEST_SESSION, PLAN_FRAGMENT.withRoot(nested))).isEqualTo(new Declined("Unsupported FilterNode at nested"));
        var computed = new ProjectNode(new PlanNodeId("computed"), PLAN_FRAGMENT.getRoot(), Assignments.identity(ImmutableList.of(SYMBOL)));
        var misplaced = new FilterNode(new PlanNodeId("dynamic"), computed, dynamic);
        assertThat(prepare(TEST_SESSION, PLAN_FRAGMENT.withRoot(misplaced))).isEqualTo(new Declined("Unsupported FilterNode at dynamic"));
        var marker = new Symbol(BOOLEAN, "marker");
        var projected = new ProjectNode(new PlanNodeId("projected"), PLAN_FRAGMENT.getRoot(), Assignments.of(marker, dynamic, SYMBOL, SYMBOL.toSymbolReference()));
        assertThat(prepare(TEST_SESSION, PLAN_FRAGMENT.withRoot(projected))).isEqualTo(new Declined("Unsupported ProjectNode at projected"));
        var row = new ValuesNode(new PlanNodeId("marker"), ImmutableList.of(marker), ImmutableList.of(new Row(ImmutableList.of(dynamic))));
        assertThat(prepare(TEST_SESSION, fragment(row))).isEqualTo(new Declined("Unsupported ValuesNode at marker"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testCoordinatorDynamicFilter(boolean filterRows)
            throws Exception
    {
        Session session = Session.builder(TEST_SESSION)
                .setSystemProperty(COLUMNAR_FILTER_EVALUATION_ENABLED, "true")
                .setSystemProperty(ENABLE_DYNAMIC_ROW_FILTERING, Boolean.toString(filterRows))
                .build();
        var dynamic = createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), DYNAMIC_FILTER_SOURCE_ID, BIGINT, SYMBOL.toSymbolReference());
        var predicate = new In(SYMBOL.toSymbolReference(), ImmutableList.of(new Constant(BIGINT, 1L), new Constant(BIGINT, 2L)));
        var filter = new FilterNode(new PlanNodeId("filter"), PLAN_FRAGMENT.getRoot(), and(predicate, dynamic));
        var project = new ProjectNode(new PlanNodeId("project"), filter, Assignments.of(FIRST, new Constant(BIGINT, 7L), SYMBOL, SYMBOL.toSymbolReference()));
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var planner = pageSourcePlanner((columns, dynamicFilter, memory) -> {
                // A remote domain can arrive after the scan opens. Deliberately return all
                // rows so only the compiled processor can apply either predicate.
                assertThat(dynamicFilter.isAwaitable()).isTrue();
                var domain = Domain.multipleValues(BIGINT, ImmutableList.of(2L, 3L));
                task.addDynamicFilter(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, domain));
                assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(getOnlyElement(columns), domain)));
                return new FixedPageSource(ImmutableList.of(new Page(createLongsBlock(1, 2, 3))), memory);
            });
            var prepared = prepared(task, PLAN_FRAGMENT.withRoot(project));
            assertThat(task.getLocalDynamicFiltersCollector().getRegisteredDynamicFilterIds()).isEmpty();
            var pipeline = getOnlyElement(planner.bind(task, prepared, buffer).pipelines());
            assertThat(task.getLocalDynamicFiltersCollector().getRegisteredDynamicFilterIds()).containsExactly(DYNAMIC_FILTER_SOURCE_ID);
            assertThat(pipeline.getSourceId()).contains(TABLE_SCAN_NODE_ID);
            assertThat(pipeline.source().name()).isEqualTo("TableScanBatchSource");
            assertThat(pipeline.operators()).extracting(OperatorFactory::name).containsExactly("FilterOperator", "ProjectOperator");
            var driver = task.addPipelineContext(pipeline.getPipelineId(), true, true, true).addDriverContext(1);
            Driver.run(driver, new TestingControl(), pipeline.source(), pipeline.operators(), pipeline.sink(), Optional.of(SPLIT.split()), pipeline::noMoreDrivers);
            driver.finished();
            Page result = getOnlyElement(pages(buffer));
            assertThat(range(0, result.getPositionCount()).mapToLong(i -> BIGINT.getLong(result.getBlock(0), i)))
                    .containsExactlyElementsOf(filterRows ? ImmutableList.of(2L) : ImmutableList.of(1L, 2L));
            // The row filter reports the rows it kept as stock does
            List<?> kept = driver.getOperatorStats().stream()
                    .map(operator -> operator.getMetrics().getMetrics().get(DYNAMIC_FILTER_OUTPUT_POSITIONS))
                    .filter(Objects::nonNull)
                    .collect(toImmutableList());
            assertThat(kept).isEqualTo(filterRows ? ImmutableList.of(new LongCount(2)) : ImmutableList.of());
            assertClosed(task, buffer, List.of(pipeline));
        }
    }

    private static V2LocalExecutionPlanner fixedPagePlanner(Page page)
    {
        return pageSourcePlanner((_, _, memory) -> new FixedPageSource(ImmutableList.of(page), memory));
    }

    @Test
    void testSplitSource()
    {
        assertThat(prepare(TEST_SESSION, PLAN_FRAGMENT)).isInstanceOf(Prepared.class);
        try (var executor = newSingleThreadScheduledExecutor()) {
            TaskContext task = v2TaskContext(executor, executor, TEST_SESSION);
            PartitionedOutputBuffer buffer = outputBuffer(task);
            V2LocalExecutionPlan plan = createTestingV2Planner().bind(task, prepared(task, PLAN_FRAGMENT), buffer);
            assertThat(plan.partitionedSourceOrder()).containsExactly(TABLE_SCAN_NODE_ID);
            PipelinePlan pipeline = getOnlyElement(plan.pipelines());
            assertThat(pipeline.getSourceId()).contains(TABLE_SCAN_NODE_ID);
            assertThat(pipeline.getDriverInstances()).isEmpty();
            assertThat(pipeline.source().name()).isEqualTo("TableScanBatchSource");
            assertThat(pipeline.sink().name()).isEqualTo("TaskOutputSink");
            assertThat(pipeline.remoteSplitReceiver()).isEmpty();
            pipeline.noMoreDrivers();
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    @Test
    void testUnsupportedOperatorBelowOutput()
    {
        PlanNode source = replicatedExchange(new PlanNodeId("replicate"), LOCAL, PLAN_FRAGMENT.getRoot());
        PlanNode output = new OutputNode(new PlanNodeId("output"), source, ImmutableList.of("column"), source.getOutputSymbols());
        assertThat(prepare(TEST_SESSION, PLAN_FRAGMENT.withRoot(output)))
                .isEqualTo(new Declined("Unsupported ExchangeNode at replicate"));
    }

    @Test
    void testLimitRequiresSingleStreamOnlyForFinal()
    {
        LimitNode partial = new LimitNode(new PlanNodeId("partial"), PLAN_FRAGMENT.getRoot(), 5, true);
        assertThat(prepare(TEST_SESSION, PLAN_FRAGMENT.withRoot(partial))).isInstanceOf(Prepared.class);
        assertThat(prepare(TEST_SESSION, PLAN_FRAGMENT.withRoot(new LimitNode(new PlanNodeId("final"), partial, 5, false))))
                .isEqualTo(new Declined("Single stream required above scan tableScan"));
        ExchangeNode gather = gatheringExchange(new PlanNodeId("gather"), LOCAL, partial);
        assertThat(prepare(TEST_SESSION, PLAN_FRAGMENT.withRoot(new LimitNode(new PlanNodeId("final"), gather, 5, false)))).isInstanceOf(Prepared.class);
    }

    @Test
    void testEnforceSingleRowWithoutRows()
            throws Exception
    {
        // Zero surviving rows after a batch filter yields one NULL row for downstream batch projection.
        var run = runEnforceSingleRow(comparison(EQUAL, FIRST.toSymbolReference(), new Constant(BIGINT, 99L)), Optional.empty());
        assertThat(run.failure()).isEmpty();
        assertThat(run.operators()).extracting(V2OperatorStats::operatorType)
                .containsExactly("ValuesSource", "FilterOperator", "EnforceSingleRowOperator", "ProjectOperator", "LimitOperator", "TaskOutputSink");
        assertThat(run.operators().get(2).inputPositions()).isZero();
        assertThat(run.operators().get(2).outputPositions()).isOne();
        assertThat(toMaterializedResult(ImmutableList.of(BIGINT, BIGINT), run.output()).getMaterializedRows())
                .singleElement()
                .satisfies(row -> assertThat(row.getFields()).containsExactly(null, -1L));
    }

    @Test
    void testEnforceSingleRowWithOneRow()
            throws Exception
    {
        // One surviving row from a filtered batch detaches cleanly into EnforceSingleRowOperator.
        var run = runEnforceSingleRow(comparison(EQUAL, FIRST.toSymbolReference(), new Constant(BIGINT, 2L)), Optional.empty());
        assertThat(run.failure()).isEmpty();
        assertThat(run.operators().get(2).inputPositions()).isOne();
        assertThat(run.operators().get(2).outputPositions()).isOne();
        assertThat(toMaterializedResult(ImmutableList.of(BIGINT, BIGINT), run.output()).getMaterializedRows())
                .singleElement()
                .satisfies(row -> assertThat(row.getFields()).containsExactly(2L, 20L));
    }

    @Test
    void testEnforceSingleRowWithTwoRowsInOneBatch()
            throws Exception
    {
        assertMultipleRows(Optional.empty());
    }

    @Test
    void testEnforceSingleRowWithTwoRowsAcrossPages()
            throws Exception
    {
        assertMultipleRows(Optional.of(ImmutableList.of(
                new Page(createLongsBlock(2L), createLongsBlock(20L)),
                new Page(createLongsBlock(3L), createLongsBlock(30L)))));
    }

    // Two surviving rows must fail even beneath LIMIT 1.
    private static void assertMultipleRows(Optional<List<Page>> input)
            throws Exception
    {
        var run = runEnforceSingleRow(comparison(GREATER_THAN_OR_EQUAL, FIRST.toSymbolReference(), new Constant(BIGINT, 2L)), input);
        assertTrinoExceptionThrownBy(() -> {
            throw run.failure().orElseThrow();
        })
                .hasErrorCode(SUBQUERY_MULTIPLE_ROWS)
                .hasMessage("Scalar sub-query has returned multiple rows");
        assertThat(run.operators().get(2).outputPositions()).isZero();
        assertThat(run.output()).isEmpty();
    }

    private record EnforceSingleRowRun(Optional<RuntimeException> failure, List<V2OperatorStats> operators, List<Page> output) {}

    // Reads the rows (1, 10), (2, 20), (3, 30), unless the test passes its own input
    private static EnforceSingleRowRun runEnforceSingleRow(Expression predicate, Optional<List<Page>> input)
            throws Exception
    {
        var adjusted = new Symbol(BIGINT, "adjusted");
        var values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, SECOND), ImmutableList.of(row(1, 10L), row(2, 20L), row(3, 30L)));
        var filter = new FilterNode(new PlanNodeId("filter"), values, predicate);
        var scalar = new EnforceSingleRowNode(new PlanNodeId("scalar"), filter);
        var project = new ProjectNode(new PlanNodeId("project"), scalar, Assignments.builder()
                .putIdentity(FIRST)
                .put(adjusted, new Coalesce(SECOND.toSymbolReference(), new Constant(BIGINT, -1L)))
                .build());
        var limit = new LimitNode(new PlanNodeId("limit"), project, 1, false);
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, TEST_SESSION);
            var buffer = outputBuffer(task);
            var pipeline = getOnlyElement(createTestingV2Planner().bind(task, prepared(task, fragment(limit)), buffer).pipelines());
            var driver = task.addPipelineContext(pipeline.getPipelineId(), true, true, false).addDriverContext();
            var source = input
                    .map(pages -> ValuesSource.createOperatorFactory(0, values.getId(), pages))
                    .orElse(pipeline.source());
            Optional<RuntimeException> failure = Optional.empty();
            try {
                Driver.run(driver, new TestingControl(), source, pipeline.operators(), pipeline.sink(), Optional.empty(), pipeline::noMoreDrivers);
                driver.finished();
            }
            catch (RuntimeException e) {
                failure = Optional.of(e);
            }
            var run = new EnforceSingleRowRun(failure, ImmutableList.copyOf(driver.getV2Accounting().operators()), pages(buffer));
            assertClosed(task, buffer, List.of(pipeline));
            return run;
        }
    }

    @Test
    void testLimitZeroDoesNotReadSource()
    {
        LimitNode limit = new LimitNode(new PlanNodeId("zero"), new ValuesNode(new PlanNodeId("values"), 100), 0, false);
        try (var executor = newSingleThreadScheduledExecutor()) {
            TaskContext task = v2TaskContext(executor, executor, TEST_SESSION);
            PartitionedOutputBuffer buffer = outputBuffer(task);
            V2LocalExecutionPlan plan = createTestingV2Planner().bind(task, prepared(task, fragment(limit)), buffer);
            PipelinePlan pipeline = getOnlyElement(plan.pipelines());
            assertThat(getOnlyElement(pipeline.operators()).planNodeId()).isEqualTo(limit.getId());
            var driver = task.addPipelineContext(pipeline.getPipelineId(), true, true, false).addDriverContext();
            var source = new EndpointFactory<Source>(0, pipeline.source().planNodeId(), "unread", _ -> new Source()
            {
                @Override
                public void start(Optional<Split> split)
                {
                    throw new AssertionError("started source for LIMIT 0");
                }

                @Override
                public void produce(OperatorOutput output)
                {
                    throw new AssertionError("read past LIMIT 0");
                }
            });
            Driver.run(driver, new TestingControl(), source, pipeline.operators(), pipeline.sink(), Optional.empty(), source::close);
            assertThat(driver.getV2Accounting().operators()).extracting(V2OperatorStats::operatorType).containsExactly("unread", "LimitOperator", "TaskOutputSink");
            assertThat(buffer.getPeakMemoryUsage()).isZero();
            pipeline.noMoreDrivers();
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    @Test
    void testEmptySplitProducerDoesNotCloseOtherExchangeInputs()
    {
        var values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST), ImmutableList.of(new Row(ImmutableList.of(new Constant(BIGINT, 19L)))));
        var hash = hashUnion(new PlanNodeId("hash"), ImmutableList.of(PLAN_FRAGMENT.getRoot(), values), ImmutableList.of(SYMBOL), ImmutableList.of(SYMBOL));
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        try (var executor = newSingleThreadScheduledExecutor()) {
            TaskContext task = v2TaskContext(executor, executor, session);
            PartitionedOutputBuffer buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, PLAN_FRAGMENT.withRoot(hash)), buffer);
            var scan = plan.pipelines().getFirst();
            var producer = plan.pipelines().get(1);
            var readers = plan.pipelines().getLast();
            scan.noMoreDrivers();
            assertThat(run(task, producer)).containsExactly(1);
            assertThat(run(task, readers)).containsExactlyInAnyOrder(0, 0, 0, 1);
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    @Test
    void testBindingFailureReleasesBoundFactories()
    {
        // The scan, its pipeline and a local exchange bind before the last exchange input fails to evaluate
        var scanned = partitionedExchange(new PlanNodeId("scanned"), LOCAL, PLAN_FRAGMENT.getRoot(), ImmutableList.of(SYMBOL));
        var divide = PLANNER_CONTEXT.getMetadata().resolveOperator(getCharVarcharCoercion(TEST_SESSION), DIVIDE, ImmutableList.of(BIGINT, BIGINT));
        var failing = new ValuesNode(new PlanNodeId("failing"), ImmutableList.of(FIRST), ImmutableList.of(new Row(ImmutableList.of(
                new Call(divide, ImmutableList.of(new Constant(BIGINT, 1L), new Constant(BIGINT, 0L)))))));
        var union = hashUnion(new PlanNodeId("union"), ImmutableList.of(scanned, failing), ImmutableList.of(SYMBOL), ImmutableList.of(SYMBOL));
        try (var executor = newSingleThreadScheduledExecutor()) {
            TaskContext task = v2TaskContext(executor, executor, TEST_SESSION);
            PartitionedOutputBuffer buffer = outputBuffer(task);
            var providers = new AtomicInteger();
            var planner = createTestingV2Planner(memory -> {
                // The connector's memory stays reserved until the scan factory closes
                memory.setBytes(1024);
                assertThat(task.getMemoryReservation().toBytes()).isEqualTo(1024);
                providers.incrementAndGet();
                return new TestingPageSourceProvider();
            });
            assertTrinoExceptionThrownBy(() -> planner.bind(task, prepared(task, PLAN_FRAGMENT.withRoot(union)), buffer))
                    .hasErrorCode(DIVISION_BY_ZERO);
            assertThat(providers).hasValue(1);
            assertClosed(task, buffer, ImmutableList.of());
        }
    }

    private static Expression marker(DynamicFilterId id, Symbol symbol)
    {
        return createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), id, symbol.type(), symbol.toSymbolReference());
    }

    @Test
    void testOrderedRemoteGather()
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var id = new PlanNodeId("merge");
        var child = new PlanFragmentId("child");
        var outputs = ImmutableList.of(FIRST, SECOND);
        var order = new OrderingScheme(ImmutableList.of(SECOND), ImmutableMap.of(SECOND, DESC_NULLS_FIRST));
        var remote = new RemoteSourceNode(id, child, outputs, Optional.of(order), GATHER, RetryPolicy.NONE);
        var projected = new ProjectNode(new PlanNodeId("project"), remote, Assignments.identity(FIRST));
        var fragment = fragment(new LimitNode(new PlanNodeId("limit"), projected, 1, false));
        var declined = new Declined("Unsupported RemoteSourceNode at merge");
        assertThat(prepare(session, fragment(new RemoteSourceNode(id, child, ImmutableList.of(FIRST), Optional.of(order), GATHER, RetryPolicy.NONE)))).isEqualTo(declined);
        assertThat(prepare(session, fragment(new RemoteSourceNode(id, child, outputs, Optional.of(order), GATHER, RetryPolicy.TASK)))).isEqualTo(declined);
        assertThat(prepare(session, fragment(new RemoteSourceNode(id, child, outputs, Optional.of(order), GATHER, RetryPolicy.QUERY)))).isEqualTo(declined);
        assertThat(prepare(session, fragment(new RemoteSourceNode(id, child, outputs, Optional.of(order), REPLICATE, RetryPolicy.NONE)))).isEqualTo(declined);
        assertThat(prepare(session, fragment(new RemoteSourceNode(id, child, outputs, Optional.of(order), REPARTITION, RetryPolicy.NONE)))).isEqualTo(declined);
        var unordered = new RemoteSourceNode(id, child, outputs, Optional.empty(), REPARTITION, RetryPolicy.NONE);
        assertThat(prepare(session, fragment(new LimitNode(new PlanNodeId("limit"), unordered, 1, false)))).isEqualTo(new Declined("Single stream required above remote source merge"));
        try (var executor = newSingleThreadScheduledExecutor()) {
            TaskContext task = v2TaskContext(executor, executor, session);
            PartitionedOutputBuffer buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment), buffer);
            assertThat(plan.partitionedSourceOrder()).isEmpty();
            var input = getOnlyElement(plan.pipelines());
            assertThat(input.getDriverInstances()).hasValue(1);
            assertThat(input.getSourceId()).contains(id);
            assertThat(input.source().name()).isEqualTo("RemoteMergeSource");
            assertThat(input.operators()).extracting(OperatorFactory::name)
                    .containsExactly("ProjectOperator", "LimitOperator");
            assertThat(input.remoteSplitReceiver()).get().isInstanceOf(RemoteMergeExchange.class);
            input.noMoreDrivers();
            assertThat(task.getMemoryReservation().toBytes()).isZero();
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    @Test
    void testRowNumberStreamRequirements()
            throws Exception
    {
        var id = new PlanNodeId("number");
        var number = new Symbol(BIGINT, "number");
        var rows = new ValuesNode(new PlanNodeId("rows"), ImmutableList.of(FIRST, SECOND), ImmutableList.of(row(4, 7L), row(3, 5L)));
        var input = new RowNumberNode(id, rows, ImmutableList.of(), true, number, Optional.empty());
        var output = new OutputNode(new PlanNodeId("output"), input, ImmutableList.of("second", "row", "first"), ImmutableList.of(SECOND, number, FIRST));
        Page page = runValues(TEST_SESSION, fragment(output));
        assertThat(range(0, 3).mapToLong(i -> BIGINT.getLong(page.getBlock(i), 0))).containsExactly(7L, 1L, 4L);
        assertThat(range(0, 3).mapToLong(i -> BIGINT.getLong(page.getBlock(i), 1))).containsExactly(5L, 2L, 3L);

        var parallel = partitionedExchange(new PlanNodeId("parallel"), LOCAL, rows, ImmutableList.of(FIRST));
        assertThat(prepare(TEST_SESSION, fragment(input.replaceChildren(ImmutableList.of(parallel))))).isEqualTo(new Declined("Single stream required above exchange parallel"));
        assertThat(prepare(TEST_SESSION, PLAN_FRAGMENT.withRoot(input.replaceChildren(ImmutableList.of(PLAN_FRAGMENT.getRoot()))))).isEqualTo(new Declined("Single stream required above scan tableScan"));
        // Bounded, unordered, and matching hash-partitioned row numbering run on V2.
        assertThat(prepare(TEST_SESSION, fragment(new RowNumberNode(id, rows, ImmutableList.of(), true, number, Optional.of(1))))).isInstanceOf(Prepared.class);
        assertThat(prepare(TEST_SESSION, fragment(new RowNumberNode(id, rows, ImmutableList.of(FIRST), false, number, Optional.empty())))).isInstanceOf(Prepared.class);
        assertThat(prepare(TEST_SESSION, fragment(new RowNumberNode(id, rows, ImmutableList.of(), false, number, Optional.empty())))).isInstanceOf(Prepared.class);
        assertThat(prepare(TEST_SESSION, fragment(new RowNumberNode(id, parallel, ImmutableList.of(FIRST), false, number, Optional.of(2))))).isInstanceOf(Prepared.class);
        // Partitioned row numbering without a matching partition stream still requires a single stream,
        // and invalid symbol shapes decline cleanly.
        var wrongKey = partitionedExchange(new PlanNodeId("wrong_key"), LOCAL, rows, ImmutableList.of(SECOND));
        assertThat(prepare(TEST_SESSION, fragment(new RowNumberNode(id, wrongKey, ImmutableList.of(FIRST), false, number, Optional.empty()))))
                .isEqualTo(new Declined("Single stream required above exchange wrong_key"));
        assertThat(prepare(TEST_SESSION, PLAN_FRAGMENT.withRoot(new RowNumberNode(id, PLAN_FRAGMENT.getRoot(), ImmutableList.of(SYMBOL), false, number, Optional.empty()))))
                .isEqualTo(new Declined("Single stream required above scan tableScan"));
        var unsupported = new Declined("Unsupported RowNumberNode at number");
        assertThat(prepare(TEST_SESSION, fragment(new RowNumberNode(id, rows, ImmutableList.of(SYMBOL), false, number, Optional.empty())))).isEqualTo(unsupported);
        assertThat(prepare(TEST_SESSION, fragment(new RowNumberNode(id, rows, ImmutableList.of(), false, new Symbol(VARCHAR, "bad"), Optional.empty())))).isEqualTo(unsupported);
    }

    static Row row(long first, Long second)
    {
        return new Row(ImmutableList.of(new Constant(BIGINT, first), new Constant(BIGINT, second)));
    }

    @Test
    void testPartitionedOutputRequiresRoutingBeforeBinding()
            throws Exception
    {
        var values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, SECOND), ImmutableList.of(row(7, 10L), row(9, 11L)));
        var scheme = new PartitioningScheme(Partitioning.create(FIXED_HASH_DISTRIBUTION, ImmutableList.of(FIRST)), ImmutableList.of(SECOND, FIRST, SECOND));
        var fragment = fragment(values, scheme);
        assertThat(prepare(TEST_SESSION, fragment)).isEqualTo(new Declined("Missing output bucket mapping"));
        assertThat(prepare(TEST_SESSION, fragment.withOutputPartitioning(Optional.empty(), OptionalInt.of(2)))).isEqualTo(new Declined("Missing output bucket mapping"));
        assertThat(prepare(TEST_SESSION, fragment(values, new PartitioningScheme(Partitioning.create(SOURCE_DISTRIBUTION, ImmutableList.of()), values.getOutputSymbols()))))
                .isEqualTo(new Declined("Unsupported output partitioning: SOURCE"));
        var mapped = fragment.withOutputPartitioning(Optional.of(new int[] {0, 0}), OptionalInt.empty());
        assertThat(prepare(TEST_SESSION, mapped)).isInstanceOf(Prepared.class);
        assertThat(prepare(TEST_SESSION, fragment.withOutputPartitioning(Optional.of(new int[] {0, 0}), OptionalInt.of(2)))).isInstanceOf(Prepared.class);
        try (var executor = newSingleThreadScheduledExecutor()) {
            TaskContext task = v2TaskContext(executor, executor, TEST_SESSION);
            PartitionedOutputBuffer buffer = outputBuffer(task);
            var pipeline = getOnlyElement(createTestingV2Planner().bind(task, prepared(task, mapped), buffer).pipelines());
            assertThat(pipeline.sink().name()).isEqualTo("PartitionedOutputSink");
            assertThat(run(task, pipeline)).containsExactly(2);
            Page page = getOnlyElement(pages(buffer));
            assertThat(page.getPositionCount()).isEqualTo(2);
            assertThat(range(0, page.getChannelCount()).mapToLong(i -> BIGINT.getLong(page.getBlock(i), 0))).containsExactly(10L, 7L, 10L);
            assertClosed(task, buffer, List.of(pipeline));
        }
    }

    @Test
    void testFactoryCleanupCompletesBeforeTaskOutputIsSealed()
    {
        var id = new PlanNodeId("empty");
        var closed = new AtomicInteger();
        var status = new AtomicReference<PipelinePlan>();
        var source = new EndpointFactory<Source>(0, id, "source", _ -> _ -> {}, closed::incrementAndGet);
        var sink = new EndpointFactory<Sink>(1, id, "sink", _ -> _ -> true, () -> {
            closed.incrementAndGet();
            assertThat(status.get().isNoMoreDrivers()).isFalse();
            throw new IllegalStateException("output failed");
        });
        var pipeline = new PipelinePlan.Builder().build(0, true, true, Optional.empty(), source, sink, OptionalInt.of(1));
        status.set(pipeline);
        assertThat(pipeline.isNoMoreDrivers()).isFalse();
        assertThatThrownBy(pipeline::noMoreDrivers).isInstanceOf(IllegalStateException.class).hasMessage("output failed");
        assertThat(pipeline.isNoMoreDrivers()).isTrue();
        pipeline.noMoreDrivers();
        assertThat(closed).hasValue(2);
    }

    @Test
    void testUnnestShapes()
            throws Exception
    {
        ArrayType bigintArray = new ArrayType(BIGINT);
        MapType mapType = new MapType(VARCHAR, BIGINT, TESTING_TYPE_MANAGER.getTypeOperators());
        RowType rowType = RowType.anonymousRow(BIGINT, VARCHAR);
        ArrayType arrayOfRows = new ArrayType(rowType);
        ArrayType nestedArray = new ArrayType(bigintArray);

        Symbol id = new Symbol(BIGINT, "id");
        Symbol arr = new Symbol(bigintArray, "arr");
        Symbol map = new Symbol(mapType, "map");
        Symbol rows = new Symbol(arrayOfRows, "rows");
        Symbol nested = new Symbol(nestedArray, "nested");
        Symbol ord = new Symbol(BIGINT, "ord");
        ValuesNode source = new ValuesNode(
                new PlanNodeId("values"),
                ImmutableList.of(id, arr, map, rows, nested),
                ImmutableList.of(
                        new Row(ImmutableList.of(
                                new Constant(BIGINT, 1L),
                                new Constant(bigintArray, arrayBlockOf(BIGINT, 10L)),
                                new Constant(mapType, sqlMapOf(VARCHAR, BIGINT, ImmutableMap.of("k", 20L))),
                                new Constant(arrayOfRows, arrayBlockOf(rowType, ImmutableList.of(30L, "r"))),
                                new Constant(nestedArray, arrayBlockOf(bigintArray, ImmutableList.of(40L))))),
                        new Row(ImmutableList.of(
                                new Constant(BIGINT, 2L),
                                new Constant(bigintArray, arrayBlockOf(BIGINT)),
                                new Constant(mapType, null),
                                new Constant(arrayOfRows, null),
                                new Constant(nestedArray, null)))));

        List<UnnestNode.Mapping> mappings = ImmutableList.of(
                new UnnestNode.Mapping(arr, ImmutableList.of(new Symbol(BIGINT, "a"))),
                new UnnestNode.Mapping(map, ImmutableList.of(new Symbol(VARCHAR, "mk"), new Symbol(BIGINT, "mv"))),
                new UnnestNode.Mapping(rows, ImmutableList.of(new Symbol(BIGINT, "r0"), new Symbol(VARCHAR, "r1"))),
                new UnnestNode.Mapping(nested, ImmutableList.of(new Symbol(bigintArray, "n"))));

        // INNER, LEFT, RIGHT, and FULL all prepare and bind UnnestOperator; LEFT and FULL pad the empty row.
        for (JoinType joinType : List.of(INNER, LEFT, RIGHT, FULL)) {
            UnnestNode unnest = new UnnestNode(new PlanNodeId("unnest"), source, ImmutableList.of(id), mappings, Optional.of(ord), joinType);
            PlanFragment fragment = fragment(unnest);
            assertThat(prepare(TEST_SESSION, fragment)).isInstanceOf(Prepared.class);
            try (var executor = newSingleThreadScheduledExecutor()) {
                TaskContext task = v2TaskContext(executor, executor, TEST_SESSION);
                PartitionedOutputBuffer buffer = outputBuffer(task);
                V2LocalExecutionPlan plan = createTestingV2Planner().bind(task, prepared(task, fragment), buffer);
                PipelinePlan pipeline = getOnlyElement(plan.pipelines());
                assertThat(pipeline.operators()).extracting(OperatorFactory::name).containsExactly("UnnestOperator");
                run(task, pipeline);
                Page page = getOnlyElement(pages(buffer));
                boolean outer = joinType == LEFT || joinType == FULL;
                assertThat(page.getPositionCount()).isEqualTo(outer ? 2 : 1);
                assertThat(BIGINT.getLong(page.getBlock(7), 0)).isOne();
                if (outer) {
                    assertThat(BIGINT.getLong(page.getBlock(0), 1)).isEqualTo(2L);
                    assertThat(page.getBlock(1).isNull(1)).isTrue();
                    assertThat(page.getBlock(7).isNull(1)).isTrue();
                }
                assertClosed(task, buffer, plan.pipelines());
            }
        }

        // Malformed shapes decline cleanly.
        assertThat(prepare(TEST_SESSION, fragment(new UnnestNode(
                new PlanNodeId("u1"), source, ImmutableList.of(id), mappings, Optional.of(new Symbol(VARCHAR, "bad_ord")), INNER))))
                .isEqualTo(new Declined("Unsupported UnnestNode at u1"));
        assertThat(prepare(TEST_SESSION, fragment(new UnnestNode(
                new PlanNodeId("u2"), source, ImmutableList.of(id), ImmutableList.of(new UnnestNode.Mapping(id, ImmutableList.of(new Symbol(BIGINT, "x")))), Optional.empty(), INNER))))
                .isEqualTo(new Declined("Unsupported UnnestNode at u2"));
        assertThat(prepare(TEST_SESSION, fragment(new UnnestNode(
                new PlanNodeId("u3"), source, ImmutableList.of(id), ImmutableList.of(new UnnestNode.Mapping(rows, ImmutableList.of(new Symbol(BIGINT, "only_one")))), Optional.empty(), INNER))))
                .isEqualTo(new Declined("Unsupported UnnestNode at u3"));
        assertThat(prepare(TEST_SESSION, fragment(new UnnestNode(
                new PlanNodeId("u4"), source, ImmutableList.of(id), ImmutableList.of(new UnnestNode.Mapping(map, ImmutableList.of(new Symbol(BIGINT, "wrong_k"), new Symbol(BIGINT, "v")))), Optional.empty(), INNER))))
                .isEqualTo(new Declined("Unsupported UnnestNode at u4"));
        assertThat(prepare(TEST_SESSION, fragment(new UnnestNode(
                new PlanNodeId("u5"), source, ImmutableList.of(id), ImmutableList.of(new UnnestNode.Mapping(arr, ImmutableList.of(id))), Optional.empty(), INNER))))
                .isEqualTo(new Declined("Unsupported UnnestNode at u5"));
    }

    @FunctionalInterface
    interface PageSourceFactory
    {
        ConnectorPageSource create(List<ColumnHandle> columns, DynamicFilter dynamicFilter, MemoryContext memory);
    }

    static V2LocalExecutionPlanner pageSourcePlanner(PageSourceFactory factory)
    {
        return createTestingV2Planner(pageSourceProvider(factory));
    }

    static TestingPageSourceProvider pageSourceProvider(PageSourceFactory factory)
    {
        return new TestingPageSourceProvider()
        {
            @Override
            public ConnectorPageSource createPageSource(
                    ConnectorTransactionHandle transaction,
                    ConnectorSession session,
                    ConnectorSplit split,
                    ConnectorTableHandle table,
                    Optional<ConnectorTableCredentials> credentials,
                    List<ColumnHandle> columns,
                    DynamicFilter dynamicFilter,
                    MemoryContext memory)
            {
                return factory.create(columns, dynamicFilter, memory);
            }
        };
    }

    static Prepared prepared(TaskContext task, PlanFragment fragment)
    {
        return switch (prepare(task.getSession(), fragment)) {
            case Declined(String reason) -> throw new AssertionError(reason);
            case Prepared prepared -> prepared;
        };
    }

    private static ExchangeNode hashUnion(PlanNodeId id, List<PlanNode> sources, List<Symbol> keys, List<Symbol> outputs)
    {
        return partitionedExchange(id, LOCAL, sources, sources.stream().map(PlanNode::getOutputSymbols).collect(toImmutableList()), keys, outputs);
    }

    private static Page runValues(Session session, PlanFragment fragment)
            throws Exception
    {
        assertThat(prepare(session, fragment)).isInstanceOf(Prepared.class);
        try (var executor = newSingleThreadScheduledExecutor()) {
            TaskContext task = v2TaskContext(executor, executor, session);
            PartitionedOutputBuffer buffer = outputBuffer(task);
            V2LocalExecutionPlan plan = createTestingV2Planner().bind(task, prepared(task, fragment), buffer);
            PipelinePlan pipeline = getOnlyElement(plan.pipelines());
            assertThat(pipeline.source().name()).isEqualTo("ValuesSource");
            assertThat(pipeline.sink().name()).isEqualTo("TaskOutputSink");
            assertThat(run(task, pipeline)).containsExactly(2);
            Page page = getOnlyElement(pages(buffer));
            assertClosed(task, buffer, plan.pipelines());
            return page;
        }
    }

    // Run small, fully buffered pipelines in producer order. Each invocation creates the
    // planned driver population and binds the actual endpoint and native factories.
    static List<Integer> run(TaskContext task, PipelinePlan pipeline)
    {
        var context = task.addPipelineContext(pipeline.getPipelineId(), pipeline.isInputDriver(), pipeline.isOutputDriver(), false);
        ImmutableList.Builder<Integer> counts = ImmutableList.builder();
        try {
            for (int i = 0; i < pipeline.getDriverInstances().orElseThrow(); i++) {
                var driver = context.addDriverContext();
                Driver.run(driver, new TestingControl(), pipeline.source(), pipeline.operators(), pipeline.sink(), Optional.empty(), () -> {});
                counts.add(toIntExact(driver.getV2Accounting().operators().getLast().inputPositions()));
                driver.finished();
            }
            return counts.build();
        }
        finally {
            pipeline.noMoreDrivers();
        }
    }

    static List<Page> pages(PartitionedOutputBuffer buffer)
            throws Exception
    {
        buffer.setNoMorePages();
        var result = buffer.get(BUFFER_ID, 0, BUFFER_SIZE).get(10, SECONDS);
        var deserializer = createTestingPagesSerdeFactory(getExchangeCompressionCodec(TEST_SESSION)).createDeserializer(Optional.empty());
        return result.serializedPages().stream()
                .map(deserializer::deserialize)
                .collect(toImmutableList());
    }

    static class TestingControl
            implements DriverControl
    {
        @Override
        public void checkpoint() {}

        @Override
        public void stopWhen(ListenableFuture<Void> downstreamFinished)
        {
            assertThat(downstreamFinished.isDone()).isFalse();
        }

        @Override
        public void await(ListenableFuture<?> future, BlockedReason reason)
        {
            assertThat(future.isDone()).as("unexpected wait for %s", reason).isTrue();
            getFutureValue(future);
        }

        @Override
        public void observe(ListenableFuture<?> future)
        {
            assertThat(future.isDone()).isTrue();
            getFutureValue(future);
        }
    }

    static PartitionedOutputBuffer outputBuffer(TaskContext task)
    {
        return new PartitionedOutputBuffer(
                task.getTaskId().attemptId(),
                new OutputBufferStateMachine(task.getTaskId(), Runnable::run),
                PipelinedOutputBuffers.createInitial(PARTITIONED)
                        .withBuffer(BUFFER_ID, 0)
                        .withNoMoreBufferIds(),
                BUFFER_SIZE,
                Lazy.from(() -> new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test")),
                Runnable::run);
    }

    static PlanFragment fragment(PlanNode node)
    {
        return fragment(node, new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), node.getOutputSymbols()));
    }

    static PlanFragment fragment(PlanNode node, PartitioningScheme output)
    {
        return fragment(node, output, SINGLE_DISTRIBUTION, ImmutableList.of());
    }

    static PlanFragment fragment(PlanNode node, PartitioningHandle distribution, List<PlanNodeId> sources)
    {
        return fragment(node, new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), node.getOutputSymbols()), distribution, sources);
    }

    static PlanFragment fragment(PlanNode node, PartitioningScheme output, PartitioningHandle distribution, List<PlanNodeId> sources)
    {
        return new PlanFragment(
                new PlanFragmentId("fragment"),
                node,
                ImmutableSet.copyOf(node.getOutputSymbols()),
                distribution,
                OptionalInt.empty(),
                sources,
                output,
                OptionalInt.empty(),
                StatsAndCosts.empty(),
                ImmutableList.of(),
                ImmutableMap.of());
    }
}
