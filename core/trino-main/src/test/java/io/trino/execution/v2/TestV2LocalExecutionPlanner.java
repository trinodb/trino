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
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.cost.StatsAndCosts;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.TestingPageSourceProvider;
import io.trino.execution.buffer.OutputBufferStateMachine;
import io.trino.execution.buffer.PartitionedOutputBuffer;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.v2.V2LocalExecutionPlanner.Declined;
import io.trino.execution.v2.V2LocalExecutionPlanner.Prepared;
import io.trino.memory.context.SimpleLocalMemoryContext;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.Split;
import io.trino.operator.RetryPolicy;
import io.trino.operator.TaskContext;
import io.trino.operator.TestScanFilterAndProjectOperator.SinglePagePageSource;
import io.trino.operator.TestingSourcePage;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.base.util.Lazy;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorPartitioningHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.FixedPageSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.split.EmptySplit;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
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
import io.trino.sql.planner.plan.AdaptivePlanNode;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.testing.MaterializedRow;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.ADAPTIVE_PARTIAL_AGGREGATION_ENABLED;
import static io.trino.SystemSessionProperties.ADAPTIVE_PARTIAL_AGGREGATION_UNIQUE_ROWS_RATIO_THRESHOLD;
import static io.trino.SystemSessionProperties.COLUMNAR_FILTER_EVALUATION_ENABLED;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_ROW_FILTERING;
import static io.trino.SystemSessionProperties.SPILL_ENABLED;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.SystemSessionProperties.getExchangeCompressionCodec;
import static io.trino.block.BlockAssertions.createBooleansBlock;
import static io.trino.block.BlockAssertions.createCharsBlock;
import static io.trino.block.BlockAssertions.createLongDecimalsBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createShortDecimalsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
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
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_FIRST;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.SqlDecimal.decimal;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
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
import static io.trino.sql.planner.plan.AggregationNode.globalAggregation;
import static io.trino.sql.planner.plan.AggregationNode.groupingSets;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPLICATE;
import static io.trino.sql.planner.plan.ExchangeNode.gatheringExchange;
import static io.trino.sql.planner.plan.ExchangeNode.mergingExchange;
import static io.trino.sql.planner.plan.ExchangeNode.partitionedExchange;
import static io.trino.sql.planner.plan.ExchangeNode.replicatedExchange;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static io.trino.util.StructuralTestUtil.arrayBlockOf;
import static io.trino.util.StructuralTestUtil.sqlMapOf;
import static java.lang.Math.toIntExact;
import static java.util.Collections.nCopies;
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

    @ParameterizedTest
    @CsvSource({"sum,18,2,true", "sum,24,4,true", "sum,25,4,false", "sum,38,6,false", "sum,12,2,false", "avg,12,2,false", "count,12,2,false"})
    void testDecimalIntermediateEligibility(String name, int precision, int scale, boolean supported)
    {
        var type = createDecimalType(precision, scale);
        var function = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), name, ImmutableList.of(type));
        var state = new Symbol(name.equals("count") ? BIGINT : VARBINARY, "state");
        var intermediate = new AggregationNode(
                new PlanNodeId("intermediate"),
                new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, state)),
                ImmutableMap.of(state, aggregate(function, state)),
                singleGroupingSet(ImmutableList.of(FIRST)),
                ImmutableList.of(),
                Step.INTERMEDIATE,
                Optional.empty());
        var fragment = fragment(intermediate);
        assertThat(prepare(TEST_SESSION, fragment)).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment, intermediate)).isEqualTo(supported);
    }

    @Test
    void testBatchGroupIdWithScanFilterAndLimit()
            throws Exception
    {
        var a = new Symbol(BIGINT, "a");
        var b = new Symbol(BIGINT, "b");
        var adjusted = new Symbol(BIGINT, "adjusted");
        var groupId = new Symbol(BIGINT, "group_id");
        var columns = ImmutableList.of(FIRST, SECOND, SYMBOL);
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var scan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(TABLE_SCAN_NODE_ID).setSymbols(columns).setAssignmentsForSymbols(columns));
        var filter = new FilterNode(new PlanNodeId("filter"), scan, comparison(EQUAL, SYMBOL.toSymbolReference(), new Constant(BIGINT, 1L)));
        List<List<Symbol>> sets = ImmutableList.of(ImmutableList.of(a), ImmutableList.of(a, b), ImmutableList.of());
        var groups = new GroupIdNode(new PlanNodeId("groups"), filter, sets, ImmutableMap.of(a, FIRST, b, SECOND), ImmutableList.of(FIRST), groupId);
        var project = new ProjectNode(new PlanNodeId("project"), groups, Assignments.builder()
                .putIdentity(a)
                .put(adjusted, new Coalesce(b.toSymbolReference(), new Constant(BIGINT, -1L)))
                .putIdentity(FIRST)
                .putIdentity(groupId)
                .build());
        var page = new TestingSourcePage(
                3,
                createLongsBlock(10L, 11L, 12L),
                createLongsBlock(100L, 200L, null),
                createLongsBlock(1L, 0L, 1L));
        var planner = pageSourcePlanner((_, _, _) -> new SinglePagePageSource(page));

        var fragment = fragment(project, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID));
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, TEST_SESSION);
            var buffer = outputBuffer(task);
            var pipeline = getOnlyElement(planner.bind(task, prepared(task, fragment), buffer).pipelines());
            var driver = task.addPipelineContext(pipeline.getPipelineId(), true, true, true).addDriverContext(1);
            Driver.run(driver, new TestingControl(), pipeline.source(), pipeline.operators(), pipeline.sink(), Optional.of(SPLIT.split()), pipeline::noMoreDrivers);
            driver.finished();
            assertThat(driver.getV2Accounting().operators()).extracting(V2OperatorStats::operatorType)
                    .containsExactly("TableScanBatchSource", "FilterOperator", "GroupIdOperator", "ProjectOperator", "TaskOutputSink");
            assertThat(driver.getV2Accounting().operators().get(2).inputPositions()).isEqualTo(2L);
            assertThat(driver.getV2Accounting().operators().get(2).outputPositions()).isEqualTo(6L);
            assertThat(toMaterializedResult(ImmutableList.of(BIGINT, BIGINT, BIGINT, BIGINT), pages(buffer)).getMaterializedRows())
                    .extracting(MaterializedRow::getFields)
                    .containsExactlyInAnyOrder(
                            Arrays.asList(10L, -1L, 10L, 0L),
                            Arrays.asList(10L, 100L, 10L, 1L),
                            Arrays.asList(null, -1L, 10L, 2L),
                            Arrays.asList(12L, -1L, 12L, 0L),
                            Arrays.asList(12L, -1L, 12L, 1L),
                            Arrays.asList(null, -1L, 12L, 2L));
            assertClosed(task, buffer, List.of(pipeline));
        }

        // A limit above GroupId stops replication mid-expansion without leaking memory.
        var limited = new LimitNode(new PlanNodeId("limit"), project, 4, true);
        var limitedFragment = fragment(limited, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID));
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, TEST_SESSION);
            var buffer = outputBuffer(task);
            var pipeline = getOnlyElement(planner.bind(task, prepared(task, limitedFragment), buffer).pipelines());
            var driver = task.addPipelineContext(pipeline.getPipelineId(), true, true, true).addDriverContext(1);
            Driver.run(driver, new TestingControl(), pipeline.source(), pipeline.operators(), pipeline.sink(), Optional.of(SPLIT.split()), pipeline::noMoreDrivers);
            driver.finished();
            assertThat(driver.getV2Accounting().operators()).extracting(V2OperatorStats::operatorType)
                    .containsExactly("TableScanBatchSource", "FilterOperator", "GroupIdOperator", "ProjectOperator", "LimitOperator", "TaskOutputSink");
            assertThat(toMaterializedResult(ImmutableList.of(BIGINT, BIGINT, BIGINT, BIGINT), pages(buffer)).getMaterializedRows()).hasSize(4);
            assertClosed(task, buffer, List.of(pipeline));
        }
    }

    private static AggregationNode groupingSetsPartial(Type idType)
    {
        var count = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "count", ImmutableList.of());
        var id = new Symbol(idType, "group_id");
        var groups = new GroupIdNode(
                new PlanNodeId("expand"),
                PLAN_FRAGMENT.getRoot(),
                ImmutableList.of(ImmutableList.of(FIRST), ImmutableList.of(), ImmutableList.of(SECOND), ImmutableList.of()),
                ImmutableMap.of(FIRST, SYMBOL, SECOND, SYMBOL),
                ImmutableList.of(),
                id);
        // GroupId emits [first, second, id]. Both grand totals must put the ID in output channel 1.
        return new AggregationNode(
                new PlanNodeId("partial"),
                groups,
                ImmutableMap.of(new Symbol(BIGINT, "state"), aggregate(count)),
                groupingSets(ImmutableList.of(SECOND, id, FIRST), 4, ImmutableSet.of(1, 3)),
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.of(id));
    }

    private static AggregationNode decimalGroupingSetsPartial(Type amount)
    {
        var price = new Symbol(amount, "price");
        var profit = new Symbol(amount, "profit");
        var sum = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "sum", ImmutableList.of(amount));
        // GroupId emits price before profit. The states cross the exchange in the opposite order.
        return rollupPartial(
                ImmutableList.of(FIRST, SECOND),
                ImmutableList.of(price, profit),
                ImmutableMap.of(new Symbol(VARBINARY, "profit_state"), aggregate(sum, profit), new Symbol(VARBINARY, "price_state"), aggregate(sum, price)));
    }

    private static AggregationNode rollupPartial(List<Symbol> columns, List<Symbol> arguments, Map<Symbol, Aggregation> calls)
    {
        var inputs = ImmutableList.<Symbol>builder().addAll(columns).addAll(arguments).build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var scan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(TABLE_SCAN_NODE_ID).setSymbols(inputs).setAssignmentsForSymbols(inputs));
        var id = new Symbol(BIGINT, "group_id");
        var sets = range(0, columns.size() + 1).mapToObj(size -> columns.subList(0, size)).collect(toImmutableList());
        var mapping = ImmutableMap.<Symbol, Symbol>builder();
        columns.forEach(column -> mapping.put(column, column));
        var groups = new GroupIdNode(new PlanNodeId("expand"), scan, sets, mapping.buildOrThrow(), arguments, id);
        var keys = ImmutableList.<Symbol>builder().addAll(columns).add(id).build();
        return new AggregationNode(
                new PlanNodeId("partial"),
                groups,
                calls,
                groupingSets(keys, sets.size(), ImmutableSet.of(0)),
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.of(id));
    }

    private static PlanFragment groupingSetsProducer(AggregationNode partial, List<Symbol> hashKeys)
    {
        var output = new PartitioningScheme(Partitioning.create(FIXED_HASH_DISTRIBUTION, hashKeys), partial.getOutputSymbols());
        return fragment(partial, output, PLAN_FRAGMENT.getPartitioning(), ImmutableList.of(TABLE_SCAN_NODE_ID))
                .withOutputPartitioning(Optional.of(new int[] {0, 0}), OptionalInt.empty());
    }

    private static AggregationNode groupingSetsFinal(AggregationNode partial)
    {
        var remote = new RemoteSourceNode(new PlanNodeId("remote"), new PlanFragmentId("input"), partial.getOutputSymbols(), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var calls = ImmutableMap.<Symbol, Aggregation>builder();
        partial.getAggregations().forEach((state, call) -> {
            var function = call.getResolvedFunction();
            calls.put(new Symbol(function.signature().getReturnType(), state.name() + "_result"), aggregate(function, state));
        });
        return AggregationNode.builderFrom(partial)
                .setId(new PlanNodeId("final"))
                .setSource(partitionedExchange(new PlanNodeId("hash"), LOCAL, remote, partial.getGroupingKeys()))
                .setAggregations(calls.buildOrThrow())
                .setStep(Step.FINAL)
                .build();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testGroupingSetDefaultsRequireDriver(boolean scheduleSplit)
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var partial = groupingSetsPartial(BIGINT);
        var planner = createTestingV2Planner();
        try (var executor = newSingleThreadScheduledExecutor()) {
            var split = new Split(TEST_CATALOG_HANDLE, new EmptySplit(TEST_CATALOG_HANDLE));
            var states = runGroupingSetsScan(v2TaskContext(executor, executor, session), planner, partial, scheduleSplit ? Optional.of(split) : Optional.empty());
            if (!scheduleSplit) {
                assertThat(states).isEmpty();
                return;
            }
            assertGroupingSetDefaults(states);
            // Merge two empty partials. Idle FINAL readers must emit nothing.
            var next = v2TaskContext(executor, executor, session);
            assertGroupingSetDefaults(mergeGroupingSets(next, planner, groupingSetsFinal(partial), 2, getOnlyElement(states), getOnlyElement(states)));
        }
    }

    private static List<Page> runGroupingSetsScan(TaskContext task, V2LocalExecutionPlanner planner, AggregationNode partial, Optional<Split> split)
            throws Exception
    {
        var producer = groupingSetsProducer(partial, partial.getGroupingKeys());
        var buffer = outputBuffer(task);
        var pipeline = getOnlyElement(planner.bind(task, prepared(task, producer), buffer).pipelines());
        assertThat(pipeline.operators()).extracting(OperatorFactory::planNodeId).containsExactly(partial.getSource().getId(), partial.getId());
        assertThat(pipeline.sink().name()).isEqualTo("PartitionedOutputSink");
        if (split.isPresent()) {
            var driver = task.addPipelineContext(pipeline.getPipelineId(), true, true, true).addDriverContext(1);
            Driver.run(driver, new TestingControl(), pipeline.source(), pipeline.operators(), pipeline.sink(), split, pipeline::noMoreDrivers);
            driver.finished();
            assertThat(driver.getMemoryUsage()).isZero();
        }
        else {
            pipeline.noMoreDrivers();
        }
        var states = pages(buffer);
        assertClosed(task, buffer, List.of(pipeline));
        return states;
    }

    private static List<Page> mergeGroupingSets(TaskContext task, V2LocalExecutionPlanner planner, AggregationNode result, int expectedRows, Page... states)
            throws Exception
    {
        var consumer = fragment(result, FIXED_HASH_DISTRIBUTION, ImmutableList.of());
        var output = outputBuffer(task);
        var plan = planner.bind(task, prepared(task, consumer), output);
        var input = plan.pipelines().getFirst();
        var readers = plan.pipelines().getLast();
        assertThat(plan.pipelines()).extracting(candidate -> candidate.getDriverInstances().orElseThrow()).containsExactly(4, 4);
        runRemoteInput(task, input, states);
        assertThat(run(task, readers).stream().mapToInt(Integer::intValue).sum()).isEqualTo(expectedRows);
        var rows = pages(output);
        assertClosed(task, output, plan.pipelines());
        return rows;
    }

    private static void assertGroupingSetDefaults(List<Page> pages)
    {
        var rows = ImmutableList.<List<Object>>builder();
        for (Page page : pages) {
            for (int i = 0; i < page.getPositionCount(); i++) {
                int position = i;
                rows.add(range(0, page.getChannelCount()).mapToObj(channel -> BIGINT.getObjectValue(page.getBlock(channel), position)).toList());
            }
        }
        assertThat(rows.build()).containsExactlyInAnyOrder(Arrays.asList(null, 1L, null, 0L), Arrays.asList(null, 3L, null, 0L));
    }

    private static V2LocalExecutionPlanner fixedPagePlanner(Page page)
    {
        return pageSourcePlanner((_, _, memory) -> new FixedPageSource(ImmutableList.of(page), memory));
    }

    @Test
    void testGroupingSetDecimalChannels()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var partial = decimalGroupingSetsPartial(createDecimalType(7, 2));
        var result = groupingSetsFinal(partial);
        var planner = fixedPagePlanner(new Page(
                createLongsBlock(null, 1L, null),
                createLongsBlock(10, 20, 30),
                createLongsBlock(1000L, -200L, null),
                createLongsBlock(125L, null, -25L)));
        try (var executor = newSingleThreadScheduledExecutor()) {
            assertThat(runGroupingSetsScan(v2TaskContext(executor, executor, session), planner, partial, Optional.empty())).isEmpty();
            var split = new Split(TEST_CATALOG_HANDLE, new EmptySplit(TEST_CATALOG_HANDLE));
            var empty = getOnlyElement(runGroupingSetsScan(v2TaskContext(executor, executor, session), planner, partial, Optional.of(split)));
            assertThat(empty.getPositionCount()).isOne();
            assertThat(BIGINT.getObjectValue(empty.getBlock(2), 0)).isEqualTo(0L);
            assertThat(empty.getBlock(3).isNull(0)).isTrue();
            assertThat(empty.getBlock(4).isNull(0)).isTrue();

            var states = runGroupingSetsScan(v2TaskContext(executor, executor, session), planner, partial, Optional.of(SPLIT.split()));
            var merged = mergeGroupingSets(v2TaskContext(executor, executor, session), planner, result, 6, getOnlyElement(states), empty);
            var total = createDecimalType(38, 2);
            assertThat(toMaterializedResult(ImmutableList.of(BIGINT, BIGINT, BIGINT, total, total), merged).getMaterializedRows()).satisfiesExactlyInAnyOrder(
                    row -> assertThat(row.getFields()).containsExactly(null, null, 0L, decimal("1.00", total), decimal("8.00", total)),
                    row -> assertThat(row.getFields()).containsExactly(null, null, 1L, decimal("1.00", total), decimal("10.00", total)),
                    row -> assertThat(row.getFields()).containsExactly(1L, null, 1L, null, decimal("-2.00", total)),
                    row -> assertThat(row.getFields()).containsExactly(null, 10L, 2L, decimal("1.25", total), decimal("10.00", total)),
                    row -> assertThat(row.getFields()).containsExactly(1L, 20L, 2L, null, decimal("-2.00", total)),
                    row -> assertThat(row.getFields()).containsExactly(null, 30L, 2L, decimal("-0.25", total), null));
        }
    }

    @Test
    void testGroupingSetAverageChannels()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var item = createCharType(16);
        var region = createCharType(2);
        var amount = createDecimalType(7, 2);
        var listPrice = new Symbol(amount, "list_price");
        var salesPrice = new Symbol(amount, "sales_price");
        var coupon = new Symbol(amount, "coupon");
        var quantity = new Symbol(BIGINT, "quantity");
        var metadata = PLANNER_CONTEXT.getMetadata();
        var coercion = getCharVarcharCoercion(session);
        var priceAverage = metadata.resolveBuiltinFunction(coercion, "avg", ImmutableList.of(amount));
        var quantityAverage = metadata.resolveBuiltinFunction(coercion, "avg", ImmutableList.of(BIGINT));
        var quantityState = RowType.anonymousRow(DOUBLE, BIGINT);
        var partial = rollupPartial(
                ImmutableList.of(new Symbol(item, "item"), new Symbol(region, "region")),
                ImmutableList.of(listPrice, salesPrice, coupon, quantity),
                ImmutableMap.of(
                        new Symbol(quantityState, "quantity_state"), aggregate(quantityAverage, quantity),
                        new Symbol(VARBINARY, "list_state"), aggregate(priceAverage, listPrice),
                        new Symbol(VARBINARY, "coupon_state"), aggregate(priceAverage, coupon),
                        new Symbol(VARBINARY, "sales_state"), aggregate(priceAverage, salesPrice)));
        var result = groupingSetsFinal(partial);
        var types = ImmutableList.<Type>of(item, region, BIGINT, DOUBLE, amount, amount, amount);
        assertThat(result.getOutputSymbols()).extracting(Symbol::type).isEqualTo(types);

        // The null key receives two values from the first split and one from the second.
        var first = fixedPagePlanner(new Page(
                createCharsBlock(item, Arrays.asList(null, null)),
                createCharsBlock(region, Arrays.asList(null, null)),
                createLongsBlock(100, 300),
                createLongsBlock(1000, 1400),
                createLongsBlock(-100, -101),
                createLongsBlock(1, 3)));
        var second = fixedPagePlanner(new Page(
                createCharsBlock(item, Arrays.asList(null, "B", "C")),
                createCharsBlock(region, Arrays.asList(null, "CA", "TN")),
                createLongsBlock(1100L, null, null),
                createLongsBlock(3000L, 600L, null),
                createLongsBlock(null, null, null),
                createLongsBlock(8L, null, null)));
        try (var executor = newSingleThreadScheduledExecutor()) {
            var planner = createTestingV2Planner();
            assertThat(runGroupingSetsScan(v2TaskContext(executor, executor, session), planner, partial, Optional.empty())).isEmpty();
            var split = new Split(TEST_CATALOG_HANDLE, new EmptySplit(TEST_CATALOG_HANDLE));
            var empty = getOnlyElement(runGroupingSetsScan(v2TaskContext(executor, executor, session), planner, partial, Optional.of(split)));
            assertThat(empty.getPositionCount()).isOne();
            assertThat(BIGINT.getObjectValue(empty.getBlock(2), 0)).isEqualTo(0L);
            assertThat(quantityState.getObjectValue(empty.getBlock(3), 0)).isEqualTo(ImmutableList.of(0.0, 0L));
            for (int channel = 4; channel < 7; channel++) {
                assertThat(empty.getBlock(channel).isNull(0)).isTrue();
            }
            var defaults = mergeGroupingSets(v2TaskContext(executor, executor, session), planner, result, 1, empty, empty);
            assertThat(toMaterializedResult(types, defaults).getMaterializedRows()).singleElement().satisfies(
                    row -> assertThat(row.getFields()).containsExactly(null, null, 0L, null, null, null, null));

            var firstStates = getOnlyElement(runGroupingSetsScan(v2TaskContext(executor, executor, session), first, partial, Optional.of(SPLIT.split())));
            var secondStates = getOnlyElement(runGroupingSetsScan(v2TaskContext(executor, executor, session), second, partial, Optional.of(SPLIT.split())));
            assertThat(firstStates.getPositionCount()).isEqualTo(3);
            assertThat(secondStates.getPositionCount()).isEqualTo(7);
            var merged = mergeGroupingSets(v2TaskContext(executor, executor, session), planner, result, 7, firstStates, secondStates, empty);
            String b = "B" + " ".repeat(15);
            String c = "C" + " ".repeat(15);
            assertThat(toMaterializedResult(types, merged).getMaterializedRows()).satisfiesExactlyInAnyOrder(
                    row -> assertThat(row.getFields()).containsExactly(null, null, 0L, 4.0, decimal("5.00", amount), decimal("-1.01", amount), decimal("15.00", amount)),
                    row -> assertThat(row.getFields()).containsExactly(null, null, 1L, 4.0, decimal("5.00", amount), decimal("-1.01", amount), decimal("18.00", amount)),
                    row -> assertThat(row.getFields()).containsExactly(null, null, 2L, 4.0, decimal("5.00", amount), decimal("-1.01", amount), decimal("18.00", amount)),
                    row -> assertThat(row.getFields()).containsExactly(b, null, 1L, null, null, null, decimal("6.00", amount)),
                    row -> assertThat(row.getFields()).containsExactly(b, "CA", 2L, null, null, null, decimal("6.00", amount)),
                    row -> assertThat(row.getFields()).containsExactly(c, null, 1L, null, null, null, null),
                    row -> assertThat(row.getFields()).containsExactly(c, "TN", 2L, null, null, null, null));
        }
    }

    @Test
    void testGroupingSetsPreflight()
    {
        var partial = groupingSetsPartial(BIGINT);
        var keys = partial.getGroupingKeys();
        var groups = (GroupIdNode) partial.getSource();
        var state = getOnlyElement(partial.getAggregations().keySet());
        var count = getOnlyElement(partial.getAggregations().values()).getResolvedFunction();
        var metadata = PLANNER_CONTEXT.getMetadata();
        var coercion = getCharVarcharCoercion(TEST_SESSION);
        var countColumn = metadata.resolveBuiltinFunction(coercion, "count", ImmutableList.of(BIGINT));
        var sum = metadata.resolveBuiltinFunction(coercion, "sum", ImmutableList.of(BIGINT));
        var masked = new Aggregation(count, ImmutableList.of(), false, Optional.empty(), Optional.empty(), Optional.of(new Symbol(BOOLEAN, "mask")));
        var producer = groupingSetsProducer(partial, keys);
        var declined = new Declined("Unsupported AggregationNode at partial");
        var spill = Session.builder(TEST_SESSION).setSystemProperty(SPILL_ENABLED, "true").build();
        assertThat(prepare(TEST_SESSION, producer)).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, producer, partial)).isTrue();
        assertThat(prepare(spill, producer)).isInstanceOf(Prepared.class);
        var reversedProducer = groupingSetsProducer(partial, keys.reversed());
        assertThat(prepare(TEST_SESSION, reversedProducer)).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, reversedProducer, partial)).isFalse();
        var wrongId = groupingSetsPartial(INTEGER);
        assertThat(prepare(TEST_SESSION, groupingSetsProducer(wrongId, wrongId.getGroupingKeys()))).isEqualTo(declined);
        var missingColumn = new GroupIdNode(groups.getId(), groups.getSource(), groups.getGroupingSets(), ImmutableMap.of(FIRST, SYMBOL), ImmutableList.of(), groups.getGroupIdSymbol());
        assertThat(prepare(TEST_SESSION, producer.withRoot(partial.replaceChildren(ImmutableList.of(missingColumn))))).isEqualTo(new Declined("Unsupported GroupIdNode at expand"));
        for (var invalid : ImmutableList.of(
                AggregationNode.builderFrom(partial).setStep(Step.SINGLE).build(),
                AggregationNode.builderFrom(partial).setGroupIdSymbol(Optional.empty()).build(),
                AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(state, masked)).build())) {
            assertThat(prepare(TEST_SESSION, groupingSetsProducer(invalid, keys))).isEqualTo(declined);
        }
        for (var generalOnly : ImmutableList.of(
                AggregationNode.builderFrom(partial).setGroupIdSymbol(Optional.of(FIRST)).build(),
                AggregationNode.builderFrom(partial).setGroupingSets(groupingSets(keys, 4, ImmutableSet.of())).build(),
                AggregationNode.builderFrom(partial).setGroupingSets(groupingSets(keys, 4, ImmutableSet.of(0, 3))).build(),
                AggregationNode.builderFrom(partial).setGroupingSets(groupingSets(keys, 5, ImmutableSet.of(1, 3))).build(),
                AggregationNode.builderFrom(partial).setSource(groups.getSource()).build(),
                AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(state, aggregate(sum, FIRST))).build(),
                AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(state, aggregate(countColumn, FIRST))).build(),
                AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(new Symbol(INTEGER, "state"), aggregate(count))).build())) {
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, groupingSetsProducer(generalOnly, keys), generalOnly)).isFalse();
        }

        var result = groupingSetsFinal(partial);
        var exchange = (ExchangeNode) result.getSource();
        var remote = (RemoteSourceNode) getOnlyElement(exchange.getSources());
        var child = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), remote.getOutputSymbols(), Optional.empty(), GATHER, RetryPolicy.NONE);
        var consumer = fragment(result, FIXED_HASH_DISTRIBUTION, ImmutableList.of());
        var unsupported = new Declined("Unsupported AggregationNode at final");
        assertThat(prepare(TEST_SESSION, consumer)).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, consumer, result)).isTrue();
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(result), result)).isFalse();
        assertThat(prepare(TEST_SESSION, fragment(groupingSetsFinal(wrongId), FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isEqualTo(unsupported);
        assertThat(prepare(spill, consumer)).isInstanceOf(Prepared.class);
        for (var invalid : ImmutableList.of(
                AggregationNode.builderFrom(result).setGroupIdSymbol(Optional.empty()).build(),
                AggregationNode.builderFrom(result).setGroupingSets(groupingSets(keys, 4, ImmutableSet.of(-1))).build(),
                AggregationNode.builderFrom(result).setGroupingSets(groupingSets(keys, 4, ImmutableSet.of(4))).build())) {
            assertThat(prepare(TEST_SESSION, consumer.withRoot(invalid))).isEqualTo(unsupported);
        }
        assertThat(prepare(TEST_SESSION, consumer.withRoot(result.replaceChildren(ImmutableList.of(remote)))))
                .isEqualTo(new Declined("Single stream required above remote source " + remote.getId()));
        for (var generalOnly : ImmutableList.of(
                AggregationNode.builderFrom(result).setStep(Step.INTERMEDIATE).build(),
                AggregationNode.builderFrom(result).setAggregations(ImmutableMap.of(SYMBOL, aggregate(count, FIRST))).build(),
                AggregationNode.builderFrom(result).setAggregations(ImmutableMap.of(SYMBOL, aggregate(count, new Symbol(INTEGER, "state")))).build(),
                AggregationNode.builderFrom(result).setAggregations(ImmutableMap.of(SYMBOL, aggregate(countColumn, state))).build(),
                result.replaceChildren(ImmutableList.of(gatheringExchange(exchange.getId(), LOCAL, remote))),
                result.replaceChildren(ImmutableList.of(partitionedExchange(exchange.getId(), LOCAL, remote, keys.reversed()))),
                result.replaceChildren(ImmutableList.of(partitionedExchange(exchange.getId(), LOCAL, remote, ImmutableList.of(SECOND, FIRST)))),
                result.replaceChildren(ImmutableList.of(exchange.replaceChildren(ImmutableList.of(child)))))) {
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, consumer.withRoot(generalOnly), (AggregationNode) generalOnly)).isFalse();
        }
        var single = new LimitNode(new PlanNodeId("limit"), result, 1, false);
        assertThat(prepare(TEST_SESSION, consumer.withRoot(single))).isEqualTo(new Declined("Single stream required above exchange hash"));
    }

    @Test
    void testWideDecimalRollup()
    {
        var text = createCharType(50);
        List<Type> types = ImmutableList.of(text, text, text, text, INTEGER, INTEGER, INTEGER, createCharType(16));
        List<Symbol> columns = range(0, types.size()).mapToObj(i -> new Symbol(types.get(i), "key_" + i)).collect(toImmutableList());
        var amount = new Symbol(createDecimalType(17, 2), "amount");
        var sum = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "sum", ImmutableList.of(amount.type()));
        var partial = rollupPartial(columns, ImmutableList.of(amount), ImmutableMap.of(new Symbol(VARBINARY, "state"), aggregate(sum, amount)));
        assertThat(prepare(TEST_SESSION, groupingSetsProducer(partial, partial.getGroupingKeys()))).isInstanceOf(Prepared.class);
        assertThat(prepare(TEST_SESSION, fragment(groupingSetsFinal(partial), FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);
    }

    @Test
    void testGroupingSetDecimalPreflight()
    {
        var amount = createDecimalType(7, 2);
        var partial = decimalGroupingSetsPartial(amount);
        var keys = partial.getGroupingKeys();
        var groups = (GroupIdNode) partial.getSource();
        var profit = groups.getAggregationArguments().getLast();
        var price = groups.getAggregationArguments().getFirst();
        var states = ImmutableList.copyOf(partial.getAggregations().keySet());
        var first = states.getFirst();
        var second = states.getLast();
        var sum = partial.getAggregations().get(first).getResolvedFunction();
        var metadata = PLANNER_CONTEXT.getMetadata();
        var coercion = getCharVarcharCoercion(TEST_SESSION);
        var avg = metadata.resolveBuiltinFunction(coercion, "avg", ImmutableList.of(amount));
        var wrongInput = metadata.resolveBuiltinFunction(coercion, "sum", ImmutableList.of(createDecimalType(17, 2)));
        var count = getOnlyElement(groupingSetsPartial(BIGINT).getAggregations().values());
        var masked = new Aggregation(sum, ImmutableList.of(profit.toSymbolReference()), false, Optional.empty(), Optional.empty(), Optional.of(new Symbol(BOOLEAN, "mask")));
        var missingPrice = new GroupIdNode(groups.getId(), groups.getSource(), groups.getGroupingSets(), groups.getGroupingColumns(), ImmutableList.of(profit), groups.getGroupIdSymbol());
        var countState = new Symbol(BIGINT, "count_state");
        var mixed = AggregationNode.builderFrom(partial).setSource(missingPrice).setAggregations(ImmutableMap.of(first, aggregate(sum, profit), countState, count)).build();
        var averageAndSum = AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(first, aggregate(avg, profit), second, aggregate(sum, price))).build();
        var wrongState = AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(first, aggregate(sum, profit), countState, aggregate(sum, price))).build();
        var declined = new Declined("Unsupported AggregationNode at partial");
        var partialProducer = groupingSetsProducer(partial, keys);
        assertThat(prepare(TEST_SESSION, partialProducer)).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, partialProducer, partial)).isTrue();
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, groupingSetsProducer(partial, ImmutableList.of(FIRST, SECOND)), partial)).isFalse();
        for (var invalid : ImmutableList.of(
                AggregationNode.builderFrom(partial).setSource(missingPrice).build(),
                AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(first, aggregate(sum, FIRST), second, aggregate(sum, price))).build(),
                AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(first, aggregate(sum, new Symbol(amount, "missing")), second, aggregate(sum, price))).build(),
                AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(first, aggregate(wrongInput, profit), second, aggregate(sum, price))).build(),
                AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(first, masked, second, aggregate(sum, price))).build())) {
            assertThat(prepare(TEST_SESSION, groupingSetsProducer(invalid, keys))).isEqualTo(declined);
        }
        for (var generalOnly : ImmutableList.of(
                mixed,
                wrongState,
                AggregationNode.builderFrom(partial).setGroupIdSymbol(Optional.of(FIRST)).build(),
                AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(first, aggregate(sum, profit))).build(),
                AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(first, aggregate(sum, profit), second, aggregate(sum, profit))).build(),
                averageAndSum)) {
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, groupingSetsProducer(generalOnly, keys), generalOnly)).isFalse();
        }

        var result = groupingSetsFinal(partial);
        var exchange = (ExchangeNode) result.getSource();
        var remote = (RemoteSourceNode) getOnlyElement(exchange.getSources());
        var outputs = ImmutableList.copyOf(result.getAggregations().keySet());
        var swapped = ImmutableList.<Symbol>builder().addAll(keys).add(second, first).build();
        var wrongOutput = new PartitioningScheme(Partitioning.create(FIXED_HASH_DISTRIBUTION, keys), swapped);
        var producer = fragment(partial, wrongOutput, PLAN_FRAGMENT.getPartitioning(), ImmutableList.of(TABLE_SCAN_NODE_ID))
                .withOutputPartitioning(Optional.of(new int[] {0, 0}), OptionalInt.empty());
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, producer, partial)).isFalse();

        var wrongInputs = new ExchangeNode(exchange.getId(), REPARTITION, LOCAL, exchange.getPartitioningScheme(), exchange.getSources(), ImmutableList.of(swapped), Optional.empty());
        var wrongRemote = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), swapped, Optional.empty(), REPARTITION, RetryPolicy.NONE);
        // Even an identity exchange cannot disambiguate a repeated state symbol.
        var repeated = ImmutableList.<Symbol>builder().addAll(keys).add(first, first).build();
        var repeatedRemote = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), repeated, Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var reused = AggregationNode.builderFrom(result)
                .setSource(partitionedExchange(exchange.getId(), LOCAL, repeatedRemote, keys))
                .setAggregations(ImmutableMap.of(outputs.getFirst(), aggregate(sum, first), outputs.getLast(), aggregate(sum, first)))
                .build();
        var resultFragment = fragment(result, FIXED_HASH_DISTRIBUTION, ImmutableList.of());
        assertThat(prepare(TEST_SESSION, resultFragment)).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, resultFragment, result)).isTrue();
        for (var invalid : ImmutableList.of(
                reused,
                AggregationNode.builderFrom(result).setAggregations(ImmutableMap.of(new Symbol(createDecimalType(38, 3), "wrong_scale"), aggregate(sum, first), outputs.getLast(), aggregate(sum, second))).build())) {
            assertThat(prepare(TEST_SESSION, fragment(invalid, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isEqualTo(new Declined("Unsupported AggregationNode at final"));
        }
        for (var generalOnly : ImmutableList.of(
                groupingSetsFinal(mixed),
                groupingSetsFinal(averageAndSum),
                groupingSetsFinal(wrongState),
                AggregationNode.builderFrom(result).setAggregations(ImmutableMap.of(outputs.getFirst(), aggregate(sum, second), outputs.getLast(), aggregate(sum, first))).build(),
                result.replaceChildren(ImmutableList.of(wrongInputs)),
                result.replaceChildren(ImmutableList.of(exchange.replaceChildren(ImmutableList.of(wrongRemote)))),
                result.replaceChildren(ImmutableList.of(partitionedExchange(exchange.getId(), LOCAL, remote, keys.reversed()))))) {
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(generalOnly, FIXED_HASH_DISTRIBUTION, ImmutableList.of()), (AggregationNode) generalOnly)).isFalse();
        }
    }

    @Test
    void testGroupingSetAveragePreflight()
    {
        var amount = createDecimalType(7, 2);
        var price = new Symbol(amount, "price");
        var coupon = new Symbol(amount, "coupon");
        var first = new Symbol(VARBINARY, "price_state");
        var second = new Symbol(VARBINARY, "coupon_state");
        var metadata = PLANNER_CONTEXT.getMetadata();
        var coercion = getCharVarcharCoercion(TEST_SESSION);
        var average = metadata.resolveBuiltinFunction(coercion, "avg", ImmutableList.of(amount));
        var sum = metadata.resolveBuiltinFunction(coercion, "sum", ImmutableList.of(amount));
        var partial = rollupPartial(
                ImmutableList.of(FIRST, SECOND),
                ImmutableList.of(coupon, price),
                ImmutableMap.of(first, aggregate(average, price), second, aggregate(average, coupon)));
        var keys = partial.getGroupingKeys();
        var result = groupingSetsFinal(partial);
        var consumer = fragment(result, FIXED_HASH_DISTRIBUTION, ImmutableList.of());
        assertThat(prepare(TEST_SESSION, groupingSetsProducer(partial, keys))).isInstanceOf(Prepared.class);
        assertThat(prepare(TEST_SESSION, consumer)).isInstanceOf(Prepared.class);
        var spill = Session.builder(TEST_SESSION).setSystemProperty(SPILL_ENABLED, "true").build();
        var unsupportedPartial = new Declined("Unsupported AggregationNode at partial");
        var unsupportedFinal = new Declined("Unsupported AggregationNode at final");
        assertThat(prepare(spill, groupingSetsProducer(partial, keys))).isInstanceOf(Prepared.class);
        assertThat(prepare(spill, consumer)).isInstanceOf(Prepared.class);

        var row = RowType.anonymousRow(DOUBLE, BIGINT);
        var longAmount = createDecimalType(38, 2);
        var wrongArgument = metadata.resolveBuiltinFunction(coercion, "avg", ImmutableList.of(createDecimalType(12, 2)));
        var masked = new Aggregation(average, ImmutableList.of(price.toSymbolReference()), false, Optional.empty(), Optional.empty(), Optional.of(new Symbol(BOOLEAN, "mask")));
        for (var invalid : ImmutableList.of(
                AggregationNode.builderFrom(partial).setStep(Step.SINGLE).build(),
                AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(first, masked, second, aggregate(average, coupon))).build(),
                AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(first, aggregate(wrongArgument, price), second, aggregate(average, coupon))).build())) {
            assertThat(prepare(TEST_SESSION, groupingSetsProducer(invalid, keys))).isEqualTo(unsupportedPartial);
        }
        var repeatedArg = AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(first, aggregate(average, price), second, aggregate(average, price))).build();
        assertThat(prepare(TEST_SESSION, groupingSetsProducer(repeatedArg, keys))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, groupingSetsProducer(repeatedArg, keys), repeatedArg)).isFalse();
        // Keep the exchange layout consistent with the state on both sides; none of these take the fast path.
        for (var generalOnly : ImmutableList.of(
                averageRollup(BIGINT, RowType.anonymousRow(BIGINT, DOUBLE)),
                averageRollup(BIGINT, VARBINARY),
                averageRollup(amount, row),
                averageRollup(DOUBLE, row),
                averageRollup(createDecimalType(19, 2), VARBINARY),
                decimalRollup(average, 8),
                sumRollup(nCopies(8, longAmount), nCopies(8, VARBINARY)),
                sumRollup(ImmutableList.of(BIGINT), ImmutableList.of(VARBINARY)),
                sumRollup(ImmutableList.of(longAmount), ImmutableList.of(BIGINT)),
                sumRollup(ImmutableList.of(longAmount, BIGINT), ImmutableList.of(BIGINT, VARBINARY)))) {
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, groupingSetsProducer(generalOnly, keys), generalOnly)).isFalse();
            var finalGeneral = groupingSetsFinal(generalOnly);
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(finalGeneral, FIXED_HASH_DISTRIBUTION, ImmutableList.of()), finalGeneral)).isFalse();
        }
        // Grouping sets take up to seven sums of any decimal or BIGINT, each with its own state type.
        for (var supported : ImmutableList.of(
                decimalRollup(sum, 3),
                sumRollup(ImmutableList.of(BIGINT), ImmutableList.of(BIGINT)),
                sumRollup(ImmutableList.of(longAmount, BIGINT), ImmutableList.of(VARBINARY, BIGINT)),
                sumRollup(nCopies(7, longAmount), nCopies(7, VARBINARY)))) {
            var producer = groupingSetsProducer(supported, keys);
            var finalNode = groupingSetsFinal(supported);
            var finalFrag = fragment(finalNode, FIXED_HASH_DISTRIBUTION, ImmutableList.of());
            assertThat(prepare(TEST_SESSION, producer)).isInstanceOf(Prepared.class);
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, producer, supported)).isTrue();
            assertThat(prepare(TEST_SESSION, finalFrag)).isInstanceOf(Prepared.class);
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, finalFrag, finalNode)).isTrue();
            assertThat(prepare(spill, producer)).isInstanceOf(Prepared.class);
        }

        var wrongResult = new Symbol(createDecimalType(38, 2), "wrong_result");
        var exchange = (ExchangeNode) result.getSource();
        assertThat(prepare(TEST_SESSION, fragment(
                AggregationNode.builderFrom(result).setAggregations(ImmutableMap.of(wrongResult, aggregate(average, first), coupon, aggregate(average, second))).build(),
                FIXED_HASH_DISTRIBUTION,
                ImmutableList.of()))).isEqualTo(unsupportedFinal);
        for (var generalOnly : ImmutableList.of(
                AggregationNode.builderFrom(result).setStep(Step.INTERMEDIATE).build(),
                AggregationNode.builderFrom(result).setAggregations(ImmutableMap.of(price, aggregate(average, second), coupon, aggregate(average, first))).build(),
                AggregationNode.builderFrom(result).setAggregations(ImmutableMap.of(price, aggregate(average, first), coupon, aggregate(average, first))).build(),
                result.replaceChildren(ImmutableList.of(partitionedExchange(exchange.getId(), LOCAL, getOnlyElement(exchange.getSources()), keys.reversed()))))) {
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(generalOnly, FIXED_HASH_DISTRIBUTION, ImmutableList.of()), (AggregationNode) generalOnly)).isFalse();
        }
    }

    private static AggregationNode averageRollup(Type input, Type state)
    {
        var value = new Symbol(input, "value");
        var average = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "avg", ImmutableList.of(input));
        return rollupPartial(ImmutableList.of(FIRST, SECOND), ImmutableList.of(value), ImmutableMap.of(new Symbol(state, "state"), aggregate(average, value)));
    }

    private static AggregationNode sumRollup(List<Type> inputs, List<Type> states)
    {
        var arguments = ImmutableList.<Symbol>builder();
        var calls = ImmutableMap.<Symbol, Aggregation>builder();
        for (int i = 0; i < inputs.size(); i++) {
            var input = new Symbol(inputs.get(i), "input_" + i);
            arguments.add(input);
            var sum = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "sum", ImmutableList.of(inputs.get(i)));
            calls.put(new Symbol(states.get(i), "state_" + i), aggregate(sum, input));
        }
        return rollupPartial(ImmutableList.of(FIRST, SECOND), arguments.build(), calls.buildOrThrow());
    }

    private static AggregationNode decimalRollup(ResolvedFunction function, int width)
    {
        var arguments = ImmutableList.<Symbol>builder();
        var calls = ImmutableMap.<Symbol, Aggregation>builder();
        for (int i = 0; i < width; i++) {
            var input = new Symbol(getOnlyElement(function.signature().getArgumentTypes()), "input_" + i);
            arguments.add(input);
            calls.put(new Symbol(VARBINARY, "state_" + i), aggregate(function, input));
        }
        return rollupPartial(ImmutableList.of(FIRST, SECOND), arguments.build(), calls.buildOrThrow());
    }

    @Test
    void testBatchGroupingSetSumExecution()
            throws Exception
    {
        var longAmount = createDecimalType(38, 2);
        var shortAmount = createDecimalType(7, 2);
        var partial = sumRollup(
                ImmutableList.of(longAmount, shortAmount, BIGINT),
                ImmutableList.of(VARBINARY, VARBINARY, BIGINT));
        var result = groupingSetsFinal(partial);
        var types = ImmutableList.<Type>of(BIGINT, BIGINT, BIGINT, longAmount, longAmount, BIGINT);
        var batchSession = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();

        // Empty input emits one default global rollup row with groupId = 0 and NULL sums.
        var emptyPlanner = pageSourcePlanner((_, _, memory) -> new FixedPageSource(ImmutableList.of(), memory));
        try (var executor = newSingleThreadScheduledExecutor()) {
            var emptySplit = new Split(TEST_CATALOG_HANDLE, new EmptySplit(TEST_CATALOG_HANDLE));
            var emptyPartial = getOnlyElement(runGroupingSetsScan(v2TaskContext(executor, executor, batchSession), emptyPlanner, partial, Optional.of(emptySplit)));
            var emptyMerged = mergeGroupingSets(v2TaskContext(executor, executor, batchSession), emptyPlanner, result, 1, emptyPartial);
            assertThat(toMaterializedResult(types, emptyMerged).getMaterializedRows()).singleElement().satisfies(
                    row -> assertThat(row.getFields()).containsExactly(null, null, 0L, null, null, null));

            // Two batches overwrite their backing long/Int128 arrays in place after each handoff to prove
            // neither GroupIdOperator nor HashAggregationOperator retains borrowed batch buffers.
            var page1 = new Page(
                    createLongsBlock(1L, 1L, null),
                    createLongsBlock(10L, 20L, 30L),
                    createLongDecimalsBlock("100000000000000000000.25", null, "5.50"),
                    createShortDecimalsBlock("1.25", "-0.25", null),
                    createLongsBlock(10L, 20L, null));
            var page2 = new Page(
                    createLongsBlock(1L, 2L),
                    createLongsBlock(10L, 40L),
                    createLongDecimalsBlock("0.75", null),
                    createShortDecimalsBlock("2.00", null),
                    createLongsBlock(5L, null));
            var overwritingPlanner = pageSourcePlanner((_, _, memory) -> new FixedPageSource(ImmutableList.of(page1, page2), memory)
            {
                private int emitted;

                @Override
                public SourcePage getNextSourcePage()
                {
                    if (emitted == 1) {
                        overwriteNumericBlocks(page1);
                    }
                    SourcePage next = super.getNextSourcePage();
                    if (next != null) {
                        emitted++;
                    }
                    return next;
                }

                @Override
                public void close()
                {
                    overwriteNumericBlocks(page1);
                    overwriteNumericBlocks(page2);
                    super.close();
                }
            });
            var states = getOnlyElement(runGroupingSetsScan(v2TaskContext(executor, executor, batchSession), overwritingPlanner, partial, Optional.of(SPLIT.split())));
            var merged = mergeGroupingSets(v2TaskContext(executor, executor, batchSession), overwritingPlanner, result, 8, states, emptyPartial);
            assertThat(toMaterializedResult(types, merged).getMaterializedRows()).satisfiesExactlyInAnyOrder(
                    row -> assertThat(row.getFields()).containsExactly(null, null, 0L, decimal("100000000000000000006.50", longAmount), decimal("3.00", longAmount), 35L),
                    row -> assertThat(row.getFields()).containsExactly(1L, null, 1L, decimal("100000000000000000001.00", longAmount), decimal("3.00", longAmount), 35L),
                    row -> assertThat(row.getFields()).containsExactly(2L, null, 1L, null, null, null),
                    row -> assertThat(row.getFields()).containsExactly(null, null, 1L, decimal("5.50", longAmount), null, null),
                    row -> assertThat(row.getFields()).containsExactly(1L, 10L, 2L, decimal("100000000000000000001.00", longAmount), decimal("3.25", longAmount), 15L),
                    row -> assertThat(row.getFields()).containsExactly(1L, 20L, 2L, null, decimal("-0.25", longAmount), 20L),
                    row -> assertThat(row.getFields()).containsExactly(2L, 40L, 2L, null, null, null),
                    row -> assertThat(row.getFields()).containsExactly(null, 30L, 2L, decimal("5.50", longAmount), null, null));
        }
    }

    private static void overwriteNumericBlocks(Page page)
    {
        for (int channel = 0; channel < page.getChannelCount(); channel++) {
            Block block = page.getBlock(channel);
            if (block instanceof LongArrayBlock longs) {
                Arrays.fill(longs.getRawValues(), 999_999L);
            }
            else if (block instanceof Int128ArrayBlock ints) {
                Arrays.fill(ints.getRawValues(), 999_999L);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"min", "max"})
    void testDateExtremaStates(String name)
    {
        var metadata = PLANNER_CONTEXT.getMetadata();
        var function = metadata.resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), name, ImmutableList.of(DATE));
        var date = new Symbol(DATE, "date");
        var output = new Symbol(DATE, "output");
        var input = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, date));
        var grouped = new AggregationNode(
                new PlanNodeId("dates"),
                input,
                ImmutableMap.of(output, aggregate(function, date)),
                singleGroupingSet(ImmutableList.of(FIRST)),
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.empty());
        assertThat(prepare(TEST_SESSION, fragment(grouped))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(grouped), grouped)).isTrue();
        var result = AggregationNode.builderFrom(grouped).setStep(Step.FINAL).build();
        assertThat(prepare(TEST_SESSION, fragment(result))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(result), result)).isTrue();
        var intermediate = AggregationNode.builderFrom(grouped).setStep(Step.INTERMEDIATE).build();
        assertThat(prepare(TEST_SESSION, fragment(intermediate))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(intermediate), intermediate)).isFalse();
        var mismatchedFinal = AggregationNode.builderFrom(result).setAggregations(ImmutableMap.of(output, aggregate(function, FIRST))).build();
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(mismatchedFinal), mismatchedFinal)).isFalse();
    }

    @ParameterizedTest
    @MethodSource("fixedWidthExtremaTypes")
    void testFixedWidthExtremaPreflight(Type type)
    {
        var metadata = PLANNER_CONTEXT.getMetadata();
        var coercion = getCharVarcharCoercion(TEST_SESSION);
        var value = new Symbol(type, "value");
        var state = new Symbol(type, "state");
        var output = new Symbol(type, "output");
        var mask = new Symbol(BOOLEAN, "mask");
        var text = new Symbol(VARCHAR, "text");
        var label = new Symbol(createVarcharType(3), "label");
        var wrong = new Symbol(VARBINARY, "wrong");
        var input = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, value, state, mask, text, label, wrong));
        var declined = new Declined("Unsupported AggregationNode at extrema");
        for (var name : ImmutableList.of("min", "max")) {
            var function = metadata.resolveBuiltinFunction(coercion, name, ImmutableList.of(type));
            var partial = new AggregationNode(
                    new PlanNodeId("extrema"),
                    input,
                    ImmutableMap.of(state, aggregate(function, value)),
                    singleGroupingSet(ImmutableList.of(FIRST)),
                    ImmutableList.of(),
                    Step.PARTIAL,
                    Optional.empty());
            var result = AggregationNode.builderFrom(partial).setStep(Step.FINAL).setAggregations(ImmutableMap.of(output, aggregate(function, state))).build();
            for (var supported : ImmutableList.of(partial, result)) {
                var global = AggregationNode.builderFrom(supported).setGroupingSets(globalAggregation()).build();
                assertThat(prepare(TEST_SESSION, fragment(supported))).isInstanceOf(Prepared.class);
                assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(supported), supported)).isTrue();
                assertThat(prepare(TEST_SESSION, fragment(global))).isInstanceOf(Prepared.class);
                assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(global), global)).isTrue();
                var intermediate = AggregationNode.builderFrom(supported).setStep(Step.INTERMEDIATE).build();
                assertThat(prepare(TEST_SESSION, fragment(intermediate))).isInstanceOf(Prepared.class);
                assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(intermediate), intermediate)).isFalse();
            }
            var singleGlobal = AggregationNode.builderFrom(partial).setGroupingSets(globalAggregation()).setStep(Step.SINGLE).build();
            assertThat(prepare(TEST_SESSION, fragment(singleGlobal))).isInstanceOf(Prepared.class);
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(singleGlobal), singleGlobal)).isTrue();
            var arguments = ImmutableList.<Expression>of(value.toSymbolReference());
            var multiple = metadata.resolveBuiltinFunction(coercion, name + "_by", ImmutableList.of(type, type));
            assertThat(prepare(TEST_SESSION, fragment(AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(state, new Aggregation(function, arguments, true, Optional.empty(), Optional.empty(), Optional.empty()))).build()))).isEqualTo(declined);
            for (var generalCall : ImmutableList.of(
                    new Aggregation(function, arguments, false, Optional.empty(), Optional.empty(), Optional.of(mask)),
                    aggregate(multiple, value, value))) {
                var node = AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(state, generalCall)).build();
                assertThat(prepare(TEST_SESSION, fragment(node))).isInstanceOf(Prepared.class);
                assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(node), node)).isFalse();
            }
            // Grouped VARCHAR extrema use the copying fast path; global VARCHAR extrema bind through the general detaching path.
            for (var raw : ImmutableList.of(text, label)) {
                var varchar = metadata.resolveBuiltinFunction(coercion, name, ImmutableList.of(raw.type()));
                var kept = new Symbol(raw.type(), "kept");
                var grouped = AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(kept, aggregate(varchar, raw))).build();
                var combined = AggregationNode.builderFrom(result).setAggregations(ImmutableMap.of(kept, aggregate(varchar, raw))).build();
                for (var supported : ImmutableList.of(grouped, combined)) {
                    assertThat(prepare(TEST_SESSION, fragment(supported))).isInstanceOf(Prepared.class);
                    assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(supported), supported)).isTrue();
                    var global = AggregationNode.builderFrom(supported).setGroupingSets(globalAggregation()).build();
                    assertThat(prepare(TEST_SESSION, fragment(global))).isInstanceOf(Prepared.class);
                    assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(global), global)).isFalse();
                }
                var rawArguments = ImmutableList.<Expression>of(raw.toSymbolReference());
                var otherVarchar = new Symbol(raw.type().equals(VARCHAR) ? label.type() : VARCHAR, "other");
                assertThat(prepare(TEST_SESSION, fragment(AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(new Symbol(raw.type(), "distinct"), new Aggregation(varchar, rawArguments, true, Optional.empty(), Optional.empty(), Optional.empty()))).build()))).isEqualTo(declined);
                for (var generalOnly : ImmutableMap.of(
                        kept, new Aggregation(varchar, rawArguments, false, Optional.empty(), Optional.empty(), Optional.of(mask)),
                        new Symbol(raw.type(), "any"), aggregate(metadata.resolveBuiltinFunction(coercion, "any_value", ImmutableList.of(raw.type())), raw),
                        otherVarchar, aggregate(varchar, raw)).entrySet()) {
                    var node = AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(generalOnly.getKey(), generalOnly.getValue())).build();
                    assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(node), node)).isFalse();
                }
            }
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(wrong, aggregate(function, value))).build()), AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(wrong, aggregate(function, value))).build())).isFalse();
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(AggregationNode.builderFrom(result).setAggregations(ImmutableMap.of(output, aggregate(function, wrong))).build()), AggregationNode.builderFrom(result).setAggregations(ImmutableMap.of(output, aggregate(function, wrong))).build())).isFalse();
            assertThat(prepare(TEST_SESSION, fragment(AggregationNode.builderFrom(result).setAggregations(ImmutableMap.of(wrong, aggregate(function, state))).build()))).isEqualTo(declined);
        }
    }

    private static List<Type> fixedWidthExtremaTypes()
    {
        return ImmutableList.of(INTEGER, BIGINT, DOUBLE, createDecimalType(12, 2), createDecimalType(38, 4));
    }

    @Test
    void testSingleGlobalAggregationOverNullRow()
    {
        // Decorrelation aggregates one row of nulls in a single step
        var metadata = PLANNER_CONTEXT.getMetadata();
        var coercion = getCharVarcharCoercion(TEST_SESSION);
        var amount = createDecimalType(12, 2);
        var price = new Symbol(amount, "price");
        var text = new Symbol(VARCHAR, "text");
        var mask = new Symbol(BOOLEAN, "mask");
        var values = new ValuesNode(new PlanNodeId("null_row"), ImmutableList.of(price, text, mask), ImmutableList.of(
                new Row(ImmutableList.of(new Constant(amount, null), new Constant(VARCHAR, null), new Constant(BOOLEAN, null)))));
        var average = new Symbol(amount, "average");
        var count = new Symbol(BIGINT, "count");
        var calls = ImmutableMap.of(
                average, aggregate(metadata.resolveBuiltinFunction(coercion, "avg", ImmutableList.of(amount)), price),
                new Symbol(amount, "min"), aggregate(metadata.resolveBuiltinFunction(coercion, "min", ImmutableList.of(amount)), price),
                new Symbol(createDecimalType(38, 2), "sum"), aggregate(metadata.resolveBuiltinFunction(coercion, "sum", ImmutableList.of(amount)), price),
                count, aggregate(metadata.resolveBuiltinFunction(coercion, "count", ImmutableList.of(amount)), price));
        var single = new AggregationNode(new PlanNodeId("nulls"), values, calls, globalAggregation(), ImmutableList.of(), Step.SINGLE, Optional.empty());
        assertThat(prepare(TEST_SESSION, fragment(single))).isInstanceOf(Prepared.class);
        // A final limit needs one stream, which the VALUES driver provides. A merge needs fixed producers.
        assertThat(prepare(TEST_SESSION, fragment(new LimitNode(new PlanNodeId("limit"), single, 1, false)))).isInstanceOf(Prepared.class);
        var order = new OrderingScheme(ImmutableList.of(count), ImmutableMap.of(count, ASC_NULLS_LAST));
        var incompatible = new Declined("Incompatible stream requirement above single global aggregation nulls");
        assertThat(prepare(TEST_SESSION, fragment(mergingExchange(new PlanNodeId("merge"), LOCAL, single, order)))).isEqualTo(incompatible);

        var declined = new Declined("Unsupported AggregationNode at nulls");
        // A single-step global aggregation over VALUES is accepted even in a partitioned fragment
        assertThat(prepare(TEST_SESSION, fragment(single, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);
        // Non-VALUES sources decline in multi-node fragments, and require a single stream in single-node fragments
        var remote = new RemoteSourceNode(new PlanNodeId("remote"), new PlanFragmentId("input"), values.getOutputSymbols(), Optional.empty(), GATHER, RetryPolicy.NONE);
        var overRemote = single.replaceChildren(ImmutableList.of(remote));
        assertThat(prepare(TEST_SESSION, fragment(overRemote, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isEqualTo(declined);
        assertThat(prepare(TEST_SESSION, fragment(overRemote))).isEqualTo(new Declined("Single stream required above remote source remote"));
        var groupedSingle = AggregationNode.builderFrom(single).setGroupingSets(singleGroupingSet(ImmutableList.of(text))).build();
        assertThat(prepare(TEST_SESSION, fragment(groupedSingle))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(groupedSingle), groupedSingle)).isFalse();
        var arguments = ImmutableList.<Expression>of(price.toSymbolReference());
        var avg = calls.get(average).getResolvedFunction();
        // BOOLEAN masks stay on the fast path; non-boolean masks decline; DISTINCT, VARCHAR extrema, and min_by take the general path.
        var masked = AggregationNode.builderFrom(single)
                .setAggregations(ImmutableMap.of(average, new Aggregation(avg, arguments, false, Optional.empty(), Optional.empty(), Optional.of(mask))))
                .build();
        assertThat(prepare(TEST_SESSION, fragment(masked))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(masked), masked)).isTrue();
        assertThat(prepare(TEST_SESSION, fragment(AggregationNode.builderFrom(single)
                .setAggregations(ImmutableMap.of(average, new Aggregation(avg, arguments, false, Optional.empty(), Optional.empty(), Optional.of(price))))
                .build()))).isEqualTo(declined);
        for (var generalCall : ImmutableList.of(
                Map.entry(average, new Aggregation(avg, arguments, true, Optional.empty(), Optional.empty(), Optional.empty())),
                Map.entry(text, aggregate(metadata.resolveBuiltinFunction(coercion, "min", ImmutableList.of(VARCHAR)), text)),
                Map.entry(average, aggregate(metadata.resolveBuiltinFunction(coercion, "min_by", ImmutableList.of(amount, amount)), price, price)))) {
            var node = AggregationNode.builderFrom(single).setAggregations(ImmutableMap.of(generalCall.getKey(), generalCall.getValue())).build();
            assertThat(prepare(TEST_SESSION, fragment(node))).isInstanceOf(Prepared.class);
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(node), node)).isFalse();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testBatchPartialMaskChannels(boolean reorder)
            throws Exception
    {
        var status = new Symbol(createVarcharType(1), "status");
        var sumMask = new Symbol(BOOLEAN, "sum_mask");
        var averageMask = new Symbol(BOOLEAN, "average_mask");
        var columns = ImmutableList.of(sumMask, status, SECOND, FIRST, averageMask);
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var scan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(TABLE_SCAN_NODE_ID).setSymbols(columns).setAssignmentsForSymbols(columns));
        var planner = fixedPagePlanner(new Page(
                createBooleansBlock(true, false, null, true, false, true, false),
                createStringsBlock("O", "O", "O", "O", "O", "O", "P"),
                createLongsBlock(null, null, null, null, 8L, 8L, null),
                createLongsBlock(6L, 12L, 90L, null, 20L, 11L, 40L),
                createBooleansBlock(true, true, null, true, true, false, null)));
        var layout = reorder
                ? Assignments.identity(averageMask, SECOND, status, sumMask, FIRST)
                : Assignments.identity(FIRST, sumMask, averageMask, status, SECOND);
        var metadata = PLANNER_CONTEXT.getMetadata();
        var coercion = getCharVarcharCoercion(TEST_SESSION);
        var count = metadata.resolveBuiltinFunction(coercion, "count", ImmutableList.of());
        var sum = metadata.resolveBuiltinFunction(coercion, "sum", ImmutableList.of(BIGINT));
        var average = metadata.resolveBuiltinFunction(coercion, "avg", ImmutableList.of(BIGINT));
        var averageState = RowType.anonymousRow(DOUBLE, BIGINT);
        var partial = new AggregationNode(
                new PlanNodeId("partial"),
                new ProjectNode(new PlanNodeId("project"), scan, layout),
                ImmutableMap.of(
                        new Symbol(BIGINT, "rows"), aggregate(count),
                        new Symbol(BIGINT, "sum"), masked(sum, FIRST, sumMask),
                        new Symbol(averageState, "average"), masked(average, FIRST, averageMask)),
                singleGroupingSet(ImmutableList.of(status, SECOND)),
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.empty());

        // The first group sums only 6 but averages 6 and 12. Even a group
        // with no selected values must keep its row count and both empty states.
        var states = runBatchScan(planner, partial, "ProjectOperator", "HashAggregationOperator");
        var types = ImmutableList.<Type>of(status.type(), BIGINT, BIGINT, BIGINT, averageState);
        assertThat(toMaterializedResult(types, states).getMaterializedRows()).satisfiesExactlyInAnyOrder(
                row -> assertThat(row.getFields()).containsExactly("O", null, 4L, 6L, ImmutableList.of(18.0, 2L)),
                row -> assertThat(row.getFields()).containsExactly("O", 8L, 2L, 11L, ImmutableList.of(20.0, 1L)),
                row -> assertThat(row.getFields()).containsExactly("P", null, 1L, null, ImmutableList.of(0.0, 0L)));
    }

    @Test
    void testBatchPartialMaskPreflight()
    {
        var metadata = PLANNER_CONTEXT.getMetadata();
        var coercion = getCharVarcharCoercion(TEST_SESSION);
        var count = metadata.resolveBuiltinFunction(coercion, "count", ImmutableList.of());
        var sum = metadata.resolveBuiltinFunction(coercion, "sum", ImmutableList.of(BIGINT));
        var average = metadata.resolveBuiltinFunction(coercion, "avg", ImmutableList.of(BIGINT));
        var floating = metadata.resolveBuiltinFunction(coercion, "avg", ImmutableList.of(DOUBLE));
        var anyValue = metadata.resolveBuiltinFunction(coercion, "any_value", ImmutableList.of(BIGINT));
        var value = new Symbol(DOUBLE, "value");
        var mask = new Symbol(BOOLEAN, "mask");
        var total = new Symbol(BIGINT, "total");
        var mean = new Symbol(RowType.anonymousRow(DOUBLE, BIGINT), "mean");
        var maskedSum = masked(sum, FIRST, mask);
        var source = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(mask, value, FIRST, SECOND));
        var partial = new AggregationNode(
                new PlanNodeId("partial"),
                source,
                ImmutableMap.of(total, maskedSum),
                singleGroupingSet(ImmutableList.of(SECOND)),
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.empty());
        assertThat(prepare(TEST_SESSION, fragment(partial))).isInstanceOf(Prepared.class);
        var shared = AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(total, maskedSum, mean, masked(average, FIRST, mask))).build();
        assertThat(prepare(TEST_SESSION, fragment(shared))).isInstanceOf(Prepared.class);

        var declined = new Declined("Unsupported AggregationNode at partial");
        var spill = Session.builder(TEST_SESSION).setSystemProperty(SPILL_ENABLED, "true").build();
        assertThat(prepare(spill, fragment(partial))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(partial), partial)).isTrue();
        var singleMasked = AggregationNode.builderFrom(partial).setStep(Step.SINGLE).build();
        assertThat(prepare(TEST_SESSION, fragment(singleMasked))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(singleMasked), singleMasked)).isFalse();
        for (var step : ImmutableList.of(Step.INTERMEDIATE, Step.FINAL)) {
            assertThat(prepare(TEST_SESSION, fragment(AggregationNode.builderFrom(partial).setStep(step).build()))).isEqualTo(declined);
        }
        var preGrouped = AggregationNode.builderFrom(partial)
                .setGroupingSets(singleGroupingSet(ImmutableList.of(SECOND, value)))
                .setPreGroupedSymbols(ImmutableList.of(SECOND))
                .build();
        assertThat(prepare(TEST_SESSION, fragment(preGrouped))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(preGrouped), preGrouped)).isFalse();
        assertThat(prepare(TEST_SESSION, fragment(AggregationNode.builderFrom(partial).setGroupingSets(globalAggregation()).build()))).isInstanceOf(Prepared.class);
        assertThat(prepare(TEST_SESSION, fragment(AggregationNode.builderFrom(partial).setGroupingSets(groupingSets(ImmutableList.of(SECOND), 2, ImmutableSet.of(1))).build())))
                .isEqualTo(declined);
        for (var columns : ImmutableList.of(
                ImmutableList.of(FIRST, SECOND),
                ImmutableList.of(mask, SECOND),
                ImmutableList.of(mask, FIRST),
                ImmutableList.of(mask, FIRST, SECOND, mask))) {
            var invalid = partial.replaceChildren(ImmutableList.of(new ValuesNode(source.getId(), columns)));
            assertThat(prepare(TEST_SESSION, fragment(invalid))).isEqualTo(declined);
        }

        var arguments = maskedSum.getArguments();
        for (var calls : ImmutableList.of(
                ImmutableMap.of(total, masked(sum, FIRST, SECOND)),
                ImmutableMap.of(total, masked(sum, value, mask)),
                ImmutableMap.of(SECOND, maskedSum),
                ImmutableMap.of(total, new Aggregation(sum, arguments, true, Optional.empty(), Optional.empty(), Optional.of(mask))),
                ImmutableMap.of(total, new Aggregation(sum, arguments, false, Optional.of(mask), Optional.empty(), Optional.of(mask))))) {
            assertThat(prepare(TEST_SESSION, fragment(AggregationNode.builderFrom(partial).setAggregations(calls).build()))).isEqualTo(declined);
        }
        for (var calls : ImmutableList.of(
                ImmutableMap.of(total, masked(average, FIRST, mask)),
                ImmutableMap.of(mean, masked(sum, FIRST, mask)),
                ImmutableMap.of(mean, masked(floating, value, mask)),
                ImmutableMap.of(total, maskedSum, mean, aggregate(count)),
                ImmutableMap.of(total, maskedSum, mean, aggregate(average, FIRST)),
                ImmutableMap.of(total, maskedSum, FIRST, masked(anyValue, FIRST, mask)),
                ImmutableMap.of(total, new Aggregation(count, ImmutableList.of(), false, Optional.empty(), Optional.empty(), Optional.of(mask))))) {
            var node = AggregationNode.builderFrom(partial).setAggregations(calls).build();
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(node), node)).isFalse();
        }
    }

    @Test
    void testBatchGlobalAggregationRoutingAndMasks()
            throws Exception
    {
        var sumMask = new Symbol(BOOLEAN, "sum_mask");
        var averageMask = new Symbol(BOOLEAN, "average_mask");
        var columns = ImmutableList.of(sumMask, FIRST, averageMask);
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var scan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(TABLE_SCAN_NODE_ID).setSymbols(columns).setAssignmentsForSymbols(columns));
        var planner = fixedPagePlanner(new Page(
                createBooleansBlock(true, false, null, true),
                createLongsBlock(6L, 12L, 90L, 11L),
                createBooleansBlock(true, true, null, false)));
        var metadata = PLANNER_CONTEXT.getMetadata();
        var coercion = getCharVarcharCoercion(TEST_SESSION);
        var count = metadata.resolveBuiltinFunction(coercion, "count", ImmutableList.of());
        var sum = metadata.resolveBuiltinFunction(coercion, "sum", ImmutableList.of(BIGINT));
        var average = metadata.resolveBuiltinFunction(coercion, "avg", ImmutableList.of(BIGINT));
        var averageState = RowType.anonymousRow(DOUBLE, BIGINT);
        var unmasked = new AggregationNode(
                new PlanNodeId("global_partial"),
                scan,
                ImmutableMap.of(
                        new Symbol(BIGINT, "rows"), aggregate(count),
                        new Symbol(BIGINT, "total"), aggregate(sum, FIRST)),
                globalAggregation(),
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.empty());

        // An unmasked global partial binds the batch-native GlobalAggregationOperator.
        var unmaskedFragment = fragment(unmasked, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID));
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, TEST_SESSION);
            var buffer = outputBuffer(task);
            var plan = planner.bind(task, prepared(task, unmaskedFragment), buffer);
            assertThat(plan.pipelines()).singleElement().satisfies(pipeline -> {
                assertThat(pipeline.operators()).extracting(OperatorFactory::name).containsExactly("GlobalAggregationOperator");
                var driverContext = task.addPipelineContext(0, true, true, false).addDriverContext();
                ExecutionContext context = V2DriverHarness.executionContext(driverContext, 1, unmasked.getId(), "GlobalAggregationOperator", new TestingControl());
                try (Operator operator = pipeline.operators().getFirst().createOperator(context)) {
                    assertThat(operator).isInstanceOf(GlobalAggregationOperator.class);
                }
                finally {
                    V2DriverHarness.closeLeaseAfterRelease(context);
                }
            });
            buffer.destroy();
        }

        // A masked global partial binds GlobalAggregationOperator too.
        var maskedPartial = new AggregationNode(
                new PlanNodeId("global_masked_partial"),
                new ProjectNode(new PlanNodeId("project"), scan, Assignments.identity(averageMask, sumMask, FIRST)),
                ImmutableMap.of(
                        new Symbol(BIGINT, "rows"), aggregate(count),
                        new Symbol(BIGINT, "sum"), masked(sum, FIRST, sumMask),
                        new Symbol(averageState, "average"), masked(average, FIRST, averageMask)),
                globalAggregation(),
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.empty());
        var states = runBatchScan(planner, maskedPartial, "ProjectOperator", "GlobalAggregationOperator");
        var types = ImmutableList.<Type>of(BIGINT, BIGINT, averageState);
        assertThat(toMaterializedResult(types, states).getMaterializedRows())
                .singleElement()
                .satisfies(row -> assertThat(row.getFields()).containsExactly(4L, 17L, ImmutableList.of(18.0, 2L)));

        // Global INTERMEDIATE takes the general path; SINGLE over a scan still requires one stream or single-node distribution.
        var declined = new Declined("Unsupported AggregationNode at global_partial");
        var sumOnly = AggregationNode.builderFrom(unmasked)
                .setAggregations(ImmutableMap.of(new Symbol(BIGINT, "total"), aggregate(sum, FIRST)))
                .build();
        var intermediateGlobal = AggregationNode.builderFrom(sumOnly).setStep(Step.INTERMEDIATE).build();
        var intermediateFragment = fragment(intermediateGlobal, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID));
        assertThat(prepare(TEST_SESSION, intermediateFragment)).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, intermediateFragment, intermediateGlobal)).isFalse();
        assertThat(prepare(TEST_SESSION, fragment(AggregationNode.builderFrom(unmasked).setStep(Step.SINGLE).build())))
                .isEqualTo(new Declined("Single stream required above scan " + TABLE_SCAN_NODE_ID));
        assertThat(prepare(TEST_SESSION, fragment(AggregationNode.builderFrom(unmasked).setStep(Step.SINGLE).build(), SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID))))
                .isEqualTo(declined);
        var spill = Session.builder(TEST_SESSION).setSystemProperty(SPILL_ENABLED, "true").build();
        assertThat(prepare(spill, fragment(unmasked, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID)))).isInstanceOf(Prepared.class);
    }

    @Test
    void testBatchSingleGlobalAggregation()
            throws Exception
    {
        var metadata = PLANNER_CONTEXT.getMetadata();
        var coercion = getCharVarcharCoercion(TEST_SESSION);
        var shortDecimal = createDecimalType(12, 2);
        var longDecimal = createDecimalType(38, 2);
        var shortInput = new Symbol(shortDecimal, "short_input");
        var longInput = new Symbol(longDecimal, "long_input");
        var mask = new Symbol(BOOLEAN, "mask");
        var count = metadata.resolveBuiltinFunction(coercion, "count", ImmutableList.of());
        var avgShort = metadata.resolveBuiltinFunction(coercion, "avg", ImmutableList.of(shortDecimal));
        var avgLong = metadata.resolveBuiltinFunction(coercion, "avg", ImmutableList.of(longDecimal));
        var sumLong = metadata.resolveBuiltinFunction(coercion, "sum", ImmutableList.of(longDecimal));
        var minVarchar = metadata.resolveBuiltinFunction(coercion, "min", ImmutableList.of(VARCHAR));

        // Decorrelation default row: empty ValuesNode -> SINGLE global avg(DECIMAL(12,2)).
        var emptyValues = new ValuesNode(new PlanNodeId("empty_values"), ImmutableList.of(shortInput), ImmutableList.of());
        var emptyAvg = new AggregationNode(
                new PlanNodeId("single_global"),
                emptyValues,
                ImmutableMap.of(new Symbol(shortDecimal, "avg_short"), aggregate(avgShort, shortInput)),
                globalAggregation(),
                ImmutableList.of(),
                Step.SINGLE,
                Optional.empty());
        var emptyFragment = fragment(emptyAvg);
        assertThat(prepare(TEST_SESSION, emptyFragment)).isInstanceOf(Prepared.class);
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, TEST_SESSION);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, emptyFragment), buffer);
            var pipeline = getOnlyElement(plan.pipelines());
            assertThat(pipeline.source().name()).isEqualTo("ValuesSource");
            assertThat(pipeline.operators()).extracting(OperatorFactory::name).containsExactly("GlobalAggregationOperator");
            assertThat(run(task, pipeline)).containsExactly(1);
            Page page = getOnlyElement(pages(buffer));
            assertThat(page.getPositionCount()).isOne();
            assertThat(page.getBlock(0).isNull(0)).isTrue();
            assertClosed(task, buffer, plan.pipelines());
        }

        // Non-empty ValuesNode with long decimal avg/sum and masked count(*).
        var populated = new ValuesNode(
                new PlanNodeId("values"),
                ImmutableList.of(longInput, mask),
                ImmutableList.of(
                        new Row(ImmutableList.of(new Constant(longDecimal, Int128.valueOf(1050)), new Constant(BOOLEAN, true))),
                        new Row(ImmutableList.of(new Constant(longDecimal, Int128.valueOf(2050)), new Constant(BOOLEAN, false))),
                        new Row(ImmutableList.of(new Constant(longDecimal, null), new Constant(BOOLEAN, true)))));
        var populatedAgg = new AggregationNode(
                new PlanNodeId("single_global"),
                populated,
                ImmutableMap.of(
                        new Symbol(BIGINT, "filtered_rows"), new Aggregation(count, ImmutableList.of(), false, Optional.empty(), Optional.empty(), Optional.of(mask)),
                        new Symbol(longDecimal, "sum_long"), aggregate(sumLong, longInput),
                        new Symbol(longDecimal, "avg_long"), aggregate(avgLong, longInput)),
                globalAggregation(),
                ImmutableList.of(),
                Step.SINGLE,
                Optional.empty());
        var populatedFragment = fragment(populatedAgg);
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, TEST_SESSION);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, populatedFragment), buffer);
            assertThat(run(task, getOnlyElement(plan.pipelines()))).containsExactly(1);
            var rows = toMaterializedResult(ImmutableList.of(BIGINT, longDecimal, longDecimal), pages(buffer)).getMaterializedRows();
            assertThat(rows).singleElement().satisfies(row -> assertThat(row.getFields())
                    .containsExactly(2L, decimal("31.00", longDecimal), decimal("15.50", longDecimal)));
            assertClosed(task, buffer, plan.pipelines());
        }

        // Safety guards: multi-node non-VALUES fragment and non-boolean mask decline; empty calls and VARCHAR min take the general path.
        var declined = new Declined("Unsupported AggregationNode at single_global");
        var remote = new RemoteSourceNode(new PlanNodeId("remote"), new PlanFragmentId("input"), ImmutableList.of(shortInput), Optional.empty(), GATHER, RetryPolicy.NONE);
        assertThat(prepare(TEST_SESSION, fragment(emptyAvg.replaceChildren(ImmutableList.of(remote)), FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isEqualTo(declined);
        var spill = Session.builder(TEST_SESSION).setSystemProperty(SPILL_ENABLED, "true").build();
        assertThat(prepare(spill, emptyFragment)).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, emptyFragment, emptyAvg)).isTrue();
        var noCalls = AggregationNode.builderFrom(emptyAvg).setAggregations(ImmutableMap.of()).build();
        assertThat(prepare(TEST_SESSION, fragment(noCalls))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(noCalls), noCalls)).isFalse();
        var text = new Symbol(VARCHAR, "text");
        var generalFunc = new AggregationNode(
                new PlanNodeId("single_global"),
                new ValuesNode(new PlanNodeId("text_values"), ImmutableList.of(text), ImmutableList.of()),
                ImmutableMap.of(new Symbol(VARCHAR, "min_text"), aggregate(minVarchar, text)),
                globalAggregation(),
                ImmutableList.of(),
                Step.SINGLE,
                Optional.empty());
        assertThat(prepare(TEST_SESSION, fragment(generalFunc))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(generalFunc), generalFunc)).isFalse();
        var badMask = new AggregationNode(
                new PlanNodeId("single_global"),
                new ValuesNode(new PlanNodeId("bad_mask_values"), ImmutableList.of(FIRST), ImmutableList.of()),
                ImmutableMap.of(new Symbol(BIGINT, "rows"), new Aggregation(count, ImmutableList.of(), false, Optional.empty(), Optional.empty(), Optional.of(FIRST))),
                globalAggregation(),
                ImmutableList.of(),
                Step.SINGLE,
                Optional.empty());
        assertThat(prepare(TEST_SESSION, fragment(badMask))).isEqualTo(declined);
    }

    @Test
    void testGlobalMixedDistinct()
            throws Exception
    {
        var metadata = PLANNER_CONTEXT.getMetadata();
        var coercion = getCharVarcharCoercion(TEST_SESSION);
        var longDecimal = createDecimalType(38, 2);
        var shortDecimal = createDecimalType(7, 2);
        var countInt = metadata.resolveBuiltinFunction(coercion, "count", ImmutableList.of(INTEGER));
        var countShortDec = metadata.resolveBuiltinFunction(coercion, "count", ImmutableList.of(shortDecimal));
        var anyLongDec = metadata.resolveBuiltinFunction(coercion, "any_value", ImmutableList.of(longDecimal));
        var anyShortDec = metadata.resolveBuiltinFunction(coercion, "any_value", ImmutableList.of(shortDecimal));
        var anyBigint = metadata.resolveBuiltinFunction(coercion, "any_value", ImmutableList.of(BIGINT));
        var anyText = metadata.resolveBuiltinFunction(coercion, "any_value", ImmutableList.of(VARCHAR));

        var orderNumber = new Symbol(INTEGER, "order_number");
        var shippingCost = new Symbol(longDecimal, "shipping_cost");
        var netProfit = new Symbol(longDecimal, "net_profit");
        var countMask = new Symbol(BOOLEAN, "count_mask");
        var valueMask = new Symbol(BOOLEAN, "value_mask");
        var extraMask = new Symbol(BOOLEAN, "extra_mask");
        var text = new Symbol(VARCHAR, "text");
        var input = new ValuesNode(
                new PlanNodeId("values"),
                ImmutableList.of(orderNumber, shippingCost, netProfit, countMask, valueMask, extraMask, text),
                ImmutableList.of(
                        new Row(ImmutableList.of(new Constant(INTEGER, 10L), new Constant(longDecimal, null), new Constant(longDecimal, null), new Constant(BOOLEAN, true), new Constant(BOOLEAN, false), new Constant(BOOLEAN, true), new Constant(VARCHAR, null))),
                        new Row(ImmutableList.of(new Constant(INTEGER, null), new Constant(longDecimal, null), new Constant(longDecimal, null), new Constant(BOOLEAN, true), new Constant(BOOLEAN, false), new Constant(BOOLEAN, true), new Constant(VARCHAR, null))),
                        new Row(ImmutableList.of(new Constant(INTEGER, 20L), new Constant(longDecimal, null), new Constant(longDecimal, null), new Constant(BOOLEAN, true), new Constant(BOOLEAN, false), new Constant(BOOLEAN, true), new Constant(VARCHAR, null))),
                        new Row(ImmutableList.of(new Constant(INTEGER, 30L), new Constant(longDecimal, Int128.valueOf(99999)), new Constant(longDecimal, Int128.valueOf(88888)), new Constant(BOOLEAN, false), new Constant(BOOLEAN, false), new Constant(BOOLEAN, true), new Constant(VARCHAR, null))),
                        new Row(ImmutableList.of(new Constant(INTEGER, 40L), new Constant(longDecimal, Int128.valueOf(77777)), new Constant(longDecimal, Int128.valueOf(66666)), new Constant(BOOLEAN, null), new Constant(BOOLEAN, null), new Constant(BOOLEAN, true), new Constant(VARCHAR, null))),
                        new Row(ImmutableList.of(new Constant(INTEGER, null), new Constant(longDecimal, Int128.valueOf(12345)), new Constant(longDecimal, Int128.valueOf(6789)), new Constant(BOOLEAN, false), new Constant(BOOLEAN, true), new Constant(BOOLEAN, true), new Constant(VARCHAR, null)))));

        var countState = new Symbol(BIGINT, "count_state");
        var costState = new Symbol(longDecimal, "cost_state");
        var profitState = new Symbol(longDecimal, "profit_state");
        var partial = new AggregationNode(
                new PlanNodeId("global_mixed"),
                input,
                ImmutableMap.of(
                        countState, masked(countInt, orderNumber, countMask),
                        costState, masked(anyLongDec, shippingCost, valueMask),
                        profitState, masked(anyLongDec, netProfit, valueMask)),
                globalAggregation(),
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.empty());
        var gather = gatheringExchange(new PlanNodeId("gather"), LOCAL, partial);
        var result = new AggregationNode(
                new PlanNodeId("global_mixed_final"),
                gather,
                ImmutableMap.of(
                        new Symbol(BIGINT, "orders"), aggregate(countInt, countState),
                        new Symbol(longDecimal, "total_cost"), aggregate(anyLongDec, costState),
                        new Symbol(longDecimal, "total_profit"), aggregate(anyLongDec, profitState)),
                globalAggregation(),
                ImmutableList.of(),
                Step.FINAL,
                Optional.empty());

        // PARTIAL -> LOCAL GATHER -> FINAL executes with GlobalAggregationOperator.
        var resultFragment = fragment(result);
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, TEST_SESSION);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, resultFragment), buffer);
            assertThat(plan.pipelines()).hasSize(2);
            for (var pipeline : plan.pipelines()) {
                assertThat(pipeline.operators()).extracting(OperatorFactory::name).containsExactly("GlobalAggregationOperator");
                assertThat(run(task, pipeline)).containsExactly(1);
            }
            var rows = toMaterializedResult(ImmutableList.of(BIGINT, longDecimal, longDecimal), pages(buffer)).getMaterializedRows();
            assertThat(rows).singleElement().satisfies(row -> assertThat(row.getFields())
                    .containsExactly(2L, decimal("123.45", longDecimal), decimal("67.89", longDecimal)));
            assertClosed(task, buffer, plan.pipelines());
        }

        // Short-decimal count + any_value (TPC-DS q28 shape) is also accepted.
        var price = new Symbol(shortDecimal, "price");
        var q28Values = new ValuesNode(new PlanNodeId("q28_values"), ImmutableList.of(price, FIRST, countMask, valueMask));
        var q28Partial = new AggregationNode(
                new PlanNodeId("q28_mixed"),
                q28Values,
                ImmutableMap.of(
                        countState, masked(countShortDec, price, countMask),
                        new Symbol(shortDecimal, "avg_state"), masked(anyShortDec, price, valueMask),
                        new Symbol(BIGINT, "cnt_state"), masked(anyBigint, FIRST, valueMask)),
                globalAggregation(),
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.empty());
        assertThat(prepare(TEST_SESSION, fragment(q28Partial))).isInstanceOf(Prepared.class);

        // VARCHAR any_value would keep a view of its input.
        var varcharValue = AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(countState, masked(countInt, orderNumber, countMask), new Symbol(VARCHAR, "t"), masked(anyText, text, valueMask))).build();

        // Masked FINAL declines; other shapes outside the global mixed-DISTINCT fast path take the general detaching path.
        var declined = new Declined("Unsupported AggregationNode at global_mixed");
        var spill = Session.builder(TEST_SESSION).setSystemProperty(SPILL_ENABLED, "true").build();
        assertThat(prepare(spill, fragment(partial))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(partial), partial)).isTrue();
        assertThat(prepare(TEST_SESSION, fragment(AggregationNode.builderFrom(partial).setStep(Step.FINAL).build()))).isEqualTo(declined);
        for (var generalOnly : ImmutableList.of(
                varcharValue,
                AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(countState, masked(countInt, orderNumber, valueMask), costState, masked(anyLongDec, shippingCost, valueMask))).build(),
                AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(countState, masked(countInt, orderNumber, countMask), costState, masked(anyLongDec, shippingCost, valueMask), profitState, masked(anyLongDec, netProfit, extraMask))).build(),
                AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(countState, aggregate(countInt, orderNumber), costState, masked(anyLongDec, shippingCost, valueMask))).build(),
                AggregationNode.builderFrom(partial).setStep(Step.FINAL).setAggregations(ImmutableMap.of(countState, aggregate(countInt, orderNumber), costState, aggregate(anyLongDec, shippingCost))).build(),
                AggregationNode.builderFrom(partial).setStep(Step.SINGLE).build())) {
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(generalOnly), generalOnly)).isFalse();
        }
    }

    @Test
    void testBatchVarcharExtremaAndGroupedMixedDistinct()
            throws Exception
    {
        var metadata = PLANNER_CONTEXT.getMetadata();
        var coercion = getCharVarcharCoercion(TEST_SESSION);
        var bounded = createVarcharType(12);
        var fixedChar = createCharType(4);
        var minVarchar = metadata.resolveBuiltinFunction(coercion, "min", ImmutableList.of(VARCHAR));
        var maxVarchar = metadata.resolveBuiltinFunction(coercion, "max", ImmutableList.of(VARCHAR));
        var minBounded = metadata.resolveBuiltinFunction(coercion, "min", ImmutableList.of(bounded));
        var maxBounded = metadata.resolveBuiltinFunction(coercion, "max", ImmutableList.of(bounded));
        var anyVarchar = metadata.resolveBuiltinFunction(coercion, "any_value", ImmutableList.of(VARCHAR));
        var anyBounded = metadata.resolveBuiltinFunction(coercion, "any_value", ImmutableList.of(bounded));
        var anyBigint = metadata.resolveBuiltinFunction(coercion, "any_value", ImmutableList.of(BIGINT));
        var countStar = metadata.resolveBuiltinFunction(coercion, "count", ImmutableList.of());
        var countBigint = metadata.resolveBuiltinFunction(coercion, "count", ImmutableList.of(BIGINT));
        var avgBigint = metadata.resolveBuiltinFunction(coercion, "avg", ImmutableList.of(BIGINT));
        var minVarbinary = metadata.resolveBuiltinFunction(coercion, "min", ImmutableList.of(VARBINARY));
        var maxChar = metadata.resolveBuiltinFunction(coercion, "max", ImmutableList.of(fixedChar));
        var anyVarbinary = metadata.resolveBuiltinFunction(coercion, "any_value", ImmutableList.of(VARBINARY));
        var minByVarchar = metadata.resolveBuiltinFunction(coercion, "min_by", ImmutableList.of(VARCHAR, VARCHAR));

        var key = new Symbol(VARCHAR, "phrase");
        var url = new Symbol(VARCHAR, "url");
        var tag = new Symbol(bounded, "tag");
        var userId = new Symbol(BIGINT, "user_id");
        var rawBytes = new Symbol(VARBINARY, "raw_bytes");
        var code = new Symbol(fixedChar, "code");
        var countMask = new Symbol(BOOLEAN, "count_mask");
        var valueMask = new Symbol(BOOLEAN, "value_mask");

        var values = new ValuesNode(
                new PlanNodeId("values"),
                ImmutableList.of(key, url, tag, userId, rawBytes, code, countMask, valueMask));
        var grouped = singleGroupingSet(ImmutableList.of(key));
        var minUrlOut = new Symbol(VARCHAR, "min_url");
        var maxTagOut = new Symbol(bounded, "max_tag");
        var cntOut = new Symbol(BIGINT, "cnt");
        var avgState = new Symbol(RowType.anonymousRow(DOUBLE, BIGINT), "avg_state");

        // Grouped PARTIAL and FINAL combining VARCHAR/VARCHAR(12) extrema with count(*) and avg(BIGINT).
        var groupedPartial = new AggregationNode(
                new PlanNodeId("varchar_extrema"),
                values,
                ImmutableMap.of(
                        minUrlOut, aggregate(minVarchar, url),
                        maxTagOut, aggregate(maxBounded, tag),
                        cntOut, aggregate(countStar),
                        avgState, aggregate(avgBigint, userId)),
                grouped,
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.empty());
        var groupedFinal = new AggregationNode(
                new PlanNodeId("varchar_extrema_final"),
                groupedPartial,
                ImmutableMap.of(
                        new Symbol(VARCHAR, "url_res"), aggregate(minVarchar, minUrlOut),
                        new Symbol(bounded, "tag_res"), aggregate(maxBounded, maxTagOut),
                        new Symbol(BIGINT, "cnt_res"), aggregate(countStar, cntOut),
                        new Symbol(DOUBLE, "avg_res"), aggregate(avgBigint, avgState)),
                grouped,
                ImmutableList.of(),
                Step.FINAL,
                Optional.empty());
        assertThat(prepare(TEST_SESSION, fragment(groupedPartial))).isInstanceOf(Prepared.class);
        assertThat(prepare(TEST_SESSION, fragment(groupedFinal))).isInstanceOf(Prepared.class);

        // Global VARCHAR min/max/any_value bypass the grouped-only VarcharExtremaAccumulatorFactory fast path
        // and bind through the general detaching path instead.
        var batchDeclined = new Declined("Unsupported AggregationNode at varchar_extrema");
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(groupedPartial), groupedPartial)).isTrue();
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(groupedFinal), groupedFinal)).isTrue();
        for (var step : ImmutableList.of(Step.PARTIAL, Step.FINAL, Step.SINGLE)) {
            for (var call : ImmutableList.of(
                    Map.entry(new Symbol(VARCHAR, "g_min"), aggregate(minVarchar, url)),
                    Map.entry(new Symbol(VARCHAR, "g_max"), aggregate(maxVarchar, url)),
                    Map.entry(new Symbol(bounded, "g_bmin"), aggregate(minBounded, tag)),
                    Map.entry(new Symbol(bounded, "g_bmax"), aggregate(maxBounded, tag)))) {
                var globalNode = new AggregationNode(
                        new PlanNodeId("varchar_extrema"),
                        values,
                        ImmutableMap.of(call.getKey(), call.getValue()),
                        globalAggregation(),
                        ImmutableList.of(),
                        step,
                        Optional.empty());
                assertThat(prepare(TEST_SESSION, fragment(globalNode))).isInstanceOf(Prepared.class);
                assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(globalNode), globalNode)).isFalse();
            }
        }
        var globalMixedVarchar = new AggregationNode(
                new PlanNodeId("varchar_extrema"),
                values,
                ImmutableMap.of(
                        new Symbol(BIGINT, "g_cnt"), masked(countBigint, userId, countMask),
                        new Symbol(VARCHAR, "g_any"), masked(anyVarchar, url, valueMask)),
                globalAggregation(),
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.empty());
        assertThat(prepare(TEST_SESSION, fragment(globalMixedVarchar))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(globalMixedVarchar), globalMixedVarchar)).isFalse();
        var globalMixedBounded = AggregationNode.builderFrom(globalMixedVarchar)
                .setAggregations(ImmutableMap.of(
                        new Symbol(BIGINT, "g_cnt"), masked(countBigint, userId, countMask),
                        new Symbol(bounded, "g_any"), masked(anyBounded, tag, valueMask)))
                .build();
        assertThat(prepare(TEST_SESSION, fragment(globalMixedBounded))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(globalMixedBounded), globalMixedBounded)).isFalse();

        // PARTIAL DISTINCT still declines; INTERMEDIATE, mask on extrema, min_by, VARBINARY, CHAR(4) take the general path.
        var spill = Session.builder(TEST_SESSION).setSystemProperty(SPILL_ENABLED, "true").build();
        assertThat(prepare(spill, fragment(groupedPartial))).isInstanceOf(Prepared.class);
        assertThat(prepare(TEST_SESSION, fragment(AggregationNode.builderFrom(groupedPartial)
                .setAggregations(ImmutableMap.of(minUrlOut, new Aggregation(minVarchar, ImmutableList.of(url.toSymbolReference()), true, Optional.empty(), Optional.empty(), Optional.empty())))
                .build()))).isEqualTo(batchDeclined);
        for (var generalOnly : ImmutableList.of(
                AggregationNode.builderFrom(groupedPartial).setStep(Step.INTERMEDIATE).setAggregations(ImmutableMap.of(minUrlOut, aggregate(minVarchar, url))).build(),
                AggregationNode.builderFrom(groupedPartial).setAggregations(ImmutableMap.of(minUrlOut, masked(minVarchar, url, valueMask))).build(),
                AggregationNode.builderFrom(groupedPartial).setAggregations(ImmutableMap.of(minUrlOut, aggregate(minByVarchar, url, url))).build(),
                AggregationNode.builderFrom(groupedPartial).setAggregations(ImmutableMap.of(new Symbol(VARBINARY, "b"), aggregate(minVarbinary, rawBytes))).build(),
                AggregationNode.builderFrom(groupedPartial).setAggregations(ImmutableMap.of(new Symbol(fixedChar, "c"), aggregate(maxChar, code))).build(),
                new AggregationNode(
                        new PlanNodeId("varchar_extrema"),
                        values,
                        ImmutableMap.of(
                                new Symbol(BIGINT, "c"), masked(countBigint, userId, countMask),
                                new Symbol(VARBINARY, "b"), masked(anyVarbinary, rawBytes, valueMask)),
                        grouped,
                        ImmutableList.of(),
                        Step.PARTIAL,
                        Optional.empty()))) {
            assertThat(prepare(TEST_SESSION, fragment(generalOnly))).isInstanceOf(Prepared.class);
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(generalOnly), generalOnly)).isFalse();
        }

        // Grouped mixed-DISTINCT with any_value(VARCHAR) + any_value(VARCHAR(12)) + any_value(BIGINT) + count(BIGINT)
        // (ClickBench c23 shape) executes PARTIAL -> LOCAL REPARTITION -> FINAL end to end.
        var mixedValues = new ValuesNode(
                new PlanNodeId("mixed_values"),
                ImmutableList.of(key, url, tag, userId, countMask, valueMask),
                ImmutableList.of(
                        new Row(ImmutableList.of(new Constant(VARCHAR, utf8Slice("g1")), new Constant(VARCHAR, null), new Constant(bounded, null), new Constant(BIGINT, 10L), new Constant(BOOLEAN, true), new Constant(BOOLEAN, false))),
                        new Row(ImmutableList.of(new Constant(VARCHAR, utf8Slice("g1")), new Constant(VARCHAR, null), new Constant(bounded, null), new Constant(BIGINT, 20L), new Constant(BOOLEAN, true), new Constant(BOOLEAN, false))),
                        new Row(ImmutableList.of(new Constant(VARCHAR, utf8Slice("g1")), new Constant(VARCHAR, utf8Slice("http://a")), new Constant(bounded, utf8Slice("tag_1")), new Constant(BIGINT, 99L), new Constant(BOOLEAN, false), new Constant(BOOLEAN, true))),
                        new Row(ImmutableList.of(new Constant(VARCHAR, utf8Slice("g2")), new Constant(VARCHAR, null), new Constant(bounded, null), new Constant(BIGINT, null), new Constant(BOOLEAN, true), new Constant(BOOLEAN, false))),
                        new Row(ImmutableList.of(new Constant(VARCHAR, utf8Slice("g2")), new Constant(VARCHAR, utf8Slice("")), new Constant(bounded, null), new Constant(BIGINT, 5L), new Constant(BOOLEAN, false), new Constant(BOOLEAN, true)))));
        var mixedCountState = new Symbol(BIGINT, "mixed_cnt_state");
        var mixedUrlState = new Symbol(VARCHAR, "mixed_url_state");
        var mixedTagState = new Symbol(bounded, "mixed_tag_state");
        var mixedRowsState = new Symbol(BIGINT, "mixed_rows_state");
        var mixedPartial = new AggregationNode(
                new PlanNodeId("grouped_mixed"),
                mixedValues,
                ImmutableMap.of(
                        mixedCountState, masked(countBigint, userId, countMask),
                        mixedUrlState, masked(anyVarchar, url, valueMask),
                        mixedTagState, masked(anyBounded, tag, valueMask),
                        mixedRowsState, masked(anyBigint, userId, valueMask)),
                grouped,
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.empty());
        var scheme = new PartitioningScheme(
                Partitioning.create(FIXED_HASH_DISTRIBUTION, ImmutableList.of(key)),
                ImmutableList.of(key, mixedCountState, mixedUrlState, mixedTagState, mixedRowsState));
        var mixedFinal = new AggregationNode(
                new PlanNodeId("grouped_mixed_final"),
                partitionedExchange(new PlanNodeId("local_hash"), LOCAL, mixedPartial, scheme),
                ImmutableMap.of(
                        new Symbol(BIGINT, "distinct_users"), aggregate(countBigint, mixedCountState),
                        new Symbol(VARCHAR, "min_url_out"), aggregate(anyVarchar, mixedUrlState),
                        new Symbol(bounded, "min_tag_out"), aggregate(anyBounded, mixedTagState),
                        new Symbol(BIGINT, "rows_out"), aggregate(anyBigint, mixedRowsState)),
                grouped,
                ImmutableList.of(),
                Step.FINAL,
                Optional.empty());
        assertThat(prepare(TEST_SESSION, fragment(mixedPartial))).isInstanceOf(Prepared.class);
        var mixedFragment = fragment(mixedFinal);
        assertThat(prepare(TEST_SESSION, mixedFragment)).isInstanceOf(Prepared.class);
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, TEST_SESSION);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, mixedFragment), buffer);
            for (var pipeline : plan.pipelines()) {
                run(task, pipeline);
            }
            var rows = toMaterializedResult(ImmutableList.of(VARCHAR, BIGINT, VARCHAR, bounded, BIGINT), pages(buffer)).getMaterializedRows();
            assertThat(rows).satisfiesExactlyInAnyOrder(
                    row -> assertThat(row.getFields()).containsExactly("g1", 2L, "http://a", "tag_1", 99L),
                    row -> assertThat(row.getFields()).containsExactly("g2", 0L, "", null, 5L));
            assertClosed(task, buffer, plan.pipelines());
        }

        // Verify that TEST_SESSION binds the copy-on-retain VarcharExtremaAccumulatorFactory (not stock InOut):
        // the scan source overwrites its borrowed VariableWidthBlock backing slice after handing off each batch.
        var scanColumns = ImmutableList.of(key, url, tag);
        var planBuilder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var scan = planBuilder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(TABLE_SCAN_NODE_ID).setSymbols(scanColumns).setAssignmentsForSymbols(scanColumns));
        var scanPartial = new AggregationNode(
                new PlanNodeId("scan_varchar_partial"),
                scan,
                ImmutableMap.of(
                        minUrlOut, aggregate(minVarchar, url),
                        maxTagOut, aggregate(maxBounded, tag)),
                grouped,
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.empty());
        var batchPage1 = new Page(
                createStringsBlock("k1", "k1", "k2"),
                createStringsBlock("zeta_url", "beta_url", null),
                createStringsBlock("alpha_tag", "omega_tag", null));
        var batchPage2 = new Page(
                createStringsBlock("k1", "k2"),
                createStringsBlock("alpha_url", ""),
                createStringsBlock("mid_tag", "\u20ac_tag"));
        var overwritingPlanner = pageSourcePlanner((_, _, memory) -> new FixedPageSource(ImmutableList.of(batchPage1, batchPage2), memory)
        {
            private int emitted;

            @Override
            public SourcePage getNextSourcePage()
            {
                if (emitted == 1) {
                    overwriteVarcharRawSlices(batchPage1, (byte) 'X');
                }
                SourcePage next = super.getNextSourcePage();
                if (next != null) {
                    emitted++;
                }
                return next;
            }

            @Override
            public void close()
            {
                overwriteVarcharRawSlices(batchPage1, (byte) 'X');
                overwriteVarcharRawSlices(batchPage2, (byte) 'Y');
                super.close();
            }
        });
        var scanStates = runBatchScan(overwritingPlanner, scanPartial, "HashAggregationOperator");
        assertThat(toMaterializedResult(ImmutableList.of(VARCHAR, VARCHAR, bounded), scanStates).getMaterializedRows()).satisfiesExactlyInAnyOrder(
                row -> assertThat(row.getFields()).containsExactly("k1", "alpha_url", "omega_tag"),
                row -> assertThat(row.getFields()).containsExactly("k2", "", "\u20ac_tag"));
    }

    private static void overwriteVarcharRawSlices(Page page, byte fill)
    {
        for (int channel = 0; channel < page.getChannelCount(); channel++) {
            ((VariableWidthBlock) page.getBlock(channel)).getRawSlice().fill(fill);
        }
    }

    static Aggregation masked(ResolvedFunction function, Symbol input, Symbol mask)
    {
        return new Aggregation(function, ImmutableList.of(input.toSymbolReference()), false, Optional.empty(), Optional.empty(), Optional.of(mask));
    }

    @Test
    void testMixedDistinctPreflight()
    {
        var metadata = PLANNER_CONTEXT.getMetadata();
        var coercion = getCharVarcharCoercion(TEST_SESSION);
        var count = metadata.resolveBuiltinFunction(coercion, "count", ImmutableList.of(BIGINT));
        var anyLong = metadata.resolveBuiltinFunction(coercion, "any_value", ImmutableList.of(BIGINT));
        var anyText = metadata.resolveBuiltinFunction(coercion, "any_value", ImmutableList.of(VARCHAR));
        var countText = metadata.resolveBuiltinFunction(coercion, "count", ImmutableList.of(VARCHAR));
        var sum = metadata.resolveBuiltinFunction(coercion, "sum", ImmutableList.of(BIGINT));
        var countMask = new Symbol(BOOLEAN, "count_mask");
        var valueMask = new Symbol(BOOLEAN, "value_mask");
        var extraMask = new Symbol(BOOLEAN, "extra_mask");
        var text = new Symbol(VARCHAR, "text");
        var label = new Symbol(createVarcharType(3), "label");
        var users = new Symbol(BIGINT, "users");
        var total = new Symbol(BIGINT, "total");
        var other = new Symbol(BIGINT, "other");
        var winner = new Symbol(VARCHAR, "winner");
        var counted = masked(count, FIRST, countMask);
        var value = masked(anyLong, SECOND, valueMask);
        var partial = new AggregationNode(
                new PlanNodeId("mixed"),
                new ValuesNode(new PlanNodeId("values"), ImmutableList.of(SYMBOL, FIRST, SECOND, countMask, valueMask, extraMask, text, label)),
                ImmutableMap.of(users, counted, total, value),
                singleGroupingSet(ImmutableList.of(SYMBOL)),
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.empty());
        var result = AggregationNode.builderFrom(partial).setStep(Step.FINAL)
                .setAggregations(ImmutableMap.of(users, aggregate(count, FIRST), total, aggregate(anyLong, SECOND))).build();
        // Batch tasks copy each VARCHAR value they keep, so its input may be reader storage
        var named = AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(users, counted, total, value, winner, masked(anyText, text, valueMask))).build();
        var namedResult = AggregationNode.builderFrom(result)
                .setAggregations(ImmutableMap.of(users, aggregate(count, FIRST), total, aggregate(anyLong, SECOND), winner, aggregate(anyText, text))).build();
        var declined = new Declined("Unsupported AggregationNode at mixed");
        var spill = Session.builder(TEST_SESSION).setSystemProperty(SPILL_ENABLED, "true").build();
        for (var supported : ImmutableList.of(partial, result, named, namedResult)) {
            assertThat(prepare(TEST_SESSION, fragment(supported))).isInstanceOf(Prepared.class);
            assertThat(prepare(spill, fragment(supported))).isInstanceOf(Prepared.class);
        }
        // Without grouping keys, fixed-width stays on the fast global path while VARCHAR takes the general detaching path.
        for (var global : ImmutableList.of(partial, result)) {
            var node = AggregationNode.builderFrom(global).setGroupingSets(globalAggregation()).build();
            assertThat(prepare(TEST_SESSION, fragment(node))).isInstanceOf(Prepared.class);
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(node), node)).isTrue();
        }
        for (var global : ImmutableList.of(named, namedResult)) {
            var node = AggregationNode.builderFrom(global).setGroupingSets(globalAggregation()).build();
            assertThat(prepare(TEST_SESSION, fragment(node))).isInstanceOf(Prepared.class);
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(node), node)).isFalse();
        }
        var order = new OrderingScheme(ImmutableList.of(SECOND), ImmutableMap.of(SECOND, ASC_NULLS_LAST));
        var ordered = new Aggregation(anyLong, value.getArguments(), false, Optional.empty(), Optional.of(order), Optional.of(valueMask));
        assertThat(prepare(TEST_SESSION, fragment(AggregationNode.builderFrom(partial).setStep(Step.FINAL).build()))).isEqualTo(declined);
        for (var generalOnly : ImmutableList.of(
                AggregationNode.builderFrom(partial).setStep(Step.SINGLE).build(),
                AggregationNode.builderFrom(partial).setStep(Step.SINGLE).setAggregations(ImmutableMap.of(users, counted, total, ordered)).build(),
                AggregationNode.builderFrom(result).setStep(Step.PARTIAL).build(),
                AggregationNode.builderFrom(result).setStep(Step.INTERMEDIATE).build(),
                AggregationNode.builderFrom(result).setAggregations(ImmutableMap.of(users, aggregate(count, text), total, aggregate(anyLong, SECOND))).build(),
                AggregationNode.builderFrom(result).setAggregations(ImmutableMap.of(users, aggregate(count, FIRST), total, aggregate(anyLong, text))).build(),
                AggregationNode.builderFrom(result).setAggregations(ImmutableMap.of(users, aggregate(count, FIRST), winner, aggregate(anyText, label))).build())) {
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(generalOnly), generalOnly)).isFalse();
        }
        for (var calls : ImmutableList.of(
                ImmutableMap.of(users, masked(countText, FIRST, countMask), total, value),
                ImmutableMap.of(users, counted, total, masked(anyLong, text, valueMask)),
                ImmutableMap.of(users, counted, total, masked(anyLong, other, valueMask)),
                ImmutableMap.of(users, counted, total, masked(anyLong, SECOND, FIRST)),
                ImmutableMap.of(users, counted, total, masked(anyLong, SECOND, new Symbol(BOOLEAN, "missing"))),
                ImmutableMap.of(users, counted, total, new Aggregation(anyLong, value.getArguments(), true, Optional.empty(), Optional.empty(), Optional.of(valueMask))),
                ImmutableMap.of(users, counted, total, new Aggregation(anyLong, value.getArguments(), false, Optional.of(extraMask), Optional.empty(), Optional.of(valueMask))))) {
            assertThat(prepare(TEST_SESSION, fragment(AggregationNode.builderFrom(partial).setAggregations(calls).build()))).isEqualTo(declined);
        }
        for (var calls : ImmutableList.of(
                ImmutableMap.of(users, counted),
                ImmutableMap.of(total, value),
                ImmutableMap.of(users, counted, total, value, other, masked(count, SECOND, countMask)),
                ImmutableMap.of(users, counted, total, value, other, masked(anyLong, SECOND, extraMask)),
                ImmutableMap.of(users, counted, total, value, other, masked(sum, SECOND, valueMask)),
                ImmutableMap.of(users, counted, winner, masked(anyText, label, valueMask)),
                ImmutableMap.of(users, counted, new Symbol(DOUBLE, "wrong"), value),
                ImmutableMap.of(users, aggregate(count, FIRST), total, value),
                ImmutableMap.of(users, counted, total, aggregate(anyLong, SECOND)),
                ImmutableMap.of(users, counted, total, masked(anyLong, SECOND, countMask)))) {
            var node = AggregationNode.builderFrom(partial).setAggregations(calls).build();
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(node), node)).isFalse();
        }
        // The grouped mixed DISTINCT rule counts a masked VARCHAR.
        var textCount = AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(users, masked(countText, text, countMask), total, value)).build();
        assertThat(prepare(TEST_SESSION, fragment(textCount))).isInstanceOf(Prepared.class);
    }

    @Test
    void testMixedDistinctVarcharValueCopiesInput()
    {
        // V2 copies each VARCHAR value any_value keeps, so the reader can reuse the
        // storage of a batch once the aggregation returns.
        var metadata = PLANNER_CONTEXT.getMetadata();
        var coercion = getCharVarcharCoercion(TEST_SESSION);
        var count = metadata.resolveBuiltinFunction(coercion, "count", ImmutableList.of(BIGINT));
        var anyText = metadata.resolveBuiltinFunction(coercion, "any_value", ImmutableList.of(VARCHAR));
        var countMask = new Symbol(BOOLEAN, "count_mask");
        var valueMask = new Symbol(BOOLEAN, "value_mask");
        var text = new Symbol(VARCHAR, "text");
        var partial = new AggregationNode(
                new PlanNodeId("mixed"),
                new ValuesNode(new PlanNodeId("values"), ImmutableList.of(SYMBOL, FIRST, text, countMask, valueMask)),
                ImmutableMap.of(new Symbol(BIGINT, "users"), masked(count, FIRST, countMask), new Symbol(VARCHAR, "winner"), masked(anyText, text, valueMask)),
                singleGroupingSet(ImmutableList.of(SYMBOL)),
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.empty());
        var input = new Page(
                createLongsBlock(1L, 1L),
                createLongsBlock(10L, null),
                createStringsBlock(null, "bb"),
                createBooleansBlock(true, false),
                createBooleansBlock(false, true));
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, TEST_SESSION);
            var buffer = outputBuffer(task);
            var factory = getOnlyElement(createTestingV2Planner().bind(task, prepared(task, fragment(partial)), buffer).pipelines().stream()
                    .flatMap(pipeline -> pipeline.operators().stream())
                    .filter(operator -> operator.planNodeId().equals(partial.getId()))
                    .toList());
            assertThat(factory.name()).isEqualTo("HashAggregationOperator");
            var driverContext = task.addPipelineContext(0, true, true, false).addDriverContext();
            ExecutionContext context = V2DriverHarness.executionContext(driverContext, 1, partial.getId(), factory.name(), new TestingControl());
            List<Page> results = new ArrayList<>();
            try (var operator = (HashAggregationOperator) factory.createOperator(context)) {
                OperatorOutput unexpected = _ -> {
                    throw new AssertionError("Unexpected output");
                };
                assertThat(operator.process(TestingBatches.fromPage(input), unexpected)).isTrue();
                // The reader reuses the storage for its next batch
                Slice storage = ((VariableWidthBlock) input.getBlock(2)).getRawSlice();
                byte[] original = storage.getBytes();
                storage.fill((byte) 'X');
                operator.finish(batch -> results.add(TestingBatches.copy(batch)));
                storage.setBytes(0, original);
            }
            finally {
                V2DriverHarness.closeLeaseAfterRelease(context);
            }
            assertThat(toMaterializedResult(ImmutableList.of(BIGINT, BIGINT, VARCHAR), results).getMaterializedRows())
                    .singleElement()
                    .satisfies(row -> assertThat(row.getFields()).containsExactly(1L, 1L, "bb"));
            buffer.destroy();
        }
    }

    @ParameterizedTest
    @CsvSource({
            "true,  0.8, true",
            "false, 0.8, false",
            "true,  1.0, false",
    })
    void testAdaptivePartialAggregationSessionProperty(boolean enabled, double threshold, boolean expectBypass)
    {
        var metadata = PLANNER_CONTEXT.getMetadata();
        var count = metadata.resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "count", ImmutableList.of(BIGINT));
        var partial = new AggregationNode(
                new PlanNodeId("adaptive"),
                new ValuesNode(new PlanNodeId("values"), ImmutableList.of(SYMBOL, FIRST)),
                ImmutableMap.of(new Symbol(BIGINT, "c"), aggregate(count, FIRST)),
                singleGroupingSet(ImmutableList.of(SYMBOL)),
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.empty());
        Session session = Session.builder(TEST_SESSION)
                .setSystemProperty(ADAPTIVE_PARTIAL_AGGREGATION_ENABLED, Boolean.toString(enabled))
                .setSystemProperty(ADAPTIVE_PARTIAL_AGGREGATION_UNIQUE_ROWS_RATIO_THRESHOLD, Double.toString(threshold))
                .build();
        var planner = createTestingV2Planner(new TaskManagerConfig().setMaxPartialAggregationMemoryUsage(DataSize.of(16, KILOBYTE)));
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var factory = getOnlyElement(planner.bind(task, prepared(task, fragment(partial)), buffer).pipelines().stream()
                    .flatMap(pipeline -> pipeline.operators().stream())
                    .filter(operator -> operator.planNodeId().equals(partial.getId()))
                    .toList());
            var driverContext = task.addPipelineContext(0, true, true, false).addDriverContext();
            ExecutionContext context = V2DriverHarness.executionContext(driverContext, 1, partial.getId(), factory.name(), new TestingControl());
            try (var operator = (HashAggregationOperator) factory.createOperator(context)) {
                for (int b = 0; b < 8; b++) {
                    Page page = new Page(
                            createLongSequenceBlock(b * 1_000, (b + 1) * 1_000),
                            createLongSequenceBlock(0, 1_000));
                    assertThat(operator.process(TestingBatches.fromPage(page), _ -> true)).isTrue();
                }
                operator.finish(_ -> true);
                operator.verifyReleased();
            }
            finally {
                V2DriverHarness.closeLeaseAfterRelease(context);
                buffer.destroy();
            }
            long bypassed = ((LongCount) context.stats().toOperatorStats().getMetrics().getMetrics()
                    .get("Input rows processed without partial aggregation enabled")).getTotal();
            if (expectBypass) {
                assertThat(bypassed).isPositive();
            }
            else {
                assertThat(bypassed).isZero();
            }
        }
    }

    @ParameterizedTest
    @MethodSource("groupedCountTypes")
    void testGroupedCountPreflight(Type type)
    {
        var metadata = PLANNER_CONTEXT.getMetadata();
        var count = metadata.resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "count", ImmutableList.of(type));
        var countIf = metadata.resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "count_if", ImmutableList.of(BOOLEAN));
        var marker = new Symbol(type, "marker");
        var mask = new Symbol(BOOLEAN, "mask");
        var output = new Symbol(BIGINT, "output");
        var wrong = new Symbol(BOOLEAN, "wrong");
        var partial = new AggregationNode(
                new PlanNodeId("counts"),
                new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, SECOND, marker, mask)),
                ImmutableMap.of(output, aggregate(count, marker)),
                singleGroupingSet(ImmutableList.of(FIRST)),
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.empty());
        var result = AggregationNode.builderFrom(partial).setStep(Step.FINAL).setAggregations(ImmutableMap.of(output, aggregate(count, SECOND))).build();
        var declined = new Declined("Unsupported AggregationNode at counts");
        var spill = Session.builder(TEST_SESSION).setSystemProperty(SPILL_ENABLED, "true").build();
        for (var supported : ImmutableList.of(partial, result)) {
            var global = AggregationNode.builderFrom(supported).setGroupingSets(globalAggregation()).build();
            var call = getOnlyElement(supported.getAggregations().values());
            var wrongOutput = AggregationNode.builderFrom(supported).setAggregations(ImmutableMap.of(wrong, call)).build();
            assertThat(prepare(TEST_SESSION, fragment(supported))).isInstanceOf(Prepared.class);
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(supported), supported)).isTrue();
            assertThat(prepare(TEST_SESSION, fragment(global))).isInstanceOf(Prepared.class);
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(global), global)).isFalse();
            if (supported.getStep() == Step.FINAL) {
                assertThat(prepare(TEST_SESSION, fragment(wrongOutput))).isEqualTo(declined);
            }
            else {
                assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(wrongOutput), wrongOutput)).isFalse();
            }
            assertThat(prepare(spill, fragment(supported))).isInstanceOf(Prepared.class);
        }
        for (var generalOnly : ImmutableList.of(
                AggregationNode.builderFrom(partial).setStep(Step.SINGLE).build(),
                AggregationNode.builderFrom(result).setStep(Step.INTERMEDIATE).build(),
                AggregationNode.builderFrom(partial).setStep(Step.FINAL).build())) {
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(generalOnly), generalOnly)).isFalse();
        }
        var arguments = ImmutableList.<Expression>of(marker.toSymbolReference());
        for (var invalid : ImmutableList.of(
                aggregate(count, SECOND),
                new Aggregation(count, arguments, true, Optional.empty(), Optional.empty(), Optional.empty()),
                new Aggregation(count, arguments, false, Optional.of(mask), Optional.empty(), Optional.empty()))) {
            var node = AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(output, invalid)).build();
            assertThat(prepare(TEST_SESSION, fragment(node))).isEqualTo(declined);
        }
        for (var generalCall : ImmutableList.of(
                aggregate(countIf, mask),
                new Aggregation(count, arguments, false, Optional.empty(), Optional.empty(), Optional.of(mask)))) {
            var node = AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(output, generalCall)).build();
            assertThat(prepare(TEST_SESSION, fragment(node))).isInstanceOf(Prepared.class);
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(node), node)).isFalse();
        }
    }

    private static List<Type> groupedCountTypes()
    {
        return ImmutableList.of(BOOLEAN, INTEGER);
    }

    @Test
    void testGroupedSampleDeviationPreflight()
    {
        var metadata = PLANNER_CONTEXT.getMetadata();
        var coercion = getCharVarcharCoercion(TEST_SESSION);
        var sample = metadata.resolveBuiltinFunction(coercion, "stddev_samp", ImmutableList.of(BIGINT));
        var population = metadata.resolveBuiltinFunction(coercion, "stddev_pop", ImmutableList.of(BIGINT));
        var floating = metadata.resolveBuiltinFunction(coercion, "stddev", ImmutableList.of(DOUBLE));
        var state = new Symbol(RowType.anonymousRow(BIGINT, DOUBLE, DOUBLE), "state");
        var average = new Symbol(RowType.anonymousRow(DOUBLE, BIGINT), "average");
        var value = new Symbol(DOUBLE, "value");
        var output = new Symbol(DOUBLE, "output");
        var mask = new Symbol(BOOLEAN, "mask");
        var partial = new AggregationNode(
                new PlanNodeId("deviation"),
                new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, SECOND, value, mask, average, state)),
                ImmutableMap.of(state, aggregate(sample, SECOND)),
                singleGroupingSet(ImmutableList.of(FIRST)),
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.empty());
        var result = AggregationNode.builderFrom(partial).setStep(Step.FINAL).setAggregations(ImmutableMap.of(output, aggregate(sample, state))).build();
        var declined = new Declined("Unsupported AggregationNode at deviation");
        var spill = Session.builder(TEST_SESSION).setSystemProperty(SPILL_ENABLED, "true").build();
        for (var supported : ImmutableList.of(partial, result)) {
            assertThat(prepare(TEST_SESSION, fragment(supported))).isInstanceOf(Prepared.class);
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(supported), supported)).isTrue();
            assertThat(prepare(spill, fragment(supported))).isInstanceOf(Prepared.class);
            var global = AggregationNode.builderFrom(supported).setGroupingSets(globalAggregation()).build();
            assertThat(prepare(TEST_SESSION, fragment(global))).isInstanceOf(Prepared.class);
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(global), global)).isFalse();
        }
        var single = AggregationNode.builderFrom(partial).setStep(Step.SINGLE).setAggregations(ImmutableMap.of(output, aggregate(sample, SECOND))).build();
        var intermediate = AggregationNode.builderFrom(result).setStep(Step.INTERMEDIATE).setAggregations(ImmutableMap.of(state, aggregate(sample, state))).build();
        assertThat(prepare(TEST_SESSION, fragment(single))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(single), single)).isFalse();
        assertThat(prepare(TEST_SESSION, fragment(intermediate))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(intermediate), intermediate)).isFalse();
        var masked = new Aggregation(sample, ImmutableList.of(SECOND.toSymbolReference()), false, Optional.empty(), Optional.empty(), Optional.of(mask));
        assertThat(prepare(TEST_SESSION, fragment(AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(state, aggregate(sample, value))).build()))).isEqualTo(declined);
        for (var generalCall : ImmutableList.of(aggregate(floating, value), aggregate(population, SECOND), masked)) {
            var node = AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(state, generalCall)).build();
            assertThat(prepare(TEST_SESSION, fragment(node))).isInstanceOf(Prepared.class);
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(node), node)).isFalse();
        }
        var wrongPartial = AggregationNode.builderFrom(partial).setAggregations(ImmutableMap.of(average, aggregate(sample, SECOND))).build();
        var wrongResult = AggregationNode.builderFrom(result).setAggregations(ImmutableMap.of(SYMBOL, aggregate(sample, state))).build();
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(wrongPartial), wrongPartial)).isFalse();
        assertThat(prepare(TEST_SESSION, fragment(wrongResult))).isEqualTo(declined);
        for (var generalOnly : ImmutableList.of(aggregate(sample, average), aggregate(sample, SECOND), aggregate(population, state), aggregate(floating, state))) {
            var node = AggregationNode.builderFrom(result).setAggregations(ImmutableMap.of(output, generalOnly)).build();
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(node), node)).isFalse();
        }
    }

    @Test
    void testUnsupportedAggregationStates()
    {
        // A single state alone does not qualify a function. variance uses a state of three fields.
        var metadata = PLANNER_CONTEXT.getMetadata();
        var variance = metadata.resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "variance", ImmutableList.of(BIGINT));
        var sum = metadata.resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "sum", ImmutableList.of(BIGINT));
        var bounded = new Symbol(createVarcharType(8), "bounded");
        var countBounded = metadata.resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "count", ImmutableList.of(bounded.type()));
        var mask = new Symbol(BOOLEAN, "mask");
        var distinct = new Aggregation(sum, ImmutableList.of(FIRST.toSymbolReference()), true, Optional.empty(), Optional.empty(), Optional.empty());
        for (var type : ImmutableList.of(BIGINT, VARCHAR)) {
            var count = metadata.resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "count", ImmutableList.of(type));
            var intermediate = new AggregationNode(
                    new PlanNodeId("intermediate"),
                    new ValuesNode(new PlanNodeId("input"), ImmutableList.of(FIRST, SECOND)),
                    ImmutableMap.of(FIRST, aggregate(count, FIRST)),
                    singleGroupingSet(ImmutableList.of(SECOND)),
                    ImmutableList.of(),
                    Step.INTERMEDIATE,
                    Optional.empty());
            assertThat(prepare(TEST_SESSION, fragment(intermediate))).isInstanceOf(Prepared.class);
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(intermediate), intermediate)).isFalse();
        }
        var filtered = new Aggregation(sum, ImmutableList.of(FIRST.toSymbolReference()), false, Optional.of(mask), Optional.empty(), Optional.empty());
        for (Aggregation invalid : ImmutableList.of(distinct, filtered)) {
            var partial = new AggregationNode(
                    new PlanNodeId("partial"),
                    new ValuesNode(new PlanNodeId("input"), ImmutableList.of(FIRST, SECOND, mask, bounded)),
                    ImmutableMap.of(new Symbol(BIGINT, "sum"), invalid),
                    singleGroupingSet(ImmutableList.of(SECOND)),
                    ImmutableList.of(),
                    Step.PARTIAL,
                    Optional.empty());
            assertThat(prepare(TEST_SESSION, fragment(partial))).isEqualTo(new Declined("Unsupported AggregationNode at partial"));
        }
        for (Aggregation generalOnly : ImmutableList.of(aggregate(variance, FIRST), aggregate(countBounded, bounded))) {
            var partial = new AggregationNode(
                    new PlanNodeId("partial"),
                    new ValuesNode(new PlanNodeId("input"), ImmutableList.of(FIRST, SECOND, mask, bounded)),
                    ImmutableMap.of(new Symbol(BIGINT, "sum"), generalOnly),
                    singleGroupingSet(ImmutableList.of(SECOND)),
                    ImmutableList.of(),
                    Step.PARTIAL,
                    Optional.empty());
            assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(partial), partial)).isFalse();
        }
    }

    static Aggregation aggregate(ResolvedFunction function, Symbol... inputs)
    {
        return new Aggregation(function, Arrays.stream(inputs).<Expression>map(Symbol::toSymbolReference).collect(toImmutableList()), false, Optional.empty(), Optional.empty(), Optional.empty());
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
    void testMarkDistinctAndDistinctLimitPlanning()
    {
        Session session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        Symbol marker1 = new Symbol(BOOLEAN, "m1");
        Symbol marker2 = new Symbol(BOOLEAN, "m2");
        Symbol unique = new Symbol(BIGINT, "unique");
        var values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, SECOND));
        var scan = PLAN_FRAGMENT.getRoot();

        // MarkDistinct accepts FIXED_HASH, stacked MarkDistinct via localStream, AssignUniqueId, and split-partitioned scan;
        // propagates SINGLE when required from above (e.g., final DistinctLimit), and declines non-BOOLEAN marker.
        var hashExchange = partitionedExchange(new PlanNodeId("hash"), LOCAL, values, ImmutableList.of(FIRST));
        var stacked = new MarkDistinctNode(
                new PlanNodeId("mark2"),
                new MarkDistinctNode(new PlanNodeId("mark1"), hashExchange, marker1, ImmutableList.of(FIRST, SECOND)),
                marker2,
                ImmutableList.of(FIRST));
        assertThat(V2LocalExecutionPlanner.prepare(session, fragment(stacked))).isInstanceOf(Prepared.class);

        var uniqueId = new AssignUniqueId(new PlanNodeId("uid"), scan, unique);
        var markOverUnique = new MarkDistinctNode(new PlanNodeId("mark_uid"), uniqueId, marker1, ImmutableList.of(unique, SYMBOL));
        assertThat(V2LocalExecutionPlanner.prepare(session, PLAN_FRAGMENT.withRoot(markOverUnique))).isInstanceOf(Prepared.class);

        var markOverGather = new MarkDistinctNode(new PlanNodeId("mark_gather"), gatheringExchange(new PlanNodeId("gather"), LOCAL, scan), marker1, ImmutableList.of(SYMBOL));
        assertThat(V2LocalExecutionPlanner.prepare(session, PLAN_FRAGMENT.withRoot(markOverGather))).isInstanceOf(Prepared.class);

        var singleAboveMarkScan = new DistinctLimitNode(
                new PlanNodeId("dl_above_mark"),
                new MarkDistinctNode(new PlanNodeId("mark_scan"), scan, marker1, ImmutableList.of(SYMBOL)),
                5,
                false,
                ImmutableList.of(SYMBOL));
        assertThat(V2LocalExecutionPlanner.prepare(session, PLAN_FRAGMENT.withRoot(singleAboveMarkScan))).isInstanceOf(Declined.class);

        var badMarker = new MarkDistinctNode(new PlanNodeId("mark_bad"), values, new Symbol(BIGINT, "bad"), ImmutableList.of(FIRST));
        assertThat(V2LocalExecutionPlanner.prepare(session, fragment(badMarker))).isInstanceOf(Declined.class);

        // DistinctLimit accepts partial over parallel scan and final over gather/values; declines final over parallel scan.
        var partialLimit = new DistinctLimitNode(new PlanNodeId("dl_partial"), scan, 5, true, ImmutableList.of(SYMBOL));
        assertThat(V2LocalExecutionPlanner.prepare(session, PLAN_FRAGMENT.withRoot(partialLimit))).isInstanceOf(Prepared.class);

        var finalOverScan = new DistinctLimitNode(new PlanNodeId("dl_scan"), scan, 5, false, ImmutableList.of(SYMBOL));
        assertThat(V2LocalExecutionPlanner.prepare(session, PLAN_FRAGMENT.withRoot(finalOverScan))).isInstanceOf(Declined.class);

        var finalOverGather = new DistinctLimitNode(new PlanNodeId("dl_gather"), gatheringExchange(new PlanNodeId("gather2"), LOCAL, scan), 5, false, ImmutableList.of(SYMBOL));
        assertThat(V2LocalExecutionPlanner.prepare(session, PLAN_FRAGMENT.withRoot(finalOverGather))).isInstanceOf(Prepared.class);

        // A local merge needs a fixed number of ordered producers, which the final DistinctLimit is not.
        var ordering = new OrderingScheme(ImmutableList.of(SYMBOL), ImmutableMap.of(SYMBOL, DESC_NULLS_FIRST));
        assertThat(V2LocalExecutionPlanner.prepare(session, PLAN_FRAGMENT.withRoot(ExchangeNode.mergingExchange(new PlanNodeId("dl_merge"), LOCAL, finalOverGather, ordering))))
                .isEqualTo(new Declined("Incompatible stream requirement above final DistinctLimitNode dl_gather"));

        // Final DistinctLimit 0 binds and never opens or reads its source.
        var zero = new DistinctLimitNode(new PlanNodeId("dl_zero"), new ValuesNode(new PlanNodeId("v"), ImmutableList.of(FIRST)), 0, false, ImmutableList.of(FIRST));
        try (var executor = newSingleThreadScheduledExecutor()) {
            TaskContext task = v2TaskContext(executor, executor, TEST_SESSION);
            PartitionedOutputBuffer buffer = outputBuffer(task);
            V2LocalExecutionPlan plan = createTestingV2Planner().bind(task, prepared(task, fragment(zero)), buffer);
            PipelinePlan pipeline = getOnlyElement(plan.pipelines());
            var driver = task.addPipelineContext(pipeline.getPipelineId(), true, true, false).addDriverContext();
            var unread = new EndpointFactory<Source>(0, pipeline.source().planNodeId(), "unread", _ -> new Source()
            {
                @Override
                public void start(Optional<Split> split)
                {
                    throw new AssertionError("started source for DistinctLimit 0");
                }

                @Override
                public void produce(OperatorOutput output)
                {
                    throw new AssertionError("read past DistinctLimit 0");
                }
            });
            Driver.run(driver, new TestingControl(), unread, pipeline.operators(), pipeline.sink(), Optional.empty(), unread::close);
            assertThat(driver.getV2Accounting().operators()).extracting(V2OperatorStats::operatorType)
                    .containsExactly("unread", "DistinctLimitOperator", "TaskOutputSink");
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
    void testSingleSumsOverHashedUnion()
    {
        // TPC-DS Q75 sums the sales of each year and item over the UNION DISTINCT of three channels. The
        // local exchange hashes the rows of every channel on the year and item, so each reader holds whole groups
        var year = new Symbol(INTEGER, "year");
        var item = new Symbol(INTEGER, "item");
        var quantity = new Symbol(INTEGER, "quantity");
        var amount = new Symbol(createDecimalType(8, 2), "amount");
        var columns = ImmutableList.of(year, item, quantity, amount);
        var channels = ImmutableList.<PlanNode>of(channelSales("store", columns), channelSales("catalog", columns), channelSales("web", columns));
        var union = hashUnion(new PlanNodeId("union"), channels, ImmutableList.of(year, item), columns);
        var distinct = new AggregationNode(new PlanNodeId("distinct"), union, ImmutableMap.of(), singleGroupingSet(columns), ImmutableList.of(), Step.FINAL, Optional.empty());
        var sales = new Symbol(BIGINT, "sales");
        var project = new ProjectNode(new PlanNodeId("cast"), distinct, Assignments.builder()
                .putIdentities(ImmutableList.of(year, item, amount))
                .put(sales, new Cast(quantity.toSymbolReference(), BIGINT))
                .build());
        var metadata = PLANNER_CONTEXT.getMetadata();
        var coercion = getCharVarcharCoercion(TEST_SESSION);
        var sumSales = metadata.resolveBuiltinFunction(coercion, "sum", ImmutableList.of(BIGINT));
        var sumAmount = metadata.resolveBuiltinFunction(coercion, "sum", ImmutableList.of(amount.type()));
        var totals = new AggregationNode(
                new PlanNodeId("totals"),
                project,
                ImmutableMap.of(new Symbol(BIGINT, "total_sales"), aggregate(sumSales, sales), new Symbol(sumAmount.signature().getReturnType(), "total_amount"), aggregate(sumAmount, amount)),
                singleGroupingSet(ImmutableList.of(year, item)),
                ImmutableList.of(),
                Step.SINGLE,
                Optional.empty());
        assertThat(prepare(TEST_SESSION, fragment(totals, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);
        // The same readers hold the whole groups of a FINAL step above a projection
        var distinctSales = new AggregationNode(new PlanNodeId("distinct_sales"), project, ImmutableMap.of(), singleGroupingSet(ImmutableList.of(year, item, sales)), ImmutableList.of(), Step.FINAL, Optional.empty());
        assertThat(prepare(TEST_SESSION, fragment(distinctSales, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);

        // Hashing a column that is not a grouping key splits groups; a SINGLE stddev over the valid hashed union takes the general path.
        var byQuantity = hashUnion(union.getId(), channels, ImmutableList.of(year, quantity), columns);
        var stddev = metadata.resolveBuiltinFunction(coercion, "stddev", ImmutableList.of(BIGINT));
        assertThat(prepare(
                TEST_SESSION,
                fragment(totals.replaceChildren(ImmutableList.of(project.replaceChildren(ImmutableList.of(distinct.replaceChildren(ImmutableList.of(byQuantity)))))), FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                .isEqualTo(new Declined("Single stream required above exchange union"));
        var singleStddev = AggregationNode.builderFrom(totals).setAggregations(ImmutableMap.of(new Symbol(DOUBLE, "deviation"), aggregate(stddev, sales))).build();
        var singleStddevFragment = fragment(singleStddev, FIXED_HASH_DISTRIBUTION, ImmutableList.of());
        assertThat(prepare(TEST_SESSION, singleStddevFragment)).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, singleStddevFragment, singleStddev)).isFalse();
    }

    @Test
    void testStreamingAggregationOverUniqueIds()
            throws Exception
    {
        var id = new Symbol(BIGINT, "id");
        var large = new Symbol(BOOLEAN, "large");
        var project = new ProjectNode(new PlanNodeId("project"), new AssignUniqueId(new PlanNodeId("unique"), PLAN_FRAGMENT.getRoot(), id), Assignments.builder()
                .putIdentities(ImmutableList.of(id, SYMBOL))
                .put(large, comparison(GREATER_THAN_OR_EQUAL, SYMBOL.toSymbolReference(), new Constant(BIGINT, 5L)))
                .build());
        var function = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "bool_or", ImmutableList.of(BOOLEAN));
        var plain = aggregate(function, large);
        var masked = new Aggregation(function, plain.getArguments(), false, Optional.empty(), Optional.empty(), Optional.of(large));

        // The rows of an id never leave the driver that assigned it
        var byId = singleAggregation(project, id, plain, true);
        assertThat(prepare(TEST_SESSION, scanFragment(byId, SOURCE_DISTRIBUTION))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, scanFragment(byId, SOURCE_DISTRIBUTION), byId)).isTrue();
        var pages = runBatchScan(fixedPagePlanner(new Page(createLongsBlock(4, 9, 2))), byId, "AssignUniqueIdOperator", "ProjectOperator", "StreamingAggregationOperator");
        assertThat(toMaterializedResult(ImmutableList.of(BIGINT, BOOLEAN), pages).getMaterializedRows())
                .extracting(row -> row.getField(1))
                .containsExactly(false, true, false);

        // A masked call takes the general path, and other keys can repeat across splits
        var maskedById = singleAggregation(project, id, masked, true);
        assertThat(prepare(TEST_SESSION, scanFragment(maskedById, SOURCE_DISTRIBUTION))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, scanFragment(maskedById, SOURCE_DISTRIBUTION), maskedById)).isFalse();
        assertThat(prepare(TEST_SESSION, scanFragment(singleAggregation(project, SYMBOL, plain, true), SOURCE_DISTRIBUTION)))
                .isEqualTo(new Declined("Single stream required above scan " + TABLE_SCAN_NODE_ID));
    }

    @Test
    void testAggregationOverPartitionedSplits()
    {
        var connector = new PartitioningHandle(Optional.of(TEST_CATALOG_HANDLE), Optional.of(new ConnectorTransactionHandle() {}), new ConnectorPartitioningHandle() {});
        var max = aggregate(PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "max", ImmutableList.of(BIGINT)), SYMBOL);
        var scan = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION).tableScan(table -> table
                .setTableHandle(TEST_TABLE_HANDLE)
                .setNodeId(TABLE_SCAN_NODE_ID)
                .setSymbols(ImmutableList.of(SYMBOL))
                .setAssignmentsForSymbols(ImmutableList.of(SYMBOL))
                .setUseConnectorNodePartitioning(Optional.of(true)));

        // Each split holds whole groups, and these nodes keep its rows on its driver
        for (PlanNode source : List.of(
                scan,
                new FilterNode(new PlanNodeId("filter"), scan, comparison(LESS_THAN, SYMBOL.toSymbolReference(), new Constant(BIGINT, 5L))),
                new ProjectNode(new PlanNodeId("project"), scan, Assignments.identity(SYMBOL)),
                new GroupIdNode(new PlanNodeId("groups"), scan, ImmutableList.of(ImmutableList.of(SYMBOL)), ImmutableMap.of(SYMBOL, SYMBOL), ImmutableList.of(), SECOND),
                new SampleNode(new PlanNodeId("sample"), scan, 0.5, SampleNode.Type.SYSTEM))) {
            assertThat(prepare(TEST_SESSION, scanFragment(singleAggregation(source, SYMBOL, max, false), connector))).as(source.getId().toString()).isInstanceOf(Prepared.class);
        }

        // Otherwise the aggregation needs every row on one driver, which a scan does not give
        var grouped = singleAggregation(scan, SYMBOL, max, false);
        for (PlanFragment fragment : List.of(
                scanFragment(singleAggregation(scan.withUseConnectorNodePartitioning(false), SYMBOL, max, false), connector),
                scanFragment(grouped, SOURCE_DISTRIBUTION),
                scanFragment(new LimitNode(new PlanNodeId("limit"), grouped, 1, false), connector))) {
            assertThat(prepare(TEST_SESSION, fragment)).isEqualTo(new Declined("Single stream required above scan " + TABLE_SCAN_NODE_ID));
        }
    }

    private static AggregationNode singleAggregation(PlanNode source, Symbol key, Aggregation call, boolean streamable)
    {
        return new AggregationNode(
                new PlanNodeId("aggregation"),
                source,
                ImmutableMap.of(new Symbol(call.getResolvedFunction().signature().getReturnType(), "result"), call),
                singleGroupingSet(ImmutableList.of(key)),
                streamable ? ImmutableList.of(key) : ImmutableList.of(),
                Step.SINGLE,
                Optional.empty());
    }

    private static PlanFragment scanFragment(PlanNode root, PartitioningHandle distribution)
    {
        return fragment(root, distribution, ImmutableList.of(TABLE_SCAN_NODE_ID));
    }

    // A channel's repartitioned sales, under its own names for the union's columns
    private static RemoteSourceNode channelSales(String channel, List<Symbol> columns)
    {
        var inputs = columns.stream().map(column -> new Symbol(column.type(), channel + "_" + column.name())).collect(toImmutableList());
        return new RemoteSourceNode(new PlanNodeId(channel), new PlanFragmentId(channel + "_stage"), inputs, Optional.empty(), REPARTITION, RetryPolicy.NONE);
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

    private static AdaptivePlanNode adaptive(String id, PlanNode current)
    {
        var initial = new RemoteSourceNode(new PlanNodeId(id + "_initial"), new PlanFragmentId("initial"), current.getOutputSymbols(), Optional.empty(), GATHER, RetryPolicy.NONE);
        return new AdaptivePlanNode(new PlanNodeId(id), initial, ImmutableSet.copyOf(current.getOutputSymbols()), current);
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

    // Replace only the network read. Keep the planned exchange, shard assignments and operators.
    // One driver reads every page. A staged build's producers stage until every planned driver
    // has run, so those run empty after it, as every planned driver binds before the pipeline closes.
    private static void runRemoteInput(TaskContext task, PipelinePlan pipeline, Page... pages)
    {
        var context = task.addPipelineContext(pipeline.getPipelineId(), true, pipeline.isOutputDriver(), false);
        pipeline.remoteSplitReceiver().orElseThrow().noMoreSplits();
        int drivers = pipeline.sink().name().equals("HashBuildStagingSink") ? pipeline.getDriverInstances().orElseThrow() : 1;
        for (int i = 0; i < drivers; i++) {
            var driver = context.addDriverContext();
            try (var source = ValuesSource.createOperatorFactory(0, pipeline.source().planNodeId(), i == 0 ? ImmutableList.copyOf(pages) : ImmutableList.of())) {
                Driver.run(driver, new TestingControl(), source, pipeline.operators(), pipeline.sink(), Optional.empty(), i == drivers - 1 ? pipeline::noMoreDrivers : () -> {});
                driver.finished();
            }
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
