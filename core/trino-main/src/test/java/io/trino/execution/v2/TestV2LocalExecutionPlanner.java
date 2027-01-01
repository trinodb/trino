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
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.connector.TestingColumnHandle;
import io.trino.cost.StatsAndCosts;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.TestingPageSourceProvider;
import io.trino.execution.buffer.OutputBufferStateMachine;
import io.trino.execution.buffer.PartitionedOutputBuffer;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.V2LocalExecutionPlanner.Declined;
import io.trino.execution.v2.V2LocalExecutionPlanner.JoinBinding;
import io.trino.execution.v2.V2LocalExecutionPlanner.JoinDynamicFilters;
import io.trino.execution.v2.V2LocalExecutionPlanner.Prepared;
import io.trino.execution.v2.V2LocalExecutionPlanner.StreamRequirement;
import io.trino.execution.v2.scheduler.DriverScheduler;
import io.trino.execution.v2.scheduler.DriverScheduler.DownstreamFinishedException;
import io.trino.memory.context.SimpleLocalMemoryContext;
import io.trino.metadata.OutputTableHandle;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.Split;
import io.trino.metadata.TableExecuteHandle;
import io.trino.metadata.TableFunctionHandle;
import io.trino.operator.PageOrdering;
import io.trino.operator.PagesIndexOrdering;
import io.trino.operator.RetryPolicy;
import io.trino.operator.TaskContext;
import io.trino.operator.TestScanFilterAndProjectOperator.SinglePagePageSource;
import io.trino.operator.TestingSourcePage;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.base.util.Lazy;
import io.trino.plugin.tpch.TpchPartitioningHandle;
import io.trino.plugin.tpch.TpchTransactionHandle;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorOutputTableHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorPartitioningHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTableExecuteHandle;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.FixedPageSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.connector.WriterScalingOptions;
import io.trino.spi.function.table.ConnectorTableFunctionHandle;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.IntervalField;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.split.EmptySplit;
import io.trino.sql.DynamicFilters;
import io.trino.sql.gen.OrderingCompiler;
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
import io.trino.sql.planner.TestingWriterTarget;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.AdaptivePlanNode;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.DynamicFilterSourceNode;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.DistributionType;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.MergeProcessorNode;
import io.trino.sql.planner.plan.MergeWriterNode;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PatternRecognitionNode;
import io.trino.sql.planner.plan.PatternRecognitionNode.Measure;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.RowsPerMatch;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.StatisticAggregations;
import io.trino.sql.planner.plan.StatisticAggregationsDescriptor;
import io.trino.sql.planner.plan.TableExecuteNode;
import io.trino.sql.planner.plan.TableFinishNode;
import io.trino.sql.planner.plan.TableFunctionProcessorNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TableUpdateNode;
import io.trino.sql.planner.plan.TableWriterNode;
import io.trino.sql.planner.plan.TableWriterNode.CreateTarget;
import io.trino.sql.planner.plan.TableWriterNode.TableExecuteTarget;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.sql.planner.rowpattern.ExpressionAndValuePointers;
import io.trino.sql.planner.rowpattern.ir.IrLabel;
import io.trino.testing.MaterializedRow;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.Maps.filterKeys;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.ADAPTIVE_PARTIAL_AGGREGATION_ENABLED;
import static io.trino.SystemSessionProperties.ADAPTIVE_PARTIAL_AGGREGATION_UNIQUE_ROWS_RATIO_THRESHOLD;
import static io.trino.SystemSessionProperties.COLUMNAR_FILTER_EVALUATION_ENABLED;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_ROW_FILTERING;
import static io.trino.SystemSessionProperties.FLAT_SORT_BUFFER_ENABLED;
import static io.trino.SystemSessionProperties.JOIN_HOT_KEY_SALTING_ENABLED;
import static io.trino.SystemSessionProperties.JOIN_SHORT_CIRCUIT_ENABLED;
import static io.trino.SystemSessionProperties.MAX_MEMORY_PER_PARTITION_WRITER;
import static io.trino.SystemSessionProperties.QUERY_MAX_MEMORY_PER_NODE;
import static io.trino.SystemSessionProperties.RETRY_POLICY;
import static io.trino.SystemSessionProperties.SCALE_WRITERS;
import static io.trino.SystemSessionProperties.SPILL_ENABLED;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.SystemSessionProperties.TASK_MAX_WRITER_COUNT;
import static io.trino.SystemSessionProperties.TASK_MIN_WRITER_COUNT;
import static io.trino.SystemSessionProperties.TASK_SCALE_WRITERS_ENABLED;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.SystemSessionProperties.getExchangeCompressionCodec;
import static io.trino.block.BlockAssertions.createBooleansBlock;
import static io.trino.block.BlockAssertions.createCharsBlock;
import static io.trino.block.BlockAssertions.createDoublesBlock;
import static io.trino.block.BlockAssertions.createIntsBlock;
import static io.trino.block.BlockAssertions.createLongDecimalsBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createShortDecimalsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.block.BlockAssertions.createTypedLongsBlock;
import static io.trino.execution.TaskTestUtils.DYNAMIC_FILTER_SOURCE_ID;
import static io.trino.execution.TaskTestUtils.PLAN_FRAGMENT;
import static io.trino.execution.TaskTestUtils.SPLIT;
import static io.trino.execution.TaskTestUtils.SYMBOL;
import static io.trino.execution.TaskTestUtils.TABLE_SCAN_NODE_ID;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.execution.v2.TestingMergeTargets.mergeTarget;
import static io.trino.execution.v2.TestingV2LocalExecutionPlanner.createTestingV2Planner;
import static io.trino.execution.v2.TestingV2Plans.assertClosed;
import static io.trino.execution.v2.V2DriverHarness.v2TaskContext;
import static io.trino.execution.v2.V2LocalExecutionPlanner.StreamRequirement.FIXED;
import static io.trino.execution.v2.V2LocalExecutionPlanner.StreamRequirement.SINGLE;
import static io.trino.execution.v2.V2LocalExecutionPlanner.joinBindings;
import static io.trino.execution.v2.V2LocalExecutionPlanner.joinSpills;
import static io.trino.execution.v2.V2LocalExecutionPlanner.prepare;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.operator.project.PageProcessorMetrics.DYNAMIC_FILTER_OUTPUT_POSITIONS;
import static io.trino.spi.StandardErrorCode.DIVISION_BY_ZERO;
import static io.trino.spi.StandardErrorCode.SUBQUERY_MULTIPLE_ROWS;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_FIRST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_LAST;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.function.OperatorType.SUBTRACT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.HyperLogLogType.HYPER_LOG_LOG;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RowType.anonymousRow;
import static io.trino.spi.type.SqlDecimal.decimal;
import static io.trino.spi.type.TimeWithTimeZoneType.createTimeWithTimeZoneType;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.DynamicFilters.createDynamicFilterExpression;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.NOT_EQUAL;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.IrUtils.or;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.SystemPartitioningHandle.COORDINATOR_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SOURCE_DISTRIBUTION;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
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
import static io.trino.sql.planner.plan.ExchangeNode.roundRobinExchange;
import static io.trino.sql.planner.plan.FrameBoundType.CURRENT_ROW;
import static io.trino.sql.planner.plan.FrameBoundType.FOLLOWING;
import static io.trino.sql.planner.plan.FrameBoundType.PRECEDING;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_PRECEDING;
import static io.trino.sql.planner.plan.FrameExclusion.NO_OTHERS;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.sql.planner.plan.RowsPerMatch.ONE;
import static io.trino.sql.planner.plan.RowsPerMatch.WINDOW;
import static io.trino.sql.planner.plan.SkipToPosition.PAST_LAST;
import static io.trino.sql.planner.plan.TopNRankingNode.RankingType.DENSE_RANK;
import static io.trino.sql.planner.plan.TopNRankingNode.RankingType.RANK;
import static io.trino.sql.planner.plan.TopNRankingNode.RankingType.ROW_NUMBER;
import static io.trino.sql.planner.plan.WindowFrameType.ROWS;
import static io.trino.sql.planner.plan.WindowNode.Frame.DEFAULT_FRAME;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static io.trino.type.IntervalDayTimeType.INTERVAL_DAY_TIME;
import static io.trino.type.IntervalDayTimeType.createIntervalDayTimeType;
import static io.trino.type.IpAddressType.IPADDRESS;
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

    private static JoinNode batchJoinWithStackedProjects()
    {
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var columns = ImmutableList.of(SYMBOL, FIRST, SECOND);
        var scan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(TABLE_SCAN_NODE_ID).setSymbols(columns).setAssignmentsForSymbols(columns));
        var filter = new FilterNode(new PlanNodeId("filter"), scan, comparison(LESS_THAN, new Constant(BIGINT, 0L), SYMBOL.toSymbolReference()));
        var divisor = new Symbol(BIGINT, "divisor");
        var payload = new Symbol(BIGINT, "payload");
        var lower = new ProjectNode(new PlanNodeId("lower"), filter, Assignments.of(
                divisor,
                new Coalesce(FIRST.toSymbolReference(), new Constant(BIGINT, 6L)),
                payload,
                new Coalesce(SECOND.toSymbolReference(), new Constant(BIGINT, -1L))));
        var divide = PLANNER_CONTEXT.getMetadata().resolveOperator(getCharVarcharCoercion(TEST_SESSION), DIVIDE, ImmutableList.of(BIGINT, BIGINT));
        var key = new Symbol(BIGINT, "key");
        var upper = new ProjectNode(new PlanNodeId("upper"), lower, Assignments.of(
                payload,
                payload.toSymbolReference(),
                key,
                new Call(divide, ImmutableList.of(new Constant(BIGINT, 42L), divisor.toSymbolReference()))));

        var buildKey = new Symbol(BIGINT, "build_key");
        var value = new Symbol(BIGINT, "value");
        var remote = new RemoteSourceNode(new PlanNodeId("remote"), new PlanFragmentId("build"), ImmutableList.of(buildKey, value), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var build = gatheringExchange(new PlanNodeId("gather"), LOCAL, remote);
        return builder.join(
                INNER,
                upper,
                build,
                ImmutableList.of(new EquiJoinClause(key, buildKey)),
                ImmutableList.of(payload),
                ImmutableList.of(value),
                Optional.empty(),
                Optional.of(DistributionType.REPLICATED),
                ImmutableMap.of());
    }

    @Test
    void testBatchJoinProjectPreflight()
    {
        var join = batchJoinWithStackedProjects();
        var upper = (ProjectNode) join.getLeft();
        var lower = (ProjectNode) upper.getSource();
        var filter = (FilterNode) lower.getSource();
        var fragment = fragment(join, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID));
        assertThat(prepare(TEST_SESSION, fragment)).isInstanceOf(Prepared.class);

        // An inner projection still needs full validation, even for an unused expression.
        var invalid = new ProjectNode(lower.getId(), filter, Assignments.builder()
                .putAll(lower.getAssignments())
                .put(new Symbol(BOOLEAN, "marker"), marker(DYNAMIC_FILTER_SOURCE_ID, SYMBOL))
                .build());
        var probe = upper.replaceChildren(ImmutableList.of(invalid));
        assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(probe, join.getRight())))))
                .isEqualTo(new Declined("Unsupported ProjectNode at lower"));

        // The scan's original channels are no longer visible above the lower project.
        var missing = new ProjectNode(upper.getId(), lower, Assignments.builder().putAll(upper.getAssignments()).putIdentity(FIRST).build());
        assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(missing, join.getRight())))))
                .isEqualTo(new Declined("Unsupported ProjectNode at upper"));

        // Shapes outside the batch join probe the batch pipeline with the page join.
        var unfiltered = upper.replaceChildren(ImmutableList.of(lower.replaceChildren(ImmutableList.of(filter.getSource()))));
        assertThat(probeOperators(fragment.withRoot(join.replaceChildren(ImmutableList.of(unfiltered, join.getRight())))))
                .containsExactly("ProjectOperator", "ProjectOperator", "HashJoinOperator");
        assertThat(probeOperators(fragment.withRoot(join.withDistributionType(DistributionType.PARTITIONED)))).endsWith("HashJoinOperator");
        assertThat(probeOperators(fragment.withRoot(join.withSpillable(true)))).endsWith("HashJoinOperator");
    }

    private static List<String> probeOperators(PlanFragment fragment)
    {
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, TEST_SESSION);
            var buffer = outputBuffer(task);
            try {
                var probe = createTestingV2Planner().bind(task, prepared(task, fragment), buffer).pipelines().getLast();
                return probe.operators().stream().map(OperatorFactory::name).toList();
            }
            finally {
                buffer.destroy();
            }
        }
    }

    private static JoinNode batchPartitionedJoin(Type probeKeyType, Type buildKeyType)
    {
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var key = new Symbol(probeKeyType, "key");
        var payload = new Symbol(BIGINT, "payload");
        var probe = new RemoteSourceNode(new PlanNodeId("probe"), new PlanFragmentId("probe"), ImmutableList.of(key, payload), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var buildKey = new Symbol(buildKeyType, "build_key");
        var value = new Symbol(BIGINT, "value");
        var remote = new RemoteSourceNode(new PlanNodeId("remote"), new PlanFragmentId("build"), ImmutableList.of(buildKey, value), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        return builder.join(
                INNER,
                probe,
                gatheringExchange(new PlanNodeId("gather"), LOCAL, remote),
                ImmutableList.of(new EquiJoinClause(key, buildKey)),
                ImmutableList.of(payload),
                ImmutableList.of(value),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, buildKey));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testBatchPartitionedJoinPreflight(boolean integer)
    {
        Type type = integer ? INTEGER : BIGINT;
        var join = batchPartitionedJoin(type, type);
        assertThat(prepare(TEST_SESSION, fragment(join))).isInstanceOf(Prepared.class);
        assertThat(prepare(TEST_SESSION, fragment(join.withoutDynamicFilters()))).isInstanceOf(Prepared.class);

        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var probe = join.getLeft();
        var gather = (ExchangeNode) join.getRight();
        var clause = getOnlyElement(join.getCriteria());
        var payload = getOnlyElement(join.getLeftOutputSymbols());
        var value = getOnlyElement(join.getRightOutputSymbols());
        var distribution = Optional.of(DistributionType.PARTITIONED);
        var filters = join.getDynamicFilters();
        var left = builder.join(LEFT, probe, gather, join.getCriteria(), join.getLeftOutputSymbols(), join.getRightOutputSymbols(), Optional.empty(), distribution, ImmutableMap.of());
        // Shapes outside the batch join probe with the page join.
        var pageJoins = ImmutableList.<PlanNode>builder()
                .add(builder.join(
                        INNER,
                        probe,
                        gather,
                        join.getCriteria(),
                        join.getLeftOutputSymbols(),
                        join.getRightOutputSymbols(),
                        Optional.of(comparison(LESS_THAN, payload.toSymbolReference(), value.toSymbolReference())),
                        distribution,
                        filters))
                .add(join.replaceChildren(ImmutableList.of(probe, partitionedExchange(gather.getId(), LOCAL, getOnlyElement(gather.getSources()), ImmutableList.of(clause.getRight())))))
                .add(join.withSpillable(true))
                // A partitioned VARCHAR key publishes its domains only to the coordinator
                .add(batchPartitionedJoin(VARCHAR, VARCHAR))
                // Multi-key joins with or without dynamic filters probe with the page join.
                .add(builder.join(INNER, probe, gather, ImmutableList.of(clause, new EquiJoinClause(payload, value)), join.getLeftOutputSymbols(), join.getRightOutputSymbols(), Optional.empty(), distribution, filters))
                .add(builder.join(INNER, probe, gather, ImmutableList.of(clause, new EquiJoinClause(payload, value)), join.getLeftOutputSymbols(), join.getRightOutputSymbols(), Optional.empty(), distribution, ImmutableMap.of()))
                .add(left);
        var unsupported = ImmutableList.<PlanNode>builder()
                // The planner coerces both keys to one type. A mismatch must still decline.
                .add(batchPartitionedJoin(type, integer ? BIGINT : INTEGER));
        for (PlanNode node : pageJoins.build()) {
            assertThat(probeOperators(fragment(node))).containsExactly("HashJoinOperator");
        }
        for (PlanNode node : unsupported.build()) {
            assertThat(prepare(TEST_SESSION, fragment(node))).isEqualTo(new Declined("Unsupported JoinNode at " + node.getId()));
        }
        var values = join.replaceChildren(ImmutableList.of(new ValuesNode(new PlanNodeId("values"), probe.getOutputSymbols(), ImmutableList.of()), gather));
        assertThat(prepare(TEST_SESSION, fragment(values))).isEqualTo(new Declined("Unsupported partitioned dynamic filter at " + join.getId()));
    }

    private enum PartitionedProbe
    {
        MATCH,
        EMPTY_BUILD,
        EMPTY_PROBE,
        STOP,
    }

    @ParameterizedTest
    @CsvSource({"false, MATCH", "true, MATCH", "true, EMPTY_BUILD", "true, EMPTY_PROBE", "true, STOP"})
    void testBatchPartitionedJoin(boolean integer, PartitionedProbe outcome)
            throws Exception
    {
        Type type = integer ? INTEGER : BIGINT;
        var join = batchPartitionedJoin(type, type);
        // The partial limit stops the probe after its first row.
        PlanNode root = outcome == PartitionedProbe.STOP ? new LimitNode(new PlanNodeId("limit"), join, 1, true) : join;
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, TEST_SESSION);
            var buffer = outputBuffer(task);
            var pipelines = createTestingV2Planner().bind(task, prepared(task, fragment(root)), buffer).pipelines();
            assertThat(pipelines).hasSize(3);
            var probe = pipelines.getLast();
            assertThat(probe.operators()).extracting(OperatorFactory::name).startsWith("HashJoinOperator");

            // Both sides have duplicate and null keys.
            boolean empty = outcome == PartitionedProbe.EMPTY_BUILD;
            Page[] build = empty ? new Page[0] : new Page[] {new Page(createTypedLongsBlock(type, 7L, 7L, null, 9L), createLongsBlock(20, 21, 22, 23))};
            runRemoteInput(task, pipelines.getFirst(), build);
            assertThat(run(task, pipelines.get(1))).containsExactly(empty ? 0 : 4);
            Domain domain = empty ? Domain.none(type) : Domain.multipleValues(type, ImmutableList.of(7L, 9L), true);
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).containsExactlyEntriesOf(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, domain));

            // The exchange can send a task's partition no probe rows.
            Page[] input = outcome == PartitionedProbe.EMPTY_PROBE ? new Page[0] : new Page[] {new Page(createTypedLongsBlock(type, 7L, null, 9L, 8L, 7L), createLongsBlock(10, 11, 12, 13, 14))};
            runRemoteInput(task, probe, input);
            List<List<?>> rows = toMaterializedResult(ImmutableList.of(BIGINT, BIGINT), pages(buffer)).getMaterializedRows().stream().<List<?>>map(MaterializedRow::getFields).toList();
            List<List<?>> matches = ImmutableList.of(List.of(10L, 20L), List.of(10L, 21L), List.of(12L, 23L), List.of(14L, 20L), List.of(14L, 21L));
            switch (outcome) {
                case MATCH -> assertEqualsIgnoreOrder(rows, matches);
                case EMPTY_BUILD, EMPTY_PROBE -> assertThat(rows).isEmpty();
                case STOP -> assertThat(rows).hasSize(1).isSubsetOf(matches);
            }
            assertClosed(task, buffer, pipelines);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testJoinRegistersForSaltingWhenEnabled(boolean enabled)
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(JOIN_HOT_KEY_SALTING_ENABLED, Boolean.toString(enabled)).build();
        var join = batchPartitionedJoin(BIGINT, BIGINT);
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            try {
                createTestingV2Planner().bind(task, prepared(task, fragment(join, FIXED_HASH_DISTRIBUTION, ImmutableList.of())), buffer);
                assertThat(task.getJoinKeySalting(join.getId()).isPresent()).isEqualTo(enabled);
            }
            finally {
                buffer.destroy();
            }
        }
    }

    private enum PageJoin
    {
        LEFT_OUTER,
        TWO_KEYS,
        JOIN_FILTER,
    }

    @ParameterizedTest
    @EnumSource(PageJoin.class)
    void testBatchPageJoin(PageJoin shape)
            throws Exception
    {
        var join = batchPartitionedJoin(BIGINT, BIGINT);
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var clause = getOnlyElement(join.getCriteria());
        var payload = getOnlyElement(join.getLeftOutputSymbols());
        var value = getOnlyElement(join.getRightOutputSymbols());
        var distribution = Optional.of(DistributionType.PARTITIONED);
        var node = switch (shape) {
            case LEFT_OUTER -> builder.join(LEFT, join.getLeft(), join.getRight(), join.getCriteria(), join.getLeftOutputSymbols(), join.getRightOutputSymbols(), Optional.empty(), distribution, ImmutableMap.of());
            case TWO_KEYS -> builder.join(
                    INNER,
                    join.getLeft(),
                    join.getRight(),
                    ImmutableList.of(clause, new EquiJoinClause(payload, value)),
                    join.getLeftOutputSymbols(),
                    join.getRightOutputSymbols(),
                    Optional.empty(),
                    distribution,
                    ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, clause.getRight(), new DynamicFilterId("value"), value));
            case JOIN_FILTER -> builder.join(
                    INNER,
                    join.getLeft(),
                    join.getRight(),
                    join.getCriteria(),
                    join.getLeftOutputSymbols(),
                    join.getRightOutputSymbols(),
                    Optional.of(comparison(LESS_THAN, payload.toSymbolReference(), value.toSymbolReference())),
                    distribution,
                    join.getDynamicFilters());
        };
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, TEST_SESSION);
            var buffer = outputBuffer(task);
            var pipelines = createTestingV2Planner().bind(task, prepared(task, fragment(node)), buffer).pipelines();
            var probe = pipelines.getLast();
            assertThat(probe.operators()).extracting(OperatorFactory::name).containsExactly("HashJoinOperator");

            // Each shape has build rows that match the first key alone.
            int[] values = switch (shape) {
                case LEFT_OUTER -> new int[] {20, 21, 22, 23};
                case TWO_KEYS -> new int[] {10, 21, 22, 12};
                case JOIN_FILTER -> new int[] {20, 9, 22, 23};
            };
            runRemoteInput(task, pipelines.getFirst(), new Page(createLongsBlock(7L, 7L, null, 9L), createLongsBlock(values)));
            assertThat(run(task, pipelines.get(1))).containsExactly(4);
            runRemoteInput(task, probe, new Page(createLongsBlock(7L, null, 9L, 8L, 7L), createLongsBlock(10, 11, 12, 13, 14)));
            List<List<?>> rows = toMaterializedResult(ImmutableList.of(BIGINT, BIGINT), pages(buffer)).getMaterializedRows().stream().<List<?>>map(MaterializedRow::getFields).toList();
            List<List<?>> expected = switch (shape) {
                case LEFT_OUTER -> ImmutableList.of(
                        List.of(10L, 20L),
                        List.of(10L, 21L),
                        Arrays.asList(11L, null),
                        List.of(12L, 23L),
                        Arrays.asList(13L, null),
                        List.of(14L, 20L),
                        List.of(14L, 21L));
                case TWO_KEYS -> ImmutableList.of(List.of(10L, 10L), List.of(12L, 12L));
                case JOIN_FILTER -> ImmutableList.of(List.of(10L, 20L), List.of(12L, 23L), List.of(14L, 20L));
            };
            assertEqualsIgnoreOrder(rows, expected);
            assertClosed(task, buffer, pipelines);
        }
    }

    @ParameterizedTest
    @CsvSource({"true, false", "false, false", "true, true"})
    void testBatchJoinWithStackedProjects(boolean acceptFilter, boolean cancel)
            throws Exception
    {
        var join = batchJoinWithStackedProjects();
        var fragment = fragment(join, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID));
        // Filter out the zero divisor. The remaining computed keys are 7, 14, 6, 7.
        var offers = new AtomicInteger();
        var page = new TestingSourcePage(
                5,
                createLongsBlock(1, 0, 1, 1, 1),
                createLongsBlock(6L, 0L, 3L, 7L, null),
                createLongsBlock(10L, 11L, 12L, 13L, null))
        {
            @Override
            public boolean trySelectPositions(int[] positions, int offset, int size)
            {
                int[] selected = Arrays.copyOfRange(positions, offset, offset + size);
                if (offers.incrementAndGet() == 1) {
                    assertThat(selected).containsExactly(0, 2, 3, 4);
                    if (!acceptFilter) {
                        return false;
                    }
                }
                else {
                    assertThat(selected).containsExactly(0, acceptFilter ? 3 : 4);
                }
                selectPositions(selected, 0, size);
                return true;
            }
        };
        var planner = pageSourcePlanner((_, _, _) -> new SinglePagePageSource(page));
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var credit = SettableFuture.<Void>create();
        try (var executor = newSingleThreadScheduledExecutor();
                var scheduler = FairScheduler.newInstance(1)) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var pipelines = planner.bind(task, prepared(task, fragment), buffer).pipelines();
            var input = pipelines.getFirst();
            var build = pipelines.get(1);
            var probe = pipelines.getLast();
            assertThat(input.getDriverInstances()).hasValue(4);
            assertThat(build.getDriverInstances()).hasValue(1);
            assertThat(probe.getDriverInstances()).isEmpty();
            assertThat(probe.getSourceId()).contains(TABLE_SCAN_NODE_ID);

            var driver = task.addPipelineContext(probe.getPipelineId(), true, true, true).addDriverContext(1);
            try (var sink = new EndpointFactory<Sink>(probe.sink().operatorId(), join.getId(), "verify", context -> batch -> {
                context.await(credit, BlockedReason.OUTPUT);
                // One build driver returns a key's matches in build order.
                assertThat(toMaterializedResult(ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(TestingBatches.copy(batch))).getMaterializedRows()).satisfiesExactly(
                        row -> assertThat(row.getFields()).containsExactly(10L, 20L),
                        row -> assertThat(row.getFields()).containsExactly(10L, 22L),
                        row -> assertThat(row.getFields()).containsExactly(-1L, 20L),
                        row -> assertThat(row.getFields()).containsExactly(-1L, 22L));
                return true;
            })) {
                var reader = TestingExchangeDriver.submit(scheduler, driver, probe.source(), probe.operators(), sink, Optional.of(SPLIT.split()), probe::noMoreDrivers);
                reader.assertBlocked(BlockedReason.OPERATOR);
                assertThat(driver.getV2Accounting().operators()).extracting(V2OperatorStats::operatorType)
                        .containsExactly("TableScanBatchSource", "FilterOperator", "ProjectOperator", "ProjectOperator", "HashJoinOperator", "verify");
                assertThat(offers).hasValue(1);
                assertThat(page.getPositionCount()).isEqualTo(acceptFilter ? 4 : 5);
                assertThat(page.wasLoaded(1)).isTrue();
                assertThat(page.wasLoaded(2)).isFalse();
                runRemoteInput(task, input, new Page(createLongsBlock(7L, null, 7L), createLongsBlock(20, 21, 22)));
                assertThat(run(task, build)).containsExactly(3);
                reader.assertBlocked(BlockedReason.OUTPUT);
                assertThat(offers).hasValue(2);
                assertThat(page.getPositionCount()).isEqualTo(2);
                assertThat(page.wasLoaded(2)).isFalse();
                // Both the divisor and the computed key stay charged across the wait.
                assertThat(driver.getV2Accounting().operators().get(2).operatorMemory().usedBytesOpaque()).isPositive();
                assertThat(driver.getV2Accounting().operators().get(3).operatorMemory().usedBytesOpaque()).isPositive();
                if (cancel) {
                    reader.owner().get(10, SECONDS).cancel();
                    assertThatThrownBy(() -> reader.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                }
                else {
                    credit.set(null);
                    reader.awaitSuccess();
                }
                assertThat(page.wasLoaded(2)).isEqualTo(!cancel);
                assertThat(driver.getV2Accounting().operators()).extracting(V2OperatorStats::inputPositions).containsExactly(5L, 5L, 4L, 4L, 4L, 4L);
            }
            finally {
                credit.set(null);
                assertClosed(task, buffer, pipelines);
            }
            assertThat(pipelines).allMatch(PipelinePlan::isNoMoreDrivers);
            assertThat(driver.getMemoryUsage()).isZero();
            assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
            assertThat(task.getQueryContext().getMemoryPool().getReservedRevocableBytes()).isZero();
        }
    }

    @Test
    void testBatchStatefulLayouts()
            throws Exception
    {
        var rows = new ValuesNode(new PlanNodeId("rows"), ImmutableList.of(FIRST, SECOND), ImmutableList.of(
                row(1, 9L), row(2, 7L), row(3, 7L), row(4, 9L), row(5, 9L), row(6, 8L)));
        var reorder = new ProjectNode(new PlanNodeId("reorder"), rows, Assignments.identity(SECOND, FIRST));
        var count = new Symbol(BIGINT, "count");
        var countFunction = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "count", ImmutableList.of());
        var partial = new AggregationNode(
                new PlanNodeId("partial"),
                reorder,
                ImmutableMap.of(count, aggregate(countFunction)),
                singleGroupingSet(ImmutableList.of(SECOND)),
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.empty());
        var ordering = new OrderingScheme(ImmutableList.of(count), ImmutableMap.of(count, DESC_NULLS_FIRST));
        var top = new TopNNode(new PlanNodeId("top"), partial, 2, ordering, TopNNode.Step.SINGLE);
        var number = new Symbol(BIGINT, "number");
        var numbered = new RowNumberNode(new PlanNodeId("number"), top, ImmutableList.of(), true, number, Optional.empty());
        var output = new OutputNode(new PlanNodeId("out"), numbered, ImmutableList.of("row", "key", "count"), ImmutableList.of(number, SECOND, count));
        var fragment = fragment(output);
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, TEST_SESSION);
            var buffer = outputBuffer(task);
            var pipeline = getOnlyElement(createTestingV2Planner().bind(task, prepared(task, fragment), buffer).pipelines());
            assertThat(pipeline.getDriverInstances()).hasValue(1);
            assertThat(pipeline.operators()).extracting(OperatorFactory::name)
                    .containsExactly("ProjectOperator", "HashAggregationOperator", "TopNOperator", "RowNumberOperator");
            assertThat(run(task, pipeline)).containsExactly(2);
            assertThat(getOnlyElement(task.getTaskStats().pipelines()).getOperatorSummaries()).extracting(operator -> operator.getOutputPositions())
                    .containsExactly(6L, 6L, 3L, 2L, 2L, 2L);
            assertThat(toMaterializedResult(ImmutableList.of(BIGINT, BIGINT, BIGINT), pages(buffer)).getMaterializedRows()).satisfiesExactly(
                    row -> assertThat(row.getFields()).containsExactly(1L, 9L, 3L),
                    row -> assertThat(row.getFields()).containsExactly(2L, 7L, 2L));
            assertClosed(task, buffer, List.of(pipeline));
        }
        var spill = Session.builder(TEST_SESSION).setSystemProperty(SPILL_ENABLED, "true").build();
        assertThat(prepare(spill, fragment)).isInstanceOf(Prepared.class);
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
    @MethodSource("flatSortKeys")
    void testFlatSortKeyTypes(List<Type> sortTypes, boolean flat)
    {
        assertThat(V2LocalExecutionPlanner.usesFlatSort(sortTypes)).isEqualTo(flat);
    }

    private static Stream<Arguments> flatSortKeys()
    {
        return Stream.of(
                // A prefix key sorts in the flat sort buffer
                Arguments.of(ImmutableList.of(BIGINT), true),
                // A leading IPADDRESS or long TIME WITH TIME ZONE or INTERVAL key sorts in a pages index, but stays flat after another key or in its short form
                Arguments.of(ImmutableList.of(IPADDRESS), false),
                Arguments.of(ImmutableList.of(BIGINT, IPADDRESS), true),
                Arguments.of(ImmutableList.of(createTimeWithTimeZoneType(12)), false),
                Arguments.of(ImmutableList.of(createTimeWithTimeZoneType(3)), true),
                Arguments.of(ImmutableList.of(createIntervalDayTimeType(IntervalField.DAY, IntervalField.SECOND, 2, 12)), false),
                Arguments.of(ImmutableList.of(INTERVAL_DAY_TIME), true));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testFlatSortBufferSession(boolean enabled)
            throws Exception
    {
        // A key the flat sort buffer supports sorts in a pages index when the session disables the buffer, as on stock
        var pagesIndexOrderings = new AtomicInteger();
        var planner = createTestingV2Planner(new TestingPageSourceProvider(), new OrderingCompiler(PLANNER_CONTEXT.getTypeOperators())
        {
            @Override
            public PagesIndexOrdering compilePagesIndexOrdering(List<Type> sortTypes, List<Integer> sortChannels, List<SortOrder> sortOrders)
            {
                pagesIndexOrderings.incrementAndGet();
                return super.compilePagesIndexOrdering(sortTypes, sortChannels, sortOrders);
            }
        });
        var values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST), ImmutableList.of(
                new Row(ImmutableList.of(new Constant(BIGINT, 2L))),
                new Row(ImmutableList.of(new Constant(BIGINT, 1L)))));
        var sort = new SortNode(new PlanNodeId("sort"), values, new OrderingScheme(ImmutableList.of(FIRST), ImmutableMap.of(FIRST, ASC_NULLS_LAST)), false);
        var session = Session.builder(TEST_SESSION).setSystemProperty(FLAT_SORT_BUFFER_ENABLED, Boolean.toString(enabled)).build();
        try (var executor = newSingleThreadScheduledExecutor()) {
            TaskContext task = v2TaskContext(executor, executor, session);
            PartitionedOutputBuffer buffer = outputBuffer(task);
            var pipeline = getOnlyElement(planner.bind(task, prepared(task, fragment(sort)), buffer).pipelines());
            assertThat(pagesIndexOrderings).hasValue(enabled ? 0 : 1);
            run(task, pipeline);
            assertThat(toMaterializedResult(ImmutableList.of(BIGINT), pages(buffer)).getOnlyColumn()).containsExactly(1L, 2L);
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
                .withOutputPartitioning(Optional.of(new int[] {0, 0}), OptionalInt.empty(), false);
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
                .withOutputPartitioning(Optional.of(new int[] {0, 0}), OptionalInt.empty(), false);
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

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testBatchSortWithFilterProjectAndLimit(boolean nullsFirst)
            throws Exception
    {
        var adjusted = new Symbol(BIGINT, "adjusted");
        var columns = ImmutableList.of(FIRST, SECOND, SYMBOL);
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var scan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(TABLE_SCAN_NODE_ID).setSymbols(columns).setAssignmentsForSymbols(columns));
        var filter = new FilterNode(new PlanNodeId("filter"), scan, comparison(EQUAL, SYMBOL.toSymbolReference(), new Constant(BIGINT, 1L)));
        var project = new ProjectNode(new PlanNodeId("project"), filter, Assignments.builder()
                .putIdentity(FIRST)
                .putIdentity(SECOND)
                .put(adjusted, new Coalesce(SECOND.toSymbolReference(), new Constant(BIGINT, -1L)))
                .build());
        var order = nullsFirst
                ? new OrderingScheme(ImmutableList.of(SECOND, FIRST), ImmutableMap.of(SECOND, DESC_NULLS_FIRST, FIRST, ASC_NULLS_LAST))
                : new OrderingScheme(ImmutableList.of(SECOND, FIRST), ImmutableMap.of(SECOND, ASC_NULLS_LAST, FIRST, DESC_NULLS_FIRST));
        var sort = new SortNode(new PlanNodeId("sort"), project, order, true);
        var limit = new LimitNode(new PlanNodeId("limit"), sort, 4, true);
        var output = new OutputNode(new PlanNodeId("output"), limit, ImmutableList.of("id", "adjusted"), ImmutableList.of(FIRST, adjusted));
        var fragment = fragment(output, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID));
        // Best rows under either ordering sit near the end so premature limit pushdown fails.
        var page = new TestingSourcePage(
                7,
                createLongsBlock(10L, 11L, 12L, 13L, 14L, 15L, 16L),
                createLongsBlock(7L, 99L, null, 7L, 5L, null, 7L),
                createLongsBlock(1L, 0L, 1L, 1L, 1L, 1L, 1L));
        var opened = new AtomicInteger();
        var planner = pageSourcePlanner((_, _, _) -> {
            opened.incrementAndGet();
            return new SinglePagePageSource(page);
        });
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, TEST_SESSION);
            var buffer = outputBuffer(task);
            var pipeline = getOnlyElement(planner.bind(task, prepared(task, fragment), buffer).pipelines());
            var driver = task.addPipelineContext(pipeline.getPipelineId(), true, true, true).addDriverContext(1);
            Driver.run(driver, new TestingControl(), pipeline.source(), pipeline.operators(), pipeline.sink(), Optional.of(SPLIT.split()), pipeline::noMoreDrivers);
            driver.finished();
            assertThat(driver.getV2Accounting().operators()).extracting(V2OperatorStats::operatorType)
                    .containsExactly("TableScanBatchSource", "FilterOperator", "ProjectOperator", "OrderByOperator", "LimitOperator", "TaskOutputSink");
            assertThat(driver.getV2Accounting().operators().get(3).inputPositions()).isEqualTo(6L);
            assertThat(driver.getV2Accounting().operators()).extracting(V2OperatorStats::outputPositions).containsExactly(7L, 6L, 6L, 6L, 4L, 4L);
            var rows = toMaterializedResult(ImmutableList.of(BIGINT, BIGINT), pages(buffer)).getMaterializedRows();
            if (nullsFirst) {
                assertThat(rows).satisfiesExactly(
                        row -> assertThat(row.getFields()).containsExactly(12L, -1L),
                        row -> assertThat(row.getFields()).containsExactly(15L, -1L),
                        row -> assertThat(row.getFields()).containsExactly(10L, 7L),
                        row -> assertThat(row.getFields()).containsExactly(13L, 7L));
            }
            else {
                assertThat(rows).satisfiesExactly(
                        row -> assertThat(row.getFields()).containsExactly(14L, 5L),
                        row -> assertThat(row.getFields()).containsExactly(16L, 7L),
                        row -> assertThat(row.getFields()).containsExactly(13L, 7L),
                        row -> assertThat(row.getFields()).containsExactly(10L, 7L));
            }
            assertClosed(task, buffer, List.of(pipeline));
        }

        var zero = new LimitNode(new PlanNodeId("zero"), sort, 0, true);
        assertThat(runBatchScan(planner, zero, "FilterOperator", "ProjectOperator", "OrderByOperator", "LimitOperator")).isEmpty();
        assertThat(opened).hasValue(1);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 4})
    void testIntegerBuildWidthAndDomain(int width)
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var left = new Symbol(INTEGER, "left");
        var right = new Symbol(INTEGER, "right");
        var probe = new RemoteSourceNode(new PlanNodeId("remote"), new PlanFragmentId("child"), ImmutableList.of(left), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var rows = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, right), ImmutableList.of(
                new Row(ImmutableList.of(new Constant(BIGINT, 1L), new Constant(INTEGER, 7L))),
                new Row(ImmutableList.of(new Constant(BIGINT, 2L), new Constant(INTEGER, 11L)))));
        var id = new PlanNodeId("build");
        var build = width == 1 ? gatheringExchange(id, LOCAL, rows) : partitionedExchange(id, LOCAL, rows, ImmutableList.of(right));
        var clause = new EquiJoinClause(left, right);
        var join = builder.join(INNER, probe, build, ImmutableList.of(clause), ImmutableList.of(), ImmutableList.of(), Optional.empty(), Optional.of(DistributionType.PARTITIONED), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, right));
        assertThat(prepare(session, fragment(join.withDistributionType(DistributionType.REPLICATED)))).isInstanceOf(Declined.class);
        var replicated = new RemoteSourceNode(new PlanNodeId("replicated"), new PlanFragmentId("build"), rows.getOutputSymbols(), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var replicatedJoin = (JoinNode) join.replaceChildren(ImmutableList.of(probe, build.replaceChildren(ImmutableList.of(replicated))));
        var declined = new Declined("Unsupported replicated INTEGER join at " + join.getId());
        assertThat(prepare(session, fragment(replicatedJoin))).isEqualTo(declined);
        assertThat(prepare(session, fragment(replicatedJoin.withoutDynamicFilters()))).isEqualTo(declined);
        var mixed = builder.join(INNER, DistributionType.PARTITIONED, probe, build, new EquiJoinClause(left, FIRST));
        assertThat(prepare(session, fragment(mixed))).isInstanceOf(Declined.class);
        var wrong = partitionedExchange(id, LOCAL, rows, ImmutableList.of(FIRST));
        assertThat(prepare(session, fragment(join.replaceChildren(ImmutableList.of(probe, wrong))))).isEqualTo(new Declined("Single stream required above exchange build"));

        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment(join)), buffer);
            assertThat(run(task, plan.pipelines().getFirst())).containsExactly(2);
            assertThat(run(task, plan.pipelines().get(1))).hasSize(width);
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains())
                    .containsExactlyEntriesOf(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, Domain.multipleValues(INTEGER, ImmutableList.of(7L, 11L))));
            var readers = plan.pipelines().getLast();
            readers.remoteSplitReceiver().orElseThrow().noMoreSplits();
            readers.noMoreDrivers();
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    // As in Q06, a replicated join builds its own filter in a hash-distributed fragment whose
    // probe reads no scan, so only other stages consume it. Task partition zero collects the
    // replicated build's domain for the coordinator as stock does: its values, admitting NULL once
    // the build holds one, or NONE for an empty build. The other tasks collect nothing. An INTEGER
    // key takes the route a BIGINT key takes.
    @ParameterizedTest
    @CsvSource({
            "INTEGER, 0",
            "INTEGER, 1",
            "BIGINT, 0",
            "BIGINT, 1",
    })
    void testReplicatedJoinDynamicFilter(String typeName, int partition)
            throws Exception
    {
        boolean integer = typeName.equals("INTEGER");
        Type type = integer ? INTEGER : BIGINT;
        Function<List<Integer>, Block> keys = values -> integer
                ? createIntsBlock(values)
                : createLongsBlock(values.stream().map(value -> value == null ? null : value.longValue()).toList());
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var left = new Symbol(type, "left");
        var right = new Symbol(type, "right");
        var probe = new RemoteSourceNode(new PlanNodeId("probe"), new PlanFragmentId("probe_stage"), ImmutableList.of(left), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var remote = new RemoteSourceNode(new PlanNodeId("build"), new PlanFragmentId("build_stage"), ImmutableList.of(right), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var build = gatheringExchange(new PlanNodeId("gather"), LOCAL, remote);
        var clause = new EquiJoinClause(left, right);
        var replicated = Optional.of(DistributionType.REPLICATED);
        var join = builder.join(INNER, probe, build, ImmutableList.of(clause), ImmutableList.of(left), ImmutableList.of(), Optional.empty(), replicated, ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, right));
        var hashFragment = fragment(join, FIXED_HASH_DISTRIBUTION, ImmutableList.of());
        assertThat(prepare(session, hashFragment)).isInstanceOf(Prepared.class);
        // The join runs without a filter of its own too
        assertThat(prepare(session, fragment(join.withoutDynamicFilters(), FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);
        // A probe that reads a scan, and a build gathered from two stages, take no new route.
        var scanProbe = builder.tableScan(ImmutableList.of(left), false);
        var twoStages = build.replaceChildren(ImmutableList.of(new RemoteSourceNode(remote.getId(), ImmutableList.of(new PlanFragmentId("a"), new PlanFragmentId("b")), remote.getOutputSymbols(), Optional.empty(), REPLICATE, RetryPolicy.NONE)));
        for (var invalid : ImmutableList.of(join.replaceChildren(ImmutableList.of(scanProbe, build)), join.replaceChildren(ImmutableList.of(probe, twoStages)))) {
            assertThat(prepare(session, fragment(invalid, FIXED_HASH_DISTRIBUTION, ImmutableList.of(scanProbe.getId()))))
                    .isEqualTo(new Declined("Unsupported replicated dynamic filter at " + join.getId()));
        }

        try (var executor = newSingleThreadScheduledExecutor()) {
            for (boolean empty : ImmutableList.of(false, true)) {
                var state = new TaskStateMachine(new TaskId(new StageId("test_query", 0), partition, 0), executor);
                var task = v2TaskContext(executor, executor, session, state);
                var buffer = outputBuffer(task);
                var pipelines = createTestingV2Planner().bind(task, prepared(task, hashFragment), buffer).pipelines();
                assertThat(pipelines).hasSize(3);
                assertThat(pipelines.get(1).sink().name()).isEqualTo("HashBuilderSink");
                if (empty) {
                    runRemoteInput(task, pipelines.getFirst());
                }
                else {
                    runRemoteInput(task, pipelines.getFirst(), new Page(keys.apply(Arrays.asList(7, null, 11, 7))));
                }
                assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEmpty();
                run(task, pipelines.get(1));
                Map<DynamicFilterId, Domain> expected = partition != 0
                        ? ImmutableMap.of()
                        : ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, empty ? Domain.none(type) : Domain.create(ValueSet.of(type, 7L, 11L), true));
                assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).containsExactlyEntriesOf(expected);
                runRemoteInput(task, pipelines.getLast(), new Page(keys.apply(Arrays.asList(7, null, 3, 11))));
                var joined = assertThat(toMaterializedResult(ImmutableList.of(type), pages(buffer)).getMaterializedRows())
                        .extracting(row -> ((Number) row.getField(0)).longValue());
                if (empty) {
                    joined.isEmpty();
                }
                else {
                    joined.containsExactlyInAnyOrder(7L, 7L, 11L);
                }
                assertClosed(task, buffer, pipelines);
            }
        }
    }

    // Task partition zero alone reports a replicated join's filter. When none of the join's filters
    // is consumed by this task's own probe, because the probe is read from other stages or its scan
    // consumes only the filter of the join below, scans in other stages still read rows the filter
    // prunes after the probe of this task finishes, so its build runs on for the filter. A probe
    // scan that consumes the filter reads no more rows, so the build stops and the filter matches
    // every row.
    @ParameterizedTest
    @ValueSource(strings = {"REMOTE_PROBE", "UNRELATED_SCAN", "CONSUMING_SCAN"})
    void testReplicatedJoinBuildAfterProbeFinishes(String shape)
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var innerId = new DynamicFilterId("inner");
        var scan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(TABLE_SCAN_NODE_ID).setSymbols(ImmutableList.of(SYMBOL)).setAssignmentsForSymbols(ImmutableList.of(SYMBOL)));
        var innerBuild = gatheringExchange(new PlanNodeId("inner_gather"), LOCAL, new RemoteSourceNode(new PlanNodeId("inner_build"), new PlanFragmentId("inner_stage"), ImmutableList.of(FIRST), Optional.empty(), REPLICATE, RetryPolicy.NONE));
        PlanNode probe = switch (shape) {
            case "REMOTE_PROBE" -> new RemoteSourceNode(new PlanNodeId("probe"), new PlanFragmentId("probe_stage"), ImmutableList.of(SYMBOL), Optional.empty(), REPARTITION, RetryPolicy.NONE);
            // The scan joins another build first, and only scans in other stages consume this join's filter
            case "UNRELATED_SCAN" -> builder.join(INNER, new FilterNode(new PlanNodeId("filter"), scan, marker(innerId, SYMBOL)), innerBuild, ImmutableList.of(new EquiJoinClause(SYMBOL, FIRST)), ImmutableList.of(SYMBOL), ImmutableList.of(), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of(innerId, FIRST));
            case "CONSUMING_SCAN" -> new FilterNode(new PlanNodeId("filter"), scan, marker(DYNAMIC_FILTER_SOURCE_ID, SYMBOL));
            default -> throw new IllegalArgumentException(shape);
        };
        var remote = new RemoteSourceNode(new PlanNodeId("build"), new PlanFragmentId("build_stage"), ImmutableList.of(SECOND), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var build = gatheringExchange(new PlanNodeId("gather"), LOCAL, remote);
        var join = builder.join(INNER, probe, build, ImmutableList.of(new EquiJoinClause(SYMBOL, SECOND)), ImmutableList.of(SYMBOL), ImmutableList.of(), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, SECOND));
        boolean remoteProbe = shape.equals("REMOTE_PROBE");
        var fragment = remoteProbe ? fragment(join, FIXED_HASH_DISTRIBUTION, ImmutableList.of()) : fragment(join, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID));

        try (var executor = newSingleThreadScheduledExecutor();
                var scheduler = FairScheduler.newInstance(1)) {
            var task = v2TaskContext(executor, executor, session, new TaskStateMachine(new TaskId(new StageId("test_query", 0), 0, 0), executor));
            var buffer = outputBuffer(task);
            var pipelines = createTestingV2Planner().bind(task, prepared(task, fragment), buffer).pipelines();
            ImmutableMap.Builder<DynamicFilterId, Domain> expected = ImmutableMap.builder();
            if (shape.equals("UNRELATED_SCAN")) {
                // The join below builds while its probe is open
                runRemoteInput(task, pipelines.getFirst(), new Page(createLongsBlock(1L)));
                run(task, pipelines.get(1));
                expected.put(innerId, Domain.singleValue(BIGINT, 1L));
            }
            // The probe of this task reads no rows, as a task given no splits, and finishes before the build input arrives
            var reader = pipelines.getLast();
            if (remoteProbe) {
                runRemoteInput(task, reader);
            }
            else {
                reader.noMoreDrivers();
            }
            runRemoteInput(task, pipelines.get(pipelines.size() - 3), new Page(createLongsBlock(7L, 11L)));
            var publisher = pipelines.get(pipelines.size() - 2);
            var driver = task.addPipelineContext(publisher.getPipelineId(), false, false, false).addDriverContext();
            var built = TestingExchangeDriver.submit(scheduler, driver, publisher.source(), publisher.operators(), publisher.sink(), publisher::noMoreDrivers);
            if (shape.equals("CONSUMING_SCAN")) {
                assertThatThrownBy(() -> built.done().get(10, SECONDS)).hasCauseInstanceOf(DownstreamFinishedException.class);
                expected.put(DYNAMIC_FILTER_SOURCE_ID, Domain.all(BIGINT));
            }
            else {
                built.awaitSuccess();
                expected.put(DYNAMIC_FILTER_SOURCE_ID, Domain.multipleValues(BIGINT, ImmutableList.of(7L, 11L)));
            }
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).containsExactlyInAnyOrderEntriesOf(expected.buildOrThrow());
            assertThat(pages(buffer)).isEmpty();
            assertClosed(task, buffer, pipelines);
        }
    }

    // As in Q58, the scan probing a replicated INTEGER join in a source-distributed fragment
    // consumes the join's own filter, and waits before it reads until the build delivered it,
    // here NONE for an empty build. This is the route a BIGINT key takes.
    @Test
    void testReplicatedIntegerJoinWaitsForItsBuild()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var key = new Symbol(INTEGER, "key");
        var buildKey = new Symbol(INTEGER, "build_key");
        var scan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(TABLE_SCAN_NODE_ID).setSymbols(ImmutableList.of(key)).setAssignmentsForSymbols(ImmutableList.of(key)));
        var local = createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), DYNAMIC_FILTER_SOURCE_ID, INTEGER, key.toSymbolReference());
        var filter = new FilterNode(new PlanNodeId("filter"), scan, local);
        var remote = new RemoteSourceNode(new PlanNodeId("remote"), new PlanFragmentId("build"), ImmutableList.of(buildKey), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var build = gatheringExchange(new PlanNodeId("gather"), LOCAL, remote);
        var join = builder.join(INNER, filter, build, ImmutableList.of(new EquiJoinClause(key, buildKey)), ImmutableList.of(key), ImmutableList.of(), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, buildKey));
        var sourceFragment = fragment(join, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID));
        assertThat(prepare(session, sourceFragment)).isInstanceOf(Prepared.class);
        // A scan that does not consume the join's filter leaves it with no consumer here
        assertThat(prepare(session, fragment(join.replaceChildren(ImmutableList.of(scan, build)), SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID))))
                .isEqualTo(new Declined("Unsupported replicated dynamic filter at " + join.getId()));

        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, sourceFragment), buffer);
            assertThat(task.getLocalDynamicFiltersCollector().getRegisteredDynamicFilterIds()).containsExactly(DYNAMIC_FILTER_SOURCE_ID);
            var input = plan.pipelines().getFirst();
            var publisher = plan.pipelines().get(1);
            var reader = plan.pipelines().getLast();
            assertThat(publisher.sink().name()).isEqualTo("HashBuilderSink");
            assertThat(reader.source().name()).isEqualTo("TableScanBatchSource");
            assertThat(reader.operators()).extracting(OperatorFactory::name).endsWith("HashJoinOperator");
            var driver = task.addPipelineContext(reader.getPipelineId(), true, true, true).addDriverContext(1);
            var waits = new AtomicInteger();
            var control = new TestingControl()
            {
                @Override
                public void await(ListenableFuture<?> future, BlockedReason reason)
                {
                    if (reason == BlockedReason.OPERATOR && !future.isDone()) {
                        waits.incrementAndGet();
                        // The scan waits before it reads
                        assertThat(driver.getOperatorStats().getFirst().getInputPositions()).isZero();
                        assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEmpty();
                        // Publish an empty build
                        input.remoteSplitReceiver().orElseThrow().noMoreSplits();
                        assertThat(run(task, input)).containsOnly(0);
                        assertThat(run(task, publisher)).containsExactly(0);
                    }
                    super.await(future, reason);
                }
            };
            Driver.run(driver, control, reader.source(), reader.operators(), reader.sink(), Optional.of(SPLIT.split()), reader::noMoreDrivers);
            assertThat(waits).hasValue(1);
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains())
                    .containsExactlyEntriesOf(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, Domain.none(INTEGER)));
            assertThat(driver.getOperatorStats().getFirst().getInputPositions()).isZero();
            assertThat(pages(buffer)).isEmpty();
            driver.finished();
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    @Test
    void testReplicatedMultiKeyJoinWaitsForNestedBuilds()
    {
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var v0 = new Symbol(INTEGER, "v0");
        var v2 = new Symbol(INTEGER, "v2");
        var innerId = new DynamicFilterId("inner");
        var scan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(TABLE_SCAN_NODE_ID).setSymbols(ImmutableList.of(SYMBOL, v0)).setAssignmentsForSymbols(ImmutableList.of(SYMBOL, v0)));
        var innerBuild = gatheringExchange(new PlanNodeId("inner_gather"), LOCAL, new RemoteSourceNode(new PlanNodeId("inner_remote"), new PlanFragmentId("b1"), ImmutableList.of(FIRST), Optional.empty(), REPLICATE, RetryPolicy.NONE));
        var inner = builder.join(INNER, new FilterNode(new PlanNodeId("filter"), scan, and(marker(innerId, SYMBOL), marker(DYNAMIC_FILTER_SOURCE_ID, SYMBOL))), innerBuild, ImmutableList.of(new EquiJoinClause(SYMBOL, FIRST)), ImmutableList.of(SYMBOL, v0), ImmutableList.of(), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of(innerId, FIRST));
        var project = new ProjectNode(new PlanNodeId("project"), inner, Assignments.identity(SYMBOL, v0));
        var outerBuild = gatheringExchange(new PlanNodeId("outer_gather"), LOCAL, new RemoteSourceNode(new PlanNodeId("outer_remote"), new PlanFragmentId("b2"), ImmutableList.of(SECOND, v2), Optional.empty(), REPLICATE, RetryPolicy.NONE));
        var outer = builder.join(INNER, project, outerBuild, ImmutableList.of(new EquiJoinClause(SYMBOL, SECOND), new EquiJoinClause(v0, v2)), ImmutableList.of(SYMBOL), ImmutableList.of(SECOND), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, SECOND));
        var sourceFragment = fragment(outer, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID));
        assertThat(prepare(TEST_SESSION, sourceFragment)).isInstanceOf(Prepared.class);
        ImmutableList.of(outer.withDistributionType(DistributionType.PARTITIONED), outer.replaceChildren(ImmutableList.of(project, gatheringExchange(outerBuild.getId(), LOCAL, new RemoteSourceNode(new PlanNodeId("outer_remote"), new PlanFragmentId("b2"), ImmutableList.of(SECOND, v2), Optional.empty(), REPARTITION, RetryPolicy.NONE))))).forEach(invalid -> assertThat(prepare(TEST_SESSION, fragment(invalid, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID)))).isEqualTo(new Declined("Unsupported JoinNode at " + invalid.getId())));
        assertThat(prepare(TEST_SESSION, fragment(builder.join(INNER, project, outerBuild, outer.getCriteria(), outer.getLeftOutputSymbols(), outer.getRightOutputSymbols(), Optional.of(comparison(LESS_THAN, new Constant(BIGINT, 0L), SYMBOL.toSymbolReference())), outer.getDistributionType(), outer.getDynamicFilters()), SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID)))).isInstanceOf(Prepared.class);
        var coordOnly = fragment(outer.replaceChildren(ImmutableList.of(project.replaceChildren(ImmutableList.of(inner.replaceChildren(ImmutableList.of(new FilterNode(new PlanNodeId("filter"), scan, marker(innerId, SYMBOL)), innerBuild)))), outerBuild)), SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID));
        assertThat(prepare(TEST_SESSION, coordOnly)).isInstanceOf(Prepared.class);
        assertThat(joinBindings(TEST_SESSION, coordOnly).get(outer.getId()).dynamicFilters().orElseThrow().localFilters()).isEmpty();
        try (var executor = newSingleThreadScheduledExecutor()) {
            for (int partition : ImmutableList.of(0, 1)) {
                var task = v2TaskContext(executor, executor, TEST_SESSION, new TaskStateMachine(new TaskId(new StageId("test_query", 0), partition, 0), executor));
                var buffer = outputBuffer(task);
                var pipelines = createTestingV2Planner().bind(task, prepared(task, sourceFragment), buffer).pipelines();
                var reader = pipelines.getLast();
                var driver = task.addPipelineContext(reader.getPipelineId(), true, true, true).addDriverContext(1);
                var waits = new AtomicInteger();
                Driver.run(driver, new TestingControl()
                {
                    @Override
                    public void await(ListenableFuture<?> future, BlockedReason reason)
                    {
                        if (reason == BlockedReason.OPERATOR && !future.isDone()) {
                            waits.incrementAndGet();
                            runRemoteInput(task, pipelines.getFirst(), new Page(createLongsBlock(1L)));
                            assertThat(run(task, pipelines.get(1))).containsExactly(1);
                            assertThat(future.isDone()).isFalse();
                            runRemoteInput(task, pipelines.get(2));
                            assertThat(run(task, pipelines.get(3))).containsExactly(0);
                        }
                        super.await(future, reason);
                    }
                }, reader.source(), reader.operators(), reader.sink(), Optional.of(SPLIT.split()), reader::noMoreDrivers);
                assertThat(waits).hasValue(1);
                assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).containsExactlyInAnyOrderEntriesOf(partition == 0 ? ImmutableMap.of(innerId, Domain.singleValue(BIGINT, 1L), DYNAMIC_FILTER_SOURCE_ID, Domain.none(BIGINT)) : ImmutableMap.of());
                driver.finished();
                assertClosed(task, buffer, pipelines);
            }
        }
    }

    @ParameterizedTest
    @CsvSource({
            "PARTIAL_AGG,          true",
            "PROJECT_BUILD,        true",
            "LEFT_JOIN,            true",
            "ROUND_ROBIN_UNION,    true",
            "OUTER_BUILD_SCAN,     false",
            "NESTED_BUILD_SCAN,    false",
            "UNION_MIXED_LEG,      false",
    })
    void testReplicatedDynamicFilterNestedProbes(String shape, boolean supported)
    {
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var scan1 = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(TABLE_SCAN_NODE_ID).setSymbols(ImmutableList.of(SYMBOL)).setAssignmentsForSymbols(ImmutableList.of(SYMBOL)));
        var scan2 = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(new PlanNodeId("scan_2")).setSymbols(ImmutableList.of(SYMBOL)).setAssignmentsForSymbols(ImmutableList.of(SYMBOL)));
        var buildScan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(new PlanNodeId("build_scan")).setSymbols(ImmutableList.of(FIRST)).setAssignmentsForSymbols(ImmutableList.of(FIRST)));
        var filtered1 = new FilterNode(new PlanNodeId("filter_1"), scan1, marker(DYNAMIC_FILTER_SOURCE_ID, SYMBOL));
        var filtered2 = new FilterNode(new PlanNodeId("filter_2"), scan2, marker(DYNAMIC_FILTER_SOURCE_ID, SYMBOL));
        var remote = new RemoteSourceNode(new PlanNodeId("build_remote"), new PlanFragmentId("b"), ImmutableList.of(FIRST), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var buildGather = gatheringExchange(new PlanNodeId("build_gather"), LOCAL, remote);
        PlanNode probe;
        PlanNode build = buildGather;
        List<PlanNodeId> sources = ImmutableList.of(TABLE_SCAN_NODE_ID);
        switch (shape) {
            case "PARTIAL_AGG" -> probe = new AggregationNode(new PlanNodeId("partial"), filtered1, ImmutableMap.of(), singleGroupingSet(ImmutableList.of(SYMBOL)), ImmutableList.of(), Step.PARTIAL, Optional.empty());
            case "PROJECT_BUILD" -> {
                probe = filtered1;
                build = new ProjectNode(new PlanNodeId("build_project"), buildGather, Assignments.identity(FIRST));
            }
            case "LEFT_JOIN" -> probe = builder.join(LEFT, filtered1, gatheringExchange(new PlanNodeId("left_gather"), LOCAL, new RemoteSourceNode(new PlanNodeId("left_remote"), new PlanFragmentId("l"), ImmutableList.of(SECOND), Optional.empty(), REPLICATE, RetryPolicy.NONE)), ImmutableList.of(new EquiJoinClause(SYMBOL, SECOND)), ImmutableList.of(SYMBOL), ImmutableList.of(), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of());
            case "ROUND_ROBIN_UNION" -> {
                probe = roundRobinUnion(new PlanNodeId("union"), ImmutableList.of(filtered1, filtered2), ImmutableList.of(SYMBOL));
                sources = ImmutableList.of(TABLE_SCAN_NODE_ID, scan2.getId());
            }
            case "OUTER_BUILD_SCAN" -> {
                probe = filtered1;
                build = roundRobinUnion(new PlanNodeId("build_union"), ImmutableList.of(remote, buildScan), ImmutableList.of(FIRST));
                sources = ImmutableList.of(TABLE_SCAN_NODE_ID, buildScan.getId());
            }
            case "NESTED_BUILD_SCAN" -> {
                var nestedBuild = roundRobinUnion(new PlanNodeId("nested_build"), ImmutableList.of(new RemoteSourceNode(new PlanNodeId("l_rem"), new PlanFragmentId("l"), ImmutableList.of(FIRST), Optional.empty(), REPLICATE, RetryPolicy.NONE), buildScan), ImmutableList.of(FIRST));
                probe = builder.join(LEFT, filtered1, nestedBuild, ImmutableList.of(new EquiJoinClause(SYMBOL, FIRST)), ImmutableList.of(SYMBOL), ImmutableList.of(), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of());
                sources = ImmutableList.of(TABLE_SCAN_NODE_ID, buildScan.getId());
            }
            case "UNION_MIXED_LEG" -> probe = roundRobinUnion(new PlanNodeId("union"), ImmutableList.of(filtered1, new RemoteSourceNode(new PlanNodeId("r_leg"), new PlanFragmentId("r"), ImmutableList.of(SYMBOL), Optional.empty(), REPARTITION, RetryPolicy.NONE)), ImmutableList.of(SYMBOL));
            default -> throw new AssertionError(shape);
        }
        var join = builder.join(INNER, probe, build, ImmutableList.of(new EquiJoinClause(SYMBOL, FIRST)), ImmutableList.of(SYMBOL), ImmutableList.of(), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, FIRST));
        var planFragment = fragment(join, SOURCE_DISTRIBUTION, sources);
        if (supported) {
            assertThat(prepare(TEST_SESSION, planFragment)).isInstanceOf(Prepared.class);
            assertThat(joinBindings(TEST_SESSION, planFragment).get(join.getId()).dynamicFilters().orElseThrow().localProbes()).isEqualTo(ImmutableSet.copyOf(sources));
        }
        else {
            assertThat(prepare(TEST_SESSION, planFragment)).isEqualTo(new Declined("Unsupported replicated dynamic filter at " + join.getId()));
        }
    }

    @ParameterizedTest
    @CsvSource({
            "SCAN_CHAIN,               true",
            "SCAN_CHAIN_LOCAL_FILTER,  true",
            "REMOTE_PROBE_HASH_BUILD,  true",
            "REMOTE_PROBE_NESTED_JOIN, true",
            "VALUES_LEG,               true",
            "OUTSIDE_CONSUMER,         false",
            "NESTED_BUILD_SCAN,        false",
    })
    void testReplicatedDynamicFilterConsumers(String shape, boolean supported)
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        DynamicFilterId innerId = new DynamicFilterId("df_inner");
        DynamicFilterId coordId = new DynamicFilterId("df_coord");
        Symbol innerKey = new Symbol(BIGINT, "inner_key");
        Symbol buildKey1 = new Symbol(BIGINT, "build_key_1");
        Symbol buildKey2 = new Symbol(BIGINT, "build_key_2");
        var scan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(TABLE_SCAN_NODE_ID).setSymbols(ImmutableList.of(SYMBOL)).setAssignmentsForSymbols(ImmutableList.of(SYMBOL)));
        var innerBuild = gatheringExchange(new PlanNodeId("inner_gather"), LOCAL, new RemoteSourceNode(new PlanNodeId("inner_rem"), new PlanFragmentId("ib"), ImmutableList.of(innerKey), Optional.empty(), REPLICATE, RetryPolicy.NONE));
        var remoteProbe = new RemoteSourceNode(new PlanNodeId("rem_probe"), new PlanFragmentId("rp"), ImmutableList.of(SYMBOL), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var buildRemote1 = new RemoteSourceNode(new PlanNodeId("outer_rem"), new PlanFragmentId("ob"), ImmutableList.of(buildKey1), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var buildRemote2 = new RemoteSourceNode(new PlanNodeId("outer_rem2"), new PlanFragmentId("ob"), ImmutableList.of(buildKey1, buildKey2), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        JoinNode join;
        PlanNode root = null;
        PartitioningHandle partitioning = shape.startsWith("SCAN_CHAIN") || shape.equals("OUTSIDE_CONSUMER") ? SOURCE_DISTRIBUTION : FIXED_HASH_DISTRIBUTION;
        List<PlanNodeId> sources = partitioning.equals(SOURCE_DISTRIBUTION) ? ImmutableList.of(TABLE_SCAN_NODE_ID) : ImmutableList.of();
        switch (shape) {
            case "SCAN_CHAIN", "OUTSIDE_CONSUMER" -> {
                var inner = builder.join(INNER, new FilterNode(new PlanNodeId("f"), scan, marker(innerId, SYMBOL)), innerBuild, ImmutableList.of(new EquiJoinClause(SYMBOL, innerKey)), ImmutableList.of(SYMBOL), ImmutableList.of(innerKey), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of(innerId, innerKey));
                join = builder.join(INNER, inner, gatheringExchange(new PlanNodeId("og"), LOCAL, buildRemote1), ImmutableList.of(new EquiJoinClause(innerKey, buildKey1)), ImmutableList.of(SYMBOL), ImmutableList.of(), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of(coordId, buildKey1));
                if (shape.equals("OUTSIDE_CONSUMER")) {
                    var extraScan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(new PlanNodeId("scan_2")).setSymbols(ImmutableList.of(SYMBOL)).setAssignmentsForSymbols(ImmutableList.of(SYMBOL)));
                    root = roundRobinUnion(new PlanNodeId("sib"), ImmutableList.of(join, new FilterNode(new PlanNodeId("f2"), extraScan, marker(coordId, SYMBOL))), ImmutableList.of(SYMBOL));
                    sources = ImmutableList.of(TABLE_SCAN_NODE_ID, extraScan.getId());
                }
            }
            case "SCAN_CHAIN_LOCAL_FILTER" -> {
                var inner = builder.join(INNER, new FilterNode(new PlanNodeId("f"), scan, and(marker(innerId, SYMBOL), marker(DYNAMIC_FILTER_SOURCE_ID, SYMBOL))), innerBuild, ImmutableList.of(new EquiJoinClause(SYMBOL, innerKey)), ImmutableList.of(SYMBOL), ImmutableList.of(innerKey), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of(innerId, innerKey));
                join = builder.join(INNER, inner, gatheringExchange(new PlanNodeId("og"), LOCAL, buildRemote2), ImmutableList.of(new EquiJoinClause(SYMBOL, buildKey1), new EquiJoinClause(innerKey, buildKey2)), ImmutableList.of(SYMBOL), ImmutableList.of(), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, buildKey1, coordId, buildKey2));
            }
            case "REMOTE_PROBE_HASH_BUILD", "VALUES_LEG" -> {
                PlanNode probe = shape.equals("VALUES_LEG") ? roundRobinUnion(new PlanNodeId("vu"), ImmutableList.of(remoteProbe, new ValuesNode(new PlanNodeId("vals"), ImmutableList.of(SYMBOL), ImmutableList.of())), ImmutableList.of(SYMBOL)) : remoteProbe;
                PlanNode build = shape.equals("VALUES_LEG") ? gatheringExchange(new PlanNodeId("og"), LOCAL, buildRemote1) : partitionedExchange(new PlanNodeId("bh"), LOCAL, buildRemote1, ImmutableList.of(buildKey1));
                join = builder.join(INNER, probe, build, ImmutableList.of(new EquiJoinClause(SYMBOL, buildKey1)), ImmutableList.of(SYMBOL), ImmutableList.of(), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of(coordId, buildKey1));
            }
            case "REMOTE_PROBE_NESTED_JOIN", "NESTED_BUILD_SCAN" -> {
                PlanNode nestedBuild = partitionedExchange(new PlanNodeId("ibh"), LOCAL, new RemoteSourceNode(new PlanNodeId("ib_rem"), new PlanFragmentId("ib"), ImmutableList.of(innerKey), Optional.empty(), REPLICATE, RetryPolicy.NONE), ImmutableList.of(innerKey));
                if (shape.equals("NESTED_BUILD_SCAN")) {
                    var buildScan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(new PlanNodeId("b_scan")).setSymbols(ImmutableList.of(innerKey)).setAssignmentsForSymbols(ImmutableList.of(innerKey)));
                    nestedBuild = roundRobinUnion(new PlanNodeId("ib_u"), ImmutableList.of(new RemoteSourceNode(new PlanNodeId("ib_rem"), new PlanFragmentId("ib"), ImmutableList.of(innerKey), Optional.empty(), REPLICATE, RetryPolicy.NONE), buildScan), ImmutableList.of(innerKey));
                    sources = ImmutableList.of(buildScan.getId());
                }
                var inner = builder.join(INNER, remoteProbe, nestedBuild, ImmutableList.of(new EquiJoinClause(SYMBOL, innerKey)), ImmutableList.of(SYMBOL), ImmutableList.of(), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of(innerId, innerKey));
                join = builder.join(INNER, inner, partitionedExchange(new PlanNodeId("bh"), LOCAL, buildRemote1, ImmutableList.of(buildKey1)), ImmutableList.of(new EquiJoinClause(SYMBOL, buildKey1)), ImmutableList.of(SYMBOL), ImmutableList.of(), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of(coordId, buildKey1));
            }
            default -> throw new AssertionError(shape);
        }
        var planFragment = fragment(root != null ? root : join, partitioning, sources);
        if (!supported) {
            assertThat(prepare(session, planFragment)).isEqualTo(new Declined(shape.equals("OUTSIDE_CONSUMER") ? "Unsupported local dynamic filter" : "Unsupported replicated dynamic filter at " + join.getId()));
            return;
        }
        assertThat(prepare(session, planFragment)).isInstanceOf(Prepared.class);
        var binding = joinBindings(session, planFragment).get(join.getId()).dynamicFilters().orElseThrow();
        if (!shape.equals("SCAN_CHAIN_LOCAL_FILTER")) {
            assertThat(binding.localFilters()).isEmpty();
            assertThat(binding.localProbes()).isEmpty();
            return;
        }
        assertThat(binding.localFilters()).containsExactly(DYNAMIC_FILTER_SOURCE_ID);
        assertThat(binding.localProbes()).containsExactly(TABLE_SCAN_NODE_ID);
        var col = new TestingColumnHandle("symbol");
        try (var executor = newSingleThreadScheduledExecutor()) {
            for (int partition : ImmutableList.of(0, 1)) {
                var task = v2TaskContext(executor, executor, session, new TaskStateMachine(new TaskId(new StageId("test_query", 0), partition, 0), executor));
                var buffer = outputBuffer(task);
                var pipelines = createTestingV2Planner().bind(task, prepared(task, planFragment), buffer).pipelines();
                assertThat(task.getLocalDynamicFiltersCollector().getRegisteredDynamicFilterIds()).isEqualTo(ImmutableSet.of(innerId, DYNAMIC_FILTER_SOURCE_ID));
                var localFilter = task.getLocalDynamicFiltersCollector().createDynamicFilter(
                        ImmutableList.of(new DynamicFilters.Descriptor(DYNAMIC_FILTER_SOURCE_ID, SYMBOL.toSymbolReference(), EQUAL, false)), ImmutableMap.of(SYMBOL, col), PLANNER_CONTEXT);
                runRemoteInput(task, pipelines.get(2), new Page(createLongsBlock(7), createLongsBlock(11)));
                run(task, pipelines.get(3));
                assertThat(localFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(col, Domain.singleValue(BIGINT, 7L))));
                assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).containsExactlyInAnyOrderEntriesOf(
                        partition == 0 ? ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, Domain.singleValue(BIGINT, 7L), coordId, Domain.singleValue(BIGINT, 11L)) : ImmutableMap.of());
                runRemoteInput(task, pipelines.get(0));
                run(task, pipelines.get(1));
                pipelines.getLast().noMoreDrivers();
                assertClosed(task, buffer, pipelines);
            }
        }
    }

    @Test
    void testReplicatedJoinWithPartialAggregatedBuild()
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var key = new Symbol(INTEGER, "key");
        var buildKey = new Symbol(INTEGER, "build_key");
        var scan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(TABLE_SCAN_NODE_ID).setSymbols(ImmutableList.of(key)).setAssignmentsForSymbols(ImmutableList.of(key)));
        var filter = new FilterNode(new PlanNodeId("f"), scan, createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), DYNAMIC_FILTER_SOURCE_ID, INTEGER, key.toSymbolReference()));
        var remote = new RemoteSourceNode(new PlanNodeId("br"), new PlanFragmentId("b"), ImmutableList.of(buildKey), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var partial = new AggregationNode(new PlanNodeId("ba"), new ProjectNode(new PlanNodeId("bp"), remote, Assignments.identity(buildKey)), ImmutableMap.of(), singleGroupingSet(ImmutableList.of(buildKey)), ImmutableList.of(), Step.PARTIAL, Optional.empty());
        var join = builder.join(INNER, filter, partitionedExchange(new PlanNodeId("bh"), LOCAL, partial, ImmutableList.of(buildKey)), ImmutableList.of(new EquiJoinClause(key, buildKey)), ImmutableList.of(key), ImmutableList.of(), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, buildKey));
        var planFragment = fragment(join, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID));
        assertThat(prepare(session, planFragment)).isInstanceOf(Prepared.class);
        var df = joinBindings(session, planFragment).get(join.getId()).dynamicFilters().orElseThrow();
        assertThat(df.replicatedCollector()).isFalse();
        assertThat(df.localFilters()).containsExactly(DYNAMIC_FILTER_SOURCE_ID);
        assertThat(df.localProbes()).containsExactly(TABLE_SCAN_NODE_ID);
        var badBuild = partitionedExchange(new PlanNodeId("bh"), LOCAL, new AggregationNode(new PlanNodeId("ba"), new RemoteSourceNode(new PlanNodeId("br"), new PlanFragmentId("b"), ImmutableList.of(buildKey), Optional.empty(), REPARTITION, RetryPolicy.NONE), ImmutableMap.of(), singleGroupingSet(ImmutableList.of(buildKey)), ImmutableList.of(), Step.PARTIAL, Optional.empty()), ImmutableList.of(buildKey));
        assertThat(prepare(session, fragment(join.replaceChildren(ImmutableList.of(filter, badBuild)), SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID)))).isEqualTo(new Declined("Unsupported JoinNode at " + join.getId()));
    }

    @ParameterizedTest
    @CsvSource({
            "JOIN_FILTER,            true",
            "PROBE_ONLY_FILTER,      true",
            "MULTI_KEY_REMOTE_PROBE, true",
            "MULTI_KEY_RANGE_DF,     true",
            "NON_ORDERABLE_DF,       false",
    })
    void testReplicatedJoinFiltersAndRangeDynamicFilters(String shape, boolean supported)
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var k1 = new Symbol(INTEGER, "k1");
        var k2 = new Symbol(INTEGER, "k2");
        var qty = new Symbol(INTEGER, "qty");
        var bk1 = new Symbol(INTEGER, "bk1");
        var bk2 = new Symbol(INTEGER, "bk2");
        var bqty = new Symbol(INTEGER, "bqty");
        var key2Id = new DynamicFilterId("df_k2");
        var rangeId = new DynamicFilterId("df_range");
        var scan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(TABLE_SCAN_NODE_ID).setSymbols(ImmutableList.of(k1, k2, qty)).setAssignmentsForSymbols(ImmutableList.of(k1, k2, qty)));
        var df1 = createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), DYNAMIC_FILTER_SOURCE_ID, INTEGER, k1.toSymbolReference());
        boolean multiKey = shape.startsWith("MULTI_KEY") || shape.equals("NON_ORDERABLE_DF");
        boolean rangeDf = shape.equals("MULTI_KEY_RANGE_DF") || shape.equals("NON_ORDERABLE_DF");
        Symbol extra = shape.equals("NON_ORDERABLE_DF") ? new Symbol(new MapType(INTEGER, INTEGER, PLANNER_CONTEXT.getTypeOperators()), "bm") : bqty;
        var repBuild = new RemoteSourceNode(new PlanNodeId("rb"), new PlanFragmentId("b"), shape.equals("NON_ORDERABLE_DF") ? ImmutableList.of(bk1, bk2, bqty, extra) : ImmutableList.of(bk1, bk2, bqty), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        PlanNode build = partitionedExchange(new PlanNodeId("bh"), LOCAL, repBuild, multiKey ? ImmutableList.of(bk1, bk2) : ImmutableList.of(bk1));
        PlanNode probe = switch (shape) {
            case "MULTI_KEY_REMOTE_PROBE" -> new RemoteSourceNode(new PlanNodeId("rp"), new PlanFragmentId("p"), ImmutableList.of(k1, k2, qty), Optional.empty(), REPARTITION, RetryPolicy.NONE);
            case "MULTI_KEY_RANGE_DF", "NON_ORDERABLE_DF" -> new FilterNode(new PlanNodeId("f"), scan, and(df1, createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), key2Id, INTEGER, k2.toSymbolReference()), createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), rangeId, INTEGER, qty.toSymbolReference(), LESS_THAN)));
            default -> new FilterNode(new PlanNodeId("f"), scan, df1);
        };
        List<EquiJoinClause> criteria = multiKey ? ImmutableList.of(new EquiJoinClause(k1, bk1), new EquiJoinClause(k2, bk2)) : ImmutableList.of(new EquiJoinClause(k1, bk1));
        Expression filter = shape.equals("PROBE_ONLY_FILTER") ? comparison(GREATER_THAN, qty.toSymbolReference(), new Constant(INTEGER, 0L)) : comparison(LESS_THAN, qty.toSymbolReference(), bqty.toSymbolReference());
        Map<DynamicFilterId, Symbol> dfs = rangeDf ? ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, bk1, key2Id, bk2, rangeId, extra) : multiKey ? ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, bk1, key2Id, bk2) : ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, bk1);
        var join = builder.join(INNER, probe, build, criteria, ImmutableList.of(k1), ImmutableList.of(), Optional.of(filter), Optional.of(DistributionType.REPLICATED), dfs);
        var planFragment = fragment(join, shape.equals("MULTI_KEY_REMOTE_PROBE") ? FIXED_HASH_DISTRIBUTION : SOURCE_DISTRIBUTION, shape.equals("MULTI_KEY_REMOTE_PROBE") ? ImmutableList.of() : ImmutableList.of(TABLE_SCAN_NODE_ID));
        if (supported) {
            assertThat(prepare(session, planFragment)).isInstanceOf(Prepared.class);
        }
        else {
            assertThat(prepare(session, planFragment)).isEqualTo(new Declined("Unsupported JoinNode at " + join.getId()));
        }
    }

    @Test
    void testRightDeepGroupedBuildAndNonStreamableUniqueAggregation()
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").setSystemProperty(SPILL_ENABLED, "true").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var kA = new Symbol(BIGINT, "k_a");
        var kB = new Symbol(BIGINT, "k_b");
        var kC = new Symbol(BIGINT, "k_c");
        var hashA = new AggregationNode(new PlanNodeId("agg_a"), partitionedExchange(new PlanNodeId("ex_a"), LOCAL, new RemoteSourceNode(new PlanNodeId("ra"), new PlanFragmentId("a"), ImmutableList.of(kA), Optional.empty(), REPARTITION, RetryPolicy.NONE), ImmutableList.of(kA)), ImmutableMap.of(), singleGroupingSet(ImmutableList.of(kA)), ImmutableList.of(), Step.FINAL, Optional.empty());
        var hashB = new AggregationNode(new PlanNodeId("agg_b"), partitionedExchange(new PlanNodeId("ex_b"), LOCAL, new RemoteSourceNode(new PlanNodeId("rb"), new PlanFragmentId("b"), ImmutableList.of(kB), Optional.empty(), REPARTITION, RetryPolicy.NONE), ImmutableList.of(kB)), ImmutableMap.of(), singleGroupingSet(ImmutableList.of(kB)), ImmutableList.of(), Step.FINAL, Optional.empty());
        var hashC = new AggregationNode(new PlanNodeId("agg_c"), partitionedExchange(new PlanNodeId("ex_c"), LOCAL, new RemoteSourceNode(new PlanNodeId("rc"), new PlanFragmentId("c"), ImmutableList.of(kC), Optional.empty(), REPARTITION, RetryPolicy.NONE), ImmutableList.of(kC)), ImmutableMap.of(), singleGroupingSet(ImmutableList.of(kC)), ImmutableList.of(), Step.FINAL, Optional.empty());
        var inner = builder.join(INNER, hashB, hashC, ImmutableList.of(new EquiJoinClause(kB, kC)), ImmutableList.of(kB), ImmutableList.of(), Optional.empty(), Optional.of(DistributionType.PARTITIONED), ImmutableMap.of(new DynamicFilterId("df_in"), kC));
        var outer = builder.join(INNER, hashA, inner, ImmutableList.of(new EquiJoinClause(kA, kB)), ImmutableList.of(kA), ImmutableList.of(), Optional.empty(), Optional.of(DistributionType.PARTITIONED), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, kB));
        assertThat(prepare(session, fragment(outer, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);
        assertThat(joinBindings(session, fragment(outer, FIXED_HASH_DISTRIBUTION, ImmutableList.of())).get(outer.getId()).buildStreams()).isEqualTo(FIXED);
        assertThat(prepare(session, fragment(outer.replaceChildren(ImmutableList.of(hashA, builder.join(LEFT, DistributionType.PARTITIONED, hashB, hashC, new EquiJoinClause(kB, kC)))), FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isEqualTo(new Declined("Single stream required above exchange ex_b"));
        var unique = new Symbol(BIGINT, "unique");
        var scan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(TABLE_SCAN_NODE_ID).setSymbols(ImmutableList.of(SYMBOL)).setAssignmentsForSymbols(ImmutableList.of(SYMBOL)));
        var repBuild = gatheringExchange(new PlanNodeId("rg"), LOCAL, new RemoteSourceNode(new PlanNodeId("rr"), new PlanFragmentId("r"), ImmutableList.of(FIRST), Optional.empty(), REPLICATE, RetryPolicy.NONE));
        var p1Join = builder.join(INNER, new AssignUniqueId(new PlanNodeId("uid"), new FilterNode(new PlanNodeId("f"), scan, marker(DYNAMIC_FILTER_SOURCE_ID, SYMBOL)), unique), repBuild, ImmutableList.of(new EquiJoinClause(SYMBOL, FIRST)), ImmutableList.of(SYMBOL, unique), ImmutableList.of(), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, FIRST));
        assertThat(prepare(session, fragment(new AggregationNode(new PlanNodeId("p1"), p1Join, ImmutableMap.of(), singleGroupingSet(ImmutableList.of(SYMBOL, unique)), ImmutableList.of(), Step.SINGLE, Optional.empty()), SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID)))).isInstanceOf(Prepared.class);
    }

    private static JoinNode distinctBuildJoin(Type type)
    {
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var left = new Symbol(type, "left");
        var right = new Symbol(type, "right");
        var probe = new RemoteSourceNode(new PlanNodeId("probe"), new PlanFragmentId("left"), ImmutableList.of(FIRST, left), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var remote = new RemoteSourceNode(new PlanNodeId("build"), new PlanFragmentId("right"), ImmutableList.of(right), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var exchange = partitionedExchange(new PlanNodeId("hash"), LOCAL, remote, ImmutableList.of(right));
        var distinct = new AggregationNode(
                new PlanNodeId("distinct"),
                exchange,
                ImmutableMap.of(),
                singleGroupingSet(ImmutableList.of(right)),
                ImmutableList.of(),
                Step.FINAL,
                Optional.empty());
        return builder.join(INNER, probe, distinct, ImmutableList.of(new EquiJoinClause(left, right)), ImmutableList.of(FIRST), ImmutableList.of(), Optional.empty(), Optional.of(DistributionType.PARTITIONED), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, right));
    }

    @ParameterizedTest
    @MethodSource("distinctBuildHashReaders")
    void testDistinctBuildHashReaders(int width, Domain domain, Block first, Block second, Block probeKeys)
            throws Exception
    {
        assertDistinctBuildHashReaders(TEST_SESSION, width, domain, first, second, probeKeys);
    }

    private static void assertDistinctBuildHashReaders(Session base, int width, Domain domain, Block first, Block second, Block probeKeys)
            throws Exception
    {
        var session = Session.builder(base).setSystemProperty(TASK_CONCURRENCY, Integer.toString(width)).build();
        var join = distinctBuildJoin(domain.getType());
        var fragment = fragment(join, FIXED_HASH_DISTRIBUTION, ImmutableList.of());
        try (var executor = newSingleThreadScheduledExecutor()) {
            // A replicated collector would not publish on task partition one.
            var state = new TaskStateMachine(new TaskId(new StageId("test_query", 0), 1, 0), executor);
            var task = v2TaskContext(executor, executor, session, state);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment), buffer);
            var input = plan.pipelines().getFirst();
            var builders = plan.pipelines().get(1);
            var probe = plan.pipelines().getLast();
            assertThat(plan.pipelines()).extracting(pipeline -> pipeline.getDriverInstances().orElseThrow()).containsExactly(width, width, width);
            assertThat(probe.operators()).extracting(OperatorFactory::name).containsExactly("HashJoinOperator");
            assertThat(task.getLocalDynamicFiltersCollector().getRegisteredDynamicFilterIds()).isEmpty();
            runRemoteInput(task, input, new Page(first), new Page(second));
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEmpty();
            var counts = run(task, builders);
            assertThat(counts).hasSize(width);
            assertThat(counts.stream().mapToInt(Integer::intValue).sum()).isEqualTo(6);
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains())
                    .containsExactlyEntriesOf(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, domain));

            // Publication alone cannot detect a builder reading the wrong partition.
            runRemoteInput(task, probe, new Page(createLongsBlock(10, 11, 12, 13, 14, 15, 16, 17), probeKeys));
            var output = getOnlyElement(pages(buffer));
            assertThat(output.getChannelCount()).isOne();
            assertThat(range(0, output.getPositionCount()).mapToLong(i -> BIGINT.getLong(output.getBlock(0), i))).containsExactly(10L, 11L, 12L, 13L, 14L, 15L);
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    private static List<Arguments> distinctBuildHashReaders()
    {
        var integerDomain = Domain.multipleValues(INTEGER, ImmutableList.of(2L, 5L, 7L, 9L, 11L), true);
        var integerFirst = createIntsBlock(2, 5, 7, 9, 11, null);
        var integerSecond = createIntsBlock(11, 9, 7, 5, 2, null);
        var integerProbe = createIntsBlock(2, 5, 5, 7, 9, 11, null, 8);
        var bigintDomain = Domain.multipleValues(BIGINT, ImmutableList.of(2L, 5L, 7L, 9L, 11L), true);
        var bigintFirst = createLongsBlock(2L, 5L, 7L, 9L, 11L, null);
        var bigintSecond = createLongsBlock(11L, 9L, 7L, 5L, 2L, null);
        var bigintProbe = createLongsBlock(2L, 5L, 5L, 7L, 9L, 11L, null, 8L);
        var charType = createCharType(16);
        var charDomain = Domain.multipleValues(charType, ImmutableList.of(utf8Slice("A"), utf8Slice("A A"), utf8Slice("AA"), utf8Slice("B"), utf8Slice("1234567890123456")), true);
        var charFirst = createCharsBlock(charType, Arrays.asList("A", "A A", "AA", "B", "1234567890123456", null));
        var charSecond = createCharsBlock(charType, Arrays.asList("1234567890123456", "B", "AA", "A A", "A", null));
        var charProbe = createCharsBlock(charType, Arrays.asList("A", "A A", "A A", "AA", "B", "1234567890123456", null, "1234567890123457"));
        // A date shares the integer representation, but its domain carries the date type
        var dateDomain = Domain.multipleValues(DATE, ImmutableList.of(2L, 5L, 7L, 9L, 11L), true);
        var varcharType = createVarcharType(30);
        var varcharDomain = Domain.multipleValues(varcharType, ImmutableList.of(utf8Slice(""), utf8Slice("A"), utf8Slice("A "), utf8Slice("AA"), utf8Slice("B")), true);
        var varcharFirst = createStringsBlock("", "A", "A ", "AA", "B", null);
        var varcharSecond = createStringsBlock("B", "AA", "A ", "A", "", null);
        var varcharProbe = createStringsBlock("", "A", "A", "A ", "AA", "B", null, "BB");
        return ImmutableList.of(
                Arguments.of(1, integerDomain, integerFirst, integerSecond, integerProbe),
                Arguments.of(4, integerDomain, integerFirst, integerSecond, integerProbe),
                Arguments.of(1, bigintDomain, bigintFirst, bigintSecond, bigintProbe),
                Arguments.of(4, bigintDomain, bigintFirst, bigintSecond, bigintProbe),
                Arguments.of(1, charDomain, charFirst, charSecond, charProbe),
                Arguments.of(4, charDomain, charFirst, charSecond, charProbe),
                Arguments.of(1, dateDomain, integerFirst, integerSecond, integerProbe),
                Arguments.of(4, dateDomain, integerFirst, integerSecond, integerProbe),
                Arguments.of(1, varcharDomain, varcharFirst, varcharSecond, varcharProbe),
                Arguments.of(4, varcharDomain, varcharFirst, varcharSecond, varcharProbe));
    }

    // TPC-DS Q83 joins counts grouped on the join key in the join's stage
    private static JoinNode groupedBuildJoin(Type type)
    {
        return groupedBuildJoin(ImmutableList.of(type));
    }

    // A remote probe joins counts grouped on the build keys over an exchange hashing them,
    // with one dynamic filter per key
    private static JoinNode groupedBuildJoin(List<Type> types)
    {
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var left = ImmutableList.<Symbol>builder();
        var right = ImmutableList.<Symbol>builder();
        var criteria = ImmutableList.<EquiJoinClause>builder();
        var filters = ImmutableMap.<DynamicFilterId, Symbol>builder();
        for (int key = 0; key < types.size(); key++) {
            String suffix = key == 0 ? "" : "_" + key;
            var probeKey = new Symbol(types.get(key), "left" + suffix);
            var buildKey = new Symbol(types.get(key), "right" + suffix);
            left.add(probeKey);
            right.add(buildKey);
            criteria.add(new EquiJoinClause(probeKey, buildKey));
            filters.put(key == 0 ? DYNAMIC_FILTER_SOURCE_ID : new DynamicFilterId("filter" + suffix), buildKey);
        }
        var buildKeys = right.build();
        var partial = new Symbol(BIGINT, "partial");
        var items = new Symbol(BIGINT, "items");
        var probe = new RemoteSourceNode(new PlanNodeId("probe"), new PlanFragmentId("left"), ImmutableList.<Symbol>builder().add(FIRST).addAll(left.build()).build(), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var remote = new RemoteSourceNode(new PlanNodeId("build"), new PlanFragmentId("right"), ImmutableList.<Symbol>builder().addAll(buildKeys).add(partial).build(), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var countFunction = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "count", ImmutableList.of());
        var counts = new AggregationNode(
                new PlanNodeId("counts"),
                partitionedExchange(new PlanNodeId("hash"), LOCAL, remote, buildKeys),
                ImmutableMap.of(items, aggregate(countFunction, partial)),
                singleGroupingSet(buildKeys),
                ImmutableList.of(),
                Step.FINAL,
                Optional.empty());
        return builder.join(
                INNER,
                probe,
                counts,
                criteria.build(),
                ImmutableList.of(FIRST),
                ImmutableList.of(items),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                filters.buildOrThrow());
    }

    @ParameterizedTest
    @CsvSource({
            "1, false, false",
            "4, false, false",
            "4, true, false",
            "4, true, true",
    })
    void testGroupedBuildHashReaders(int width, boolean filtered, boolean emptyBuild)
            throws Exception
    {
        // Each builder holds the whole groups of the keys that hash to its partition, so every probe finds its count,
        // and a join filter over both sides, as in TPC-DS Q58, sees every pair with a matching key. The domain holds
        // every build key, also those whose matches the filter rejects, as stock collects it before the join.
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, Integer.toString(width)).build();
        var charType = createCharType(16);
        var join = groupedBuildJoin(charType);
        if (filtered) {
            join = new JoinNode(
                    join.getId(),
                    INNER,
                    join.getLeft(),
                    join.getRight(),
                    join.getCriteria(),
                    join.getLeftOutputSymbols(),
                    join.getRightOutputSymbols(),
                    false,
                    Optional.of(comparison(LESS_THAN, FIRST.toSymbolReference(), getOnlyElement(join.getRightOutputSymbols()).toSymbolReference())),
                    join.getDistributionType(),
                    join.isSpillable(),
                    join.getDynamicFilters(),
                    Optional.empty());
        }
        var fragment = fragment(join, FIXED_HASH_DISTRIBUTION, ImmutableList.of());
        try (var executor = newSingleThreadScheduledExecutor()) {
            var state = new TaskStateMachine(new TaskId(new StageId("test_query", 0), 1, 0), executor);
            var task = v2TaskContext(executor, executor, session, state);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment), buffer);
            var input = plan.pipelines().getFirst();
            var builders = plan.pipelines().get(1);
            var probe = plan.pipelines().getLast();
            assertThat(plan.pipelines()).extracting(pipeline -> pipeline.getDriverInstances().orElseThrow()).containsExactly(width, width, width);
            if (emptyBuild) {
                runRemoteInput(task, input);
            }
            else {
                runRemoteInput(
                        task,
                        input,
                        new Page(createCharsBlock(charType, Arrays.asList("A", "B", "1234567890123456", null)), createLongsBlock(1, 2, 3, 4)),
                        new Page(createCharsBlock(charType, Arrays.asList("B", "1234567890123456", "D")), createLongsBlock(10, 20, 30)));
            }
            var counts = run(task, builders);
            assertThat(counts).hasSize(width);
            assertThat(counts.stream().mapToInt(Integer::intValue).sum()).isEqualTo(emptyBuild ? 0 : 5);
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).containsExactlyEntriesOf(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, emptyBuild
                    ? Domain.none(charType)
                    : Domain.multipleValues(charType, ImmutableList.of(utf8Slice("A"), utf8Slice("B"), utf8Slice("D"), utf8Slice("1234567890123456")), true)));

            // Every key with a count has a match the filter rejects, and D only that
            runRemoteInput(task, probe, new Page(
                    createLongsBlock(0, 10, 11, 12, 13, 25, 31, 14, 15),
                    createCharsBlock(charType, Arrays.asList("A", "A", "B", "B", "1234567890123456", "1234567890123456", "D", "E", null))));
            var rows = pages(buffer).stream()
                    .flatMap(page -> range(0, page.getPositionCount()).mapToObj(i -> ImmutableList.of(BIGINT.getLong(page.getBlock(0), i), BIGINT.getLong(page.getBlock(1), i))))
                    .toList();
            var matches = ImmutableList.of(
                    ImmutableList.of(0L, 1L),
                    ImmutableList.of(10L, 1L),
                    ImmutableList.of(11L, 12L),
                    ImmutableList.of(12L, 12L),
                    ImmutableList.of(13L, 23L),
                    ImmutableList.of(25L, 23L),
                    ImmutableList.of(31L, 30L));
            assertThat(rows).containsExactlyElementsOf(emptyBuild
                    ? ImmutableList.of()
                    : filtered ? ImmutableList.of(matches.get(0), matches.get(2), matches.get(4)) : matches);
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    @Test
    void testOuterGroupedBuildRouting()
    {
        // A LEFT join over a FINAL grouped on its key builds on every exchange reader,
        // as the decorrelated scalar subqueries of TPC-DS Q01 and Q32 and TPC-H Q2 plan it
        for (Type type : ImmutableList.of(BIGINT, INTEGER, createCharType(2), VARCHAR)) {
            assertThat(prepare(TEST_SESSION, fragment(leftJoin(groupedBuildJoin(type), Optional.empty())))).isInstanceOf(Prepared.class);
        }
        // and over a FINAL grouped on two BIGINT or three INTEGER keys, as TPC-H Q20 and TPC-DS Q78 plan it
        for (List<Type> types : ImmutableList.<List<Type>>of(ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(INTEGER, INTEGER, INTEGER))) {
            assertThat(prepare(TEST_SESSION, fragment(leftJoin(groupedBuildJoin(types), Optional.empty())))).isInstanceOf(Prepared.class);
        }
        // A RIGHT join does too, also when it has no dynamic filter to publish
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        for (List<Type> types : ImmutableList.<List<Type>>of(ImmutableList.of(INTEGER), ImmutableList.of(INTEGER, INTEGER, INTEGER))) {
            var join = groupedBuildJoin(types);
            var right = builder.join(RIGHT, DistributionType.PARTITIONED, join.getLeft(), join.getRight(), join.getCriteria().toArray(EquiJoinClause[]::new));
            assertThat(prepare(TEST_SESSION, fragment(right, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);
        }
        // But not with an ARRAY key or a gathered probe, while a join filter, a key computed above
        // another grouping, a ranking partitioned on a symbol the exchange does not hash, or an INNER
        // join's dynamic filter over counts of VALUES leaves a build of one stream over the hashed exchange
        var inner = groupedBuildJoin(INTEGER);
        var items = getOnlyElement(inner.getRightOutputSymbols());
        var counts = (AggregationNode) inner.getRight();
        var remote = (RemoteSourceNode) getOnlyElement(counts.getSource().getSources());
        var other = new Symbol(INTEGER, "other");
        var otherRemote = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), ImmutableList.of(other, remote.getOutputSymbols().get(1)), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var otherCounts = AggregationNode.builderFrom(counts)
                .setSource(partitionedExchange(counts.getSource().getId(), LOCAL, otherRemote, ImmutableList.of(other)))
                .setGroupingSets(singleGroupingSet(ImmutableList.of(other)))
                .build();
        var computedKey = new ProjectNode(new PlanNodeId("computed"), otherCounts, Assignments.builder()
                .put(getOnlyElement(inner.getCriteria()).getRight(), other.toSymbolReference())
                .putIdentity(items)
                .build());
        var key = getOnlyElement(inner.getCriteria()).getRight();
        var partial = remote.getOutputSymbols().get(1);
        var ranking = new TopNRankingNode(
                new PlanNodeId("ranking"),
                counts.getSource(),
                new DataOrganizationSpecification(ImmutableList.of(partial), Optional.of(new OrderingScheme(ImmutableList.of(key), ImmutableMap.of(key, ASC_NULLS_LAST)))),
                ROW_NUMBER,
                new Symbol(BIGINT, "row_number"),
                2,
                false);
        var ranked = new ProjectNode(new PlanNodeId("ranked"), ranking, Assignments.builder()
                .putIdentity(key)
                .put(items, partial.toSymbolReference())
                .build());
        var probe = (RemoteSourceNode) inner.getLeft();
        var gatheredProbe = new RemoteSourceNode(probe.getId(), probe.getSourceFragmentIds(), probe.getOutputSymbols(), Optional.empty(), GATHER, RetryPolicy.NONE);
        var partialCounts = AggregationNode.builderFrom(counts)
                .setId(new PlanNodeId("partial"))
                .setSource(new ValuesNode(new PlanNodeId("values"), ImmutableList.of(key), ImmutableList.of(new Row(ImmutableList.of(new Constant(INTEGER, 7L))))))
                .setAggregations(ImmutableMap.of(partial, aggregate(counts.getAggregations().get(items).getResolvedFunction())))
                .setStep(Step.PARTIAL)
                .build();
        var valuesBuild = (JoinNode) inner.replaceChildren(ImmutableList.of(probe, AggregationNode.builderFrom(counts)
                .setSource(partitionedExchange(counts.getSource().getId(), LOCAL, partialCounts, ImmutableList.of(key)))
                .build()));
        for (var unsupported : ImmutableList.of(
                leftJoin(groupedBuildJoin(new ArrayType(BIGINT)), Optional.empty()),
                leftJoin((JoinNode) inner.replaceChildren(ImmutableList.of(gatheredProbe, counts)), Optional.empty()))) {
            assertThat(prepare(TEST_SESSION, fragment(unsupported))).isEqualTo(new Declined("Unsupported JoinNode at " + unsupported.getId()));
        }
        for (var oneStream : ImmutableList.of(
                leftJoin(inner, Optional.of(comparison(LESS_THAN, FIRST.toSymbolReference(), items.toSymbolReference()))),
                leftJoin((JoinNode) inner.replaceChildren(ImmutableList.of(probe, computedKey)), Optional.empty()),
                leftJoin((JoinNode) inner.replaceChildren(ImmutableList.of(probe, ranked)), Optional.empty()),
                valuesBuild)) {
            assertThat(prepare(TEST_SESSION, fragment(oneStream))).isEqualTo(new Declined("Single stream required above exchange " + counts.getSource().getId()));
        }
        // Counts of VALUES, as decorrelated scalar subqueries over VALUES plan them, are whole in the one
        // task of a single-node fragment, but each task of a fragment of many would hold all their rows
        assertThat(prepare(TEST_SESSION, fragment(leftJoin(valuesBuild, Optional.empty())))).isInstanceOf(Prepared.class);
        assertThat(prepare(TEST_SESSION, fragment(leftJoin(valuesBuild, Optional.empty()), FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                .isEqualTo(new Declined("Single stream required above exchange " + counts.getSource().getId()));
    }

    @Test
    void testLocallyPartitionedBuilds()
    {
        // Each reader of a local exchange hashing the join key holds whole groups of it, also above
        // a repartitioned join (TPC-DS Q77), a PARTIAL over one, and the probe of another join (Q95),
        // a filter, a cross join probe and a FINAL grouped on the key (Q23), or a deterministic
        // filter on the groups (Q64)
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var distinctJoin = distinctBuildJoin(INTEGER);
        var probe = distinctJoin.getLeft();
        var orders = (RemoteSourceNode) getOnlyElement(((AggregationNode) distinctJoin.getRight()).getSource().getSources());
        var key = getOnlyElement(orders.getOutputSymbols());
        var returned = new Symbol(INTEGER, "returned");
        var returns = new RemoteSourceNode(new PlanNodeId("returns"), new PlanFragmentId("returns_stage"), ImmutableList.of(returned), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var returnedOrders = builder.join(
                new PlanNodeId("returned_orders"),
                INNER,
                orders,
                partitionedExchange(new PlanNodeId("returns_hash"), LOCAL, returns, ImmutableList.of(returned)),
                ImmutableList.of(new EquiJoinClause(key, returned)),
                ImmutableList.of(key),
                ImmutableList.of(),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of());
        var finalDistinct = (AggregationNode) distinctJoin.getRight();
        var partialDistinct = AggregationNode.builderFrom(finalDistinct).setId(new PlanNodeId("partial")).setSource(returnedOrders).setStep(Step.PARTIAL).build();
        var overPartial = finalDistinct.replaceChildren(ImmutableList.of(partitionedExchange(new PlanNodeId("hash"), LOCAL, partialDistinct, ImmutableList.of(key))));
        var overJoin = finalDistinct.replaceChildren(ImmutableList.of(partitionedExchange(new PlanNodeId("hash"), LOCAL, returnedOrders, ImmutableList.of(key))));
        var shipped = new Symbol(INTEGER, "shipped");
        var shipments = new RemoteSourceNode(new PlanNodeId("shipments"), new PlanFragmentId("shipments_stage"), ImmutableList.of(shipped), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var shippedOrders = builder.join(
                new PlanNodeId("shipped_orders"),
                INNER,
                overPartial,
                partitionedExchange(new PlanNodeId("shipments_hash"), LOCAL, shipments, ImmutableList.of(shipped)),
                ImmutableList.of(new EquiJoinClause(key, shipped)),
                ImmutableList.of(key),
                ImmutableList.of(),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of());

        var groupedJoin = groupedBuildJoin(INTEGER);
        var counts = (AggregationNode) groupedJoin.getRight();
        var items = getOnlyElement(groupedJoin.getRightOutputSymbols());
        var threshold = new Symbol(BIGINT, "threshold");
        var broadcast = new RemoteSourceNode(new PlanNodeId("threshold"), new PlanFragmentId("threshold_stage"), ImmutableList.of(threshold), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var gather = gatheringExchange(new PlanNodeId("gather"), LOCAL, broadcast);
        var crossJoin = builder.join(new PlanNodeId("cross"), INNER, counts, gather, ImmutableList.of(), counts.getOutputSymbols(), ImmutableList.of(threshold), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of());
        var having = new FilterNode(new PlanNodeId("having"), crossJoin, comparison(LESS_THAN, threshold.toSymbolReference(), items.toSymbolReference()));
        var singleDistinct = AggregationNode.builderFrom(finalDistinct).setSource(having).setStep(Step.SINGLE).build();
        var streamingDistinct = AggregationNode.builderFrom(singleDistinct).setPreGroupedSymbols(ImmutableList.of(key)).build();
        var filteredCounts = new FilterNode(new PlanNodeId("filtered"), counts, comparison(LESS_THAN, new Constant(BIGINT, 1L), items.toSymbolReference()));

        for (var supported : ImmutableList.of(
                distinctJoin.replaceChildren(ImmutableList.of(probe, overPartial)),
                distinctJoin.replaceChildren(ImmutableList.of(probe, overJoin)),
                distinctJoin.replaceChildren(ImmutableList.of(probe, shippedOrders)),
                distinctJoin.replaceChildren(ImmutableList.of(probe, singleDistinct)),
                // The hash aggregation below already holds every key of the streamable distinct, also across a unique id
                distinctJoin.replaceChildren(ImmutableList.of(probe, streamingDistinct)),
                distinctJoin.replaceChildren(ImmutableList.of(probe, AggregationNode.builderFrom(streamingDistinct).setSource(new AssignUniqueId(new PlanNodeId("uid"), having, new Symbol(BIGINT, "uid"))).build())),
                groupedJoin.replaceChildren(ImmutableList.of(probe, filteredCounts)))) {
            assertThat(prepare(TEST_SESSION, fragment(supported, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);
        }

        // A replicated input below the PARTIAL, or a nondeterministic filter, needs the whole build in one stream
        var replicatedReturns = new RemoteSourceNode(returns.getId(), returns.getSourceFragmentIds(), returns.getOutputSymbols(), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var replicatedOrders = returnedOrders.replaceChildren(ImmutableList.of(orders, partitionedExchange(new PlanNodeId("returns_hash"), LOCAL, replicatedReturns, ImmutableList.of(returned))));
        var overReplicated = overPartial.replaceChildren(ImmutableList.of(partitionedExchange(new PlanNodeId("hash"), LOCAL, partialDistinct.replaceChildren(ImmutableList.of(replicatedOrders)), ImmutableList.of(key))));
        var random = new Call(PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "random", ImmutableList.of()), ImmutableList.of());
        var sampledCounts = new FilterNode(new PlanNodeId("sampled"), counts, comparison(LESS_THAN, random, new Constant(DOUBLE, 0.5)));
        for (var unsupported : ImmutableList.of(
                distinctJoin.replaceChildren(ImmutableList.of(probe, overReplicated)),
                distinctJoin.replaceChildren(ImmutableList.of(probe, shippedOrders.replaceChildren(ImmutableList.of(overReplicated, shippedOrders.getRight())))),
                groupedJoin.replaceChildren(ImmutableList.of(probe, sampledCounts)))) {
            assertThat(prepare(TEST_SESSION, fragment(unsupported, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isEqualTo(new Declined("Single stream required above exchange hash"));
        }
        // A distinct needs the hashed key unchanged below it, and a streamable one a hash aggregation of its keys
        var add = PLANNER_CONTEXT.getMetadata().resolveOperator(getCharVarcharCoercion(TEST_SESSION), ADD, ImmutableList.of(INTEGER, INTEGER));
        var shifted = new ProjectNode(new PlanNodeId("shifted"), having, Assignments.of(key, new Call(add, ImmutableList.of(key.toSymbolReference(), new Constant(INTEGER, 1L)))));
        assertThat(prepare(TEST_SESSION, fragment(distinctJoin.replaceChildren(ImmutableList.of(probe, AggregationNode.builderFrom(singleDistinct).setSource(shifted).build())), FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                .isEqualTo(new Declined("Single stream required above exchange hash"));
        assertThat(prepare(TEST_SESSION, fragment(distinctJoin.replaceChildren(ImmutableList.of(probe, AggregationNode.builderFrom(streamingDistinct).setSource(finalDistinct.getSource()).build())), FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                .isEqualTo(new Declined("Unsupported AggregationNode at " + streamingDistinct.getId()));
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

    private static JoinNode leftJoin(JoinNode join, Optional<Expression> filter)
    {
        return new JoinNode(
                join.getId(),
                LEFT,
                join.getLeft(),
                join.getRight(),
                join.getCriteria(),
                join.getLeftOutputSymbols(),
                join.getRightOutputSymbols(),
                false,
                filter,
                join.getDistributionType(),
                join.isSpillable(),
                ImmutableMap.of(),
                Optional.empty());
    }

    @ParameterizedTest
    @MethodSource("singleKeyTypes")
    void testSingleKeyJoinRouting(Type type, Type mismatchType)
    {
        // Every single key type plans the routes of the INTEGER key and nothing else
        boolean integer = type.equals(INTEGER);
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var join = distinctBuildJoin(type);
        var probe = (RemoteSourceNode) join.getLeft();
        var distinct = (AggregationNode) join.getRight();
        var keys = distinct.getGroupingKeys();
        var key = getOnlyElement(keys);
        var clause = getOnlyElement(join.getCriteria());
        var exchange = (ExchangeNode) distinct.getSource();
        var id = exchange.getId();
        var remote = (RemoteSourceNode) getOnlyElement(exchange.getSources());
        var output = join.getLeftOutputSymbols();
        var distribution = join.getDistributionType();
        var filters = join.getDynamicFilters();
        assertThat(prepare(TEST_SESSION, fragment(join))).isInstanceOf(Prepared.class);
        assertThat(prepare(TEST_SESSION, fragment(join.replaceChildren(ImmutableList.of(probe, exchange))))).isInstanceOf(Prepared.class);
        // With one reader, a distinct build over a gather or a bare remote source is a single stream
        var oneReader = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "1").build();
        for (var source : ImmutableList.of(remote, gatheringExchange(id, LOCAL, remote))) {
            assertThat(prepare(oneReader, fragment(join.replaceChildren(ImmutableList.of(probe, distinct.replaceChildren(ImmutableList.of(source)))))))
                    .isInstanceOf(Prepared.class);
        }
        // A unique id between a single distinct and its exchange keeps each build row in the stream of its key
        var uniqueIds = AggregationNode.builderFrom(distinct).setStep(Step.SINGLE).setSource(new AssignUniqueId(new PlanNodeId("uid"), exchange, new Symbol(BIGINT, "uid"))).build();
        assertThat(prepare(TEST_SESSION, fragment(join.replaceChildren(ImmutableList.of(probe, uniqueIds))))).isInstanceOf(Prepared.class);
        // Without dynamic filters the join keeps its grouped build on every exchange reader, with nothing to publish
        assertThat(prepare(TEST_SESSION, fragment(join.withoutDynamicFilters()))).isInstanceOf(Prepared.class);
        assertThat(joinBindings(TEST_SESSION, fragment(join.withoutDynamicFilters()))).containsExactlyEntriesOf(ImmutableMap.of(join.getId(), new JoinBinding(FIXED, Optional.empty(), Optional.empty())));
        var single = new Declined("Single stream required above exchange " + id);
        // A join that may spill keeps its grouped build, and so does one with spill enabled
        assertThat(prepare(TEST_SESSION, fragment(join.withSpillable(true)))).isInstanceOf(Prepared.class);
        assertThat(prepare(Session.builder(TEST_SESSION).setSystemProperty(SPILL_ENABLED, "true").build(), fragment(join))).isInstanceOf(Prepared.class);
        var unsupported = new Declined("Unsupported JoinNode at " + join.getId());
        assertThat(prepare(TEST_SESSION, fragment(join.withDistributionType(DistributionType.REPLICATED)))).isEqualTo(unsupported);

        // Only both sides of one equality with the same type join
        var mismatched = distinctBuildJoin(mismatchType);
        var mismatch = builder.join(
                INNER,
                probe,
                mismatched.getRight(),
                ImmutableList.of(new EquiJoinClause(clause.getLeft(), getOnlyElement(mismatched.getCriteria()).getRight())),
                output,
                ImmutableList.of(),
                Optional.empty(),
                distribution,
                mismatched.getDynamicFilters());
        assertThat(prepare(TEST_SESSION, fragment(mismatch))).isEqualTo(new Declined("Unsupported JoinNode at " + mismatch.getId()));
        var outer = builder.join(LEFT, probe, distinct, join.getCriteria(), output, ImmutableList.of(), Optional.empty(), distribution, filters);
        assertThat(prepare(TEST_SESSION, fragment(outer))).isEqualTo(new Declined("Unsupported JoinNode at " + outer.getId()));
        if (!integer) {
            // Composite joins now accept DATE, CHAR, and VARCHAR keys on repartitioned inputs.
            var second = new Symbol(type, "second");
            var secondBuild = new Symbol(type, "second_build");
            var pairProbe = new RemoteSourceNode(new PlanNodeId("pair_probe"), new PlanFragmentId("left"), ImmutableList.of(clause.getLeft(), second), Optional.empty(), REPARTITION, RetryPolicy.NONE);
            var pairRemote = new RemoteSourceNode(new PlanNodeId("pair_build"), new PlanFragmentId("right"), ImmutableList.of(key, secondBuild), Optional.empty(), REPARTITION, RetryPolicy.NONE);
            var pair = builder.join(
                    INNER,
                    pairProbe,
                    gatheringExchange(new PlanNodeId("pair_gather"), LOCAL, pairRemote),
                    ImmutableList.of(clause, new EquiJoinClause(second, secondBuild)),
                    ImmutableList.of(),
                    ImmutableList.of(),
                    Optional.empty(),
                    distribution,
                    ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, key, new DynamicFilterId("second"), secondBuild));
            assertThat(prepare(TEST_SESSION, fragment(pair))).isInstanceOf(Prepared.class);
        }

        // A residual over both sides or one side runs on every supported key type
        var residual = comparison(LESS_THAN, clause.getLeft().toSymbolReference(), key.toSymbolReference());
        var filtered = builder.join(INNER, probe, distinct, join.getCriteria(), output, join.getRightOutputSymbols(), Optional.of(residual), distribution, filters);
        // Every exchange reader builds, and the probe reads on as many streams
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment(filtered, FIXED_HASH_DISTRIBUTION, ImmutableList.of())), buffer);
            assertThat(plan.pipelines()).extracting(pipeline -> pipeline.getDriverInstances().orElseThrow()).containsExactly(4, 4, 4);
            buffer.destroy();
        }
        var hashed = builder.join(INNER, probe, exchange, join.getCriteria(), output, ImmutableList.of(), Optional.of(residual), distribution, filters);
        assertThat(prepare(TEST_SESSION, fragment(hashed))).isInstanceOf(Prepared.class);
        var buildOnly = builder.join(INNER, probe, exchange, join.getCriteria(), output, ImmutableList.of(), Optional.of(comparison(LESS_THAN, key.toSymbolReference(), key.toSymbolReference())), distribution, filters);
        assertThat(prepare(TEST_SESSION, fragment(buildOnly))).isInstanceOf(Prepared.class);

        // Each filter names the one build key
        var other = new Symbol(type, "other");
        var wider = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), ImmutableList.of(key, other), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var grouped = AggregationNode.builderFrom(distinct)
                .setSource(partitionedExchange(id, LOCAL, wider, keys))
                .setGroupingSets(singleGroupingSet(wider.getOutputSymbols()))
                .build();
        for (var invalid : ImmutableList.of(
                builder.join(INNER, probe, grouped, join.getCriteria(), output, ImmutableList.of(), Optional.empty(), distribution, ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, other)),
                builder.join(INNER, probe, distinct, join.getCriteria(), output, ImmutableList.of(), Optional.empty(), distribution, ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, key, new DynamicFilterId("extra"), key)))) {
            assertThat(prepare(TEST_SESSION, fragment(invalid))).isEqualTo(new Declined("Unsupported JoinNode at " + invalid.getId()));
        }

        // A repartitioned probe from one fragment or several, which scans nothing here, takes the coordinator route
        var union = new RemoteSourceNode(probe.getId(), ImmutableList.of(new PlanFragmentId("a"), new PlanFragmentId("b")), probe.getOutputSymbols(), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        assertThat(prepare(TEST_SESSION, fragment(join.replaceChildren(ImmutableList.of(union, distinct))))).isInstanceOf(Prepared.class);
        var partitionedFilter = new Declined("Unsupported partitioned dynamic filter at " + join.getId());
        var gatheredProbe = new RemoteSourceNode(probe.getId(), probe.getSourceFragmentIds(), probe.getOutputSymbols(), Optional.empty(), GATHER, RetryPolicy.NONE);
        assertThat(prepare(TEST_SESSION, fragment(join.replaceChildren(ImmutableList.of(gatheredProbe, distinct))))).isEqualTo(partitionedFilter);
        // So does an aggregation or a union that reads only repartitioned remote sources
        var otherProbe = new RemoteSourceNode(new PlanNodeId("other_probe"), new PlanFragmentId("other"), probe.getOutputSymbols(), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var replicatedProbe = new RemoteSourceNode(otherProbe.getId(), otherProbe.getSourceFragmentIds(), probe.getOutputSymbols(), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var probeKeys = ImmutableList.of(clause.getLeft());
        for (var sources : ImmutableList.of(ImmutableList.<PlanNode>of(probe), ImmutableList.<PlanNode>of(probe, otherProbe), ImmutableList.<PlanNode>of(probe, replicatedProbe), ImmutableList.<PlanNode>of(gatheredProbe))) {
            boolean repartitioned = !sources.contains(replicatedProbe) && !sources.contains(gatheredProbe);
            var probeExchange = hashUnion(new PlanNodeId("probe_hash"), sources, probeKeys, probe.getOutputSymbols());
            var probeGroups = new AggregationNode(
                    new PlanNodeId("probe_groups"),
                    probeExchange,
                    ImmutableMap.of(),
                    singleGroupingSet(probe.getOutputSymbols()),
                    ImmutableList.of(),
                    Step.FINAL,
                    Optional.empty());
            for (var scanFree : ImmutableList.of(probeExchange, probeGroups)) {
                var scanFreeJoin = join.replaceChildren(ImmutableList.of(scanFree, exchange));
                if (repartitioned) {
                    assertThat(prepare(TEST_SESSION, fragment(scanFreeJoin))).isInstanceOf(Prepared.class);
                }
                else {
                    assertThat(prepare(TEST_SESSION, fragment(scanFreeJoin))).isEqualTo(partitionedFilter);
                }
            }
        }
        // A probe that reads no remote source stays out
        var values = new ValuesNode(new PlanNodeId("probe_values"), probe.getOutputSymbols(), ImmutableList.of());
        assertThat(prepare(TEST_SESSION, fragment(join.replaceChildren(ImmutableList.of(values, exchange))))).isEqualTo(partitionedFilter);
        var scan = builder.tableScan(table -> table.setNodeId(TABLE_SCAN_NODE_ID).setSymbols(probe.getOutputSymbols()).setAssignmentsForSymbols(probe.getOutputSymbols()));
        var consumer = new FilterNode(new PlanNodeId("consumer"), scan, marker(DYNAMIC_FILTER_SOURCE_ID, clause.getLeft()));
        assertThat(prepare(TEST_SESSION, fragment(join.replaceChildren(ImmutableList.of(consumer, distinct)), FIXED_HASH_DISTRIBUTION, ImmutableList.of(scan.getId()))))
                .isEqualTo(partitionedFilter);
        // and a union with a scan, even one that consumes no filter
        var scanUnion = hashUnion(new PlanNodeId("probe_hash"), ImmutableList.of(probe, scan), probeKeys, probe.getOutputSymbols());
        assertThat(prepare(TEST_SESSION, fragment(join.replaceChildren(ImmutableList.of(scanUnion, exchange)), FIXED_HASH_DISTRIBUTION, ImmutableList.of(scan.getId()))))
                .isEqualTo(partitionedFilter);
        // A sibling scan that consumes the filter of a coordinator-only join
        var project = new ProjectNode(new PlanNodeId("project"), consumer, Assignments.identity(output));
        var siblings = ImmutableList.<PlanNode>of(join, project);
        for (var sources : ImmutableList.of(siblings, siblings.reversed())) {
            var sibling = hashUnion(new PlanNodeId("union"), sources, output, output);
            assertThat(prepare(TEST_SESSION, fragment(sibling, FIXED_HASH_DISTRIBUTION, ImmutableList.of(scan.getId())))).isEqualTo(new Declined("Unsupported local dynamic filter"));
        }

        // The distinct route needs a key-only FINAL over a local hash of one repartitioned remote input
        var renamed = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), ImmutableList.of(other), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var replicated = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), keys, Optional.empty(), REPLICATE, RetryPolicy.NONE);
        for (var invalid : ImmutableList.of(
                roundRobinExchange(id, LOCAL, remote),
                partitionedExchange(id, LOCAL, remote, ImmutableList.of(key, key)),
                partitionedExchange(id, LOCAL, wider, ImmutableList.of(other)),
                hashUnion(id, ImmutableList.of(renamed), keys, keys),
                hashUnion(id, ImmutableList.of(remote, renamed), keys, keys),
                exchange.replaceChildren(ImmutableList.of(wider)),
                exchange.replaceChildren(ImmutableList.of(replicated)))) {
            var build = distinct.replaceChildren(ImmutableList.of(invalid));
            assertThat(prepare(TEST_SESSION, fragment(join.replaceChildren(ImmutableList.of(probe, build))))).isEqualTo(single);
        }
        // A FINAL with aggregates grouped on the key also builds on its exchange readers, under projections that
        // pass the key through, and below a probe grouped in the same stage, as in TPC-DS Q83
        var counted = groupedBuildJoin(type);
        var counts = (AggregationNode) counted.getRight();
        var countsRemote = (RemoteSourceNode) getOnlyElement(counts.getSource().getSources());
        var passThrough = new ProjectNode(new PlanNodeId("pass"), counts, Assignments.identity(counts.getOutputSymbols()));
        var groupedProbe = new AggregationNode(
                new PlanNodeId("probe_groups"),
                partitionedExchange(new PlanNodeId("probe_hash"), LOCAL, probe, ImmutableList.of(clause.getLeft())),
                ImmutableMap.of(),
                singleGroupingSet(probe.getOutputSymbols()),
                ImmutableList.of(),
                Step.FINAL,
                Optional.empty());
        for (var sources : ImmutableList.of(ImmutableList.<PlanNode>of(probe, counts), ImmutableList.<PlanNode>of(probe, passThrough), ImmutableList.<PlanNode>of(groupedProbe, counts))) {
            assertThat(prepare(TEST_SESSION, fragment(counted.replaceChildren(sources)))).isInstanceOf(Prepared.class);
        }
        // Grouping on more columns keeps whole groups, but only a hash of the join key alone puts each on its builder
        var wideRemote = new RemoteSourceNode(countsRemote.getId(), countsRemote.getSourceFragmentIds(), ImmutableList.of(key, other, countsRemote.getOutputSymbols().get(1)), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var keyed = AggregationNode.builderFrom(counts)
                .setSource(partitionedExchange(id, LOCAL, wideRemote, keys))
                .setGroupingSets(singleGroupingSet(ImmutableList.of(key, other)))
                .build();
        assertThat(prepare(TEST_SESSION, fragment(counted.replaceChildren(ImmutableList.of(probe, keyed))))).isInstanceOf(Prepared.class);
        var otherKeyed = keyed.replaceChildren(ImmutableList.of(partitionedExchange(id, LOCAL, wideRemote, ImmutableList.of(other))));
        assertThat(prepare(TEST_SESSION, fragment(counted.replaceChildren(ImmutableList.of(probe, otherKeyed))))).isEqualTo(single);
        // as does an exchange that hashes the key but fills it from another input column
        var keyedExchange = (ExchangeNode) keyed.getSource();
        var swapped = new ExchangeNode(id, REPARTITION, LOCAL, keyedExchange.getPartitioningScheme(), keyedExchange.getSources(), ImmutableList.of(ImmutableList.of(other, key, countsRemote.getOutputSymbols().get(1))), Optional.empty());
        assertThat(prepare(TEST_SESSION, fragment(counted.replaceChildren(ImmutableList.of(probe, keyed.replaceChildren(ImmutableList.of(swapped))))))).isEqualTo(single);
        // and a projection that replaces the key is a different key
        var replaced = new ProjectNode(new PlanNodeId("replaced"), keyed, Assignments.builder()
                .put(key, other.toSymbolReference())
                .putIdentities(counts.getAggregations().keySet())
                .build());
        assertThat(prepare(TEST_SESSION, fragment(counted.replaceChildren(ImmutableList.of(probe, replaced))))).isEqualTo(single);
        var broadcastNulls = distinct.replaceChildren(ImmutableList.of(partitionedExchange(id, LOCAL, remote, keys, true)));
        assertThat(prepare(TEST_SESSION, fragment(join.replaceChildren(ImmutableList.of(probe, broadcastNulls)))))
                .isEqualTo(new Declined("Unsupported local exchange at " + id));
        var partial = AggregationNode.builderFrom(distinct).setStep(Step.PARTIAL).build();
        assertThat(prepare(TEST_SESSION, fragment(join.replaceChildren(ImmutableList.of(probe, partial))))).isEqualTo(single);
        // A SINGLE distinct over the exchange also holds whole groups on each reader
        var singleDistinct = AggregationNode.builderFrom(distinct).setStep(Step.SINGLE).build();
        assertThat(prepare(TEST_SESSION, fragment(join.replaceChildren(ImmutableList.of(probe, singleDistinct))))).isInstanceOf(Prepared.class);
        assertThat(prepare(TEST_SESSION, fragment(join.replaceChildren(ImmutableList.of(probe, AggregationNode.builderFrom(distinct).setStep(Step.INTERMEDIATE).build())))))
                .isEqualTo(single);
        for (var invalid : ImmutableList.of(
                AggregationNode.builderFrom(distinct).setPreGroupedSymbols(keys).build(),
                AggregationNode.builderFrom(distinct).setGroupIdSymbol(Optional.of(key)).build(),
                AggregationNode.builderFrom(distinct).setGroupingSets(groupingSets(keys, 2, ImmutableSet.of(1))).build())) {
            assertThat(prepare(TEST_SESSION, fragment(join.replaceChildren(ImmutableList.of(probe, invalid)))))
                    .isEqualTo(new Declined("Unsupported AggregationNode at distinct"));
        }
    }

    private static List<Arguments> singleKeyTypes()
    {
        return ImmutableList.of(
                Arguments.of(INTEGER, BIGINT),
                Arguments.of(createCharType(16), createCharType(15)),
                Arguments.of(createCharType(10), createVarcharType(10)),
                Arguments.of(DATE, INTEGER),
                Arguments.of(createVarcharType(30), VARCHAR));
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 4})
    void testIntegerJoinFilter(int width)
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var left = new Symbol(INTEGER, "left");
        var right = new Symbol(INTEGER, "right");
        var city = new Symbol(VARCHAR, "city");
        var otherCity = new Symbol(VARCHAR, "other_city");
        var probe = new RemoteSourceNode(new PlanNodeId("probe"), new PlanFragmentId("probe"), ImmutableList.of(left, city, FIRST), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var remote = new RemoteSourceNode(new PlanNodeId("remote"), new PlanFragmentId("build"), ImmutableList.of(SECOND, right, otherCity), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var id = new PlanNodeId("local");
        var build = width == 1 ? gatheringExchange(id, LOCAL, remote) : partitionedExchange(id, LOCAL, remote, ImmutableList.of(right));
        var clause = new EquiJoinClause(left, right);
        var residual = comparison(LESS_THAN, city.toSymbolReference(), otherCity.toSymbolReference());
        var join = builder.join(
                INNER,
                probe,
                build,
                ImmutableList.of(clause),
                ImmutableList.of(FIRST),
                ImmutableList.of(SECOND),
                Optional.of(residual),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, right));

        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment(join)), buffer);
            var builders = plan.pipelines().get(1);
            var readers = plan.pipelines().getLast();
            assertThat(task.getLocalDynamicFiltersCollector().getRegisteredDynamicFilterIds()).isEmpty();
            runRemoteInput(task, plan.pipelines().getFirst(), new Page(
                    createLongsBlock(20, 21, 22, 23, 24),
                    createIntsBlock(7, 7, 7, null, 11),
                    createStringsBlock("B", "Y", null, "Z", "Z")));
            var domains = ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, Domain.multipleValues(INTEGER, ImmutableList.of(7L, 11L), true));
            // Each finalizer finishes its partition's filter shard, so domains publish when finalizers run
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEmpty();
            assertThat(run(task, builders)).hasSize(width);
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEqualTo(domains);

            // The four equal keys have two, one, zero and zero matches. Both city columns are hidden.
            runRemoteInput(
                    task,
                    readers,
                    new Page(createIntsBlock(null, 9), createStringsBlock("A", "A"), createLongsBlock(8, 9)),
                    new Page(RunLengthEncodedBlock.create(INTEGER, 7L, 4), createStringsBlock("A", "M", "Z", null), createLongsBlock(10, 11, 12, 13)));
            var page = getOnlyElement(pages(buffer));
            assertThat(page.getChannelCount()).isEqualTo(2);
            assertThat(range(0, page.getPositionCount())
                    .mapToObj(i -> List.of(BIGINT.getLong(page.getBlock(0), i), BIGINT.getLong(page.getBlock(1), i))))
                    .containsExactlyInAnyOrder(List.of(10L, 20L), List.of(10L, 21L), List.of(11L, 21L));
            assertClosed(task, buffer, plan.pipelines());
        }

        // Probe-only deterministic filter keeps only matching rows satisfying the probe predicate,
        // including on width=1 and width=4 without evaluating build columns.
        var probeOnly = new IsNull(city.toSymbolReference());
        var probeFiltered = builder.join(
                INNER,
                probe,
                build,
                ImmutableList.of(clause),
                join.getLeftOutputSymbols(),
                join.getRightOutputSymbols(),
                Optional.of(probeOnly),
                join.getDistributionType(),
                join.getDynamicFilters());
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment(probeFiltered)), buffer);
            runRemoteInput(task, plan.pipelines().getFirst(), new Page(
                    createLongsBlock(20, 21),
                    createIntsBlock(7, 11),
                    createStringsBlock("B", "Z")));
            assertThat(run(task, plan.pipelines().get(1))).hasSize(width);
            runRemoteInput(task, plan.pipelines().getLast(), new Page(
                    createIntsBlock(7, 7, 9),
                    createStringsBlock("A", null, null),
                    createLongsBlock(10, 11, 12)));
            var page = getOnlyElement(pages(buffer));
            assertThat(range(0, page.getPositionCount())
                    .mapToObj(i -> List.of(BIGINT.getLong(page.getBlock(0), i), BIGINT.getLong(page.getBlock(1), i))))
                    .containsExactlyInAnyOrder(List.of(11L, 20L));
            assertClosed(task, buffer, plan.pipelines());
        }

        var random = new Call(PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "random", ImmutableList.of()), ImmutableList.of());
        var buildOnly = new IsNull(otherCity.toSymbolReference());
        var nondeterministic = comparison(LESS_THAN, random, new Constant(DOUBLE, 0.5));
        for (Expression filter : ImmutableList.of(
                and(probeOnly, nondeterministic),
                and(buildOnly, nondeterministic),
                and(residual, nondeterministic))) {
            var candidate = builder.join(
                    INNER,
                    probe,
                    build,
                    ImmutableList.of(clause),
                    join.getLeftOutputSymbols(),
                    join.getRightOutputSymbols(),
                    Optional.of(filter),
                    join.getDistributionType(),
                    join.getDynamicFilters());
            assertThat(prepare(session, fragment(candidate))).isInstanceOf(Prepared.class);
        }
        for (Expression filter : ImmutableList.of(
                new Constant(BOOLEAN, true),
                and(probeOnly, marker(DYNAMIC_FILTER_SOURCE_ID, left)),
                and(buildOnly, marker(DYNAMIC_FILTER_SOURCE_ID, right)),
                and(residual, marker(DYNAMIC_FILTER_SOURCE_ID, left)))) {
            var unsupported = builder.join(
                    INNER,
                    probe,
                    build,
                    ImmutableList.of(clause),
                    join.getLeftOutputSymbols(),
                    join.getRightOutputSymbols(),
                    Optional.of(filter),
                    join.getDistributionType(),
                    join.getDynamicFilters());
            assertThat(prepare(session, fragment(unsupported))).isEqualTo(new Declined("Unsupported JoinNode at " + unsupported.getId()));
        }
        var filtered = builder.join(
                INNER,
                probe,
                build,
                join.getCriteria(),
                join.getLeftOutputSymbols(),
                join.getRightOutputSymbols(),
                Optional.of(buildOnly),
                join.getDistributionType(),
                join.getDynamicFilters());
        var replicated = new RemoteSourceNode(remote.getId(), new PlanFragmentId("build"), remote.getOutputSymbols(), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var union = new RemoteSourceNode(probe.getId(), ImmutableList.of(new PlanFragmentId("a"), new PlanFragmentId("b")), probe.getOutputSymbols(), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        for (var candidate : ImmutableList.of(join, filtered, probeFiltered)) {
            assertThat(prepare(session, fragment(candidate.withDistributionType(DistributionType.REPLICATED)))).isEqualTo(new Declined("Unsupported JoinNode at " + candidate.getId()));
            assertThat(prepare(session, fragment(candidate.replaceChildren(ImmutableList.of(probe, build.replaceChildren(ImmutableList.of(replicated))))))).isEqualTo(new Declined("Unsupported replicated INTEGER join at " + candidate.getId()));
            assertThat(prepare(session, fragment(candidate.replaceChildren(ImmutableList.of(union, build))))).isInstanceOf(Prepared.class);
        }
        assertThat(prepare(session, fragment(join.withoutDynamicFilters()))).isInstanceOf(Prepared.class);
        var values = new ValuesNode(new PlanNodeId("values"), probe.getOutputSymbols());
        assertThat(prepare(session, fragment(join.withoutDynamicFilters().replaceChildren(ImmutableList.of(values, build))))).isInstanceOf(Prepared.class);
        var wrong = partitionedExchange(id, LOCAL, remote, ImmutableList.of(SECOND));
        assertThat(prepare(session, fragment(join.replaceChildren(ImmutableList.of(probe, wrong))))).isEqualTo(new Declined("Single stream required above exchange local"));

        assertThat(prepare(session, fragment(filtered))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(filtered.withoutDynamicFilters()))).isInstanceOf(Prepared.class);
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment(filtered.withoutDynamicFilters())), buffer);
            runRemoteInput(task, plan.pipelines().getFirst(), new Page(
                    createLongsBlock(20, 21),
                    createIntsBlock(7, 7),
                    createStringsBlock("B", null)));
            assertThat(run(task, plan.pipelines().get(1))).hasSize(width);
            runRemoteInput(task, plan.pipelines().getLast(), new Page(
                    createIntsBlock(7, 9),
                    createStringsBlock("A", "A"),
                    createLongsBlock(10, 11)));
            var page = getOnlyElement(pages(buffer));
            assertThat(range(0, page.getPositionCount())
                    .mapToObj(i -> List.of(BIGINT.getLong(page.getBlock(0), i), BIGINT.getLong(page.getBlock(1), i))))
                    .containsExactlyInAnyOrder(List.of(10L, 21L));
            assertClosed(task, buffer, plan.pipelines());
        }
        var bigint = builder.join(
                INNER,
                probe,
                width == 1 ? build : partitionedExchange(id, LOCAL, remote, ImmutableList.of(SECOND)),
                ImmutableList.of(new EquiJoinClause(FIRST, SECOND)),
                ImmutableList.of(),
                ImmutableList.of(),
                Optional.of(buildOnly),
                join.getDistributionType(),
                ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, SECOND));
        assertThat(prepare(session, fragment(bigint))).isInstanceOf(Prepared.class);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testBuildFilterRunsOnlyOnMatchingPositions(boolean matchZero)
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var left = new Symbol(INTEGER, "left");
        var right = new Symbol(INTEGER, "right");
        var numerator = new Symbol(INTEGER, "numerator");
        var denominator = new Symbol(INTEGER, "denominator");
        var probe = new RemoteSourceNode(new PlanNodeId("probe"), new PlanFragmentId("probe"), ImmutableList.of(FIRST, left), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var remote = new RemoteSourceNode(new PlanNodeId("remote"), new PlanFragmentId("build"), ImmutableList.of(denominator, right, SECOND, numerator), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var build = gatheringExchange(new PlanNodeId("local"), LOCAL, remote);
        var divide = PLANNER_CONTEXT.getMetadata().resolveOperator(getCharVarcharCoercion(session), DIVIDE, ImmutableList.of(INTEGER, INTEGER));
        var quotient = new Call(divide, ImmutableList.of(numerator.toSymbolReference(), denominator.toSymbolReference()));
        var filter = comparison(LESS_THAN, new Constant(INTEGER, 0L), quotient);
        var join = builder.join(
                INNER,
                probe,
                build,
                ImmutableList.of(new EquiJoinClause(left, right)),
                ImmutableList.of(FIRST),
                ImmutableList.of(SECOND),
                Optional.of(filter),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, right));
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment(join)), buffer);
            var readers = plan.pipelines().getLast();
            assertThat(readers.getDriverInstances()).hasValue(4);
            // The two zero divisors belong to key 11 and a null key. Neither
            // can fail the build or an unrelated lookup.
            runRemoteInput(task, plan.pipelines().getFirst(), new Page(
                    createIntsBlock(2, 2, 2, null, 2, 2, 0, 0),
                    createIntsBlock(7, 7, 7, 7, 7, 9, 11, null),
                    createLongsBlock(20, 21, 22, 23, 24, 25, 26, 27),
                    createIntsBlock(3, 1, null, 4, 6, -1, 5, 6)));
            assertThat(run(task, plan.pipelines().get(1))).containsExactly(8);
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).containsExactlyEntriesOf(ImmutableMap.of(
                    DYNAMIC_FILTER_SOURCE_ID, Domain.multipleValues(INTEGER, ImmutableList.of(7L, 9L, 11L), true)));
            var repeated = new Page(createLongsBlock(10, 11), RunLengthEncodedBlock.create(INTEGER, 7L, 2));
            var other = new Page(createLongsBlock(12, 13, 14), createIntsBlock(null, 9, matchZero ? 11 : 12));
            if (matchZero) {
                assertTrinoExceptionThrownBy(() -> runRemoteInput(task, readers, repeated, other))
                        .hasErrorCode(DIVISION_BY_ZERO)
                        .hasMessage("Division by zero");
            }
            else {
                runRemoteInput(task, readers, repeated, other);
                var page = getOnlyElement(pages(buffer));
                assertThat(page.getChannelCount()).isEqualTo(2);
                assertThat(range(0, page.getPositionCount())
                        .mapToObj(i -> List.of(BIGINT.getLong(page.getBlock(0), i), BIGINT.getLong(page.getBlock(1), i))))
                        .containsExactlyInAnyOrder(List.of(10L, 20L), List.of(10L, 24L), List.of(11L, 20L), List.of(11L, 24L));
            }
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    @ParameterizedTest
    @CsvSource({"2, false, false", "2, false, true", "3, false, false", "2, true, false", "3, true, false"})
    void testCompositeJoinChannels(int keys, boolean bigint, boolean remap)
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        Type type = bigint ? BIGINT : INTEGER;
        long ticket = bigint ? (1L << 32) + 17 : 19;
        var item = new Symbol(type, "item");
        var buyer = new Symbol(type, "buyer");
        var sale = new Symbol(type, "ticket");
        var returnedItem = new Symbol(type, "returned_item");
        var returnedBuyer = new Symbol(type, "returned_buyer");
        var returnedTicket = new Symbol(type, "returned_ticket");
        var probe = new RemoteSourceNode(new PlanNodeId("probe"), new PlanFragmentId("probe"), ImmutableList.of(item, FIRST, buyer, sale), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var remote = new RemoteSourceNode(new PlanNodeId("build"), new PlanFragmentId("build"), ImmutableList.of(returnedBuyer, returnedTicket, SECOND, returnedItem), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var build = gatheringExchange(new PlanNodeId("gather"), LOCAL, remote);
        if (remap) {
            // The gather restores the original layout from renamed inputs in reverse order.
            var inputs = remote.getOutputSymbols().stream()
                    .map(symbol -> new Symbol(symbol.type(), "raw_" + symbol.name()))
                    .collect(toImmutableList());
            var source = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), inputs.reversed(), Optional.empty(), REPARTITION, RetryPolicy.NONE);
            build = new ExchangeNode(build.getId(), GATHER, LOCAL, build.getPartitioningScheme(), ImmutableList.of(source), ImmutableList.of(inputs), Optional.empty());
        }
        // Criteria use build channels [1, 3, 0] and probe channels [3, 0, 2].
        // The filter map puts item before ticket. Neither side projects any key.
        var criteria = ImmutableList.of(new EquiJoinClause(sale, returnedTicket), new EquiJoinClause(item, returnedItem), new EquiJoinClause(buyer, returnedBuyer));
        var itemId = new DynamicFilterId("item");
        var ticketId = new DynamicFilterId("ticket");
        var buyerId = new DynamicFilterId("buyer");
        var filters = ImmutableMap.<DynamicFilterId, Symbol>builder().put(itemId, returnedItem).put(ticketId, returnedTicket);
        var domains = ImmutableMap.<DynamicFilterId, Domain>builder()
                .put(itemId, Domain.multipleValues(type, ImmutableList.of(2L, 4L), true))
                .put(ticketId, Domain.multipleValues(type, ImmutableList.of(17L, ticket), true));
        if (keys == 3) {
            filters.put(buyerId, returnedBuyer);
            domains.put(buyerId, Domain.multipleValues(type, ImmutableList.of(31L, 41L), true));
        }
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var join = builder.join(
                INNER,
                probe,
                build,
                criteria.subList(0, keys),
                ImmutableList.of(FIRST),
                ImmutableList.of(SECOND),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                filters.buildOrThrow());
        if (bigint || keys == 3) {
            var buildKeys = join.getCriteria().stream().map(EquiJoinClause::getRight).toList();
            var hash = partitionedExchange(build.getId(), LOCAL, remote, buildKeys);
            assertThat(prepare(session, fragment(join.replaceChildren(ImmutableList.of(probe, hash))))).isInstanceOf(Prepared.class);
            var reversedHash = partitionedExchange(build.getId(), LOCAL, remote, buildKeys.reversed());
            assertThat(prepare(session, fragment(join.replaceChildren(ImmutableList.of(probe, reversedHash)))))
                    .isEqualTo(new Declined("Unsupported partitioned dynamic filter at " + join.getId()));
        }

        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment(join)), buffer);
            var publisher = plan.pipelines().get(1);
            var readers = plan.pipelines().getLast();
            assertThat(task.getLocalDynamicFiltersCollector().getRegisteredDynamicFilterIds()).isEmpty();
            var buildPage = new Page(
                    createTypedLongsBlock(type, 31L, 31L, 41L, 31L, 31L, 31L, null),
                    createTypedLongsBlock(type, 17L, 17L, 17L, ticket, null, 17L, ticket),
                    createLongsBlock(20, 21, 22, 23, 24, 25, 26),
                    createTypedLongsBlock(type, 2L, 2L, 4L, 2L, 4L, null, 4L));
            runRemoteInput(task, plan.pipelines().getFirst(), remap ? buildPage.getColumns(3, 2, 1, 0) : buildPage);
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEmpty();
            assertThat(run(task, publisher)).containsExactly(7);
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEqualTo(domains.buildOrThrow());
            runRemoteInput(task, readers, new Page(
                    createTypedLongsBlock(type, 2L, 2L, 4L, 2L, 4L, null, 4L),
                    createLongsBlock(10, 11, 12, 13, 14, 15, 16),
                    createTypedLongsBlock(type, 31L, 41L, 41L, 31L, 31L, 31L, null),
                    createTypedLongsBlock(type, 17L, 17L, 17L, ticket, null, 17L, ticket)));
            var pairs = joinPairs(buffer);
            assertClosed(task, buffer, plan.pipelines());
            var expected = ImmutableList.<List<Long>>builder()
                    .add(List.of(10L, 20L), List.of(10L, 21L), List.of(12L, 22L), List.of(13L, 23L));
            if (keys == 2) {
                expected.add(List.of(11L, 20L), List.of(11L, 21L), List.of(16L, 26L));
            }
            assertEqualsIgnoreOrder(pairs, expected.build());
        }
    }

    private static List<List<Long>> joinPairs(PartitionedOutputBuffer buffer)
            throws Exception
    {
        var pairs = ImmutableList.<List<Long>>builder();
        for (Page page : pages(buffer)) {
            assertThat(page.getChannelCount()).isEqualTo(2);
            for (int position = 0; position < page.getPositionCount(); position++) {
                pairs.add(List.of(BIGINT.getLong(page.getBlock(0), position), BIGINT.getLong(page.getBlock(1), position)));
            }
        }
        return pairs.build();
    }

    @Test
    void testRemoteCompositeHashBuild()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var warehouse = new Symbol(INTEGER, "warehouse");
        var item = new Symbol(INTEGER, "item");
        var buildWarehouse = new Symbol(INTEGER, "build_warehouse");
        var buildItem = new Symbol(INTEGER, "build_item");
        var warehouseId = new DynamicFilterId("warehouse");
        var itemId = new DynamicFilterId("item");
        // Both layouts and the filter map put warehouse first. The hash and lookup must use item first.
        var probe = new RemoteSourceNode(new PlanNodeId("probe"), new PlanFragmentId("probe"), ImmutableList.of(warehouse, item, FIRST), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var remote = new RemoteSourceNode(new PlanNodeId("build"), new PlanFragmentId("build"), ImmutableList.of(buildWarehouse, buildItem, SECOND), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var keys = ImmutableList.of(buildItem, buildWarehouse);
        var hash = partitionedExchange(new PlanNodeId("hash"), LOCAL, remote, keys);
        var join = builder.join(
                INNER,
                probe,
                hash,
                ImmutableList.of(new EquiJoinClause(item, buildItem), new EquiJoinClause(warehouse, buildWarehouse)),
                ImmutableList.of(FIRST),
                ImmutableList.of(SECOND),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of(warehouseId, buildWarehouse, itemId, buildItem));

        var fragment = fragment(join, FIXED_HASH_DISTRIBUTION, ImmutableList.of());
        var replicated = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), remote.getOutputSymbols(), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var gathered = new RemoteSourceNode(probe.getId(), probe.getSourceFragmentIds(), probe.getOutputSymbols(), Optional.empty(), GATHER, RetryPolicy.NONE);
        var residual = comparison(LESS_THAN, FIRST.toSymbolReference(), SECOND.toSymbolReference());
        assertThat(prepare(session, fragment.withRoot(
                builder.join(join.getId(), INNER, probe, hash, join.getCriteria(), join.getLeftOutputSymbols(), join.getRightOutputSymbols(), Optional.of(residual), join.getDistributionType(), join.getDynamicFilters()))))
                .isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment.withRoot(join.withoutDynamicFilters()))).isInstanceOf(Prepared.class);
        for (var invalid : ImmutableList.of(
                join.replaceChildren(ImmutableList.of(probe, hash.replaceChildren(ImmutableList.of(replicated)))),
                join.withDistributionType(DistributionType.REPLICATED))) {
            assertThat(prepare(session, fragment.withRoot(invalid))).isEqualTo(new Declined("Unsupported JoinNode at " + join.getId()));
        }
        for (var invalid : ImmutableList.of(
                join.replaceChildren(ImmutableList.of(probe, partitionedExchange(hash.getId(), LOCAL, remote, keys.reversed()))),
                join.replaceChildren(ImmutableList.of(probe, partitionedExchange(hash.getId(), LOCAL, remote, ImmutableList.of(buildItem)))),
                join.replaceChildren(ImmutableList.of(gathered, hash)))) {
            assertThat(prepare(session, fragment.withRoot(invalid))).isEqualTo(new Declined("Unsupported partitioned dynamic filter at " + join.getId()));
        }

        try (var executor = newSingleThreadScheduledExecutor()) {
            var state = new TaskStateMachine(new TaskId(new StageId("test_query", 0), 1, 0), executor);
            var task = v2TaskContext(executor, executor, session, state);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment), buffer);
            var input = plan.pipelines().getFirst();
            var builders = plan.pipelines().get(1);
            var readers = plan.pipelines().getLast();
            assertThat(plan.pipelines()).extracting(pipeline -> pipeline.getDriverInstances().orElseThrow()).containsExactly(4, 4, 4);
            assertThat(task.getLocalDynamicFiltersCollector().getRegisteredDynamicFilterIds()).isEmpty();
            runRemoteInput(task, input, new Page(
                    createIntsBlock(101, 101, 103, 101, 107, null, 103),
                    createIntsBlock(7, 7, 7, 13, 16, 13, null),
                    createLongsBlock(20, 21, 22, 23, 24, 25, 26)));
            // The remote readers stage the build, and each finalizer finishes its partition's filter shard and table
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEmpty();
            assertThat(run(task, builders)).hasSize(4);
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEqualTo(ImmutableMap.of(
                    warehouseId, Domain.multipleValues(INTEGER, ImmutableList.of(101L, 103L, 107L), true),
                    itemId, Domain.multipleValues(INTEGER, ImmutableList.of(7L, 13L, 16L), true)));

            // (103, 13) passes both domains but has no matching build row.
            runRemoteInput(task, readers, new Page(
                    createIntsBlock(101, 101, 103, 101, 107, null, 103, 103),
                    createIntsBlock(7, 7, 7, 13, 16, 13, null, 13),
                    createLongsBlock(10, 11, 12, 13, 14, 15, 16, 17)));
            assertThat(joinPairs(buffer)).containsExactlyInAnyOrder(
                    List.of(10L, 20L),
                    List.of(10L, 21L),
                    List.of(11L, 20L),
                    List.of(11L, 21L),
                    List.of(12L, 22L),
                    List.of(13L, 23L),
                    List.of(14L, 24L));
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    private static JoinNode mixedKeyJoin(Type firstType, Type secondType, Type thirdType)
    {
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var demo = new Symbol(firstType, "demo");
        var status = new Symbol(secondType, "status");
        var education = new Symbol(thirdType, "education");
        var buildDemo = new Symbol(firstType, "build_demo");
        var buildStatus = new Symbol(secondType, "build_status");
        var buildEducation = new Symbol(thirdType, "build_education");
        // Probe [1, 0, 3], build [2, 3, 0]. The filter map follows neither layout.
        var probe = new RemoteSourceNode(new PlanNodeId("probe"), new PlanFragmentId("probe"), ImmutableList.of(status, demo, FIRST, education), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var remote = new RemoteSourceNode(new PlanNodeId("build"), new PlanFragmentId("build"), ImmutableList.of(buildEducation, SECOND, buildDemo, buildStatus), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var hash = partitionedExchange(new PlanNodeId("hash"), LOCAL, remote, ImmutableList.of(buildDemo, buildStatus, buildEducation));
        return builder.join(
                INNER,
                probe,
                hash,
                ImmutableList.of(new EquiJoinClause(demo, buildDemo), new EquiJoinClause(status, buildStatus), new EquiJoinClause(education, buildEducation)),
                ImmutableList.of(FIRST),
                ImmutableList.of(SECOND),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of(new DynamicFilterId("status"), buildStatus, new DynamicFilterId("education"), buildEducation, new DynamicFilterId("demo"), buildDemo));
    }

    @Test
    void testMixedKeyJoinPreflight()
    {
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var join = mixedKeyJoin(INTEGER, createCharType(1), createCharType(20));
        var probe = (RemoteSourceNode) join.getLeft();
        var hash = (ExchangeNode) join.getRight();
        var remote = (RemoteSourceNode) getOnlyElement(hash.getSources());
        var criteria = join.getCriteria();
        var demo = criteria.getFirst();
        var status = criteria.get(1);
        var education = criteria.getLast();
        var distribution = join.getDistributionType();
        var filters = join.getDynamicFilters();
        var left = join.getLeftOutputSymbols();
        var right = join.getRightOutputSymbols();
        var fragment = fragment(join, FIXED_HASH_DISTRIBUTION, ImmutableList.of());
        assertThat(prepare(TEST_SESSION, fragment)).isInstanceOf(Prepared.class);

        var wrongHash = partitionedExchange(hash.getId(), LOCAL, remote, ImmutableList.of(demo.getRight(), education.getRight(), status.getRight()));
        var pair = ImmutableList.of(demo.getRight(), status.getRight());
        var shortHash = partitionedExchange(hash.getId(), LOCAL, remote, pair);
        var twoFilters = ImmutableMap.of(new DynamicFilterId("demo"), demo.getRight(), new DynamicFilterId("status"), status.getRight());
        var duplicate = ImmutableMap.of(new DynamicFilterId("demo"), demo.getRight(), new DynamicFilterId("status"), status.getRight(), new DynamicFilterId("extra"), status.getRight());
        var mismatch = ImmutableList.of(demo, new EquiJoinClause(education.getLeft(), status.getRight()), new EquiJoinClause(status.getLeft(), education.getRight()));
        var gather = gatheringExchange(hash.getId(), LOCAL, remote);
        var replicated = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), remote.getOutputSymbols(), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var gathered = new RemoteSourceNode(probe.getId(), probe.getSourceFragmentIds(), probe.getOutputSymbols(), Optional.empty(), GATHER, RetryPolicy.NONE);
        var nested = builder.join(INNER, probe, builder.values(SYMBOL), new EquiJoinClause(FIRST, SYMBOL));
        var scan = builder.tableScan(probe.getOutputSymbols(), false);
        var residual = comparison(LESS_THAN, FIRST.toSymbolReference(), SECOND.toSymbolReference());
        for (var valid : ImmutableList.of(
                join.replaceChildren(ImmutableList.of(probe, gather)),
                builder.join(INNER, probe, hash, criteria, left, right, Optional.of(residual), distribution, filters),
                builder.join(INNER, probe, hash, criteria, left, right, Optional.empty(), distribution, twoFilters),
                builder.join(INNER, probe, shortHash, criteria.subList(0, 2), left, right, Optional.empty(), distribution, twoFilters),
                mixedKeyJoin(INTEGER, INTEGER, INTEGER),
                mixedKeyJoin(BIGINT, createCharType(1), createCharType(20)),
                mixedKeyJoin(INTEGER, createCharType(20), createCharType(1)),
                mixedKeyJoin(INTEGER, createCharType(1), createCharType(19)),
                mixedKeyJoin(INTEGER, createCharType(1), VARCHAR),
                mixedKeyJoin(DATE, createCharType(10), createVarcharType(20)),
                mixedKeyJoin(DOUBLE, createCharType(1), createCharType(20)),
                mixedKeyJoin(INTEGER, createDecimalType(10, 2), createCharType(20)),
                mixedKeyJoin(INTEGER, BOOLEAN, createCharType(20)),
                join.withoutDynamicFilters())) {
            assertThat(prepare(TEST_SESSION, fragment.withRoot(valid))).isInstanceOf(Prepared.class);
        }
        for (var invalid : ImmutableList.of(
                join.replaceChildren(ImmutableList.of(probe, wrongHash)),
                join.replaceChildren(ImmutableList.of(probe, shortHash)),
                join.replaceChildren(ImmutableList.of(gathered, hash)),
                join.replaceChildren(ImmutableList.of(scan, hash)))) {
            assertThat(prepare(TEST_SESSION, fragment.withRoot(invalid))).isEqualTo(new Declined("Unsupported partitioned dynamic filter at " + invalid.getId()));
        }
        for (var invalid : ImmutableList.of(
                join.withDistributionType(DistributionType.REPLICATED),
                join.replaceChildren(ImmutableList.of(probe, hash.replaceChildren(ImmutableList.of(replicated)))),
                builder.join(LEFT, probe, hash, criteria, left, right, Optional.empty(), distribution, filters),
                builder.join(INNER, probe, hash, criteria, left, right, Optional.empty(), distribution, duplicate),
                builder.join(INNER, probe, hash, mismatch, left, right, Optional.empty(), distribution, filters),
                mixedKeyJoin(INTEGER, new ArrayType(BIGINT), createCharType(20)))) {
            assertThat(prepare(TEST_SESSION, fragment.withRoot(invalid))).isEqualTo(new Declined("Unsupported JoinNode at " + invalid.getId()));
        }
        // A scan-free nested join probe is accepted when its inner join is supported; a scan inside the probe declines.
        assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(nested, hash))))).isInstanceOf(Prepared.class);
        var scannedNested = nested.replaceChildren(ImmutableList.of(scan, nested.getRight()));
        assertThat(prepare(TEST_SESSION, fragment(join.replaceChildren(ImmutableList.of(scannedNested, hash)), FIXED_HASH_DISTRIBUTION, ImmutableList.of(scan.getId()))))
                .isEqualTo(new Declined("Unsupported partitioned dynamic filter at " + join.getId()));

        // The third filter must remain external even when another scan is visited first.
        var consumer = new FilterNode(new PlanNodeId("consumer"), scan, marker(new DynamicFilterId("education"), education.getLeft()));
        var project = new ProjectNode(new PlanNodeId("project"), consumer, Assignments.of(FIRST, FIRST.toSymbolReference(), SECOND, new Constant(BIGINT, 0L)));
        var siblings = ImmutableList.<PlanNode>of(join, project);
        for (var sources : ImmutableList.of(siblings, siblings.reversed())) {
            var union = hashUnion(new PlanNodeId("union"), sources, left, join.getOutputSymbols());
            assertThat(prepare(TEST_SESSION, fragment(union, FIXED_HASH_DISTRIBUTION, ImmutableList.of(scan.getId())))).isEqualTo(new Declined("Unsupported local dynamic filter"));
        }
    }

    @Test
    void testMixedKeyJoinChannelsAndDomains()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var status = createCharType(1);
        var education = createCharType(20);
        var join = mixedKeyJoin(INTEGER, status, education);
        var fragment = fragment(join, FIXED_HASH_DISTRIBUTION, ImmutableList.of());
        try (var executor = newSingleThreadScheduledExecutor()) {
            var state = new TaskStateMachine(new TaskId(new StageId("test_query", 0), 1, 0), executor);
            var task = v2TaskContext(executor, executor, session, state);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment), buffer);
            var input = plan.pipelines().getFirst();
            var builders = plan.pipelines().get(1);
            var readers = plan.pipelines().getLast();
            assertThat(plan.pipelines()).extracting(pipeline -> pipeline.getDriverInstances().orElseThrow()).containsExactly(4, 4, 4);
            assertThat(task.getLocalDynamicFiltersCollector().getRegisteredDynamicFilterIds()).isEmpty();
            var build = new Page(
                    createCharsBlock(education, Arrays.asList("Advanced Degree", "Advanced Degree", "Advanced Degree II", "Advanced Degree", "Advanced Degree", "Advanced Degree", "2 yr Degree", "College", "College", null)),
                    createLongsBlock(20, 21, 22, 23, 24, 25, 26, 27, 28, 29),
                    createIntsBlock(101, 101, 101, 101, 103, 205, 109, null, 113, 127),
                    createCharsBlock(status, Arrays.asList("M", "M", "M", "S", "M", "M", "W", "S", null, "W")));
            runRemoteInput(task, input, build);
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEmpty();
            assertThat(run(task, builders)).hasSize(4);
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEqualTo(ImmutableMap.of(
                    new DynamicFilterId("demo"), Domain.multipleValues(INTEGER, ImmutableList.of(101L, 103L, 109L, 113L, 127L, 205L), true),
                    new DynamicFilterId("status"), Domain.multipleValues(status, ImmutableList.of(utf8Slice("M"), utf8Slice("S"), utf8Slice("W")), true),
                    new DynamicFilterId("education"), Domain.multipleValues(education, ImmutableList.of(utf8Slice("Advanced Degree"), utf8Slice("Advanced Degree II"), utf8Slice("College"), utf8Slice("2 yr Degree")), true)));

            // Row 30 passes all three domains but the triple is absent. Rows 17-19
            // each have the same null key as a build row and cannot match either.
            runRemoteInput(
                    task,
                    readers,
                    new Page(build.getBlock(3), build.getBlock(2), createLongsBlock(10, 11, 12, 13, 14, 15, 16, 17, 18, 19), build.getBlock(0)),
                    new Page(createCharsBlock(status, List.of("S")), createIntsBlock(101), createLongsBlock(30), createCharsBlock(education, List.of("Advanced Degree II"))));
            assertThat(joinPairs(buffer)).containsExactlyInAnyOrder(
                    List.of(10L, 20L),
                    List.of(10L, 21L),
                    List.of(11L, 20L),
                    List.of(11L, 21L),
                    List.of(12L, 22L),
                    List.of(13L, 23L),
                    List.of(14L, 24L),
                    List.of(15L, 25L),
                    List.of(16L, 26L));
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    private static JoinNode nestedProbeJoin(Type keyType)
    {
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var part = new Symbol(keyType, "part");
        var supplier = new Symbol(keyType, "supplier");
        var vendor = new Symbol(keyType, "vendor");
        var buildPart = new Symbol(keyType, "build_part");
        var buildSupplier = new Symbol(keyType, "build_supplier");
        var cost = new Symbol(BIGINT, "cost");
        var lines = new RemoteSourceNode(new PlanNodeId("lines"), new PlanFragmentId("6"), ImmutableList.of(part, FIRST, supplier), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var suppliers = new RemoteSourceNode(new PlanNodeId("suppliers"), new PlanFragmentId("9"), ImmutableList.of(vendor, SECOND), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var parts = new RemoteSourceNode(new PlanNodeId("parts"), new PlanFragmentId("10"), ImmutableList.of(buildPart, buildSupplier, cost), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var distribution = Optional.of(DistributionType.PARTITIONED);
        var probe = builder.join(
                INNER,
                lines,
                gatheringExchange(new PlanNodeId("supplier_gather"), LOCAL, suppliers),
                ImmutableList.of(new EquiJoinClause(supplier, vendor)),
                ImmutableList.of(FIRST, supplier, part),
                ImmutableList.of(SECOND),
                Optional.empty(),
                distribution,
                ImmutableMap.of(new DynamicFilterId("supplier"), vendor));
        // The first join reorders the probe. Lookup uses [1, 2] against [1, 0].
        return builder.join(
                INNER,
                probe,
                gatheringExchange(new PlanNodeId("part_gather"), LOCAL, parts),
                ImmutableList.of(new EquiJoinClause(supplier, buildSupplier), new EquiJoinClause(part, buildPart)),
                ImmutableList.of(FIRST, SECOND),
                ImmutableList.of(cost),
                Optional.empty(),
                distribution,
                ImmutableMap.of(new DynamicFilterId("part"), buildPart, new DynamicFilterId("part_supplier"), buildSupplier));
    }

    @Test
    void testNestedProbeChannelsAndDomains()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var join = nestedProbeJoin(BIGINT);
        var probe = (JoinNode) join.getLeft();
        try (var executor = newSingleThreadScheduledExecutor()) {
            var state = new TaskStateMachine(new TaskId(new StageId("test_query", 0), 1, 0), executor);
            var task = v2TaskContext(executor, executor, session, state);
            var buffer = outputBuffer(task);
            var fragment = fragment(join, FIXED_HASH_DISTRIBUTION, ImmutableList.of());
            var pipelines = createTestingV2Planner().bind(task, prepared(task, fragment), buffer).pipelines();
            var readers = pipelines.getLast();
            assertThat(pipelines).extracting(pipeline -> pipeline.getDriverInstances().orElseThrow()).containsExactly(4, 1, 4, 1, 4);
            assertThat(pipelines.get(1).sink().planNodeId()).isEqualTo(probe.getId());
            assertThat(pipelines.get(3).sink().planNodeId()).isEqualTo(join.getId());
            assertThat(readers.operators()).extracting(OperatorFactory::planNodeId).containsExactly(probe.getId(), join.getId());
            assertThat(task.getLocalDynamicFiltersCollector().getRegisteredDynamicFilterIds()).isEmpty();

            // Complete the inner build first. Only its domain can be published.
            runRemoteInput(task, pipelines.getFirst(), new Page(createLongsBlock(7L, 7L, 11L, 13L, null, 17L), createLongsBlock(71, 72, 111, 131, 999, 171)));
            assertThat(run(task, pipelines.get(1))).containsExactly(6);
            var suppliers = Domain.multipleValues(BIGINT, ImmutableList.of(7L, 11L, 13L, 17L), true);
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEqualTo(ImmutableMap.of(new DynamicFilterId("supplier"), suppliers));
            runRemoteInput(task, pipelines.get(2), new Page(
                    createLongsBlock(101L, 101L, 103L, 101L, 107L, 109L, null),
                    createLongsBlock(7L, 7L, 7L, 11L, 19L, null, 13L),
                    createLongsBlock(301, 302, 303, 304, 305, 306, 307)));
            assertThat(run(task, pipelines.get(3))).containsExactly(7);
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEqualTo(ImmutableMap.of(
                    new DynamicFilterId("supplier"), suppliers,
                    new DynamicFilterId("part_supplier"), Domain.multipleValues(BIGINT, ImmutableList.of(7L, 11L, 13L, 19L), true),
                    new DynamicFilterId("part"), Domain.multipleValues(BIGINT, ImmutableList.of(101L, 103L, 107L, 109L), true)));

            // Using order instead of part still returns seven rows but changes the costs.
            runRemoteInput(task, readers, new Page(
                    createLongsBlock(101L, 103L, 101L, 103L, 107L, null, 101L, 107L),
                    createLongsBlock(103, 101, 103, 101, 105, 106, 107, 108),
                    createLongsBlock(7L, 7L, 11L, 11L, 13L, 13L, null, 19L)));
            var page = getOnlyElement(pages(buffer));
            assertThat(page.getChannelCount()).isEqualTo(3);
            var rows = range(0, page.getPositionCount()).mapToObj(position -> List.of(
                    BIGINT.getLong(page.getBlock(0), position),
                    BIGINT.getLong(page.getBlock(1), position),
                    BIGINT.getLong(page.getBlock(2), position)));
            assertThat(rows).containsExactlyInAnyOrder(
                    List.of(103L, 71L, 301L),
                    List.of(103L, 71L, 302L),
                    List.of(103L, 72L, 301L),
                    List.of(103L, 72L, 302L),
                    List.of(101L, 71L, 303L),
                    List.of(101L, 72L, 303L),
                    List.of(103L, 111L, 304L));
            assertThat(pipelines).allMatch(PipelinePlan::isNoMoreDrivers);
            assertClosed(task, buffer, pipelines);
        }
    }

    @Test
    void testNestedProbePreflight()
    {
        var join = nestedProbeJoin(BIGINT);
        var probe = (JoinNode) join.getLeft();
        var lines = (RemoteSourceNode) probe.getLeft();
        var suppliers = (ExchangeNode) probe.getRight();
        var parts = (ExchangeNode) join.getRight();
        var remote = (RemoteSourceNode) getOnlyElement(parts.getSources());
        var replicated = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), remote.getOutputSymbols(), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var shared = new RemoteSourceNode(remote.getId(), lines.getSourceFragmentIds(), remote.getOutputSymbols(), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var residual = comparison(LESS_THAN, FIRST.toSymbolReference(), SECOND.toSymbolReference());
        var filtered = builder.join(probe.getId(), INNER, lines, suppliers, probe.getCriteria(), probe.getLeftOutputSymbols(), probe.getRightOutputSymbols(), Optional.of(residual), probe.getDistributionType(), probe.getDynamicFilters());
        var fromBuild = ImmutableList.of(join.getCriteria().getFirst(), new EquiJoinClause(SECOND, join.getCriteria().getLast().getRight()));
        var swapped = builder.join(join.getId(), INNER, probe, parts, join.getCriteria().reversed(), join.getLeftOutputSymbols(), join.getRightOutputSymbols(), Optional.empty(), join.getDistributionType(), join.getDynamicFilters());
        var parallel = partitionedExchange(suppliers.getId(), LOCAL, getOnlyElement(suppliers.getSources()), ImmutableList.of(getOnlyElement(probe.getCriteria()).getRight()));
        for (var valid : ImmutableList.of(
                nestedProbeJoin(INTEGER),
                swapped,
                builder.join(join.getId(), INNER, probe, parts, fromBuild, join.getLeftOutputSymbols(), join.getRightOutputSymbols(), Optional.empty(), join.getDistributionType(), join.getDynamicFilters()),
                join.replaceChildren(ImmutableList.of(probe, parts.replaceChildren(ImmutableList.of(shared)))),
                join.replaceChildren(ImmutableList.of(probe.replaceChildren(ImmutableList.of(lines, parallel)), parts)),
                join.replaceChildren(ImmutableList.of(probe.withoutDynamicFilters(), parts)),
                join.replaceChildren(ImmutableList.of(filtered, parts)),
                join.withoutDynamicFilters())) {
            assertThat(prepare(TEST_SESSION, fragment(valid, FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                    .isInstanceOf(Prepared.class);
        }
        for (var invalid : ImmutableList.of(
                join.withDistributionType(DistributionType.REPLICATED),
                join.replaceChildren(ImmutableList.of(probe, parts.replaceChildren(ImmutableList.of(replicated)))))) {
            assertThat(prepare(TEST_SESSION, fragment(invalid, FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                    .isEqualTo(new Declined("Unsupported JoinNode at " + invalid.getId()));
        }
        assertThat(prepare(TEST_SESSION, fragment(join.replaceChildren(ImmutableList.of(probe, roundRobinExchange(parts.getId(), LOCAL, remote))), FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                .isEqualTo(new Declined("Unsupported partitioned dynamic filter at " + join.getId()));
        // A replicated build with its own filter on the nested probe, which scans nothing, publishes
        // that filter only to other stages; spill declines the outer join.
        var supplierRemote = (RemoteSourceNode) getOnlyElement(suppliers.getSources());
        var replicatedSuppliers = suppliers.replaceChildren(ImmutableList.of(new RemoteSourceNode(
                supplierRemote.getId(),
                supplierRemote.getSourceFragmentIds(),
                supplierRemote.getOutputSymbols(),
                Optional.empty(),
                REPLICATE,
                RetryPolicy.NONE)));
        assertThat(prepare(TEST_SESSION, fragment(join.replaceChildren(ImmutableList.of(probe.withDistributionType(DistributionType.REPLICATED).replaceChildren(ImmutableList.of(lines, replicatedSuppliers)), parts)), FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                .isInstanceOf(Prepared.class);
        // A nested join probe containing a TableScanNode declines at the outer join.
        var scan = builder.tableScan(lines.getOutputSymbols(), false);
        var scannedProbe = ((JoinNode) probe.replaceChildren(ImmutableList.of(scan, suppliers))).withoutDynamicFilters();
        assertThat(prepare(TEST_SESSION, fragment(join.replaceChildren(ImmutableList.of(scannedProbe, parts)), FIXED_HASH_DISTRIBUTION, ImmutableList.of(scan.getId()))))
                .isEqualTo(new Declined("Unsupported partitioned dynamic filter at " + join.getId()));

        var duplicate = new DynamicFilterId("part");
        var repeated = builder.join(probe.getId(), INNER, lines, suppliers, probe.getCriteria(), probe.getLeftOutputSymbols(), probe.getRightOutputSymbols(), Optional.empty(), probe.getDistributionType(), ImmutableMap.of(duplicate, getOnlyElement(probe.getCriteria()).getRight()));
        assertThat(prepare(TEST_SESSION, fragment(join.replaceChildren(ImmutableList.of(repeated, parts)), FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                .isEqualTo(new Declined("Duplicate dynamic filter " + duplicate));
    }

    private static PlanFragment compositeScanJoin(Session session)
    {
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var inputs = ImmutableList.of(SYMBOL, FIRST);
        var scan = builder.tableScan(table -> table
                .setTableHandle(TEST_TABLE_HANDLE)
                .setNodeId(TABLE_SCAN_NODE_ID)
                .setSymbols(inputs)
                .setAssignmentsForSymbols(inputs)
                .setUseConnectorNodePartitioning(Optional.of(true)));
        var supplierId = new DynamicFilterId("supplier");
        var probe = new FilterNode(new PlanNodeId("probe"), scan, and(marker(DYNAMIC_FILTER_SOURCE_ID, SYMBOL), marker(supplierId, FIRST)));
        var name = new Symbol(createVarcharType(25), "name");
        var supplier = new Symbol(BIGINT, "supplier");
        var remote = new RemoteSourceNode(new PlanNodeId("remote"), new PlanFragmentId("child"), ImmutableList.of(SECOND, name, supplier), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var build = partitionedExchange(new PlanNodeId("hash"), LOCAL, remote, ImmutableList.of(SECOND, supplier));
        // Neither build key is projected. The filter map reverses the criteria order.
        var join = builder.join(
                INNER,
                probe,
                build,
                ImmutableList.of(new EquiJoinClause(SYMBOL, SECOND), new EquiJoinClause(FIRST, supplier)),
                inputs,
                ImmutableList.of(name),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of(supplierId, supplier, DYNAMIC_FILTER_SOURCE_ID, SECOND));
        var fixed = new PartitioningHandle(Optional.of(TEST_CATALOG_HANDLE), Optional.of(new TpchTransactionHandle()), new TpchPartitioningHandle("orders", 15000));
        return fragment(join, fixed, ImmutableList.of(TABLE_SCAN_NODE_ID));
    }

    @Test
    void testCompositeScanJoinPreflight()
    {
        var fragment = compositeScanJoin(TEST_SESSION);
        var join = (JoinNode) fragment.getRoot();
        var filter = (FilterNode) join.getLeft();
        var scan = (TableScanNode) filter.getSource();
        var build = (ExchangeNode) join.getRight();
        var remote = (RemoteSourceNode) getOnlyElement(build.getSources());
        var supplier = join.getCriteria().getLast().getRight();
        var supplierId = new DynamicFilterId("supplier");
        var order = marker(DYNAMIC_FILTER_SOURCE_ID, SYMBOL);
        var other = marker(supplierId, FIRST);
        var reversed = new FilterNode(filter.getId(), scan, and(other, order));
        assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(reversed, build))))).isInstanceOf(Prepared.class);

        var unsupported = new Declined("Unsupported JoinNode at " + join.getId());
        var declined = new Declined("Unsupported partitioned dynamic filter build at " + join.getId());
        var consumer = new Declined("Unsupported partitioned dynamic filter consumer at " + join.getId());
        var metadata = PLANNER_CONTEXT.getMetadata();
        var coercion = getCharVarcharCoercion(TEST_SESSION);
        // Past the direct key filters, the colocated rule takes the join. Its scan consumes each
        // filter of the join once, with any comparison, beside static conjuncts and other filters.
        for (var predicate : ImmutableList.of(
                order,
                other,
                and(order, order),
                and(order, other, other),
                and(order, marker(new DynamicFilterId("wrong"), FIRST)))) {
            var probe = new FilterNode(filter.getId(), scan, predicate);
            assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(probe, build))))).isEqualTo(consumer);
        }
        for (var predicate : ImmutableList.of(
                and(order, other, marker(new DynamicFilterId("extra"), SYMBOL)),
                and(order, other, new IsNull(FIRST.toSymbolReference())),
                and(order, createDynamicFilterExpression(metadata, coercion, supplierId, BIGINT, new Cast(FIRST.toSymbolReference(), BIGINT))),
                and(order, createDynamicFilterExpression(metadata, coercion, supplierId, BIGINT, FIRST.toSymbolReference(), LESS_THAN)),
                and(order, createDynamicFilterExpression(metadata, coercion, supplierId, BIGINT, FIRST.toSymbolReference(), EQUAL, true)))) {
            var probe = new FilterNode(filter.getId(), scan, predicate);
            assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(probe, build))))).isInstanceOf(Prepared.class);
        }
        var cycle = new RemoteSourceNode(remote.getId(), fragment.getId(), remote.getOutputSymbols(), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var broadcast = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), remote.getOutputSymbols(), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var reordered = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), remote.getOutputSymbols().reversed(), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        // A gathered build, or one whose remote source lists the columns in another order, makes the join a colocated one
        for (var candidate : ImmutableList.of(gatheringExchange(build.getId(), LOCAL, remote), build.replaceChildren(ImmutableList.of(reordered)))) {
            assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(filter, candidate))))).isInstanceOf(Prepared.class);
        }
        for (var candidate : ImmutableList.of(
                partitionedExchange(build.getId(), LOCAL, remote, ImmutableList.of(supplier, SECOND)),
                partitionedExchange(build.getId(), LOCAL, remote, ImmutableList.of(SECOND)),
                build.replaceChildren(ImmutableList.of(cycle)))) {
            assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(filter, candidate))))).isEqualTo(declined);
        }
        assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(filter, build.replaceChildren(ImmutableList.of(broadcast))))))).isEqualTo(unsupported);
        var unpartitioned = filter.replaceChildren(ImmutableList.of(scan.withUseConnectorNodePartitioning(false)));
        assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(unpartitioned, build)))))
                .isEqualTo(new Declined("Unsupported partitioned dynamic filter probe at " + join.getId()));
        assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(scan, build))))).isEqualTo(consumer);
        var projected = new ProjectNode(new PlanNodeId("project"), filter, Assignments.identity(filter.getOutputSymbols()));
        assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(projected, build))))).isInstanceOf(Prepared.class);
        assertThat(prepare(TEST_SESSION, fragment.withRoot(join.withDistributionType(DistributionType.REPLICATED)))).isEqualTo(unsupported);
        assertThat(prepare(TEST_SESSION, fragment(join, SINGLE_DISTRIBUTION, fragment.getPartitionedSources())))
                .isEqualTo(new Declined("Unsupported partitioned dynamic filter at " + join.getId()));

        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var residual = comparison(LESS_THAN, SYMBOL.toSymbolReference(), supplier.toSymbolReference());
        var filtered = builder.join(join.getId(), INNER, filter, build, join.getCriteria(), join.getLeftOutputSymbols(), join.getRightOutputSymbols(), Optional.of(residual), join.getDistributionType(), join.getDynamicFilters());
        assertThat(prepare(TEST_SESSION, fragment.withRoot(filtered))).isEqualTo(unsupported);

        // A correctly hashed third key leaves the direct scan route for the colocated rule
        var part = new Symbol(BIGINT, "part");
        var partKey = new Symbol(BIGINT, "part_key");
        var partId = new DynamicFilterId("part");
        var inputs = ImmutableList.of(SYMBOL, FIRST, part);
        var widerScan = builder.tableScan(table -> table.setNodeId(scan.getId()).setSymbols(inputs).setAssignmentsForSymbols(inputs).setUseConnectorNodePartitioning(Optional.of(true)));
        var widerFilter = new FilterNode(filter.getId(), widerScan, and(order, other, marker(partId, part)));
        var outputs = ImmutableList.<Symbol>builder().addAll(remote.getOutputSymbols()).add(partKey).build();
        var widerRemote = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), outputs, Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var widerBuild = partitionedExchange(build.getId(), LOCAL, widerRemote, ImmutableList.of(SECOND, supplier, partKey));
        var threeKeys = builder.join(
                join.getId(),
                INNER,
                widerFilter,
                widerBuild,
                ImmutableList.<EquiJoinClause>builder().addAll(join.getCriteria()).add(new EquiJoinClause(part, partKey)).build(),
                join.getLeftOutputSymbols(),
                join.getRightOutputSymbols(),
                Optional.empty(),
                join.getDistributionType(),
                ImmutableMap.<DynamicFilterId, Symbol>builder().putAll(join.getDynamicFilters()).put(partId, partKey).buildOrThrow());
        assertThat(prepare(TEST_SESSION, fragment.withRoot(threeKeys))).isInstanceOf(Prepared.class);
    }

    @Test
    void testCompositeScanJoinDomains()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var fragment = compositeScanJoin(session);
        var orders = Domain.multipleValues(BIGINT, List.of(7L, 13L, 16L));
        var suppliers = Domain.multipleValues(BIGINT, List.of(101L, 103L, 107L));
        var domains = ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, orders, new DynamicFilterId("supplier"), suppliers);
        var opens = new AtomicInteger();
        var planner = pageSourcePlanner((columns, dynamicFilter, memory) -> {
            opens.incrementAndGet();
            assertThat(dynamicFilter.isComplete()).isTrue();
            assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(columns.get(0), orders, columns.get(1), suppliers)));
            // (13, 103) passes both domains but must fail the composite lookup.
            return new FixedPageSource(ImmutableList.of(new Page(createLongsBlock(7, 13, 16), createLongsBlock(101, 103, 107))), memory);
        });
        try (var executor = newSingleThreadScheduledExecutor();
                var scheduler = FairScheduler.newInstance(1)) {
            var state = new TaskStateMachine(new TaskId(new StageId("test_query", 0), 1, 0), executor);
            var task = v2TaskContext(executor, executor, session, state);
            var buffer = outputBuffer(task);
            var prepared = prepared(task, fragment);
            assertThat(task.getLocalDynamicFiltersCollector().getRegisteredDynamicFilterIds()).isEmpty();
            var plan = planner.bind(task, prepared, buffer);
            assertThat(task.getLocalDynamicFiltersCollector().getRegisteredDynamicFilterIds()).isEqualTo(domains.keySet());
            assertThat(plan.pipelines()).hasSize(3);
            var build = plan.pipelines().get(1);
            var probe = plan.pipelines().getLast();
            var reader = submitScan(scheduler, task, probe);
            reader.assertBlocked(BlockedReason.OPERATOR);
            assertThat(opens).hasValue(0);
            runRemoteInput(task, plan.pipelines().getFirst(), new Page(
                    createLongsBlock(7, 7, 7, 13, 16),
                    createStringsBlock("alpha", "beta", "gamma", "delta", "omega"),
                    createLongsBlock(101, 101, 103, 101, 107)));
            assertThat(run(task, build)).hasSize(4);
            reader.awaitSuccess();
            assertThat(opens).hasValue(1);
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEqualTo(domains);
            var result = getOnlyElement(pages(buffer));
            assertThat(result.getPositionCount()).isEqualTo(3);
            assertThat(range(0, result.getPositionCount()).mapToObj(position -> VARCHAR.getSlice(result.getBlock(2), position).toStringUtf8()))
                    .containsExactlyInAnyOrder("alpha", "beta", "omega");
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    @Test
    void testCompositeJoinPreflight()
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var firstKey = new Symbol(BIGINT, "build_first");
        var secondKey = new Symbol(BIGINT, "build_second");
        var extra = new Symbol(BIGINT, "extra");
        var fourth = new Symbol(BIGINT, "fourth");
        var fourthKey = new Symbol(BIGINT, "build_fourth");
        var probeInteger = new Symbol(INTEGER, "probe_integer");
        var buildInteger = new Symbol(INTEGER, "build_integer");
        var probe = new RemoteSourceNode(new PlanNodeId("probe"), new PlanFragmentId("probe"), ImmutableList.of(SYMBOL, FIRST, SECOND, fourth, probeInteger), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var remote = new RemoteSourceNode(new PlanNodeId("build"), new PlanFragmentId("build"), ImmutableList.of(firstKey, secondKey, extra, fourthKey, buildInteger), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var build = gatheringExchange(new PlanNodeId("gather"), LOCAL, remote);
        var firstId = new DynamicFilterId("first");
        var secondId = new DynamicFilterId("second");
        var filters = ImmutableMap.of(firstId, firstKey, secondId, secondKey);
        var first = new EquiJoinClause(FIRST, firstKey);
        var criteria = ImmutableList.of(first, new EquiJoinClause(SECOND, secondKey));
        var outputs = ImmutableList.of(SYMBOL);
        var distribution = Optional.of(DistributionType.PARTITIONED);
        var join = builder.join(INNER, probe, build, criteria, outputs, ImmutableList.of(), Optional.empty(), distribution, filters);
        assertThat(prepare(session, fragment(join))).isInstanceOf(Prepared.class);
        var parallel = partitionedExchange(build.getId(), LOCAL, remote, ImmutableList.of(firstKey, secondKey));
        var replicated = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), remote.getOutputSymbols(), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var nestedKey = new Symbol(BIGINT, "nested");
        var nested = builder.join(INNER, probe, builder.values(nestedKey), new EquiJoinClause(SYMBOL, nestedKey));
        var residual = comparison(LESS_THAN, FIRST.toSymbolReference(), secondKey.toSymbolReference());
        var fourKeys = ImmutableList.of(first, criteria.getLast(), new EquiJoinClause(SYMBOL, extra), new EquiJoinClause(fourth, fourthKey));
        var fourFilters = ImmutableMap.of(firstId, firstKey, secondId, secondKey, new DynamicFilterId("third"), extra, new DynamicFilterId("fourth"), fourthKey);
        var unsupported = ImmutableList.<PlanNode>builder()
                .add(join.withDistributionType(DistributionType.REPLICATED))
                .add(join.replaceChildren(ImmutableList.of(probe, build.replaceChildren(ImmutableList.of(replicated)))))
                .add(builder.join(LEFT, probe, build, criteria, outputs, ImmutableList.of(), Optional.empty(), distribution, filters));
        for (var wrong : ImmutableList.of(
                ImmutableMap.of(firstId, firstKey, secondId, extra),
                ImmutableMap.of(firstId, firstKey, secondId, firstKey),
                ImmutableMap.of(firstId, firstKey, secondId, secondKey, new DynamicFilterId("third"), firstKey))) {
            unsupported.add(builder.join(INNER, probe, build, criteria, outputs, ImmutableList.of(), Optional.empty(), distribution, wrong));
        }
        for (var clause : ImmutableList.of(
                new EquiJoinClause(FIRST, secondKey),
                new EquiJoinClause(SECOND, firstKey),
                new EquiJoinClause(probeInteger, secondKey),
                new EquiJoinClause(SECOND, buildInteger))) {
            var wrong = ImmutableMap.of(firstId, firstKey, secondId, clause.getRight());
            unsupported.add(builder.join(INNER, probe, build, ImmutableList.of(first, clause), outputs, ImmutableList.of(), Optional.empty(), distribution, wrong));
        }
        for (PlanNode node : unsupported.build()) {
            assertThat(prepare(session, fragment(node))).isEqualTo(new Declined("Unsupported JoinNode at " + node.getId()));
        }
        assertThat(prepare(session, fragment(join.withoutDynamicFilters()))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(builder.join(INNER, probe, build, fourKeys, outputs, ImmutableList.of(), Optional.empty(), distribution, fourFilters))))
                .isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(builder.join(INNER, probe, build, criteria, outputs, ImmutableList.of(), Optional.empty(), distribution, ImmutableMap.of(firstId, firstKey)))))
                .isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(join.replaceChildren(ImmutableList.of(probe, parallel))))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(builder.join(INNER, probe, build, criteria, outputs, ImmutableList.of(), Optional.of(residual), distribution, filters))))
                .isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(builder.join(INNER, probe, build, ImmutableList.of(first, new EquiJoinClause(probeInteger, buildInteger)), outputs, ImmutableList.of(), Optional.empty(), distribution, ImmutableMap.of(firstId, firstKey, secondId, buildInteger)))))
                .isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(join.replaceChildren(ImmutableList.of(nested, build))))).isInstanceOf(Prepared.class);
        var nestedScan = builder.tableScan(probe.getOutputSymbols(), false);
        var scannedNested = nested.replaceChildren(ImmutableList.of(nestedScan, nested.getRight()));
        assertThat(prepare(session, fragment(join.replaceChildren(ImmutableList.of(scannedNested, build)), FIXED_HASH_DISTRIBUTION, ImmutableList.of(nestedScan.getId()))))
                .isEqualTo(new Declined("Unsupported partitioned dynamic filter at " + join.getId()));

        // The second ID must be reserved and checked across the whole fragment.
        var marker = createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), secondId, BIGINT, SYMBOL.toSymbolReference());
        var consumer = new FilterNode(new PlanNodeId("consumer"), PLAN_FRAGMENT.getRoot(), marker);
        var other = new RemoteSourceNode(new PlanNodeId("other"), new PlanFragmentId("other"), outputs, Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var duplicate = builder.join(INNER, other, builder.values(extra), ImmutableList.of(new EquiJoinClause(SYMBOL, extra)), outputs, ImmutableList.of(), Optional.empty(), ImmutableMap.of(secondId, extra));
        for (boolean reverse : ImmutableList.of(false, true)) {
            var siblings = ImmutableList.<PlanNode>of(join, consumer);
            var union = hashUnion(new PlanNodeId("union"), reverse ? siblings.reversed() : siblings, outputs, outputs);
            assertThat(prepare(session, PLAN_FRAGMENT.withRoot(union))).isEqualTo(new Declined("Unsupported local dynamic filter"));
            var producers = ImmutableList.<PlanNode>of(join, duplicate);
            assertThat(prepare(session, fragment(union.replaceChildren(reverse ? producers.reversed() : producers))))
                    .isEqualTo(new Declined("Duplicate dynamic filter " + secondId));
        }
    }

    @Test
    void testMultiKeyScalarAndResidualJoinPreflightAndExecution()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var zipType = createCharType(10);
        var shortZip = createCharType(5);
        var countryType = createVarcharType(20);
        var probeAddr = new Symbol(INTEGER, "probe_addr");
        var probeZip = new Symbol(zipType, "probe_zip");
        var probeCountry = new Symbol(countryType, "probe_country");
        var probeId = new Symbol(BIGINT, "probe_id");
        var probeShortZip = new Symbol(shortZip, "probe_short_zip");
        var probeDouble = new Symbol(DOUBLE, "probe_double");
        var buildAddr = new Symbol(INTEGER, "build_addr");
        var buildZip = new Symbol(zipType, "build_zip");
        var buildCountry = new Symbol(countryType, "build_country");
        var buildId = new Symbol(BIGINT, "build_id");
        var buildDouble = new Symbol(DOUBLE, "build_double");
        var probe = new RemoteSourceNode(
                new PlanNodeId("probe"),
                new PlanFragmentId("probe_stage"),
                ImmutableList.of(probeId, probeAddr, probeZip, probeCountry, probeShortZip, probeDouble),
                Optional.empty(),
                REPARTITION,
                RetryPolicy.NONE);
        var remoteBuild = new RemoteSourceNode(
                new PlanNodeId("build"),
                new PlanFragmentId("build_stage"),
                ImmutableList.of(buildCountry, buildId, buildZip, buildAddr, buildDouble),
                Optional.empty(),
                REPARTITION,
                RetryPolicy.NONE);
        var hashBuild = partitionedExchange(new PlanNodeId("build_hash"), LOCAL, remoteBuild, ImmutableList.of(buildAddr, buildZip));
        var wrongOrderBuild = partitionedExchange(new PlanNodeId("wrong_order"), LOCAL, remoteBuild, ImmutableList.of(buildZip, buildAddr));
        var gatherBuild = gatheringExchange(new PlanNodeId("build_gather"), LOCAL, remoteBuild);
        var addrFilterId = new DynamicFilterId("addr_df");
        var zipFilterId = new DynamicFilterId("zip_df");
        var filters = ImmutableMap.of(addrFilterId, buildAddr, zipFilterId, buildZip);
        var criteria = ImmutableList.of(new EquiJoinClause(probeAddr, buildAddr), new EquiJoinClause(probeZip, buildZip));
        var residual = comparison(NOT_EQUAL, probeCountry.toSymbolReference(), buildCountry.toSymbolReference());
        var distribution = Optional.of(DistributionType.PARTITIONED);
        var fixedJoin = builder.join(INNER, probe, hashBuild, criteria, ImmutableList.of(probeId), ImmutableList.of(buildId), Optional.of(residual), distribution, filters);
        var gatheredJoin = builder.join(INNER, probe, gatherBuild, criteria, ImmutableList.of(probeId), ImmutableList.of(buildId), Optional.of(residual), distribution, filters);
        assertThat(prepare(session, fragment(fixedJoin, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(gatheredJoin, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);

        // A range filter also publishes the domain of a build column that is no key, as in TPC-DS Q72
        var idFilterId = new DynamicFilterId("id_df");
        var rangeFilters = ImmutableMap.of(addrFilterId, buildAddr, zipFilterId, buildZip, idFilterId, buildId);
        var range = Optional.<Expression>of(comparison(LESS_THAN, buildId.toSymbolReference(), probeId.toSymbolReference()));
        var fixedRangeJoin = builder.join(INNER, probe, hashBuild, criteria, ImmutableList.of(probeId), ImmutableList.of(buildId), range, distribution, rangeFilters);
        var gatheredRangeJoin = builder.join(INNER, probe, gatherBuild, criteria, ImmutableList.of(probeId), ImmutableList.of(buildId), range, distribution, rangeFilters);
        var rightRangeJoin = builder.join(RIGHT, probe, hashBuild, criteria, ImmutableList.of(probeId), ImmutableList.of(buildId), range, distribution, rangeFilters);
        // One key takes the same rule, here for a build computed above its remote source
        var computedBuild = new ProjectNode(new PlanNodeId("computed_build"), remoteBuild, Assignments.identity(remoteBuild.getOutputSymbols()));
        var oneKeyBuild = partitionedExchange(new PlanNodeId("one_key_build"), LOCAL, computedBuild, ImmutableList.of(buildAddr));
        var oneKeyRangeJoin = builder.join(INNER, probe, oneKeyBuild, ImmutableList.of(criteria.getFirst()), ImmutableList.of(probeId), ImmutableList.of(buildId), range, distribution, ImmutableMap.of(addrFilterId, buildAddr, idFilterId, buildId));
        for (var join : ImmutableList.of(fixedRangeJoin, gatheredRangeJoin, rightRangeJoin, oneKeyRangeJoin)) {
            assertThat(prepare(session, fragment(join, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);
        }
        // Builders on streams that split a key would each miss some of its rows
        assertThat(prepare(session, fragment(oneKeyRangeJoin.replaceChildren(ImmutableList.of(probe, hashBuild)), FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                .isEqualTo(new Declined("Single stream required above exchange " + hashBuild.getId()));

        // A DOUBLE key is supported. Negative controls: wrong hash order, mismatched key types, constant/DF filter,
        // 4-key LEFT (kept <= 3), non-key DF without a filter, duplicate DF target, scan/replicated build, scan probe.
        assertThat(prepare(
                session,
                fragment(
                        builder.join(INNER, probe, gatherBuild, ImmutableList.of(new EquiJoinClause(probeAddr, buildAddr), new EquiJoinClause(probeDouble, buildDouble)), ImmutableList.of(probeId), ImmutableList.of(buildId), Optional.empty(), distribution, ImmutableMap.of(addrFilterId, buildAddr, zipFilterId, buildDouble)),
                        FIXED_HASH_DISTRIBUTION,
                        ImmutableList.of())))
                .isInstanceOf(Prepared.class);
        var random = new Call(PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "random", ImmutableList.of()), ImmutableList.of());
        var nondeterministic = and(residual, comparison(LESS_THAN, random, new Constant(DOUBLE, 0.5)));
        assertThat(prepare(
                session,
                fragment(
                        builder.join(INNER, probe, hashBuild, criteria, ImmutableList.of(probeId), ImmutableList.of(buildId), Optional.of(nondeterministic), distribution, filters),
                        FIXED_HASH_DISTRIBUTION,
                        ImmutableList.of())))
                .isInstanceOf(Prepared.class);
        var dfInFilter = and(residual, marker(addrFilterId, probeAddr));
        var scanProbe = builder.tableScan(ImmutableList.of(probeId, probeAddr, probeZip, probeCountry), false);
        var scanFilter = new FilterNode(new PlanNodeId("scan_df"), scanProbe, and(marker(addrFilterId, probeAddr), marker(zipFilterId, probeZip)));
        var scanBuild = partitionedExchange(new PlanNodeId("scan_build"), LOCAL, builder.tableScan(ImmutableList.of(buildCountry, buildId, buildZip, buildAddr, buildDouble), false), ImmutableList.of(buildAddr, buildZip));
        var replicatedBuild = gatheringExchange(new PlanNodeId("repl_build"), LOCAL, new RemoteSourceNode(new PlanNodeId("rb"), new PlanFragmentId("rbs"), remoteBuild.getOutputSymbols(), Optional.empty(), REPLICATE, RetryPolicy.NONE));
        var k3p = new Symbol(DATE, "k3p");
        var k3b = new Symbol(DATE, "k3b");
        var k4p = new Symbol(BIGINT, "k4p");
        var k4b = new Symbol(BIGINT, "k4b");
        var fourProbe = new RemoteSourceNode(new PlanNodeId("p4"), new PlanFragmentId("p4s"), ImmutableList.of(probeId, probeAddr, probeZip, k3p, k4p), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var fourBuildRemote = new RemoteSourceNode(new PlanNodeId("b4"), new PlanFragmentId("b4s"), ImmutableList.of(buildId, buildAddr, buildZip, k3b, k4b), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var fourGatherBuild = gatheringExchange(new PlanNodeId("g4"), LOCAL, fourBuildRemote);
        var fourHashBuild = partitionedExchange(new PlanNodeId("h4"), LOCAL, fourBuildRemote, ImmutableList.of(buildAddr, buildZip, k3b, k4b));
        var fourKeys = ImmutableList.of(
                new EquiJoinClause(probeAddr, buildAddr),
                new EquiJoinClause(probeZip, buildZip),
                new EquiJoinClause(k3p, k3b),
                new EquiJoinClause(k4p, k4b));
        var probeOnlyMultiFilter = comparison(GREATER_THAN_OR_EQUAL, probeId.toSymbolReference(), new Constant(BIGINT, 1L));
        assertThat(prepare(session, fragment(builder.join(INNER, probe, hashBuild, criteria, ImmutableList.of(probeId), ImmutableList.of(buildId), Optional.empty(), distribution, ImmutableMap.of()), FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                .isInstanceOf(Prepared.class);
        for (var invalid : ImmutableList.of(
                fixedJoin.replaceChildren(ImmutableList.of(probe, wrongOrderBuild)),
                builder.join(INNER, probe, scanBuild, criteria, ImmutableList.of(probeId), ImmutableList.of(buildId), Optional.empty(), distribution, filters),
                builder.join(INNER, scanFilter, hashBuild, criteria, ImmutableList.of(probeId), ImmutableList.of(buildId), Optional.empty(), distribution, filters))) {
            assertThat(prepare(session, fragment(invalid, FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                    .isEqualTo(new Declined("Unsupported partitioned dynamic filter at " + invalid.getId()));
        }
        for (var invalid : ImmutableList.of(
                builder.join(INNER, probe, gatherBuild, ImmutableList.of(new EquiJoinClause(probeAddr, buildAddr), new EquiJoinClause(probeShortZip, buildZip)), ImmutableList.of(probeId), ImmutableList.of(buildId), Optional.empty(), distribution, filters),
                builder.join(INNER, probe, gatherBuild, ImmutableList.of(new EquiJoinClause(probeId, buildAddr), new EquiJoinClause(probeZip, buildZip)), ImmutableList.of(probeId), ImmutableList.of(buildId), Optional.empty(), distribution, filters),
                builder.join(INNER, probe, hashBuild, criteria, ImmutableList.of(probeId), ImmutableList.of(buildId), Optional.of(dfInFilter), distribution, filters),
                builder.join(INNER, probe, hashBuild, criteria, ImmutableList.of(probeId), ImmutableList.of(buildId), Optional.of(new Constant(BOOLEAN, true)), distribution, filters),
                builder.join(LEFT, fourProbe, fourGatherBuild, fourKeys, ImmutableList.of(probeAddr), ImmutableList.of(buildAddr), Optional.empty(), distribution, ImmutableMap.of()),
                builder.join(INNER, probe, hashBuild, criteria, ImmutableList.of(probeId), ImmutableList.of(buildId), Optional.empty(), distribution, ImmutableMap.of(addrFilterId, buildCountry)),
                builder.join(INNER, probe, hashBuild, criteria, ImmutableList.of(probeId), ImmutableList.of(buildId), Optional.empty(), distribution, ImmutableMap.of(addrFilterId, buildAddr, zipFilterId, buildAddr)),
                builder.join(INNER, probe, replicatedBuild, criteria, ImmutableList.of(probeId), ImmutableList.of(buildId), Optional.empty(), distribution, filters),
                builder.join(RIGHT, scanFilter, hashBuild, criteria, ImmutableList.of(probeId), ImmutableList.of(buildId), range, distribution, rangeFilters))) {
            assertThat(prepare(session, fragment(invalid, FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                    .isEqualTo(new Declined("Unsupported JoinNode at " + invalid.getId()));
        }

        // 4-key INNER join with subset DFs (3 of 4 keys) and probe-only residual filter executes on both FIXED and GATHER builds.
        var k3Df = new DynamicFilterId("k3");
        for (var build : ImmutableList.of(fourHashBuild, fourGatherBuild)) {
            var fourJoin = builder.join(
                    INNER,
                    fourProbe,
                    build,
                    fourKeys,
                    ImmutableList.of(probeId),
                    ImmutableList.of(buildId),
                    Optional.of(probeOnlyMultiFilter),
                    distribution,
                    ImmutableMap.of(addrFilterId, buildAddr, zipFilterId, buildZip, k3Df, k3b));
            try (var executor = newSingleThreadScheduledExecutor()) {
                var task = v2TaskContext(executor, executor, session);
                var buffer = outputBuffer(task);
                var plan = createTestingV2Planner().bind(task, prepared(task, fragment(fourJoin, FIXED_HASH_DISTRIBUTION, ImmutableList.of())), buffer);
                assertThat(plan.pipelines().get(1).getDriverInstances()).hasValue(build == fourHashBuild ? 4 : 1);
                runRemoteInput(task, plan.pipelines().getFirst(), new Page(
                        createLongsBlock(500, 501),
                        createIntsBlock(10, 20),
                        createCharsBlock(zipType, Arrays.asList("a", "b")),
                        createIntsBlock(100, 200),
                        createLongsBlock(1, 2)));
                run(task, plan.pipelines().get(1));
                // Only the 3 filtered keys publish domains; the 4th key has no DF.
                assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEqualTo(ImmutableMap.of(
                        addrFilterId, Domain.multipleValues(INTEGER, ImmutableList.of(10L, 20L)),
                        zipFilterId, Domain.multipleValues(zipType, ImmutableList.of(utf8Slice("a"), utf8Slice("b"))),
                        k3Df, Domain.multipleValues(DATE, ImmutableList.of(100L, 200L))));
                runRemoteInput(task, plan.pipelines().getLast(), new Page(
                        createLongsBlock(0, 1, 2),
                        createIntsBlock(10, 10, 20),
                        createCharsBlock(zipType, Arrays.asList("a", "a", "b")),
                        createIntsBlock(100, 100, 200),
                        createLongsBlock(1, 1, 3)));
                // Row 0 filtered by probeId > 0, row 1 matches 500, row 2 mismatches 4th key (3 != 2).
                assertThat(joinPairs(buffer)).containsExactlyInAnyOrder(List.of(1L, 500L));
                assertClosed(task, buffer, plan.pipelines());
            }
        }

        // Execute both 4-partition FIXED build and 1-partition GATHER build with NULL keys, NULL filter columns, and CHAR(10) matching.
        for (var join : ImmutableList.of(fixedJoin, gatheredJoin)) {
            try (var executor = newSingleThreadScheduledExecutor()) {
                var task = v2TaskContext(executor, executor, session);
                var buffer = outputBuffer(task);
                var plan = createTestingV2Planner().bind(task, prepared(task, fragment(join, FIXED_HASH_DISTRIBUTION, ImmutableList.of())), buffer);
                var input = plan.pipelines().getFirst();
                var builders = plan.pipelines().get(1);
                var readers = plan.pipelines().getLast();
                assertThat(builders.getDriverInstances()).hasValue(join == fixedJoin ? 4 : 1);
                var buildPage = new Page(
                        createStringsBlock("US", "US", null, "UK", "FR", "DE"),
                        createLongsBlock(100, 101, 102, 103, 104, 105),
                        createCharsBlock(zipType, Arrays.asList("a", "b", "a", null, "a", "c")),
                        createIntsBlock(10, 20, 10, 10, null, 30),
                        createDoublesBlock(0.0, 0.0, 0.0, 0.0, 0.0, 0.0));
                runRemoteInput(task, input, buildPage);
                run(task, builders);
                // Each DynamicFilterId must collect from its own build channel.
                assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEqualTo(ImmutableMap.of(
                        addrFilterId, Domain.multipleValues(INTEGER, ImmutableList.of(10L, 20L, 30L), true),
                        zipFilterId, Domain.multipleValues(zipType, ImmutableList.of(utf8Slice("a"), utf8Slice("b"), utf8Slice("c")), true)));

                // Probe rows:
                // 10: (10, "a", "CA") matches build 100 ("US" <> "CA"), skips 102 (buildCountry null), 103 (zip null), 104 (addr null).
                // 11: (10, "a", "US") filtered out by residual ("US" <> "US" is false).
                // 12: (10, "a", null) filtered out by residual (null <> "US" is null).
                // 13: (null, "a", "CA") and 14: (10, null, "CA") cannot match due to null keys.
                // 15: (20, "b", "JP") matches build 101 ("US" <> "JP").
                // 16: (30, "c", "US") matches build 105 ("DE" <> "US").
                var probePage = new Page(
                        createLongsBlock(10, 11, 12, 13, 14, 15, 16),
                        createIntsBlock(10, 10, 10, null, 10, 20, 30),
                        createCharsBlock(zipType, Arrays.asList("a", "a", "a", "a", null, "b", "c")),
                        createStringsBlock("CA", "US", null, "CA", "CA", "JP", "US"),
                        createCharsBlock(shortZip, Arrays.asList("a", "a", "a", "a", "a", "b", "c")),
                        createDoublesBlock(0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0));
                runRemoteInput(task, readers, probePage);
                assertThat(joinPairs(buffer)).containsExactlyInAnyOrder(
                        List.of(10L, 100L),
                        List.of(15L, 101L),
                        List.of(16L, 105L));
                assertClosed(task, buffer, plan.pipelines());
            }
        }

        // Two keys leave some of the four builders without rows, and one key has only NULL in the range column.
        // Neither narrows the published domains.
        for (var join : ImmutableList.of(fixedRangeJoin, gatheredRangeJoin, oneKeyRangeJoin)) {
            try (var executor = newSingleThreadScheduledExecutor()) {
                var task = v2TaskContext(executor, executor, session);
                var buffer = outputBuffer(task);
                var plan = createTestingV2Planner().bind(task, prepared(task, fragment(join, FIXED_HASH_DISTRIBUTION, ImmutableList.of())), buffer);
                assertThat(plan.pipelines().get(1).getDriverInstances()).hasValue(join == gatheredRangeJoin ? 1 : 4);
                runRemoteInput(task, plan.pipelines().getFirst(), new Page(
                        createStringsBlock("US", "US", "US"),
                        createLongsBlock(100L, 103L, null),
                        createCharsBlock(zipType, Arrays.asList("a", "a", "b")),
                        createIntsBlock(10, 10, 20),
                        createDoublesBlock(0.0, 0.0, 0.0)));
                run(task, plan.pipelines().get(1));
                var domains = ImmutableMap.of(
                        addrFilterId, Domain.multipleValues(INTEGER, ImmutableList.of(10L, 20L)),
                        zipFilterId, Domain.multipleValues(zipType, ImmutableList.of(utf8Slice("a"), utf8Slice("b"))),
                        idFilterId, Domain.create(ValueSet.of(BIGINT, 100L, 103L), true));
                assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEqualTo(filterKeys(domains, join.getDynamicFilters()::containsKey));
                runRemoteInput(task, plan.pipelines().getLast(), new Page(
                        createLongsBlock(100, 101, 104, 104),
                        createIntsBlock(10, 10, 10, 20),
                        createCharsBlock(zipType, Arrays.asList("a", "a", "a", "b")),
                        createStringsBlock("US", "US", "US", "US"),
                        createCharsBlock(shortZip, Arrays.asList("a", "a", "a", "b")),
                        createDoublesBlock(0.0, 0.0, 0.0, 0.0)));
                assertThat(joinPairs(buffer)).containsExactlyInAnyOrder(
                        List.of(101L, 100L),
                        List.of(104L, 100L),
                        List.of(104L, 103L));
                assertClosed(task, buffer, plan.pipelines());
            }
        }

        // Partitioning key-order check: asymmetric (INTEGER, INTEGER) pairs across 4 partitions fail if one side swaps key order.
        var p1 = new Symbol(INTEGER, "p1");
        var p2 = new Symbol(INTEGER, "p2");
        var b1 = new Symbol(INTEGER, "b1");
        var b2 = new Symbol(INTEGER, "b2");
        var pairProbe = new RemoteSourceNode(new PlanNodeId("pp"), new PlanFragmentId("pps"), ImmutableList.of(probeId, p1, p2), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var pairBuildRemote = new RemoteSourceNode(new PlanNodeId("pb"), new PlanFragmentId("pbs"), ImmutableList.of(buildId, b1, b2), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var pairHash = partitionedExchange(new PlanNodeId("ph"), LOCAL, pairBuildRemote, ImmutableList.of(b1, b2));
        var pairDf1 = new DynamicFilterId("pair1");
        var pairDf2 = new DynamicFilterId("pair2");
        var pairJoin = builder.join(
                INNER,
                pairProbe,
                pairHash,
                ImmutableList.of(new EquiJoinClause(p1, b1), new EquiJoinClause(p2, b2)),
                ImmutableList.of(probeId),
                ImmutableList.of(buildId),
                Optional.empty(),
                distribution,
                ImmutableMap.of(pairDf1, b1, pairDf2, b2));
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment(pairJoin, FIXED_HASH_DISTRIBUTION, ImmutableList.of())), buffer);
            assertThat(plan.pipelines().get(1).getDriverInstances()).hasValue(4);
            runRemoteInput(task, plan.pipelines().getFirst(), new Page(
                    createLongsBlock(201, 202, 203, 204),
                    createIntsBlock(11, 21, 31, 41),
                    createIntsBlock(10, 20, 30, 40)));
            run(task, plan.pipelines().get(1));
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEqualTo(ImmutableMap.of(
                    pairDf1, Domain.multipleValues(INTEGER, ImmutableList.of(11L, 21L, 31L, 41L)),
                    pairDf2, Domain.multipleValues(INTEGER, ImmutableList.of(10L, 20L, 30L, 40L))));
            runRemoteInput(task, plan.pipelines().getLast(), new Page(
                    createLongsBlock(101, 102, 103, 104, 105),
                    createIntsBlock(11, 21, 31, 41, 10),
                    createIntsBlock(10, 20, 30, 40, 11)));
            assertThat(joinPairs(buffer)).containsExactlyInAnyOrder(
                    List.of(101L, 201L),
                    List.of(102L, 202L),
                    List.of(103L, 203L),
                    List.of(104L, 204L));
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    @Test
    void testRangeDynamicFilterJoinPreflightAndExecution()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var probeKey = new Symbol(INTEGER, "probe_key");
        var probeQty = new Symbol(INTEGER, "probe_qty");
        var buildKey = new Symbol(INTEGER, "build_key");
        var buildQty = new Symbol(INTEGER, "build_qty");
        var nonOrderable = new Symbol(HYPER_LOG_LOG, "hll");
        var probe = new RemoteSourceNode(
                new PlanNodeId("probe"),
                new PlanFragmentId("probe_stage"),
                ImmutableList.of(probeKey, probeQty),
                Optional.empty(),
                REPARTITION,
                RetryPolicy.NONE);
        var remoteBuild = new RemoteSourceNode(
                new PlanNodeId("build"),
                new PlanFragmentId("build_stage"),
                ImmutableList.of(buildKey, buildQty),
                Optional.empty(),
                REPARTITION,
                RetryPolicy.NONE);
        var gatherBuild = gatheringExchange(new PlanNodeId("build_gather"), LOCAL, remoteBuild);
        var hashBuild = partitionedExchange(new PlanNodeId("build_hash"), LOCAL, remoteBuild, ImmutableList.of(buildKey));
        var partitioned = Optional.of(DistributionType.PARTITIONED);
        var rangeFilter = comparison(LESS_THAN, buildQty.toSymbolReference(), probeQty.toSymbolReference());
        var keyDf = new DynamicFilterId("key_df");
        var qtyDf = new DynamicFilterId("qty_df");
        var filters = ImmutableMap.of(keyDf, buildKey, qtyDf, buildQty);
        var clause = new EquiJoinClause(probeKey, buildKey);
        var join = builder.join(
                INNER,
                probe,
                gatherBuild,
                ImmutableList.of(clause),
                ImmutableList.of(probeKey, probeQty),
                ImmutableList.of(buildQty),
                Optional.of(rangeFilter),
                partitioned,
                filters);
        var hashedJoin = builder.join(
                INNER,
                probe,
                hashBuild,
                ImmutableList.of(clause),
                ImmutableList.of(probeKey, probeQty),
                ImmutableList.of(buildQty),
                Optional.of(rangeFilter),
                partitioned,
                filters);

        // Negative controls: no join filter, scan probe (INTEGER and BIGINT), REPLICATED, LEFT,
        // spillable, duplicate target, non-orderable build column, and local consumer in same fragment.
        var scanProbe = new FilterNode(
                new PlanNodeId("scan_filter"),
                builder.tableScan(ImmutableList.of(probeKey, probeQty), false),
                createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), keyDf, INTEGER, probeKey.toSymbolReference()));
        var bigintProbeKey = new Symbol(BIGINT, "bigint_probe_key");
        var bigintBuildKey = new Symbol(BIGINT, "bigint_build_key");
        var bigintScanProbe = new FilterNode(
                new PlanNodeId("bigint_scan_filter"),
                builder.tableScan(ImmutableList.of(bigintProbeKey, probeQty), false),
                createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), keyDf, BIGINT, bigintProbeKey.toSymbolReference()));
        var bigintGatherBuild = gatheringExchange(
                new PlanNodeId("bigint_build_gather"),
                LOCAL,
                new RemoteSourceNode(new PlanNodeId("bigint_build"), new PlanFragmentId("bigint_stage"), ImmutableList.of(bigintBuildKey, buildQty), Optional.empty(), REPARTITION, RetryPolicy.NONE));
        var replicatedBuild = gatheringExchange(
                new PlanNodeId("rep_gather"),
                LOCAL,
                new RemoteSourceNode(new PlanNodeId("rep"), new PlanFragmentId("rep_stage"), remoteBuild.getOutputSymbols(), Optional.empty(), REPLICATE, RetryPolicy.NONE));
        var nonOrderableBuild = gatheringExchange(
                new PlanNodeId("hll_gather"),
                LOCAL,
                new RemoteSourceNode(new PlanNodeId("hll_remote"), new PlanFragmentId("hll_stage"), ImmutableList.of(buildKey, buildQty, nonOrderable), Optional.empty(), REPARTITION, RetryPolicy.NONE));
        for (var invalid : ImmutableList.of(
                builder.join(INNER, probe, gatherBuild, ImmutableList.of(clause), ImmutableList.of(probeKey, probeQty), ImmutableList.of(buildQty), Optional.empty(), partitioned, filters),
                builder.join(INNER, scanProbe, gatherBuild, ImmutableList.of(clause), ImmutableList.of(probeKey, probeQty), ImmutableList.of(buildQty), Optional.of(rangeFilter), partitioned, filters),
                builder.join(INNER, bigintScanProbe, bigintGatherBuild, ImmutableList.of(new EquiJoinClause(bigintProbeKey, bigintBuildKey)), ImmutableList.of(bigintProbeKey, probeQty), ImmutableList.of(buildQty), Optional.of(rangeFilter), partitioned, ImmutableMap.of(keyDf, bigintBuildKey, qtyDf, buildQty)),
                join.withDistributionType(DistributionType.REPLICATED),
                join.replaceChildren(ImmutableList.of(probe, replicatedBuild)),
                builder.join(LEFT, probe, gatherBuild, ImmutableList.of(clause), ImmutableList.of(probeKey, probeQty), ImmutableList.of(buildQty), Optional.of(rangeFilter), partitioned, filters),
                builder.join(INNER, probe, gatherBuild, ImmutableList.of(clause), ImmutableList.of(probeKey, probeQty), ImmutableList.of(buildQty), Optional.of(rangeFilter), partitioned, ImmutableMap.of(keyDf, buildQty, qtyDf, buildQty)),
                builder.join(INNER, probe, nonOrderableBuild, ImmutableList.of(clause), ImmutableList.of(probeKey, probeQty), ImmutableList.of(buildQty), Optional.of(rangeFilter), partitioned, ImmutableMap.of(keyDf, buildKey, qtyDf, nonOrderable)))) {
            assertThat(prepare(session, fragment(invalid, FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                    .isEqualTo(new Declined("Unsupported JoinNode at " + invalid.getId()));
        }
        var localConsumer = new FilterNode(
                new PlanNodeId("local_consumer"),
                builder.tableScan(ImmutableList.of(probeKey, probeQty, buildQty), false),
                createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), qtyDf, INTEGER, probeQty.toSymbolReference(), GREATER_THAN, false));
        var unionWithLocal = hashUnion(new PlanNodeId("union_local"), ImmutableList.of(join, localConsumer), ImmutableList.of(probeKey), join.getOutputSymbols());
        assertThat(prepare(session, fragment(unionWithLocal, SOURCE_DISTRIBUTION, ImmutableList.of(((TableScanNode) localConsumer.getSource()).getId()))))
                .isEqualTo(new Declined("Unsupported local dynamic filter"));

        // Consumer scan descriptors (stage 12 pattern in tpcds/q72): EQUAL on key, GREATER_THAN on qty.
        var keyCol = new TestingColumnHandle("probe_key");
        var qtyCol = new TestingColumnHandle("probe_qty");
        var consumerScan = new TableScanNode(
                new PlanNodeId("consumer_scan"),
                TEST_TABLE_HANDLE,
                ImmutableList.of(probeKey, probeQty),
                ImmutableMap.of(probeKey, keyCol, probeQty, qtyCol),
                TupleDomain.all(),
                Optional.empty(),
                false,
                Optional.empty());
        var descriptors = ImmutableList.of(
                new DynamicFilters.Descriptor(keyDf, probeKey.toSymbolReference(), EQUAL, false),
                new DynamicFilters.Descriptor(qtyDf, probeQty.toSymbolReference(), GREATER_THAN, false));
        var probePage = new Page(
                createIntsBlock(10, 10, 10, 20, 20, 30, null),
                createIntsBlock(60, 50, null, 31, 30, 100, 200));

        // 1. Mixed values and NULLs on both key and non-key build columns (gathered single builder).
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment(join, FIXED_HASH_DISTRIBUTION, ImmutableList.of())), buffer);
            assertThat(plan.pipelines().getLast().operators()).extracting(OperatorFactory::name).containsExactly("HashJoinOperator");
            runRemoteInput(task, plan.pipelines().getFirst(), new Page(
                    createIntsBlock(10, 10, 20, null),
                    createIntsBlock(50, null, 30, 100)));
            run(task, plan.pipelines().get(1));
            Map<DynamicFilterId, Domain> published = task.getCurrentDynamicFilterDomains().getDynamicFilterDomains();
            assertThat(published).isEqualTo(ImmutableMap.of(
                    keyDf, Domain.create(ValueSet.of(INTEGER, 10L, 20L), true),
                    qtyDf, Domain.create(ValueSet.of(INTEGER, 30L, 50L, 100L), true)));
            var consumerTask = v2TaskContext(executor, executor, session);
            DynamicFilter consumerFilter = ScanDynamicFilters.create(consumerTask, consumerScan, descriptors, PLANNER_CONTEXT);
            consumerTask.addDynamicFilter(published);
            assertThat(consumerFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                    keyCol, Domain.multipleValues(INTEGER, ImmutableList.of(10L, 20L)),
                    qtyCol, Domain.create(ValueSet.ofRanges(Range.greaterThan(INTEGER, 30L)), false))));
            runRemoteInput(task, plan.pipelines().getLast(), probePage);
            List<List<?>> rows = toMaterializedResult(ImmutableList.of(INTEGER, INTEGER, INTEGER), pages(buffer)).getMaterializedRows().stream()
                    .<List<?>>map(MaterializedRow::getFields)
                    .toList();
            assertThat(rows).containsExactlyInAnyOrder(List.of(10, 60, 50), List.of(20, 31, 30));
            assertClosed(task, buffer, plan.pipelines());
        }

        // 2. All-NULL non-key build column: publishes Domain.onlyNull, consumer GREATER_THAN prunes all rows.
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment(join, FIXED_HASH_DISTRIBUTION, ImmutableList.of())), buffer);
            runRemoteInput(task, plan.pipelines().getFirst(), new Page(
                    createIntsBlock(10, 20),
                    createIntsBlock(null, null)));
            run(task, plan.pipelines().get(1));
            Map<DynamicFilterId, Domain> published = task.getCurrentDynamicFilterDomains().getDynamicFilterDomains();
            assertThat(published).isEqualTo(ImmutableMap.of(
                    keyDf, Domain.multipleValues(INTEGER, ImmutableList.of(10L, 20L)),
                    qtyDf, Domain.onlyNull(INTEGER)));
            var consumerTask = v2TaskContext(executor, executor, session);
            DynamicFilter consumerFilter = ScanDynamicFilters.create(consumerTask, consumerScan, descriptors, PLANNER_CONTEXT);
            consumerTask.addDynamicFilter(published);
            assertThat(consumerFilter.getCurrentPredicate()).isEqualTo(TupleDomain.none());
            runRemoteInput(task, plan.pipelines().getLast(), probePage);
            assertThat(pages(buffer)).isEmpty();
            assertClosed(task, buffer, plan.pipelines());
        }

        // 3. Empty build: publishes Domain.none for both DFs, consumer prunes all rows.
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment(join, FIXED_HASH_DISTRIBUTION, ImmutableList.of())), buffer);
            runRemoteInput(task, plan.pipelines().getFirst());
            run(task, plan.pipelines().get(1));
            Map<DynamicFilterId, Domain> published = task.getCurrentDynamicFilterDomains().getDynamicFilterDomains();
            assertThat(published).isEqualTo(ImmutableMap.of(
                    keyDf, Domain.none(INTEGER),
                    qtyDf, Domain.none(INTEGER)));
            var consumerTask = v2TaskContext(executor, executor, session);
            DynamicFilter consumerFilter = ScanDynamicFilters.create(consumerTask, consumerScan, descriptors, PLANNER_CONTEXT);
            consumerTask.addDynamicFilter(published);
            assertThat(consumerFilter.getCurrentPredicate()).isEqualTo(TupleDomain.none());
            runRemoteInput(task, plan.pipelines().getLast(), probePage);
            assertThat(pages(buffer)).isEmpty();
            assertClosed(task, buffer, plan.pipelines());
        }

        // 4. Multi-partition FIXED build (4 builders): unioned domains match across partitions including empty/NULL partitions.
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment(hashedJoin, FIXED_HASH_DISTRIBUTION, ImmutableList.of())), buffer);
            assertThat(plan.pipelines().get(1).getDriverInstances()).hasValue(4);
            runRemoteInput(task, plan.pipelines().getFirst(), new Page(
                    createIntsBlock(10, 20, 10),
                    createIntsBlock(50, 30, null)));
            run(task, plan.pipelines().get(1));
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEqualTo(ImmutableMap.of(
                    keyDf, Domain.multipleValues(INTEGER, ImmutableList.of(10L, 20L)),
                    qtyDf, Domain.create(ValueSet.of(INTEGER, 30L, 50L), true)));
            runRemoteInput(task, plan.pipelines().getLast(), probePage);
            List<List<?>> rows = toMaterializedResult(ImmutableList.of(INTEGER, INTEGER, INTEGER), pages(buffer)).getMaterializedRows().stream()
                    .<List<?>>map(MaterializedRow::getFields)
                    .toList();
            assertThat(rows).containsExactlyInAnyOrder(List.of(10, 60, 50), List.of(20, 31, 30));
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    @Test
    void testAssignUniqueIdFilteredIntegerJoin()
            throws Exception
    {
        // TPC-DS q16/q94 stage 2 JoinNode 338 pattern:
        // StreamingAggregation(SINGLE, preGrouped=[all + unique]) > INNER PARTITIONED INTEGER join
        // with filter NOT(probe_wh = build_wh) and 1 key DF over AssignUniqueId > Remote(REPARTITION).
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var orderKey = new Symbol(INTEGER, "cs_order_number");
        var probeWh = new Symbol(INTEGER, "cs_warehouse_sk");
        var unique = new Symbol(BIGINT, "unique");
        var buildOrder = new Symbol(INTEGER, "cs_order_number_17");
        var buildWh = new Symbol(INTEGER, "cs_warehouse_sk_14");
        var probeRemote = new RemoteSourceNode(
                new PlanNodeId("probe_remote"),
                new PlanFragmentId("probe_stage"),
                ImmutableList.of(orderKey, probeWh),
                Optional.empty(),
                REPARTITION,
                RetryPolicy.NONE);
        var assignUnique = new AssignUniqueId(new PlanNodeId("assign_unique"), probeRemote, unique);
        var buildRemote = new RemoteSourceNode(
                new PlanNodeId("build_remote"),
                new PlanFragmentId("build_stage"),
                ImmutableList.of(buildOrder, buildWh),
                Optional.empty(),
                REPARTITION,
                RetryPolicy.NONE);
        var buildGather = gatheringExchange(new PlanNodeId("build_gather"), LOCAL, buildRemote);
        var partitioned = Optional.of(DistributionType.PARTITIONED);
        var inequality = not(
                PLANNER_CONTEXT.getMetadata(),
                getCharVarcharCoercion(session),
                comparison(EQUAL, probeWh.toSymbolReference(), buildWh.toSymbolReference()));
        var filterId = new DynamicFilterId("df_1409");
        var clause = new EquiJoinClause(orderKey, buildOrder);
        var join = builder.join(
                INNER,
                assignUnique,
                buildGather,
                ImmutableList.of(clause),
                ImmutableList.of(orderKey, probeWh, unique),
                ImmutableList.of(),
                Optional.of(inequality),
                partitioned,
                ImmutableMap.of(filterId, buildOrder));
        var distinctKeys = ImmutableList.of(orderKey, probeWh, unique);
        var streamingDistinct = new AggregationNode(
                new PlanNodeId("streaming_distinct"),
                join,
                ImmutableMap.of(),
                singleGroupingSet(distinctKeys),
                distinctKeys,
                Step.SINGLE,
                Optional.empty());

        // Unique-id filtered INTEGER joins over local exchanges, stacked unique ids, and probe-only
        // filters now prepare; scan and non-REPARTITION remote probes still decline on dynamic filters.
        var scanProbe = new AssignUniqueId(new PlanNodeId("assign_scan"), builder.tableScan(ImmutableList.of(orderKey, probeWh), false), unique);
        var localHashProbe = new AssignUniqueId(new PlanNodeId("assign_local_hash"), partitionedExchange(new PlanNodeId("local_hash"), LOCAL, probeRemote, ImmutableList.of(orderKey)), unique);
        var gatherRemoteProbe = new AssignUniqueId(new PlanNodeId("assign_gather_remote"), new RemoteSourceNode(new PlanNodeId("rg"), new PlanFragmentId("g"), ImmutableList.of(orderKey, probeWh), Optional.empty(), GATHER, RetryPolicy.NONE), unique);
        var stackedUnique = new AssignUniqueId(new PlanNodeId("assign_stacked"), assignUnique, new Symbol(BIGINT, "unique2"));
        var probeOnlyFilter = comparison(GREATER_THAN, probeWh.toSymbolReference(), new Constant(INTEGER, 0L));
        for (var invalid : ImmutableList.of(
                join.replaceChildren(ImmutableList.of(scanProbe, buildGather)),
                join.replaceChildren(ImmutableList.of(gatherRemoteProbe, buildGather)))) {
            assertThat(prepare(session, fragment(invalid, FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                    .isEqualTo(new Declined("Unsupported partitioned dynamic filter at " + join.getId()));
        }
        for (var valid : ImmutableList.of(
                join.replaceChildren(ImmutableList.of(localHashProbe, buildGather)),
                builder.join(INNER, stackedUnique, buildGather, ImmutableList.of(clause), ImmutableList.of(orderKey, probeWh, unique), ImmutableList.of(), Optional.of(inequality), partitioned, ImmutableMap.of(filterId, buildOrder)),
                builder.join(INNER, assignUnique, buildGather, ImmutableList.of(clause), ImmutableList.of(orderKey, probeWh, unique), ImmutableList.of(), Optional.of(probeOnlyFilter), partitioned, ImmutableMap.of(filterId, buildOrder)))) {
            assertThat(prepare(session, fragment(valid, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);
        }

        // Execution:
        // - Build: order=1 has wh={10, 20, 30} (1 rejected + 2 accepted for probe wh=10);
        //          order=2 has wh={NULL, 10} (NULL yields NULL, 10 yields FALSE for probe wh=10 -> no match);
        //          order=3 has wh={NULL} (NULL vs NULL -> no match);
        //          order=4 has wh={99} (99 vs 99 -> FALSE -> no match).
        // - Probe: two duplicate rows (1, 10) must get distinct unique IDs and both survive streaming distinct
        //          (each collapsed from 2 matching build rows to 1 row); (1, NULL), (2, 10), (3, NULL), (4, 99) produce 0 rows.
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment(streamingDistinct, FIXED_HASH_DISTRIBUTION, ImmutableList.of())), buffer);
            assertThat(plan.pipelines().getLast().operators()).extracting(OperatorFactory::name)
                    .containsExactly("AssignUniqueIdOperator", "HashJoinOperator", "StreamingAggregationOperator");
            runRemoteInput(task, plan.pipelines().getFirst(), new Page(
                    createIntsBlock(1, 1, 1, 2, 2, 3, 4),
                    createIntsBlock(10, 20, 30, null, 10, null, 99)));
            run(task, plan.pipelines().get(1));
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains())
                    .isEqualTo(ImmutableMap.of(filterId, Domain.create(ValueSet.ofRanges(Range.range(INTEGER, 1L, true, 4L, true)), false)));
            runRemoteInput(task, plan.pipelines().getLast(), new Page(
                    createIntsBlock(1, 1, 1, 2, 3, 4),
                    createIntsBlock(10, 10, null, 10, null, 99)));
            List<List<?>> rows = toMaterializedResult(ImmutableList.of(INTEGER, INTEGER, BIGINT), pages(buffer)).getMaterializedRows().stream()
                    .<List<?>>map(MaterializedRow::getFields)
                    .toList();
            assertThat(rows).hasSize(2);
            assertThat(rows).allSatisfy(row -> {
                assertThat(row.get(0)).isEqualTo(1);
                assertThat(row.get(1)).isEqualTo(10);
                assertThat(row.get(2)).isInstanceOf(Long.class);
            });
            assertThat(rows.get(0).get(2)).isNotEqualTo(rows.get(1).get(2));
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    @Test
    void testNestedBuildJoinBindOrder()
    {
        // TPC-H q21 stage 2 shape: a nested join's build scans a table below the outer join's probe
        // (across a local exchange or directly on the probe pipeline). The outer join's own probe
        // pipeline does not scan, so probe inputs must bind before the outer build to match stock.
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var partitioned = Optional.of(DistributionType.PARTITIONED);
        var probeKey = new Symbol(BIGINT, "probe_key");
        var nestedBuildKey = new Symbol(BIGINT, "nested_build_key");
        var topBuildKey = new Symbol(BIGINT, "top_build_key");

        var probeRemote = new RemoteSourceNode(new PlanNodeId("probe_remote"), new PlanFragmentId("p"), ImmutableList.of(probeKey), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var nestedScan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(new PlanNodeId("scan_l2")).setSymbols(ImmutableList.of(nestedBuildKey)).setAssignmentsForSymbols(ImmutableList.of(nestedBuildKey)));
        var topScan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(new PlanNodeId("scan_l3")).setSymbols(ImmutableList.of(topBuildKey)).setAssignmentsForSymbols(ImmutableList.of(topBuildKey)));
        var nestedBuild = gatheringExchange(new PlanNodeId("gather_l2"), LOCAL, nestedScan);
        var topScanBuild = gatheringExchange(new PlanNodeId("gather_l3"), LOCAL, topScan);
        var nestedJoin = builder.join(INNER, probeRemote, nestedBuild, ImmutableList.of(new EquiJoinClause(probeKey, nestedBuildKey)), ImmutableList.of(probeKey), ImmutableList.of(), Optional.empty(), partitioned, ImmutableMap.of());
        var probeExchange = partitionedExchange(new PlanNodeId("probe_hash"), LOCAL, nestedJoin, ImmutableList.of(probeKey));
        var topLeftJoin = builder.join(LEFT, probeExchange, topScanBuild, ImmutableList.of(new EquiJoinClause(probeKey, topBuildKey)), ImmutableList.of(probeKey), ImmutableList.of(), Optional.empty(), partitioned, ImmutableMap.of());

        String scanName = "TableScanBatchSource";
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(
                    task,
                    prepared(task, fragment(topLeftJoin, FIXED_HASH_DISTRIBUTION, ImmutableList.of(nestedScan.getId(), topScan.getId()))),
                    buffer);
            // Stock order: nested build (l2 scan, builder), nested probe, then outer build (l3 scan, builder), then outer probe.
            assertThat(plan.pipelines()).extracting(PipelinePlan::getSourceId).containsExactly(
                    Optional.of(nestedScan.getId()),
                    Optional.empty(),
                    Optional.of(probeRemote.getId()),
                    Optional.of(topScan.getId()),
                    Optional.empty(),
                    Optional.empty());
            assertThat(plan.pipelines()).extracting(pipeline -> pipeline.source().name()).containsExactly(
                    scanName,
                    "LocalExchangeSource",
                    "RemoteExchangeSource",
                    scanName,
                    "LocalExchangeSource",
                    "LocalExchangeSource");
            assertThat(plan.pipelines().get(2).getDriverInstances()).hasValue(4);
            assertThat(plan.pipelines().get(4).getDriverInstances()).hasValue(1);
            buffer.destroy();
        }

        // Same-pipeline nested INNER join with scanned build under an outer INNER join with remote build.
        var topRemoteBuild = gatheringExchange(
                new PlanNodeId("gather_top_remote"),
                LOCAL,
                new RemoteSourceNode(new PlanNodeId("top_remote"), new PlanFragmentId("tb"), ImmutableList.of(topBuildKey), Optional.empty(), REPARTITION, RetryPolicy.NONE));
        var topInnerJoin = builder.join(INNER, nestedJoin, topRemoteBuild, ImmutableList.of(new EquiJoinClause(probeKey, topBuildKey)), ImmutableList.of(probeKey), ImmutableList.of(), Optional.empty(), partitioned, ImmutableMap.of());
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(
                    task,
                    prepared(task, fragment(topInnerJoin, FIXED_HASH_DISTRIBUTION, ImmutableList.of(nestedScan.getId()))),
                    buffer);
            assertThat(plan.pipelines()).extracting(PipelinePlan::getSourceId).containsExactly(
                    Optional.of(nestedScan.getId()),
                    Optional.empty(),
                    Optional.of(new PlanNodeId("top_remote")),
                    Optional.empty(),
                    Optional.of(probeRemote.getId()));
            buffer.destroy();
        }

        // When the probe's own pipeline scans directly beneath a nested join, the nested build also binds first to match stock.
        var directProbeScan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(new PlanNodeId("probe_scan")).setSymbols(ImmutableList.of(probeKey)).setAssignmentsForSymbols(ImmutableList.of(probeKey)));
        var nestedRemoteBuild = gatheringExchange(
                new PlanNodeId("gather_nested_remote"),
                LOCAL,
                new RemoteSourceNode(new PlanNodeId("nested_remote"), new PlanFragmentId("nb"), ImmutableList.of(nestedBuildKey), Optional.empty(), REPARTITION, RetryPolicy.NONE));
        var directScanNested = builder.join(INNER, directProbeScan, nestedRemoteBuild, ImmutableList.of(new EquiJoinClause(probeKey, nestedBuildKey)), ImmutableList.of(probeKey), ImmutableList.of(), Optional.empty(), partitioned, ImmutableMap.of());
        var directScanJoin = builder.join(INNER, directScanNested, topRemoteBuild, ImmutableList.of(new EquiJoinClause(probeKey, topBuildKey)), ImmutableList.of(probeKey), ImmutableList.of(), Optional.empty(), partitioned, ImmutableMap.of());
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(
                    task,
                    prepared(task, fragment(directScanJoin, SOURCE_DISTRIBUTION, ImmutableList.of(directProbeScan.getId()))),
                    buffer);
            assertThat(plan.pipelines()).extracting(PipelinePlan::getSourceId).containsExactly(
                    Optional.of(new PlanNodeId("nested_remote")),
                    Optional.empty(),
                    Optional.of(new PlanNodeId("top_remote")),
                    Optional.empty(),
                    Optional.of(directProbeScan.getId()));
            buffer.destroy();
        }
    }

    @Test
    void testMultiKeyGroupedBuildPreflightAndExecution()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var partitioned = Optional.of(DistributionType.PARTITIONED);
        var replicated = Optional.of(DistributionType.REPLICATED);

        // Shape 1 (TPC-DS q14a s9/42/75): 3-key INTEGER INNER join over Project > Filter > FINAL > multi-input LOCAL HASH (sameIO=false).
        var pk1 = new Symbol(INTEGER, "pk1");
        var pk2 = new Symbol(INTEGER, "pk2");
        var pk3 = new Symbol(INTEGER, "pk3");
        var pId = new Symbol(BIGINT, "pid");
        var bk1 = new Symbol(INTEGER, "bk1");
        var bk2 = new Symbol(INTEGER, "bk2");
        var bk3 = new Symbol(INTEGER, "bk3");
        var state1 = new Symbol(BIGINT, "state1");
        var state2 = new Symbol(BIGINT, "state2");
        var cnt1 = new Symbol(BIGINT, "cnt1");
        var cnt2 = new Symbol(BIGINT, "cnt2");
        var probe = new RemoteSourceNode(new PlanNodeId("probe"), new PlanFragmentId("p"), ImmutableList.of(pId, pk1, pk2, pk3), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var in1a = new Symbol(INTEGER, "in1a");
        var in1b = new Symbol(INTEGER, "in1b");
        var in1c = new Symbol(INTEGER, "in1c");
        var in1s1 = new Symbol(BIGINT, "in1s1");
        var in1s2 = new Symbol(BIGINT, "in1s2");
        var in2a = new Symbol(INTEGER, "in2a");
        var in2b = new Symbol(INTEGER, "in2b");
        var in2c = new Symbol(INTEGER, "in2c");
        var in2s1 = new Symbol(BIGINT, "in2s1");
        var in2s2 = new Symbol(BIGINT, "in2s2");
        var remote1 = new RemoteSourceNode(new PlanNodeId("r1"), new PlanFragmentId("f1"), ImmutableList.of(in1a, in1b, in1c, in1s1, in1s2), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var remote2 = new RemoteSourceNode(new PlanNodeId("r2"), new PlanFragmentId("f2"), ImmutableList.of(in2a, in2b, in2c, in2s1, in2s2), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var buildKeys = ImmutableList.of(bk1, bk2, bk3);
        var exchangeOut = ImmutableList.of(bk1, bk2, bk3, state1, state2);
        var multiExchange = new ExchangeNode(
                new PlanNodeId("multi_hash"),
                REPARTITION,
                LOCAL,
                new PartitioningScheme(Partitioning.create(FIXED_HASH_DISTRIBUTION, buildKeys), exchangeOut),
                ImmutableList.of(remote1, remote2),
                ImmutableList.of(remote1.getOutputSymbols(), remote2.getOutputSymbols()),
                Optional.empty());
        var countBool = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of(BOOLEAN));
        var finalAgg = new AggregationNode(
                new PlanNodeId("final_agg"),
                multiExchange,
                ImmutableMap.of(
                        cnt1, new Aggregation(countBool, ImmutableList.of(state1.toSymbolReference()), false, Optional.empty(), Optional.empty(), Optional.empty()),
                        cnt2, new Aggregation(countBool, ImmutableList.of(state2.toSymbolReference()), false, Optional.empty(), Optional.empty(), Optional.empty())),
                singleGroupingSet(buildKeys),
                ImmutableList.of(),
                Step.FINAL,
                Optional.empty());
        var having = new FilterNode(
                new PlanNodeId("having"),
                finalAgg,
                and(
                        comparison(GREATER_THAN_OR_EQUAL, cnt1.toSymbolReference(), new Constant(BIGINT, 1L)),
                        comparison(GREATER_THAN_OR_EQUAL, cnt2.toSymbolReference(), new Constant(BIGINT, 1L))));
        var projectedBuild = new ProjectNode(new PlanNodeId("proj_build"), having, Assignments.identity(buildKeys));
        var df1 = new DynamicFilterId("df1");
        var df2 = new DynamicFilterId("df2");
        var df3 = new DynamicFilterId("df3");
        var threeCriteria = ImmutableList.of(new EquiJoinClause(pk1, bk1), new EquiJoinClause(pk2, bk2), new EquiJoinClause(pk3, bk3));
        var threeFilters = ImmutableMap.of(df1, bk1, df2, bk2, df3, bk3);
        var multiJoin = builder.join(INNER, probe, projectedBuild, threeCriteria, ImmutableList.of(pId), ImmutableList.of(), Optional.empty(), partitioned, threeFilters);

        // Execute Shape 1 end-to-end: group (1, 2, 3) passes both counts >= 1 across the 2 inputs; group (4, 5, 6) fails cnt2 == 0.
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment(multiJoin, FIXED_HASH_DISTRIBUTION, ImmutableList.of())), buffer);
            assertThat(plan.pipelines().get(2).getDriverInstances()).hasValue(4);
            runRemoteInput(task, plan.pipelines().get(0), new Page(
                    createIntsBlock(1, 4),
                    createIntsBlock(2, 5),
                    createIntsBlock(3, 6),
                    createLongsBlock(1L, 2L),
                    createLongsBlock(0L, 0L)));
            runRemoteInput(task, plan.pipelines().get(1), new Page(
                    createIntsBlock(1),
                    createIntsBlock(2),
                    createIntsBlock(3),
                    createLongsBlock(0L),
                    createLongsBlock(1L)));
            run(task, plan.pipelines().get(2));
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEqualTo(ImmutableMap.of(
                    df1, Domain.singleValue(INTEGER, 1L),
                    df2, Domain.singleValue(INTEGER, 2L),
                    df3, Domain.singleValue(INTEGER, 3L)));
            runRemoteInput(task, plan.pipelines().getLast(), new Page(
                    createLongsBlock(100L, 200L, 300L),
                    createIntsBlock(1, 4, 1),
                    createIntsBlock(2, 5, 2),
                    createIntsBlock(3, 6, 9)));
            List<List<?>> rows = toMaterializedResult(ImmutableList.of(BIGINT), pages(buffer)).getMaterializedRows().stream()
                    .<List<?>>map(MaterializedRow::getFields)
                    .toList();
            assertThat(rows).containsExactly(List.of(100L));
            assertClosed(task, buffer, plan.pipelines());
        }

        // Shape 2 (TPC-DS q14b s1): 2-key INTEGER INNER join with Project > Filter > CrossJoin > FINAL on BOTH probe and build.
        var countStar = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of());
        var leftK1 = new Symbol(INTEGER, "lk1");
        var leftK2 = new Symbol(INTEGER, "lk2");
        var leftState = new Symbol(BIGINT, "lstate");
        var leftCnt = new Symbol(BIGINT, "lcnt");
        var leftThreshold = new Symbol(BIGINT, "lthr");
        var leftRemote = new RemoteSourceNode(new PlanNodeId("lrem"), new PlanFragmentId("lf"), ImmutableList.of(leftK1, leftK2, leftState), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var leftHash = partitionedExchange(new PlanNodeId("lhash"), LOCAL, leftRemote, ImmutableList.of(leftK1, leftK2));
        var leftFinal = new AggregationNode(
                new PlanNodeId("lfinal"),
                leftHash,
                ImmutableMap.of(leftCnt, new Aggregation(countStar, ImmutableList.of(leftState.toSymbolReference()), false, Optional.empty(), Optional.empty(), Optional.empty())),
                singleGroupingSet(ImmutableList.of(leftK1, leftK2)),
                ImmutableList.of(),
                Step.FINAL,
                Optional.empty());
        var leftBroadcast = gatheringExchange(new PlanNodeId("lgather"), LOCAL, new RemoteSourceNode(new PlanNodeId("lrep"), new PlanFragmentId("lt"), ImmutableList.of(leftThreshold), Optional.empty(), REPLICATE, RetryPolicy.NONE));
        var leftCross = builder.join(new PlanNodeId("lcross"), INNER, leftFinal, leftBroadcast, ImmutableList.of(), leftFinal.getOutputSymbols(), ImmutableList.of(leftThreshold), Optional.empty(), replicated, ImmutableMap.of());
        var leftFilter = new FilterNode(new PlanNodeId("lfilt"), leftCross, comparison(LESS_THAN, leftThreshold.toSymbolReference(), leftCnt.toSymbolReference()));
        var leftTag = new Symbol(VARCHAR, "ltag");
        var leftProj = new ProjectNode(new PlanNodeId("lproj"), leftFilter, Assignments.builder()
                .put(leftTag, new Constant(VARCHAR, utf8Slice("store")))
                .putIdentities(ImmutableList.of(leftK1, leftK2, leftCnt))
                .build());

        var rightK1 = new Symbol(INTEGER, "rk1");
        var rightK2 = new Symbol(INTEGER, "rk2");
        var rightState = new Symbol(BIGINT, "rstate");
        var rightCnt = new Symbol(BIGINT, "rcnt");
        var rightThreshold = new Symbol(BIGINT, "rthr");
        var rightRemote = new RemoteSourceNode(new PlanNodeId("rrem"), new PlanFragmentId("rf"), ImmutableList.of(rightK1, rightK2, rightState), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var rightHash = partitionedExchange(new PlanNodeId("rhash"), LOCAL, rightRemote, ImmutableList.of(rightK1, rightK2));
        var rightFinal = new AggregationNode(
                new PlanNodeId("rfinal"),
                rightHash,
                ImmutableMap.of(rightCnt, new Aggregation(countStar, ImmutableList.of(rightState.toSymbolReference()), false, Optional.empty(), Optional.empty(), Optional.empty())),
                singleGroupingSet(ImmutableList.of(rightK1, rightK2)),
                ImmutableList.of(),
                Step.FINAL,
                Optional.empty());
        var rightBroadcast = gatheringExchange(new PlanNodeId("rgather"), LOCAL, new RemoteSourceNode(new PlanNodeId("rrep"), new PlanFragmentId("rt"), ImmutableList.of(rightThreshold), Optional.empty(), REPLICATE, RetryPolicy.NONE));
        var rightCross = builder.join(new PlanNodeId("rcross"), INNER, rightFinal, rightBroadcast, ImmutableList.of(), rightFinal.getOutputSymbols(), ImmutableList.of(rightThreshold), Optional.empty(), replicated, ImmutableMap.of());
        var rightFilter = new FilterNode(new PlanNodeId("rfilt"), rightCross, comparison(LESS_THAN, rightThreshold.toSymbolReference(), rightCnt.toSymbolReference()));
        var rightProj = new ProjectNode(new PlanNodeId("rproj"), rightFilter, Assignments.identity(ImmutableList.of(rightK1, rightK2, rightCnt)));

        var crossGroupedJoin = builder.join(
                INNER,
                leftProj,
                rightProj,
                ImmutableList.of(new EquiJoinClause(leftK1, rightK1), new EquiJoinClause(leftK2, rightK2)),
                ImmutableList.of(leftK1, leftCnt),
                ImmutableList.of(rightCnt),
                Optional.empty(),
                partitioned,
                ImmutableMap.of(df1, rightK1, df2, rightK2));
        // A join on one of the grouping keys takes the same probe, and hashes its build again
        var oneKeyCrossGroupedJoin = builder.join(
                INNER,
                leftProj,
                partitionedExchange(new PlanNodeId("one_key_hash"), LOCAL, rightProj, ImmutableList.of(rightK1)),
                ImmutableList.of(new EquiJoinClause(leftK1, rightK1)),
                ImmutableList.of(leftK1, leftCnt),
                ImmutableList.of(rightCnt),
                Optional.empty(),
                partitioned,
                ImmutableMap.of(df1, rightK1));
        for (var join : ImmutableList.of(crossGroupedJoin, oneKeyCrossGroupedJoin)) {
            try (var executor = newSingleThreadScheduledExecutor()) {
                var task = v2TaskContext(executor, executor, session);
                var buffer = outputBuffer(task);
                var plan = createTestingV2Planner().bind(task, prepared(task, fragment(join, FIXED_HASH_DISTRIBUTION, ImmutableList.of())), buffer);
                // Probe-first bind order: probe remote[0], probe broadcast remote[1] -> build[2], build remote[3], build broadcast remote[4] -> build[5], hash build[6] (4 drivers), probe[7].
                // The second hash of the one-key build adds a pipeline before the probe.
                assertThat(plan.pipelines()).hasSize(join == crossGroupedJoin ? 8 : 9);
                var builds = plan.pipelines().subList(6, plan.pipelines().size() - 1);
                assertThat(builds).allSatisfy(pipeline -> assertThat(pipeline.getDriverInstances()).hasValue(4));
                runRemoteInput(task, plan.pipelines().get(0), new Page(createIntsBlock(10, 20), createIntsBlock(1, 2), createLongsBlock(5L, 1L)));
                runRemoteInput(task, plan.pipelines().get(1), new Page(createLongsBlock(2L)));
                run(task, plan.pipelines().get(2));
                runRemoteInput(task, plan.pipelines().get(3), new Page(createIntsBlock(10, 20), createIntsBlock(1, 2), createLongsBlock(7L, 1L)));
                runRemoteInput(task, plan.pipelines().get(4), new Page(createLongsBlock(3L)));
                run(task, plan.pipelines().get(5));
                builds.forEach(pipeline -> run(task, pipeline));
                var domains = ImmutableMap.of(
                        df1, Domain.singleValue(INTEGER, 10L),
                        df2, Domain.singleValue(INTEGER, 1L));
                assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEqualTo(filterKeys(domains, join.getDynamicFilters()::containsKey));
                run(task, plan.pipelines().getLast());
                List<List<?>> rows = toMaterializedResult(ImmutableList.of(INTEGER, BIGINT, BIGINT), pages(buffer)).getMaterializedRows().stream()
                        .<List<?>>map(MaterializedRow::getFields)
                        .toList();
                assertThat(rows).containsExactly(List.of(10, 5L, 7L));
                assertClosed(task, buffer, plan.pipelines());
            }
        }

        // Without dynamic filters both INNER joins keep their grouped builds on every exchange reader, with nothing to publish
        for (var join : ImmutableList.of(multiJoin, crossGroupedJoin)) {
            var withoutFilters = fragment(join.withoutDynamicFilters(), FIXED_HASH_DISTRIBUTION, ImmutableList.of());
            assertThat(prepare(session, withoutFilters)).isInstanceOf(Prepared.class);
            assertThat(joinBindings(session, withoutFilters)).containsEntry(join.getId(), new JoinBinding(FIXED, Optional.empty(), Optional.empty()));
        }

        // Negative controls:
        // 1. Swapped hash key order [bk2, bk1, bk3] or subset [bk1, bk2] -> SINGLE -> declines at multi_hash.
        var swappedHash = new ExchangeNode(
                multiExchange.getId(),
                REPARTITION,
                LOCAL,
                new PartitioningScheme(Partitioning.create(FIXED_HASH_DISTRIBUTION, ImmutableList.of(bk2, bk1, bk3)), exchangeOut),
                multiExchange.getSources(),
                multiExchange.getInputs(),
                Optional.empty());
        var subsetHash = new ExchangeNode(
                multiExchange.getId(),
                REPARTITION,
                LOCAL,
                new PartitioningScheme(Partitioning.create(FIXED_HASH_DISTRIBUTION, ImmutableList.of(bk1, bk2)), exchangeOut),
                multiExchange.getSources(),
                multiExchange.getInputs(),
                Optional.empty());
        // 2. Non-identity projection on a join key above FINAL -> declines at multi_hash.
        var addInt = PLANNER_CONTEXT.getMetadata().resolveOperator(getCharVarcharCoercion(session), ADD, ImmutableList.of(INTEGER, INTEGER));
        var shiftedBuild = new ProjectNode(new PlanNodeId("shifted_build"), having, Assignments.builder()
                .put(bk1, new Call(addInt, ImmutableList.of(bk1.toSymbolReference(), new Constant(INTEGER, 1L))))
                .putIdentities(ImmutableList.of(bk2, bk3))
                .build());
        // 3. LEFT join stays untouched for both multi-input exchange and cross-join grouped builds (INNER-only boundary).
        var leftMulti = builder.join(LEFT, probe, projectedBuild, threeCriteria, ImmutableList.of(pId), ImmutableList.of(), Optional.empty(), partitioned, ImmutableMap.of());
        var leftCrossGrouped = builder.join(LEFT, leftProj, rightProj, ImmutableList.of(new EquiJoinClause(leftK1, rightK1), new EquiJoinClause(leftK2, rightK2)), ImmutableList.of(leftK1), ImmutableList.of(), Optional.empty(), partitioned, ImmutableMap.of());
        // 3b. Filtered multi-key INNER join over a grouped build still declines (only single-key INNER allows a join filter).
        var filteredMulti = builder.join(INNER, probe, projectedBuild, threeCriteria, ImmutableList.of(pId), ImmutableList.of(), Optional.of(comparison(GREATER_THAN, pId.toSymbolReference(), new Constant(BIGINT, 0L))), partitioned, threeFilters);
        // 4. Cross join carrying a dynamic filter on the grouped build -> declines (not FIXED).
        var dfCross = builder.join(new PlanNodeId("rcross_df"), INNER, rightFinal, rightBroadcast, ImmutableList.of(), rightFinal.getOutputSymbols(), ImmutableList.of(rightThreshold), Optional.empty(), replicated, ImmutableMap.of(new DynamicFilterId("cross_df"), rightThreshold));
        var dfCrossBuild = rightProj.replaceChildren(ImmutableList.of(rightFilter.replaceChildren(ImmutableList.of(dfCross))));
        for (var unsupportedInner : ImmutableList.of(
                multiJoin.replaceChildren(ImmutableList.of(probe, projectedBuild.replaceChildren(ImmutableList.of(having.replaceChildren(ImmutableList.of(finalAgg.replaceChildren(ImmutableList.of(swappedHash)))))))),
                multiJoin.replaceChildren(ImmutableList.of(probe, projectedBuild.replaceChildren(ImmutableList.of(having.replaceChildren(ImmutableList.of(finalAgg.replaceChildren(ImmutableList.of(subsetHash)))))))),
                multiJoin.replaceChildren(ImmutableList.of(probe, shiftedBuild)),
                filteredMulti,
                crossGroupedJoin.replaceChildren(ImmutableList.of(leftProj, dfCrossBuild)))) {
            assertThat(prepare(session, fragment(unsupportedInner, FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                    .isEqualTo(new Declined("Unsupported partitioned dynamic filter at " + unsupportedInner.getId()));
        }
        assertThat(prepare(session, fragment(leftMulti, FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                .isEqualTo(new Declined("Single stream required above exchange " + multiExchange.getId()));
        assertThat(prepare(session, fragment(leftCrossGrouped, FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                .isEqualTo(new Declined("Single stream required above exchange " + rightHash.getId()));

        // 5. Non-REPARTITION source inside multi-input exchange (1 REPARTITION + 1 REPLICATE) and bare REPLICATE build -> decline!
        var replicatedInput = new RemoteSourceNode(remote2.getId(), remote2.getSourceFragmentIds(), remote2.getOutputSymbols(), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var mixedExchange = new ExchangeNode(multiExchange.getId(), REPARTITION, LOCAL, multiExchange.getPartitioningScheme(), ImmutableList.of(remote1, replicatedInput), multiExchange.getInputs(), Optional.empty());
        var mixedJoin = multiJoin.replaceChildren(ImmutableList.of(probe, projectedBuild.replaceChildren(ImmutableList.of(having.replaceChildren(ImmutableList.of(finalAgg.replaceChildren(ImmutableList.of(mixedExchange))))))));
        assertThat(prepare(session, fragment(mixedJoin, FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                .isEqualTo(new Declined("Unsupported partitioned dynamic filter at " + mixedJoin.getId()));
        var bareReplicateBuild = gatheringExchange(new PlanNodeId("bare_rep_gather"), LOCAL, new RemoteSourceNode(new PlanNodeId("bare_rep"), new PlanFragmentId("br"), buildKeys, Optional.empty(), REPLICATE, RetryPolicy.NONE));
        var bareReplicateJoin = multiJoin.replaceChildren(ImmutableList.of(probe, bareReplicateBuild));
        assertThat(prepare(session, fragment(bareReplicateJoin, FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                .isEqualTo(new Declined("Unsupported JoinNode at " + bareReplicateJoin.getId()));
    }

    @Test
    void testDecimalReplicatedJoinPreflightAndExecution()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var longDecimal = createDecimalType(38, 4);
        var shortDecimal = createDecimalType(10, 2);
        var wrongScale = createDecimalType(38, 2);
        var probeKey = new Symbol(longDecimal, "probe_rev");
        var buildKey = new Symbol(longDecimal, "build_rev");
        var shortProbeKey = new Symbol(shortDecimal, "short_probe");
        var shortBuildKey = new Symbol(shortDecimal, "short_build");
        var wrongScaleKey = new Symbol(wrongScale, "wrong_scale");
        var probeId = new Symbol(BIGINT, "probe_id");
        var buildId = new Symbol(BIGINT, "build_id");
        var probe = new RemoteSourceNode(
                new PlanNodeId("probe"),
                new PlanFragmentId("probe_stage"),
                ImmutableList.of(probeId, probeKey, shortProbeKey, wrongScaleKey),
                Optional.empty(),
                REPARTITION,
                RetryPolicy.NONE);
        var remoteBuild = new RemoteSourceNode(
                new PlanNodeId("build"),
                new PlanFragmentId("build_stage"),
                ImmutableList.of(buildId, buildKey, shortBuildKey),
                Optional.empty(),
                REPLICATE,
                RetryPolicy.NONE);
        var gatherBuild = gatheringExchange(new PlanNodeId("build_gather"), LOCAL, remoteBuild);
        var replicated = Optional.of(DistributionType.REPLICATED);
        var longJoin = builder.join(INNER, probe, gatherBuild, ImmutableList.of(new EquiJoinClause(probeKey, buildKey)), ImmutableList.of(probeId), ImmutableList.of(buildId), Optional.empty(), replicated, ImmutableMap.of());
        var shortJoin = builder.join(INNER, probe, gatherBuild, ImmutableList.of(new EquiJoinClause(shortProbeKey, shortBuildKey)), ImmutableList.of(probeId), ImmutableList.of(buildId), Optional.empty(), replicated, ImmutableMap.of());

        // A PARTITIONED or LEFT DECIMAL join, and a replicated one with its own filter, a filter over both sides, or a
        // build from two stages, take the routes of the other supported key types. Negative controls: mismatched
        // scale/precision, a filter over the probe alone, and a filter of its own on a build only labeled replicated.
        var repartitionBuild = gatheringExchange(new PlanNodeId("rep_gather"), LOCAL, new RemoteSourceNode(new PlanNodeId("rb"), new PlanFragmentId("rbs"), remoteBuild.getOutputSymbols(), Optional.empty(), REPARTITION, RetryPolicy.NONE));
        var multiFragBuild = gatheringExchange(new PlanNodeId("mf_gather"), LOCAL, new RemoteSourceNode(new PlanNodeId("mfb"), ImmutableList.of(new PlanFragmentId("a"), new PlanFragmentId("b")), remoteBuild.getOutputSymbols(), Optional.empty(), REPLICATE, RetryPolicy.NONE));
        var residual = comparison(LESS_THAN, probeId.toSymbolReference(), buildId.toSymbolReference());
        var probeOnly = comparison(LESS_THAN, probeId.toSymbolReference(), new Constant(BIGINT, 5L));
        var ownFilter = ImmutableMap.of(new DynamicFilterId("df"), buildKey);
        for (var supported : ImmutableList.of(
                longJoin.withDistributionType(DistributionType.PARTITIONED),
                builder.join(LEFT, probe, gatherBuild, ImmutableList.of(new EquiJoinClause(probeKey, buildKey)), ImmutableList.of(probeId), ImmutableList.of(buildId), Optional.empty(), replicated, ImmutableMap.of()),
                builder.join(INNER, probe, gatherBuild, ImmutableList.of(new EquiJoinClause(probeKey, buildKey)), ImmutableList.of(probeId), ImmutableList.of(buildId), Optional.empty(), replicated, ownFilter),
                builder.join(INNER, probe, gatherBuild, ImmutableList.of(new EquiJoinClause(probeKey, buildKey)), ImmutableList.of(probeId), ImmutableList.of(buildId), Optional.of(residual), replicated, ImmutableMap.of()),
                builder.join(INNER, probe, gatherBuild, ImmutableList.of(new EquiJoinClause(probeKey, buildKey)), ImmutableList.of(probeId), ImmutableList.of(buildId), Optional.of(probeOnly), replicated, ImmutableMap.of()),
                longJoin.replaceChildren(ImmutableList.of(probe, multiFragBuild)))) {
            assertThat(prepare(session, fragment(supported, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);
        }
        for (var invalid : ImmutableList.of(
                builder.join(INNER, probe, gatherBuild, ImmutableList.of(new EquiJoinClause(wrongScaleKey, buildKey)), ImmutableList.of(probeId), ImmutableList.of(buildId), Optional.empty(), replicated, ImmutableMap.of()),
                builder.join(INNER, probe, gatherBuild, ImmutableList.of(new EquiJoinClause(shortProbeKey, buildKey)), ImmutableList.of(probeId), ImmutableList.of(buildId), Optional.empty(), replicated, ImmutableMap.of()),
                builder.join(INNER, probe, repartitionBuild, ImmutableList.of(new EquiJoinClause(probeKey, buildKey)), ImmutableList.of(probeId), ImmutableList.of(buildId), Optional.empty(), replicated, ownFilter))) {
            assertThat(prepare(session, fragment(invalid, FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                    .isEqualTo(new Declined("Unsupported JoinNode at " + invalid.getId()));
        }

        // Execute long decimal (38,4) with positive, negative, duplicate, and NULL keys, plus empty build.
        var longBuildRows = rowPagesBuilder(remoteBuild.getOutputSymbols().stream().map(Symbol::type).toList())
                .row(100L, new BigDecimal("123456789012345678901234.5678"), new BigDecimal("12.34"))
                .row(101L, new BigDecimal("-0.0001"), new BigDecimal("-5.00"))
                .row(102L, null, null)
                .row(103L, new BigDecimal("123456789012345678901234.5678"), new BigDecimal("12.34"))
                .build();
        var longProbeRows = rowPagesBuilder(probe.getOutputSymbols().stream().map(Symbol::type).toList())
                .row(1L, new BigDecimal("123456789012345678901234.5678"), new BigDecimal("12.34"), new BigDecimal("1.00"))
                .row(2L, new BigDecimal("-0.0001"), new BigDecimal("-5.00"), new BigDecimal("1.00"))
                .row(3L, null, null, new BigDecimal("1.00"))
                .row(4L, new BigDecimal("999.0000"), new BigDecimal("99.99"), new BigDecimal("1.00"))
                .build();
        for (var join : ImmutableList.of(longJoin, shortJoin)) {
            try (var executor = newSingleThreadScheduledExecutor()) {
                var task = v2TaskContext(executor, executor, session);
                var buffer = outputBuffer(task);
                var plan = createTestingV2Planner().bind(task, prepared(task, fragment(join, FIXED_HASH_DISTRIBUTION, ImmutableList.of())), buffer);
                assertThat(plan.pipelines().get(1).getDriverInstances()).hasValue(1);
                runRemoteInput(task, plan.pipelines().getFirst(), getOnlyElement(longBuildRows));
                run(task, plan.pipelines().get(1));
                runRemoteInput(task, plan.pipelines().getLast(), getOnlyElement(longProbeRows));
                assertThat(joinPairs(buffer)).containsExactlyInAnyOrder(
                        List.of(1L, 100L),
                        List.of(1L, 103L),
                        List.of(2L, 101L));
                assertClosed(task, buffer, plan.pipelines());
            }
        }
        // Empty build produces zero rows cleanly.
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment(longJoin, FIXED_HASH_DISTRIBUTION, ImmutableList.of())), buffer);
            runRemoteInput(task, plan.pipelines().getFirst());
            run(task, plan.pipelines().get(1));
            runRemoteInput(task, plan.pipelines().getLast(), getOnlyElement(longProbeRows));
            assertThat(joinPairs(buffer)).isEmpty();
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    @Test
    void testLeftJoinPreflight()
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var key = new Symbol(BIGINT, "build_key");
        var probeInteger = new Symbol(INTEGER, "probe_integer");
        var buildInteger = new Symbol(INTEGER, "build_integer");
        var probeArray = new Symbol(new ArrayType(BIGINT), "probe_array");
        var buildArray = new Symbol(new ArrayType(BIGINT), "build_array");
        var probe = new RemoteSourceNode(new PlanNodeId("probe"), new PlanFragmentId("probe"), ImmutableList.of(FIRST, SYMBOL, probeInteger, probeArray), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var remote = new RemoteSourceNode(new PlanNodeId("build"), new PlanFragmentId("build"), ImmutableList.of(SECOND, key, buildInteger, buildArray), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var build = gatheringExchange(new PlanNodeId("gather"), LOCAL, remote);
        var clause = new EquiJoinClause(FIRST, key);
        var distribution = DistributionType.PARTITIONED;
        var join = builder.join(LEFT, distribution, probe, build, clause);
        assertThat(prepare(session, fragment(join))).isInstanceOf(Prepared.class);
        // A probe that scans its rows, as a join colocated with the probe table's buckets plans it
        var scan = builder.tableScan(table -> table.setNodeId(TABLE_SCAN_NODE_ID).setSymbols(probe.getOutputSymbols()).setAssignmentsForSymbols(probe.getOutputSymbols()));
        assertThat(prepare(session, fragment(join.replaceChildren(ImmutableList.of(scan, build)), FIXED_HASH_DISTRIBUTION, ImmutableList.of(scan.getId()))))
                .isInstanceOf(Prepared.class);

        var parallel = partitionedExchange(build.getId(), LOCAL, remote, ImmutableList.of(key));
        var replicated = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), remote.getOutputSymbols(), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var residual = comparison(LESS_THAN, SYMBOL.toSymbolReference(), SECOND.toSymbolReference());
        var nestedKey = new Symbol(BIGINT, "nested_key");
        var nestedBuild = gatheringExchange(
                new PlanNodeId("nested_gather"),
                LOCAL,
                new RemoteSourceNode(new PlanNodeId("nested_build"), new PlanFragmentId("nested"), ImmutableList.of(nestedKey), Optional.empty(), REPARTITION, RetryPolicy.NONE));
        var nested = builder.join(INNER, distribution, probe, nestedBuild, new EquiJoinClause(FIRST, nestedKey));
        var numbered = new AssignUniqueId(new PlanNodeId("unique"), probe, new Symbol(BIGINT, "unique"));
        var grouped = new AggregationNode(
                new PlanNodeId("grouped"),
                partitionedExchange(new PlanNodeId("probe_hash"), LOCAL, probe, ImmutableList.of(FIRST)),
                ImmutableMap.of(),
                singleGroupingSet(ImmutableList.of(FIRST)),
                ImmutableList.of(),
                Step.FINAL,
                Optional.empty());
        // A plain key-hashed build, a second BIGINT key, an INTEGER key alone or beside a BIGINT
        // one, a deterministic filter, and a probe that is itself a join, numbers its rows, or
        // groups them over an exchange hashing the key, as TPC-H Q17, Q20 and Q21 and TPC-DS Q72
        // plan them. A probe read through a window keeps each row in its task, since a window
        // emits exactly its input rows.
        var item = new Symbol(INTEGER, "item");
        var running = runningTotals(session, "probe_window", item, new Symbol(DATE, "date"), new Symbol(BIGINT, "running"));
        var random = new Call(PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "random", ImmutableList.of()), ImmutableList.of());
        var nondeterministic = comparison(LESS_THAN, random, new Constant(DOUBLE, 0.5));
        for (var supported : ImmutableList.of(
                join.replaceChildren(ImmutableList.of(probe, parallel)),
                builder.join(LEFT, distribution, probe, build, clause, new EquiJoinClause(SYMBOL, SECOND)),
                builder.join(LEFT, distribution, probe, build, new EquiJoinClause(probeInteger, buildInteger)),
                builder.join(LEFT, distribution, probe, build, clause, new EquiJoinClause(probeInteger, buildInteger)),
                builder.join(LEFT, probe, build, residual, clause).withDistributionType(distribution),
                builder.join(LEFT, probe, build, nondeterministic, clause).withDistributionType(distribution),
                builder.join(RIGHT, probe, build, nondeterministic, clause).withDistributionType(distribution),
                builder.join(LEFT, distribution, nested, build, clause),
                builder.join(LEFT, distribution, numbered, build, clause),
                builder.join(LEFT, distribution, grouped, build, clause),
                builder.join(LEFT, distribution, running, build, new EquiJoinClause(item, buildInteger)),
                builder.join(RIGHT, distribution, probe, build, clause))) {
            assertThat(prepare(session, fragment(supported))).isInstanceOf(Prepared.class);
        }
        // A filter holding a dynamic filter, a probe whose rows reach every task
        // or one task, and a global aggregation, which emits a row in every task, do not
        var replicatedProbe = new RemoteSourceNode(probe.getId(), probe.getSourceFragmentIds(), probe.getOutputSymbols(), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var gatheredProbe = new RemoteSourceNode(probe.getId(), probe.getSourceFragmentIds(), probe.getOutputSymbols(), Optional.empty(), GATHER, RetryPolicy.NONE);
        var total = new Symbol(BIGINT, "total");
        var count = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of());
        var global = new AggregationNode(new PlanNodeId("global"), probe, ImmutableMap.of(total, aggregate(count)), globalAggregation(), ImmutableList.of(), Step.SINGLE, Optional.empty());
        for (var unsupported : ImmutableList.of(
                builder.join(LEFT, distribution, probe, build, new EquiJoinClause(FIRST, buildInteger)),
                builder.join(LEFT, distribution, probe, build, new EquiJoinClause(probeInteger, key)),
                builder.join(LEFT, distribution, probe, build, clause, new EquiJoinClause(probeArray, buildArray)),
                builder.join(LEFT, probe, build, clause),
                builder.join(LEFT, probe, build, and(residual, marker(DYNAMIC_FILTER_SOURCE_ID, SYMBOL)), clause).withDistributionType(distribution),
                builder.join(LEFT, distribution, replicatedProbe, build, clause),
                builder.join(LEFT, distribution, gatheredProbe, build, clause),
                builder.join(LEFT, distribution, global, build, new EquiJoinClause(total, key)),
                builder.join(
                        LEFT,
                        probe,
                        build,
                        ImmutableList.of(clause),
                        ImmutableList.of(FIRST),
                        ImmutableList.of(SECOND),
                        Optional.empty(),
                        Optional.of(distribution),
                        ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, key)),
                join.replaceChildren(ImmutableList.of(probe, build.replaceChildren(ImmutableList.of(replicated)))),
                join.replaceChildren(ImmutableList.of(new ValuesNode(probe.getId(), probe.getOutputSymbols()), build)))) {
            assertThat(prepare(session, fragment(unsupported))).isEqualTo(new Declined("Unsupported JoinNode at " + unsupported.getId()));
        }
        // Broadcast LEFT joins run in single-node fragments or multi-task fragments with a replicated build and partitioned probe;
        // a multi-task REPLICATED join with a non-replicated build still declines.
        var replicatedBuild = build.replaceChildren(ImmutableList.of(replicated));
        var partialTopN = new TopNNode(new PlanNodeId("topn"), scan, 2, new OrderingScheme(ImmutableList.of(FIRST), ImmutableMap.of(FIRST, ASC_NULLS_LAST)), TopNNode.Step.PARTIAL);
        assertThat(prepare(session, fragment(builder.join(LEFT, DistributionType.REPLICATED, new ValuesNode(probe.getId(), probe.getOutputSymbols()), new ValuesNode(build.getId(), build.getOutputSymbols()), clause)))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(builder.join(LEFT, DistributionType.REPLICATED, partialTopN, replicatedBuild, clause), SOURCE_DISTRIBUTION, ImmutableList.of(scan.getId())))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(join.withDistributionType(DistributionType.REPLICATED), FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isEqualTo(new Declined("Unsupported JoinNode at " + join.getId()));
        // TopNNode in readsPartitionedRows also admits a FULL join whose probe is a partial TopN over repartitioned rows.
        var probeTopN = new TopNNode(new PlanNodeId("probe_topn"), probe, 2, new OrderingScheme(ImmutableList.of(FIRST), ImmutableMap.of(FIRST, ASC_NULLS_LAST)), TopNNode.Step.PARTIAL);
        assertThat(prepare(session, fragment(builder.join(FULL, distribution, probeTopN, build, clause), FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);
        // A build that is neither one stream nor hashed on the keys declines where it plans
        assertThat(prepare(session, fragment(join.replaceChildren(ImmutableList.of(probe, remote)))))
                .isEqualTo(new Declined("Single stream required above remote source " + remote.getId()));
    }

    @Test
    void testCompositeLeftJoinPreflight()
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var item = new Symbol(INTEGER, "item");
        var ticket = new Symbol(INTEGER, "ticket");
        var buyer = new Symbol(INTEGER, "buyer");
        var returnedItem = new Symbol(INTEGER, "returned_item");
        var returnedTicket = new Symbol(INTEGER, "returned_ticket");
        var returnedBuyer = new Symbol(INTEGER, "returned_buyer");
        var store = new Symbol(INTEGER, "store");
        var returnedStore = new Symbol(INTEGER, "returned_store");
        var probeArray = new Symbol(new ArrayType(BIGINT), "probe_array");
        var buildArray = new Symbol(new ArrayType(BIGINT), "build_array");
        var probe = new RemoteSourceNode(new PlanNodeId("probe"), new PlanFragmentId("probe"), ImmutableList.of(item, ticket, buyer, FIRST, store, probeArray), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var remote = new RemoteSourceNode(new PlanNodeId("build"), new PlanFragmentId("build"), ImmutableList.of(returnedItem, returnedTicket, returnedBuyer, SECOND, returnedStore, buildArray), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var build = gatheringExchange(new PlanNodeId("gather"), LOCAL, remote);
        var first = new EquiJoinClause(ticket, returnedTicket);
        var second = new EquiJoinClause(item, returnedItem);
        var distribution = DistributionType.PARTITIONED;
        var join = builder.join(LEFT, distribution, probe, build, first, second);
        assertThat(prepare(session, fragment(join))).isInstanceOf(Prepared.class);

        var parallel = partitionedExchange(build.getId(), LOCAL, remote, ImmutableList.of(returnedTicket, returnedItem));
        var replicated = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), remote.getOutputSymbols(), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var gathered = new RemoteSourceNode(probe.getId(), probe.getSourceFragmentIds(), probe.getOutputSymbols(), Optional.empty(), GATHER, RetryPolicy.NONE);
        var ambiguous = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), ImmutableList.of(returnedItem, returnedTicket, returnedBuyer, SECOND, returnedStore, buildArray, returnedTicket), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var residual = comparison(LESS_THAN, FIRST.toSymbolReference(), SECOND.toSymbolReference());
        var third = new EquiJoinClause(buyer, returnedBuyer);
        // Three keys, a build hashed on the keys in order, and a filter, as TPC-DS Q78 plans them,
        // two probe keys that compare with one build key, and keys of two types
        for (var supported : ImmutableList.of(
                builder.join(LEFT, distribution, probe, build, first, second, third),
                join.replaceChildren(ImmutableList.of(probe, parallel)),
                builder.join(LEFT, probe, build, residual, first, second).withDistributionType(distribution),
                builder.join(LEFT, distribution, probe, build, first, new EquiJoinClause(item, returnedTicket)),
                builder.join(LEFT, distribution, probe, build, first, new EquiJoinClause(FIRST, SECOND)),
                builder.join(RIGHT, distribution, probe, build, first, second),
                builder.join(INNER, distribution, probe, build, first, second))) {
            assertThat(prepare(session, fragment(supported))).isInstanceOf(Prepared.class);
        }
        for (var unsupported : ImmutableList.of(
                builder.join(LEFT, distribution, probe, build, first, second, third, new EquiJoinClause(store, returnedStore)),
                builder.join(LEFT, distribution, probe, build, first, new EquiJoinClause(ticket, returnedItem)),
                builder.join(LEFT, distribution, probe, build, first, new EquiJoinClause(item, SECOND)),
                builder.join(LEFT, distribution, probe, build, first, new EquiJoinClause(FIRST, returnedItem)),
                builder.join(LEFT, distribution, probe, build, first, new EquiJoinClause(probeArray, buildArray)),
                builder.join(LEFT, probe, build, first, second),
                builder.join(LEFT, probe, build, join.getCriteria(), join.getLeftOutputSymbols(), join.getRightOutputSymbols(), Optional.empty(), Optional.of(distribution), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, returnedTicket)),
                join.replaceChildren(ImmutableList.of(probe, build.replaceChildren(ImmutableList.of(replicated)))),
                join.replaceChildren(ImmutableList.of(probe, build.replaceChildren(ImmutableList.of(ambiguous)))),
                join.replaceChildren(ImmutableList.of(gathered, build)))) {
            assertThat(prepare(session, fragment(unsupported))).isEqualTo(new Declined("Unsupported JoinNode at " + unsupported.getId()));
        }
        assertThat(prepare(session, fragment(join.withDistributionType(DistributionType.REPLICATED), FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                .isEqualTo(new Declined("Unsupported JoinNode at " + join.getId()));
        // A build hashed on the keys in another order, or not at all, is not one stream
        var reordered = partitionedExchange(build.getId(), LOCAL, remote, ImmutableList.of(returnedItem, returnedTicket));
        assertThat(prepare(session, fragment(join.replaceChildren(ImmutableList.of(probe, reordered)))))
                .isEqualTo(new Declined("Single stream required above exchange " + build.getId()));
        assertThat(prepare(session, fragment(join.replaceChildren(ImmutableList.of(probe, remote)))))
                .isEqualTo(new Declined("Single stream required above remote source " + remote.getId()));
        for (var inputs : ImmutableList.of(
                ImmutableList.of(returnedItem, returnedItem, returnedBuyer, SECOND, returnedStore, buildArray),
                ImmutableList.of(SECOND, returnedTicket, returnedBuyer, returnedItem, returnedStore, buildArray))) {
            var invalid = new ExchangeNode(build.getId(), GATHER, LOCAL, build.getPartitioningScheme(), build.getSources(), ImmutableList.of(inputs), Optional.empty());
            assertThat(prepare(session, fragment(join.replaceChildren(ImmutableList.of(probe, invalid))))).isEqualTo(new Declined("Unsupported JoinNode at " + join.getId()));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCompositeLeftJoinChannels(boolean remap)
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var amount = createDecimalType(7, 2);
        var date = new Symbol(INTEGER, "date");
        var warehouse = new Symbol(INTEGER, "warehouse");
        var item = new Symbol(INTEGER, "item");
        var ticket = new Symbol(INTEGER, "ticket");
        var price = new Symbol(amount, "price");
        var returnedItem = new Symbol(INTEGER, "returned_item");
        var returnedTicket = new Symbol(INTEGER, "returned_ticket");
        var refund = new Symbol(amount, "refund");
        var probe = new RemoteSourceNode(new PlanNodeId("probe"), new PlanFragmentId("probe"), ImmutableList.of(date, warehouse, item, ticket, price), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var layout = ImmutableList.of(returnedItem, returnedTicket, refund);
        var inputs = remap ? ImmutableList.of(new Symbol(INTEGER, "i"), new Symbol(INTEGER, "t"), new Symbol(amount, "r")) : layout;
        var remote = new RemoteSourceNode(new PlanNodeId("build"), new PlanFragmentId("build"), remap ? inputs.reversed() : inputs, Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var single = new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), layout);
        var build = new ExchangeNode(new PlanNodeId("gather"), GATHER, LOCAL, single, ImmutableList.of(remote), ImmutableList.of(inputs), Optional.empty());
        // Lookup uses probe channels [3, 2] and build channels [1, 0] after the gather.
        var join = builder.join(
                LEFT,
                probe,
                build,
                ImmutableList.of(new EquiJoinClause(ticket, returnedTicket), new EquiJoinClause(item, returnedItem)),
                ImmutableList.of(warehouse, price),
                ImmutableList.of(refund),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of());
        var output = new PartitioningScheme(Partitioning.create(FIXED_HASH_DISTRIBUTION, ImmutableList.of(warehouse)), join.getOutputSymbols());
        var fragment = fragment(join, output, FIXED_HASH_DISTRIBUTION, ImmutableList.of())
                .withOutputPartitioning(Optional.of(new int[] {0, 0}), OptionalInt.empty(), false);
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var pipelines = createTestingV2Planner().bind(task, prepared(task, fragment), buffer).pipelines();
            assertThat(pipelines).extracting(pipeline -> pipeline.getDriverInstances().orElseThrow()).containsExactly(4, 1, 4);
            var input = pipelines.getFirst();
            var publisher = pipelines.get(1);
            var readers = pipelines.getLast();
            assertThat(readers.sink().name()).isEqualTo("PartitionedOutputSink");
            var returns = new Page(
                    createIntsBlock(17, 17, 18, null, 17, 7),
                    createIntsBlock(7, 7, 8, 7, null, 17),
                    createShortDecimalsBlock("1.01", null, "2.03", "3.04", "3.05", "9.99"));
            runRemoteInput(task, input, remap ? returns.getColumns(2, 1, 0) : returns);
            assertThat(run(task, publisher)).containsExactly(6);
            runRemoteInput(task, readers, new Page(
                    createIntsBlock(1, 2, 3, 4, 5, 6, 7),
                    createIntsBlock(11, 12, 13, 14, 15, 16, 17),
                    createIntsBlock(17, 18, 17, 18, null, 17, 7),
                    createIntsBlock(7, 7, 8, 8, 7, null, 17),
                    createShortDecimalsBlock("10.00", "11.00", "12.00", "13.00", "14.00", "15.00", "16.00")));
            var rows = toMaterializedResult(ImmutableList.of(INTEGER, amount, amount), pages(buffer)).getMaterializedRows();
            assertClosed(task, buffer, pipelines);
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEmpty();
            assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
            assertThat(task.getQueryContext().getMemoryPool().getReservedRevocableBytes()).isZero();
            assertThat(rows).satisfiesExactlyInAnyOrder(
                    row -> assertThat(row.getFields()).containsExactly(11, decimal("10.00", amount), decimal("1.01", amount)),
                    row -> assertThat(row.getFields()).containsExactly(11, decimal("10.00", amount), null),
                    row -> assertThat(row.getFields()).containsExactly(12, decimal("11.00", amount), null),
                    row -> assertThat(row.getFields()).containsExactly(13, decimal("12.00", amount), null),
                    row -> assertThat(row.getFields()).containsExactly(14, decimal("13.00", amount), decimal("2.03", amount)),
                    row -> assertThat(row.getFields()).containsExactly(15, decimal("14.00", amount), null),
                    row -> assertThat(row.getFields()).containsExactly(16, decimal("15.00", amount), null),
                    row -> assertThat(row.getFields()).containsExactly(17, decimal("16.00", amount), decimal("9.99", amount)));
        }
    }

    @Test
    void testFullJoinPreflight()
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var distribution = DistributionType.PARTITIONED;
        var count = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of());
        var total = new Symbol(BIGINT, "total");

        // TPC-DS Q97 compares the customer and item pairs two channels sold, each grouped over an
        // exchange hashing the pair, and counts a projection of the joined pairs
        var customer = new Symbol(INTEGER, "customer");
        var item = new Symbol(INTEGER, "item");
        var catalogCustomer = new Symbol(INTEGER, "catalog_customer");
        var catalogItem = new Symbol(INTEGER, "catalog_item");
        var pairs = builder.join(
                FULL,
                distribution,
                distinctRows("store", customer, item),
                distinctRows("catalog", catalogCustomer, catalogItem),
                new EquiJoinClause(customer, catalogCustomer),
                new EquiJoinClause(item, catalogItem));
        // With a join filter, only a single-key INNER join builds from the groups of each exchange stream
        var filteredPairs = builder.join(FULL, pairs.getLeft(), pairs.getRight(), comparison(LESS_THAN, item.toSymbolReference(), catalogCustomer.toSymbolReference()), pairs.getCriteria().toArray(EquiJoinClause[]::new))
                .withDistributionType(distribution);
        assertThat(prepare(session, fragment(filteredPairs))).isEqualTo(new Declined("Single stream required above exchange catalog_hash"));
        var projected = new ProjectNode(new PlanNodeId("both"), pairs, Assignments.builder().putIdentity(catalogCustomer).putIdentity(customer).build());
        var q97 = new AggregationNode(new PlanNodeId("partial"), projected, ImmutableMap.of(total, aggregate(count)), globalAggregation(), ImmutableList.of(), Step.PARTIAL, Optional.empty());

        // TPC-DS Q51 compares the running totals of two channels by item and date. Each side numbers
        // its rows with a window partitioned by item, and the build is hashed again on both keys.
        var webItem = new Symbol(INTEGER, "web_item");
        var webDate = new Symbol(DATE, "web_date");
        var webTotal = new Symbol(BIGINT, "web_total");
        var storeItem = new Symbol(INTEGER, "store_item");
        var storeDate = new Symbol(DATE, "store_date");
        var storeTotal = new Symbol(BIGINT, "store_total");
        var storeTotals = partitionedExchange(new PlanNodeId("store_rehash"), LOCAL, runningTotals(session, "store", storeItem, storeDate, storeTotal), ImmutableList.of(storeItem, storeDate));
        var totals = builder.join(
                FULL,
                distribution,
                runningTotals(session, "web", webItem, webDate, webTotal),
                storeTotals,
                new EquiJoinClause(webItem, storeItem),
                new EquiJoinClause(webDate, storeDate));
        var q51 = new ProjectNode(new PlanNodeId("cumulative"), totals, Assignments.builder().putIdentity(webTotal).putIdentity(storeTotal).build());
        for (var supported : ImmutableList.of(q97, q51)) {
            assertThat(prepare(session, fragment(supported))).isInstanceOf(Prepared.class);
        }

        // A plain remote probe and a gathered build on one BIGINT key
        var probeDate = new Symbol(DATE, "probe_date");
        var probeText = new Symbol(VARCHAR, "probe_text");
        var probeArray = new Symbol(new ArrayType(BIGINT), "probe_array");
        var probeExtra = new Symbol(BIGINT, "probe_extra");
        var buildKey = new Symbol(BIGINT, "build_key");
        var buildDate = new Symbol(DATE, "build_date");
        var buildText = new Symbol(VARCHAR, "build_text");
        var buildArray = new Symbol(new ArrayType(BIGINT), "build_array");
        var buildExtra = new Symbol(BIGINT, "build_extra");
        var probe = new RemoteSourceNode(new PlanNodeId("probe"), new PlanFragmentId("probe"), ImmutableList.of(FIRST, probeDate, probeText, probeArray, probeExtra, SECOND), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var remote = new RemoteSourceNode(new PlanNodeId("build"), new PlanFragmentId("build"), ImmutableList.of(buildKey, buildDate, buildText, buildArray, buildExtra, total), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var build = gatheringExchange(new PlanNodeId("gather"), LOCAL, remote);
        var clause = new EquiJoinClause(FIRST, buildKey);
        var join = builder.join(FULL, distribution, probe, build, clause);
        assertThat(prepare(session, fragment(join))).isInstanceOf(Prepared.class);

        // A join filter, and a probe scanned in this stage, which may leave a task with no probe drivers
        var scanned = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(TABLE_SCAN_NODE_ID).setSymbols(probe.getOutputSymbols()).setAssignmentsForSymbols(probe.getOutputSymbols()));
        var lessThan = comparison(LESS_THAN, SECOND.toSymbolReference(), total.toSymbolReference());
        assertThat(prepare(session, fragment(builder.join(FULL, probe, build, lessThan, clause).withDistributionType(distribution)))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(join.replaceChildren(ImmutableList.of(scanned, build)), SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID))))
                .isInstanceOf(Prepared.class);

        // A RIGHT join is a FULL join that drops the probe rows nothing matches, so it also takes
        // the dynamic filters of an INNER join. A VARCHAR key is supported. An ARRAY key, a DATE
        // key with a BIGINT one, four keys, no distribution, and build rows that reach every task
        // or one task decline for both.
        var replicated = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), remote.getOutputSymbols(), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var globalBuild = new AggregationNode(new PlanNodeId("global_build"), remote, ImmutableMap.of(new Symbol(BIGINT, "build_rows"), aggregate(count)), globalAggregation(), ImmutableList.of(), Step.SINGLE, Optional.empty());
        var date = new EquiJoinClause(probeDate, buildDate);
        var extra = new EquiJoinClause(probeExtra, buildExtra);
        var filtered = builder.join(RIGHT, probe, build, ImmutableList.of(clause), probe.getOutputSymbols(), build.getOutputSymbols(), Optional.of(lessThan), Optional.of(distribution), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, buildKey));
        assertThat(prepare(session, fragment(filtered))).isInstanceOf(Prepared.class);
        for (var type : ImmutableList.of(FULL, RIGHT)) {
            assertThat(prepare(session, fragment(builder.join(type, distribution, probe, build, new EquiJoinClause(probeText, buildText))))).isInstanceOf(Prepared.class);
            for (var unsupported : ImmutableList.of(
                    builder.join(type, distribution, probe, build, new EquiJoinClause(probeArray, buildArray)),
                    builder.join(type, distribution, probe, build, new EquiJoinClause(FIRST, buildDate)),
                    builder.join(type, distribution, probe, build, clause, date, extra, new EquiJoinClause(SECOND, total)),
                    builder.join(type, probe, build, clause),
                    builder.join(type, distribution, probe, build.replaceChildren(ImmutableList.of(replicated)), clause),
                    builder.join(type, distribution, probe, globalBuild, new EquiJoinClause(FIRST, getOnlyElement(globalBuild.getOutputSymbols()))))) {
                assertThat(prepare(session, fragment(unsupported))).isEqualTo(new Declined("Unsupported JoinNode at " + unsupported.getId()));
            }
        }
        // A FULL join pads every probe row, so each must reach one task and no dynamic filter may drop it
        var gatheredProbe = new RemoteSourceNode(probe.getId(), probe.getSourceFragmentIds(), probe.getOutputSymbols(), Optional.empty(), GATHER, RetryPolicy.NONE);
        var globalProbe = new AggregationNode(new PlanNodeId("global_probe"), probe, ImmutableMap.of(new Symbol(BIGINT, "rows"), aggregate(count)), globalAggregation(), ImmutableList.of(), Step.SINGLE, Optional.empty());
        for (var unsupported : ImmutableList.of(
                builder.join(FULL, probe, build, ImmutableList.of(clause), probe.getOutputSymbols(), build.getOutputSymbols(), Optional.empty(), Optional.of(distribution), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, buildKey)),
                join.replaceChildren(ImmutableList.of(gatheredProbe, build)),
                join.replaceChildren(ImmutableList.of(new ValuesNode(probe.getId(), probe.getOutputSymbols()), build)),
                builder.join(FULL, distribution, globalProbe, build, new EquiJoinClause(getOnlyElement(globalProbe.getOutputSymbols()), buildKey)))) {
            assertThat(prepare(session, fragment(unsupported))).isEqualTo(new Declined("Unsupported JoinNode at " + unsupported.getId()));
        }
        // The outer driver runs the join's pipeline above it beside the probes. Another join above
        // a FULL join is supported and keeps outerJoin active; a limit or a consumer that needs
        // fixed or single streams still declines.
        var other = new Symbol(BIGINT, "other");
        var otherBuild = gatheringExchange(new PlanNodeId("other_gather"), LOCAL, new RemoteSourceNode(new PlanNodeId("other"), new PlanFragmentId("other"), ImmutableList.of(other), Optional.empty(), REPARTITION, RetryPolicy.NONE));
        var groupId = new Symbol(BIGINT, "group_id");
        var groupIdAbove = new GroupIdNode(
                new PlanNodeId("group_id"),
                join,
                ImmutableList.of(ImmutableList.of(FIRST), ImmutableList.of(buildKey)),
                ImmutableMap.of(FIRST, FIRST, buildKey, buildKey),
                ImmutableList.of(),
                groupId);
        assertThat(prepare(session, fragment(groupIdAbove))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(new LimitNode(new PlanNodeId("limit_above_group_id"), groupIdAbove, 10, true))))
                .isEqualTo(new Declined("Unsupported LimitNode above FULL join " + join.getId()));
        var innerAbove = builder.join(INNER, distribution, join, otherBuild, new EquiJoinClause(FIRST, other));
        var leftAbove = builder.join(LEFT, distribution, join, otherBuild, new EquiJoinClause(FIRST, other));
        var fullAbove = builder.join(FULL, distribution, join, otherBuild, new EquiJoinClause(FIRST, other));
        assertThat(prepare(session, fragment(innerAbove))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(leftAbove))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(fullAbove))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(new LimitNode(new PlanNodeId("limit_above_inner"), innerAbove, 10, true))))
                .isEqualTo(new Declined("Unsupported LimitNode above FULL join " + join.getId()));
        assertThat(prepare(session, fragment(new EnforceSingleRowNode(new PlanNodeId("scalar_above_inner"), innerAbove))))
                .isEqualTo(new Declined("Incompatible stream requirement above FULL join " + join.getId()));
        var right = builder.join(RIGHT, distribution, probe, build, clause);
        assertThat(prepare(session, fragment(new LimitNode(new PlanNodeId("right_limit"), right, 10, true))))
                .isEqualTo(new Declined("Unsupported LimitNode above RIGHT join " + right.getId()));
        assertThat(prepare(session, fragment(new EnforceSingleRowNode(new PlanNodeId("right_scalar"), right))))
                .isEqualTo(new Declined("Incompatible stream requirement above RIGHT join " + right.getId()));
        // Unmatched build rows have no probe key, so the join does not keep the probe's partitions
        var partitioned = new DataOrganizationSpecification(ImmutableList.of(clause.getLeft()), Optional.empty());
        var windowFunctions = ImmutableMap.of(new Symbol(BIGINT, "window_count"), new WindowNode.Function(count, ImmutableList.of(), Optional.empty(), DEFAULT_FRAME, false, false));
        for (var outerBuild : ImmutableList.of(join, right)) {
            assertThat(prepare(session, fragment(new WindowNode(new PlanNodeId("window"), outerBuild, partitioned, windowFunctions, ImmutableSet.of(), 0))))
                    .isEqualTo(new Declined("Incompatible stream requirement above %s join %s".formatted(outerBuild.getType(), outerBuild.getId())));
        }
    }

    @Test
    void testZeroKeyJoinPreflight()
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var probe = new RemoteSourceNode(new PlanNodeId("probe"), new PlanFragmentId("probe"), ImmutableList.of(FIRST), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var scan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(TABLE_SCAN_NODE_ID).setSymbols(ImmutableList.of(FIRST)).setAssignmentsForSymbols(ImmutableList.of(FIRST)));
        var remote = new RemoteSourceNode(new PlanNodeId("build"), new PlanFragmentId("build"), ImmutableList.of(SECOND), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var partitioned = gatheringExchange(new PlanNodeId("gather"), LOCAL, remote);
        var replicated = gatheringExchange(new PlanNodeId("gather"), LOCAL, new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), remote.getOutputSymbols(), Optional.empty(), REPLICATE, RetryPolicy.NONE));
        // Without criteria or a filter, an outer join runs as stock's hash join on no keys. A LEFT join replicates
        // its build to probe rows that each reach one task, a RIGHT or FULL join partitions both inputs on no keys,
        // and one task holds every row of a single-task fragment.
        var full = builder.join(FULL, DistributionType.PARTITIONED, probe, partitioned);
        var values = builder.join(LEFT, DistributionType.REPLICATED, roundRobinExchange(new PlanNodeId("probe"), LOCAL, new ValuesNode(new PlanNodeId("left"), ImmutableList.of(FIRST))), new ValuesNode(new PlanNodeId("right"), ImmutableList.of(SECOND)));
        for (var supported : ImmutableList.of(
                fragment(builder.join(LEFT, DistributionType.REPLICATED, probe, replicated), FIXED_HASH_DISTRIBUTION, ImmutableList.of()),
                fragment(builder.join(RIGHT, DistributionType.PARTITIONED, scan, partitioned), SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID)),
                fragment(full, FIXED_HASH_DISTRIBUTION, ImmutableList.of()),
                fragment(values),
                fragment(builder.join(FULL, DistributionType.PARTITIONED, values.getLeft(), values.getRight())))) {
            assertThat(prepare(session, supported)).isInstanceOf(Prepared.class);
        }
        // Its one builder reads the gathered build
        assertThat(joinBindings(session, fragment(full, FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                .containsExactlyEntriesOf(ImmutableMap.of(full.getId(), new JoinBinding(SINGLE, Optional.empty(), Optional.empty())));
        // A build that is not replicated or reaches every task of an outer join, probe rows that reach every task
        // or not one, a filter holding a dynamic filter, and dynamic filters decline
        var random = new Call(PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "random", ImmutableList.of()), ImmutableList.of());
        var replicatedProbe = new RemoteSourceNode(probe.getId(), probe.getSourceFragmentIds(), probe.getOutputSymbols(), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var gatheredProbe = new RemoteSourceNode(probe.getId(), probe.getSourceFragmentIds(), probe.getOutputSymbols(), Optional.empty(), GATHER, RetryPolicy.NONE);
        var filter = or(comparison(GREATER_THAN, FIRST.toSymbolReference(), SECOND.toSymbolReference()), comparison(LESS_THAN, FIRST.toSymbolReference(), new Constant(BIGINT, 0L)));
        for (var unsupported : ImmutableList.of(
                builder.join(LEFT, DistributionType.PARTITIONED, probe, partitioned),
                builder.join(LEFT, DistributionType.REPLICATED, probe, partitioned),
                builder.join(LEFT, DistributionType.REPLICATED, replicatedProbe, replicated),
                full.replaceChildren(ImmutableList.of(gatheredProbe, partitioned)),
                builder.join(LEFT, probe, replicated, and(filter, marker(DYNAMIC_FILTER_SOURCE_ID, FIRST))).withDistributionType(DistributionType.REPLICATED),
                builder.join(INNER, probe, replicated, ImmutableList.of(), ImmutableList.of(FIRST), ImmutableList.of(SECOND), Optional.of(filter), Optional.of(DistributionType.REPLICATED), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, SECOND)))) {
            assertThat(prepare(session, fragment(unsupported, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isEqualTo(new Declined("Unsupported JoinNode at " + unsupported.getId()));
        }
        // Any other filter decides each pair of the one bucket, a nondeterministic one too. An INNER join
        // without criteria always has one, or it would be a cross join.
        for (var filtered : ImmutableList.of(
                builder.join(LEFT, probe, replicated, filter).withDistributionType(DistributionType.REPLICATED),
                builder.join(INNER, probe, replicated, filter).withDistributionType(DistributionType.REPLICATED),
                builder.join(LEFT, probe, replicated, comparison(LESS_THAN, random, new Constant(DOUBLE, 0.5))).withDistributionType(DistributionType.REPLICATED))) {
            assertThat(prepare(session, fragment(filtered, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);
        }
    }

    @Test
    void testJoinSpillGuards()
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var probe = new RemoteSourceNode(new PlanNodeId("probe"), new PlanFragmentId("probe"), ImmutableList.of(FIRST), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var ordering = new OrderingScheme(ImmutableList.of(FIRST), ImmutableMap.of(FIRST, ASC_NULLS_LAST));
        var ordered = new RemoteSourceNode(probe.getId(), probe.getSourceFragmentIds(), probe.getOutputSymbols(), Optional.of(ordering), GATHER, RetryPolicy.NONE);
        var scan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(TABLE_SCAN_NODE_ID).setSymbols(ImmutableList.of(FIRST)).setAssignmentsForSymbols(ImmutableList.of(FIRST)));
        var remote = new RemoteSourceNode(new PlanNodeId("build"), new PlanFragmentId("build"), ImmutableList.of(SECOND), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var partitioned = gatheringExchange(new PlanNodeId("gather"), LOCAL, remote);
        var replicated = gatheringExchange(new PlanNodeId("gather"), LOCAL, new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), remote.getOutputSymbols(), Optional.empty(), REPLICATE, RetryPolicy.NONE));
        var clause = new EquiJoinClause(FIRST, SECOND);
        var number = new Symbol(BIGINT, "number");

        var keyed = builder.join(INNER, DistributionType.PARTITIONED, probe, partitioned, clause);
        var overOrdered = builder.join(INNER, DistributionType.REPLICATED, ordered, replicated, clause);
        var gathered = builder.join(INNER, DistributionType.PARTITIONED, gatheringExchange(new PlanNodeId("probe_gather"), LOCAL, probe), partitioned, clause);
        var splitDriven = builder.join(INNER, DistributionType.REPLICATED, scan, replicated, clause);
        var zeroKeyLeft = builder.join(LEFT, DistributionType.REPLICATED, probe, replicated);
        var zeroKeyFull = builder.join(FULL, DistributionType.PARTITIONED, probe, partitioned);

        record Case(String name, JoinNode join, PlanFragment fragment, boolean allowed) {}

        for (Case testCase : ImmutableList.of(
                new Case("remote probe", keyed, fragment(keyed, FIXED_HASH_DISTRIBUTION, ImmutableList.of()), true),
                new Case("ordered probe", overOrdered, fragment(overOrdered, SINGLE_DISTRIBUTION, ImmutableList.of()), false),
                new Case("arbitrary row number", gathered, fragment(new RowNumberNode(new PlanNodeId("number"), gathered, ImmutableList.of(), false, number, Optional.empty()), FIXED_HASH_DISTRIBUTION, ImmutableList.of()), true),
                new Case("order-sensitive row number", gathered, fragment(new RowNumberNode(new PlanNodeId("number"), gathered, ImmutableList.of(), true, number, Optional.empty()), FIXED_HASH_DISTRIBUTION, ImmutableList.of()), false),
                new Case("split-driven probe", splitDriven, fragment(splitDriven, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID)), true),
                new Case("split-driven probe below an operator that cannot branch", splitDriven, fragment(new DynamicFilterSourceNode(new PlanNodeId("filters"), splitDriven, ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, FIRST)), SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID)), false),
                new Case("spillable zero-key join", zeroKeyLeft, fragment(zeroKeyLeft.withSpillable(true), FIXED_HASH_DISTRIBUTION, ImmutableList.of()), true),
                new Case("zero-key join that is not spillable", zeroKeyLeft, fragment(zeroKeyLeft.withSpillable(false), FIXED_HASH_DISTRIBUTION, ImmutableList.of()), false),
                new Case("outer zero-key join", zeroKeyFull, fragment(zeroKeyFull.withSpillable(true), FIXED_HASH_DISTRIBUTION, ImmutableList.of()), false))) {
            assertThat(prepare(session, testCase.fragment())).as(testCase.name()).isInstanceOf(Prepared.class);
            assertThat(joinSpills(session, testCase.fragment()).get(testCase.join().getId()).allowed()).as(testCase.name()).isEqualTo(testCase.allowed());
        }
    }

    @Test
    void testSortedJoinBindings()
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var add = PLANNER_CONTEXT.getMetadata().resolveOperator(getCharVarcharCoercion(session), ADD, ImmutableList.of(BIGINT, BIGINT));
        var subtract = PLANNER_CONTEXT.getMetadata().resolveOperator(getCharVarcharCoercion(session), SUBTRACT, ImmutableList.of(BIGINT, BIGINT));
        var decimal = createDecimalType(10, 2);
        var rowType = RowType.anonymous(ImmutableList.of(BIGINT));
        var arrayType = new ArrayType(BIGINT);

        record Case(String name, JoinType type, Type sortType, Function<Symbol[], Expression> filter, boolean expectsSort) {}

        List<Case> cases = ImmutableList.of(
                new Case("inner_lt", INNER, BIGINT, s -> comparison(LESS_THAN, s[1].toSymbolReference(), s[0].toSymbolReference()), true),
                new Case("inner_le", INNER, BIGINT, s -> comparison(LESS_THAN_OR_EQUAL, s[1].toSymbolReference(), s[0].toSymbolReference()), true),
                new Case("inner_gt", INNER, BIGINT, s -> comparison(GREATER_THAN, s[1].toSymbolReference(), s[0].toSymbolReference()), true),
                new Case("inner_ge_computed", INNER, BIGINT, s -> comparison(GREATER_THAN_OR_EQUAL, s[1].toSymbolReference(), new Call(add, ImmutableList.of(s[0].toSymbolReference(), new Constant(BIGINT, 10L)))), true),
                new Case("inner_between", INNER, BIGINT, s -> and(
                        comparison(GREATER_THAN_OR_EQUAL, s[1].toSymbolReference(), new Call(subtract, ImmutableList.of(s[0].toSymbolReference(), new Constant(BIGINT, 10L)))),
                        comparison(LESS_THAN_OR_EQUAL, s[1].toSymbolReference(), new Call(add, ImmutableList.of(s[0].toSymbolReference(), new Constant(BIGINT, 10L))))), true),
                new Case("varchar_sort", INNER, VARCHAR, s -> comparison(LESS_THAN, s[1].toSymbolReference(), s[0].toSymbolReference()), true),
                new Case("decimal_sort", INNER, decimal, s -> comparison(LESS_THAN_OR_EQUAL, s[1].toSymbolReference(), s[0].toSymbolReference()), true),
                new Case("left_sort", LEFT, BIGINT, s -> comparison(LESS_THAN, s[1].toSymbolReference(), s[0].toSymbolReference()), true),
                new Case("right_sort", RIGHT, BIGINT, s -> comparison(LESS_THAN, s[1].toSymbolReference(), s[0].toSymbolReference()), true),
                new Case("full_sort", FULL, BIGINT, s -> comparison(LESS_THAN, s[1].toSymbolReference(), s[0].toSymbolReference()), true),
                new Case("or_unsorted", INNER, BIGINT, s -> or(comparison(LESS_THAN, s[1].toSymbolReference(), s[0].toSymbolReference()), comparison(LESS_THAN, s[0].toSymbolReference(), new Constant(BIGINT, 0L))), false),
                new Case("neq_unsorted", INNER, BIGINT, s -> comparison(NOT_EQUAL, s[1].toSymbolReference(), s[0].toSymbolReference()), false),
                new Case("build_expr_unsorted", INNER, BIGINT, s -> comparison(LESS_THAN, new Call(add, ImmutableList.of(s[1].toSymbolReference(), new Constant(BIGINT, 1L))), s[0].toSymbolReference()), false),
                new Case("row_excluded_d3", INNER, rowType, s -> comparison(LESS_THAN, s[1].toSymbolReference(), s[0].toSymbolReference()), false),
                new Case("array_excluded_d3", INNER, arrayType, s -> comparison(LESS_THAN, s[1].toSymbolReference(), s[0].toSymbolReference()), false));

        for (Case testCase : cases) {
            Symbol probeKey = new Symbol(BIGINT, "pk");
            Symbol buildKey = new Symbol(BIGINT, "bk");
            Symbol probeVal = new Symbol(testCase.sortType(), "pv");
            Symbol buildVal = new Symbol(testCase.sortType(), "bv");
            var probe = new RemoteSourceNode(new PlanNodeId("probe"), new PlanFragmentId("probe"), ImmutableList.of(probeKey, probeVal), Optional.empty(), REPARTITION, RetryPolicy.NONE);
            var buildRemote = new RemoteSourceNode(new PlanNodeId("build"), new PlanFragmentId("build"), ImmutableList.of(buildKey, buildVal), Optional.empty(), REPARTITION, RetryPolicy.NONE);
            var build = gatheringExchange(new PlanNodeId("gather"), LOCAL, buildRemote);
            var join = builder.join(
                    testCase.type(),
                    probe,
                    build,
                    ImmutableList.of(new EquiJoinClause(probeKey, buildKey)),
                    ImmutableList.of(probeKey, probeVal),
                    ImmutableList.of(buildKey, buildVal),
                    Optional.of(testCase.filter().apply(new Symbol[] {probeVal, buildVal})),
                    Optional.of(DistributionType.PARTITIONED),
                    ImmutableMap.of());
            PlanFragment planFragment = fragment(join, FIXED_HASH_DISTRIBUTION, ImmutableList.of());
            assertThat(prepare(session, planFragment)).as(testCase.name()).isInstanceOf(Prepared.class);
            Optional<Symbol> expectedSort = testCase.expectsSort() ? Optional.of(buildVal) : Optional.empty();
            assertThat(joinBindings(session, planFragment).get(join.getId()).sortSymbol())
                    .as(testCase.name())
                    .isEqualTo(expectedSort);
        }
    }

    // Distinct rows grouped over a local exchange hashing them, from a remote source of them
    private static AggregationNode distinctRows(String name, Symbol... keys)
    {
        var remote = new RemoteSourceNode(new PlanNodeId(name), new PlanFragmentId(name), ImmutableList.copyOf(keys), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        return new AggregationNode(
                new PlanNodeId(name + "_distinct"),
                partitionedExchange(new PlanNodeId(name + "_hash"), LOCAL, remote, ImmutableList.copyOf(keys)),
                ImmutableMap.of(),
                singleGroupingSet(ImmutableList.copyOf(keys)),
                ImmutableList.of(),
                Step.FINAL,
                Optional.empty());
    }

    // The running total of each item's sales by date, over a local exchange hashing the item
    private static WindowNode runningTotals(Session session, String name, Symbol item, Symbol date, Symbol total)
    {
        var sales = new Symbol(BIGINT, name + "_sales");
        var remote = new RemoteSourceNode(new PlanNodeId(name), new PlanFragmentId(name), ImmutableList.of(item, date, sales), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var sum = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "sum", ImmutableList.of(BIGINT));
        return new WindowNode(
                new PlanNodeId(name + "_running"),
                partitionedExchange(new PlanNodeId(name + "_hash"), LOCAL, remote, ImmutableList.of(item)),
                new DataOrganizationSpecification(ImmutableList.of(item), Optional.of(new OrderingScheme(ImmutableList.of(date), ImmutableMap.of(date, ASC_NULLS_LAST)))),
                ImmutableMap.of(total, new WindowNode.Function(sum, ImmutableList.of(sales.toSymbolReference()), Optional.empty(), DEFAULT_FRAME, false, false)),
                ImmutableSet.of(),
                0);
    }

    @Test
    void testFullJoinOuterPipeline()
            throws Exception
    {
        // A remote probe joins counts grouped on two INTEGER keys over an exchange hashing them, with a
        // projection above. The one outer driver runs the probe pipeline's projection into its sink.
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var inner = groupedBuildJoin(ImmutableList.of(INTEGER, INTEGER));
        var join = new JoinNode(
                inner.getId(),
                FULL,
                inner.getLeft(),
                inner.getRight(),
                inner.getCriteria(),
                inner.getLeftOutputSymbols(),
                inner.getRightOutputSymbols(),
                false,
                Optional.empty(),
                inner.getDistributionType(),
                inner.isSpillable(),
                ImmutableMap.of(),
                Optional.empty());
        var items = getOnlyElement(join.getRightOutputSymbols());
        var project = new ProjectNode(new PlanNodeId("reorder"), join, Assignments.builder().putIdentity(items).putIdentity(FIRST).build());
        var fragment = fragment(project, FIXED_HASH_DISTRIBUTION, ImmutableList.of());
        // The outer driver would give a limit its own count, and adds a stream to the one a scalar needs
        assertThat(prepare(session, fragment.withRoot(new LimitNode(new PlanNodeId("limit"), join, 10, true))))
                .isEqualTo(new Declined("Unsupported LimitNode above FULL join " + join.getId()));
        assertThat(prepare(session, fragment.withRoot(new EnforceSingleRowNode(new PlanNodeId("scalar"), join))))
                .isEqualTo(new Declined("Incompatible stream requirement above FULL join " + join.getId()));
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var pipelines = createTestingV2Planner().bind(task, prepared(task, fragment), buffer).pipelines();
            assertThat(pipelines).extracting(pipeline -> pipeline.getDriverInstances().orElseThrow()).containsExactly(4, 4, 1, 4);
            var outer = pipelines.get(2);
            var probe = pipelines.getLast();
            assertThat(outer.source().name()).isEqualTo("LookupOuterSource");
            assertThat(outer.isInputDriver()).isFalse();
            assertThat(outer.getSourceId()).isEmpty();
            assertThat(probe.operators()).extracting(OperatorFactory::name).containsExactly("HashJoinOperator", "ProjectOperator");
            assertThat(getOnlyElement(outer.operators())).isSameAs(probe.operators().getLast());
            assertThat(outer.sink().name()).isEqualTo(probe.sink().name()).isEqualTo("TaskOutputSink");
            buffer.destroy();
        }
    }

    @Test
    void testChainedFullJoinsBindMultipleBranches()
            throws Exception
    {
        // Two FULL joins in one pipeline bind two branches and the main pipeline through three
        // views of the sink. The first branch shares the second join's probe operator and keeps
        // its probe factory alive after the main pipeline closes.
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var probeVal = new Symbol(BIGINT, "probe_val");
        var b1Key = new Symbol(BIGINT, "b1_key");
        var b1Val = new Symbol(BIGINT, "b1_val");
        var b2Key = new Symbol(BIGINT, "b2_key");
        var b2Val = new Symbol(BIGINT, "b2_val");
        var probeSource = new RemoteSourceNode(new PlanNodeId("probe"), new PlanFragmentId("probe"), ImmutableList.of(FIRST, probeVal), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var b1Remote = new RemoteSourceNode(new PlanNodeId("b1"), new PlanFragmentId("b1"), ImmutableList.of(b1Key, b1Val), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var b2Remote = new RemoteSourceNode(new PlanNodeId("b2"), new PlanFragmentId("b2"), ImmutableList.of(b2Key, b2Val), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var b1 = gatheringExchange(new PlanNodeId("b1_gather"), LOCAL, b1Remote);
        var b2 = gatheringExchange(new PlanNodeId("b2_gather"), LOCAL, b2Remote);
        var first = builder.join(FULL, DistributionType.PARTITIONED, probeSource, b1, new EquiJoinClause(FIRST, b1Key));
        var second = builder.join(FULL, DistributionType.PARTITIONED, first, b2, new EquiJoinClause(b1Key, b2Key));
        var project = new ProjectNode(new PlanNodeId("select"), second, Assignments.builder().putIdentity(probeVal).putIdentity(b1Val).putIdentity(b2Val).build());
        var fragment = fragment(project, FIXED_HASH_DISTRIBUTION, ImmutableList.of());
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var pipelines = createTestingV2Planner().bind(task, prepared(task, fragment), buffer).pipelines();
            assertThat(pipelines).extracting(pipeline -> pipeline.getDriverInstances().orElseThrow()).containsExactly(4, 1, 4, 1, 1, 1, 4);
            var firstBranch = pipelines.get(4);
            var secondBranch = pipelines.get(5);
            var main = pipelines.get(6);
            assertThat(firstBranch.source().name()).isEqualTo("LookupOuterSource");
            assertThat(secondBranch.source().name()).isEqualTo("LookupOuterSource");
            assertThat(main.operators()).extracting(OperatorFactory::name).containsExactly("HashJoinOperator", "HashJoinOperator", "ProjectOperator");
            assertThat(firstBranch.operators()).containsExactly(main.operators().get(1), main.operators().get(2));
            assertThat(secondBranch.operators()).containsExactly(main.operators().get(2));
            assertThat(firstBranch.sink().name()).isEqualTo(secondBranch.sink().name()).isEqualTo(main.sink().name()).isEqualTo("TaskOutputSink");

            // Build both joins, then run and close main before either branch starts.
            runRemoteInput(task, pipelines.get(0), new Page(createLongsBlock(1, 3), createLongsBlock(10, 30)));
            assertThat(run(task, pipelines.get(1))).containsExactly(2);
            runRemoteInput(task, pipelines.get(2), new Page(createLongsBlock(1, 3, 4), createLongsBlock(1000, 3000, 4000)));
            assertThat(run(task, pipelines.get(3))).containsExactly(3);
            runRemoteInput(task, main, new Page(createLongsBlock(1, 2), createLongsBlock(100, 200)));
            // Key 3 from b1 matches b2 on firstBranch, leaving only key 4 unmatched for secondBranch.
            assertThat(run(task, firstBranch)).containsExactly(1);
            assertThat(run(task, secondBranch)).containsExactly(1);

            List<List<Long>> rows = new ArrayList<>();
            for (Page page : pages(buffer)) {
                for (int position = 0; position < page.getPositionCount(); position++) {
                    rows.add(Arrays.asList(
                            (Long) BIGINT.getObjectValue(page.getBlock(0), position),
                            (Long) BIGINT.getObjectValue(page.getBlock(1), position),
                            (Long) BIGINT.getObjectValue(page.getBlock(2), position)));
                }
            }
            assertThat(rows).containsExactlyInAnyOrder(
                    Arrays.asList(100L, 10L, 1000L),
                    Arrays.asList(200L, null, null),
                    Arrays.asList(null, 30L, 3000L),
                    Arrays.asList(null, null, 4000L));
            assertClosed(task, buffer, pipelines);
        }
    }

    @Test
    void testCrossJoinChannelsAndCleanup()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var ignored = new Symbol(BIGINT, "ignored");
        var last = new Symbol(BIGINT, "last");
        var probe = roundRobinExchange(new PlanNodeId("probe"), LOCAL, gatheredCounts(session, "left", FIRST, SYMBOL));
        var build = gatheredCounts(session, "right", ignored, SECOND);
        var first = builder.join(
                INNER,
                probe,
                build,
                ImmutableList.of(),
                ImmutableList.of(SYMBOL, FIRST),
                ImmutableList.of(SECOND),
                Optional.empty(),
                Optional.of(DistributionType.REPLICATED),
                ImmutableMap.of());
        var chain = builder.join(INNER, DistributionType.REPLICATED, first, gatheredCounts(session, "empty", last));

        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var pipelines = createTestingV2Planner().bind(task, prepared(task, fragment(chain)), buffer).pipelines();
            var readers = pipelines.getLast();
            assertThat(readers.getDriverInstances()).hasValue(4);
            runRemoteInput(task, pipelines.get(0), new Page(createLongsBlock(1), createLongsBlock(2)));
            assertThat(run(task, pipelines.get(1))).containsExactly(1);
            runRemoteInput(task, pipelines.get(2), new Page(createLongsBlock(99), createLongsBlock(3)));
            assertThat(run(task, pipelines.get(3))).containsExactly(1);
            // No state pages arrive. The second build must still publish one zero.
            runRemoteInput(task, pipelines.get(4));
            assertThat(run(task, pipelines.get(5))).containsExactly(1);
            assertThat(task.getMemoryReservation().toBytes()).isPositive();
            assertThat(run(task, readers)).containsExactlyInAnyOrder(1, 0, 0, 0);
            var page = getOnlyElement(pages(buffer));
            assertThat(page.getPositionCount()).isOne();
            assertThat(page.getChannelCount()).isEqualTo(4);
            assertThat(range(0, 4).mapToObj(channel -> BIGINT.getObjectValue(page.getBlock(channel), 0))).containsExactly(2L, 1L, 3L, 0L);
            assertClosed(task, buffer, pipelines);

            // Fail after both probe factories and all three exchanges have been bound.
            var failure = new IllegalStateException("ordering failed");
            var failing = createTestingV2Planner(new TestingPageSourceProvider(), new OrderingCompiler(PLANNER_CONTEXT.getTypeOperators())
            {
                @Override
                public PageOrdering compilePageOrdering(List<Type> sortTypes, List<Integer> sortChannels, List<SortOrder> sortOrders)
                {
                    throw failure;
                }
            });
            var ordering = new OrderingScheme(ImmutableList.of(last), ImmutableMap.of(last, ASC_NULLS_LAST));
            var top = new TopNNode(new PlanNodeId("top"), chain, 1, ordering, TopNNode.Step.PARTIAL);
            var next = v2TaskContext(executor, executor, session);
            var nextBuffer = outputBuffer(next);
            var accepted = prepared(next, fragment(top));
            assertThat(next.getAbandonedRemoteSources()).isEmpty();
            assertThatThrownBy(() -> failing.bind(next, accepted, nextBuffer)).isSameAs(failure);
            assertThat(next.getAbandonedRemoteSources()).containsExactlyInAnyOrder(new PlanNodeId("left"), new PlanNodeId("right"), new PlanNodeId("empty"));
            assertThat(next.getMemoryReservation().toBytes()).isZero();
            assertThat(nextBuffer.getPeakMemoryUsage()).isZero();
            nextBuffer.destroy();
        }
    }

    @Test
    void testCrossJoinPreflight()
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        // Each mode declines a cross join it cannot run at the join
        String unsupportedJoin = "Unsupported JoinNode at ";
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var left = gatheredCounts(session, "left", FIRST);
        var probe = roundRobinExchange(new PlanNodeId("probe"), LOCAL, left);
        var build = gatheredCounts(session, "right", SECOND);
        var join = builder.join(INNER, DistributionType.REPLICATED, probe, build);
        assertThat(prepare(session, fragment(join))).isInstanceOf(Prepared.class);
        var declined = new Declined(unsupportedJoin + join.getId());
        assertThat(prepare(session, fragment(join, FIXED_ARBITRARY_DISTRIBUTION, ImmutableList.of()))).isEqualTo(declined);

        var gather = (ExchangeNode) build.getSource();
        var remote = (RemoteSourceNode) getOnlyElement(gather.getSources());
        var broadcast = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), remote.getOutputSymbols(), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var gatheredBroadcast = gather.replaceChildren(ImmutableList.of(broadcast));
        var grouped = AggregationNode.builderFrom(build).setAggregations(ImmutableMap.of()).setGroupingSets(singleGroupingSet(ImmutableList.of(SECOND))).build();
        var parallel = roundRobinExchange(gather.getId(), LOCAL, remote);
        for (var unsupported : ImmutableList.of(
                builder.join(INNER, probe, build),
                builder.join(
                        INNER,
                        probe,
                        build,
                        ImmutableList.of(),
                        ImmutableList.of(FIRST),
                        ImmutableList.of(SECOND),
                        Optional.empty(),
                        Optional.of(DistributionType.REPLICATED),
                        ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, SECOND)),
                join.withDistributionType(DistributionType.PARTITIONED))) {
            assertThat(prepare(session, fragment(unsupported))).isEqualTo(new Declined(unsupportedJoin + unsupported.getId()));
        }
        // Single-node cross joins accept any single-stream build and probe once empty builds wake pending probes.
        for (var singleNode : ImmutableList.of(
                join.replaceChildren(ImmutableList.of(left, build)),
                join.replaceChildren(ImmutableList.of(probe, grouped)),
                join.replaceChildren(ImmutableList.of(probe, AggregationNode.builderFrom(build).setStep(Step.PARTIAL).build())),
                join.replaceChildren(ImmutableList.of(probe, build.replaceChildren(ImmutableList.of(gatheredBroadcast)))),
                join.replaceChildren(ImmutableList.of(probe, gatheredBroadcast)),
                builder.join(INNER, DistributionType.REPLICATED, probe, new ValuesNode(new PlanNodeId("vals"), ImmutableList.of(SECOND), ImmutableList.of())))) {
            assertThat(prepare(session, fragment(singleNode))).isInstanceOf(Prepared.class);
        }
        // A multi-stream build still declines cleanly.
        assertThat(prepare(session, fragment(join.replaceChildren(ImmutableList.of(probe, parallel)))))
                .isEqualTo(new Declined("Single stream required above exchange " + parallel.getId()));

        // A projected probe and filtered build in a single-node fragment also prepare.
        var projectedProbe = new ProjectNode(new PlanNodeId("projected_probe"), probe, Assignments.identity(FIRST));
        var spreadBuild = roundRobinExchange(new PlanNodeId("spread_build"), LOCAL, gatheredCounts(session, "projected", SECOND));
        var projectedBuild = gatheringExchange(new PlanNodeId("projected_build_gather"), LOCAL, new ProjectNode(new PlanNodeId("projected_build"), spreadBuild, Assignments.identity(SECOND)));
        var projected = builder.join(INNER, DistributionType.REPLICATED, projectedProbe, projectedBuild);
        assertThat(prepare(session, fragment(projected))).isInstanceOf(Prepared.class);
        var having = gatheringExchange(
                new PlanNodeId("having_gather"),
                LOCAL,
                new FilterNode(new PlanNodeId("having"), spreadBuild, comparison(LESS_THAN, new Constant(BIGINT, 0L), SECOND.toSymbolReference())));
        assertThat(prepare(session, fragment(projected.replaceChildren(ImmutableList.of(projectedProbe, having))))).isInstanceOf(Prepared.class);
    }

    @Test
    void testBroadcastCrossJoinPreflightAndExecution()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var add = PLANNER_CONTEXT.getMetadata().resolveOperator(getCharVarcharCoercion(session), ADD, ImmutableList.of(BIGINT, BIGINT));
        var projectedSymbol = new Symbol(BIGINT, "projected");
        var secondProjected = new Symbol(BIGINT, "second_projected");
        var probe = new RemoteSourceNode(new PlanNodeId("probe"), new PlanFragmentId("probe_stage"), ImmutableList.of(FIRST), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var broadcast = new RemoteSourceNode(new PlanNodeId("build"), new PlanFragmentId("build_stage"), ImmutableList.of(SECOND), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var gatheredBroadcast = gatheringExchange(new PlanNodeId("gather"), LOCAL, broadcast);
        var project = new ProjectNode(
                new PlanNodeId("project"),
                broadcast,
                Assignments.of(projectedSymbol, new Call(add, ImmutableList.of(SECOND.toSymbolReference(), new Constant(BIGINT, 10L)))));
        var projectedBroadcast = gatheringExchange(new PlanNodeId("projected_gather"), LOCAL, project);

        var directJoin = builder.join(INNER, DistributionType.REPLICATED, probe, gatheredBroadcast);
        var projectedJoin = builder.join(INNER, DistributionType.REPLICATED, probe, projectedBroadcast);
        assertThat(prepare(session, fragment(directJoin, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(projectedJoin, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);

        // Round-robin and single-node fragments also run broadcast cross joins over a remote probe; SOURCE requires a scan probe.
        for (var distribution : ImmutableList.of(FIXED_ARBITRARY_DISTRIBUTION, SINGLE_DISTRIBUTION)) {
            assertThat(prepare(session, fragment(directJoin, distribution, ImmutableList.of()))).isInstanceOf(Prepared.class);
            assertThat(prepare(session, fragment(projectedJoin, distribution, ImmutableList.of()))).isInstanceOf(Prepared.class);
        }
        assertThat(prepare(session, fragment(directJoin, SOURCE_DISTRIBUTION, ImmutableList.of())))
                .isEqualTo(new Declined("Unsupported JoinNode at " + directJoin.getId()));
        assertThat(prepare(session, fragment(projectedJoin, SOURCE_DISTRIBUTION, ImmutableList.of())))
                .isEqualTo(new Declined("Unsupported JoinNode at " + projectedJoin.getId()));

        // Gathered non-replicated builds, ordered builds, and multi-fragment builds decline.
        var ordering = new OrderingScheme(ImmutableList.of(SECOND), ImmutableMap.of(SECOND, ASC_NULLS_LAST));
        var gatheredRemote = new RemoteSourceNode(new PlanNodeId("gathered"), new PlanFragmentId("build_stage"), ImmutableList.of(SECOND), Optional.empty(), GATHER, RetryPolicy.NONE);
        var repartitionedRemote = new RemoteSourceNode(new PlanNodeId("repartitioned"), new PlanFragmentId("build_stage"), ImmutableList.of(SECOND), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var orderedRemote = new RemoteSourceNode(new PlanNodeId("ordered"), ImmutableList.of(new PlanFragmentId("build_stage")), ImmutableList.of(SECOND), Optional.of(ordering), REPLICATE, RetryPolicy.NONE);
        var multiFragmentRemote = new RemoteSourceNode(
                new PlanNodeId("multi"),
                ImmutableList.of(new PlanFragmentId("a"), new PlanFragmentId("b")),
                ImmutableList.of(SECOND),
                Optional.empty(),
                REPLICATE,
                RetryPolicy.NONE);
        var orderedGather = mergingExchange(new PlanNodeId("ordered_gather"), LOCAL, broadcast, ordering);

        // Any intervening node other than a single ProjectNode declines (including Filter, Aggregation, Limit, nested Exchange, stacked Projects).
        var filterBuild = new FilterNode(new PlanNodeId("filter_build"), broadcast, comparison(GREATER_THAN_OR_EQUAL, SECOND.toSymbolReference(), new Constant(BIGINT, 0L)));
        var count = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of(BIGINT));
        var aggregationBuild = new AggregationNode(
                new PlanNodeId("agg_build"),
                broadcast,
                ImmutableMap.of(projectedSymbol, aggregate(count, SECOND)),
                globalAggregation(),
                ImmutableList.of(),
                Step.FINAL,
                Optional.empty());
        var limitBuild = new LimitNode(new PlanNodeId("limit_build"), broadcast, 1, false);
        var nestedExchangeBuild = gatheringExchange(new PlanNodeId("inner_gather"), LOCAL, broadcast);
        var stackedProjectsBuild = new ProjectNode(
                new PlanNodeId("second_project"),
                project,
                Assignments.of(secondProjected, new Call(add, ImmutableList.of(projectedSymbol.toSymbolReference(), new Constant(BIGINT, 1L)))));
        var projectedNonReplicated = new ProjectNode(
                new PlanNodeId("proj_non_rep"),
                repartitionedRemote,
                Assignments.of(projectedSymbol, new Call(add, ImmutableList.of(SECOND.toSymbolReference(), new Constant(BIGINT, 10L)))));

        for (var unsupported : ImmutableList.of(
                builder.join(INNER, DistributionType.REPLICATED, probe, gatheringExchange(new PlanNodeId("g1"), LOCAL, gatheredRemote)),
                builder.join(INNER, DistributionType.REPLICATED, probe, gatheringExchange(new PlanNodeId("g2"), LOCAL, repartitionedRemote)),
                builder.join(INNER, DistributionType.REPLICATED, probe, gatheringExchange(new PlanNodeId("g3"), LOCAL, projectedNonReplicated)),
                builder.join(INNER, DistributionType.REPLICATED, probe, gatheringExchange(new PlanNodeId("g4"), LOCAL, orderedRemote)),
                builder.join(INNER, DistributionType.REPLICATED, probe, orderedGather),
                builder.join(INNER, DistributionType.REPLICATED, probe, gatheringExchange(new PlanNodeId("g5"), LOCAL, multiFragmentRemote)),
                builder.join(INNER, DistributionType.REPLICATED, probe, gatheringExchange(new PlanNodeId("g6"), LOCAL, filterBuild)),
                builder.join(INNER, DistributionType.REPLICATED, probe, gatheringExchange(new PlanNodeId("g7"), LOCAL, aggregationBuild)),
                builder.join(INNER, DistributionType.REPLICATED, probe, gatheringExchange(new PlanNodeId("g8"), LOCAL, limitBuild)),
                builder.join(INNER, DistributionType.REPLICATED, probe, gatheringExchange(new PlanNodeId("g9"), LOCAL, nestedExchangeBuild)),
                builder.join(INNER, DistributionType.REPLICATED, probe, gatheringExchange(new PlanNodeId("g10"), LOCAL, stackedProjectsBuild)),
                builder.join(INNER, DistributionType.PARTITIONED, probe, gatheredBroadcast))) {
            assertThat(prepare(session, fragment(unsupported, FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                    .isEqualTo(new Declined("Unsupported JoinNode at " + unsupported.getId()));
        }

        // An unsupported expression inside the single ProjectNode declines via prepare(build, SINGLE).
        var dynamicFilterProject = new ProjectNode(
                new PlanNodeId("df_project"),
                broadcast,
                Assignments.of(new Symbol(BOOLEAN, "df"), createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), DYNAMIC_FILTER_SOURCE_ID, BIGINT, SECOND.toSymbolReference())));
        var dynamicFilterJoin = builder.join(INNER, DistributionType.REPLICATED, probe, gatheringExchange(new PlanNodeId("df_gather"), LOCAL, dynamicFilterProject));
        assertThat(prepare(session, fragment(dynamicFilterJoin, FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                .isEqualTo(new Declined("Unsupported ProjectNode at df_project"));

        // Execute projected broadcast build (non-null, NULL, and empty build) in a hash-distributed fragment.
        var hashFragment = fragment(projectedJoin, FIXED_HASH_DISTRIBUTION, ImmutableList.of());
        try (var executor = newSingleThreadScheduledExecutor()) {
            // Non-null build row (5 + 10 = 15) crossed with two probe rows (1, 2).
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var pipelines = createTestingV2Planner().bind(task, prepared(task, hashFragment), buffer).pipelines();
            assertThat(pipelines).hasSize(3);
            runRemoteInput(task, pipelines.get(0), new Page(createLongsBlock(5L)));
            assertThat(run(task, pipelines.get(1))).containsExactly(1);
            runRemoteInput(task, pipelines.get(2), new Page(createLongsBlock(1L, 2L)));
            assertThat(toMaterializedResult(ImmutableList.of(BIGINT, BIGINT), pages(buffer)).getMaterializedRows())
                    .extracting(MaterializedRow::getFields)
                    .containsExactlyInAnyOrder(ImmutableList.of(1L, 15L), ImmutableList.of(2L, 15L));
            assertClosed(task, buffer, pipelines);

            // NULL build row flows through ProjectNode (null + 10 = null) and crosses with probe rows.
            var nullTask = v2TaskContext(executor, executor, session);
            var nullBuffer = outputBuffer(nullTask);
            var nullPipelines = createTestingV2Planner().bind(nullTask, prepared(nullTask, hashFragment), nullBuffer).pipelines();
            runRemoteInput(nullTask, nullPipelines.get(0), new Page(createLongsBlock((Long) null)));
            assertThat(run(nullTask, nullPipelines.get(1))).containsExactly(1);
            runRemoteInput(nullTask, nullPipelines.get(2), new Page(createLongsBlock(1L, 2L)));
            assertThat(toMaterializedResult(ImmutableList.of(BIGINT, BIGINT), pages(nullBuffer)).getMaterializedRows())
                    .extracting(MaterializedRow::getFields)
                    .containsExactlyInAnyOrder(Arrays.asList(1L, null), Arrays.asList(2L, null));
            assertClosed(nullTask, nullBuffer, nullPipelines);

            // Empty broadcast build produces zero output rows and finishes cleanly.
            var emptyTask = v2TaskContext(executor, executor, session);
            var emptyBuffer = outputBuffer(emptyTask);
            var emptyPipelines = createTestingV2Planner().bind(emptyTask, prepared(emptyTask, hashFragment), emptyBuffer).pipelines();
            runRemoteInput(emptyTask, emptyPipelines.get(0));
            assertThat(run(emptyTask, emptyPipelines.get(1))).containsExactly(0);
            runRemoteInput(emptyTask, emptyPipelines.get(2), new Page(createLongsBlock(1L, 2L)));
            assertThat(pages(emptyBuffer)).isEmpty();
            assertClosed(emptyTask, emptyBuffer, emptyPipelines);
        }
    }

    // As in Q54, a broadcast cross join builds its own filters in a hash-distributed fragment whose
    // probe reads no scan, so only other stages consume them. Task partition zero reports the
    // replicated build's domain to the coordinator: its values, admitting NULL once the build holds
    // one, or NONE for an empty build. The other tasks collect nothing. Once every local probe finished,
    // task zero's build still runs to report, as scans in other stages may wait for the filter, while
    // another task's build stops.
    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    void testBroadcastCrossJoinDynamicFilters(int partition)
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        String unsupportedJoin = "Unsupported JoinNode at ";
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var probe = new RemoteSourceNode(new PlanNodeId("probe"), new PlanFragmentId("probe_stage"), ImmutableList.of(FIRST), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var remote = new RemoteSourceNode(new PlanNodeId("build"), new PlanFragmentId("build_stage"), ImmutableList.of(SECOND), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var broadcast = gatheringExchange(new PlanNodeId("gather"), LOCAL, remote);
        var join = builder.join(
                INNER,
                probe,
                broadcast,
                ImmutableList.of(),
                ImmutableList.of(FIRST),
                ImmutableList.of(SECOND),
                Optional.empty(),
                Optional.of(DistributionType.REPLICATED),
                ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, SECOND));
        var hashFragment = fragment(join, FIXED_HASH_DISTRIBUTION, ImmutableList.of());
        assertThat(prepare(session, hashFragment)).isInstanceOf(Prepared.class);
        // A probe that reads a scan in this fragment could consume the filter itself
        var scanProbe = new ProjectNode(new PlanNodeId("alias"), PLAN_FRAGMENT.getRoot(), Assignments.of(FIRST, SYMBOL.toSymbolReference()));
        var scanJoin = join.replaceChildren(ImmutableList.of(scanProbe, broadcast));
        assertThat(prepare(session, fragment(scanJoin, FIXED_HASH_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID))))
                .isEqualTo(new Declined(unsupportedJoin + join.getId()));
        assertThat(prepare(session, fragment(((JoinNode) scanJoin).withoutDynamicFilters(), FIXED_HASH_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID))))
                .isInstanceOf(Prepared.class);
        // A gathered build holds only part of the values in each task
        var gathered = gatheringExchange(
                new PlanNodeId("gathered_gather"),
                LOCAL,
                new RemoteSourceNode(new PlanNodeId("gathered"), new PlanFragmentId("build_stage"), ImmutableList.of(SECOND), Optional.empty(), GATHER, RetryPolicy.NONE));
        assertThat(prepare(session, fragment(join.replaceChildren(ImmutableList.of(probe, gathered)), FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                .isEqualTo(new Declined(unsupportedJoin + join.getId()));

        // The one projection over the broadcast can compute the filtered column
        var add = PLANNER_CONTEXT.getMetadata().resolveOperator(getCharVarcharCoercion(session), ADD, ImmutableList.of(BIGINT, BIGINT));
        var projected = new Symbol(BIGINT, "projected");
        var project = new ProjectNode(
                new PlanNodeId("project"),
                remote,
                Assignments.builder()
                        .putIdentity(SECOND)
                        .put(projected, new Call(add, ImmutableList.of(SECOND.toSymbolReference(), new Constant(BIGINT, 10L))))
                        .build());
        var projectedJoin = builder.join(
                INNER,
                probe,
                gatheringExchange(new PlanNodeId("projected_gather"), LOCAL, project),
                ImmutableList.of(),
                ImmutableList.of(FIRST),
                ImmutableList.of(projected),
                Optional.empty(),
                Optional.of(DistributionType.REPLICATED),
                ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, projected));
        var projectedFragment = fragment(projectedJoin, FIXED_HASH_DISTRIBUTION, ImmutableList.of());

        try (var executor = newSingleThreadScheduledExecutor();
                var scheduler = FairScheduler.newInstance(1)) {
            for (boolean probesFirst : ImmutableList.of(false, true)) {
                for (boolean empty : ImmutableList.of(false, true)) {
                    var state = new TaskStateMachine(new TaskId(new StageId("test_query", 0), partition, 0), executor);
                    var task = v2TaskContext(executor, executor, session, state);
                    var buffer = outputBuffer(task);
                    var pipelines = createTestingV2Planner().bind(task, prepared(task, projectedFragment), buffer).pipelines();
                    assertThat(pipelines).hasSize(3);
                    var publisher = pipelines.get(1);
                    if (probesFirst) {
                        runRemoteInput(task, pipelines.get(2));
                    }
                    if (empty) {
                        runRemoteInput(task, pipelines.get(0));
                    }
                    else {
                        runRemoteInput(task, pipelines.get(0), new Page(createLongsBlock(5L, null, 7L)));
                    }
                    assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEmpty();
                    if (probesFirst) {
                        var driver = task.addPipelineContext(publisher.getPipelineId(), false, false, false).addDriverContext();
                        var build = TestingExchangeDriver.submit(scheduler, driver, publisher.source(), publisher.operators(), publisher.sink(), publisher::noMoreDrivers);
                        if (partition == 0) {
                            build.awaitSuccess();
                        }
                        else {
                            assertThatThrownBy(() -> build.done().get(10, SECONDS)).hasCauseInstanceOf(DownstreamFinishedException.class);
                        }
                    }
                    else {
                        assertThat(run(task, publisher)).containsExactly(empty ? 0 : 3);
                    }
                    // The domain holds the projected values
                    Map<DynamicFilterId, Domain> expected = partition != 0
                            ? ImmutableMap.of()
                            : ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, empty ? Domain.none(BIGINT) : Domain.create(ValueSet.of(BIGINT, 15L, 17L), true));
                    assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).containsExactlyEntriesOf(expected);
                    if (!probesFirst) {
                        runRemoteInput(task, pipelines.get(2), new Page(createLongsBlock(1L, 2L)));
                    }
                    assertThat(toMaterializedResult(ImmutableList.of(BIGINT, BIGINT), pages(buffer)).getMaterializedRows()).hasSize(empty || probesFirst ? 0 : 6);
                    assertClosed(task, buffer, pipelines);
                }
            }
        }
    }

    // As in Q22, the scan probing a broadcast cross join in a source-distributed fragment consumes the
    // join's own filter. The scan waits before it reads until the build has delivered that filter,
    // here NONE for an empty build, and never waits for the build of any other join in its stage.
    // The join's second filter, which nothing here consumes, reaches only the coordinator. A scan that
    // consumes neither filter reads before the build finishes, and both reach only the coordinator.
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCrossJoinDynamicFilterWaitsForItsBuild(boolean shortCircuit)
            throws Exception
    {
        var session = Session.builder(TEST_SESSION)
                .setSystemProperty(TASK_CONCURRENCY, "4")
                .setSystemProperty(JOIN_SHORT_CIRCUIT_ENABLED, Boolean.toString(shortCircuit))
                .build();
        String unsupportedJoin = "Unsupported JoinNode at ";
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var build = gatheringExchange(
                new PlanNodeId("gather"),
                LOCAL,
                new RemoteSourceNode(new PlanNodeId("remote"), new PlanFragmentId("build"), ImmutableList.of(FIRST), Optional.empty(), REPLICATE, RetryPolicy.NONE));
        var otherId = new DynamicFilterId("coordinator");
        var externalId = new DynamicFilterId("external");
        var local = createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), DYNAMIC_FILTER_SOURCE_ID, BIGINT, SYMBOL.toSymbolReference());
        var other = createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), otherId, BIGINT, SYMBOL.toSymbolReference());
        var filter = new FilterNode(new PlanNodeId("filter"), PLAN_FRAGMENT.getRoot(), local);
        var join = builder.join(
                INNER,
                filter,
                build,
                ImmutableList.of(),
                ImmutableList.of(SYMBOL),
                ImmutableList.of(FIRST),
                Optional.empty(),
                Optional.of(DistributionType.REPLICATED),
                ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, FIRST, externalId, FIRST));
        assertThat(prepare(session, PLAN_FRAGMENT.withRoot(join))).isInstanceOf(Prepared.class);
        // The scan may also consume a filter from another stage, or only that one, which leaves the
        // join's own filter to other stages. A filter between the consumer and the scan leaves no
        // scan that waits for the build.
        var both = new FilterNode(new PlanNodeId("filter"), PLAN_FRAGMENT.getRoot(), and(local, other));
        assertThat(prepare(session, PLAN_FRAGMENT.withRoot(join.replaceChildren(ImmutableList.of(both, build))))).isInstanceOf(Prepared.class);
        var unconsumed = join.replaceChildren(ImmutableList.of(new FilterNode(new PlanNodeId("filter"), PLAN_FRAGMENT.getRoot(), other), build));
        var plain = new FilterNode(new PlanNodeId("plain"), PLAN_FRAGMENT.getRoot(), comparison(LESS_THAN, new Constant(BIGINT, 0L), SYMBOL.toSymbolReference()));
        var separated = new FilterNode(new PlanNodeId("filter"), plain, local);
        assertThat(prepare(session, PLAN_FRAGMENT.withRoot(join.replaceChildren(ImmutableList.of(separated, build))))).isEqualTo(new Declined(unsupportedJoin + join.getId()));
        // A gathered build holds only part of the values in each task
        var gathered = gatheringExchange(
                new PlanNodeId("gathered_gather"),
                LOCAL,
                new RemoteSourceNode(new PlanNodeId("gathered"), new PlanFragmentId("build"), ImmutableList.of(FIRST), Optional.empty(), GATHER, RetryPolicy.NONE));
        assertThat(prepare(session, PLAN_FRAGMENT.withRoot(join.replaceChildren(ImmutableList.of(filter, gathered)))))
                .isEqualTo(new Declined(unsupportedJoin + join.getId()));

        for (var executed : ImmutableList.of(join, unconsumed)) {
            boolean scanWaits = executed == join;
            long readRows = scanWaits ? 0 : 1;
            try (var executor = newSingleThreadScheduledExecutor()) {
                var task = v2TaskContext(executor, executor, session);
                var buffer = outputBuffer(task);
                var plan = createTestingV2Planner().bind(task, prepared(task, PLAN_FRAGMENT.withRoot(executed)), buffer);
                // Only filters the scan consumes are registered, so none of the join's if another stage consumes them all
                assertThat(task.getLocalDynamicFiltersCollector().getRegisteredDynamicFilterIds()).containsExactly(scanWaits ? DYNAMIC_FILTER_SOURCE_ID : otherId);
                var input = plan.pipelines().getFirst();
                var publisher = plan.pipelines().get(1);
                var reader = plan.pipelines().getLast();
                assertThat(publisher.sink().name()).isEqualTo("NestedLoopBuildSink");
                assertThat(reader.source().name()).isEqualTo("TableScanBatchSource");
                assertThat(reader.operators()).extracting(OperatorFactory::name).endsWith("NestedLoopJoinOperator");
                var driver = task.addPipelineContext(reader.getPipelineId(), true, true, true).addDriverContext(1);
                var waits = new AtomicInteger();
                var control = new TestingControl()
                {
                    @Override
                    public void await(ListenableFuture<?> future, BlockedReason reason)
                    {
                        if (reason == BlockedReason.OPERATOR && !future.isDone()) {
                            waits.incrementAndGet();
                            // The scan waits before it reads, or the join waits with the row it read.
                            assertThat(driver.getOperatorStats().getFirst().getInputPositions()).isEqualTo(readRows);
                            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEmpty();
                            // Publish an empty build
                            input.remoteSplitReceiver().orElseThrow().noMoreSplits();
                            assertThat(run(task, input)).containsOnly(0);
                            assertThat(run(task, publisher)).containsExactly(0);
                        }
                        super.await(future, reason);
                    }
                };
                Driver.run(driver, control, reader.source(), reader.operators(), reader.sink(), Optional.of(SPLIT.split()), reader::noMoreDrivers);
                assertThat(waits).hasValue(1);
                assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains())
                        .isEqualTo(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, Domain.none(BIGINT), externalId, Domain.none(BIGINT)));
                assertThat(driver.getOperatorStats().getFirst().getInputPositions()).isEqualTo(readRows);
                assertThat(pages(buffer)).isEmpty();
                driver.finished();
                assertClosed(task, buffer, plan.pipelines());
            }
        }

        // As in Q54, task zero may get no probe splits while scans in other stages wait for its
        // filters. Its probe closes before the build gets input, and the build still reports.
        try (var executor = newSingleThreadScheduledExecutor();
                var scheduler = FairScheduler.newInstance(1)) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, PLAN_FRAGMENT.withRoot(unconsumed)), buffer);
            var publisher = plan.pipelines().get(1);
            plan.pipelines().getLast().noMoreDrivers();
            runRemoteInput(task, plan.pipelines().getFirst(), new Page(createLongsBlock(5L, null, 7L)));
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEmpty();
            var driver = task.addPipelineContext(publisher.getPipelineId(), false, false, false).addDriverContext();
            TestingExchangeDriver.submit(scheduler, driver, publisher.source(), publisher.operators(), publisher.sink(), publisher::noMoreDrivers).awaitSuccess();
            var values = Domain.create(ValueSet.of(BIGINT, 5L, 7L), true);
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains())
                    .isEqualTo(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, values, externalId, values));
            assertThat(pages(buffer)).isEmpty();
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    @Test
    void testSourceCrossJoinChainPreflight()
    {
        var session = TEST_SESSION;
        String unsupportedJoin = "Unsupported JoinNode at ";
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var scan = PLAN_FRAGMENT.getRoot();
        var probe = new FilterNode(new PlanNodeId("filter"), scan, comparison(LESS_THAN, new Constant(BIGINT, 0L), SYMBOL.toSymbolReference()));
        var first = gatheringExchange(
                new PlanNodeId("first_gather"),
                LOCAL,
                new RemoteSourceNode(new PlanNodeId("first"), new PlanFragmentId("first"), ImmutableList.of(FIRST), Optional.empty(), REPLICATE, RetryPolicy.NONE));
        var second = gatheringExchange(
                new PlanNodeId("second_gather"),
                LOCAL,
                new RemoteSourceNode(new PlanNodeId("second"), new PlanFragmentId("second"), ImmutableList.of(SECOND), Optional.empty(), REPLICATE, RetryPolicy.NONE));
        var inner = builder.join(INNER, DistributionType.REPLICATED, probe, first);
        var chain = builder.join(INNER, DistributionType.REPLICATED, inner, second);
        // As in Q09, the scan's split drivers probe a chain of gathered broadcasts.
        assertThat(prepare(session, fragment(chain, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID)))).isInstanceOf(Prepared.class);

        // Every link must build a gathered broadcast, not only the last one.
        var gathered = gatheringExchange(
                new PlanNodeId("gathered_gather"),
                LOCAL,
                new RemoteSourceNode(new PlanNodeId("gathered"), new PlanFragmentId("first"), ImmutableList.of(FIRST), Optional.empty(), GATHER, RetryPolicy.NONE));
        var gatheredInner = builder.join(INNER, DistributionType.REPLICATED, probe, gathered);
        assertThat(prepare(session, fragment(chain.replaceChildren(ImmutableList.of(gatheredInner, second)), SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID))))
                .isEqualTo(new Declined(unsupportedJoin + gatheredInner.getId()));
        // The scan may consume a filter from another stage, as with task retries, where the build
        // stage collects the cross join's filter,
        var consumer = new FilterNode(probe.getId(), scan, marker(DYNAMIC_FILTER_SOURCE_ID, SYMBOL));
        var remoteChain = chain.replaceChildren(ImmutableList.of(inner.replaceChildren(ImmutableList.of(consumer, first)), second));
        for (var remote : ImmutableList.of(builder.join(INNER, DistributionType.REPLICATED, consumer, first), remoteChain)) {
            assertThat(prepare(session, fragment(remote, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID)))).isInstanceOf(Prepared.class);
        }
        // but not one from a join outside the chain, which could make it wait on another build.
        var key = new Symbol(BIGINT, "key");
        var keys = gatheringExchange(new PlanNodeId("keys_gather"), LOCAL, new RemoteSourceNode(new PlanNodeId("keys"), new PlanFragmentId("keys"), ImmutableList.of(key), Optional.empty(), REPLICATE, RetryPolicy.NONE));
        var producer = builder.join(INNER, remoteChain, keys, ImmutableList.of(new EquiJoinClause(SYMBOL, key)), ImmutableList.of(SYMBOL), ImmutableList.of(key), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, key));
        assertThat(prepare(session, fragment(producer, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID))))
                .isEqualTo(new Declined(unsupportedJoin + chain.getId()));
        // The chain must end in the scan itself.
        var limited = new LimitNode(new PlanNodeId("limit"), probe, 5, false);
        assertThat(prepare(session, fragment(chain.replaceChildren(ImmutableList.of(inner.replaceChildren(ImmutableList.of(limited, first)), second)), SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID))))
                .isEqualTo(new Declined(unsupportedJoin + chain.getId()));

        // Connector-partitioned fragments accept scan probes (including partial aggregation and local dynamic filters).
        var fixed = new PartitioningHandle(Optional.of(TEST_CATALOG_HANDLE), Optional.of(new TpchTransactionHandle()), new TpchPartitioningHandle("orders", 15000));
        assertThat(prepare(session, fragment(chain, fixed, ImmutableList.of(TABLE_SCAN_NODE_ID)))).isInstanceOf(Prepared.class);
        var count = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of());
        var partialCount = new AggregationNode(new PlanNodeId("partial"), probe, ImmutableMap.of(new Symbol(BIGINT, "c"), aggregate(count)), globalAggregation(), ImmutableList.of(), Step.PARTIAL, Optional.empty());
        assertThat(prepare(session, fragment(builder.join(INNER, DistributionType.REPLICATED, partialCount, first), fixed, ImmutableList.of(TABLE_SCAN_NODE_ID)))).isInstanceOf(Prepared.class);
        var rangeCross = builder.join(INNER, consumer, first, ImmutableList.of(), ImmutableList.of(SYMBOL), ImmutableList.of(FIRST), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, FIRST));
        assertThat(prepare(session, fragment(rangeCross, fixed, ImmutableList.of(TABLE_SCAN_NODE_ID)))).isInstanceOf(Prepared.class);

        // Connector-partitioned fragments also admit partitioned equi-join links above the scan.
        var partBuild = gatheringExchange(
                new PlanNodeId("part_build_gather"),
                LOCAL,
                new RemoteSourceNode(new PlanNodeId("part_build"), new PlanFragmentId("part_build"), ImmutableList.of(FIRST), Optional.empty(), REPARTITION, RetryPolicy.NONE));
        for (var joinType : ImmutableList.of(INNER, LEFT, RIGHT, FULL)) {
            var partEqui = builder.join(joinType, DistributionType.PARTITIONED, probe, partBuild, new EquiJoinClause(SYMBOL, FIRST));
            var partCross = builder.join(INNER, DistributionType.REPLICATED, partEqui, second);
            assertThat(prepare(session, fragment(partCross, fixed, ImmutableList.of(TABLE_SCAN_NODE_ID)))).isInstanceOf(Prepared.class);
            assertThat(prepare(session, fragment(partCross, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID))))
                    .isEqualTo(new Declined(unsupportedJoin + partCross.getId()));
        }
        var buildScanId = new PlanNodeId("build_scan");
        var buildScan = new TableScanNode(buildScanId, TEST_TABLE_HANDLE, ImmutableList.of(FIRST), ImmutableMap.of(FIRST, new TestingColumnHandle("first")), TupleDomain.all(), Optional.empty(), false, Optional.of(true));
        var colocatedEqui = builder.join(INNER, DistributionType.PARTITIONED, probe, gatheringExchange(new PlanNodeId("colocated_gather"), LOCAL, buildScan), new EquiJoinClause(SYMBOL, FIRST));
        assertThat(prepare(session, fragment(builder.join(INNER, DistributionType.REPLICATED, colocatedEqui, second), fixed, ImmutableList.of(buildScanId, TABLE_SCAN_NODE_ID)))).isInstanceOf(Prepared.class);
        // A join with its own filters probes only through broadcast links, never one whose build scans in this stage.
        var colocatedConsumer = colocatedEqui.replaceChildren(ImmutableList.of(consumer, colocatedEqui.getRight()));
        var dfColocatedCross = builder.join(INNER, colocatedConsumer, second, ImmutableList.of(), ImmutableList.of(SYMBOL), ImmutableList.of(SECOND), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, SECOND));
        assertThat(prepare(session, fragment(dfColocatedCross, fixed, ImmutableList.of(buildScanId, TABLE_SCAN_NODE_ID))))
                .isEqualTo(new Declined(unsupportedJoin + dfColocatedCross.getId()));
        var partInner = builder.join(INNER, DistributionType.PARTITIONED, probe, partBuild, new EquiJoinClause(SYMBOL, FIRST));
        var dfPartCross = builder.join(INNER, partInner, second, ImmutableList.of(), ImmutableList.of(SYMBOL, FIRST), ImmutableList.of(SECOND), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, SECOND));
        // Filters that nothing in this stage consumes hold no scan here, so they leave the chain any link,
        assertThat(prepare(session, fragment(dfPartCross, fixed, ImmutableList.of(TABLE_SCAN_NODE_ID)))).isInstanceOf(Prepared.class);
        // unlike a filter that a scan elsewhere in this stage consumes, or one the chain's scan consumes beside them.
        var external = new DynamicFilterId("external");
        var consumingBuild = gatheringExchange(new PlanNodeId("colocated_gather"), LOCAL, new FilterNode(new PlanNodeId("build_filter"), buildScan, marker(DYNAMIC_FILTER_SOURCE_ID, FIRST)));
        var buildConsumer = dfColocatedCross.replaceChildren(ImmutableList.of(colocatedEqui.replaceChildren(ImmutableList.of(probe, consumingBuild)), second));
        var mixedFilters = ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, SECOND, external, SECOND);
        var mixedColocated = builder.join(INNER, colocatedConsumer, second, ImmutableList.of(), ImmutableList.of(SYMBOL), ImmutableList.of(SECOND), Optional.empty(), Optional.of(DistributionType.REPLICATED), mixedFilters);
        for (var unsupported : ImmutableList.of(buildConsumer, mixedColocated)) {
            assertThat(prepare(session, fragment(unsupported, fixed, ImmutableList.of(buildScanId, TABLE_SCAN_NODE_ID))))
                    .isEqualTo(new Declined(unsupportedJoin + unsupported.getId()));
        }
        var mixedCross = builder.join(INNER, consumer, second, ImmutableList.of(), ImmutableList.of(SYMBOL), ImmutableList.of(SECOND), Optional.empty(), Optional.of(DistributionType.REPLICATED), mixedFilters);
        assertThat(prepare(session, fragment(mixedCross, fixed, ImmutableList.of(TABLE_SCAN_NODE_ID)))).isInstanceOf(Prepared.class);
        var zeroKeyCross = builder.join(INNER, DistributionType.REPLICATED, builder.join(RIGHT, DistributionType.PARTITIONED, probe, partBuild), second);
        assertThat(prepare(session, fragment(zeroKeyCross, fixed, ImmutableList.of(TABLE_SCAN_NODE_ID))))
                .isEqualTo(new Declined(unsupportedJoin + zeroKeyCross.getId()));

        // A replicated equi-join or AssignUniqueId in the scan-probe chain feeds its own dynamic filter to the scan.
        var replicatedEqui = builder.join(INNER, consumer, first, ImmutableList.of(new EquiJoinClause(SYMBOL, FIRST)), ImmutableList.of(SYMBOL), ImmutableList.of(FIRST), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, FIRST));
        assertThat(prepare(session, fragment(builder.join(INNER, DistributionType.REPLICATED, replicatedEqui, second), SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID)))).isInstanceOf(Prepared.class);
        // As in Q20, the scan also consumes a filter from another stage beside the link's.
        var linkAndRemote = new FilterNode(probe.getId(), scan, and(marker(DYNAMIC_FILTER_SOURCE_ID, SYMBOL), marker(new DynamicFilterId("remote"), SYMBOL)));
        var remoteLink = replicatedEqui.replaceChildren(ImmutableList.of(linkAndRemote, first));
        assertThat(prepare(session, fragment(builder.join(INNER, DistributionType.REPLICATED, remoteLink, second), SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID)))).isInstanceOf(Prepared.class);
        // As in Q54, cross joins with their own filters stack over a static filter and the link. The
        // scan consumes all three filters, and each producer expects it, so it waits for every build,
        // or only for the link's, where the cross joins bound a column that another stage scans.
        var lower = new DynamicFilterId("lower");
        var upper = new DynamicFilterId("upper");
        var stackedScan = new FilterNode(probe.getId(), scan, and(marker(DYNAMIC_FILTER_SOURCE_ID, SYMBOL), marker(lower, SYMBOL), marker(upper, SYMBOL)));
        var lowerCross = builder.join(INNER, replicatedEqui.replaceChildren(ImmutableList.of(stackedScan, first)), second, ImmutableList.of(), ImmutableList.of(SYMBOL), ImmutableList.of(SECOND), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of(lower, SECOND));
        var between = new FilterNode(new PlanNodeId("between"), lowerCross, comparison(LESS_THAN, SECOND.toSymbolReference(), SYMBOL.toSymbolReference()));
        var stacked = builder.join(INNER, between, keys, ImmutableList.of(), ImmutableList.of(SYMBOL), ImmutableList.of(key), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of(upper, key));
        var stackedOverLink = stacked.replaceChildren(ImmutableList.of(between.replaceChildren(ImmutableList.of(lowerCross.replaceChildren(ImmutableList.of(replicatedEqui, second)))), keys));
        for (var stack : ImmutableList.of(stacked, stackedOverLink)) {
            assertThat(prepare(session, fragment(stack, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID)))).isInstanceOf(Prepared.class);
        }
        var unique = new Symbol(BIGINT, "unique");
        var uniqueScan = new AssignUniqueId(new PlanNodeId("uid"), consumer, unique);
        var uniqueCross = builder.join(INNER, uniqueScan, first, ImmutableList.of(), ImmutableList.of(SYMBOL, unique), ImmutableList.of(FIRST), Optional.empty(), Optional.of(DistributionType.REPLICATED), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, FIRST));
        var hashUnique = new AggregationNode(new PlanNodeId("u_hash"), uniqueCross, ImmutableMap.of(), singleGroupingSet(ImmutableList.of(unique)), ImmutableList.of(), Step.SINGLE, Optional.empty());
        assertThat(prepare(session, fragment(hashUnique, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID)))).isInstanceOf(Prepared.class);
        var streamUnique = new AggregationNode(new PlanNodeId("u_stream"), uniqueCross, ImmutableMap.of(), singleGroupingSet(ImmutableList.of(unique)), ImmutableList.of(unique), Step.SINGLE, Optional.empty());
        assertThat(prepare(session, fragment(streamUnique, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID)))).isEqualTo(new Declined("Single stream required above scan " + TABLE_SCAN_NODE_ID));
        var hashNoCross = new AggregationNode(new PlanNodeId("u_no_cross"), new AssignUniqueId(new PlanNodeId("uid2"), probe, unique), ImmutableMap.of(), singleGroupingSet(ImmutableList.of(unique)), ImmutableList.of(), Step.SINGLE, Optional.empty());
        assertThat(prepare(session, fragment(hashNoCross, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID)))).isInstanceOf(Prepared.class);
    }

    private static AggregationNode gatheredCounts(Session session, String name, Symbol... symbols)
    {
        var count = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of(BIGINT));
        var remote = new RemoteSourceNode(new PlanNodeId(name), new PlanFragmentId(name), ImmutableList.copyOf(symbols), Optional.empty(), GATHER, RetryPolicy.NONE);
        var gather = gatheringExchange(new PlanNodeId(name + "_gather"), LOCAL, remote);
        var calls = ImmutableMap.<Symbol, Aggregation>builder();
        for (Symbol symbol : symbols) {
            calls.put(symbol, aggregate(count, symbol));
        }
        return new AggregationNode(new PlanNodeId(name + "_final"), gather, calls.buildOrThrow(), globalAggregation(), ImmutableList.of(), Step.FINAL, Optional.empty());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testPartitionedDynamicFilter(boolean outerDriver)
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var probe = new RemoteSourceNode(new PlanNodeId("remote"), new PlanFragmentId("child"), ImmutableList.of(SYMBOL), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var rows = new ValuesNode(new PlanNodeId("build"), ImmutableList.of(FIRST, SECOND), ImmutableList.of(row(1, 42L), row(2, 42L)));
        // A second source of the exchange, a FULL join, holds its columns in the other order
        var otherFirst = new Symbol(BIGINT, "other_first");
        var otherSecond = new Symbol(BIGINT, "other_second");
        var otherProbe = new RemoteSourceNode(new PlanNodeId("other_probe"), new PlanFragmentId("other_probe"), ImmutableList.of(otherSecond), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var otherRows = new RemoteSourceNode(new PlanNodeId("other_rows"), new PlanFragmentId("other_rows"), ImmutableList.of(otherFirst), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var others = builder.join(FULL, DistributionType.PARTITIONED, otherProbe, gatheringExchange(new PlanNodeId("other_gather"), LOCAL, otherRows), new EquiJoinClause(otherSecond, otherFirst));
        var hash = partitionedExchange(new PlanNodeId("hash"), LOCAL, rows, ImmutableList.of(SECOND));
        var build = new ExchangeNode(hash.getId(), REPARTITION, LOCAL, hash.getPartitioningScheme(), ImmutableList.of(rows, others), ImmutableList.of(rows.getOutputSymbols(), ImmutableList.of(otherFirst, otherSecond)), Optional.empty());
        var clause = new EquiJoinClause(SYMBOL, SECOND);
        var join = builder.join(INNER, probe, build, ImmutableList.of(clause), probe.getOutputSymbols(), ImmutableList.of(), Optional.empty(), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, SECOND));
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment(join)), buffer);
            assertThat(task.getLocalDynamicFiltersCollector().getRegisteredDynamicFilterIds()).isEmpty();
            var outer = plan.pipelines().get(3);
            // The FULL join stages its matched row from its probe pipeline, and its unmatched build
            // row, whose null key the domain allows, from its outer driver
            runRemoteInput(task, plan.pipelines().getFirst(), new Page(createLongsBlock(45, 46)));
            assertThat(run(task, plan.pipelines().get(1))).containsExactly(2);
            runRemoteInput(task, plan.pipelines().get(4), new Page(createLongsBlock(45)));
            // Each source stages the exchange's columns of its rows, and each finalizer finishes
            // its partition's filter shard and builds its partition once the last producer closes.
            // The projected build is empty. The collected key is channel 1 of the exchange's output.
            assertThat(run(task, plan.pipelines().get(2))).containsExactly(2);
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEmpty();
            if (outerDriver) {
                assertThat(run(task, outer)).containsExactly(1);
                assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEmpty();
                assertThat(run(task, plan.pipelines().get(5))).hasSize(4);
                assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains())
                        .containsExactlyEntriesOf(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, Domain.create(ValueSet.of(BIGINT, 42L, 45L), true)));
            }
            else {
                // Without its outer driver, the FULL join's pipelines close with too few drivers, last,
                // and abandon the build
                outer.noMoreDrivers();
                assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEmpty();
                plan.pipelines().get(5).noMoreDrivers();
            }
            var reader = plan.pipelines().getLast();
            reader.remoteSplitReceiver().orElseThrow().noMoreSplits();
            reader.noMoreDrivers();
            assertClosed(task, buffer, plan.pipelines());
        }

        var wrong = builder.join(INNER, probe, build, ImmutableList.of(clause), probe.getOutputSymbols(), ImmutableList.of(), Optional.empty(), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, FIRST));
        assertThat(prepare(session, fragment(wrong))).isInstanceOf(Declined.class);
        var expression = createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), DYNAMIC_FILTER_SOURCE_ID, BIGINT, SYMBOL.toSymbolReference());
        var consumer = new FilterNode(new PlanNodeId("consumer"), PLAN_FRAGMENT.getRoot(), expression);
        for (var sources : ImmutableList.of(ImmutableList.<PlanNode>of(consumer, join), ImmutableList.<PlanNode>of(join, consumer))) {
            var exchange = hashUnion(new PlanNodeId("union"), sources, ImmutableList.of(SYMBOL), ImmutableList.of(SYMBOL));
            assertThat(prepare(session, PLAN_FRAGMENT.withRoot(exchange))).isEqualTo(new Declined("Unsupported local dynamic filter"));
        }
    }

    @Test
    void testChainedJoinDynamicFilters()
    {
        // No scan in the chain consumes either filter
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var probe = new RemoteSourceNode(new PlanNodeId("remote"), new PlanFragmentId("child"), ImmutableList.of(SYMBOL), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var lowerFirst = new Symbol(BIGINT, "lower_first");
        var lowerKey = new Symbol(BIGINT, "lower_key");
        var lowerRows = new ValuesNode(new PlanNodeId("lower_rows"), ImmutableList.of(lowerFirst, lowerKey), ImmutableList.of(
                new Row(ImmutableList.of(new Constant(BIGINT, 1L), new Constant(BIGINT, 7L))),
                new Row(ImmutableList.of(new Constant(BIGINT, 2L), new Constant(BIGINT, 42L)))));
        var lowerId = new DynamicFilterId("lower");
        var lower = builder.join(
                INNER,
                probe,
                partitionedExchange(new PlanNodeId("lower_hash"), LOCAL, lowerRows, ImmutableList.of(lowerKey)),
                ImmutableList.of(new EquiJoinClause(SYMBOL, lowerKey)),
                ImmutableList.of(SYMBOL),
                ImmutableList.of(),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of(lowerId, lowerKey));
        var upperRows = new ValuesNode(new PlanNodeId("upper_rows"), ImmutableList.of(FIRST, SECOND), ImmutableList.of(row(1, 42L), row(2, 45L)));
        var upperBuild = partitionedExchange(new PlanNodeId("upper_hash"), LOCAL, upperRows, ImmutableList.of(SECOND));
        var projected = new ProjectNode(new PlanNodeId("project"), lower, Assignments.identity(ImmutableList.of(SYMBOL)));
        var upper = builder.join(
                INNER,
                projected,
                upperBuild,
                ImmutableList.of(new EquiJoinClause(SYMBOL, SECOND)),
                ImmutableList.of(SYMBOL),
                ImmutableList.of(),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, SECOND));

        // The upper join probes the lower one, so no scan in this task waits for either build,
        // and both publish their domains only to the coordinator
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment(upper)), buffer);
            assertThat(task.getLocalDynamicFiltersCollector().getRegisteredDynamicFilterIds()).isEmpty();
            var pipelines = plan.pipelines();
            assertThat(pipelines).hasSize(5);
            for (var pipeline : pipelines.subList(0, 4)) {
                assertThat(run(task, pipeline)).isNotEmpty();
            }
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).containsExactlyInAnyOrderEntriesOf(ImmutableMap.of(
                    lowerId, Domain.multipleValues(BIGINT, ImmutableList.of(7L, 42L)),
                    DYNAMIC_FILTER_SOURCE_ID, Domain.multipleValues(BIGINT, ImmutableList.of(42L, 45L))));
            assertThat(task.getLocalDynamicFiltersCollector().getRegisteredDynamicFilterIds()).isEmpty();
            var reader = pipelines.getLast();
            reader.remoteSplitReceiver().orElseThrow().noMoreSplits();
            reader.noMoreDrivers();
            assertClosed(task, buffer, plan.pipelines());
        }

        // A chain over a scan declines, even when the scan consumes none of its filters
        var declined = new Declined("Unsupported partitioned dynamic filter at " + upper.getId());
        var scanned = ((JoinNode) lower.replaceChildren(ImmutableList.of(PLAN_FRAGMENT.getRoot(), lower.getRight()))).withoutDynamicFilters();
        assertThat(prepare(session, PLAN_FRAGMENT.withRoot(upper.replaceChildren(ImmutableList.of(scanned, upperBuild))))).isEqualTo(declined);
        // and when the scan consumes the filter of the upper join
        var consumer = new FilterNode(new PlanNodeId("consumer"), PLAN_FRAGMENT.getRoot(), marker(DYNAMIC_FILTER_SOURCE_ID, SYMBOL));
        var consumed = ((JoinNode) lower.replaceChildren(ImmutableList.of(consumer, lower.getRight()))).withoutDynamicFilters();
        assertThat(prepare(session, PLAN_FRAGMENT.withRoot(upper.replaceChildren(ImmutableList.of(consumed, upperBuild))))).isEqualTo(declined);
    }

    private static ExchangeNode remoteHashBuild()
    {
        var remote = new RemoteSourceNode(new PlanNodeId("remote"), new PlanFragmentId("build"), ImmutableList.of(FIRST, SECOND), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        return partitionedExchange(new PlanNodeId("hash"), LOCAL, remote, ImmutableList.of(SECOND));
    }

    private static JoinNode groupedProbeJoin(Session session)
    {
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var build = remoteHashBuild();
        var marker = createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), DYNAMIC_FILTER_SOURCE_ID, BIGINT, SYMBOL.toSymbolReference());
        var filter = new FilterNode(new PlanNodeId("probe"), PLAN_FRAGMENT.getRoot(), marker);
        var count = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of());
        var partial = new AggregationNode(
                new PlanNodeId("partial"),
                filter,
                ImmutableMap.of(new Symbol(BIGINT, "count"), aggregate(count)),
                singleGroupingSet(ImmutableList.of(SYMBOL)),
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.empty());
        return builder.join(INNER, partial, build, ImmutableList.of(new EquiJoinClause(SYMBOL, SECOND)), partial.getOutputSymbols(), ImmutableList.of(), Optional.empty(), Optional.of(DistributionType.PARTITIONED), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, SECOND));
    }

    @Test
    void testSingleAggregationRequiresSplitOwnership()
    {
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var date = new Symbol(DATE, "date");
        var price = new Symbol(createDecimalType(25, 4), "price");
        var columns = ImmutableList.of(SYMBOL, price, date);
        var scan = builder.tableScan(table -> table.setNodeId(TABLE_SCAN_NODE_ID).setSymbols(columns).setAssignmentsForSymbols(columns).setUseConnectorNodePartitioning(Optional.of(true)));
        var cutoff = new Constant(DATE, 9000L);
        var after = comparison(LESS_THAN, cutoff, date.toSymbolReference());
        var local = marker(DYNAMIC_FILTER_SOURCE_ID, SYMBOL);
        var filter = new FilterNode(new PlanNodeId("filter"), scan, and(after, local));
        var probe = new ProjectNode(new PlanNodeId("probe"), filter, Assignments.identity(SYMBOL, price));
        var build = remoteHashBuild();
        var join = builder.join(
                INNER,
                probe,
                build,
                ImmutableList.of(new EquiJoinClause(SYMBOL, SECOND)),
                probe.getOutputSymbols(),
                ImmutableList.of(FIRST),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, SECOND));
        var project = new ProjectNode(new PlanNodeId("project"), join, Assignments.identity(price, SYMBOL, FIRST));
        var sum = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "sum", ImmutableList.of(price.type()));
        var total = new Symbol(sum.signature().getReturnType(), "total");
        var single = new AggregationNode(
                new PlanNodeId("single"),
                project,
                ImmutableMap.of(total, aggregate(sum, price)),
                singleGroupingSet(ImmutableList.of(SYMBOL, FIRST)),
                ImmutableList.of(),
                Step.SINGLE,
                Optional.empty());
        var fixed = new PartitioningHandle(Optional.of(TEST_CATALOG_HANDLE), Optional.of(new TpchTransactionHandle()), new TpchPartitioningHandle("orders", 15000));
        var sources = ImmutableList.of(TABLE_SCAN_NODE_ID);
        var fragment = fragment(single, fixed, sources);
        assertThat(prepare(TEST_SESSION, fragment)).isInstanceOf(Prepared.class);

        var remapped = Assignments.builder().put(SYMBOL, FIRST.toSymbolReference()).putIdentity(FIRST).putIdentity(price).build();
        var count = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "count", ImmutableList.of());
        var countSingle = AggregationNode.builderFrom(single).setAggregations(ImmutableMap.of(new Symbol(BIGINT, "count"), aggregate(count))).build();
        assertThat(prepare(TEST_SESSION, fragment(countSingle, fixed, sources))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(countSingle, fixed, sources), countSingle)).isFalse();
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment, single)).isTrue();
        var streamable = AggregationNode.builderFrom(single).setPreGroupedSymbols(single.getGroupingKeys()).build();
        assertThat(prepare(TEST_SESSION, fragment(streamable, fixed, sources))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(TEST_SESSION, fragment(streamable, fixed, sources), streamable)).isFalse();
        for (var unsupported : ImmutableList.of(
                AggregationNode.builderFrom(single).setGroupingSets(globalAggregation()).build(),
                AggregationNode.builderFrom(single).setGroupingSets(singleGroupingSet(ImmutableList.of(FIRST))).build(),
                single.replaceChildren(ImmutableList.of(new ProjectNode(project.getId(), join, remapped))),
                single.replaceChildren(ImmutableList.of(project.replaceChildren(ImmutableList.of(join.withoutDynamicFilters())))),
                single.replaceChildren(ImmutableList.of(roundRobinExchange(new PlanNodeId("shuffle"), LOCAL, project))))) {
            assertThat(prepare(TEST_SESSION, fragment(unsupported, fixed, sources))).isInstanceOf(Declined.class);
        }
        assertThat(prepare(Session.builder(TEST_SESSION).setSystemProperty(SPILL_ENABLED, "true").build(), fragment)).isInstanceOf(Prepared.class);
        assertThat(prepare(Session.builder(TEST_SESSION).setSystemProperty(RETRY_POLICY, "TASK").build(), fragment)).isInstanceOf(Prepared.class);

        var unsupportedProbe = new Declined("Unsupported split aggregation probe at " + join.getId());
        var unsupportedBuild = new Declined("Unsupported partitioned dynamic filter build at " + join.getId());
        var unsupportedConsumer = new Declined("Unsupported partitioned dynamic filter consumer at " + join.getId());
        var remote = (RemoteSourceNode) getOnlyElement(build.getSources());
        var cycle = new RemoteSourceNode(remote.getId(), fragment.getId(), remote.getOutputSymbols(), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var broadcast = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), remote.getOutputSymbols(), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var cast = createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), DYNAMIC_FILTER_SOURCE_ID, BIGINT, new Cast(SYMBOL.toSymbolReference(), BIGINT));
        var changedKey = new ProjectNode(probe.getId(), filter, Assignments.of(SYMBOL, new Constant(BIGINT, 1L), price, price.toSymbolReference()));
        var unpartitioned = filter.replaceChildren(ImmutableList.of(scan.withUseConnectorNodePartitioning(false)));
        var probeExchange = roundRobinExchange(new PlanNodeId("probe_exchange"), LOCAL, probe);
        Function<PlanNode, PlanFragment> withJoin = candidate -> fragment(single.replaceChildren(ImmutableList.of(project.replaceChildren(ImmutableList.of(candidate)))), fixed, sources);
        for (var candidate : ImmutableList.of(
                join.replaceChildren(ImmutableList.of(changedKey, build)),
                join.replaceChildren(ImmutableList.of(probe.replaceChildren(ImmutableList.of(unpartitioned)), build)),
                join.replaceChildren(ImmutableList.of(probeExchange, build)))) {
            assertThat(prepare(TEST_SESSION, withJoin.apply(candidate))).isEqualTo(unsupportedProbe);
        }
        for (var candidate : ImmutableList.of(
                join.replaceChildren(ImmutableList.of(probe, partitionedExchange(build.getId(), LOCAL, remote, ImmutableList.of(FIRST)))),
                join.replaceChildren(ImmutableList.of(probe, build.replaceChildren(ImmutableList.of(cycle)))),
                join.replaceChildren(ImmutableList.of(probe, build.replaceChildren(ImmutableList.of(broadcast)))))) {
            assertThat(prepare(TEST_SESSION, withJoin.apply(candidate))).isEqualTo(unsupportedBuild);
        }
        // Gathered builds and general colocated filter predicates route through colocatedProbe.
        assertThat(prepare(TEST_SESSION, withJoin.apply(join.replaceChildren(ImmutableList.of(probe, gatheringExchange(build.getId(), LOCAL, remote)))))).isInstanceOf(Prepared.class);
        for (var predicate : ImmutableList.of(local, and(after, cast), and(after, local, marker(new DynamicFilterId("other"), SYMBOL)), and(local, comparison(LESS_THAN, date.toSymbolReference(), cutoff)))) {
            assertThat(prepare(TEST_SESSION, withJoin.apply(join.replaceChildren(ImmutableList.of(probe.replaceChildren(ImmutableList.of(new FilterNode(filter.getId(), scan, predicate))), build))))).isInstanceOf(Prepared.class);
        }
        for (var predicate : ImmutableList.of(after, and(after, local, local))) {
            assertThat(prepare(TEST_SESSION, withJoin.apply(join.replaceChildren(ImmutableList.of(probe.replaceChildren(ImmutableList.of(new FilterNode(filter.getId(), scan, predicate))), build))))).isEqualTo(unsupportedConsumer);
        }
        // A colocated leaf-scan gathered build feeds streaming split aggregations when listed before the probe scan.
        var buildScanId = new PlanNodeId("build_scan");
        var buildScan = builder.tableScan(table -> table.setNodeId(buildScanId).setSymbols(ImmutableList.of(FIRST, SECOND)).setAssignmentsForSymbols(ImmutableList.of(FIRST, SECOND)).setUseConnectorNodePartitioning(Optional.of(true)));
        var leafStreaming = streamable.replaceChildren(ImmutableList.of(project.replaceChildren(ImmutableList.of(join.replaceChildren(ImmutableList.of(probe, gatheringExchange(build.getId(), LOCAL, buildScan)))))));
        assertThat(prepare(TEST_SESSION, fragment(leafStreaming, fixed, ImmutableList.of(buildScanId, TABLE_SCAN_NODE_ID)))).isInstanceOf(Prepared.class);
        assertThat(prepare(TEST_SESSION, fragment(leafStreaming, fixed, ImmutableList.of(TABLE_SCAN_NODE_ID, buildScanId)))).isEqualTo(new Declined("Unsupported partitioned dynamic filter source order at " + join.getId()));
        assertThat(prepare(TEST_SESSION, fragment(single, SINGLE_DISTRIBUTION, sources))).isEqualTo(new Declined("Unsupported partitioned dynamic filter at " + join.getId()));
        assertThat(prepare(TEST_SESSION, fragment(single, fixed, ImmutableList.of(TABLE_SCAN_NODE_ID, new PlanNodeId("extra"))))).isEqualTo(new Declined("Missing split sources: [extra]"));
        var incompatible = new Declined("Incompatible stream requirement above split aggregation single");
        var order = new OrderingScheme(ImmutableList.of(SYMBOL), ImmutableMap.of(SYMBOL, ASC_NULLS_LAST));
        assertThat(prepare(TEST_SESSION, fragment.withRoot(new LimitNode(new PlanNodeId("limit"), single, 1, false)))).isEqualTo(incompatible);
        assertThat(prepare(TEST_SESSION, fragment.withRoot(mergingExchange(new PlanNodeId("merge"), LOCAL, single, order)))).isEqualTo(incompatible);
    }

    @Test
    void testSingleAggregationOverDirectJoinProbe()
            throws Exception
    {
        Session session = TEST_SESSION;
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var quantityType = createDecimalType(12, 2);
        var quantity = new Symbol(quantityType, "quantity");
        var columns = ImmutableList.of(SYMBOL, quantity);
        var scan = builder.tableScan(table -> table
                .setTableHandle(TEST_TABLE_HANDLE)
                .setNodeId(TABLE_SCAN_NODE_ID)
                .setSymbols(columns)
                .setAssignmentsForSymbols(columns)
                .setUseConnectorNodePartitioning(Optional.of(true)));
        var local = marker(DYNAMIC_FILTER_SOURCE_ID, SYMBOL);
        var filter = new FilterNode(new PlanNodeId("filter"), scan, local);
        var build = remoteHashBuild();
        var join = builder.join(
                INNER,
                filter,
                build,
                ImmutableList.of(new EquiJoinClause(SYMBOL, SECOND)),
                columns,
                ImmutableList.of(FIRST),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, SECOND));
        var sum = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "sum", ImmutableList.of(quantityType));
        var total = new Symbol(sum.signature().getReturnType(), "total");
        var single = new AggregationNode(
                new PlanNodeId("single"),
                join,
                ImmutableMap.of(total, aggregate(sum, quantity)),
                singleGroupingSet(ImmutableList.of(SYMBOL, FIRST)),
                ImmutableList.of(),
                Step.SINGLE,
                Optional.empty());
        var fixed = new PartitioningHandle(Optional.of(TEST_CATALOG_HANDLE), Optional.of(new TpchTransactionHandle()), new TpchPartitioningHandle("orders", 15000));
        var sources = ImmutableList.of(TABLE_SCAN_NODE_ID);
        var fragment = fragment(single, fixed, sources);
        assertThat(prepare(session, fragment)).isInstanceOf(Prepared.class);
        // Optional identity projection above the join also composes with the direct probe.
        var project = new ProjectNode(new PlanNodeId("project"), join, Assignments.identity(SYMBOL, FIRST, quantity));
        assertThat(prepare(session, fragment(single.replaceChildren(ImmutableList.of(project)), fixed, sources))).isInstanceOf(Prepared.class);

        var count = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of());
        var leftJoin = builder.join(
                LEFT,
                filter,
                build,
                ImmutableList.of(new EquiJoinClause(SYMBOL, SECOND)),
                columns,
                ImmutableList.of(FIRST),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, SECOND));
        var countSingle = AggregationNode.builderFrom(single).setAggregations(ImmutableMap.of(new Symbol(BIGINT, "count"), aggregate(count))).build();
        assertThat(prepare(session, fragment(countSingle, fixed, sources))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(session, fragment(countSingle, fixed, sources), countSingle)).isFalse();
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(session, fragment, single)).isTrue();
        var streamable = AggregationNode.builderFrom(single).setPreGroupedSymbols(single.getGroupingKeys()).build();
        assertThat(prepare(session, fragment(streamable, fixed, sources))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(session, fragment(streamable, fixed, sources), streamable)).isFalse();
        for (var unsupported : ImmutableList.of(
                AggregationNode.builderFrom(single).setGroupingSets(globalAggregation()).build(),
                AggregationNode.builderFrom(single).setGroupingSets(singleGroupingSet(ImmutableList.of(FIRST))).build(),
                single.replaceChildren(ImmutableList.of(join.withoutDynamicFilters())),
                single.replaceChildren(ImmutableList.of(leftJoin)))) {
            assertThat(prepare(session, fragment(unsupported, fixed, sources))).isInstanceOf(Declined.class);
        }
        assertThat(prepare(Session.builder(session).setSystemProperty(SPILL_ENABLED, "true").build(), fragment)).isInstanceOf(Prepared.class);

        var unsupportedProbe = new Declined("Unsupported split aggregation probe at " + join.getId());
        var unsupportedBuild = new Declined("Unsupported partitioned dynamic filter build at " + join.getId());
        var unsupportedConsumer = new Declined("Unsupported partitioned dynamic filter consumer at " + join.getId());
        var remote = (RemoteSourceNode) getOnlyElement(build.getSources());
        var cycle = new RemoteSourceNode(remote.getId(), fragment.getId(), remote.getOutputSymbols(), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var broadcast = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), remote.getOutputSymbols(), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var cast = createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), DYNAMIC_FILTER_SOURCE_ID, BIGINT, new Cast(SYMBOL.toSymbolReference(), BIGINT));
        var unpartitioned = filter.replaceChildren(ImmutableList.of(scan.withUseConnectorNodePartitioning(false)));
        Function<PlanNode, PlanFragment> withJoin = candidate -> fragment(single.replaceChildren(ImmutableList.of(candidate)), fixed, sources);
        assertThat(prepare(session, withJoin.apply(join.replaceChildren(ImmutableList.of(unpartitioned, build))))).isEqualTo(unsupportedProbe);
        for (var candidate : ImmutableList.of(
                join.replaceChildren(ImmutableList.of(filter, partitionedExchange(build.getId(), LOCAL, remote, ImmutableList.of(FIRST)))),
                join.replaceChildren(ImmutableList.of(filter, build.replaceChildren(ImmutableList.of(cycle)))),
                join.replaceChildren(ImmutableList.of(filter, build.replaceChildren(ImmutableList.of(broadcast)))))) {
            assertThat(prepare(session, withJoin.apply(candidate))).isEqualTo(unsupportedBuild);
        }
        assertThat(prepare(session, withJoin.apply(join.replaceChildren(ImmutableList.of(filter, gatheringExchange(build.getId(), LOCAL, remote)))))).isInstanceOf(Prepared.class);
        for (var predicate : ImmutableList.of(and(local, new IsNull(quantity.toSymbolReference())), cast, and(local, marker(new DynamicFilterId("other"), SYMBOL)))) {
            assertThat(prepare(session, withJoin.apply(join.replaceChildren(ImmutableList.of(new FilterNode(filter.getId(), scan, predicate), build))))).isInstanceOf(Prepared.class);
        }
        assertThat(prepare(session, withJoin.apply(join.replaceChildren(ImmutableList.of(new FilterNode(filter.getId(), scan, and(local, local)), build))))).isEqualTo(unsupportedConsumer);
        assertThat(prepare(session, fragment(single, SINGLE_DISTRIBUTION, sources))).isEqualTo(new Declined("Unsupported partitioned dynamic filter at " + join.getId()));
        assertThat(prepare(session, fragment(single, fixed, ImmutableList.of(TABLE_SCAN_NODE_ID, new PlanNodeId("extra"))))).isEqualTo(new Declined("Missing split sources: [extra]"));

        var incompatible = new Declined("Incompatible stream requirement above split aggregation single");
        var order = new OrderingScheme(ImmutableList.of(SYMBOL), ImmutableMap.of(SYMBOL, ASC_NULLS_LAST));
        assertThat(prepare(session, fragment.withRoot(new LimitNode(new PlanNodeId("limit"), single, 1, false)))).isEqualTo(incompatible);
        assertThat(prepare(session, fragment.withRoot(mergingExchange(new PlanNodeId("merge"), LOCAL, single, order)))).isEqualTo(incompatible);

        // Execute across two splits with disjoint connector-partitioned keys; each split completes its own groups.
        var splitPages = ImmutableList.of(
                new Page(createLongsBlock(1, 1, 99), createShortDecimalsBlock("10.25", "20.50", "100.00")),
                new Page(createLongsBlock(3, 3), createShortDecimalsBlock("5.00", "7.25")));
        var domain = Domain.multipleValues(BIGINT, ImmutableList.of(1L, 3L));
        var splitIndex = new AtomicInteger();
        var planner = pageSourcePlanner((cols, dynamicFilter, memory) -> {
            assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(cols.getFirst(), domain)));
            return new FixedPageSource(ImmutableList.of(splitPages.get(splitIndex.getAndIncrement())), memory);
        });
        var runSession = Session.builder(session).setSystemProperty(TASK_CONCURRENCY, "2").build();
        try (var executor = newSingleThreadScheduledExecutor()) {
            var state = new TaskStateMachine(new TaskId(new StageId("test_query", 0), 1, 0), executor);
            var task = v2TaskContext(executor, executor, runSession, state);
            var buffer = outputBuffer(task);
            var plan = planner.bind(task, prepared(task, fragment), buffer);
            var input = plan.pipelines().getFirst();
            var buildPipeline = plan.pipelines().get(1);
            var probePipeline = plan.pipelines().getLast();
            assertThat(probePipeline.source().name()).isEqualTo("TableScanBatchSource");
            assertThat(probePipeline.operators()).extracting(OperatorFactory::name)
                    .containsSubsequence("HashJoinOperator", "HashAggregationOperator");

            runRemoteInput(task, input, new Page(createLongsBlock(100, 200), createLongsBlock(1, 3)));
            var builders = task.addPipelineContext(buildPipeline.getPipelineId(), false, false, false);
            for (int i = 0; i < 2; i++) {
                var driver = builders.addDriverContext();
                Driver.run(driver, new TestingControl(), buildPipeline.source(), buildPipeline.operators(), buildPipeline.sink(), Optional.empty(), () -> {});
                driver.finished();
            }
            buildPipeline.noMoreDrivers();

            var probes = task.addPipelineContext(probePipeline.getPipelineId(), true, true, true);
            for (int i = 0; i < splitPages.size(); i++) {
                var driver = probes.addDriverContext(i + 1);
                Driver.run(driver, new TestingControl(), probePipeline.source(), probePipeline.operators(), probePipeline.sink(), Optional.of(SPLIT.split()), () -> {});
                driver.finished();
            }
            probePipeline.noMoreDrivers();
            assertThat(splitIndex).hasValue(2);
            var totalType = createDecimalType(38, 2);
            var rows = toMaterializedResult(ImmutableList.of(BIGINT, BIGINT, totalType), pages(buffer)).getMaterializedRows();
            assertThat(rows.stream().map(row -> row.getFields()).toList()).containsExactlyInAnyOrder(
                    ImmutableList.of(1L, 100L, decimal("30.75", totalType)),
                    ImmutableList.of(3L, 200L, decimal("12.25", totalType)));
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    @Test
    void testColocatedAggregatedBuildDynamicFilter()
            throws Exception
    {
        Session session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var buildScanId = new PlanNodeId("build_scan");
        var probeScanId = TABLE_SCAN_NODE_ID;
        var buildKey = new Symbol(BIGINT, "build_key");
        var quantityType = createDecimalType(12, 2);
        var quantity = new Symbol(quantityType, "quantity");
        var partialState = new Symbol(VARBINARY, "partial_sum");
        var totalType = createDecimalType(38, 2);
        var totalSum = new Symbol(totalType, "total_sum");
        var custKey = new Symbol(BIGINT, "cust_key");

        var buildColumns = ImmutableList.of(buildKey, quantity);
        var buildScan = builder.tableScan(table -> table
                .setTableHandle(TEST_TABLE_HANDLE)
                .setNodeId(buildScanId)
                .setSymbols(buildColumns)
                .setAssignmentsForSymbols(buildColumns)
                .setUseConnectorNodePartitioning(Optional.of(true)));
        var sum = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "sum", ImmutableList.of(quantityType));
        var partial = new AggregationNode(
                new PlanNodeId("partial"),
                buildScan,
                ImmutableMap.of(partialState, aggregate(sum, quantity)),
                singleGroupingSet(ImmutableList.of(buildKey)),
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.empty());
        var localHash = partitionedExchange(new PlanNodeId("local_hash"), LOCAL, partial, ImmutableList.of(buildKey));
        var finalAgg = new AggregationNode(
                new PlanNodeId("final"),
                localHash,
                ImmutableMap.of(totalSum, aggregate(sum, partialState)),
                singleGroupingSet(ImmutableList.of(buildKey)),
                ImmutableList.of(),
                Step.FINAL,
                Optional.empty());
        var having = new FilterNode(new PlanNodeId("having"), finalAgg, comparison(GREATER_THAN, totalSum.toSymbolReference(), new Constant(totalType, Int128.valueOf(30000L))));
        var buildProject = new ProjectNode(new PlanNodeId("build_project"), having, Assignments.identity(buildKey));

        var probeColumns = ImmutableList.of(SYMBOL, custKey);
        var probeScan = builder.tableScan(table -> table
                .setTableHandle(TEST_TABLE_HANDLE)
                .setNodeId(probeScanId)
                .setSymbols(probeColumns)
                .setAssignmentsForSymbols(probeColumns)
                .setUseConnectorNodePartitioning(Optional.of(true)));
        var coordFilter = marker(new DynamicFilterId("coord_cust"), custKey);
        var localFilter = marker(DYNAMIC_FILTER_SOURCE_ID, SYMBOL);
        var probeFilter = new FilterNode(new PlanNodeId("probe_filter"), probeScan, and(coordFilter, localFilter));

        var join = builder.join(
                INNER,
                probeFilter,
                buildProject,
                ImmutableList.of(new EquiJoinClause(SYMBOL, buildKey)),
                probeColumns,
                ImmutableList.of(),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, buildKey));

        var fixed = new PartitioningHandle(Optional.of(TEST_CATALOG_HANDLE), Optional.of(new TpchTransactionHandle()), new TpchPartitioningHandle("orders", 15000));
        var orderedSources = ImmutableList.of(buildScanId, probeScanId);
        var fragment = fragment(join, fixed, orderedSources);
        assertThat(prepare(session, fragment)).isInstanceOf(Prepared.class);
        assertThat(joinBindings(session, fragment)).containsExactlyEntriesOf(ImmutableMap.of(
                join.getId(), new JoinBinding(FIXED, Optional.of(new JoinDynamicFilters(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, buildKey), ImmutableSet.of(probeScanId), false)), Optional.empty())));

        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment), buffer);
            assertThat(plan.pipelines()).hasSize(3);
            assertThat(plan.pipelines().get(0).getSourceId()).contains(buildScanId);
            assertThat(plan.pipelines().get(0).getDriverInstances()).isEmpty();
            assertThat(plan.pipelines().get(1).getSourceId()).isEmpty();
            assertThat(plan.pipelines().get(1).getDriverInstances()).hasValue(4);
            assertThat(plan.pipelines().get(2).getSourceId()).contains(probeScanId);
            assertThat(plan.pipelines().get(2).getDriverInstances()).isEmpty();
            buffer.destroy();
        }

        var declined = new Declined("Unsupported partitioned dynamic filter build at " + join.getId());
        var notColocated = new Declined("Unsupported partitioned dynamic filter at " + join.getId());
        var singleStreamBuild = new Declined("Single stream required above exchange " + localHash.getId());
        // Liveness requires the build scan before the probe scan in partitionedSources
        assertThat(prepare(session, fragment(join, fixed, ImmutableList.of(probeScanId, buildScanId)))).isEqualTo(declined);
        assertThat(prepare(session, fragment(join, SINGLE_DISTRIBUTION, orderedSources))).isEqualTo(notColocated);
        assertThat(prepare(session, fragment(join, SOURCE_DISTRIBUTION, orderedSources))).isEqualTo(notColocated);
        // A non-leaf fragment (carrying any remote source) declines even when the join shape matches.
        var outerKey = new Symbol(BIGINT, "outer_key");
        var outerBuild = gatheringExchange(
                new PlanNodeId("outer_gather"),
                LOCAL,
                new RemoteSourceNode(new PlanNodeId("outer_remote"), new PlanFragmentId("outer_stage"), ImmutableList.of(outerKey), Optional.empty(), REPARTITION, RetryPolicy.NONE));
        var nonLeafJoin = builder.join(INNER, DistributionType.PARTITIONED, join, outerBuild, new EquiJoinClause(SYMBOL, outerKey));
        assertThat(prepare(session, fragment(nonLeafJoin, fixed, orderedSources))).isEqualTo(declined);

        // A repartitioned remote probe brings the rows of this task's buckets and waits for no build, so each reader
        // builds its partition and the filter is collected for the coordinator only
        var remoteProbe = new RemoteSourceNode(new PlanNodeId("remote_probe"), new PlanFragmentId("probe_stage"), ImmutableList.of(SYMBOL), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var remoteProbeJoin = builder.join(
                INNER,
                remoteProbe,
                buildProject,
                ImmutableList.of(new EquiJoinClause(SYMBOL, buildKey)),
                ImmutableList.of(SYMBOL),
                ImmutableList.of(),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, buildKey));
        var remoteProbeFragment = fragment(remoteProbeJoin, fixed, ImmutableList.of(buildScanId));
        assertThat(prepare(session, remoteProbeFragment)).isInstanceOf(Prepared.class);
        assertThat(joinBindings(session, remoteProbeFragment)).containsExactlyEntriesOf(ImmutableMap.of(
                remoteProbeJoin.getId(), new JoinBinding(FIXED, Optional.of(new JoinDynamicFilters(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, buildKey), ImmutableSet.of(), false)), Optional.empty())));
        // A scan-free join as probe must not get FIXED build streams
        var valuesKey = new Symbol(BIGINT, "values_key");
        var scanFreeJoin = builder.join(
                INNER,
                DistributionType.PARTITIONED,
                new ValuesNode(new PlanNodeId("values_probe"), ImmutableList.of(SYMBOL), ImmutableList.of(new Row(ImmutableList.of(new Constant(BIGINT, 1L))))),
                new ValuesNode(new PlanNodeId("values_build"), ImmutableList.of(valuesKey), ImmutableList.of(new Row(ImmutableList.of(new Constant(BIGINT, 1L))))),
                new EquiJoinClause(SYMBOL, valuesKey));
        var scanFreeProbeJoin = builder.join(
                INNER,
                scanFreeJoin,
                buildProject,
                ImmutableList.of(new EquiJoinClause(SYMBOL, buildKey)),
                ImmutableList.of(SYMBOL),
                ImmutableList.of(),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, buildKey));
        assertThat(prepare(session, fragment(scanFreeProbeJoin, fixed, ImmutableList.of(buildScanId)))).isEqualTo(singleStreamBuild);

        // LEFT join, two dynamic filters, join filter, and non-BIGINT key all decline on this build shape.
        var leftWithDf = builder.join(
                LEFT,
                probeFilter,
                buildProject,
                ImmutableList.of(new EquiJoinClause(SYMBOL, buildKey)),
                probeColumns,
                ImmutableList.of(),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, buildKey));
        assertThat(prepare(session, fragment(leftWithDf, fixed, orderedSources)))
                .isEqualTo(new Declined("Unsupported JoinNode at " + leftWithDf.getId()));
        var leftWithoutDf = builder.join(
                LEFT,
                probeScan,
                buildProject,
                ImmutableList.of(new EquiJoinClause(SYMBOL, buildKey)),
                probeColumns,
                ImmutableList.of(),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of());
        assertThat(prepare(session, fragment(leftWithoutDf, fixed, orderedSources))).isEqualTo(singleStreamBuild);
        var twoDfBuild = new ProjectNode(buildProject.getId(), having, Assignments.identity(buildKey, totalSum));
        var twoDfJoin = builder.join(
                INNER,
                probeFilter,
                twoDfBuild,
                ImmutableList.of(new EquiJoinClause(SYMBOL, buildKey)),
                probeColumns,
                ImmutableList.of(),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, buildKey, new DynamicFilterId("second_df"), totalSum));
        assertThat(prepare(session, fragment(twoDfJoin, fixed, orderedSources)))
                .isEqualTo(new Declined("Unsupported JoinNode at " + twoDfJoin.getId()));
        var filteredJoin = builder.join(
                INNER,
                probeFilter,
                buildProject,
                ImmutableList.of(new EquiJoinClause(SYMBOL, buildKey)),
                probeColumns,
                ImmutableList.of(),
                Optional.of(comparison(GREATER_THAN, custKey.toSymbolReference(), buildKey.toSymbolReference())),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, buildKey));
        assertThat(prepare(session, fragment(filteredJoin, fixed, orderedSources)))
                .isEqualTo(new Declined("Unsupported partitioned dynamic filter build at " + filteredJoin.getId()));

        var intBuildKey = new Symbol(INTEGER, "int_build_key");
        var intProbeKey = new Symbol(INTEGER, "int_probe_key");
        var intBuildScan = builder.tableScan(table -> table
                .setTableHandle(TEST_TABLE_HANDLE)
                .setNodeId(buildScanId)
                .setSymbols(ImmutableList.of(intBuildKey, quantity))
                .setAssignmentsForSymbols(ImmutableList.of(intBuildKey, quantity))
                .setUseConnectorNodePartitioning(Optional.of(true)));
        var intPartial = new AggregationNode(
                new PlanNodeId("int_partial"),
                intBuildScan,
                ImmutableMap.of(partialState, aggregate(sum, quantity)),
                singleGroupingSet(ImmutableList.of(intBuildKey)),
                ImmutableList.of(),
                Step.PARTIAL,
                Optional.empty());
        var intLocalHash = partitionedExchange(new PlanNodeId("int_local_hash"), LOCAL, intPartial, ImmutableList.of(intBuildKey));
        var intFinalAgg = new AggregationNode(
                new PlanNodeId("int_final"),
                intLocalHash,
                ImmutableMap.of(totalSum, aggregate(sum, partialState)),
                singleGroupingSet(ImmutableList.of(intBuildKey)),
                ImmutableList.of(),
                Step.FINAL,
                Optional.empty());
        var intHaving = new FilterNode(new PlanNodeId("int_having"), intFinalAgg, comparison(GREATER_THAN, totalSum.toSymbolReference(), new Constant(totalType, Int128.valueOf(30000L))));
        var intBuildProject = new ProjectNode(new PlanNodeId("int_build_project"), intHaving, Assignments.identity(intBuildKey));
        var intProbeScan = builder.tableScan(table -> table
                .setTableHandle(TEST_TABLE_HANDLE)
                .setNodeId(probeScanId)
                .setSymbols(ImmutableList.of(intProbeKey))
                .setAssignmentsForSymbols(ImmutableList.of(intProbeKey))
                .setUseConnectorNodePartitioning(Optional.of(true)));
        var intProbeFilter = new FilterNode(new PlanNodeId("int_probe_filter"), intProbeScan, marker(DYNAMIC_FILTER_SOURCE_ID, intProbeKey));
        var intJoin = builder.join(
                INNER,
                intProbeFilter,
                intBuildProject,
                ImmutableList.of(new EquiJoinClause(intProbeKey, intBuildKey)),
                ImmutableList.of(intProbeKey),
                ImmutableList.of(),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, intBuildKey));
        assertThat(prepare(session, fragment(intJoin, fixed, orderedSources)))
                .isEqualTo(new Declined("Unsupported partitioned dynamic filter build at " + intJoin.getId()));

        var random = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "random", ImmutableList.of());
        var nonDeterministicHaving = new FilterNode(having.getId(), finalAgg, comparison(GREATER_THAN, new Call(random, ImmutableList.of()), new Constant(DOUBLE, 0.5)));
        var dfHaving = new FilterNode(having.getId(), finalAgg, marker(new DynamicFilterId("bad_build_df"), buildKey));
        var buildWithDf = new FilterNode(new PlanNodeId("build_df"), buildScan, marker(new DynamicFilterId("build_scan_df"), buildKey));
        var unpartitionedBuild = partial.replaceChildren(ImmutableList.of(buildScan.withUseConnectorNodePartitioning(false)));
        var unpartitionedProbe = probeFilter.replaceChildren(ImmutableList.of(probeScan.withUseConnectorNodePartitioning(false)));
        var staticProbe = new FilterNode(probeFilter.getId(), probeScan, and(localFilter, new IsNull(custKey.toSymbolReference())));

        for (var unsupported : ImmutableList.of(
                join.replaceChildren(ImmutableList.of(probeFilter, buildProject.replaceChildren(ImmutableList.of(nonDeterministicHaving)))),
                join.replaceChildren(ImmutableList.of(probeFilter, buildProject.replaceChildren(ImmutableList.of(dfHaving)))),
                join.replaceChildren(ImmutableList.of(probeFilter, buildProject.replaceChildren(ImmutableList.of(having.replaceChildren(ImmutableList.of(
                        finalAgg.replaceChildren(ImmutableList.of(localHash.replaceChildren(ImmutableList.of(partial.replaceChildren(ImmutableList.of(buildWithDf)))))))))))),
                join.replaceChildren(ImmutableList.of(probeFilter, buildProject.replaceChildren(ImmutableList.of(having.replaceChildren(ImmutableList.of(
                        finalAgg.replaceChildren(ImmutableList.of(localHash.replaceChildren(ImmutableList.of(unpartitionedBuild)))))))))),
                join.replaceChildren(ImmutableList.of(probeFilter, buildProject.replaceChildren(ImmutableList.of(having.replaceChildren(ImmutableList.of(
                        finalAgg.replaceChildren(ImmutableList.of(gatheringExchange(localHash.getId(), LOCAL, partial))))))))),
                join.replaceChildren(ImmutableList.of(probeFilter, buildProject.replaceChildren(ImmutableList.of(having.replaceChildren(ImmutableList.of(
                        finalAgg.replaceChildren(ImmutableList.of(roundRobinExchange(localHash.getId(), LOCAL, partial))))))))),
                join.replaceChildren(ImmutableList.of(unpartitionedProbe, buildProject)))) {
            assertThat(prepare(session, fragment(unsupported, fixed, orderedSources))).isEqualTo(declined);
        }
        // A static filter runs in the probe scan's driver
        assertThat(prepare(session, fragment(join.replaceChildren(ImmutableList.of(staticProbe, buildProject)), fixed, orderedSources))).isInstanceOf(Prepared.class);
    }

    @Test
    void testGroupedProbeRequiresIndependentBuild()
    {
        var join = groupedProbeJoin(TEST_SESSION);
        var fixed = new PartitioningHandle(Optional.of(TEST_CATALOG_HANDLE), Optional.of(new TpchTransactionHandle()), new TpchPartitioningHandle("orders", 15000));
        var fragment = fragment(join, fixed, ImmutableList.of(TABLE_SCAN_NODE_ID));
        var partial = (AggregationNode) join.getLeft();
        var build = (ExchangeNode) join.getRight();
        var remote = (RemoteSourceNode) getOnlyElement(build.getSources());
        var declined = new Declined("Unsupported partitioned dynamic filter build at " + join.getId());
        // Past this route, the colocated rule takes the join, and declines a probe whose scan its
        // connector does not partition
        var unpartitioned = new Declined("Unsupported partitioned dynamic filter probe at " + join.getId());
        assertThat(prepare(TEST_SESSION, fragment)).isInstanceOf(Prepared.class);
        assertThat(prepare(TEST_SESSION, fragment(join, fixed, ImmutableList.of(TABLE_SCAN_NODE_ID, new PlanNodeId("other"))))).isEqualTo(unpartitioned);
        assertThat(prepare(TEST_SESSION, fragment(join, SINGLE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID))))
                .isEqualTo(new Declined("Unsupported partitioned dynamic filter at " + join.getId()));
        var wrong = partitionedExchange(build.getId(), LOCAL, remote, ImmutableList.of(FIRST));
        var cycle = new RemoteSourceNode(remote.getId(), fragment.getId(), remote.getOutputSymbols(), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        for (var unsupported : ImmutableList.of(wrong, build.replaceChildren(ImmutableList.of(cycle)))) {
            assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(partial, unsupported))))).isEqualTo(declined);
        }
        // A gathered build waits for no grouped probe
        assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(partial, gatheringExchange(build.getId(), LOCAL, remote))))))
                .isEqualTo(unpartitioned);
        var probe = (FilterNode) partial.getSource();
        var mixed = new FilterNode(probe.getId(), probe.getSource(), and(probe.getPredicate(), new IsNull(SYMBOL.toSymbolReference())));
        for (var unsupported : ImmutableList.of(partial.replaceChildren(ImmutableList.of(mixed)), AggregationNode.builderFrom(partial).setStep(Step.SINGLE).build())) {
            assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(unsupported, build))))).isEqualTo(unpartitioned);
        }
    }

    private enum ProbeEnd
    {
        COMPLETE,
        CANCEL,
        NO_SPLITS,
    }

    @ParameterizedTest
    @EnumSource(ProbeEnd.class)
    void testGroupedProbeWaitsForEveryBuildShard(ProbeEnd end)
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var fixed = new PartitioningHandle(Optional.of(TEST_CATALOG_HANDLE), Optional.of(new TpchTransactionHandle()), new TpchPartitioningHandle("orders", 15000));
        var fragment = fragment(groupedProbeJoin(session), fixed, ImmutableList.of(TABLE_SCAN_NODE_ID));
        // Gaps keep domain compaction from merging adjacent values.
        var keys = range(0, 64).mapToLong(i -> 2L * i + 1).boxed().toList();
        var domain = Domain.multipleValues(BIGINT, keys);
        var opens = new AtomicInteger();
        var planner = pageSourcePlanner((columns, dynamicFilter, memory) -> {
            opens.incrementAndGet();
            assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(getOnlyElement(columns), domain)));
            return new FixedPageSource(ImmutableList.of(new Page(createLongsBlock(7, 7, 100))), memory);
        });
        try (var executor = newSingleThreadScheduledExecutor()) {
            var state = new TaskStateMachine(new TaskId(new StageId("test_query", 0), 1, 0), executor);
            var task = v2TaskContext(executor, executor, session, state);
            var buffer = outputBuffer(task);
            var plan = planner.bind(task, prepared(task, fragment), buffer);
            var build = plan.pipelines().getFirst();
            var finalizers = plan.pipelines().get(1);
            var probe = plan.pipelines().getLast();
            assertThat(build.getDriverInstances()).hasValue(4);
            assertThat(probe.getSourceId()).contains(TABLE_SCAN_NODE_ID);

            // Each remote reader stages a quarter of the build and feeds its shard of the domain
            build.remoteSplitReceiver().orElseThrow().noMoreSplits();
            var builders = task.addPipelineContext(build.getPipelineId(), true, false, false);
            var shards = Lists.partition(keys, keys.size() / 4).iterator();
            Runnable publish = () -> {
                var driver = builders.addDriverContext();
                try (var source = remoteRows(build, 100, shards.next())) {
                    Driver.run(driver, new TestingControl(), source, build.operators(), build.sink(), Optional.empty(), () -> {});
                }
                assertThat(driver.getV2Accounting().operators().getLast().inputPositions()).isPositive();
                driver.finished();
            };
            for (int i = 0; i < 3; i++) {
                publish.run();
            }
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEmpty();

            if (end == ProbeEnd.NO_SPLITS) {
                probe.noMoreDrivers();
                try (var scheduler = FairScheduler.newInstance(1);
                        var source = remoteRows(build, 100, shards.next())) {
                    var last = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), source, build.operators(), build.sink(), build::noMoreDrivers);
                    assertThatThrownBy(() -> last.done().get(10, SECONDS)).hasCauseInstanceOf(DownstreamFinishedException.class);
                    assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).containsExactlyEntriesOf(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, Domain.none(BIGINT)));
                    // The abandoned build's finalizers never start
                    finalizers.noMoreDrivers();
                }
            }
            else {
                var driver = task.addPipelineContext(probe.getPipelineId(), true, true, true).addDriverContext(1);
                var control = new TestingControl()
                {
                    @Override
                    public void await(ListenableFuture<?> future, BlockedReason reason)
                    {
                        if (reason == BlockedReason.OPERATOR && !future.isDone()) {
                            assertThat(opens).hasValue(0);
                            assertThat(probe.isNoMoreDrivers()).isTrue();
                            if (end == ProbeEnd.CANCEL) {
                                throw new CancellationException();
                            }
                            publish.run();
                            build.noMoreDrivers();
                            run(task, finalizers);
                        }
                        super.await(future, reason);
                    }
                };
                Runnable read = () -> Driver.run(driver, control, probe.source(), probe.operators(), probe.sink(), Optional.of(SPLIT.split()), probe::noMoreDrivers);
                if (end == ProbeEnd.CANCEL) {
                    assertThatThrownBy(read::run).isInstanceOf(CancellationException.class);
                    build.noMoreDrivers();
                    finalizers.noMoreDrivers();
                    assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEmpty();
                }
                else {
                    read.run();
                    assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).containsExactlyEntriesOf(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, domain));
                    Page result = getOnlyElement(pages(buffer));
                    assertThat(result.getPositionCount()).isOne();
                    assertThat(BIGINT.getLong(result.getBlock(0), 0)).isEqualTo(7);
                    assertThat(BIGINT.getLong(result.getBlock(1), 0)).isEqualTo(2);
                }
                driver.finished();
            }
            assertThat(opens).hasValue(end == ProbeEnd.COMPLETE ? 1 : 0);
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    private static JoinNode directProbeJoin(Session session)
    {
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var part = new Symbol(BIGINT, "part");
        var supplier = new Symbol(BIGINT, "supplier");
        var columns = ImmutableList.of(SYMBOL, part, supplier);
        var scan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(TABLE_SCAN_NODE_ID).setSymbols(columns).setAssignmentsForSymbols(columns));
        var filter = new FilterNode(new PlanNodeId("probe"), scan, and(
                marker(new DynamicFilterId("supplier"), supplier),
                marker(new DynamicFilterId("part"), part),
                marker(DYNAMIC_FILTER_SOURCE_ID, SYMBOL)));
        return builder.join(
                INNER,
                filter,
                remoteHashBuild(),
                ImmutableList.of(new EquiJoinClause(SYMBOL, SECOND)),
                columns,
                ImmutableList.of(FIRST),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, SECOND));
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
    void testDirectProbePreflight()
    {
        var join = directProbeJoin(TEST_SESSION);
        var fixed = new PartitioningHandle(Optional.of(TEST_CATALOG_HANDLE), Optional.of(new TpchTransactionHandle()), new TpchPartitioningHandle("orders", 15000));
        var fragment = fragment(join, fixed, ImmutableList.of(TABLE_SCAN_NODE_ID));
        assertThat(prepare(TEST_SESSION, fragment)).isInstanceOf(Prepared.class);
        var probe = (FilterNode) join.getLeft();
        var scan = probe.getSource();
        var build = (ExchangeNode) join.getRight();
        var remote = (RemoteSourceNode) getOnlyElement(build.getSources());
        var declined = new Declined("Unsupported partitioned dynamic filter build at " + join.getId());
        // Past the direct route, the colocated rule takes the join, and declines a probe whose scan
        // its connector does not partition
        var unpartitioned = new Declined("Unsupported partitioned dynamic filter probe at " + join.getId());
        var local = marker(DYNAMIC_FILTER_SOURCE_ID, SYMBOL);
        var wrong = marker(DYNAMIC_FILTER_SOURCE_ID, scan.getOutputSymbols().getLast());
        var cast = createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), DYNAMIC_FILTER_SOURCE_ID, BIGINT, new Cast(SYMBOL.toSymbolReference(), BIGINT));
        var other = marker(new DynamicFilterId("other"), scan.getOutputSymbols().getLast());
        for (var predicate : ImmutableList.of(
                other,
                wrong,
                cast,
                and(local, wrong),
                and(local, local),
                and(local, other, other),
                and(local, new IsNull(SYMBOL.toSymbolReference())))) {
            var filter = new FilterNode(probe.getId(), scan, predicate);
            assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(filter, build))))).isEqualTo(unpartitioned);
        }
        // A filter under OR leaves the scan with no filter to wait for
        assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(new FilterNode(probe.getId(), scan, or(local, other)), build)))))
                .isEqualTo(new Declined("Unsupported partitioned dynamic filter consumer at " + join.getId()));
        var cycle = new RemoteSourceNode(remote.getId(), fragment.getId(), remote.getOutputSymbols(), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var reordered = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), remote.getOutputSymbols().reversed(), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        // A gathered build makes the join a colocated one
        var partitioned = probe.replaceChildren(ImmutableList.of(((TableScanNode) scan).withUseConnectorNodePartitioning(true)));
        assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(partitioned, gatheringExchange(build.getId(), LOCAL, remote)))))).isInstanceOf(Prepared.class);
        for (var unsupported : ImmutableList.of(
                partitionedExchange(build.getId(), LOCAL, remote, ImmutableList.of(FIRST)),
                build.replaceChildren(ImmutableList.of(cycle)))) {
            assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(probe, unsupported))))).isEqualTo(declined);
        }
        assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(probe, build.replaceChildren(ImmutableList.of(reordered)))))))
                .isEqualTo(unpartitioned);
        assertThat(prepare(TEST_SESSION, fragment(join, fixed, ImmutableList.of(TABLE_SCAN_NODE_ID, new PlanNodeId("extra"))))).isEqualTo(unpartitioned);
        assertThat(prepare(TEST_SESSION, fragment(join, SINGLE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID))))
                .isEqualTo(new Declined("Unsupported partitioned dynamic filter at " + join.getId()));
        var project = new ProjectNode(new PlanNodeId("project"), probe, Assignments.identity(probe.getOutputSymbols()));
        assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(project, build))))).isEqualTo(unpartitioned);

        // Neither an additional consumer nor a local producer for the supposedly
        // external part filter can share this fragment.
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var sibling = builder.tableScan(table -> table.setNodeId(new PlanNodeId("second_scan")).setSymbols(join.getOutputSymbols()).setAssignmentsForSymbols(join.getOutputSymbols()));
        var consumer = new FilterNode(new PlanNodeId("sibling"), sibling, local);
        var union = roundRobinUnion(new PlanNodeId("union"), ImmutableList.of(join, consumer), join.getOutputSymbols());
        assertThat(prepare(TEST_SESSION, fragment(union, fixed, ImmutableList.of(TABLE_SCAN_NODE_ID, sibling.getId())))).isEqualTo(unpartitioned);
        var source = new RemoteSourceNode(new PlanNodeId("other"), new PlanFragmentId("other"), join.getOutputSymbols(), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var producer = builder.join(
                new PlanNodeId("producer"),
                INNER,
                source,
                new ValuesNode(new PlanNodeId("keys"), ImmutableList.of(SECOND)),
                ImmutableList.of(new EquiJoinClause(SYMBOL, SECOND)),
                source.getOutputSymbols(),
                ImmutableList.of(),
                Optional.empty(),
                Optional.empty(),
                ImmutableMap.of(new DynamicFilterId("part"), SECOND));
        for (var children : ImmutableList.of(ImmutableList.<PlanNode>of(producer, join), ImmutableList.<PlanNode>of(join, producer))) {
            assertThat(prepare(TEST_SESSION, fragment(union.replaceChildren(children), fixed, ImmutableList.of(TABLE_SCAN_NODE_ID)))).isEqualTo(declined);
        }
    }

    private enum CoordinatorDelivery
    {
        ABSENT,
        LATE,
        CANCEL,
    }

    @ParameterizedTest
    @EnumSource(CoordinatorDelivery.class)
    void testDirectProbeOnlyWaitsForLocalBuild(CoordinatorDelivery delivery)
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").setSystemProperty(ENABLE_DYNAMIC_ROW_FILTERING, "true").build();
        var fixed = new PartitioningHandle(Optional.of(TEST_CATALOG_HANDLE), Optional.of(new TpchTransactionHandle()), new TpchPartitioningHandle("orders", 15000));
        var fragment = fragment(directProbeJoin(session), fixed, ImmutableList.of(TABLE_SCAN_NODE_ID));
        var keys = range(0, 64).mapToLong(i -> 2L * i + 1).boxed().toList();
        var domain = Domain.multipleValues(BIGINT, keys);
        var opened = new AtomicReference<DynamicFilter>();
        var connectorReady = new CompletableFuture<Void>();
        var planner = pageSourcePlanner((columns, dynamicFilter, memory) -> {
            assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(columns.getFirst(), domain)));
            assertThat(dynamicFilter.isBlocked()).isNotDone();
            opened.set(dynamicFilter);
            var page = new Page(createLongsBlock(7, 7, 9, 100), createLongsBlock(1, 1, 2, 1), createLongsBlock(4, 5, 4, 4));
            return new FixedPageSource(ImmutableList.of(page), memory)
            {
                @Override
                public CompletableFuture<?> isBlocked()
                {
                    return connectorReady;
                }
            };
        });
        try (var executor = newSingleThreadScheduledExecutor();
                var scheduler = FairScheduler.newInstance(1)) {
            var state = new TaskStateMachine(new TaskId(new StageId("test_query", 0), 1, 0), executor);
            var task = v2TaskContext(executor, executor, session, state);
            var buffer = outputBuffer(task);
            var plan = planner.bind(task, prepared(task, fragment), buffer);
            var build = plan.pipelines().getFirst();
            var finalizers = plan.pipelines().get(1);
            var probe = plan.pipelines().getLast();
            assertThat(build.getDriverInstances()).hasValue(4);
            assertThat(probe.getSourceId()).contains(TABLE_SCAN_NODE_ID);
            // Each remote reader stages a quarter of the build and feeds its shard of the domain
            build.remoteSplitReceiver().orElseThrow().noMoreSplits();
            var builders = task.addPipelineContext(build.getPipelineId(), true, false, false);
            var sources = Lists.partition(keys, keys.size() / 4).stream().map(shard -> remoteRows(build, 42, shard)).toList();
            var reader = submitScan(scheduler, task, probe);
            reader.assertBlocked(BlockedReason.OPERATOR);
            for (int i = 0; i < 3; i++) {
                var shard = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), sources.get(i), build.operators(), build.sink(), () -> {});
                shard.awaitSuccess();
                assertThat(shard.driver().getOperatorStats().getLast().getInputPositions()).isPositive();
            }
            reader.assertBlocked(BlockedReason.OPERATOR);
            assertThat(opened).hasNullValue();
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEmpty();
            if (delivery == CoordinatorDelivery.CANCEL) {
                reader.owner().get(10, SECONDS).cancel();
                assertThatThrownBy(reader::awaitSuccess).hasCauseInstanceOf(CancellationException.class);
                // Too few build drivers abandon the build, whose finalizers never start
                build.noMoreDrivers();
                finalizers.noMoreDrivers();
                assertThat(opened).hasNullValue();
                assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).isEmpty();
            }
            else {
                var last = TestingExchangeDriver.submit(scheduler, builders.addDriverContext(), sources.getLast(), build.operators(), build.sink(), build::noMoreDrivers);
                last.awaitSuccess();
                assertThat(last.driver().getOperatorStats().getLast().getInputPositions()).isPositive();
                run(task, finalizers);
                reader.assertBlocked(BlockedReason.SOURCE);
                assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains()).containsExactlyEntriesOf(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, domain));
                if (delivery == CoordinatorDelivery.LATE) {
                    task.addDynamicFilter(ImmutableMap.of(new DynamicFilterId("part"), Domain.singleValue(BIGINT, 1L), new DynamicFilterId("supplier"), Domain.singleValue(BIGINT, 4L)));
                }
                connectorReady.complete(null);
                reader.awaitSuccess();
                var page = getOnlyElement(pages(buffer));
                assertThat(opened.get().isComplete()).isEqualTo(delivery == CoordinatorDelivery.LATE);
                var rows = range(0, page.getPositionCount())
                        .mapToObj(position -> range(0, 4).mapToObj(channel -> BIGINT.getObjectValue(page.getBlock(channel), position)).toList())
                        .toList();
                var expected = List.of(List.of(7L, 1L, 4L, 42L), List.of(7L, 1L, 5L, 42L), List.of(9L, 2L, 4L, 42L));
                assertThat(rows).isEqualTo(delivery == CoordinatorDelivery.LATE ? expected.subList(0, 1) : expected);
            }
            sources.forEach(EndpointFactory::close);
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    private static TestingExchangeDriver submitScan(FairScheduler scheduler, TaskContext task, PipelinePlan probe)
    {
        var driver = task.addPipelineContext(probe.getPipelineId(), true, true, true).addDriverContext(1);
        var blocked = new TestingBlockedReason();
        var owner = SettableFuture.<DriverScheduler>create();
        var done = scheduler.submit(scheduler.createGroup("scan"), 0, slot -> {
            try (var control = new DriverScheduler(driver, slot, blocked::block, _ -> {})) {
                owner.set(control);
                Driver.run(driver, control, probe.source(), probe.operators(), probe.sink(), Optional.of(SPLIT.split()), probe::noMoreDrivers);
            }
        });
        return new TestingExchangeDriver(driver, blocked, owner, done);
    }

    static PlanFragment projectedColocatedJoin(boolean streamingDistinct)
    {
        return projectedColocatedJoin(streamingDistinct, BIGINT);
    }

    static PlanFragment projectedColocatedJoin(boolean streamingDistinct, Type keyType)
    {
        var buildKey = keyType.equals(BIGINT) ? FIRST : new Symbol(keyType, "build_key");
        var probeKey = keyType.equals(BIGINT) ? SYMBOL : new Symbol(keyType, "probe_key");
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var payload = new Symbol(BIGINT, "payload");
        var buildColumns = ImmutableList.of(buildKey, payload);
        var orders = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE)
                .setSymbols(buildColumns)
                .setAssignmentsForSymbols(buildColumns)
                .setUseConnectorNodePartitioning(Optional.of(true)));
        var predicate = comparison(LESS_THAN, buildKey.toSymbolReference(), new Constant(keyType, 10L));
        var build = new ProjectNode(new PlanNodeId("build"), new FilterNode(new PlanNodeId("static"), orders, predicate), Assignments.identity(buildColumns));
        var gather = gatheringExchange(new PlanNodeId("gather"), LOCAL, build);

        var flag = new Symbol(createVarcharType(1), "flag");
        var commit = new Symbol(DATE, "commit");
        var receipt = new Symbol(DATE, "receipt");
        var probeColumns = streamingDistinct ? ImmutableList.of(probeKey, commit, receipt) : ImmutableList.of(probeKey, flag, SECOND);
        var scan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE)
                .setNodeId(TABLE_SCAN_NODE_ID)
                .setSymbols(probeColumns)
                .setAssignmentsForSymbols(probeColumns)
                .setUseConnectorNodePartitioning(Optional.of(true)));
        var condition = streamingDistinct ?
                comparison(LESS_THAN, commit.toSymbolReference(), receipt.toSymbolReference()) :
                comparison(EQUAL, flag.toSymbolReference(), new Constant(flag.type(), utf8Slice("R")));
        var filter = new FilterNode(new PlanNodeId("filter"), scan, and(condition, marker(DYNAMIC_FILTER_SOURCE_ID, probeKey)));
        var project = new ProjectNode(new PlanNodeId("probe"), filter, streamingDistinct ? Assignments.identity(probeKey) : Assignments.identity(SECOND, probeKey));
        PlanNode probe = streamingDistinct ?
                new AggregationNode(new PlanNodeId("distinct"), project, ImmutableMap.of(), singleGroupingSet(ImmutableList.of(probeKey)), ImmutableList.of(probeKey), Step.SINGLE, Optional.empty()) :
                project;
        var join = builder.join(
                INNER,
                probe,
                gather,
                ImmutableList.of(new EquiJoinClause(probeKey, buildKey)),
                streamingDistinct ? ImmutableList.of() : ImmutableList.of(SECOND),
                ImmutableList.of(payload),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, buildKey));
        var fixed = new PartitioningHandle(Optional.of(TEST_CATALOG_HANDLE), Optional.of(new TpchTransactionHandle()), new TpchPartitioningHandle("orders", 15000));
        return fragment(join, fixed, ImmutableList.of(orders.getId(), scan.getId()));
    }

    @Test
    void testProjectedColocatedProbePreflight()
    {
        var fragment = projectedColocatedJoin(false);
        assertThat(prepare(TEST_SESSION, fragment)).isInstanceOf(Prepared.class);
        var join = (JoinNode) fragment.getRoot();
        assertThat(joinBindings(TEST_SESSION, fragment)).containsExactlyEntriesOf(ImmutableMap.of(
                join.getId(), new JoinBinding(SINGLE, Optional.of(new JoinDynamicFilters(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, FIRST), ImmutableSet.of(TABLE_SCAN_NODE_ID), false)), Optional.empty())));
        var probe = (ProjectNode) join.getLeft();
        var filter = (FilterNode) probe.getSource();
        var scan = filter.getSource();
        var gather = (ExchangeNode) join.getRight();
        var build = (ProjectNode) getOnlyElement(gather.getSources());
        var orders = ((FilterNode) build.getSource()).getSource();
        var sourceOrder = new Declined("Unsupported partitioned dynamic filter source order at " + join.getId());
        var sources = fragment.getPartitionedSources();
        assertThat(prepare(TEST_SESSION, fragment(join, fragment.getPartitioning(), sources.reversed()))).isEqualTo(sourceOrder);
        assertThat(prepare(TEST_SESSION, fragment(join, SINGLE_DISTRIBUTION, sources))).isEqualTo(new Declined("Unsupported partitioned dynamic filter at " + join.getId()));

        // The probe filter consumes the filter of the join once, beside any other conjuncts
        var local = marker(DYNAMIC_FILTER_SOURCE_ID, SYMBOL);
        var flag = scan.getOutputSymbols().get(1);
        var returned = comparison(EQUAL, flag.toSymbolReference(), new Constant(flag.type(), utf8Slice("R")));
        var cast = createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), DYNAMIC_FILTER_SOURCE_ID, BIGINT, new Cast(SYMBOL.toSymbolReference(), BIGINT));
        for (var predicate : ImmutableList.of(returned, and(returned, local, local))) {
            var input = probe.replaceChildren(ImmutableList.of(new FilterNode(filter.getId(), scan, predicate)));
            assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(input, gather)))))
                    .isEqualTo(new Declined("Unsupported partitioned dynamic filter consumer at " + join.getId()));
        }
        for (var predicate : ImmutableList.of(
                local,
                and(returned, cast),
                and(returned, local, marker(new DynamicFilterId("other"), SECOND)),
                and(returned, local, new IsNull(SECOND.toSymbolReference())),
                and(local, comparison(EQUAL, new Cast(flag.toSymbolReference(), VARCHAR), new Constant(VARCHAR, utf8Slice("R")))),
                and(local, comparison(EQUAL, SECOND.toSymbolReference(), new Constant(BIGINT, 1L))))) {
            var input = probe.replaceChildren(ImmutableList.of(new FilterNode(filter.getId(), scan, predicate)));
            assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(input, gather))))).isInstanceOf(Prepared.class);
        }
        // A range filter from a residual comparison reaches the same scan, which waits for both filters
        var payload = build.getOutputSymbols().getLast();
        var rangeId = new DynamicFilterId("range");
        var range = createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), rangeId, BIGINT, SECOND.toSymbolReference(), GREATER_THAN);
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        Function<Expression, JoinNode> rangeJoin = predicate -> builder.join(
                join.getId(),
                INNER,
                probe.replaceChildren(ImmutableList.of(new FilterNode(filter.getId(), scan, predicate))),
                gather,
                join.getCriteria(),
                join.getLeftOutputSymbols(),
                join.getRightOutputSymbols(),
                Optional.of(comparison(GREATER_THAN, SECOND.toSymbolReference(), payload.toSymbolReference())),
                join.getDistributionType(),
                ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, FIRST, rangeId, payload));
        assertThat(joinBindings(TEST_SESSION, fragment.withRoot(rangeJoin.apply(and(returned, local, range))))).containsExactlyEntriesOf(ImmutableMap.of(
                join.getId(), new JoinBinding(SINGLE, Optional.of(new JoinDynamicFilters(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, FIRST, rangeId, payload), ImmutableSet.of(TABLE_SCAN_NODE_ID), false)), Optional.empty(), Optional.of(payload))));
        assertThat(prepare(TEST_SESSION, fragment.withRoot(rangeJoin.apply(and(returned, local, range))))).isInstanceOf(Prepared.class);
        assertThat(prepare(TEST_SESSION, fragment.withRoot(rangeJoin.apply(and(returned, local))))).isEqualTo(new Declined("Unsupported JoinNode at " + join.getId()));

        // Any projections over the filtered scan, or none
        for (var input : ImmutableList.of(
                filter,
                new ProjectNode(probe.getId(), filter, Assignments.of(SECOND, SYMBOL.toSymbolReference(), SYMBOL, SYMBOL.toSymbolReference())),
                new ProjectNode(probe.getId(), filter, Assignments.of(SECOND, SECOND.toSymbolReference(), SYMBOL, new Cast(SYMBOL.toSymbolReference(), BIGINT))),
                new ProjectNode(new PlanNodeId("projected"), probe, probe.getAssignments()))) {
            assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(input, gather))))).isInstanceOf(Prepared.class);
        }
        // The build of a task covers its probe rows only when both scans take splits by the connector's buckets
        var unpartitioned = probe.replaceChildren(ImmutableList.of(filter.replaceChildren(ImmutableList.of(((TableScanNode) scan).withUseConnectorNodePartitioning(false)))));
        assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(unpartitioned, gather)))))
                .isEqualTo(new Declined("Unsupported partitioned dynamic filter probe at " + join.getId()));

        // A build that waits on the filter of its own join declines; any projection over the build does not
        var cycle = new FilterNode(new PlanNodeId("cycle"), orders, marker(DYNAMIC_FILTER_SOURCE_ID, FIRST));
        assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(probe, gather.replaceChildren(ImmutableList.of(build.replaceChildren(ImmutableList.of(cycle)))))))))
                .isEqualTo(new Declined("Unsupported partitioned dynamic filter build at " + join.getId()));
        for (var projection : ImmutableList.of(
                new ProjectNode(build.getId(), build.getSource(), Assignments.identity(build.getOutputSymbols().reversed())),
                new ProjectNode(build.getId(), build.getSource(), Assignments.of(FIRST, new Constant(BIGINT, 7L), build.getOutputSymbols().getLast(), FIRST.toSymbolReference())))) {
            var input = gather.replaceChildren(ImmutableList.of(projection));
            assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(probe, input))))).isInstanceOf(Prepared.class);
        }
    }

    @Test
    void testStreamingDistinctProbePreflight()
    {
        var fragment = projectedColocatedJoin(true);
        assertThat(prepare(TEST_SESSION, fragment)).isInstanceOf(Prepared.class);
        var join = (JoinNode) fragment.getRoot();
        assertThat(joinBindings(TEST_SESSION, fragment)).containsExactlyEntriesOf(ImmutableMap.of(
                join.getId(), new JoinBinding(SINGLE, Optional.of(new JoinDynamicFilters(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, FIRST), ImmutableSet.of(TABLE_SCAN_NODE_ID), false)), Optional.of(new PlanNodeId("distinct")))));
        var distinct = (AggregationNode) join.getLeft();
        var project = (ProjectNode) distinct.getSource();
        var filter = (FilterNode) project.getSource();
        var scan = (TableScanNode) filter.getSource();
        var gather = (ExchangeNode) join.getRight();
        var build = (ProjectNode) getOnlyElement(gather.getSources());
        var buildFilter = (FilterNode) build.getSource();
        var orders = (TableScanNode) buildFilter.getSource();
        var sources = fragment.getPartitionedSources();
        var declined = new Declined("Unsupported partitioned dynamic filter probe at " + join.getId());
        // The streaming distinct reads BIGINT keys only. Any other aggregation of the probe prepares as
        // it would anywhere: a FINAL needs one stream above the scan, and the rest run per split.
        var singleStream = new Declined("Single stream required above scan " + scan.getId());
        assertThat(prepare(TEST_SESSION, projectedColocatedJoin(true, INTEGER))).isInstanceOf(Prepared.class);
        assertThat(prepare(TEST_SESSION, fragment(join, fragment.getPartitioning(), sources.reversed())))
                .isEqualTo(new Declined("Unsupported partitioned dynamic filter source order at " + join.getId()));
        assertThat(prepare(TEST_SESSION, fragment(join, SINGLE_DISTRIBUTION, sources))).isEqualTo(new Declined("Unsupported partitioned dynamic filter at " + join.getId()));
        // Stock left no local exchange between the distinct and the connector-partitioned scan, so the distinct also runs
        // per split on its own, or as the probe of the join without its filter
        assertThat(prepare(TEST_SESSION, fragment.withRoot(join.withoutDynamicFilters()))).isInstanceOf(Prepared.class);
        assertThat(prepare(TEST_SESSION, fragment(distinct, fragment.getPartitioning(), ImmutableList.of(scan.getId())))).isInstanceOf(Prepared.class);
        assertThat(prepare(TEST_SESSION, fragment.withRoot(new LimitNode(new PlanNodeId("limit"), join, 1, false))))
                .isEqualTo(new Declined("Single stream required above scan " + scan.getId()));
        var payload = getOnlyElement(join.getOutputSymbols());
        var order = new OrderingScheme(ImmutableList.of(payload), ImmutableMap.of(payload, ASC_NULLS_LAST));
        assertThat(prepare(TEST_SESSION, fragment.withRoot(mergingExchange(new PlanNodeId("merge"), LOCAL, join, order))))
                .isEqualTo(new Declined("Fixed producer count required above scan " + scan.getId()));

        var count = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "count", ImmutableList.of());
        for (var other : ImmutableList.of(
                AggregationNode.builderFrom(distinct).setPreGroupedSymbols(ImmutableList.of()).build(),
                AggregationNode.builderFrom(distinct).setStep(Step.PARTIAL).build(),
                AggregationNode.builderFrom(distinct).setGroupIdSymbol(Optional.of(SYMBOL)).build(),
                AggregationNode.builderFrom(distinct).setAggregations(ImmutableMap.of(new Symbol(BIGINT, "count"), aggregate(count))).build(),
                distinct.replaceChildren(ImmutableList.of(filter)),
                distinct.replaceChildren(ImmutableList.of(new ProjectNode(project.getId(), filter, Assignments.identity(scan.getOutputSymbols())))),
                distinct.replaceChildren(ImmutableList.of(new ProjectNode(project.getId(), filter, Assignments.of(SYMBOL, new Constant(BIGINT, 1L))))))) {
            assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(other, gather))))).isInstanceOf(Prepared.class);
        }
        var finalAggregation = AggregationNode.builderFrom(distinct).setStep(Step.FINAL).build();
        assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(finalAggregation, gather))))).isEqualTo(singleStream);
        var unpartitioned = distinct.replaceChildren(ImmutableList.of(project.replaceChildren(ImmutableList.of(filter.replaceChildren(ImmutableList.of(scan.withUseConnectorNodePartitioning(false)))))));
        assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(unpartitioned, gather))))).isEqualTo(declined);

        var local = marker(DYNAMIC_FILTER_SOURCE_ID, SYMBOL);
        var commit = scan.getOutputSymbols().get(1);
        var receipt = scan.getOutputSymbols().get(2);
        var dates = comparison(LESS_THAN, commit.toSymbolReference(), receipt.toSymbolReference());
        var cast = createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), DYNAMIC_FILTER_SOURCE_ID, BIGINT, new Cast(SYMBOL.toSymbolReference(), BIGINT));
        for (var predicate : ImmutableList.of(dates, and(dates, local, local))) {
            var input = project.replaceChildren(ImmutableList.of(new FilterNode(filter.getId(), scan, predicate)));
            var invalid = distinct.replaceChildren(ImmutableList.of(input));
            assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(invalid, gather)))))
                    .isEqualTo(new Declined("Unsupported partitioned dynamic filter consumer at " + join.getId()));
        }
        for (var predicate : ImmutableList.of(
                local,
                and(dates, cast),
                and(dates, local, marker(new DynamicFilterId("other"), SYMBOL)),
                and(dates, local, new IsNull(receipt.toSymbolReference())),
                and(local, comparison(EQUAL, commit.toSymbolReference(), receipt.toSymbolReference())),
                and(local, comparison(LESS_THAN, commit.toSymbolReference(), new Constant(DATE, 9000L))))) {
            var input = project.replaceChildren(ImmutableList.of(new FilterNode(filter.getId(), scan, predicate)));
            var probe = distinct.replaceChildren(ImmutableList.of(input));
            assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(probe, gather))))).isInstanceOf(Prepared.class);
        }
        var cycle = new FilterNode(buildFilter.getId(), orders, marker(DYNAMIC_FILTER_SOURCE_ID, FIRST));
        assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(distinct, gather.replaceChildren(ImmutableList.of(build.replaceChildren(ImmutableList.of(cycle)))))))))
                .isEqualTo(new Declined("Unsupported partitioned dynamic filter build at " + join.getId()));
        var unpartitionedBuild = gather.replaceChildren(ImmutableList.of(build.replaceChildren(ImmutableList.of(buildFilter.replaceChildren(ImmutableList.of(orders.withUseConnectorNodePartitioning(false)))))));
        assertThat(prepare(TEST_SESSION, fragment.withRoot(join.replaceChildren(ImmutableList.of(distinct, unpartitionedBuild)))))
                .isEqualTo(new Declined("Unsupported partitioned dynamic filter build at " + join.getId()));
    }

    @Test
    void testColocatedBuildMustPrecedeProbe()
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var scan = builder.tableScan(ImmutableList.of(FIRST), false).withUseConnectorNodePartitioning(true);
        var predicate = new FilterNode(new PlanNodeId("static"), scan, new IsNull(FIRST.toSymbolReference()));
        var project = new ProjectNode(new PlanNodeId("project"), predicate, Assignments.identity(ImmutableList.of(FIRST)));
        var build = gatheringExchange(new PlanNodeId("gather"), LOCAL, project);
        var marker = createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), DYNAMIC_FILTER_SOURCE_ID, BIGINT, SYMBOL.toSymbolReference());
        var probe = new FilterNode(new PlanNodeId("probe"), ((TableScanNode) PLAN_FRAGMENT.getRoot()).withUseConnectorNodePartitioning(true), marker);
        var join = builder.join(INNER, probe, build, ImmutableList.of(new EquiJoinClause(SYMBOL, FIRST)), ImmutableList.of(SYMBOL), ImmutableList.of(), Optional.empty(), Optional.of(DistributionType.PARTITIONED), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, FIRST));
        var fixed = new PartitioningHandle(Optional.of(TEST_CATALOG_HANDLE), Optional.of(new TpchTransactionHandle()), new TpchPartitioningHandle("orders", 15000));
        var sources = ImmutableList.of(scan.getId(), TABLE_SCAN_NODE_ID);
        var fragment = fragment(join, fixed, sources);
        assertThat(joinBindings(session, fragment)).containsExactlyEntriesOf(ImmutableMap.of(
                join.getId(), new JoinBinding(SINGLE, Optional.of(new JoinDynamicFilters(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, FIRST), ImmutableSet.of(TABLE_SCAN_NODE_ID), false)), Optional.empty())));
        var sourceOrder = new Declined("Unsupported partitioned dynamic filter source order at " + join.getId());
        assertThat(prepare(session, fragment(join, fixed, sources.reversed()))).isEqualTo(sourceOrder);
        assertThat(prepare(session, fragment(join, SINGLE_DISTRIBUTION, sources))).isEqualTo(new Declined("Unsupported partitioned dynamic filter at " + join.getId()));
        var cyclic = new FilterNode(new PlanNodeId("cyclic"), scan, createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), DYNAMIC_FILTER_SOURCE_ID, BIGINT, FIRST.toSymbolReference()));
        var dependent = build.replaceChildren(ImmutableList.of(project.replaceChildren(ImmutableList.of(cyclic))));
        assertThat(prepare(session, fragment.withRoot(join.replaceChildren(ImmutableList.of(probe, dependent)))))
                .isEqualTo(new Declined("Unsupported partitioned dynamic filter build at " + join.getId()));

        // A key of any type the join hashes holds a local scan for its build
        var text = new Symbol(VARCHAR, "text");
        var textBuild = new Symbol(VARCHAR, "text_build");
        var buildScan = builder.tableScan(ImmutableList.of(textBuild), false).withUseConnectorNodePartitioning(true);
        var buildProject = new ProjectNode(
                new PlanNodeId("text_project"),
                new FilterNode(new PlanNodeId("text_static"), buildScan, new IsNull(textBuild.toSymbolReference())),
                Assignments.identity(ImmutableList.of(textBuild)));
        var probeScan = builder.tableScan(ImmutableList.of(text), false).withUseConnectorNodePartitioning(true);
        var textMarker = createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), DYNAMIC_FILTER_SOURCE_ID, VARCHAR, text.toSymbolReference());
        var textJoin = builder.join(
                INNER,
                new FilterNode(new PlanNodeId("text_probe"), probeScan, textMarker),
                gatheringExchange(new PlanNodeId("text_gather"), LOCAL, buildProject),
                ImmutableList.of(new EquiJoinClause(text, textBuild)),
                ImmutableList.of(text),
                ImmutableList.of(),
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, textBuild));
        assertThat(joinBindings(session, fragment(textJoin, fixed, ImmutableList.of(buildScan.getId(), probeScan.getId())))).containsExactlyEntriesOf(ImmutableMap.of(
                textJoin.getId(), new JoinBinding(SINGLE, Optional.of(new JoinDynamicFilters(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, textBuild), ImmutableSet.of(probeScan.getId()), false)), Optional.empty())));

        // A partitioned build publishes to the coordinator on every partition, even
        // though the scan in the same task also consumes the filter locally.
        try (var executor = newSingleThreadScheduledExecutor()) {
            var state = new TaskStateMachine(new TaskId(new StageId("test_query", 0), 1, 0), executor);
            var task = v2TaskContext(executor, executor, session, state);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment), buffer);
            assertThat(plan.partitionedSourceOrder()).isEqualTo(sources);
            assertThat(task.getLocalDynamicFiltersCollector().getRegisteredDynamicFilterIds()).containsExactly(DYNAMIC_FILTER_SOURCE_ID);
            plan.pipelines().getFirst().noMoreDrivers();
            assertThat(run(task, plan.pipelines().get(1))).containsExactly(0);
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains())
                    .containsExactlyEntriesOf(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, Domain.none(BIGINT)));
            plan.pipelines().getLast().noMoreDrivers();
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    // Any build V2 prepares without a dynamic filter, gathered or hashed on its key, holds the domain
    // of a colocated probe. Every probe scan waits for it, and reaches the join through nodes in its
    // own driver or behind a local exchange. A join, a semi join or a remote source on that path declines.
    @Test
    void testColocatedJoinShapes()
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var ids = new PlanNodeIdAllocator();
        var builder = new PlanBuilder(ids, PLANNER_CONTEXT, session);
        var fixed = new PartitioningHandle(Optional.of(TEST_CATALOG_HANDLE), Optional.of(new TpchTransactionHandle()), new TpchPartitioningHandle("orders", 15000));
        Function<Symbol, TableScanNode> scan = symbol -> builder.tableScan(ImmutableList.of(symbol), false).withUseConnectorNodePartitioning(true);
        Function<TableScanNode, FilterNode> consumer = input -> new FilterNode(ids.getNextId(), input, marker(DYNAMIC_FILTER_SOURCE_ID, getOnlyElement(input.getOutputSymbols())));
        Function<PlanNode, AggregationNode> partial = input -> new AggregationNode(ids.getNextId(), input, ImmutableMap.of(), singleGroupingSet(input.getOutputSymbols()), ImmutableList.of(), Step.PARTIAL, Optional.empty());
        Function<PlanNode, AggregationNode> grouped = input -> new AggregationNode(
                ids.getNextId(),
                partitionedExchange(ids.getNextId(), LOCAL, partial.apply(input), input.getOutputSymbols()),
                ImmutableMap.of(),
                singleGroupingSet(input.getOutputSymbols()),
                ImmutableList.of(),
                Step.FINAL,
                Optional.empty());
        Function<PlanNode, AssignUniqueId> unique = input -> new AssignUniqueId(ids.getNextId(), input, new Symbol(BIGINT, "unique_" + input.getId()));
        Function<PlanNode, ExchangeNode> gathered = input -> gatheringExchange(ids.getNextId(), LOCAL, input);
        BiFunction<PlanNode, PlanNode, JoinNode> join = (probe, build) -> builder.join(
                INNER, probe, build, ImmutableList.of(new EquiJoinClause(SYMBOL, FIRST)), ImmutableList.of(SYMBOL), ImmutableList.of(), Optional.empty(), Optional.of(DistributionType.PARTITIONED), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, FIRST));
        // Each build scan is listed before each probe scan, as the coordinator schedules them
        Function<JoinNode, PlanFragment> colocated = node -> fragment(node, fixed, Stream.of(node.getRight(), node.getLeft())
                .flatMap(side -> searchFrom(side).whereIsInstanceOfAny(TableScanNode.class).findAll().stream())
                .map(PlanNode::getId)
                .collect(toImmutableList()));
        var buildScan = scan.apply(FIRST);
        var probeScan = scan.apply(SYMBOL);
        var other = scan.apply(SECOND);
        var gather = gathered.apply(buildScan);
        var remote = new RemoteSourceNode(new PlanNodeId("remote"), new PlanFragmentId("build"), ImmutableList.of(FIRST), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        Function<PlanNode, ExchangeNode> union = branch -> roundRobinUnion(ids.getNextId(), ImmutableList.of(consumer.apply(probeScan), branch), ImmutableList.of(SYMBOL));

        // A large build is hashed on its key, as stock plans every build over join_partitioned_build_min_row_count
        var hashed = join.apply(consumer.apply(probeScan), partitionedExchange(ids.getNextId(), LOCAL, buildScan, ImmutableList.of(FIRST)));
        assertThat(joinBindings(session, colocated.apply(hashed))).containsExactlyEntriesOf(ImmutableMap.of(
                hashed.getId(), new JoinBinding(FIXED, Optional.of(new JoinDynamicFilters(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, FIRST), ImmutableSet.of(probeScan.getId()), false)), Optional.empty())));
        // With spill enabled, it spills as any join over a split-driven probe does
        assertThat(prepare(Session.builder(session).setSystemProperty(SPILL_ENABLED, "true").build(), colocated.apply(hashed))).isInstanceOf(Prepared.class);
        for (var node : ImmutableList.of(
                hashed,
                join.apply(consumer.apply(probeScan), gathered.apply(grouped.apply(buildScan))),
                join.apply(new ProjectNode(ids.getNextId(), unique.apply(consumer.apply(probeScan)), Assignments.identity(SYMBOL)), gathered.apply(unique.apply(buildScan))),
                join.apply(consumer.apply(probeScan), gathered.apply(unique.apply(remote))),
                join.apply(consumer.apply(probeScan), partitionedExchange(ids.getNextId(), LOCAL, remote, ImmutableList.of(FIRST))),
                join.apply(partial.apply(consumer.apply(probeScan)), gather),
                join.apply(union.apply(consumer.apply(other)), gather),
                join.apply(grouped.apply(consumer.apply(probeScan)), gather),
                join.apply(partitionedExchange(ids.getNextId(), LOCAL, consumer.apply(probeScan), ImmutableList.of(SYMBOL)), gather))) {
            var fragment = colocated.apply(node);
            assertThat(prepare(session, fragment)).isInstanceOf(Prepared.class);
            assertThat(joinBindings(session, fragment).get(node.getId()).dynamicFilters().orElseThrow().localProbes())
                    .isEqualTo(Sets.difference(ImmutableSet.copyOf(fragment.getPartitionedSources()), ImmutableSet.of(buildScan.getId())));
        }

        var key = new Symbol(BIGINT, "values_key");
        var values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(key, new Symbol(BIGINT, "unused")), ImmutableList.of(row(1, 0L)));
        var match = new Symbol(BOOLEAN, "match");
        var collecting = new SemiJoinNode(ids.getNextId(), buildScan, values, FIRST, key, match, Optional.empty(), Optional.of(new DynamicFilterId("inner")));
        Map<JoinNode, String> declines = ImmutableMap.<JoinNode, String>builder()
                // A join or a semi join on the probe path would add a wait of its own
                .put(join.apply(builder.join(INNER, consumer.apply(probeScan), gathered.apply(values), new EquiJoinClause(SYMBOL, key)), gather), "probe")
                .put(join.apply(new SemiJoinNode(ids.getNextId(), consumer.apply(probeScan), values, SYMBOL, key, match, Optional.empty(), Optional.empty()), gather), "probe")
                // Rows from a remote source, which leaves no leaf fragment for the build scan, from a scan
                // the connector does not partition, or from a scan that does not wait
                .put(join.apply(union.apply(remote), gather), "build")
                .put(join.apply(union.apply(consumer.apply(other.withUseConnectorNodePartitioning(false))), gather), "probe")
                .put(join.apply(union.apply(other), gather), "consumer")
                // A build that collects a filter of its own, or reads a remote source beside a scan
                .put(join.apply(consumer.apply(probeScan), gathered.apply(collecting)), "build")
                .put(join.apply(consumer.apply(probeScan), gathered.apply(roundRobinUnion(ids.getNextId(), ImmutableList.of(buildScan, remote), ImmutableList.of(FIRST)))), "build")
                .buildOrThrow();
        declines.forEach((node, subject) -> assertThat(prepare(session, colocated.apply(node)))
                .isEqualTo(new Declined("Unsupported partitioned dynamic filter %s at %s".formatted(subject, node.getId()))));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testLocalDynamicFilterWaitsOnlyForItsBuild(boolean shortCircuit)
    {
        var session = Session.builder(TEST_SESSION)
                .setSystemProperty(TASK_CONCURRENCY, "4")
                .setSystemProperty(JOIN_SHORT_CIRCUIT_ENABLED, Boolean.toString(shortCircuit))
                .build();
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, session);
        var remote = new RemoteSourceNode(new PlanNodeId("remote"), new PlanFragmentId("build"), ImmutableList.of(FIRST), Optional.empty(), REPLICATE, RetryPolicy.NONE);
        var build = partitionedExchange(new PlanNodeId("hash"), LOCAL, remote, ImmutableList.of(FIRST));
        var otherId = new DynamicFilterId("coordinator");
        var local = createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), DYNAMIC_FILTER_SOURCE_ID, BIGINT, SYMBOL.toSymbolReference());
        var other = createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), otherId, BIGINT, SYMBOL.toSymbolReference());
        var filter = new FilterNode(new PlanNodeId("filter"), PLAN_FRAGMENT.getRoot(), and(local, other));
        var probe = new ProjectNode(new PlanNodeId("probe"), filter, Assignments.of(SECOND, new Constant(BIGINT, 7L), SYMBOL, SYMBOL.toSymbolReference()));
        var join = builder.join(INNER, probe, build, ImmutableList.of(new EquiJoinClause(SYMBOL, FIRST)), ImmutableList.of(SYMBOL), ImmutableList.of(), Optional.empty(), ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, FIRST));
        var missing = new FilterNode(new PlanNodeId("missing"), PLAN_FRAGMENT.getRoot(), other);
        var coordOnly = PLAN_FRAGMENT.withRoot(join.replaceChildren(ImmutableList.of(missing, build)));
        assertThat(prepare(session, coordOnly)).isInstanceOf(Prepared.class);
        assertThat(joinBindings(session, coordOnly).get(join.getId()).dynamicFilters().orElseThrow().localFilters()).isEmpty();
        assertThat(joinBindings(session, coordOnly).get(join.getId()).dynamicFilters().orElseThrow().localProbes()).isEmpty();
        var localBuild = partitionedExchange(new PlanNodeId("local"), LOCAL, builder.tableScan(ImmutableList.of(FIRST), false), ImmutableList.of(FIRST));
        assertThat(prepare(session, PLAN_FRAGMENT.withRoot(join.replaceChildren(ImmutableList.of(probe, localBuild)))))
                .isEqualTo(new Declined("Unsupported partitioned dynamic filter at " + join.getId()));

        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, PLAN_FRAGMENT.withRoot(join)), buffer);
            assertThat(task.getLocalDynamicFiltersCollector().getRegisteredDynamicFilterIds()).containsExactlyInAnyOrder(DYNAMIC_FILTER_SOURCE_ID, otherId);
            var input = plan.pipelines().getFirst();
            var publisher = plan.pipelines().get(1);
            var reader = plan.pipelines().getLast();
            // The probe scans in batches and probes with the page join.
            assertThat(reader.source().name()).isEqualTo("TableScanBatchSource");
            assertThat(reader.operators()).extracting(OperatorFactory::name).endsWith("HashJoinOperator");
            var driver = task.addPipelineContext(reader.getPipelineId(), true, true, true).addDriverContext(1);
            var waits = new AtomicInteger();
            var control = new TestingControl()
            {
                @Override
                public void await(ListenableFuture<?> future, BlockedReason reason)
                {
                    if (reason == BlockedReason.OPERATOR && !future.isDone()) {
                        waits.incrementAndGet();
                        assertThat(reader.isNoMoreDrivers()).isTrue();
                        // The scan waits before it reads.
                        assertThat(driver.getOperatorStats().getFirst().getInputPositions()).isZero();
                        // Publish an empty build. The unrelated coordinator domain never arrives.
                        input.remoteSplitReceiver().orElseThrow().noMoreSplits();
                        assertThat(run(task, input)).containsExactly(0, 0, 0, 0);
                        assertThat(run(task, publisher)).containsExactly(0, 0, 0, 0);
                    }
                    super.await(future, reason);
                }
            };
            Driver.run(driver, control, reader.source(), reader.operators(), reader.sink(), Optional.of(SPLIT.split()), reader::noMoreDrivers);
            assertThat(waits).hasValue(1);
            var scan = driver.getOperatorStats().getFirst();
            // An empty lookup can prune the scan as it returns from the build wait.
            assertThat(scan.getDynamicFilterSplitsProcessed()).isEqualTo(shortCircuit ? 0 : 1);
            assertThat(scan.getInputPositions()).isZero();
            driver.finished();
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    @Test
    void testProbeUsesItsOwnPublishedBuild()
            throws Exception
    {
        Session session = TEST_SESSION;
        Symbol buildKey = new Symbol(BIGINT, "build_key");
        Symbol match = new Symbol(BOOLEAN, "match");
        // The test scan returns NULL. Keep the matching probe key distinct from the first channel.
        ProjectNode probe = new ProjectNode(new PlanNodeId("project"), PLAN_FRAGMENT.getRoot(), Assignments.of(
                FIRST,
                new Constant(BIGINT, 7L),
                SYMBOL,
                new Coalesce(SYMBOL.toSymbolReference(), new Constant(BIGINT, 0L))));
        ValuesNode build = new ValuesNode(new PlanNodeId("build"), ImmutableList.of(new Symbol(BIGINT, "unused"), buildKey), ImmutableList.of(row(8, 0L), row(8, null)));
        SemiJoinNode join = new SemiJoinNode(new PlanNodeId("join"), probe, build, SYMBOL, buildKey, match, Optional.empty(), Optional.empty());
        PlanFragment fragment = PLAN_FRAGMENT.withRoot(join);
        assertThat(prepare(session, fragment)).isInstanceOf(Prepared.class);
        // Stock SemiJoin does not spill, so spill-enabled sessions stay prepared on V2.
        assertThat(prepare(Session.builder(session).setSystemProperty(SPILL_ENABLED, "true").build(), fragment)).isInstanceOf(Prepared.class);
        // Other stages consume this filter. In its own stage only the probe scan below may, and
        // only while the build scans nothing there.
        var withDynamicFilter = new SemiJoinNode(join.getId(), probe, build, SYMBOL, buildKey, match, Optional.empty(), Optional.of(DYNAMIC_FILTER_SOURCE_ID));
        assertThat(prepare(session, PLAN_FRAGMENT.withRoot(withDynamicFilter))).isInstanceOf(Prepared.class);
        var consumer = new FilterNode(new PlanNodeId("consumer"), PLAN_FRAGMENT.getRoot(), createDynamicFilterExpression(
                PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), DYNAMIC_FILTER_SOURCE_ID, BIGINT, SYMBOL.toSymbolReference()));
        var unsupported = new Declined("Unsupported semi join dynamic filter at join");
        var limited = withDynamicFilter.replaceChildren(ImmutableList.of(new LimitNode(new PlanNodeId("limit"), consumer, 10, true), build));
        assertThat(prepare(session, PLAN_FRAGMENT.withRoot(limited))).isEqualTo(unsupported);
        var scannedBuild = new SemiJoinNode(join.getId(), consumer, PLAN_FRAGMENT.getRoot(), SYMBOL, SYMBOL, match, Optional.empty(), Optional.of(DYNAMIC_FILTER_SOURCE_ID));
        assertThat(prepare(session, PLAN_FRAGMENT.withRoot(scannedBuild))).isEqualTo(unsupported);
        ExchangeNode parallelBuild = partitionedExchange(new PlanNodeId("parallel"), LOCAL, build, ImmutableList.of(buildKey));
        assertThat(prepare(session, PLAN_FRAGMENT.withRoot(join.replaceChildren(ImmutableList.of(probe, parallelBuild)))))
                .isEqualTo(new Declined("Single stream required above exchange parallel"));

        try (var executor = newSingleThreadScheduledExecutor()) {
            TaskContext task = v2TaskContext(executor, executor, session);
            PartitionedOutputBuffer buffer = outputBuffer(task);
            var planner = createTestingV2Planner();
            Prepared prepared = prepared(task, fragment);
            V2LocalExecutionPlan plan = planner.bind(task, prepared, buffer);
            PipelinePlan publisher = plan.pipelines().getFirst();
            PipelinePlan reader = plan.pipelines().getLast();
            assertThat(publisher.sink().name()).isEqualTo("SetBuilderSink");
            assertThat(reader.getSourceId()).contains(TABLE_SCAN_NODE_ID);
            assertThat(reader.source().name()).isEqualTo("TableScanBatchSource");
            assertThat(reader.source().planNodeId()).isEqualTo(TABLE_SCAN_NODE_ID);
            assertThat(reader.operators()).extracting(OperatorFactory::name)
                    .containsExactly("ProjectOperator", "HashSemiJoinOperator");
            var readers = task.addPipelineContext(reader.getPipelineId(), true, true, true);
            var driver = readers.addDriverContext(1);
            var control = new TestingControl()
            {
                @Override
                public void await(ListenableFuture<?> future, BlockedReason reason)
                {
                    if (reason == BlockedReason.OPERATOR && !future.isDone()) {
                        assertThat(driver.getMemoryUsage()).isPositive();
                        assertThat(run(task, publisher)).containsExactly(2);
                    }
                    super.await(future, reason);
                }
            };
            var sink = new EndpointFactory<Sink>(3, join.getId(), "verify", _ -> batch -> {
                assertThat(batch.channelCount()).isEqualTo(3);
                assertThat(BIGINT.getLong(batch.block(0), 0)).isEqualTo(7);
                assertThat(batch.block(1).isNull(0)).isFalse();
                assertThat(BIGINT.getLong(batch.block(1), 0)).isZero();
                assertThat(batch.block(2).isNull(0)).isFalse();
                assertThat(BOOLEAN.getBoolean(batch.block(2), 0)).isTrue();
                return true;
            });
            Driver.run(driver, control, reader.source(), reader.operators(), sink, Optional.of(SPLIT.split()), sink::close);
            assertThat(driver.getV2Accounting().operators().getLast().inputPositions()).isOne();
            var scanStats = driver.getOperatorStats().getFirst();
            assertThat(scanStats.getSourceId()).contains(TABLE_SCAN_NODE_ID);
            assertThat(scanStats.getPlanNodeId()).isEqualTo(TABLE_SCAN_NODE_ID);
            driver.finished();

            // The publisher is closed and no readers are running, but another split can still arrive.
            long bytes = task.getMemoryReservation().toBytes();
            assertThat(bytes).isPositive();
            TaskContext nextTask = v2TaskContext(executor, executor, session);
            PartitionedOutputBuffer nextBuffer = outputBuffer(nextTask);
            var next = planner.bind(nextTask, prepared, nextBuffer);
            assertThat(run(nextTask, next.pipelines().getFirst())).containsExactly(2);
            assertThat(nextTask.getMemoryReservation().toBytes()).isPositive();
            next.pipelines().getLast().noMoreDrivers();
            assertThat(nextTask.getMemoryReservation().toBytes()).isZero();
            assertClosed(nextTask, nextBuffer, next.pipelines());

            var failure = new EndpointFactory<Sink>(3, join.getId(), "failure", _ -> _ -> {
                assertThat(task.getMemoryReservation().toBytes()).isGreaterThanOrEqualTo(bytes);
                throw new IllegalStateException("probe failed");
            });
            assertThatThrownBy(() -> Driver.run(readers.addDriverContext(1), new TestingControl(), reader.source(), reader.operators(), failure, Optional.of(SPLIT.split()), reader::noMoreDrivers))
                    .isInstanceOf(IllegalStateException.class).hasMessage("probe failed");
            failure.close();
            assertThat(task.getMemoryReservation().toBytes()).isZero();
            reader.noMoreDrivers();
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void testSemiJoinPublishesItsFilter(boolean emptyBuild, boolean probesFirst)
    {
        // Other stages consume the filter
        var buildKey = new Symbol(BIGINT, "build_key");
        var rows = emptyBuild ? ImmutableList.<Expression>of() : ImmutableList.<Expression>of(row(8, 5L), row(8, null), row(8, 7L));
        var build = new ValuesNode(new PlanNodeId("build"), ImmutableList.of(new Symbol(BIGINT, "unused"), buildKey), rows);
        var join = new SemiJoinNode(new PlanNodeId("join"), PLAN_FRAGMENT.getRoot(), build, SYMBOL, buildKey, new Symbol(BOOLEAN, "match"), Optional.empty(), Optional.of(DYNAMIC_FILTER_SOURCE_ID));
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, TEST_SESSION);
            var buffer = outputBuffer(task);
            var pipelines = createTestingV2Planner().bind(task, prepared(task, PLAN_FRAGMENT.withRoot(join)), buffer).pipelines();
            if (probesFirst) {
                pipelines.getLast().noMoreDrivers();
            }
            // The build runs to its end for the filter, even when no probe is left
            assertThat(run(task, pipelines.getFirst())).containsExactly(rows.size());
            assertThat(task.getCurrentDynamicFilterDomains().getDynamicFilterDomains())
                    .containsExactlyEntriesOf(ImmutableMap.of(DYNAMIC_FILTER_SOURCE_ID, emptyBuild ? Domain.none(BIGINT) : Domain.multipleValues(BIGINT, ImmutableList.of(5L, 7L), true)));
            pipelines.getLast().noMoreDrivers();
            assertClosed(task, buffer, pipelines);
        }
    }

    @Test
    void testNestedSemiJoinScanWaitsForBothBuilds()
    {
        // The probe scan runs below a static filter and the probe of a nested semi join, and
        // consumes the filters of both joins
        Session session = TEST_SESSION;
        var innerFilter = new DynamicFilterId("inner");
        var consumer = new FilterNode(new PlanNodeId("consumer"), PLAN_FRAGMENT.getRoot(), and(
                createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), DYNAMIC_FILTER_SOURCE_ID, BIGINT, SYMBOL.toSymbolReference()),
                createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(session), innerFilter, BIGINT, SYMBOL.toSymbolReference())));
        Symbol innerKey = new Symbol(BIGINT, "inner_key");
        Symbol innerMatch = new Symbol(BOOLEAN, "inner_match");
        var innerBuild = new ValuesNode(new PlanNodeId("inner_build"), ImmutableList.of(new Symbol(BIGINT, "inner_unused"), innerKey), ImmutableList.of(row(8, 0L)));
        var inner = new SemiJoinNode(new PlanNodeId("inner"), consumer, innerBuild, SYMBOL, innerKey, innerMatch, Optional.empty(), Optional.of(innerFilter));
        Symbol outerKey = new Symbol(BIGINT, "outer_key");
        var outerBuild = new ValuesNode(new PlanNodeId("outer_build"), ImmutableList.of(new Symbol(BIGINT, "outer_unused"), outerKey), ImmutableList.of(row(8, 0L)));
        var matched = new FilterNode(new PlanNodeId("matched"), inner, innerMatch.toSymbolReference());
        var outer = new SemiJoinNode(new PlanNodeId("outer"), matched, outerBuild, SYMBOL, outerKey, new Symbol(BOOLEAN, "outer_match"), Optional.empty(), Optional.of(DYNAMIC_FILTER_SOURCE_ID));

        try (var executor = newSingleThreadScheduledExecutor()) {
            TaskContext task = v2TaskContext(executor, executor, session);
            PartitionedOutputBuffer buffer = outputBuffer(task);
            V2LocalExecutionPlan plan = createTestingV2Planner().bind(task, prepared(task, PLAN_FRAGMENT.withRoot(outer)), buffer);
            assertThat(plan.pipelines()).extracting(pipeline -> pipeline.source().planNodeId())
                    .containsExactly(outerBuild.getId(), innerBuild.getId(), TABLE_SCAN_NODE_ID);
            PipelinePlan reader = plan.pipelines().getLast();
            var driver = task.addPipelineContext(reader.getPipelineId(), true, true, true).addDriverContext(1);
            var waits = new AtomicInteger();
            var control = new TestingControl()
            {
                @Override
                public void await(ListenableFuture<?> future, BlockedReason reason)
                {
                    if (reason == BlockedReason.OPERATOR && !future.isDone()) {
                        waits.incrementAndGet();
                        // The scan waits before it reads, and still waits once its inner build has published
                        assertThat(driver.getOperatorStats().getFirst().getInputPositions()).isZero();
                        assertThat(run(task, plan.pipelines().get(1))).containsExactly(1);
                        assertThat(future.isDone()).isFalse();
                        assertThat(run(task, plan.pipelines().getFirst())).containsExactly(1);
                    }
                    super.await(future, reason);
                }
            };
            var sink = new EndpointFactory<Sink>(5, outer.getId(), "rows", _ -> _ -> true);
            Driver.run(driver, control, reader.source(), reader.operators(), sink, Optional.of(SPLIT.split()), sink::close);
            // Both builds published within the scan's one wait, so no semi join probe waited
            assertThat(waits).hasValue(1);
            assertThat(driver.getOperatorStats().getFirst().getInputPositions()).isOne();
            reader.noMoreDrivers();
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    @Test
    void testBatchSemiJoinNullSemanticsAndMixedPipelines()
            throws Exception
    {
        var buildKey = new Symbol(BIGINT, "build_key");
        var buildKeep = new Symbol(BIGINT, "build_keep");
        var match = new Symbol(BOOLEAN, "match");
        var columns = ImmutableList.of(FIRST, SECOND);
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var scan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(TABLE_SCAN_NODE_ID).setSymbols(columns).setAssignmentsForSymbols(columns));
        var probeFilter = new FilterNode(new PlanNodeId("probe_filter"), scan, comparison(EQUAL, SECOND.toSymbolReference(), new Constant(BIGINT, 1L)));

        var probePage = new TestingSourcePage(
                4,
                createLongsBlock(10L, 99L, 20L, null),
                createLongsBlock(1L, 0L, 1L, 1L));
        var planner = pageSourcePlanner((_, _, _) -> new SinglePagePageSource(probePage));

        // Build {10, NULL}, behind a filter
        var nullBuildValues = new ValuesNode(new PlanNodeId("build_values"), ImmutableList.of(buildKey, buildKeep), ImmutableList.of(
                new Row(ImmutableList.of(new Constant(BIGINT, 10L), new Constant(BIGINT, 1L))),
                new Row(ImmutableList.of(new Constant(BIGINT, 99L), new Constant(BIGINT, 0L))),
                new Row(ImmutableList.of(new Constant(BIGINT, null), new Constant(BIGINT, 1L)))));
        var nullBuild = new FilterNode(new PlanNodeId("build_filter"), nullBuildValues, comparison(EQUAL, buildKeep.toSymbolReference(), new Constant(BIGINT, 1L)));
        assertSemiJoin(planner, new SemiJoinNode(new PlanNodeId("join"), probeFilter, nullBuild, FIRST, buildKey, match, Optional.empty(), Optional.empty()), 2, true, null, null);

        // Build {10}
        var simpleBuild = new ValuesNode(new PlanNodeId("simple_build"), ImmutableList.of(buildKey), ImmutableList.of(new Row(ImmutableList.of(new Constant(BIGINT, 10L)))));
        assertSemiJoin(planner, new SemiJoinNode(new PlanNodeId("join"), probeFilter, simpleBuild, FIRST, buildKey, match, Optional.empty(), Optional.empty()), 1, true, false, null);

        // Build {}, where the filter drops every row
        var emptyBuild = new FilterNode(new PlanNodeId("empty_filter"), nullBuildValues, comparison(EQUAL, buildKeep.toSymbolReference(), new Constant(BIGINT, 99L)));
        assertSemiJoin(planner, new SemiJoinNode(new PlanNodeId("join"), probeFilter, emptyBuild, FIRST, buildKey, match, Optional.empty(), Optional.empty()), 0, false, false, false);
    }

    // Expects the match of each probe key 10, 20 and NULL
    private static void assertSemiJoin(V2LocalExecutionPlanner planner, SemiJoinNode join, int buildRows, Boolean... matches)
            throws Exception
    {
        var project = new ProjectNode(new PlanNodeId("project"), join, Assignments.identity(FIRST, join.getSemiJoinOutput()));
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, TEST_SESSION);
            var buffer = outputBuffer(task);
            var pipelines = planner.bind(task, prepared(task, fragment(project, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID))), buffer).pipelines();
            assertThat(run(task, pipelines.getFirst())).containsExactly(buildRows);
            var probe = pipelines.getLast();
            var driver = task.addPipelineContext(probe.getPipelineId(), true, true, true).addDriverContext(1);
            Driver.run(driver, new TestingControl(), probe.source(), probe.operators(), probe.sink(), Optional.of(SPLIT.split()), probe::noMoreDrivers);
            driver.finished();
            assertThat(driver.getV2Accounting().operators()).extracting(V2OperatorStats::operatorType)
                    .containsExactly("TableScanBatchSource", "FilterOperator", "HashSemiJoinOperator", "ProjectOperator", "TaskOutputSink");
            assertThat(toMaterializedResult(ImmutableList.of(BIGINT, BOOLEAN), pages(buffer)).getMaterializedRows())
                    .extracting(MaterializedRow::getFields)
                    .containsExactly(Arrays.asList(10L, matches[0]), Arrays.asList(20L, matches[1]), Arrays.asList(null, matches[2]));
            assertClosed(task, buffer, pipelines);
        }
    }

    // Over a local exchange, the writers are its readers. Statistics read the written columns.
    @ParameterizedTest
    @CsvSource({"1, false", "2, false", "2, true"})
    void testWriterWidth(int writers, boolean localExchange)
    {
        Session session = Session.builder(writeSession())
                .setSystemProperty(QUERY_MAX_MEMORY_PER_NODE, writers + "GB")
                .setSystemProperty(MAX_MEMORY_PER_PARTITION_WRITER, "1GB")
                .build();
        var remoteWriter = tableWriter();
        var remote = remoteWriter.getSource();
        var writer = localExchange ?
                withGroupedStatistics((TableWriterNode) remoteWriter.replaceChildren(ImmutableList.of(roundRobinExchange(new PlanNodeId("exchange"), LOCAL, remote)))) :
                remoteWriter;
        var fragment = fragment(writer, FIXED_ARBITRARY_DISTRIBUTION, ImmutableList.of());
        try (var executor = newSingleThreadScheduledExecutor()) {
            TaskContext task = v2TaskContext(executor, executor, session);
            var prepared = prepared(task, fragment);
            assertThat(task.getMaxWriterCount()).isEmpty();
            var buffer = outputBuffer(task);
            // The test planner has no page sink provider. Creating the plan must not open a sink.
            var pipelines = createTestingV2Planner().bind(task, prepared, buffer).pipelines();
            assertThat(pipelines).hasSize(localExchange ? 2 : 1);
            var pipeline = pipelines.getLast();
            assertThat(task.getMaxWriterCount()).hasValue(writers);
            assertThat(pipeline.getDriverInstances()).hasValue(writers);
            assertThat(pipeline.operators()).extracting(OperatorFactory::name).containsExactly("TableWriterOperator");
            assertThat(pipelines.getFirst().getSourceId()).contains(remote.getId());
            pipelines.getFirst().remoteSplitReceiver().orElseThrow().noMoreSplits();
            pipelines.forEach(PipelinePlan::noMoreDrivers);
            assertThat(task.getMemoryReservation().toBytes()).isZero();
            assertClosed(task, buffer, pipelines);
        }
    }

    enum MergeExchange
    {
        GATHERED, PARTITIONED, UNPARTITIONED
    }

    // As in stock, a merge bounds its writers neither by memory nor by scaling
    @ParameterizedTest
    @EnumSource(MergeExchange.class)
    void testMergeWriterWidth(MergeExchange kind)
    {
        Session session = Session.builder(writeSession())
                .setSystemProperty(TASK_MAX_WRITER_COUNT, "4")
                .setSystemProperty(QUERY_MAX_MEMORY_PER_NODE, "1GB")
                .setSystemProperty(MAX_MEMORY_PER_PARTITION_WRITER, "1GB")
                .build();
        var rowId = new Symbol(BIGINT, "row_id");
        var mergeRow = new Symbol(anonymousRow(BIGINT, BOOLEAN, TINYINT, INTEGER), "merge_row");
        var key = new Symbol(BIGINT, "key");
        var changes = ImmutableList.of(key, new Symbol(TINYINT, "operation"), new Symbol(INTEGER, "case"), rowId, new Symbol(TINYINT, "insert_from_update"));
        var remote = new RemoteSourceNode(new PlanNodeId("input"), new PlanFragmentId("child"), ImmutableList.of(rowId, mergeRow), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var processor = new MergeProcessorNode(new PlanNodeId("processor"), remote, mergeTarget(), rowId, mergeRow, ImmutableList.of(key), ImmutableList.of(), changes);
        var id = new PlanNodeId("exchange");
        var exchange = switch (kind) {
            case GATHERED -> gatheringExchange(id, LOCAL, processor);
            case PARTITIONED -> partitionedExchange(id, LOCAL, processor, ImmutableList.of(key));
            case UNPARTITIONED -> roundRobinExchange(id, LOCAL, processor);
        };
        var writer = new MergeWriterNode(
                new PlanNodeId("writer"),
                exchange,
                mergeTarget(),
                changes,
                kind == MergeExchange.PARTITIONED ? Optional.of(exchange.getPartitioningScheme()) : Optional.empty(),
                ImmutableList.of(new Symbol(BIGINT, "row_count"), new Symbol(VARBINARY, "fragment")));
        try (var executor = newSingleThreadScheduledExecutor()) {
            TaskContext task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var pipelines = createTestingV2Planner().bind(task, prepared(task, fragment(writer, FIXED_ARBITRARY_DISTRIBUTION, ImmutableList.of())), buffer).pipelines();
            assertThat(pipelines).hasSize(2);
            assertThat(pipelines.getFirst().operators()).extracting(OperatorFactory::name).containsExactly("MergeProcessorOperator");
            assertThat(pipelines.getLast().operators()).extracting(OperatorFactory::name).containsExactly("MergeWriterOperator");
            assertThat(pipelines.getLast().getDriverInstances()).hasValue(switch (kind) {
                case GATHERED -> 1;
                case PARTITIONED -> 4;
                case UNPARTITIONED -> 2;
            });
            pipelines.getFirst().remoteSplitReceiver().orElseThrow().noMoreSplits();
            pipelines.forEach(PipelinePlan::noMoreDrivers);
            assertClosed(task, buffer, pipelines);
        }
    }

    @Test
    void testSupportedWriters()
    {
        var writer = tableWriter();
        var fragment = fragment(writer, FIXED_ARBITRARY_DISTRIBUTION, ImmutableList.of());
        // Including the default periodic close of idle writers
        var session = writeSession();
        assertThat(prepare(session, fragment)).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(writer, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);
        assertThat(prepare(Session.builder(session).setSystemProperty(SCALE_WRITERS, "true").build(), fragment)).isInstanceOf(Prepared.class);
        assertThat(prepare(Session.builder(session).setSystemProperty(TASK_SCALE_WRITERS_ENABLED, "true").build(), fragment)).isInstanceOf(Prepared.class);
        var encoded = Session.builder(session).setQueryDataEncoding(Optional.of("json")).build();
        assertThat(prepare(encoded, fragment)).isInstanceOf(Prepared.class);
        assertThat(prepare(Session.builder(encoded).setSystemProperty(RETRY_POLICY, "TASK").build(), fragment)).isInstanceOf(Prepared.class);
        // A table procedure such as optimize writes the data it rewrites with the same writers
        var execute = new TableExecuteHandle(TEST_CATALOG_HANDLE, new ConnectorTransactionHandle() {}, TEST_TABLE_HANDLE.connectorHandle(), new ConnectorTableExecuteHandle() {});
        var executeTarget = new TableExecuteTarget(execute, Optional.empty(), new SchemaTableName("schema", "table"), WriterScalingOptions.DISABLED);
        var input = writer.getSource();
        var columns = writer.getColumns();
        assertThat(prepare(session, fragment.withRoot(new TableExecuteNode(writer.getId(), input, executeTarget, writer.getRowCountSymbol(), writer.getFragmentSymbol(), columns, writer.getColumnNames(), Optional.empty())))).isInstanceOf(Prepared.class);
        // With writes neither redistributed nor scaled, one writer reads a final limit's single stream
        var child = new PlanFragmentId("child");
        var single = new RemoteSourceNode(input.getId(), child, columns, Optional.empty(), GATHER, RetryPolicy.NONE);
        var limit = new LimitNode(new PlanNodeId("limit"), gatheringExchange(new PlanNodeId("exchange"), LOCAL, single), 1, false);
        assertThat(prepare(session, fragment.withRoot(writer.replaceChildren(ImmutableList.of(limit))))).isInstanceOf(Prepared.class);
        var retry = new RemoteSourceNode(input.getId(), child, columns, Optional.empty(), REPARTITION, RetryPolicy.TASK);
        assertThat(prepare(session, fragment.withRoot(writer.replaceChildren(ImmutableList.of(retry))))).isInstanceOf(Prepared.class);
    }

    @Test
    void testUnsupportedWriters()
    {
        var writer = tableWriter();
        var fragment = fragment(writer, FIXED_ARBITRARY_DISTRIBUTION, ImmutableList.of());
        var declined = new Declined("Unsupported TableWriterNode at writer");
        var session = writeSession();
        var input = writer.getSource();
        var id = writer.getId();
        var target = writer.getTarget();
        var rows = writer.getRowCountSymbol();
        var data = writer.getFragmentSymbol();
        var columns = writer.getColumns();
        var names = writer.getColumnNames();
        var empty = Optional.<PartitioningScheme>empty();
        var order = new OrderingScheme(ImmutableList.of(FIRST), ImmutableMap.of(FIRST, ASC_NULLS_LAST));
        var child = new PlanFragmentId("child");
        var single = new RemoteSourceNode(input.getId(), child, columns, Optional.empty(), GATHER, RetryPolicy.NONE);
        var ordered = new RemoteSourceNode(input.getId(), child, columns, Optional.of(order), REPARTITION, RetryPolicy.NONE);
        var missing = new RemoteSourceNode(input.getId(), child, ImmutableList.of(FIRST), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var merge = mergingExchange(new PlanNodeId("exchange"), LOCAL, input, order);
        for (var source : ImmutableList.of(single, ordered, missing, merge, replicatedExchange(merge.getId(), LOCAL, input))) {
            assertThat(prepare(session, fragment.withRoot(writer.replaceChildren(ImmutableList.of(source))))).isEqualTo(declined);
        }
        for (var unsupported : ImmutableList.of(
                new TableWriterNode(id, input, new TestingWriterTarget(), rows, data, columns, names, empty, Optional.empty(), Optional.empty()),
                new TableWriterNode(id, input, target, data, rows, columns, names, empty, Optional.empty(), Optional.empty()),
                new TableWriterNode(id, input, target, rows, data, columns, names, Optional.of(fragment.getOutputPartitioningScheme()), Optional.empty(), Optional.empty()),
                new TableWriterNode(id, input, target, rows, data, columns, names, empty, Optional.of(new StatisticAggregations(ImmutableMap.of(), ImmutableList.of())), Optional.of(StatisticAggregationsDescriptor.empty())))) {
            assertThat(prepare(session, fragment.withRoot(unsupported))).isEqualTo(declined);
        }
        // Hive-style statistics group by partition, which must be a written column
        var statistics = new StatisticAggregations(countSecond(), ImmutableList.of(new Symbol(BIGINT, "unwritten")));
        var unwritten = new TableWriterNode(id, input, target, rows, data, columns, names, empty, Optional.of(statistics), Optional.of(StatisticAggregationsDescriptor.empty()));
        assertThat(prepare(session, fragment(unwritten, FIXED_ARBITRARY_DISTRIBUTION, ImmutableList.of()))).isEqualTo(declined);
        var reversed = new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), ImmutableList.of(data, rows));
        assertThat(prepare(session, fragment(writer, reversed, FIXED_ARBITRARY_DISTRIBUTION, ImmutableList.of()))).isEqualTo(declined);
    }

    // A write through UNION ALL writes each leg in its own writers, and a local exchange at the root merges them
    @Test
    void testUnionLegWriters()
    {
        var session = writeSession();
        var first = tableWriter();
        var input = new RemoteSourceNode(new PlanNodeId("second_input"), new PlanFragmentId("second_child"), ImmutableList.of(FIRST, SECOND), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var second = new TableWriterNode(
                new PlanNodeId("second"),
                input,
                first.getTarget(),
                new Symbol(BIGINT, "second_row_count"),
                new Symbol(VARBINARY, "second_fragment"),
                first.getColumns(),
                first.getColumnNames(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty());
        var output = new PartitioningScheme(Partitioning.create(FIXED_ARBITRARY_DISTRIBUTION, ImmutableList.of()), ImmutableList.of(new Symbol(BIGINT, "rows"), new Symbol(VARBINARY, "fragments")));
        var sources = ImmutableList.<PlanNode>of(first, second);
        var union = new ExchangeNode(new PlanNodeId("union"), REPARTITION, LOCAL, output, sources, ImmutableList.of(first.getOutputSymbols(), second.getOutputSymbols()), Optional.empty());
        assertThat(prepare(session, fragment(union, FIXED_ARBITRARY_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);
        // A writer under any other root, or whose rows the union reads in another layout, still runs on stock
        var declined = new Declined("Unsupported TableWriterNode at writer");
        assertThat(prepare(session, fragment(new LimitNode(new PlanNodeId("limit"), union, 1, true), FIXED_ARBITRARY_DISTRIBUTION, ImmutableList.of()))).isEqualTo(declined);
        var reordered = new ExchangeNode(union.getId(), REPARTITION, LOCAL, output, sources, ImmutableList.of(ImmutableList.copyOf(first.getOutputSymbols()).reverse(), second.getOutputSymbols()), Optional.empty());
        assertThat(prepare(session, fragment(reordered, FIXED_ARBITRARY_DISTRIBUTION, ImmutableList.of()))).isEqualTo(declined);

        // With writes not redistributed, a leg written in its source fragment reaches the union through a gather, in the
        // writer's layout. A gathered leg in another layout, or with a column more than the union reads, still runs on stock.
        var written = ImmutableList.of(new Symbol(BIGINT, "gathered_row_count"), new Symbol(VARBINARY, "gathered_fragment"));
        Function<List<Symbol>, PlanFragment> gathered = layout -> fragment(
                new ExchangeNode(
                        union.getId(),
                        REPARTITION,
                        LOCAL,
                        output,
                        ImmutableList.of(first, new RemoteSourceNode(new PlanNodeId("gathered"), new PlanFragmentId("leg"), layout, Optional.empty(), GATHER, RetryPolicy.NONE)),
                        ImmutableList.of(first.getOutputSymbols(), layout.subList(0, written.size())),
                        Optional.empty()),
                FIXED_ARBITRARY_DISTRIBUTION,
                ImmutableList.of());
        assertThat(prepare(session, gathered.apply(written))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, gathered.apply(written.reverse()))).isEqualTo(declined);
        assertThat(prepare(session, gathered.apply(ImmutableList.<Symbol>builder().addAll(written).add(FIRST).build()))).isEqualTo(declined);
    }

    @Test
    void testFinishRequiresOneCoordinatorGather()
    {
        var session = writeSession();
        var writer = tableWriter();
        var columns = ImmutableList.copyOf(writer.getOutputSymbols());
        var remote = new RemoteSourceNode(new PlanNodeId("input"), new PlanFragmentId("child"), columns, Optional.empty(), GATHER, RetryPolicy.NONE);
        var gather = gatheringExchange(new PlanNodeId("gather"), LOCAL, remote);
        var id = new PlanNodeId("finish");
        var target = writer.getTarget();
        var rows = ImmutableList.of(new Symbol(BIGINT, "rows"));
        var finish = new TableFinishNode(id, gather, target, rows, Optional.empty(), Optional.empty());
        var output = new OutputNode(new PlanNodeId("output"), finish, ImmutableList.of("rows"), rows);
        var fragment = fragment(output, COORDINATOR_DISTRIBUTION, ImmutableList.of());
        var declined = new Declined("Unsupported TableFinishNode at finish");
        // The coordinator may finish a stock writer with periodic idle checks.
        assertThat(prepare(session, fragment)).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(output))).isEqualTo(declined);
        // EXPLAIN ANALYZE gathers the finish from a fragment of its own, but no other node may read it
        assertThat(prepare(session, fragment(finish, COORDINATOR_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(new LimitNode(new PlanNodeId("limit"), finish, 1, false), COORDINATOR_DISTRIBUTION, ImmutableList.of()))).isEqualTo(declined);
        assertThat(prepare(Session.builder(session).setQueryDataEncoding(Optional.of("json")).build(), fragment)).isInstanceOf(Prepared.class);
        assertThat(prepare(Session.builder(session).setSystemProperty(SCALE_WRITERS, "true").build(), fragment)).isInstanceOf(Prepared.class);
        assertThat(prepare(Session.builder(session).setSystemProperty(TASK_SCALE_WRITERS_ENABLED, "true").build(), fragment)).isInstanceOf(Prepared.class);
        // Under task retries, the coordinator reads the writers through a source that retries tasks
        var retried = gatheringExchange(gather.getId(), LOCAL, new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), columns, Optional.empty(), GATHER, RetryPolicy.TASK));
        assertThat(prepare(Session.builder(session).setSystemProperty(RETRY_POLICY, "TASK").build(), fragment.withRoot(output.replaceChildren(ImmutableList.of(finish.replaceChildren(ImmutableList.of(retried)))))))
                .isInstanceOf(Prepared.class);

        var repartition = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), columns, Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var reversed = new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), columns.reverse(), Optional.empty(), GATHER, RetryPolicy.NONE);
        var split = new RemoteSourceNode(remote.getId(), ImmutableList.of(new PlanFragmentId("a"), new PlanFragmentId("b")), columns, Optional.empty(), GATHER, RetryPolicy.NONE);
        var wrongLayout = new ExchangeNode(gather.getId(), GATHER, LOCAL, gather.getPartitioningScheme(), ImmutableList.of(remote), ImmutableList.of(columns.reverse()), Optional.empty());
        for (var source : ImmutableList.of(
                remote,
                roundRobinExchange(gather.getId(), LOCAL, remote),
                wrongLayout,
                gatheringExchange(gather.getId(), LOCAL, repartition),
                gatheringExchange(gather.getId(), LOCAL, reversed),
                gatheringExchange(gather.getId(), LOCAL, split))) {
            var candidate = output.replaceChildren(ImmutableList.of(finish.replaceChildren(ImmutableList.of(source))));
            assertThat(prepare(session, fragment.withRoot(candidate))).isEqualTo(declined);
        }

        for (var unsupported : ImmutableList.of(
                new TableFinishNode(id, gather, new TestingWriterTarget(), rows, Optional.empty(), Optional.empty()),
                new TableFinishNode(id, gather, target, ImmutableList.of(writer.getFragmentSymbol()), Optional.empty(), Optional.empty()),
                new TableFinishNode(id, gather, target, rows, Optional.of(new StatisticAggregations(ImmutableMap.of(), ImmutableList.of())), Optional.of(StatisticAggregationsDescriptor.empty())))) {
            var result = new OutputNode(output.getId(), unsupported, output.getColumnNames(), unsupported.getOutputSymbols());
            assertThat(prepare(session, fragment(result, COORDINATOR_DISTRIBUTION, ImmutableList.of()))).isEqualTo(declined);
        }
        // Hive-style statistics group by partition, which the writers must send beside their partial statistics
        var partial = new Symbol(BIGINT, "partial");
        var statistics = gatheringExchange(gather.getId(), LOCAL, new RemoteSourceNode(remote.getId(), remote.getSourceFragmentIds(), ImmutableList.<Symbol>builder().addAll(columns).add(FIRST, partial).build(), Optional.empty(), GATHER, RetryPolicy.NONE));
        var count = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "count", ImmutableList.of(BIGINT));
        var statistic = ImmutableMap.of(new Symbol(BIGINT, "count"), aggregate(count, partial));
        var grouped = new TableFinishNode(id, statistics, target, rows, Optional.of(new StatisticAggregations(statistic, ImmutableList.of(FIRST))), Optional.of(StatisticAggregationsDescriptor.empty()));
        assertThat(prepare(session, fragment(output.replaceChildren(ImmutableList.of(grouped)), COORDINATOR_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);
        var unsent = new TableFinishNode(id, statistics, target, rows, Optional.of(new StatisticAggregations(statistic, ImmutableList.of(SECOND))), Optional.of(StatisticAggregationsDescriptor.empty()));
        assertThat(prepare(session, fragment(output.replaceChildren(ImmutableList.of(unsent)), COORDINATOR_DISTRIBUTION, ImmutableList.of()))).isEqualTo(declined);
    }

    // No connector the parity tests load pushes an UPDATE into its metadata. As in stock, one driver makes the change.
    @Test
    void testTableUpdateRunsInOneDriver()
    {
        var rows = new Symbol(BIGINT, "rows");
        var update = new TableUpdateNode(new PlanNodeId("update"), TEST_TABLE_HANDLE, rows);
        var output = new OutputNode(new PlanNodeId("output"), update, ImmutableList.of("rows"), ImmutableList.of(rows));
        try (var executor = newSingleThreadScheduledExecutor()) {
            TaskContext task = v2TaskContext(executor, executor, TEST_SESSION);
            PartitionedOutputBuffer buffer = outputBuffer(task);
            PipelinePlan pipeline = getOnlyElement(createTestingV2Planner().bind(task, prepared(task, fragment(output, COORDINATOR_DISTRIBUTION, ImmutableList.of())), buffer).pipelines());
            assertThat(pipeline.source().name()).isEqualTo("TableMutationSource");
            assertThat(pipeline.getDriverInstances()).hasValue(1);
            pipeline.noMoreDrivers();
            assertClosed(task, buffer, List.of(pipeline));
        }
    }

    private static Session writeSession()
    {
        return Session.builder(TEST_SESSION)
                .setSystemProperty(TASK_CONCURRENCY, "4")
                .setSystemProperty(SCALE_WRITERS, "false")
                .setSystemProperty(TASK_SCALE_WRITERS_ENABLED, "false")
                .setSystemProperty(TASK_MIN_WRITER_COUNT, "2")
                .build();
    }

    private static TableWriterNode withGroupedStatistics(TableWriterNode writer)
    {
        return new TableWriterNode(
                writer.getId(),
                writer.getSource(),
                writer.getTarget(),
                writer.getRowCountSymbol(),
                writer.getFragmentSymbol(),
                writer.getColumns(),
                writer.getColumnNames(),
                writer.getPartitioningScheme(),
                Optional.of(new StatisticAggregations(countSecond(), ImmutableList.of(FIRST))),
                Optional.of(StatisticAggregationsDescriptor.empty()));
    }

    private static Map<Symbol, Aggregation> countSecond()
    {
        var count = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "count", ImmutableList.of(BIGINT));
        return ImmutableMap.of(new Symbol(BIGINT, "count"), aggregate(count, SECOND));
    }

    private static TableWriterNode tableWriter()
    {
        var table = new SchemaTableName("schema", "table");
        var handle = new OutputTableHandle(TEST_CATALOG_HANDLE, table, new ConnectorTransactionHandle() {}, new ConnectorOutputTableHandle() {});
        var target = new CreateTarget(handle, table, false, OptionalInt.empty(), WriterScalingOptions.DISABLED, false);
        var input = new RemoteSourceNode(new PlanNodeId("input"), new PlanFragmentId("child"), ImmutableList.of(FIRST, SECOND), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        return new TableWriterNode(
                new PlanNodeId("writer"),
                input,
                target,
                new Symbol(BIGINT, "row_count"),
                new Symbol(VARBINARY, "fragment"),
                ImmutableList.of(SECOND, FIRST),
                ImmutableList.of("second", "first"),
                Optional.empty(),
                Optional.empty(),
                Optional.empty());
    }

    @Test
    void testRemoteReadersAreSeparateFromScanSplits()
    {
        var id = new PlanNodeId("remote");
        var outputs = ImmutableList.of(FIRST, SECOND);
        var child = new PlanFragmentId("child");
        var remote = new RemoteSourceNode(id, child, outputs, Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var hash = partitionedExchange(new PlanNodeId("hash"), LOCAL, remote, ImmutableList.of(SECOND));
        Session session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        try (var executor = newSingleThreadScheduledExecutor()) {
            TaskContext task = v2TaskContext(executor, executor, session);
            PartitionedOutputBuffer buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment(hash)), buffer);
            assertThat(plan.partitionedSourceOrder()).isEmpty();
            PipelinePlan input = plan.pipelines().getFirst();
            PipelinePlan output = plan.pipelines().getLast();
            assertThat(input.source().name()).isEqualTo("RemoteExchangeSource");
            assertThat(input.getSourceId()).contains(id);
            assertThat(input.sink().name()).isEqualTo("LocalExchangeSink");
            assertThat(input.getDriverInstances()).hasValue(4);
            assertThat(input.remoteSplitReceiver()).get().isInstanceOf(RemoteExchange.class);
            assertThat(output.getSourceId()).isEmpty();
            assertThat(output.remoteSplitReceiver()).isEmpty();
            assertThat(output.getDriverInstances()).hasValue(4);
            assertThat(input.sink().planNodeId()).isEqualTo(hash.getId());
            assertThat(output.source().planNodeId()).isEqualTo(hash.getId());
            input.remoteSplitReceiver().orElseThrow().noMoreSplits();
            plan.pipelines().forEach(PipelinePlan::noMoreDrivers);
            assertThat(task.getMemoryReservation().toBytes()).isZero();
            assertClosed(task, buffer, plan.pipelines());
        }

        var order = new OrderingScheme(ImmutableList.of(FIRST), ImmutableMap.of(FIRST, ASC_NULLS_LAST));
        assertThat(prepare(session, fragment(new RemoteSourceNode(id, child, outputs, Optional.of(order), REPARTITION, RetryPolicy.NONE)))).isInstanceOf(Declined.class);
        assertThat(prepare(session, fragment(new RemoteSourceNode(id, child, outputs, Optional.empty(), REPARTITION, RetryPolicy.TASK)))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(new RemoteSourceNode(id, child, outputs, Optional.empty(), REPARTITION, RetryPolicy.QUERY)))).isInstanceOf(Prepared.class);
        var limit = fragment(new LimitNode(new PlanNodeId("limit"), remote, 1, false));
        assertThat(prepare(session, limit)).isEqualTo(new Declined("Single stream required above remote source remote"));
        assertThat(prepare(Session.builder(session).setSystemProperty(TASK_CONCURRENCY, "1").build(), limit)).isInstanceOf(Prepared.class);
        // With task retries, the root fragment sorts each remote stream beneath a local merge of the same order
        var sort = new SortNode(new PlanNodeId("sort"), new RemoteSourceNode(id, child, outputs, Optional.empty(), GATHER, RetryPolicy.NONE), order, false);
        var merge = mergingExchange(new PlanNodeId("merge"), LOCAL, sort, order);
        assertThat(prepare(session, fragment(new OutputNode(new PlanNodeId("output"), merge, ImmutableList.of("first", "second"), outputs)))).isInstanceOf(Prepared.class);
        var descending = new OrderingScheme(ImmutableList.of(FIRST), ImmutableMap.of(FIRST, DESC_NULLS_FIRST));
        for (var single : ImmutableList.of(sort, gatheringExchange(merge.getId(), LOCAL, sort), mergingExchange(merge.getId(), LOCAL, sort, descending))) {
            assertThat(prepare(session, fragment(single))).isEqualTo(new Declined("Single stream required above remote source remote"));
        }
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

    @Test
    void testGlobalRanksRequireOneTaskAndOneStream()
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var price = new Symbol(createDecimalType(35, 20), "price");
        var quantity = new Symbol(price.type(), "quantity");
        var remote = new RemoteSourceNode(new PlanNodeId("remote"), new PlanFragmentId("child"), ImmutableList.of(SYMBOL, price, quantity), Optional.empty(), GATHER, RetryPolicy.NONE);
        var gather = gatheringExchange(new PlanNodeId("gather"), LOCAL, remote);
        var rank = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "rank", ImmutableList.of());
        var function = new WindowNode.Function(rank, ImmutableList.of(), Optional.empty(), DEFAULT_FRAME, false, false);
        var byPrice = new DataOrganizationSpecification(ImmutableList.of(), Optional.of(new OrderingScheme(ImmutableList.of(price), ImmutableMap.of(price, ASC_NULLS_LAST))));
        var byQuantity = new DataOrganizationSpecification(ImmutableList.of(), Optional.of(new OrderingScheme(ImmutableList.of(quantity), ImmutableMap.of(quantity, ASC_NULLS_LAST))));
        var first = new WindowNode(new PlanNodeId("first"), gather, byPrice, ImmutableMap.of(FIRST, function), ImmutableSet.of(), 0);
        var project = new ProjectNode(new PlanNodeId("project"), first, Assignments.identity(SYMBOL, quantity, FIRST));
        var second = new WindowNode(new PlanNodeId("second"), project, byQuantity, ImmutableMap.of(SECOND, function), ImmutableSet.of(), 0);
        var output = roundRobinExchange(new PlanNodeId("parallel"), LOCAL, second);
        var scheme = new PartitioningScheme(Partitioning.create(FIXED_HASH_DISTRIBUTION, ImmutableList.of(SYMBOL)), output.getOutputSymbols());
        var coordinator = fragment(output, scheme);
        assertThat(prepare(session, coordinator)).isEqualTo(new Declined("Missing output bucket mapping"));
        var mapped = coordinator.withOutputPartitioning(Optional.of(new int[] {0, 0}), OptionalInt.empty(), false);
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var pipelines = createTestingV2Planner().bind(task, prepared(task, mapped), buffer).pipelines();
            assertThat(pipelines).extracting(pipeline -> pipeline.getDriverInstances().orElseThrow()).containsExactly(4, 1, 4);
            assertThat(pipelines.get(1).operators()).extracting(OperatorFactory::planNodeId).containsExactly(first.getId(), project.getId(), second.getId());
            assertThat(pipelines.get(1).operators()).extracting(OperatorFactory::name)
                    .containsExactly("WindowOperator", "ProjectOperator", "WindowOperator");
            assertThat(pipelines.getLast().sink().name()).isEqualTo("PartitionedOutputSink");
            pipelines.getFirst().remoteSplitReceiver().orElseThrow().noMoreSplits();
            pipelines.forEach(PipelinePlan::noMoreDrivers);
            assertClosed(task, buffer, pipelines);
        }

        var distributed = fragment(output, mapped.getOutputPartitioningScheme(), FIXED_HASH_DISTRIBUTION, ImmutableList.of());
        assertThat(prepare(session, distributed)).isEqualTo(new Declined("Unsupported WindowNode at second"));
        var parallel = roundRobinExchange(new PlanNodeId("split"), LOCAL, first);
        var split = second.replaceChildren(ImmutableList.of(project.replaceChildren(ImmutableList.of(parallel))));
        assertThat(prepare(session, fragment(split))).isEqualTo(new Declined("Single stream required above exchange split"));
        var readers = first.replaceChildren(ImmutableList.of(remote));
        assertThat(prepare(session, fragment(readers))).isEqualTo(new Declined("Single stream required above remote source remote"));

        var declined = new Declined("Unsupported WindowNode at first");
        var unordered = new DataOrganizationSpecification(ImmutableList.of(), Optional.empty());
        var rows = new WindowNode.Frame(ROWS, UNBOUNDED_PRECEDING, Optional.empty(), Optional.empty(), CURRENT_ROW, Optional.empty(), Optional.empty(), NO_OTHERS);
        var framed = new WindowNode.Function(rank, ImmutableList.of(), Optional.empty(), rows, false, false);
        var sum = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "sum", ImmutableList.of(BIGINT));
        var aggregate = new WindowNode.Function(sum, ImmutableList.of(SYMBOL.toSymbolReference()), Optional.empty(), DEFAULT_FRAME, false, false);
        var mixed = new WindowNode(first.getId(), gather, byPrice, ImmutableMap.of(FIRST, function, SECOND, aggregate), ImmutableSet.of(), 0);
        assertThat(prepare(session, fragment(mixed))).isInstanceOf(Prepared.class);
        var missing = new ProjectNode(project.getId(), gather, Assignments.identity(SYMBOL, quantity));
        assertThat(prepare(session, fragment(first.replaceChildren(ImmutableList.of(missing))))).isEqualTo(declined);
        assertThat(prepare(session, fragment(new WindowNode(first.getId(), gather, unordered, first.getWindowFunctions(), ImmutableSet.of(), 0)))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(new WindowNode(first.getId(), gather, byPrice, first.getWindowFunctions(), ImmutableSet.of(), 1)))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(new WindowNode(first.getId(), gather, byPrice, ImmutableMap.of(FIRST, framed), ImmutableSet.of(), 0)))).isInstanceOf(Prepared.class);
        // Missing frame bound symbol still declines cleanly.
        var missingBound = new WindowNode.Frame(ROWS, PRECEDING, Optional.of(new Symbol(BIGINT, "absent")), Optional.empty(), CURRENT_ROW, Optional.empty(), Optional.empty(), NO_OTHERS);
        assertThat(prepare(session, fragment(new WindowNode(first.getId(), gather, byPrice, ImmutableMap.of(FIRST, new WindowNode.Function(sum, ImmutableList.of(SYMBOL.toSymbolReference()), Optional.empty(), missingBound, false, false)), ImmutableSet.of(), 0)))).isEqualTo(declined);
        // A global rank cannot spill, but stock holds its one partition in memory too, so it stays on V2 when spill is enabled.
        assertThat(prepare(Session.builder(session).setSystemProperty(SPILL_ENABLED, "true").build(), fragment(first))).isInstanceOf(Prepared.class);

        // PatternRecognitionNode follows WindowNode's stream and fragment rules.
        var globalPattern = patternNode("pattern", gather, byPrice, ImmutableSet.of(), ImmutableMap.of(), Optional.empty(), ONE);
        assertThat(prepare(session, fragment(globalPattern))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(globalPattern, new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), globalPattern.getOutputSymbols()), FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                .isEqualTo(new Declined("Unsupported PatternRecognitionNode at pattern"));
        // A global pattern or window over a UNION ALL lands in a FIXED_HASH fragment with LOCAL GATHER over REPARTITION remotes.
        var repartitionA = new RemoteSourceNode(new PlanNodeId("repartitionA"), new PlanFragmentId("legA"), ImmutableList.of(SYMBOL, price, quantity), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var repartitionB = new RemoteSourceNode(new PlanNodeId("repartitionB"), new PlanFragmentId("legB"), ImmutableList.of(SYMBOL, price, quantity), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var gatheredUnion = new ExchangeNode(new PlanNodeId("gatheredUnion"), GATHER, LOCAL, new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), ImmutableList.of(SYMBOL, price, quantity)), ImmutableList.of(repartitionA, repartitionB), ImmutableList.of(repartitionA.getOutputSymbols(), repartitionB.getOutputSymbols()), Optional.empty());
        var unionPattern = patternNode("pattern", gatheredUnion, byPrice, ImmutableSet.of(), ImmutableMap.of(), Optional.empty(), ONE);
        var unionOutput = new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), unionPattern.getOutputSymbols());
        assertThat(prepare(session, fragment(unionPattern, unionOutput, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(first.replaceChildren(ImmutableList.of(gatheredUnion)), FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(unionPattern, unionOutput, FIXED_ARBITRARY_DISTRIBUTION, ImmutableList.of())))
                .isEqualTo(new Declined("Unsupported PatternRecognitionNode at pattern"));
        var roundRobinUnion = new ExchangeNode(new PlanNodeId("roundRobinUnion"), REPARTITION, LOCAL, new PartitioningScheme(Partitioning.create(FIXED_ARBITRARY_DISTRIBUTION, ImmutableList.of()), ImmutableList.of(SYMBOL, price, quantity)), ImmutableList.of(repartitionA, repartitionB), ImmutableList.of(repartitionA.getOutputSymbols(), repartitionB.getOutputSymbols()), Optional.empty());
        assertThat(prepare(session, fragment(patternNode("pattern", roundRobinUnion, byPrice, ImmutableSet.of(), ImmutableMap.of(), Optional.empty(), ONE), unionOutput, FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                .isEqualTo(new Declined("Single stream required above exchange roundRobinUnion"));
        var mixedUnion = gatheredUnion.replaceChildren(ImmutableList.of(repartitionA, new ValuesNode(new PlanNodeId("values"), ImmutableList.of(SYMBOL, price, quantity), ImmutableList.of())));
        assertThat(prepare(session, fragment(patternNode("pattern", mixedUnion, byPrice, ImmutableSet.of(), ImmutableMap.of(), Optional.empty(), ONE), unionOutput, FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                .isEqualTo(new Declined("Unsupported PatternRecognitionNode at pattern"));
        var byKey = new DataOrganizationSpecification(ImmutableList.of(SYMBOL), Optional.of(new OrderingScheme(ImmutableList.of(price), ImmutableMap.of(price, ASC_NULLS_LAST))));
        var hashedInput = partitionedExchange(new PlanNodeId("hash"), LOCAL, remote, ImmutableList.of(SYMBOL));
        var partitionedPattern = patternNode("pattern", hashedInput, byKey, ImmutableSet.of(), ImmutableMap.of(), Optional.empty(), ONE);
        assertThat(prepare(session, fragment(partitionedPattern))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(partitionedPattern.replaceChildren(ImmutableList.of(remote)))))
                .isEqualTo(new Declined("Unproven window partition stream at pattern"));
        // Stacked pattern node keeps the local hash stream when ONE retains the hashed key, and declines when ONE drops it.
        var stacked = patternNode("stacked", partitionedPattern, new DataOrganizationSpecification(ImmutableList.of(SYMBOL), Optional.empty()), ImmutableSet.of(), ImmutableMap.of(), Optional.empty(), ONE);
        assertThat(prepare(session, fragment(stacked))).isInstanceOf(Prepared.class);
        var dropped = patternNode(
                "dropped",
                hashedInput,
                new DataOrganizationSpecification(ImmutableList.of(), Optional.empty()),
                ImmutableSet.of(),
                ImmutableMap.of(SYMBOL, new Measure(new ExpressionAndValuePointers(new Constant(BIGINT, 1L), ImmutableList.of()), BIGINT)),
                Optional.empty(),
                ONE);
        assertThat(prepare(session, fragment(stacked.replaceChildren(ImmutableList.of(dropped)))))
                .isEqualTo(new Declined("Unproven window partition stream at stacked"));
        var missingEnd = new WindowNode.Frame(ROWS, CURRENT_ROW, Optional.empty(), Optional.empty(), FOLLOWING, Optional.of(new Symbol(BIGINT, "absent")), Optional.empty(), NO_OTHERS);
        var invalidFramePattern = patternNode("pattern", gather, byPrice, ImmutableSet.of(), ImmutableMap.of(), Optional.of(missingEnd), WINDOW);
        assertThat(prepare(session, fragment(invalidFramePattern))).isEqualTo(new Declined("Unsupported PatternRecognitionNode at pattern"));
    }

    static PatternRecognitionNode patternNode(
            String id,
            PlanNode source,
            DataOrganizationSpecification spec,
            Set<Symbol> prePartitioned,
            Map<Symbol, Measure> measures,
            Optional<WindowNode.Frame> frame,
            RowsPerMatch rows)
    {
        var label = new IrLabel("a");
        var alwaysTrue = new ExpressionAndValuePointers(new Constant(BOOLEAN, true), ImmutableList.of());
        return new PatternRecognitionNode(new PlanNodeId(id), source, spec, prePartitioned, 0, ImmutableMap.of(), measures, frame, rows, ImmutableSet.of(), PAST_LAST, true, label, ImmutableMap.of(label, alwaysTrue));
    }

    @Test
    void testGlobalTopNRankDeclinesAndExecution()
            throws Exception
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var id = new PlanNodeId("ranking");
        var rank = new Symbol(BIGINT, "ranking");
        var values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, SECOND), ImmutableList.of(
                row(1, null),
                row(2, 9L),
                row(3, 9L),
                row(4, 7L),
                row(5, 7L),
                row(6, 7L),
                row(7, 5L)));
        var order = new OrderingScheme(ImmutableList.of(SECOND), ImmutableMap.of(SECOND, DESC_NULLS_LAST));
        var unpartitioned = new DataOrganizationSpecification(ImmutableList.of(), Optional.of(order));
        var declined = new Declined("Unsupported TopNRankingNode at ranking");

        // DENSE_RANK stays declined (unreachable in stock too); unpartitioned ROW_NUMBER is supported.
        assertThat(prepare(session, fragment(new TopNRankingNode(id, values, unpartitioned, DENSE_RANK, rank, 3, true)))).isEqualTo(declined);
        assertThat(prepare(session, fragment(new TopNRankingNode(id, values, unpartitioned, DENSE_RANK, rank, 3, false)))).isEqualTo(declined);
        assertThat(prepare(session, fragment(new TopNRankingNode(id, values, unpartitioned, ROW_NUMBER, rank, 3, true)))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(new TopNRankingNode(id, values, unpartitioned, ROW_NUMBER, rank, 3, false)))).isInstanceOf(Prepared.class);

        // Spill stays on V2 (stock does not spill TopNRankingOperator either); missing sort key declines.
        Session spill = Session.builder(session).setSystemProperty(SPILL_ENABLED, "true").build();
        assertThat(prepare(spill, fragment(new TopNRankingNode(id, values, unpartitioned, RANK, rank, 3, true)))).isInstanceOf(Prepared.class);
        assertThat(prepare(spill, fragment(new TopNRankingNode(id, values, unpartitioned, RANK, rank, 3, false)))).isInstanceOf(Prepared.class);
        var missingOrder = new DataOrganizationSpecification(ImmutableList.of(), Optional.of(new OrderingScheme(ImmutableList.of(SYMBOL), ImmutableMap.of(SYMBOL, DESC_NULLS_LAST))));
        assertThat(prepare(session, fragment(new TopNRankingNode(id, values, missingOrder, RANK, rank, 3, true)))).isEqualTo(declined);
        assertThat(prepare(session, fragment(new TopNRankingNode(id, values, missingOrder, RANK, rank, 3, false)))).isEqualTo(declined);

        // Final global RANK or ROW_NUMBER must decline in any multi-task fragment, even above a local gather.
        var remote = new RemoteSourceNode(new PlanNodeId("remote"), new PlanFragmentId("child"), ImmutableList.of(FIRST, SECOND), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var localGather = gatheringExchange(new PlanNodeId("local_gather"), LOCAL, remote);
        for (var type : ImmutableList.of(RANK, ROW_NUMBER)) {
            var multiTaskFinal = new TopNRankingNode(id, localGather, unpartitioned, type, rank, 3, false);
            assertThat(prepare(session, fragment(multiTaskFinal, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isEqualTo(declined);
            assertThat(prepare(session, fragment(multiTaskFinal, SOURCE_DISTRIBUTION, ImmutableList.of()))).isEqualTo(declined);
            assertThat(prepare(session, fragment(new TopNRankingNode(id, localGather, unpartitioned, type, rank, 3, true), FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                    .isInstanceOf(Prepared.class);
        }

        // Final global RANK in a single-node fragment still requires a single stream below it.
        var hash = partitionedExchange(new PlanNodeId("hash"), LOCAL, values, ImmutableList.of(FIRST));
        var roundRobin = roundRobinExchange(new PlanNodeId("rr"), LOCAL, values);
        assertThat(prepare(session, fragment(new TopNRankingNode(id, hash, unpartitioned, RANK, rank, 3, false))))
                .isEqualTo(new Declined("Single stream required above exchange hash"));
        assertThat(prepare(session, fragment(new TopNRankingNode(id, roundRobin, unpartitioned, RANK, rank, 3, false))))
                .isEqualTo(new Declined("Single stream required above exchange rr"));
        assertThat(prepare(session, fragment(new TopNRankingNode(id, remote, unpartitioned, RANK, rank, 3, false))))
                .isEqualTo(new Declined("Single stream required above remote source remote"));
        var scanOrder = new DataOrganizationSpecification(ImmutableList.of(), Optional.of(new OrderingScheme(ImmutableList.of(SYMBOL), ImmutableMap.of(SYMBOL, DESC_NULLS_LAST))));
        assertThat(prepare(session, fragment(new TopNRankingNode(id, PLAN_FRAGMENT.getRoot(), scanOrder, RANK, rank, 3, false), SINGLE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID))))
                .isEqualTo(new Declined("Single stream required above scan " + TABLE_SCAN_NODE_ID));

        // Parallel partial global RANK -> LOCAL GATHER -> single-stream final global RANK keeps every peer tied at rank 3.
        var partial = new TopNRankingNode(new PlanNodeId("partial"), hash, unpartitioned, RANK, rank, 3, true);
        var gather = gatheringExchange(new PlanNodeId("gather"), LOCAL, partial);
        var finalRank = new TopNRankingNode(new PlanNodeId("final"), gather, unpartitioned, RANK, rank, 3, false);
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment(finalRank)), buffer);
            assertThat(plan.pipelines()).extracting(pipeline -> pipeline.getDriverInstances().orElseThrow()).containsExactly(1, 4, 1);
            for (var pipeline : plan.pipelines()) {
                run(task, pipeline);
            }
            assertThat(toMaterializedResult(ImmutableList.of(BIGINT, BIGINT, BIGINT), pages(buffer)).getMaterializedRows())
                    .extracting(MaterializedRow::getFields)
                    .containsExactlyInAnyOrder(
                            ImmutableList.of(2L, 9L, 1L),
                            ImmutableList.of(3L, 9L, 1L),
                            ImmutableList.of(4L, 7L, 3L),
                            ImmutableList.of(5L, 7L, 3L),
                            ImmutableList.of(6L, 7L, 3L));
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    @Test
    void testTableFunctionProcessorGuards()
    {
        var session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        var spill = Session.builder(session).setSystemProperty(SPILL_ENABLED, "true").build();
        var id = new PlanNodeId("tf");
        var out = new Symbol(BIGINT, "out");
        var handle = new TableFunctionHandle(TEST_CATALOG_HANDLE, new ConnectorTableFunctionHandle() {}, new ConnectorTransactionHandle() {});
        var values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, SECOND));
        var hash = partitionedExchange(new PlanNodeId("hash"), LOCAL, values, ImmutableList.of(SECOND));
        var wrongHash = partitionedExchange(new PlanNodeId("wrong"), LOCAL, values, ImmutableList.of(FIRST));
        var roundRobin = roundRobinExchange(new PlanNodeId("rr"), LOCAL, values);
        var gather = gatheringExchange(new PlanNodeId("gather"), LOCAL, values);
        var partitionedSpec = new DataOrganizationSpecification(ImmutableList.of(SECOND), Optional.empty());
        var unpartitionedSpec = new DataOrganizationSpecification(ImmutableList.of(), Optional.empty());
        var declined = new Declined("Unsupported TableFunctionProcessorNode at tf");

        // Row semantics runs on any stream (parallel or single) and under spill, but rejects !pruneWhenEmpty.
        var rowSemantics = new TableFunctionProcessorNode(id, "tf", ImmutableList.of(out), Optional.of(roundRobin), true, ImmutableList.of(), ImmutableList.of(ImmutableList.of(FIRST)), Optional.empty(), Optional.empty(), ImmutableSet.of(), 0, handle);
        assertThat(prepare(session, fragment(rowSemantics))).isInstanceOf(Prepared.class);
        assertThat(prepare(spill, fragment(rowSemantics))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(new TableFunctionProcessorNode(id, "tf", ImmutableList.of(out), Optional.of(roundRobin), false, ImmutableList.of(), ImmutableList.of(ImmutableList.of(FIRST)), Optional.empty(), Optional.empty(), ImmutableSet.of(), 0, handle))))
                .isEqualTo(declined);

        // KEEP WHEN EMPTY or unpartitioned set semantics requires single-node fragment AND single stream.
        var keepWhenEmpty = new TableFunctionProcessorNode(id, "tf", ImmutableList.of(out), Optional.of(gather), false, ImmutableList.of(), ImmutableList.of(ImmutableList.of(FIRST)), Optional.empty(), Optional.of(partitionedSpec), ImmutableSet.of(), 0, handle);
        assertThat(prepare(session, fragment(keepWhenEmpty))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(keepWhenEmpty, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isEqualTo(declined);
        assertThat(prepare(session, fragment(keepWhenEmpty.replaceChildren(ImmutableList.of(hash))))).isEqualTo(new Declined("Single stream required above exchange hash"));
        var unpartitioned = new TableFunctionProcessorNode(id, "tf", ImmutableList.of(out), Optional.of(gather), true, ImmutableList.of(), ImmutableList.of(ImmutableList.of(FIRST)), Optional.empty(), Optional.of(unpartitionedSpec), ImmutableSet.of(), 0, handle);
        assertThat(prepare(session, fragment(unpartitioned))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(unpartitioned, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isEqualTo(declined);
        assertThat(prepare(session, fragment(unpartitioned.replaceChildren(ImmutableList.of(roundRobin))))).isEqualTo(new Declined("Single stream required above exchange rr"));

        // PRUNE WHEN EMPTY with PARTITION BY runs parallel over matching hash exchange, single over gather, declines wrong/rr.
        var prunedPartitioned = new TableFunctionProcessorNode(id, "tf", ImmutableList.of(out), Optional.of(hash), true, ImmutableList.of(), ImmutableList.of(ImmutableList.of(FIRST)), Optional.empty(), Optional.of(partitionedSpec), ImmutableSet.of(), 0, handle);
        assertThat(prepare(session, fragment(prunedPartitioned, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);
        assertThat(prepare(spill, fragment(prunedPartitioned, FIXED_HASH_DISTRIBUTION, ImmutableList.of()))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(prunedPartitioned.replaceChildren(ImmutableList.of(gather))))).isInstanceOf(Prepared.class);
        assertThat(prepare(session, fragment(prunedPartitioned.replaceChildren(ImmutableList.of(wrongHash))))).isEqualTo(new Declined("Single stream required above exchange wrong"));
        assertThat(prepare(session, fragment(prunedPartitioned.replaceChildren(ImmutableList.of(roundRobin))))).isEqualTo(new Declined("Single stream required above exchange rr"));

        // Pre-partitioned inputs decline with their own reason until pre-grouped streaming is wired.
        var prePartitioned = new TableFunctionProcessorNode(id, "tf", ImmutableList.of(out), Optional.of(hash), true, ImmutableList.of(), ImmutableList.of(ImmutableList.of(FIRST)), Optional.empty(), Optional.of(partitionedSpec), ImmutableSet.of(SECOND), 0, handle);
        assertThat(prepare(session, fragment(prePartitioned, FIXED_HASH_DISTRIBUTION, ImmutableList.of())))
                .isEqualTo(new Declined("Unsupported pre-partitioned TableFunctionProcessorNode at tf"));

        // Missing input symbol and duplicate output symbol decline cleanly.
        assertThat(prepare(session, fragment(new TableFunctionProcessorNode(id, "tf", ImmutableList.of(out), Optional.of(gather), true, ImmutableList.of(), ImmutableList.of(ImmutableList.of(SYMBOL)), Optional.empty(), Optional.empty(), ImmutableSet.of(), 0, handle))))
                .isEqualTo(declined);
        assertThat(prepare(session, fragment(new TableFunctionProcessorNode(id, "tf", ImmutableList.of(out, out), Optional.of(gather), true, ImmutableList.of(), ImmutableList.of(ImmutableList.of(FIRST)), Optional.empty(), Optional.empty(), ImmutableSet.of(), 0, handle))))
                .isEqualTo(declined);
    }

    @Test
    void testBatchTopNRankingWithScanFilterAndLimit()
            throws Exception
    {
        var columns = ImmutableList.of(FIRST, SECOND, SYMBOL);
        var rank = new Symbol(BIGINT, "ranking");
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        var scan = builder.tableScan(table -> table.setTableHandle(TEST_TABLE_HANDLE).setNodeId(TABLE_SCAN_NODE_ID).setSymbols(columns).setAssignmentsForSymbols(columns));
        var filter = new FilterNode(new PlanNodeId("filter"), scan, comparison(EQUAL, SYMBOL.toSymbolReference(), new Constant(BIGINT, 1L)));
        var order = new OrderingScheme(ImmutableList.of(FIRST), ImmutableMap.of(FIRST, DESC_NULLS_FIRST));
        var partition = new DataOrganizationSpecification(ImmutableList.of(SECOND), Optional.of(order));
        var partial = new TopNRankingNode(new PlanNodeId("partial"), filter, partition, RANK, rank, 2, true);
        var project = new ProjectNode(new PlanNodeId("project"), partial, Assignments.identity(SECOND, FIRST));
        // Best tied rows sit near the end so premature limit pushdown fails.
        var page = new TestingSourcePage(
                7,
                createLongsBlock(4L, 7L, 99L, 6L, 9L, 8L, 9L),
                createLongsBlock(2L, 1L, 1L, 2L, 1L, 2L, 1L),
                createLongsBlock(1L, 1L, 0L, 1L, 1L, 1L, 1L));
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
                    .containsExactly("TableScanBatchSource", "FilterOperator", "TopNRankingOperator", "ProjectOperator", "TaskOutputSink");
            assertThat(driver.getV2Accounting().operators().get(2).inputPositions()).isEqualTo(6L);
            // Partition 1 keeps both rank-1 ties (9, 9) and drops rank-3 (7); partition 2 keeps (8, 6) and drops (4).
            assertThat(toMaterializedResult(ImmutableList.of(BIGINT, BIGINT), pages(buffer)).getMaterializedRows())
                    .extracting(MaterializedRow::getFields)
                    .containsExactlyInAnyOrder(
                            ImmutableList.of(1L, 9L),
                            ImmutableList.of(1L, 9L),
                            ImmutableList.of(2L, 8L),
                            ImmutableList.of(2L, 6L));
            assertClosed(task, buffer, List.of(pipeline));
        }

        // A limit above TopNRanking must still feed all 6 surviving rows into TopNRankingOperator before truncating.
        var limited = new LimitNode(new PlanNodeId("limit"), project, 2, true);
        var limitedFragment = fragment(limited, SOURCE_DISTRIBUTION, ImmutableList.of(TABLE_SCAN_NODE_ID));
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, TEST_SESSION);
            var buffer = outputBuffer(task);
            var pipeline = getOnlyElement(planner.bind(task, prepared(task, limitedFragment), buffer).pipelines());
            var driver = task.addPipelineContext(pipeline.getPipelineId(), true, true, true).addDriverContext(1);
            Driver.run(driver, new TestingControl(), pipeline.source(), pipeline.operators(), pipeline.sink(), Optional.of(SPLIT.split()), pipeline::noMoreDrivers);
            driver.finished();
            assertThat(driver.getV2Accounting().operators()).extracting(V2OperatorStats::operatorType)
                    .containsExactly("TableScanBatchSource", "FilterOperator", "TopNRankingOperator", "ProjectOperator", "LimitOperator", "TaskOutputSink");
            assertThat(driver.getV2Accounting().operators().get(2).inputPositions()).isEqualTo(6L);
            assertThat(toMaterializedResult(ImmutableList.of(BIGINT, BIGINT), pages(buffer)).getMaterializedRows()).hasSize(2);
            assertClosed(task, buffer, List.of(pipeline));
        }
    }

    @Test
    void testPartialAndFinalTopN()
            throws Exception
    {
        ValuesNode values = new ValuesNode(new PlanNodeId("values"), ImmutableList.of(FIRST, SECOND), ImmutableList.of(
                row(9, 7L),
                row(2, 7L),
                row(8, null),
                row(1, 5L),
                row(4, null)));
        OrderingScheme ordering = new OrderingScheme(ImmutableList.of(SECOND, FIRST), ImmutableMap.of(SECOND, DESC_NULLS_FIRST, FIRST, ASC_NULLS_LAST));
        ExchangeNode hash = partitionedExchange(new PlanNodeId("hash"), LOCAL, values, ImmutableList.of(FIRST));
        TopNNode partial = new TopNNode(new PlanNodeId("partial"), hash, 3, ordering, TopNNode.Step.PARTIAL);
        ExchangeNode gather = gatheringExchange(new PlanNodeId("gather"), LOCAL, partial);
        TopNNode topN = new TopNNode(new PlanNodeId("final"), gather, 3, ordering, TopNNode.Step.FINAL);
        ProjectNode projection = new ProjectNode(new PlanNodeId("project"), topN, Assignments.identity(FIRST));
        OutputNode output = new OutputNode(new PlanNodeId("output"), projection, ImmutableList.of("a"), ImmutableList.of(FIRST));
        assertThat(prepare(TEST_SESSION, fragment(output))).isInstanceOf(Prepared.class);
        ProjectNode computed = new ProjectNode(new PlanNodeId("computed"), topN, Assignments.of(FIRST, new Constant(BIGINT, 42L)));
        assertThat(prepare(TEST_SESSION, fragment(output.replaceChildren(ImmutableList.of(computed))))).isInstanceOf(Prepared.class);
        for (TopNNode.Step step : ImmutableList.of(TopNNode.Step.FINAL, TopNNode.Step.SINGLE)) {
            TopNNode invalid = new TopNNode(new PlanNodeId("invalid"), hash, 3, ordering, step);
            assertThat(prepare(TEST_SESSION, fragment(invalid))).isEqualTo(new Declined("Single stream required above exchange hash"));
        }

        Session session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "4").build();
        try (var executor = newSingleThreadScheduledExecutor()) {
            TaskContext task = v2TaskContext(executor, executor, session);
            PartitionedOutputBuffer buffer = outputBuffer(task);
            V2LocalExecutionPlan plan = createTestingV2Planner().bind(task, prepared(task, fragment(output)), buffer);
            assertThat(plan.pipelines()).extracting(factory -> factory.getDriverInstances().orElseThrow()).containsExactly(1, 4, 1);
            for (PipelinePlan pipeline : plan.pipelines()) {
                if (!pipeline.isInputDriver()) {
                    // The final pipeline also projects away the ordering column the output does not read
                    var operators = pipeline == plan.pipelines().getLast() ? ImmutableList.of("TopNOperator", "ProjectOperator") : ImmutableList.of("TopNOperator");
                    assertThat(pipeline.operators()).extracting(OperatorFactory::name).containsExactlyElementsOf(operators);
                }
                run(task, pipeline);
            }
            Page page = getOnlyElement(pages(buffer));
            assertThat(page.getChannelCount()).isOne();
            assertThat(page.getPositionCount()).isEqualTo(3);
            assertThat(BIGINT.getLong(page.getBlock(0), 0)).isEqualTo(4);
            assertThat(BIGINT.getLong(page.getBlock(0), 1)).isEqualTo(8);
            assertThat(BIGINT.getLong(page.getBlock(0), 2)).isEqualTo(2);

            assertThat(task.getOutputDataSize()).isEqualTo(page.getSizeInBytes());
            var operators = task.getTaskStats().pipelines().getLast().getOperatorSummaries();
            assertThat(operators).filteredOn(operator -> operator.getOperatorType().equals("TopNOperator")).singleElement()
                    .satisfies(operator -> assertThat(operator.getOutputDataSize().toBytes()).isGreaterThan(page.getSizeInBytes()));
            assertThat(operators).filteredOn(operator -> operator.getOperatorType().equals("TaskOutputSink")).singleElement()
                    .satisfies(operator -> assertThat(operator.getOutputDataSize().toBytes()).isEqualTo(page.getSizeInBytes()));
            assertClosed(task, buffer, plan.pipelines());
        }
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
        assertThat(prepare(TEST_SESSION, fragment.withOutputPartitioning(Optional.empty(), OptionalInt.of(2), false))).isEqualTo(new Declined("Missing output bucket mapping"));
        assertThat(prepare(TEST_SESSION, fragment(values, new PartitioningScheme(Partitioning.create(SOURCE_DISTRIBUTION, ImmutableList.of()), values.getOutputSymbols()))))
                .isEqualTo(new Declined("Unsupported output partitioning: SOURCE"));
        var mapped = fragment.withOutputPartitioning(Optional.of(new int[] {0, 0}), OptionalInt.empty(), false);
        assertThat(prepare(TEST_SESSION, mapped)).isInstanceOf(Prepared.class);
        assertThat(prepare(TEST_SESSION, fragment.withOutputPartitioning(Optional.of(new int[] {0, 0}), OptionalInt.of(2), false))).isInstanceOf(Prepared.class);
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
    void testAssignUniqueIdAndStreamingAggregation()
            throws Exception
    {
        Session session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "2").build();
        var probeKey = new Symbol(BIGINT, "probe_key");
        var buildKey = new Symbol(BIGINT, "build_key");
        var matchedFlag = new Symbol(BOOLEAN, "matched_flag");
        var unique = new Symbol(BIGINT, "unique");
        var secondUnique = new Symbol(BIGINT, "unique_2");
        var aggrBool = new Symbol(BOOLEAN, "aggr_bool");

        var probeSource = new ValuesNode(
                new PlanNodeId("probe"),
                ImmutableList.of(probeKey),
                ImmutableList.of(
                        new Row(ImmutableList.of(new Constant(BIGINT, 1L))),
                        new Row(ImmutableList.of(new Constant(BIGINT, 2L)))));
        var assignUnique = new AssignUniqueId(new PlanNodeId("assign"), probeSource, unique);
        var buildSource = new ValuesNode(
                new PlanNodeId("build"),
                ImmutableList.of(buildKey, matchedFlag),
                ImmutableList.of(
                        new Row(ImmutableList.of(new Constant(BIGINT, 1L), new Constant(BOOLEAN, false))),
                        new Row(ImmutableList.of(new Constant(BIGINT, 1L), new Constant(BOOLEAN, true))),
                        new Row(ImmutableList.of(new Constant(BIGINT, 2L), new Constant(BOOLEAN, false)))));
        var gatheredBuild = ExchangeNode.gatheringExchange(new PlanNodeId("gather"), LOCAL, buildSource);
        var innerJoin = new JoinNode(
                new PlanNodeId("join"),
                INNER,
                assignUnique,
                gatheredBuild,
                ImmutableList.of(new EquiJoinClause(probeKey, buildKey)),
                ImmutableList.of(probeKey, unique),
                ImmutableList.of(matchedFlag),
                false,
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());

        // 1. Key-only streaming distinct over INNER hash join over AssignUniqueId (q41/q16/q94 shape).
        var distinctKeys = ImmutableList.of(probeKey, unique);
        var streamingDistinct = new AggregationNode(
                new PlanNodeId("streaming_distinct"),
                innerJoin,
                ImmutableMap.of(),
                singleGroupingSet(distinctKeys),
                distinctKeys,
                Step.SINGLE,
                Optional.empty());
        assertThat(prepare(session, fragment(streamingDistinct))).isInstanceOf(Prepared.class);

        // 2. Streaming bool_or(boolean) over INNER hash join over AssignUniqueId (q21 shape).
        var boolOr = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "bool_or", ImmutableList.of(BOOLEAN));
        var boolOrCall = new Aggregation(boolOr, ImmutableList.of(matchedFlag.toSymbolReference()), false, Optional.empty(), Optional.empty(), Optional.empty());
        var streamingBoolOr = new AggregationNode(
                new PlanNodeId("streaming_bool_or"),
                innerJoin,
                ImmutableMap.of(aggrBool, boolOrCall),
                singleGroupingSet(distinctKeys),
                distinctKeys,
                Step.SINGLE,
                Optional.empty());
        assertThat(prepare(session, fragment(streamingBoolOr))).isInstanceOf(Prepared.class);

        // Execute streamingBoolOr through the bound V2 operators and verify exact results + operator names.
        try (var executor = newSingleThreadScheduledExecutor()) {
            TaskContext task = v2TaskContext(executor, executor, session);
            PartitionedOutputBuffer buffer = outputBuffer(task);
            V2LocalExecutionPlan plan = createTestingV2Planner().bind(task, prepared(task, fragment(streamingBoolOr)), buffer);
            assertThat(plan.pipelines()).hasSize(3);
            PipelinePlan probePipeline = plan.pipelines().getLast();
            assertThat(probePipeline.operators()).extracting(OperatorFactory::name)
                    .containsExactly("AssignUniqueIdOperator", "HashJoinOperator", "StreamingAggregationOperator");
            run(task, plan.pipelines().get(0));
            run(task, plan.pipelines().get(1));
            run(task, probePipeline);
            Page result = getOnlyElement(pages(buffer));
            assertThat(result.getPositionCount()).isEqualTo(2);
            assertThat(BIGINT.getLong(result.getBlock(0), 0)).isEqualTo(1L);
            assertThat(BOOLEAN.getBoolean(result.getBlock(2), 0)).isTrue();
            assertThat(BIGINT.getLong(result.getBlock(0), 1)).isEqualTo(2L);
            assertThat(BOOLEAN.getBoolean(result.getBlock(2), 1)).isFalse();
            assertThat(BIGINT.getLong(result.getBlock(1), 0)).isNotEqualTo(BIGINT.getLong(result.getBlock(1), 1));
            assertClosed(task, buffer, plan.pipelines());
        }

        // 3. Two AssignUniqueId nodes in one task share a single task pool so their IDs stay disjoint (q21 shape).
        var chainedAssign = new AssignUniqueId(new PlanNodeId("assign2"), assignUnique, secondUnique);
        try (var executor = newSingleThreadScheduledExecutor()) {
            TaskContext task = v2TaskContext(executor, executor, session);
            PartitionedOutputBuffer buffer = outputBuffer(task);
            V2LocalExecutionPlan plan = createTestingV2Planner().bind(task, prepared(task, fragment(chainedAssign)), buffer);
            PipelinePlan pipeline = getOnlyElement(plan.pipelines());
            assertThat(pipeline.operators()).extracting(OperatorFactory::name)
                    .containsExactly("AssignUniqueIdOperator", "AssignUniqueIdOperator");
            run(task, pipeline);
            Page result = getOnlyElement(pages(buffer));
            assertThat(ImmutableSet.of(
                    BIGINT.getLong(result.getBlock(1), 0),
                    BIGINT.getLong(result.getBlock(1), 1),
                    BIGINT.getLong(result.getBlock(2), 0),
                    BIGINT.getLong(result.getBlock(2), 1)))
                    .hasSize(4);
            assertClosed(task, buffer, plan.pipelines());
        }

        // 4. Negative controls: fast-path streaming guards stay tight, non-equi join still declines, and general streaming calls take the general path.
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(session, fragment(streamingDistinct), streamingDistinct)).isTrue();
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(session, fragment(streamingBoolOr), streamingBoolOr)).isTrue();
        // (a) Grouping keys omit the AssignUniqueId column.
        var missingUniqueKey = new AggregationNode(
                new PlanNodeId("missing_unique"),
                innerJoin,
                ImmutableMap.of(),
                singleGroupingSet(ImmutableList.of(probeKey)),
                ImmutableList.of(probeKey),
                Step.SINGLE,
                Optional.empty());
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(session, fragment(missingUniqueKey), missingUniqueKey)).isFalse();

        // (b) No upstream AssignUniqueId.
        var noAssignUnique = new AggregationNode(
                new PlanNodeId("no_assign"),
                probeSource,
                ImmutableMap.of(),
                singleGroupingSet(ImmutableList.of(probeKey)),
                ImmutableList.of(probeKey),
                Step.SINGLE,
                Optional.empty());
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(session, fragment(noAssignUnique), noAssignUnique)).isFalse();

        // (c) A join without criteria is a hash join on no keys, which keeps each probe row's matches together as an
        // equi-join does, but only the general streaming path takes it. A correlated EXISTS over VALUES plans this
        // bool_or above a round-robin probe, so the aggregation runs on every stream only if the walk passes the join.
        var roundRobinUnique = new AssignUniqueId(new PlanNodeId("round_robin_assign"), roundRobinExchange(new PlanNodeId("round_robin"), LOCAL, probeSource), unique);
        var nonEquiJoin = new JoinNode(
                new PlanNodeId("non_equi"),
                LEFT,
                roundRobinUnique,
                gatheredBuild,
                ImmutableList.of(),
                ImmutableList.of(probeKey, unique),
                ImmutableList.of(matchedFlag),
                false,
                Optional.empty(),
                Optional.of(DistributionType.REPLICATED),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());
        var overNonEqui = new AggregationNode(
                new PlanNodeId("over_non_equi"),
                nonEquiJoin,
                ImmutableMap.of(aggrBool, boolOrCall),
                singleGroupingSet(distinctKeys),
                distinctKeys,
                Step.SINGLE,
                Optional.empty());
        assertThat(prepare(session, fragment(overNonEqui))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(session, fragment(overNonEqui), overNonEqui)).isFalse();

        // (d) Masked count(*) takes the general streaming path (not the fast streaming arm).
        var countFunction = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "count", ImmutableList.of());
        var maskedCount = new Aggregation(countFunction, ImmutableList.of(), false, Optional.empty(), Optional.empty(), Optional.of(matchedFlag));
        var generalCall = new AggregationNode(
                new PlanNodeId("masked_count"),
                innerJoin,
                ImmutableMap.of(new Symbol(BIGINT, "cnt"), maskedCount),
                singleGroupingSet(distinctKeys),
                distinctKeys,
                Step.SINGLE,
                Optional.empty());
        assertThat(prepare(session, fragment(generalCall))).isInstanceOf(Prepared.class);
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(session, fragment(generalCall), generalCall)).isFalse();

        // Streaming aggregation itself is bounded and stays prepared when spill is enabled.
        Session spilling = Session.builder(session).setSystemProperty(SPILL_ENABLED, "true").build();
        var streamingDistinctOverAssign = new AggregationNode(
                new PlanNodeId("streaming_distinct_over_assign"),
                assignUnique,
                ImmutableMap.of(),
                singleGroupingSet(distinctKeys),
                distinctKeys,
                Step.SINGLE,
                Optional.empty());
        assertThat(prepare(spilling, fragment(streamingDistinctOverAssign))).isInstanceOf(Prepared.class);

        // (e) Stacked AssignUniqueId whose outer id column is not in the grouping keys stays declined.
        var stackedJoin = new JoinNode(
                new PlanNodeId("stacked_join"),
                INNER,
                chainedAssign,
                gatheredBuild,
                ImmutableList.of(new EquiJoinClause(probeKey, buildKey)),
                ImmutableList.of(probeKey, unique, secondUnique),
                ImmutableList.of(matchedFlag),
                false,
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());
        var overStackedUnique = new AggregationNode(
                new PlanNodeId("over_stacked_unique"),
                stackedJoin,
                ImmutableMap.of(aggrBool, boolOrCall),
                singleGroupingSet(distinctKeys),
                distinctKeys,
                Step.SINGLE,
                Optional.empty());
        assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(session, fragment(overStackedUnique), overStackedUnique)).isFalse();
    }

    @Test
    void testStreamingAggregationSingleProbeRowSpansMultipleOutputPages()
            throws Exception
    {
        Session session = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "2").build();
        var probeKey = new Symbol(BIGINT, "probe_key");
        var payload = new Symbol(VARCHAR, "payload");
        var buildKey = new Symbol(BIGINT, "build_key");
        var matchedFlag = new Symbol(BOOLEAN, "matched_flag");
        var unique = new Symbol(BIGINT, "unique");
        var aggrBool = new Symbol(BOOLEAN, "aggr_bool");

        var wideValue = "x".repeat(300);
        var probeSource = new ValuesNode(
                new PlanNodeId("probe"),
                ImmutableList.of(probeKey, payload),
                ImmutableList.of(
                        new Row(ImmutableList.of(new Constant(BIGINT, 1L), new Constant(VARCHAR, utf8Slice(wideValue)))),
                        new Row(ImmutableList.of(new Constant(BIGINT, 2L), new Constant(VARCHAR, utf8Slice("y"))))));
        var assignUnique = new AssignUniqueId(new PlanNodeId("assign"), probeSource, unique);
        var buildRemote = new RemoteSourceNode(
                new PlanNodeId("build_remote"),
                new PlanFragmentId("build"),
                ImmutableList.of(buildKey, matchedFlag),
                Optional.empty(),
                REPARTITION,
                RetryPolicy.NONE);
        var gatheredBuild = ExchangeNode.gatheringExchange(new PlanNodeId("gather"), LOCAL, buildRemote);
        var innerJoin = new JoinNode(
                new PlanNodeId("join"),
                INNER,
                assignUnique,
                gatheredBuild,
                ImmutableList.of(new EquiJoinClause(probeKey, buildKey)),
                ImmutableList.of(probeKey, payload, unique),
                ImmutableList.of(matchedFlag),
                false,
                Optional.empty(),
                Optional.of(DistributionType.PARTITIONED),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());
        var keys = ImmutableList.of(probeKey, payload, unique);
        var boolOr = PLANNER_CONTEXT.getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(session), "bool_or", ImmutableList.of(BOOLEAN));
        var boolOrCall = new Aggregation(boolOr, ImmutableList.of(matchedFlag.toSymbolReference()), false, Optional.empty(), Optional.empty(), Optional.empty());
        var streamingBoolOr = new AggregationNode(
                new PlanNodeId("streaming_bool_or"),
                innerJoin,
                ImmutableMap.of(aggrBool, boolOrCall),
                singleGroupingSet(keys),
                keys,
                Step.SINGLE,
                Optional.empty());

        // 10,000 build matches for probe_key=1 with a 300-byte payload exceed 3 MiB, forcing HashJoinOperator
        // to split one probe row's matches across multiple output pages into StreamingAggregationOperator.
        // Only a single build row carries true, so resetting the group at a page boundary leaks extra false groups.
        int matchCount = 10_000;
        Page buildPage = new Page(
                createLongsBlock(range(0, matchCount + 1).map(i -> i < matchCount ? 1 : 2).toArray()),
                createBooleansBlock(range(0, matchCount + 1).mapToObj(i -> i == matchCount - 1).toArray(Boolean[]::new)));

        try (var executor = newSingleThreadScheduledExecutor()) {
            TaskContext task = v2TaskContext(executor, executor, session);
            PartitionedOutputBuffer buffer = outputBuffer(task);
            V2LocalExecutionPlan plan = createTestingV2Planner().bind(task, prepared(task, fragment(streamingBoolOr)), buffer);
            assertThat(plan.pipelines()).hasSize(3);
            PipelinePlan probePipeline = plan.pipelines().getLast();
            assertThat(probePipeline.operators()).extracting(OperatorFactory::name)
                    .containsExactly("AssignUniqueIdOperator", "HashJoinOperator", "StreamingAggregationOperator");

            runRemoteInput(task, plan.pipelines().get(0), buildPage);
            run(task, plan.pipelines().get(1));

            var pagesWithKey1 = new AtomicInteger();
            var rowsForKey1 = new AtomicInteger();
            var observedOperators = ImmutableList.<OperatorFactory>builder()
                    .add(probePipeline.operators().get(0))
                    .add(probePipeline.operators().get(1))
                    .add(new OperatorFactory(99, new PlanNodeId("observe"), "ObservePages", _ -> (batch, out) -> {
                        boolean sawKey1 = false;
                        Block keyBlock = batch.block(0);
                        for (int i = 0; i < batch.positionCount(); i++) {
                            if (BIGINT.getLong(keyBlock, i) == 1L) {
                                sawKey1 = true;
                                rowsForKey1.incrementAndGet();
                            }
                        }
                        if (sawKey1) {
                            pagesWithKey1.incrementAndGet();
                        }
                        return out.emit(batch);
                    }))
                    .add(probePipeline.operators().get(2))
                    .build();

            var probeContext = task.addPipelineContext(probePipeline.getPipelineId(), probePipeline.isInputDriver(), probePipeline.isOutputDriver(), false);
            var driver = probeContext.addDriverContext();
            Driver.run(driver, new TestingControl(), probePipeline.source(), observedOperators, probePipeline.sink(), Optional.empty(), () -> {});
            driver.finished();
            probePipeline.noMoreDrivers();

            assertThat(rowsForKey1).hasValue(matchCount);
            assertThat(pagesWithKey1.get()).describedAs("probe_key=1 matches must cross at least one output page boundary").isGreaterThanOrEqualTo(2);

            var rows = toMaterializedResult(ImmutableList.of(BIGINT, VARCHAR, BIGINT, BOOLEAN), pages(buffer)).getMaterializedRows();
            assertThat(rows).hasSize(2);
            assertThat(rows.get(0).getField(0)).isEqualTo(1L);
            assertThat(rows.get(0).getField(1)).isEqualTo(wideValue);
            assertThat(rows.get(0).getField(3)).isEqualTo(true);
            assertThat(rows.get(1).getField(0)).isEqualTo(2L);
            assertThat(rows.get(1).getField(1)).isEqualTo("y");
            assertThat(rows.get(1).getField(3)).isEqualTo(false);
            assertThat(rows.get(0).getField(2)).isNotEqualTo(rows.get(1).getField(2));
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    @Test
    void testDeclineOrder()
    {
        var unsupported = PLAN_FRAGMENT.withRoot(replicatedExchange(new PlanNodeId("probe"), LOCAL, PLAN_FRAGMENT.getRoot()));
        // Check the build first, even though the probe binds first.
        var build = replicatedExchange(new PlanNodeId("replicate"), LOCAL, new ValuesNode(new PlanNodeId("empty"), ImmutableList.of(FIRST)));
        var join = new SemiJoinNode(new PlanNodeId("join"), unsupported.getRoot(), build, SYMBOL, FIRST, new Symbol(BOOLEAN, "match"), Optional.empty(), Optional.empty());
        assertThat(prepare(TEST_SESSION, unsupported.withRoot(join))).isEqualTo(new Declined("Unsupported ExchangeNode at replicate"));
    }

    @Test
    void testPreflightAndBindingFailure()
    {
        var created = new AtomicInteger();
        var compiler = new OrderingCompiler(PLANNER_CONTEXT.getTypeOperators());
        var planner = createTestingV2Planner(memory -> {
            created.incrementAndGet();
            memory.setBytes(1_024);
            return new TestingPageSourceProvider();
        }, compiler);

        // The first producer would open a scan, compile an ordering and fail evaluating the build row.
        var ordering = new OrderingScheme(ImmutableList.of(SYMBOL), ImmutableMap.of(SYMBOL, ASC_NULLS_LAST));
        var probe = new TopNNode(new PlanNodeId("probe"), PLAN_FRAGMENT.getRoot(), 3, ordering, TopNNode.Step.PARTIAL);
        var build = new ValuesNode(new PlanNodeId("invalid"), ImmutableList.of(FIRST), ImmutableList.of(new Constant(BIGINT, 1L)));
        var join = new SemiJoinNode(new PlanNodeId("join"), probe, build, SYMBOL, FIRST, new Symbol(BOOLEAN, "match"), Optional.empty(), Optional.empty());
        var sibling = replicatedExchange(new PlanNodeId("last"), LOCAL, new ValuesNode(new PlanNodeId("empty"), join.getOutputSymbols()));
        var exchange = hashUnion(new PlanNodeId("hash"), ImmutableList.of(join, sibling), ImmutableList.of(SYMBOL), join.getOutputSymbols());

        var missingBuckets = fragment(
                exchange,
                new PartitioningScheme(Partitioning.create(FIXED_HASH_DISTRIBUTION, ImmutableList.of(SYMBOL)), ImmutableList.of(SYMBOL)));
        assertThat(prepare(TEST_SESSION, missingBuckets)).isEqualTo(new Declined("Missing output bucket mapping"));
        assertThat(prepare(TEST_SESSION, PLAN_FRAGMENT.withRoot(exchange))).isEqualTo(new Declined("Unsupported ExchangeNode at last"));
        var accepted = prepare(TEST_SESSION, PLAN_FRAGMENT.withRoot(join));
        assertThat(accepted).isInstanceOf(Prepared.class);
        assertThat(created).hasValue(0);
        assertThat(compiler.getPageOrderingsStats().getRequestCount()).isZero();

        try (var executor = newSingleThreadScheduledExecutor()) {
            TaskContext task = v2TaskContext(executor, executor, TEST_SESSION);
            PartitionedOutputBuffer buffer = outputBuffer(task);
            var otherSession = Session.builder(TEST_SESSION).setSystemProperty(TASK_CONCURRENCY, "2").build();
            var otherTask = v2TaskContext(executor, executor, otherSession);
            assertThatThrownBy(() -> planner.bind(otherTask, (Prepared) accepted, buffer))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("session");
            assertThat(created).hasValue(0);
            assertThatThrownBy(() -> planner.bind(task, (Prepared) accepted, buffer))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("unexpected type of Values row");
            assertThat(created).hasValue(1);
            assertThat(compiler.getPageOrderingsStats().getRequestCount()).isOne();
            assertThat(task.getMemoryReservation().toBytes()).isZero();
            assertThat(buffer.getPeakMemoryUsage()).isZero();
            buffer.destroy();
        }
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

    @ParameterizedTest(name = "{0}")
    @MethodSource("adaptivePlans")
    void testUnwrapsAdaptivePlanNodes(String name, PlanFragment fragment, List<PlanNodeId> expectedSources, Optional<StreamRequirement> expectedBuild)
    {
        var session = writeSession();
        assertThat(prepare(session, fragment)).as(name).isInstanceOf(Prepared.class);
        expectedBuild.ifPresent(streams -> assertThat(getOnlyElement(joinBindings(session, fragment).values()).buildStreams()).isEqualTo(streams));
        try (var executor = newSingleThreadScheduledExecutor()) {
            var task = v2TaskContext(executor, executor, session);
            var buffer = outputBuffer(task);
            var plan = createTestingV2Planner().bind(task, prepared(task, fragment), buffer);
            assertThat(plan.pipelines().stream().filter(PipelinePlan::isOutputDriver))
                    .allSatisfy(pipeline -> assertThat(pipeline.sink().planNodeId()).isEqualTo(fragment.getRoot().getId()));
            assertEqualsIgnoreOrder(plan.pipelines().stream().flatMap(pipeline -> pipeline.getSourceId().stream()).toList(), expectedSources);
            plan.pipelines().forEach(pipeline -> {
                pipeline.remoteSplitReceiver().ifPresent(RemoteSplitReceiver::noMoreSplits);
                pipeline.noMoreDrivers();
            });
            assertClosed(task, buffer, plan.pipelines());
        }
    }

    private static Stream<Arguments> adaptivePlans()
    {
        var leftKey = new Symbol(BIGINT, "left_key");
        var rightKey = new Symbol(BIGINT, "right_key");
        var probe = new RemoteSourceNode(new PlanNodeId("probe"), new PlanFragmentId("left"), ImmutableList.of(leftKey), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var build = new RemoteSourceNode(new PlanNodeId("build"), new PlanFragmentId("right"), ImmutableList.of(rightKey), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        var adaptiveProbe = adaptive("probe_adaptive", probe);
        var adaptiveBuild = gatheringExchange(new PlanNodeId("gather"), LOCAL, adaptive("build_adaptive", build));
        var leftEqui = new JoinNode(new PlanNodeId("join"), LEFT, adaptiveProbe, adaptiveBuild, ImmutableList.of(new EquiJoinClause(leftKey, rightKey)), ImmutableList.of(leftKey), ImmutableList.of(rightKey), false, Optional.empty(), Optional.of(DistributionType.PARTITIONED), Optional.empty(), ImmutableMap.of(), Optional.empty());
        var rightZeroKey = new JoinNode(new PlanNodeId("join"), RIGHT, adaptiveProbe, adaptiveBuild, ImmutableList.of(), ImmutableList.of(leftKey), ImmutableList.of(rightKey), false, Optional.empty(), Optional.of(DistributionType.PARTITIONED), Optional.empty(), ImmutableMap.of(), Optional.empty());
        var grouped = groupedBuildJoin(BIGINT).withoutDynamicFilters();
        var groupedAgg = (AggregationNode) grouped.getRight();
        var groupedExchange = (ExchangeNode) groupedAgg.getSource();
        var groupedJoin = grouped.replaceChildren(ImmutableList.of(
                adaptive("probe_adaptive", grouped.getLeft()),
                groupedAgg.replaceChildren(ImmutableList.of(groupedExchange.replaceChildren(ImmutableList.of(adaptive("build_adaptive", getOnlyElement(groupedExchange.getSources()))))))));
        var writer = tableWriter();
        var remoteIds = ImmutableList.of(new PlanNodeId("probe"), new PlanNodeId("build"));
        return Stream.of(
                Arguments.of("left_equi_join", fragment(leftEqui, FIXED_HASH_DISTRIBUTION, ImmutableList.of()), remoteIds, Optional.of(SINGLE)),
                Arguments.of("right_zero_key_join", fragment(rightZeroKey, FIXED_HASH_DISTRIBUTION, ImmutableList.of()), remoteIds, Optional.of(SINGLE)),
                Arguments.of("inner_grouped_final_build", fragment(groupedJoin, FIXED_HASH_DISTRIBUTION, ImmutableList.of()), remoteIds, Optional.of(FIXED)),
                Arguments.of("adaptive_root", fragment(adaptive("adaptive_root", writer), FIXED_ARBITRARY_DISTRIBUTION, ImmutableList.of()), ImmutableList.of(writer.getSource().getId()), Optional.empty()));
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

    private static ExchangeNode roundRobinUnion(PlanNodeId id, List<PlanNode> sources, List<Symbol> outputs)
    {
        return roundRobinExchange(id, LOCAL, sources, sources.stream().map(PlanNode::getOutputSymbols).collect(toImmutableList()), outputs);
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

    // A remote reader's network read of build rows with the given keys and one payload
    private static EndpointFactory<Source> remoteRows(PipelinePlan pipeline, long payload, List<Long> keys)
    {
        return ValuesSource.createOperatorFactory(0, pipeline.source().planNodeId(), ImmutableList.of(new Page(
                createLongsBlock(nCopies(keys.size(), payload)),
                createLongsBlock(keys))));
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
