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
package io.trino.tests.v2;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import io.airlift.log.Logger;
import io.trino.Session;
import io.trino.SystemSessionProperties;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.connector.TestingTableFunctions.IdentityFunction;
import io.trino.connector.TestingTableFunctions.IdentityFunction.IdentityFunctionProcessorProvider;
import io.trino.connector.TestingTableFunctions.IdentityPassThroughFunction;
import io.trino.connector.TestingTableFunctions.IdentityPassThroughFunction.IdentityPassThroughFunctionProcessorProvider;
import io.trino.connector.TestingTableFunctions.PassThroughInputFunction;
import io.trino.connector.TestingTableFunctions.PassThroughInputFunction.PassThroughInputProcessorProvider;
import io.trino.connector.TestingTableFunctions.TestInputFunction;
import io.trino.connector.TestingTableFunctions.TestInputFunction.TestInputProcessorProvider;
import io.trino.connector.TestingTableFunctions.TestingTableFunctionHandle;
import io.trino.execution.QueryInfo;
import io.trino.execution.StageInfo;
import io.trino.operator.OperatorStats;
import io.trino.operator.join.JoinOperatorInfo;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.blackhole.BlackHolePlugin;
import io.trino.plugin.exchange.filesystem.FileSystemExchangePlugin;
import io.trino.plugin.geospatial.GeoPlugin;
import io.trino.plugin.iceberg.IcebergPlugin;
import io.trino.plugin.memory.MemoryPlugin;
import io.trino.plugin.tpch.TpchPartitioningHandle;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.server.DynamicFilterService.DynamicFilterDomainStats;
import io.trino.server.DynamicFilterService.DynamicFiltersStats;
import io.trino.spi.ErrorCodeSupplier;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.FixedSplitSource;
import io.trino.spi.function.FunctionProvider;
import io.trino.spi.function.table.ConnectorTableFunctionHandle;
import io.trino.spi.function.table.TableFunctionProcessorProvider;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import io.trino.sql.DynamicFilters;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.Partitioning.ArgumentBinding;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.DynamicFilterSourceNode;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.MergeWriterNode;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TableExecuteNode;
import io.trino.sql.planner.plan.TableFinishNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TableWriterNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.WindowFrameType;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.sql.planner.planprinter.PlanNodeStats;
import io.trino.sql.planner.planprinter.PlanNodeStatsSummarizer;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryRunner;
import io.trino.testing.tpch.IndexedTpchPlugin;
import io.trino.tests.v2.EngineParity.Comparison;
import io.trino.tests.v2.EngineParity.Outcome;
import io.trino.tests.v2.ExecutionRoute.OperatorStep;
import io.trino.tests.v2.ExecutionRoute.PipelineRoute;
import io.trino.tests.v2.ExecutionRoute.SpanView;
import io.trino.tests.v2.ExecutionRoute.TaskRoute;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.trino.SystemSessionProperties.CLOSE_IDLE_WRITERS_TRIGGER_DURATION;
import static io.trino.SystemSessionProperties.DISTINCT_AGGREGATIONS_STRATEGY;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_ROW_FILTERING;
import static io.trino.SystemSessionProperties.ENABLE_INTERMEDIATE_AGGREGATIONS;
import static io.trino.SystemSessionProperties.EVALUATE_UNNEST_OVER_VALUES_MAX_ROW_COUNT;
import static io.trino.SystemSessionProperties.FILTERING_SEMI_JOIN_TO_INNER;
import static io.trino.SystemSessionProperties.FORCE_SPILLING_JOIN;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static io.trino.SystemSessionProperties.JOIN_SHORT_CIRCUIT_ENABLED;
import static io.trino.SystemSessionProperties.MAX_HASH_PARTITION_COUNT;
import static io.trino.SystemSessionProperties.MAX_MEMORY_PER_PARTITION_WRITER;
import static io.trino.SystemSessionProperties.MAX_WRITER_TASK_COUNT;
import static io.trino.SystemSessionProperties.MIN_HASH_PARTITION_COUNT;
import static io.trino.SystemSessionProperties.PREFER_PARTIAL_AGGREGATION;
import static io.trino.SystemSessionProperties.PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN;
import static io.trino.SystemSessionProperties.QUERY_MAX_MEMORY_PER_NODE;
import static io.trino.SystemSessionProperties.REDISTRIBUTE_WRITES;
import static io.trino.SystemSessionProperties.SCALE_WRITERS;
import static io.trino.SystemSessionProperties.SOURCE_PAGES_VALIDATION_ENABLED;
import static io.trino.SystemSessionProperties.SPATIAL_PARTITIONING_TABLE_NAME;
import static io.trino.SystemSessionProperties.SPILL_ENABLED;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.SystemSessionProperties.TASK_MAX_WRITER_COUNT;
import static io.trino.SystemSessionProperties.TASK_MIN_WRITER_COUNT;
import static io.trino.SystemSessionProperties.TASK_SCALE_WRITERS_ENABLED;
import static io.trino.SystemSessionProperties.WRITER_SCALING_MIN_DATA_PROCESSED;
import static io.trino.connector.MockConnector.MockConnectorSplit.MOCK_CONNECTOR_SPLIT;
import static io.trino.execution.TaskState.FAILED;
import static io.trino.execution.TaskState.FINISHED;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.execution.v2.V2SessionProperties.V2_RADIX_AGGREGATION_ENABLED;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.operator.join.JoinUtils.isBuildSideReplicated;
import static io.trino.plugin.base.util.Closables.closeAllSuppress;
import static io.trino.plugin.tpch.TpchMetadata.TINY_SCHEMA_NAME;
import static io.trino.spi.StandardErrorCode.DIVISION_BY_ZERO;
import static io.trino.spi.StandardErrorCode.GENERIC_USER_ERROR;
import static io.trino.spi.StandardErrorCode.MERGE_TARGET_ROW_MULTIPLE_MATCHES;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.StandardErrorCode.SUBQUERY_MULTIPLE_ROWS;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_BROADCAST_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SOURCE_DISTRIBUTION;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPLICATE;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.testing.AbstractTestIndexedQueries.INDEX_SPEC;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.tests.v2.EngineParity.assertExactRoute;
import static io.trino.tests.v2.EngineParity.clientSinks;
import static io.trino.tests.v2.EngineParity.describe;
import static io.trino.tests.v2.ExecutionEvidence.disabled;
import static io.trino.tests.v2.ExecutionEvidence.fromInventory;
import static io.trino.tests.v2.ExecutionEvidence.violations;
import static io.trino.tests.v2.ExecutionRouteInventory.OPERATORS;
import static io.trino.tests.v2.ExecutionRouteInventory.V2_BINDINGS;
import static io.trino.tests.v2.OperatorFamily.AGGREGATION;
import static io.trino.tests.v2.OperatorFamily.EXCHANGE;
import static io.trino.tests.v2.OperatorFamily.JOIN;
import static io.trino.tests.v2.OperatorFamily.ORDERING;
import static io.trino.tests.v2.OperatorFamily.SCAN_AND_PROJECTION;
import static io.trino.tests.v2.OperatorFamily.SIMPLE;
import static io.trino.tests.v2.OperatorFamily.WINDOW;
import static io.trino.tests.v2.OperatorFamily.WRITE_AND_SPECIALIZED;
import static io.trino.tests.v2.QualificationCase.statement;
import static java.util.Arrays.asList;
import static java.util.Collections.nCopies;
import static java.util.Comparator.comparing;
import static java.util.stream.Collectors.groupingBy;
import static java.util.stream.Collectors.summingInt;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

/**
 * Qualifies V2 against stock with one SQL witness per local execution route. Each witness runs
 * with V2 disabled and with V2 requested on the same cluster. The stock run proves the witness
 * reaches its route. The V2 run must match stock and must run on V2 exactly where the
 * inventory says it can.
 */
// Trace capture requires one query at a time
@Execution(SAME_THREAD)
public class TestEngineParity
        extends AbstractTestQueryFramework
{
    private static final Logger log = Logger.get(TestEngineParity.class);
    private static final int SORT_SPREAD_ATTEMPTS = 5;

    // One task keeps the top rows of parallel streams, then of their union. Nulls sort first on the
    // first key and last on the second, and the output omits both sort keys.
    private static final QualificationCase SINGLE_TASK_TOP_N = statement("single_task_top_n", ORDERING,
            """
            SELECT name FROM (VALUES ('c', 7, 1), ('a', 7, NULL), ('e', NULL, 3), ('b', 5, NULL), ('d', NULL, 1), ('f', 3, 9)) t(name, b, a)
            ORDER BY b DESC NULLS FIRST, a ASC NULLS LAST
            LIMIT 4
            """)
            .session(TASK_CONCURRENCY, "4")
            .ordered()
            .operators("TopNOperator")
            .runsOnV2("ValuesSource", "LocalExchangeSink", "LocalExchangeSource", "TopNOperator", "TaskOutputSink")
            .build();

    private static final QualificationCase ENFORCE_SINGLE_ROW = statement("enforce_single_row", SIMPLE, "SELECT (SELECT name FROM region WHERE regionkey = 1)")
            .operators("EnforceSingleRowOperator")
            .runsOnV2("TableScanBatchSource", "EnforceSingleRowOperator")
            .build();

    // A scalar subquery without rows is null
    private static final QualificationCase ENFORCE_SINGLE_ROW_EMPTY = statement("enforce_single_row_empty", SIMPLE, "SELECT (SELECT name FROM region WHERE regionkey = 42)")
            .operators("EnforceSingleRowOperator")
            .runsOnV2("TableScanBatchSource", "EnforceSingleRowOperator")
            .build();

    private static final QualificationCase ENFORCE_SINGLE_ROW_ERROR = statement("enforce_single_row_error", SIMPLE, "SELECT (SELECT name FROM region)")
            .fails(SUBQUERY_MULTIPLE_ROWS)
            .runsOnV2("EnforceSingleRowOperator")
            .build();

    private static final QualificationCase GROUP_ID = statement(
            "group_id",
            SIMPLE,
            "SELECT orderstatus, orderpriority, count(*) FROM orders GROUP BY GROUPING SETS ((orderstatus), (orderpriority), ())")
            .operators("GroupIdOperator", "HashAggregationOperator")
            .runsOnV2("TableScanBatchSource", "GroupIdOperator", "HashAggregationOperator")
            .build();

    // With partial aggregation disabled, both expansion and SINGLE grouping-set aggregation run on V2.
    private static final QualificationCase GROUP_ID_EXPANSION = statement(
            "group_id_expansion",
            SIMPLE,
            "SELECT orderstatus, orderpriority, count(*) FROM orders GROUP BY GROUPING SETS ((orderstatus), (orderpriority))")
            .session(PREFER_PARTIAL_AGGREGATION, "false")
            .operators("GroupIdOperator", "HashAggregationOperator")
            .runsOnV2("TableScanBatchSource", "GroupIdOperator", "HashAggregationOperator")
            .build();

    // The shared target for an independently planned V2 engine: parallel scans of many splits with
    // a filter and a projection the connector cannot take, a grouped partial aggregation, a hash
    // repartition, then a grouped final aggregation behind a local exchange in the output stage
    private static final QualificationCase GROUPED_AGGREGATION = statement(
            "grouped_aggregation",
            AGGREGATION,
            "SELECT orderstatus, count(*), sum(orderkey), sum(orderkey % 10) FROM orders WHERE orderkey % 3 <> 0 GROUP BY orderstatus")
            .session(TASK_CONCURRENCY, "4")
            .operators("ScanFilterAndProjectOperator", "HashAggregationOperator", "PartitionedOutputOperator", "ExchangeOperator", "LocalExchangeSinkOperator", "LocalExchangeSourceOperator", "TaskOutputOperator")
            .runsOnV2("TableScanBatchSource", "FilterOperator", "ProjectOperator", "HashAggregationOperator", "PartitionedOutputSink", "RemoteExchangeSource", "LocalExchangeSink", "LocalExchangeSource", "TaskOutputSink")
            .build();

    // Two counts of every order, grouped by status and then totaled by a global aggregation in the output stage
    private static final String GROUPED_COUNTS = "SELECT orderstatus, count(*) AS c, count(CAST(orderkey AS DOUBLE)) AS n FROM orders GROUP BY orderstatus";

    private static final QualificationCase GLOBAL_OVER_GROUPED = statement("global_over_grouped", AGGREGATION, "SELECT sum(c), sum(n) FROM (%s)".formatted(GROUPED_COUNTS))
            .session(TASK_CONCURRENCY, "4")
            .operators("HashAggregationOperator", "AggregationOperator")
            .runsOnV2("TableScanBatchSource", "ProjectOperator", "HashAggregationOperator", "GlobalAggregationOperator")
            .build();

    // The equal totals make the output stage divide by zero, after the global FINAL has drained every grouped task
    private static final QualificationCase GLOBAL_OVER_GROUPED_ERROR = statement("global_over_grouped_error", AGGREGATION, "SELECT sum(c) / (sum(c) - sum(n)) FROM (%s)".formatted(GROUPED_COUNTS))
            .session(TASK_CONCURRENCY, "4")
            .fails(DIVISION_BY_ZERO)
            .operators("HashAggregationOperator", "AggregationOperator", "FilterAndProjectOperator")
            .runsOnV2("TableScanBatchSource", "ProjectOperator", "HashAggregationOperator", "GlobalAggregationOperator")
            .build();

    // The correlated max needs both streaming aggregation and unique IDs in the same task: it groups on each
    // probe row's id above a join without criteria, and both engines stream it in the drivers that probe.
    private static final QualificationCase STREAMING_AGGREGATION = statement(
            "streaming_aggregation",
            AGGREGATION,
            "SELECT name, (SELECT max(r.name) FROM region r WHERE r.regionkey < n.regionkey) FROM nation n")
            .operators("StreamingAggregationOperator", "AssignUniqueIdOperator")
            .build();

    // The first join target: one BIGINT inner equality between two hash-repartitioned scans of
    // unpartitioned tables, with the build behind a fixed local hash exchange on its key, no dynamic
    // filter, and the partial aggregation above the join. The repartition witness keeps the connector's
    // partitioning and the optimizer's own choices, which V2 does not reach.
    private static final QualificationCase REPARTITIONED_JOIN = statement(
            "repartitioned_join",
            JOIN,
            "SELECT o.orderstatus, count(*) FROM tpch_unpartitioned.tiny.orders o JOIN tpch_unpartitioned.tiny.lineitem l ON o.orderkey = l.orderkey GROUP BY o.orderstatus")
            .session(ENABLE_DYNAMIC_FILTERING, "false")
            .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
            // A small build would otherwise get a single builder
            .session(JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT, "0")
            // Pushed through the join, the partial aggregation leaves an intermediate step above it
            .session(PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN, "false")
            .session(TASK_CONCURRENCY, "4")
            .operators("HashBuilderOperator", "LookupJoinOperator")
            .runsOnV2("TableScanBatchSource", "PartitionedOutputSink", "RemoteExchangeSource", "LocalExchangeSink", "LocalExchangeSource", "HashBuildStagingSink", "HashBuildFinalizerSource", "HashBuildFinalizer", "HashJoinOperator", "HashAggregationOperator", "TaskOutputSink")
            .build();

    // The dynamic filter target: the same join with a selective build. The memory connector holds the
    // probe splits until the filter completes, so the probe scan passes on only rows the filter admits.
    // The V2 join publishes the filter, and the V2 probe scan applies it.
    private static final QualificationCase DYNAMIC_FILTER_JOIN = dynamicFilterJoin("dynamic_filter_join").build();

    // The same join with row filtering off: the connector still holds the probe splits until the filter
    // completes, but the probe scan passes on every row
    private static final QualificationCase DYNAMIC_FILTER_JOIN_WITHOUT_ROW_FILTERING = dynamicFilterJoin("dynamic_filter_join_without_row_filtering")
            .session(ENABLE_DYNAMIC_ROW_FILTERING, "false")
            .build();

    // The same join under task retries. Each build task collects the filter before it spools its rows,
    // and the coordinator completes the filter from every build task.
    private static final QualificationCase TASK_RETRY_DYNAMIC_FILTER_JOIN = selectiveJoin("task_retry_dynamic_filter_join", "PARTITIONED")
            .session("retry_policy", "TASK")
            .session("fault_tolerant_execution_task_memory", "1GB")
            .runsOnV2("TableScanBatchSource", "FilterOperator", "DynamicFilterCollectorOperator", "PartitionedOutputSink", "HashBuilderSink", "HashJoinOperator")
            .build();

    // The broadcast dynamic filter target: the same selective join with the build replicated from its own
    // scan stage. Each join task reads its share of the probe table directly, under the filter its own V2
    // join publishes.
    private static final QualificationCase BROADCAST_DYNAMIC_FILTER_JOIN = broadcastDynamicFilterJoin("broadcast_dynamic_filter_join").build();

    // The same broadcast join with row filtering off
    private static final QualificationCase BROADCAST_DYNAMIC_FILTER_JOIN_WITHOUT_ROW_FILTERING = broadcastDynamicFilterJoin("broadcast_dynamic_filter_join_without_row_filtering")
            .session(ENABLE_DYNAMIC_ROW_FILTERING, "false")
            .build();

    // The broadcast target as a semi join, kept from becoming an inner join. Each task's build
    // collects the filter for the probe scan the task reads directly, which waits for the build.
    private static final QualificationCase BROADCAST_DYNAMIC_FILTER_SEMI_JOIN = selectiveSemiJoin("broadcast_dynamic_filter_semi_join", "BROADCAST")
            .runsOnV2("TableScanBatchSource", "FilterOperator", "SetBuilderSink", "HashSemiJoinOperator")
            .build();

    // Partitioned, every semi join task reports its part of the filter for the scan stage below
    private static final QualificationCase DYNAMIC_FILTER_SEMI_JOIN = selectiveSemiJoin("dynamic_filter_semi_join", "PARTITIONED")
            .runsOnV2("TableScanBatchSource", "FilterOperator", "PartitionedOutputSink", "SetBuilderSink", "HashSemiJoinOperator")
            .build();

    // Nested broadcast semi joins, as in the memory connector's test of probe-side blocking. The line
    // item scan below both consumes both filters, so it waits for both builds.
    private static final QualificationCase NESTED_DYNAMIC_FILTER_SEMI_JOIN = selectiveSemiJoin(
            "nested_dynamic_filter_semi_join",
            "BROADCAST",
            """
            SELECT count(*), sum(quantity)
            FROM (SELECT * FROM memory.default.v2_lineitem WHERE orderkey IN (SELECT orderkey FROM memory.default.v2_orders WHERE comment = 'nstructions sleep furiously among '))
            WHERE partkey IN (SELECT partkey FROM memory.default.v2_part WHERE comment = 'onic deposits')
            """)
            .runsOnV2("TableScanBatchSource", "FilterOperator", "SetBuilderSink", "HashSemiJoinOperator")
            .build();

    // Joins colocated on the order key partitioning of the TPC-H tables. Each task builds the orders of its
    // buckets from a scan in its own stage, and its line item scan waits for every filter of that build.
    private static final QualificationCase COLOCATED_JOIN = colocatedJoin("colocated_join", "SELECT count(*) FROM lineitem JOIN orders USING (orderkey)")
            .build();

    // The probe computes a column above its filtered scan
    private static final QualificationCase COLOCATED_PROJECTED_PROBE_JOIN = colocatedJoin(
            "colocated_projected_probe_join",
            "SELECT count(*), sum(l.part) FROM (SELECT orderkey, partkey * 2 part FROM lineitem) l JOIN orders o ON l.orderkey = o.orderkey")
            .runsOnV2("TableScanBatchSource", "FilterOperator", "ProjectOperator", "HashBuilderSink", "HashJoinOperator")
            .build();

    // The residual comparison adds a range filter on the ship date
    private static final QualificationCase COLOCATED_RANGE_FILTER_JOIN = colocatedJoin(
            "colocated_range_filter_join",
            "SELECT count(*) FROM lineitem JOIN orders ON lineitem.orderkey = orders.orderkey AND lineitem.shipdate > orders.orderdate")
            .build();

    // Two keys, each with its own filter
    private static final QualificationCase COLOCATED_MULTI_KEY_JOIN = colocatedJoin(
            "colocated_multi_key_join",
            "SELECT count(*) FROM lineitem JOIN orders ON lineitem.orderkey = orders.orderkey AND lineitem.shipdate = orders.orderdate")
            .build();

    // The build groups the orders of its task on two columns before the join gathers it
    private static final QualificationCase COLOCATED_GROUPED_BUILD_JOIN = colocatedJoin(
            "colocated_grouped_build_join",
            "SELECT orderstatus FROM lineitem JOIN (SELECT DISTINCT orderkey, orderstatus FROM orders) T ON lineitem.orderkey = T.orderkey")
            .build();

    // The probe unions two scans of orders, each waiting for the build of its task
    private static final QualificationCase COLOCATED_UNION_PROBE_JOIN = colocatedJoin(
            "colocated_union_probe_join",
            "SELECT count(*) FROM ((SELECT * FROM orders) UNION ALL (SELECT * FROM orders)) JOIN orders USING (orderkey)")
            .build();

    // Over join_partitioned_build_min_row_count, the build is staged from a local exchange hashing its key
    private static final QualificationCase COLOCATED_LARGE_BUILD_JOIN = colocatedJoin("colocated_large_build_join", "SELECT count(*) FROM lineitem JOIN orders USING (orderkey)")
            .session(JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT, "0")
            .session(TASK_CONCURRENCY, "4")
            .runsOnV2("TableScanBatchSource", "FilterOperator", "HashBuildStagingSink", "HashBuildFinalizerSource", "HashBuildFinalizer", "HashJoinOperator")
            .build();

    // A forced spilling join under a global aggregation, both of which V2 runs with spill enabled
    private static final QualificationCase SPILLED_JOIN = statement("spilled_join", JOIN, "SELECT count(*), sum(o.totalprice) FROM orders o JOIN customer c ON o.custkey = c.custkey")
            .session(SPILL_ENABLED, "true")
            .session(FORCE_SPILLING_JOIN, "true")
            .operators("HashBuilderOperator", "LookupJoinOperator")
            .runsOnV2("HashBuilderSink", "HashJoinOperator", "GlobalAggregationOperator")
            .build();

    // A broadcast join probing the scan's splits, whose spilled probe rows one more driver would replay. This
    // build fits in memory, so that driver replays nothing.
    private static final QualificationCase SPILLABLE_SCAN_PROBE_JOIN = broadcastDynamicFilterJoin("spillable_scan_probe_join")
            .session(SPILL_ENABLED, "true")
            .unstableParallelism()
            .runsOnV2("TableScanBatchSource", "FilterOperator", "HashBuilderSink", "HashJoinOperator", "ReplayAndOuterSource", "TaskOutputSink")
            .build();

    // An unforced join. The optimizer pushes the partial aggregation below it, so the probe groups the line
    // item scan that waits for the orders build of its task.
    private static final QualificationCase UNFORCED_REPARTITION = statement("repartition", EXCHANGE, "SELECT o.orderstatus, count(*) FROM orders o JOIN lineitem l ON o.orderkey = l.orderkey GROUP BY o.orderstatus")
            .operators("PartitionedOutputOperator", "ExchangeOperator", "LocalExchangeSinkOperator", "LocalExchangeSourceOperator")
            .runsOnV2("TableScanBatchSource", "FilterOperator", "HashBuilderSink", "HashJoinOperator")
            .build();

    // TPC-H Q19: a partitioned join on the part key whose residual predicate keeps only some combinations of
    // brand, container, size, quantity and ship mode, with a dynamic filter from the part build. The memory
    // tables hold probe splits until the dynamic filter completes on the coordinator.
    private static final QualificationCase TPCH_Q19 = statement(
            "tpch_q19",
            JOIN,
            """
            SELECT sum(l.extendedprice * (1 - l.discount)) AS revenue
            FROM memory.default.v2_lineitem l, memory.default.v2_part p
            WHERE (p.partkey = l.partkey AND p.brand = 'Brand#12' AND p.container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
                    AND l.quantity >= 1 AND l.quantity <= 1 + 10 AND p.size BETWEEN 1 AND 5
                    AND l.shipmode IN ('AIR', 'AIR REG') AND l.shipinstruct = 'DELIVER IN PERSON')
                OR (p.partkey = l.partkey AND p.brand = 'Brand#23' AND p.container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
                    AND l.quantity >= 10 AND l.quantity <= 10 + 10 AND p.size BETWEEN 1 AND 10
                    AND l.shipmode IN ('AIR', 'AIR REG') AND l.shipinstruct = 'DELIVER IN PERSON')
                OR (p.partkey = l.partkey AND p.brand = 'Brand#34' AND p.container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
                    AND l.quantity >= 20 AND l.quantity <= 20 + 10 AND p.size BETWEEN 1 AND 15
                    AND l.shipmode IN ('AIR', 'AIR REG') AND l.shipinstruct = 'DELIVER IN PERSON')
            """)
            .setup(
                    "CREATE TABLE IF NOT EXISTS memory.default.v2_lineitem AS SELECT * FROM tpch.tiny.lineitem",
                    "CREATE TABLE IF NOT EXISTS memory.default.v2_part AS SELECT * FROM tpch.tiny.part")
            .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
            .session(TASK_CONCURRENCY, "4")
            .operators("HashBuilderOperator", "LookupJoinOperator")
            .runsOnV2("HashBuilderSink", "HashJoinOperator", "GlobalAggregationOperator")
            .build();

    // TPC-DS Q08 joins on the first characters of two zip codes. Each side here counts the line items of a
    // join by order priority, so no source table size is known and the default distribution partitions the
    // join on the first character. A projection forms the VARCHAR key, so the join has no dynamic filter.
    private static final QualificationCase CHARACTER_KEY_JOIN = statement(
            "character_key_join",
            JOIN,
            """
            SELECT a.priority, a.items, b.items
            FROM (SELECT o.orderpriority priority, count(*) items FROM memory.default.v2_orders o JOIN memory.default.v2_lineitem l ON o.orderkey = l.orderkey
                    WHERE l.shipmode = 'AIR' GROUP BY o.orderpriority) a
            JOIN (SELECT o.orderpriority priority, count(*) items FROM memory.default.v2_orders o JOIN memory.default.v2_lineitem l ON o.orderkey = l.orderkey
                    WHERE l.shipmode = 'MAIL' GROUP BY o.orderpriority) b
            ON substr(a.priority, 1, 1) = substr(b.priority, 1, 1)
            """)
            .setup(
                    "CREATE TABLE IF NOT EXISTS memory.default.v2_orders AS SELECT * FROM tpch.tiny.orders",
                    "CREATE TABLE IF NOT EXISTS memory.default.v2_lineitem AS SELECT * FROM tpch.tiny.lineitem")
            .operators("HashBuilderOperator", "LookupJoinOperator")
            .runsOnV2("HashBuilderSink", "HashJoinOperator")
            .build();

    // TPC-DS Q58 keeps the dates of one week with a filtering IN subquery, which becomes a join on a distinct
    // DATE build. Both sides read a join, so the default distribution partitions it, and the coordinator
    // collects its dynamic filter.
    private static final QualificationCase DATE_KEY_JOIN = dateKeyJoin("date_key_join").build();

    // The same join replicated. Its probe reads the replicated join below it, and the scan waits for both builds.
    private static final QualificationCase BROADCAST_DATE_KEY_JOIN = dateKeyJoin("broadcast_date_key_join")
            .session(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
            .runsOnV2("TableScanBatchSource", "HashBuildFinalizer", "HashBuilderSink", "HashJoinOperator")
            .build();

    // TPC-DS Q04 chains joins of grouped inputs on one customer key. Here three groupings of line items by
    // clerk and priority join on the VARCHAR clerk, with no source table size known. The upper join probes
    // the lower one in the same stage, and both publish their dynamic filters only to the coordinator.
    private static final QualificationCase CHAINED_KEY_JOIN = statement(
            "chained_key_join",
            JOIN,
            """
            SELECT count(*), sum(x.items + y.items + z.items)
            FROM (SELECT o.clerk clerk, o.orderpriority priority, count(*) items FROM memory.default.v2_orders o JOIN memory.default.v2_lineitem l ON o.orderkey = l.orderkey
                    WHERE l.shipmode = 'AIR' GROUP BY o.clerk, o.orderpriority) x
            JOIN (SELECT o.clerk clerk, o.orderpriority priority, count(*) items FROM memory.default.v2_orders o JOIN memory.default.v2_lineitem l ON o.orderkey = l.orderkey
                    WHERE l.shipmode = 'MAIL' GROUP BY o.clerk, o.orderpriority) y
            ON x.clerk = y.clerk
            JOIN (SELECT o.clerk clerk, o.orderpriority priority, count(*) items FROM memory.default.v2_orders o JOIN memory.default.v2_lineitem l ON o.orderkey = l.orderkey
                    WHERE l.shipmode = 'SHIP' GROUP BY o.clerk, o.orderpriority) z
            ON x.clerk = z.clerk
            """)
            .setup(
                    "CREATE TABLE IF NOT EXISTS memory.default.v2_orders AS SELECT * FROM tpch.tiny.orders",
                    "CREATE TABLE IF NOT EXISTS memory.default.v2_lineitem AS SELECT * FROM tpch.tiny.lineitem")
            .operators("DynamicFilterSourceOperator", "HashBuilderOperator", "LookupJoinOperator")
            .runsOnV2("HashBuilderSink", "HashJoinOperator")
            .build();

    // TPC-DS Q31 probes a grouping by county with the join on the county. Here line items grouped by clerk
    // alone keep their final aggregation in the join's stage, and the join's dynamic filter reaches only
    // the coordinator, since that stage scans nothing.
    private static final QualificationCase GROUPED_PROBE_KEY_JOIN = statement(
            "grouped_probe_key_join",
            JOIN,
            """
            SELECT count(*), sum(x.items + y.items)
            FROM (SELECT o.clerk clerk, count(*) items FROM memory.default.v2_orders o JOIN memory.default.v2_lineitem l ON o.orderkey = l.orderkey
                    WHERE l.shipmode = 'AIR' GROUP BY o.clerk) x
            JOIN (SELECT o.clerk clerk, o.orderpriority priority, count(*) items FROM memory.default.v2_orders o JOIN memory.default.v2_lineitem l ON o.orderkey = l.orderkey
                    WHERE l.shipmode = 'MAIL' GROUP BY o.clerk, o.orderpriority) y
            ON x.clerk = y.clerk
            """)
            .setup(
                    "CREATE TABLE IF NOT EXISTS memory.default.v2_orders AS SELECT * FROM tpch.tiny.orders",
                    "CREATE TABLE IF NOT EXISTS memory.default.v2_lineitem AS SELECT * FROM tpch.tiny.lineitem")
            .operators("DynamicFilterSourceOperator", "HashBuilderOperator", "LookupJoinOperator")
            .runsOnV2("HashBuilderSink", "HashJoinOperator")
            .build();

    // TPC-DS Q83 joins counts of returned items grouped on the CHAR(16) item ID, and both groupings stay in the
    // join's stage. Here line items are counted per CHAR(16) clerk, and the build counts only some of the
    // clerks, so a probe that missed its builder's partition would lose a row.
    private static final QualificationCase GROUPED_BUILD_KEY_JOIN = statement(
            "grouped_build_key_join",
            JOIN,
            """
            SELECT x.clerk, x.items, y.items
            FROM (SELECT o.clerk clerk, count(*) items FROM memory.default.v2_char_orders o JOIN memory.default.v2_lineitem l ON o.orderkey = l.orderkey
                    WHERE l.shipmode = 'AIR' GROUP BY o.clerk) x
            JOIN (SELECT o.clerk clerk, count(*) items FROM memory.default.v2_char_orders o JOIN memory.default.v2_lineitem l ON o.orderkey = l.orderkey
                    WHERE l.shipmode = 'MAIL' AND o.clerk < 'Clerk#000000500' GROUP BY o.clerk) y
            ON x.clerk = y.clerk
            """)
            .setup(
                    "CREATE TABLE IF NOT EXISTS memory.default.v2_char_orders AS SELECT orderkey, CAST(clerk AS char(16)) clerk FROM tpch.tiny.orders",
                    "CREATE TABLE IF NOT EXISTS memory.default.v2_lineitem AS SELECT * FROM tpch.tiny.lineitem")
            .operators("DynamicFilterSourceOperator", "HashBuilderOperator", "LookupJoinOperator")
            .runsOnV2("HashBuilderSink", "HashJoinOperator")
            .build();

    // TPC-DS Q95 keeps the web orders in two sets of orders. Each set reads a join partitioned on the order key,
    // so it stays in the join's stage, and the build joins one set with the orders. Here the build keeps only
    // the finished urgent orders with a MAIL line item.
    private static final QualificationCase GROUPED_JOIN_BUILD_JOIN = statement(
            "grouped_join_build_join",
            JOIN,
            """
            SELECT count(*), sum(x.extendedprice)
            FROM memory.default.v2_lineitem x
            JOIN (
                SELECT y.orderkey
                FROM (SELECT DISTINCT l.orderkey FROM memory.default.v2_lineitem l JOIN memory.default.v2_orders o ON l.orderkey = o.orderkey
                        WHERE l.shipmode = 'MAIL' AND o.orderpriority = '1-URGENT') y
                JOIN memory.default.v2_orders z ON y.orderkey = z.orderkey
                WHERE z.orderstatus = 'F') b
            ON x.orderkey = b.orderkey
            """)
            .setup(
                    "CREATE TABLE IF NOT EXISTS memory.default.v2_orders AS SELECT * FROM tpch.tiny.orders",
                    "CREATE TABLE IF NOT EXISTS memory.default.v2_lineitem AS SELECT * FROM tpch.tiny.lineitem")
            .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
            .session(JOIN_REORDERING_STRATEGY, "NONE")
            .session(TASK_CONCURRENCY, "4")
            .operators("DynamicFilterSourceOperator", "HashBuilderOperator", "LookupJoinOperator", "HashAggregationOperator")
            .runsOnV2("HashBuilderSink", "HashJoinOperator", "HashAggregationOperator")
            .build();

    // TPC-DS Q30 and Q81 compare each customer's returns with the average of its CHAR state. Here each order
    // meets the MAIL line item count of its CHAR(16) clerk, and the build counts only some of the clerks.
    private static final QualificationCase GROUPED_BUILD_CHAR_LEFT_JOIN = leftJoin(
            "grouped_build_char_left_join",
            """
            SELECT count(*), count(y.items), sum(y.items)
            FROM memory.default.v2_char_orders o
            LEFT JOIN (SELECT o.clerk clerk, count(*) items FROM memory.default.v2_char_orders o JOIN memory.default.v2_lineitem l ON o.orderkey = l.orderkey
                    WHERE l.shipmode = 'MAIL' AND o.clerk < 'Clerk#000000500' GROUP BY o.clerk) y
            ON o.clerk = y.clerk
            """);

    // A build with no groups pads every probe row
    private static final QualificationCase EMPTY_GROUPED_BUILD_LEFT_JOIN = leftJoin(
            "empty_grouped_build_left_join",
            """
            SELECT count(*), count(a.average), sum(l.extendedprice)
            FROM memory.default.v2_int_lineitem l
            LEFT JOIN (SELECT partkey, avg(quantity) average FROM memory.default.v2_int_lineitem WHERE shipmode = 'NONE' GROUP BY partkey) a
            ON l.partkey = a.partkey
            """);

    // A probe row with a null key pads, and the build's null group matches nothing
    private static final QualificationCase NULL_KEY_GROUPED_BUILD_LEFT_JOIN = leftJoin(
            "null_key_grouped_build_left_join",
            """
            SELECT count(*), count(a.average), sum(l.extendedprice)
            FROM memory.default.v2_nullable_lineitem l
            LEFT JOIN (SELECT partkey, avg(quantity) average FROM memory.default.v2_nullable_lineitem WHERE shipmode = 'AIR' GROUP BY partkey) a
            ON l.partkey = a.partkey
            """);

    private static QualificationCase.Builder broadcastSemiJoin(String name, String sql)
    {
        return statement(name, JOIN, sql)
                .session(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                .session(TASK_CONCURRENCY, "4")
                .operators("SetBuilderOperator", "HashSemiJoinOperator");
    }

    // A broadcast keeps the right side as the build, where AUTOMATIC may swap the sides
    private static QualificationCase.Builder spatialJoin(String name, String sql)
    {
        return statement(name, JOIN, sql)
                .session(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                .operators("SpatialIndexBuilderOperator", "SpatialJoinOperator")
                .runsOnV2("SpatialIndexBuilderSink", "SpatialJoinOperator");
    }

    private static QualificationCase.Builder nullKeyJoin(String name, String sql)
    {
        return statement(name, JOIN, sql)
                .setup(
                        "CREATE TABLE IF NOT EXISTS memory.default.v2_null_key_probe AS SELECT * FROM (VALUES (1, 'a'), (2, 'b'), (3, 'c'), (NULL, 'n1'), (NULL, 'n2')) t(k, v)",
                        "CREATE TABLE IF NOT EXISTS memory.default.v2_null_key_build AS SELECT * FROM (VALUES (1, 10), (1, 11), (4, 40), (NULL, 90), (NULL, 91)) t(k, w)")
                // Small tables with statistics would otherwise replicate their build
                .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                .operators("HashBuilderOperator", "LookupJoinOperator");
    }

    // The first, third, fourth and fifth rows of a table probe all of them on the column of one key type: REAL and
    // DOUBLE NaN, -0.0, 0.0, 1 and NULL; short decimals; long decimals that differ only in their low 64 bits; VARCHAR
    // and UUID values the first and third rows share; and maps equal in another key order, or holding a NULL value.
    // Small tables with statistics would otherwise replicate their build, so the join is partitioned.
    private static QualificationCase typedKeyJoin(String name, JoinType type, String column)
    {
        return typedKeyJoin(name, type, column, "PARTITIONED").build();
    }

    private static QualificationCase.Builder typedKeyJoin(String name, JoinType type, String column, String distribution)
    {
        return statement(name, JOIN, "SELECT p.v, b.v FROM (SELECT * FROM memory.default.v2_typed_keys WHERE v <> 2) p %s JOIN memory.default.v2_typed_keys b ON p.%s = b.%s".formatted(type, column, column))
                .setup("CREATE TABLE IF NOT EXISTS memory.default.v2_typed_keys AS SELECT CAST(f AS real) r, f d, s, n, c, CAST(c AS uuid) u, m, v FROM (VALUES " +
                        "(nan(), DECIMAL '1.50', CAST(DECIMAL '1844674407.3709551617' AS decimal(38, 10)), '6f7a4c0e-0000-4000-8000-000000000001', MAP(ARRAY['a', 'b'], ARRAY[1, 2]), 1), " +
                        "(-0e0, DECIMAL '2.50', DECIMAL '1844674407.3709551618', '6f7a4c0e-0000-4000-8000-000000000002', MAP(ARRAY['b', 'a'], ARRAY[2, 1]), 2), " +
                        "(0e0, DECIMAL '1.50', DECIMAL '-1844674407.3709551617', '6f7a4c0e-0000-4000-8000-000000000001', MAP(ARRAY['a'], ARRAY[CAST(NULL AS integer)]), 3), " +
                        "(1e0, NULL, NULL, NULL, MAP(ARRAY['a'], ARRAY[CAST(NULL AS integer)]), 4), " +
                        "(NULL, NULL, NULL, NULL, NULL, 5)) t(f, s, n, c, m, v)")
                .session(JOIN_DISTRIBUTION_TYPE, distribution)
                .operators(type == RIGHT ? new String[] {"HashBuilderOperator", "LookupJoinOperator", "LookupOuterOperator"} : new String[] {"HashBuilderOperator", "LookupJoinOperator"})
                .runsOnV2(type == RIGHT ? new String[] {"HashBuilderSink", "HashJoinOperator", "LookupOuterSource"} : new String[] {"HashBuilderSink", "HashJoinOperator"});
    }

    private static QualificationCase.Builder nullGroups(String name, String sql)
    {
        return statement(name, AGGREGATION, sql)
                .setup("CREATE TABLE IF NOT EXISTS memory.default.v2_null_groups AS SELECT k, CAST(x AS BIGINT) x FROM (VALUES (1, 7), (1, 7), (2, 7), (NULL, NULL), (1, 8), (2, NULL), (NULL, 9), (3, NULL)) t(k, x)")
                .operators("HashAggregationOperator");
    }

    private static QualificationCase leftJoin(String name, String sql)
    {
        return statement(name, JOIN, sql)
                .setup(
                        "CREATE TABLE IF NOT EXISTS memory.default.v2_int_lineitem AS SELECT CAST(partkey AS integer) partkey, quantity, extendedprice, shipmode FROM tpch.tiny.lineitem",
                        "CREATE TABLE IF NOT EXISTS memory.default.v2_nullable_lineitem AS " +
                                "SELECT CAST(nullif(partkey % 50, 0) AS integer) partkey, quantity, extendedprice, shipmode FROM tpch.tiny.lineitem",
                        "CREATE TABLE IF NOT EXISTS memory.default.v2_char_orders AS SELECT orderkey, CAST(clerk AS char(16)) clerk FROM tpch.tiny.orders",
                        "CREATE TABLE IF NOT EXISTS memory.default.v2_lineitem AS SELECT * FROM tpch.tiny.lineitem")
                .operators("HashBuilderOperator", "LookupJoinOperator")
                .runsOnV2("HashBuilderSink", "HashJoinOperator")
                .build();
    }

    // The connector output target: the join of orders and customer writes its rows into TPC-H's order
    // buckets, where the outer lineitem scan already lies, so the outer join moves only the inner join's rows
    private static final QualificationCase CONNECTOR_OUTPUT = statement(
            "connector_output",
            EXCHANGE,
            """
            SELECT oc.mktsegment, count(*), sum(l.quantity)
            FROM tpch_four_splits.tiny.lineitem l
            JOIN (SELECT o.orderkey, c.mktsegment FROM tpch_four_splits.tiny.orders o JOIN tpch_four_splits.tiny.customer c ON o.custkey = c.custkey) oc ON l.orderkey = oc.orderkey
            GROUP BY oc.mktsegment
            """)
            .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
            .session(JOIN_REORDERING_STRATEGY, "NONE")
            .session(TASK_CONCURRENCY, "4")
            .operators("PartitionedOutputOperator", "HashBuilderOperator", "LookupJoinOperator")
            .runsOnV2("RemoteExchangeSource", "HashBuilderSink", "HashJoinOperator", "PartitionedOutputSink")
            .build();

    // A cross join replicates its build: the build scan sends every row to each join task
    // through a broadcast output, and the probe scan's split drivers cross with it.
    private static final QualificationCase CROSS_JOIN = statement("cross_join", JOIN, "SELECT count(*), sum(n.nationkey * r.regionkey) FROM nation n CROSS JOIN region r")
            .operators("NestedLoopBuildOperator", "NestedLoopJoinOperator")
            .runsOnV2("NestedLoopBuildSink", "NestedLoopJoinOperator")
            .build();

    // A cross join of two global aggregates in the single output fragment. Each final aggregation
    // gathers the partial states of its scan stage, the first spreads its one row round robin over
    // parallel probe drivers, and the second builds the join. The second scan keeps no rows, so its
    // sum is null.
    private static final QualificationCase GLOBAL_CROSS_JOIN = statement(
            "global_cross_join",
            JOIN,
            """
            SELECT *
            FROM (SELECT sum(CAST(nationkey AS DECIMAL(7, 2))) FROM nation WHERE nationkey <= 5)
            CROSS JOIN (SELECT sum(CAST(regionkey AS DECIMAL(7, 2))) FROM nation WHERE comment LIKE '%absent12345%')
            """)
            .session(JOIN_REORDERING_STRATEGY, "NONE")
            .session(TASK_CONCURRENCY, "4")
            .operators("AggregationOperator", "NestedLoopBuildOperator", "NestedLoopJoinOperator")
            .runsOnV2("GlobalAggregationOperator", "NestedLoopBuildSink", "NestedLoopJoinOperator", "TaskOutputSink")
            .build();

    // A distributed sort: each sorting task sorts its share in parallel drivers and merges their sorted
    // streams, and the output task merges the sorted streams of every sorting task. It reads the whole
    // table so the scan sends enough pages to reach several sorting tasks.
    private static final QualificationCase ORDER_BY = statement("order_by", ORDERING, "SELECT orderkey, totalprice FROM orders ORDER BY totalprice DESC, orderkey")
            .ordered()
            .operators("OrderByOperator", "LocalMergeSourceOperator", "MergeOperator")
            .runsOnV2("OrderByOperator", "LocalExchangeSink", "LocalMergeSource", "RemoteMergeSource", "TaskOutputSink")
            .build();

    // A distributed sort spreads the scan round robin over the sorting tasks through an arbitrary output.
    // V2 sorts where the sort may spill, and merges the sorted streams.
    private static final QualificationCase SPILLED_ORDER_BY = statement("spilled_order_by", ORDERING, "SELECT orderkey, totalprice FROM orders ORDER BY totalprice, orderkey")
            .ordered()
            .session(SPILL_ENABLED, "true")
            .operators("OrderByOperator")
            .runsOnV2("OrderByOperator", "LocalExchangeSink", "LocalMergeSource", "RemoteMergeSource", "TaskOutputSink")
            .build();

    // OFFSET numbers the rows of a single ordered stream: the output task keeps the top rows the scan
    // tasks kept, numbers them in one driver and skips the offset
    private static final QualificationCase ORDERED_OFFSET = statement(
            "ordered_offset",
            ORDERING,
            """
            SELECT linenumber, orderkey, comment
            FROM lineitem
            ORDER BY comment, orderkey, linenumber
            OFFSET 50000 LIMIT 137
            """)
            .session(TASK_CONCURRENCY, "4")
            .ordered()
            .operators("TopNOperator", "RowNumberOperator")
            .runsOnV2("TableScanBatchSource", "TopNOperator", "RowNumberOperator", "FilterOperator", "ProjectOperator", "TaskOutputSink")
            .build();

    // Partitioned unordered row_number bounded by a filter. Which orders get the numbers is
    // arbitrary, so the result shows only the numbers each customer gets.
    private static final QualificationCase BOUNDED_ROW_NUMBER = statement(
            "bounded_row_number",
            WINDOW,
            "SELECT custkey, rn FROM (SELECT custkey, row_number() OVER (PARTITION BY custkey) rn FROM orders) WHERE rn <= 2")
            .operators("RowNumberOperator")
            .runsOnV2("TableScanBatchSource", "RowNumberOperator")
            .build();

    // A rank, a running sum and a running average over each customer's orders, where every order status
    // ties its orders as peers
    private static final QualificationCase PARTITIONED_WINDOW = statement(
            "partitioned_window",
            WINDOW,
            "SELECT orderkey, rank() OVER w, sum(orderkey) OVER w, avg(orderkey) OVER w FROM orders WINDOW w AS (PARTITION BY custkey ORDER BY orderstatus)")
            .session(TASK_CONCURRENCY, "4")
            .operators("WindowOperator")
            .runsOnV2("TableScanBatchSource", "WindowOperator")
            .build();

    // Writes whose writers neither scale nor close idle writers on a timer. Each writer task writes what it reads
    // from the scan in two drivers, and the coordinator gathers their fragments into one finisher.
    private static final QualificationCase UNSCALED_CREATE_TABLE_AS = unscaledCreateTableAs();

    private static final QualificationCase UNSCALED_INSERT = unscaledInsert();

    // The same insert under the default periodic close of idle writers, which a blocked V2 writer wakes up for
    private static final QualificationCase PERIODIC_IDLE_INSERT = periodicIdleInsert();

    // The rows of an Iceberg target beside what each of its snapshots added and holds. File counts show how many writers wrote.
    private static final String ICEBERG_EFFECT =
            """
            SELECT t.*, s.operation, element_at(s.summary, 'added-records'), element_at(s.summary, 'total-records'),
                element_at(s.summary, 'added-data-files'), element_at(s.summary, 'total-data-files')
            FROM ${target} t CROSS JOIN iceberg.default."${table}$snapshots" s
            """;

    // Updates, deletes and inserts a row of a (key, status) table holding keys 1 to 3
    private static final String ICEBERG_MERGE =
            """
            MERGE INTO ${target} t USING (VALUES (1, 'U'), (2, 'D'), (4, 'I')) s(key, status) ON t.key = s.key
            WHEN MATCHED AND s.status = 'D' THEN DELETE
            WHEN MATCHED THEN UPDATE SET status = s.status
            WHEN NOT MATCHED THEN INSERT VALUES (s.key, s.status)
            """;

    // A merge into a table without a write layout. A merge does not scale its writers, so each writer task reads
    // the remote exchange in the two writers the test servers start.
    private static final QualificationCase UNSCALED_MERGE = statement("merge", WRITE_AND_SPECIALIZED, "MERGE INTO ${target} t USING nation s ON t.key = s.nationkey WHEN NOT MATCHED THEN INSERT VALUES (s.nationkey)")
            .writes("blackhole.default")
            .setup("CREATE TABLE ${target} (key bigint)")
            .operators("MergeProcessorOperator", "MergeWriterOperator", "TableFinishOperator")
            .unstableParallelism()
            .build();

    // OPTIMIZE does not scale its writers either. Its rewritten table is compared without the file counts of its
    // snapshots and result: TestingTrinoServer starts each writer task with two writers, and on stock too each
    // writer that happens to read rows writes its own file, so the rewrite adds one or two files.
    private static final QualificationCase UNSCALED_ICEBERG_OPTIMIZE = statement("unscaled_iceberg_optimize", WRITE_AND_SPECIALIZED, "ALTER TABLE ${target} EXECUTE optimize")
            .writes("iceberg.default")
            .setup("CREATE TABLE ${target} AS SELECT * FROM (VALUES (1, 'F')) t(key, status)", "INSERT INTO ${target} VALUES (2, 'O')", "INSERT INTO ${target} VALUES (3, 'F')")
            .effect(
                    """
                    SELECT t.*, s.operation, element_at(s.summary, 'added-records'), element_at(s.summary, 'total-records')
                    FROM ${target} t CROSS JOIN iceberg.default."${table}$snapshots" s
                    """)
            .drawnFrom("VALUES ('rewritten_data_files_count', BIGINT '3'), ('removed_delete_files_count', BIGINT '0'), ('added_data_files_count', BIGINT '1'), ('added_data_files_count', BIGINT '2')")
            .operators("TableWriterOperator", "TableFinishOperator")
            .runsOnV2("TableWriterOperator", "TableFinishOperator")
            .build();

    // Updates, deletes and inserts rows of a (key, status) table from the table beside it
    private static final String ICEBERG_SOURCE_MERGE =
            """
            MERGE INTO ${target} t USING ${target}_source s ON t.key = s.key
            WHEN MATCHED AND s.status = 'D' THEN DELETE
            WHEN MATCHED THEN UPDATE SET status = s.status
            WHEN NOT MATCHED THEN INSERT VALUES (s.key, s.status)
            """;

    // A MERGE into an Iceberg table bucketed on its BIGINT key, from a table bucketed the same way, so both scans
    // share the join's stage. The target rows sit in one bucket, and the tasks of the other buckets insert the
    // source rows nothing matches with no target split to probe.
    private static final QualificationCase COLOCATED_MERGE = oneWriterIcebergWrite("iceberg_bucketed_merge", ICEBERG_SOURCE_MERGE)
            .setup(
                    // Keys 1, 2 and 10 fall in bucket 0, and keys 3, 4 and 6 in buckets 3, 2 and 1
                    "CREATE TABLE ${target} WITH (partitioning = ARRAY['bucket(key, 4)']) AS SELECT * FROM (VALUES (BIGINT '1', 'F'), (2, 'O'), (10, 'F')) t(key, status)",
                    "CREATE TABLE ${target}_source WITH (partitioning = ARRAY['bucket(key, 4)']) AS SELECT * FROM (VALUES (BIGINT '1', 'U'), (2, 'D'), (3, 'I'), (4, 'I'), (6, 'I')) t(key, status)")
            .teardown("DROP TABLE ${target}_source")
            .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
            .operators("MergeProcessorOperator", "MergeWriterOperator", "TableFinishOperator")
            .runsOnV2("TableScanBatchSource", "FilterOperator", "HashJoinOperator", "LookupOuterSource", "MergeProcessorOperator", "MergeWriterOperator", "TableFinishOperator")
            .build();

    // A MERGE into an Iceberg table bucketed on its VARCHAR key, from a table that is not bucketed. Each task
    // builds from the source rows repartitioned to its buckets.
    private static final QualificationCase REPARTITIONED_SOURCE_MERGE = oneWriterIcebergWrite("iceberg_bucketed_varchar_merge", ICEBERG_SOURCE_MERGE)
            .setup(
                    "CREATE TABLE ${target} WITH (partitioning = ARRAY['bucket(key, 4)']) AS SELECT * FROM (VALUES ('one', 'F'), ('two', 'O'), ('three', 'F')) t(key, status)",
                    "CREATE TABLE ${target}_source AS SELECT * FROM (VALUES ('one', 'U'), ('two', 'D'), ('four', 'I'), ('five', 'I')) t(key, status)")
            .teardown("DROP TABLE ${target}_source")
            .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
            .operators("MergeProcessorOperator", "MergeWriterOperator", "TableFinishOperator")
            .runsOnV2("HashJoinOperator", "LookupOuterSource", "MergeProcessorOperator", "MergeWriterOperator", "TableFinishOperator")
            .build();

    private static final List<QualificationCase> ROUTE_CASES = ImmutableList.of(
            SINGLE_TASK_TOP_N,
            ENFORCE_SINGLE_ROW,
            ENFORCE_SINGLE_ROW_EMPTY,
            ENFORCE_SINGLE_ROW_ERROR,
            GROUP_ID,
            GROUP_ID_EXPANSION,
            GROUPED_AGGREGATION,
            GLOBAL_OVER_GROUPED,
            GLOBAL_OVER_GROUPED_ERROR,
            STREAMING_AGGREGATION,
            REPARTITIONED_JOIN,
            DYNAMIC_FILTER_JOIN,
            DYNAMIC_FILTER_JOIN_WITHOUT_ROW_FILTERING,
            TASK_RETRY_DYNAMIC_FILTER_JOIN,
            BROADCAST_DYNAMIC_FILTER_JOIN,
            BROADCAST_DYNAMIC_FILTER_JOIN_WITHOUT_ROW_FILTERING,
            BROADCAST_DYNAMIC_FILTER_SEMI_JOIN,
            DYNAMIC_FILTER_SEMI_JOIN,
            NESTED_DYNAMIC_FILTER_SEMI_JOIN,
            COLOCATED_JOIN,
            COLOCATED_PROJECTED_PROBE_JOIN,
            COLOCATED_RANGE_FILTER_JOIN,
            COLOCATED_MULTI_KEY_JOIN,
            COLOCATED_GROUPED_BUILD_JOIN,
            COLOCATED_UNION_PROBE_JOIN,
            COLOCATED_LARGE_BUILD_JOIN,
            COLOCATED_MERGE,
            REPARTITIONED_SOURCE_MERGE,
            SPILLED_JOIN,
            SPILLABLE_SCAN_PROBE_JOIN,
            UNFORCED_REPARTITION,
            TPCH_Q19,
            CHARACTER_KEY_JOIN,
            DATE_KEY_JOIN,
            BROADCAST_DATE_KEY_JOIN,
            CHAINED_KEY_JOIN,
            GROUPED_PROBE_KEY_JOIN,
            GROUPED_BUILD_KEY_JOIN,
            GROUPED_JOIN_BUILD_JOIN,
            GROUPED_BUILD_CHAR_LEFT_JOIN,
            EMPTY_GROUPED_BUILD_LEFT_JOIN,
            NULL_KEY_GROUPED_BUILD_LEFT_JOIN,
            CONNECTOR_OUTPUT,
            CROSS_JOIN,
            GLOBAL_CROSS_JOIN,
            ORDER_BY,
            SPILLED_ORDER_BY,
            ORDERED_OFFSET,
            BOUNDED_ROW_NUMBER,
            PARTITIONED_WINDOW,
            UNSCALED_CREATE_TABLE_AS,
            UNSCALED_INSERT,
            PERIODIC_IDLE_INSERT,
            UNSCALED_MERGE,
            UNSCALED_ICEBERG_OPTIMIZE);

    private static final Pattern DECLINE = Pattern.compile("Unsupported (.+) at (\\S+)");

    /**
     * Operators no witness in this class reaches yet, each with the reason.
     */
    private static final Set<String> UNREACHED = ImmutableSet.of(
            // A wrapper that reports under the operator it validates
            "OutputValidatingSourceOperator",
            // Index loading paths that the index join witness does not take
            "PageSourceOperator",
            "FinishedOperator");

    private Path spillDirectory;
    private EngineParity parity;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        spillDirectory = Files.createTempDirectory("v2-parity-spill");
        closeAfterClass(() -> deleteRecursively(spillDirectory, ALLOW_INSECURE));
        Path exchangeDirectory = Files.createTempDirectory("v2-parity-exchange");
        closeAfterClass(() -> deleteRecursively(exchangeDirectory, ALLOW_INSECURE));
        // V2 is on for the cluster; statements outside a parity arm stay on stock
        Session session = testSessionBuilder()
                .setCatalog("tpch")
                .setSchema(TINY_SCHEMA_NAME)
                .setSystemProperty(V2_EXECUTION_ENABLED, "false")
                .build();
        DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(session)
                .setWorkerCount(2)
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                // Cleanup checks read every task's final state, which the default purges after 10 seconds
                .addExtraProperty("task.info.max-age", "1m")
                .addExtraProperty("spiller-spill-path", spillDirectory.toString())
                .addExtraProperty("spiller-max-used-space-threshold", "1.0")
                // Spill whenever a session enables it
                .addExtraProperty("memory-revoking-threshold", "0.0")
                .addExtraProperty("memory-revoking-target", "0.0")
                .build();
        try {
            queryRunner.installPlugin(new TpchPlugin());
            // 32 splits on each node, so scan driver counts do not follow the machine's core count
            queryRunner.createCatalog("tpch", "tpch", ImmutableMap.of("tpch.splits-per-node", "32"));
            // Unpartitioned tables, so a join must repartition both sides rather than reuse the connector's layout
            queryRunner.createCatalog("tpch_unpartitioned", "tpch", ImmutableMap.of("tpch.partitioning-enabled", "false"));
            // Four order buckets on each node, so a fragment writing them has few drivers to compare
            queryRunner.createCatalog("tpch_four_splits", "tpch", ImmutableMap.of("tpch.splits-per-node", "4"));
            queryRunner.installPlugin(new IndexedTpchPlugin(INDEX_SPEC));
            queryRunner.createCatalog("tpch_indexed", "tpch_indexed");
            queryRunner.installPlugin(new MemoryPlugin());
            queryRunner.createCatalog("memory", "memory");
            queryRunner.installPlugin(new BlackHolePlugin());
            queryRunner.createCatalog("blackhole", "blackhole");
            queryRunner.installPlugin(new GeoPlugin());
            createIcebergCatalog(queryRunner);
            queryRunner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                    .withTableFunctions(ImmutableSet.of(
                            new IdentityFunction(),
                            new IdentityPassThroughFunction(),
                            new PassThroughInputFunction(),
                            new TestInputFunction()))
                    .withFunctionProvider(Optional.of(new FunctionProvider()
                    {
                        @Override
                        public TableFunctionProcessorProvider getTableFunctionProcessorProvider(ConnectorTableFunctionHandle functionHandle)
                        {
                            if (functionHandle instanceof TestingTableFunctionHandle handle) {
                                return switch (handle.name().functionName()) {
                                    case "identity_function" -> new IdentityFunctionProcessorProvider();
                                    case "identity_pass_through_function" -> new IdentityPassThroughFunctionProcessorProvider();
                                    case "pass_through" -> new PassThroughInputProcessorProvider();
                                    case "test_input" -> new TestInputProcessorProvider();
                                    default -> throw new IllegalArgumentException("Unexpected table function: " + handle.name());
                                };
                            }
                            throw new IllegalArgumentException("Unexpected table function handle: " + functionHandle);
                        }
                    }))
                    .withGetColumns(table -> switch (table.getTableName()) {
                        case "v2_mask_sales" -> List.of(
                                new ColumnMetadata("id", BIGINT),
                                new ColumnMetadata("item", BIGINT),
                                new ColumnMetadata("label", VARCHAR),
                                new ColumnMetadata("take_avg", BOOLEAN));
                        case "v2_mask_items" -> List.of(
                                new ColumnMetadata("rejected_id", BIGINT),
                                new ColumnMetadata("item", BIGINT),
                                new ColumnMetadata("description", VARCHAR),
                                new ColumnMetadata("take_sum", BOOLEAN));
                        default -> throw new AssertionError(table);
                    })
                    .withGetTableStatistics(table -> switch (table.getTableName()) {
                        case "v2_mask_sales" -> TableStatistics.builder().setRowCount(Estimate.of(28)).build();
                        case "v2_mask_items" -> TableStatistics.builder().setRowCount(Estimate.of(4)).build();
                        default -> TableStatistics.empty();
                    })
                    .withSplitSources(table -> table.getTableName().equals("v2_mask_sales")
                            ? Optional.of(new FixedSplitSource(nCopies(4, MOCK_CONNECTOR_SPLIT)))
                            : Optional.empty())
                    .withData(table -> switch (table.getTableName()) {
                        case "v2_mask_sales" -> List.of(
                                List.of(10L, 7L, "alpha", false),
                                List.of(11L, 7L, "filtered", false),
                                List.of(12L, 7L, "beta", true),
                                List.of(14L, -1L, "null key", false),
                                List.of(16L, (1L << 32) + 7, "missing", false),
                                List.of(18L, 8L, "gamma", false),
                                List.of(20L, 9L, "also missing", false));
                        case "v2_mask_items" -> List.of(
                                List.of(10L, 7L, "one", true),
                                List.of(0L, 7L, "two", false),
                                List.of(0L, -1L, "null key", false),
                                List.of(0L, 8L, "three", false));
                        default -> throw new AssertionError(table);
                    })
                    .build()));
            queryRunner.createCatalog("mock", "mock");
            queryRunner.installPlugin(new FileSystemExchangePlugin());
            queryRunner.loadExchangeManager("filesystem", ImmutableMap.of("exchange.base-directories", exchangeDirectory.toString()));
            return queryRunner;
        }
        catch (Exception e) {
            throw closeAllSuppress(e, queryRunner);
        }
    }

    @BeforeAll
    public void createParity()
    {
        parity = new EngineParity(getDistributedQueryRunner(), getSession(), Optional.of(spillDirectory));
    }

    @ParameterizedTest
    @MethodSource("cases")
    public void testParity(QualificationCase testCase)
    {
        parity.assertParity(testCase);
    }

    public static List<QualificationCase> cases()
    {
        return ImmutableList.of(
                // Scan and projection
                statement("values", SCAN_AND_PROJECTION, "VALUES (1, 'a'), (2, 'b'), (3, NULL)")
                        .operators("ValuesOperator", "TaskOutputOperator")
                        .runsOnV2("ValuesSource", "TaskOutputSink")
                        .build(),
                statement("bare_scan", SCAN_AND_PROJECTION, "SELECT * FROM nation")
                        .operators("TableScanOperator", "TaskOutputOperator")
                        .runsOnV2("TableScanBatchSource", "TaskOutputSink")
                        .build(),
                statement("scan_filter_project", SCAN_AND_PROJECTION, "SELECT orderkey, totalprice * 2 FROM orders WHERE orderstatus = 'F'")
                        .operators("ScanFilterAndProjectOperator")
                        .runsOnV2("TableScanBatchSource", "ProjectOperator", "TaskOutputSink")
                        .build(),
                statement("project_above_aggregation", SCAN_AND_PROJECTION, "SELECT orderstatus, count(*) * 2 FROM orders GROUP BY orderstatus")
                        .operators("FilterAndProjectOperator")
                        .runsOnV2("HashAggregationOperator", "ProjectOperator")
                        .build(),
                // A SYSTEM sample reads a random share of the splits, so only a bound on its rows compares
                statement("system_sample", SCAN_AND_PROJECTION, "SELECT count(*) <= 15000 FROM orders TABLESAMPLE SYSTEM (50)")
                        .operators("TableScanOperator", "AggregationOperator")
                        .runsOnV2("TableScanBatchSource", "GlobalAggregationOperator")
                        .unstableParallelism()
                        .build(),
                statement("validated_scan", SCAN_AND_PROJECTION, "SELECT custkey, name FROM customer WHERE acctbal > 0")
                        .session(SOURCE_PAGES_VALIDATION_ENABLED, "true")
                        .build(),
                statement("division_by_zero", SCAN_AND_PROJECTION, "SELECT orderkey / (orderkey - orderkey) FROM orders")
                        .fails(DIVISION_BY_ZERO)
                        .runsOnV2("TableScanBatchSource", "ProjectOperator")
                        .build(),

                // Simple transformations
                statement("limit", SIMPLE, "SELECT orderkey, orderstatus FROM orders LIMIT 5")
                        .drawnFrom("SELECT orderkey, orderstatus FROM orders")
                        .operators("LimitOperator")
                        .runsOnV2("TableScanBatchSource", "LimitOperator", "TaskOutputSink")
                        .stopsEarly()
                        .build(),
                statement("assign_unique_id", SIMPLE, "SELECT name, (SELECT count(*) FROM region r WHERE r.regionkey > n.regionkey) FROM nation n")
                        .operators("AssignUniqueIdOperator")
                        .build(),
                statement("unnest", SIMPLE, "SELECT n.name, x FROM nation n CROSS JOIN UNNEST(ARRAY[n.nationkey, n.regionkey]) WITH ORDINALITY t(x, o)")
                        .operators("UnnestOperator")
                        .runsOnV2("UnnestOperator")
                        .build(),
                // The ordinality numbers the elements of each array
                statement("unnest_ordinality", SIMPLE, "SELECT n.name, x, o FROM nation n CROSS JOIN UNNEST(ARRAY[n.nationkey, n.regionkey]) WITH ORDINALITY t(x, o)")
                        .operators("UnnestOperator")
                        .runsOnV2("TableScanBatchSource", "ProjectOperator", "UnnestOperator")
                        .build(),
                statement(
                        "unnest_multiple_arrays",
                        SIMPLE,
                        "SELECT n.name, x, y, o FROM nation n CROSS JOIN UNNEST(ARRAY[n.nationkey, n.regionkey], CASE WHEN n.nationkey % 3 = 0 THEN ARRAY['only'] ELSE ARRAY['a', 'b', 'c'] END) WITH ORDINALITY t(x, y, o)")
                        .operators("UnnestOperator")
                        .runsOnV2("TableScanBatchSource", "ProjectOperator", "UnnestOperator")
                        .build(),
                statement(
                        "unnest_map",
                        SIMPLE,
                        "SELECT n.name, k, v, o FROM nation n CROSS JOIN UNNEST(CASE WHEN n.nationkey % 5 = 0 THEN CAST(NULL AS MAP(VARCHAR, BIGINT)) WHEN n.nationkey % 5 = 1 THEN MAP() ELSE MAP(ARRAY['n', 'r'], ARRAY[n.nationkey, n.regionkey]) END) WITH ORDINALITY t(k, v, o)")
                        .operators("UnnestOperator")
                        .runsOnV2("TableScanBatchSource", "ProjectOperator", "UnnestOperator")
                        .build(),
                statement(
                        "unnest_array_of_rows",
                        SIMPLE,
                        "SELECT n.name, a, b, o FROM nation n CROSS JOIN UNNEST(ARRAY[ROW(n.nationkey, CAST(n.name AS varchar)), CAST(NULL AS ROW(bigint, varchar)), ROW(n.regionkey, 'r')]) WITH ORDINALITY t(a, b, o)")
                        .operators("UnnestOperator")
                        .runsOnV2("TableScanBatchSource", "ProjectOperator", "UnnestOperator")
                        .build(),
                statement(
                        "unnest_nested_array",
                        SIMPLE,
                        "SELECT n.name, sub, o FROM nation n CROSS JOIN UNNEST(ARRAY[ARRAY[n.nationkey, n.regionkey], ARRAY[], CAST(NULL AS ARRAY(BIGINT))]) WITH ORDINALITY t(sub, o)")
                        .operators("UnnestOperator")
                        .runsOnV2("TableScanBatchSource", "ProjectOperator", "UnnestOperator")
                        .build(),
                statement(
                        "unnest_left_outer_ordinality",
                        SIMPLE,
                        "SELECT n.name, x, o FROM nation n LEFT JOIN UNNEST(CASE WHEN n.nationkey % 3 = 0 THEN ARRAY[] WHEN n.nationkey % 3 = 1 THEN CAST(NULL AS ARRAY(BIGINT)) ELSE ARRAY[n.nationkey, n.regionkey] END) WITH ORDINALITY t(x, o) ON true")
                        .operators("UnnestOperator")
                        .runsOnV2("TableScanBatchSource", "ProjectOperator", "UnnestOperator")
                        .build(),
                statement(
                        "unnest_full_outer",
                        SIMPLE,
                        "SELECT n.name, x, o FROM (SELECT name FROM nation WHERE nationkey < 5) n FULL OUTER JOIN UNNEST(CAST(ARRAY[] AS ARRAY(BIGINT))) WITH ORDINALITY t(x, o) ON true")
                        .operators("UnnestOperator")
                        .runsOnV2("UnnestOperator")
                        .build(),
                // The ordered listagg of each array groups by its unique id, above a local exchange hashing the array
                statement(
                        "unnest_unique_id_listagg",
                        SIMPLE,
                        """
                        WITH t(a, expected) AS (SELECT ARRAY[1, 2, 3], '[1,2,3]' UNION ALL SELECT NULL, '[]')
                        SELECT a, (SELECT listagg(CAST(e AS varchar), ',') WITHIN GROUP (ORDER BY e) FROM UNNEST(a) u(e)), expected FROM t
                        """)
                        .session(TASK_CONCURRENCY, "4")
                        .operators("AssignUniqueIdOperator", "UnnestOperator")
                        .runsOnV2("AssignUniqueIdOperator", "UnnestOperator")
                        .build(),

                // Aggregation
                // A count, a DOUBLE sum and a DATE minimum
                statement("global_aggregation", AGGREGATION, "SELECT count(*), sum(totalprice), min(orderdate) FROM orders")
                        .operators("AggregationOperator")
                        .runsOnV2("GlobalAggregationOperator")
                        .build(),
                // A grouped sum of a DOUBLE
                statement("hash_aggregation", AGGREGATION, "SELECT custkey, count(*), sum(totalprice) FROM orders GROUP BY custkey")
                        .operators("HashAggregationOperator")
                        .runsOnV2("HashAggregationOperator")
                        .build(),
                // and of an explicit DECIMAL
                statement("grouped_decimal", AGGREGATION, "SELECT orderstatus, count(*), sum(CAST(totalprice AS DECIMAL(18, 2))) FROM orders GROUP BY orderstatus")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("HashAggregationOperator")
                        .runsOnV2("TableScanBatchSource", "ProjectOperator", "HashAggregationOperator")
                        .build(),
                // The functions of the first global aggregation pilot
                statement("global_aggregation_pilot", AGGREGATION, "SELECT count(*), sum(totalprice), sum(CAST(totalprice AS DECIMAL(18, 2))), avg(orderkey) FROM orders")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("AggregationOperator")
                        .runsOnV2("GlobalAggregationOperator")
                        .build(),
                // Q04 streams one lineitem key per order before probing the colocated orders build.
                statement(
                        "streaming_distinct_probe",
                        AGGREGATION,
                        """
                        SELECT o.orderpriority, count(*)
                        FROM tpch_four_splits.tiny.orders o
                        WHERE o.orderdate >= DATE '1993-07-01'
                          AND o.orderdate < DATE '1993-10-01'
                          AND EXISTS (
                              SELECT *
                              FROM tpch_four_splits.tiny.lineitem l
                              WHERE l.orderkey = o.orderkey AND l.commitdate < l.receiptdate)
                        GROUP BY o.orderpriority
                        ORDER BY o.orderpriority
                        """)
                        .session(TASK_CONCURRENCY, "4")
                        .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                        .ordered()
                        .operators("StreamingAggregationOperator", "LookupJoinOperator")
                        .runsOnV2("StreamingDistinctOperator", "HashJoinOperator")
                        .build(),
                // Correlated EXISTS assigns a unique id per probe row and deduplicates join matches via streaming aggregation.
                statement(
                        "streaming_unique_id_exists",
                        AGGREGATION,
                        """
                        SELECT DISTINCT c1.name
                        FROM customer c1
                        WHERE c1.custkey <= 50
                          AND (
                              SELECT count(*)
                              FROM customer c2
                              WHERE (c2.mktsegment = c1.mktsegment AND c2.nationkey = 1)
                                 OR (c2.mktsegment = c1.mktsegment AND c2.nationkey = 2)
                          ) > 0
                        ORDER BY c1.name
                        """)
                        .ordered()
                        .operators("AssignUniqueIdOperator", "StreamingAggregationOperator", "LookupJoinOperator")
                        .runsOnV2("AssignUniqueIdOperator", "StreamingAggregationOperator", "HashJoinOperator")
                        .build(),
                statement("mark_distinct", AGGREGATION, "SELECT count(DISTINCT orderstatus), count(DISTINCT orderpriority), count(*) FROM orders")
                        .session(DISTINCT_AGGREGATIONS_STRATEGY, "mark_distinct")
                        .operators("MarkDistinctOperator")
                        .runsOnV2("TableScanBatchSource", "MarkDistinctOperator", "GlobalAggregationOperator")
                        .build(),
                // Grouping sets that all hold custkey keep the local exchange hashing it below the distinct counts
                statement(
                        "group_id_distinct_over_union",
                        AGGREGATION,
                        """
                        SELECT custkey, count(DISTINCT orderkey), count(DISTINCT orderstatus)
                        FROM (SELECT orderkey, orderstatus, custkey FROM orders WHERE orderstatus = 'O' UNION ALL SELECT orderkey, orderstatus, custkey FROM orders WHERE orderstatus = 'F')
                        GROUP BY custkey
                        """)
                        .session(TASK_CONCURRENCY, "4")
                        .operators("GroupIdOperator", "HashAggregationOperator")
                        .runsOnV2("GroupIdOperator", "HashAggregationOperator")
                        .build(),
                statement("distinct_limit", AGGREGATION, "SELECT count(*) FROM (SELECT DISTINCT orderstatus FROM orders LIMIT 2)")
                        .operators("DistinctLimitOperator")
                        .runsOnV2("TableScanBatchSource", "DistinctLimitOperator", "GlobalAggregationOperator")
                        .stopsEarly()
                        .build(),
                statement(
                        "mark_distinct_grouped_bigint",
                        AGGREGATION,
                        "SELECT orderstatus, count(*), sum(DISTINCT orderkey), avg(DISTINCT custkey) FROM orders GROUP BY orderstatus")
                        .session(DISTINCT_AGGREGATIONS_STRATEGY, "mark_distinct")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("MarkDistinctOperator", "HashAggregationOperator")
                        .runsOnV2("TableScanBatchSource", "MarkDistinctOperator", "HashAggregationOperator")
                        .build(),
                statement(
                        "mark_distinct_global_bigint",
                        AGGREGATION,
                        "SELECT count(*), sum(DISTINCT orderkey), avg(DISTINCT custkey) FROM orders")
                        .session(DISTINCT_AGGREGATIONS_STRATEGY, "mark_distinct")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("MarkDistinctOperator", "AggregationOperator")
                        .runsOnV2("TableScanBatchSource", "MarkDistinctOperator", "GlobalAggregationOperator")
                        .build(),
                statement(
                        "mark_distinct_grouped_nulls",
                        AGGREGATION,
                        """
                        SELECT k, count(*), sum(DISTINCT x), avg(DISTINCT y)
                        FROM (VALUES
                            ('a', BIGINT '1', BIGINT '10'),
                            ('a', BIGINT '1', BIGINT '10'),
                            ('a', CAST(NULL AS BIGINT), BIGINT '20'),
                            (CAST(NULL AS VARCHAR), BIGINT '2', CAST(NULL AS BIGINT)),
                            (CAST(NULL AS VARCHAR), BIGINT '2', BIGINT '20')) t(k, x, y)
                        GROUP BY k
                        """)
                        .session(DISTINCT_AGGREGATIONS_STRATEGY, "mark_distinct")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("MarkDistinctOperator", "HashAggregationOperator")
                        .runsOnV2("ValuesSource", "MarkDistinctOperator", "HashAggregationOperator")
                        .build(),
                statement(
                        "distinct_limit_multi_column_nulls",
                        AGGREGATION,
                        "SELECT count(*) FROM (SELECT DISTINCT orderstatus, nullif(custkey % 5, 0) FROM orders LIMIT 4)")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("DistinctLimitOperator")
                        .runsOnV2("TableScanBatchSource", "DistinctLimitOperator", "GlobalAggregationOperator")
                        .stopsEarly()
                        .build(),
                statement(
                        "distinct_limit_bigint",
                        AGGREGATION,
                        "SELECT count(*) FROM (SELECT DISTINCT orderkey % 7 FROM orders LIMIT 5)")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("DistinctLimitOperator")
                        .runsOnV2("TableScanBatchSource", "DistinctLimitOperator", "GlobalAggregationOperator")
                        .stopsEarly()
                        .build(),
                statement(
                        "distinct_limit_unreached",
                        AGGREGATION,
                        "SELECT DISTINCT orderstatus FROM orders LIMIT 100")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("DistinctLimitOperator")
                        .runsOnV2("TableScanBatchSource", "DistinctLimitOperator")
                        .build(),
                // The shared target's route failing in the projection of the scan stage
                statement("grouped_aggregation_error", AGGREGATION, "SELECT orderstatus, count(*), sum(orderkey / (orderkey % 3)) FROM orders GROUP BY orderstatus")
                        .session(TASK_CONCURRENCY, "4")
                        .fails(DIVISION_BY_ZERO)
                        .runsOnV2("TableScanBatchSource", "ProjectOperator", "HashAggregationOperator")
                        .build(),
                // The shared target's route stopped by a LIMIT above the final aggregation
                statement("grouped_aggregation_limit", AGGREGATION, "SELECT orderstatus, count(*), sum(orderkey) FROM orders WHERE orderkey % 3 <> 0 GROUP BY orderstatus LIMIT 2")
                        .session(TASK_CONCURRENCY, "4")
                        .drawnFrom("SELECT orderstatus, count(*), sum(orderkey) FROM orders WHERE orderkey % 3 <> 0 GROUP BY orderstatus")
                        .operators("HashAggregationOperator", "LimitOperator")
                        .runsOnV2("TableScanBatchSource", "FilterOperator", "HashAggregationOperator", "LimitOperator")
                        .stopsEarly()
                        .build(),
                // A distinct count groups by its key and the counted column, then counts the non-null values of
                // each key's groups. The null group of a key counts nothing, and a null key is a group of its own.
                nullGroups("null_key_count_distinct", "SELECT k, count(DISTINCT x) FROM memory.default.v2_null_groups GROUP BY k")
                        .runsOnV2("HashAggregationOperator")
                        .build(),
                nullGroups("null_count_distinct", "SELECT count(DISTINCT x) FROM memory.default.v2_null_groups")
                        .runsOnV2("HashAggregationOperator")
                        .build(),
                statement("spilled_aggregation", AGGREGATION, "SELECT custkey, count(*), sum(totalprice) FROM orders GROUP BY custkey")
                        .session(SPILL_ENABLED, "true")
                        .operators("HashAggregationOperator")
                        .runsOnV2("HashAggregationOperator")
                        .build(),
                // Masked partial aggregation
                statement(
                        "grouped_masked_orders",
                        AGGREGATION,
                        """
                        SELECT orderstatus, IF(custkey % 5 = 0, custkey % 31) AS bucket,
                               count(*),
                               sum(orderkey) FILTER (WHERE orderstatus <> 'P' AND orderkey % 2 = 0),
                               avg(orderkey) FILTER (WHERE nullif(orderkey % 5, 0) < 3)
                        FROM orders
                        WHERE orderkey % 4 <> 3
                        GROUP BY 1, 2
                        """)
                        .session(TASK_CONCURRENCY, "4")
                        .runsOnV2("TableScanBatchSource", "HashAggregationOperator")
                        .build(),
                // Global empty input, masked global, single-step VALUES global, and fixed-width extrema
                statement("global_empty_input", AGGREGATION, "SELECT count(*), sum(orderkey), avg(orderkey), min(orderdate), max(orderdate) FROM orders WHERE orderkey < 0")
                        .runsOnV2("TableScanBatchSource", "GlobalAggregationOperator")
                        .build(),
                statement(
                        "global_filtered_masks",
                        AGGREGATION,
                        """
                        SELECT count(*),
                               sum(orderkey) FILTER (WHERE orderstatus <> 'P' AND orderkey % 2 = 0),
                               avg(orderkey) FILTER (WHERE nullif(orderkey % 5, 0) < 3)
                        FROM orders
                        WHERE orderkey % 4 <> 3
                        """)
                        .runsOnV2("TableScanBatchSource", "GlobalAggregationOperator")
                        .build(),
                statement("single_global_empty_values", AGGREGATION, "SELECT count(*), sum(x), avg(x) FROM (VALUES CAST(1.25 AS DECIMAL(12,2))) t(x) WHERE false")
                        .runsOnV2("ValuesSource", "GlobalAggregationOperator")
                        .build(),
                statement(
                        "single_global_values_decimal_and_mask",
                        AGGREGATION,
                        """
                        SELECT count(*), count(*) FILTER (WHERE x > 0), sum(x), avg(x), sum(y), avg(y)
                        FROM (VALUES
                            (CAST(1.25 AS DECIMAL(12,2)), CAST(10.50 AS DECIMAL(38,2))),
                            (CAST(-0.25 AS DECIMAL(12,2)), CAST(20.50 AS DECIMAL(38,2))),
                            (CAST(NULL AS DECIMAL(12,2)), CAST(NULL AS DECIMAL(38,2)))) t(x, y)
                        """)
                        .runsOnV2("ValuesSource", "GlobalAggregationOperator")
                        .build(),
                statement(
                        "grouped_fixed_width_extrema",
                        AGGREGATION,
                        """
                        SELECT orderstatus,
                               min(CAST(nullif(orderkey % 7, 0) AS INTEGER)),
                               max(nullif(custkey % 5, 0)),
                               min(CAST(totalprice AS DOUBLE)),
                               max(CAST(totalprice AS DECIMAL(12, 2))),
                               min(IF(orderstatus = 'P', NULL, CAST(totalprice AS DECIMAL(38, 4))))
                        FROM orders
                        GROUP BY orderstatus
                        """)
                        .runsOnV2("TableScanBatchSource", "HashAggregationOperator")
                        .build(),
                statement(
                        "global_fixed_width_extrema",
                        AGGREGATION,
                        """
                        SELECT min(CAST(nullif(orderkey % 7, 0) AS INTEGER)),
                               max(CAST(nullif(orderkey % 7, 0) AS INTEGER)),
                               min(custkey),
                               max(CAST(totalprice AS DOUBLE)),
                               min(CAST(totalprice AS DECIMAL(12, 2))),
                               max(CAST(totalprice AS DECIMAL(38, 4)))
                        FROM orders
                        WHERE orderkey % 3 <> 0
                        """)
                        .runsOnV2("TableScanBatchSource", "GlobalAggregationOperator")
                        .build(),
                statement("global_fixed_width_extrema_empty", AGGREGATION, "SELECT min(CAST(orderkey AS INTEGER)), max(CAST(totalprice AS DECIMAL(38, 4))) FROM orders WHERE orderkey < 0")
                        .runsOnV2("TableScanBatchSource", "GlobalAggregationOperator")
                        .build(),
                // Global mixed DISTINCT edge cases and FILTER decline
                statement(
                        "global_mixed_distinct_filtered_values",
                        AGGREGATION,
                        """
                        SELECT count(DISTINCT IF(orderstatus <> 'P', CAST(custkey % 29 AS INTEGER))),
                               sum(IF(orderstatus = 'F', CAST(totalprice AS DECIMAL(38, 2)))),
                               avg(IF(orderstatus = 'O', CAST(totalprice AS DECIMAL(7, 2))))
                        FROM orders
                        WHERE totalprice < 10000
                        """)
                        .runsOnV2("TableScanBatchSource", "GroupIdOperator", "HashAggregationOperator", "GlobalAggregationOperator")
                        .build(),
                statement(
                        "global_mixed_distinct_empty",
                        AGGREGATION,
                        """
                        SELECT count(DISTINCT CAST(custkey AS INTEGER)),
                               sum(CAST(totalprice AS DECIMAL(38, 2))),
                               avg(CAST(totalprice AS DECIMAL(7, 2))),
                               count(totalprice)
                        FROM orders
                        WHERE orderkey < 0
                        """)
                        .runsOnV2("TableScanBatchSource", "GroupIdOperator", "HashAggregationOperator", "GlobalAggregationOperator")
                        .build(),
                statement(
                        "global_mixed_distinct_filter_clause",
                        AGGREGATION,
                        """
                        SELECT count(DISTINCT nullif(CAST(custkey % 29 AS INTEGER), 0)) FILTER (WHERE orderstatus <> 'P'),
                               sum(orderkey) FILTER (WHERE orderstatus = 'F'),
                               avg(orderkey) FILTER (WHERE orderstatus = 'O')
                        FROM orders
                        """)
                        .runsOnV2("TableScanBatchSource", "ProjectOperator", "GlobalAggregationOperator")
                        .build(),
                // Grouped VARCHAR extrema (empty string, prefix ties, multibyte UTF-8, all-NULL group),
                // populated grouped mixed DISTINCT with VARCHAR extrema, and global VARCHAR extrema decline
                statement(
                        "grouped_varchar_extrema_populated",
                        AGGREGATION,
                        """
                        SELECT orderstatus, min(comment), max(comment), min(orderpriority), max(clerk),
                               min(CASE orderkey % 6 WHEN 0 THEN '' WHEN 1 THEN 'ab' WHEN 2 THEN 'abc' WHEN 3 THEN 'z' WHEN 4 THEN '\u00e9' ELSE '\u20ac' END),
                               max(CASE orderkey % 6 WHEN 0 THEN '' WHEN 1 THEN 'ab' WHEN 2 THEN 'abcd' WHEN 3 THEN 'z' WHEN 4 THEN '\u00e9' ELSE '\uD83D\uDE00' END),
                               min(IF(orderstatus = 'P', NULL, comment))
                        FROM orders
                        GROUP BY orderstatus
                        """)
                        .runsOnV2("TableScanBatchSource", "HashAggregationOperator")
                        .build(),
                statement(
                        "grouped_mixed_distinct_c23_populated",
                        AGGREGATION,
                        """
                        SELECT orderstatus,
                               min(comment),
                               max(clerk),
                               count(*),
                               count(DISTINCT nullif(custkey % 29, 0))
                        FROM orders
                        GROUP BY orderstatus
                        """)
                        .runsOnV2("TableScanBatchSource", "GroupIdOperator", "HashAggregationOperator")
                        .build(),
                statement("global_varchar_extrema", AGGREGATION, "SELECT min(comment), max(comment) FROM orders")
                        .runsOnV2("TableScanBatchSource", "GlobalAggregationOperator")
                        .build(),
                // ROLLUP/CUBE long-decimal and BIGINT sums, NULL keys, empty default row, overflow parity, and long-decimal avg decline
                statement(
                        "rollup_long_decimal_and_bigint_sums",
                        AGGREGATION,
                        """
                        SELECT orderstatus, orderpriority, grouping(orderstatus, orderpriority) AS grp,
                               sum(CAST(totalprice AS DECIMAL(38, 2))),
                               sum(CAST(totalprice * 2 AS DECIMAL(38, 2))),
                               sum(CAST(IF(orderstatus = 'P', NULL, totalprice) AS DECIMAL(38, 2))),
                               sum(orderkey)
                        FROM orders
                        GROUP BY ROLLUP (orderstatus, orderpriority)
                        """)
                        .runsOnV2("TableScanBatchSource", "GroupIdOperator", "HashAggregationOperator")
                        .build(),
                statement(
                        "rollup_long_decimal_and_bigint_empty",
                        AGGREGATION,
                        """
                        SELECT orderstatus, orderpriority, grouping(orderstatus, orderpriority) AS grp,
                               sum(CAST(totalprice AS DECIMAL(38, 2))),
                               sum(CAST(totalprice * 2 AS DECIMAL(38, 2))),
                               sum(orderkey)
                        FROM orders
                        WHERE orderkey < 0
                        GROUP BY ROLLUP (orderstatus, orderpriority)
                        """)
                        .runsOnV2("TableScanBatchSource", "GroupIdOperator", "HashAggregationOperator")
                        .build(),
                statement(
                        "rollup_long_decimal_and_bigint_null_keys",
                        AGGREGATION,
                        """
                        SELECT status, priority, grouping(status, priority) AS grp,
                               sum(CAST(totalprice AS DECIMAL(38, 2))),
                               sum(CAST(totalprice * 2 AS DECIMAL(38, 2))),
                               sum(CAST(IF(status IS NULL, NULL, totalprice) AS DECIMAL(38, 2))),
                               sum(orderkey)
                        FROM (SELECT nullif(orderstatus, 'P') AS status, nullif(orderpriority, '5-LOW') AS priority, totalprice, orderkey FROM orders)
                        GROUP BY ROLLUP (status, priority)
                        """)
                        .runsOnV2("TableScanBatchSource", "GroupIdOperator", "HashAggregationOperator")
                        .build(),
                statement(
                        "cube_long_decimal_and_bigint_null_keys",
                        AGGREGATION,
                        """
                        SELECT status, priority, grouping(status, priority) AS grp,
                               sum(CAST(totalprice AS DECIMAL(38, 2))),
                               sum(CAST(totalprice * 2 AS DECIMAL(38, 2))),
                               sum(orderkey)
                        FROM (SELECT nullif(orderstatus, 'P') AS status, nullif(orderpriority, '5-LOW') AS priority, totalprice, orderkey FROM orders)
                        GROUP BY CUBE (status, priority)
                        """)
                        .runsOnV2("TableScanBatchSource", "GroupIdOperator", "HashAggregationOperator")
                        .build(),
                statement(
                        "rollup_long_decimal_overflow",
                        AGGREGATION,
                        "SELECT orderstatus, orderpriority, sum(CAST(999999999999999999999999999999999999.99 AS DECIMAL(38, 2))) FROM orders GROUP BY ROLLUP (orderstatus, orderpriority)")
                        .fails(NUMERIC_VALUE_OUT_OF_RANGE)
                        .runsOnV2("TableScanBatchSource", "GroupIdOperator", "HashAggregationOperator")
                        .build(),
                statement(
                        "rollup_bigint_overflow",
                        AGGREGATION,
                        "SELECT orderstatus, orderpriority, sum(CAST(9223372036854775807 AS BIGINT)) FROM orders GROUP BY ROLLUP (orderstatus, orderpriority)")
                        .fails(NUMERIC_VALUE_OUT_OF_RANGE)
                        .runsOnV2("TableScanBatchSource", "GroupIdOperator", "HashAggregationOperator")
                        .build(),
                statement(
                        "rollup_long_decimal_avg",
                        AGGREGATION,
                        "SELECT orderstatus, orderpriority, avg(CAST(totalprice AS DECIMAL(19, 2))) FROM orders GROUP BY ROLLUP (orderstatus, orderpriority)")
                        .runsOnV2("TableScanBatchSource", "GroupIdOperator", "HashAggregationOperator")
                        .build(),
                // General aggregation fallback: arbitrary functions/types, multi-state, lambdas, ORDER BY,
                // DISTINCT, complex keys, empty grouping sets, INTERMEDIATE, and non-key connector partitioning.
                statement(
                        "general_agg_functions_and_lambdas",
                        AGGREGATION,
                        """
                        SELECT orderstatus,
                               array_agg(orderkey ORDER BY orderkey),
                               map_agg(orderkey, orderpriority),
                               min_by(comment, orderkey),
                               max_by(clerk, orderkey),
                               round(corr(CAST(orderkey AS DOUBLE), totalprice), 6),
                               round(covar_pop(CAST(orderkey AS DOUBLE), totalprice), 6),
                               approx_distinct(custkey),
                               reduce_agg(orderkey, CAST(0 AS BIGINT), (a, b) -> a + b, (a, b) -> a + b)
                        FROM orders
                        WHERE orderkey <= 300
                        GROUP BY orderstatus
                        """)
                        .runsOnV2("TableScanBatchSource", "HashAggregationOperator")
                        .build(),
                statement(
                        "general_agg_complex_keys",
                        AGGREGATION,
                        """
                        SELECT ARRAY[orderstatus, orderpriority],
                               CAST(ROW(orderstatus, orderkey % 3) AS ROW(s VARCHAR, m BIGINT)),
                               count(*),
                               array_agg(orderkey ORDER BY orderkey)
                        FROM orders
                        WHERE orderkey <= 200
                        GROUP BY 1, 2
                        """)
                        .runsOnV2("TableScanBatchSource", "HashAggregationOperator")
                        .build(),
                statement(
                        "general_agg_distinct_order_by_and_filter",
                        AGGREGATION,
                        """
                        SELECT orderstatus,
                               array_agg(DISTINCT custkey % 13 ORDER BY custkey % 13 DESC),
                               sum(DISTINCT custkey % 17),
                               array_agg(orderkey ORDER BY totalprice DESC, orderkey ASC) FILTER (WHERE orderkey % 5 = 0)
                        FROM orders
                        WHERE orderkey <= 500
                        GROUP BY orderstatus
                        """)
                        .runsOnV2("TableScanBatchSource", "HashAggregationOperator")
                        .build(),
                statement(
                        "general_agg_global_distinct_order_by_lambda",
                        AGGREGATION,
                        """
                        SELECT array_agg(DISTINCT orderstatus ORDER BY orderstatus),
                               array_agg(orderkey ORDER BY orderkey DESC) FILTER (WHERE orderkey <= 20),
                               reduce_agg(orderkey, CAST(0 AS BIGINT), (a, b) -> a + b, (a, b) -> a + b)
                        FROM orders
                        WHERE orderkey <= 100
                        """)
                        .runsOnV2("TableScanBatchSource", "GlobalAggregationOperator")
                        .build(),
                statement(
                        "general_agg_connector_partitioned_non_key_group",
                        AGGREGATION,
                        "SELECT custkey, count(*), array_agg(orderstatus ORDER BY orderkey) FROM tpch_four_splits.tiny.orders WHERE orderkey <= 500 GROUP BY custkey")
                        .session(TASK_CONCURRENCY, "4")
                        .session(PREFER_PARTIAL_AGGREGATION, "false")
                        .runsOnV2("TableScanBatchSource", "LocalExchangeSink", "LocalExchangeSource", "HashAggregationOperator")
                        .build(),
                statement(
                        "general_agg_empty_grouping_sets_partial_final",
                        AGGREGATION,
                        "SELECT orderstatus, count(*), sum(totalprice), array_agg(orderkey) FROM orders WHERE orderkey < 0 GROUP BY GROUPING SETS ((orderstatus), ())")
                        .runsOnV2("TableScanBatchSource", "GroupIdOperator", "HashAggregationOperator")
                        .build(),
                statement(
                        "general_agg_empty_grouping_sets_single",
                        AGGREGATION,
                        "SELECT orderstatus, count(*), array_agg(orderkey ORDER BY orderkey) FROM orders WHERE orderkey < 0 GROUP BY GROUPING SETS ((orderstatus), ())")
                        .runsOnV2("TableScanBatchSource", "GroupIdOperator", "HashAggregationOperator")
                        .build(),
                statement(
                        "general_agg_empty_grouping_sets_intermediate",
                        AGGREGATION,
                        "SELECT orderstatus, count(*), sum(totalprice), corr(CAST(orderkey AS DOUBLE), totalprice) FROM orders WHERE orderkey < 0 GROUP BY GROUPING SETS ((orderstatus), ())")
                        .session(ENABLE_INTERMEDIATE_AGGREGATIONS, "true")
                        .runsOnV2("TableScanBatchSource", "GroupIdOperator", "HashAggregationOperator")
                        .build(),
                statement(
                        "general_agg_empty_global_intermediate",
                        AGGREGATION,
                        "SELECT count(*), min(comment), avg(totalprice) FROM orders WHERE orderkey < 0")
                        .session(ENABLE_INTERMEDIATE_AGGREGATIONS, "true")
                        .runsOnV2("TableScanBatchSource", "GlobalAggregationOperator")
                        .build(),
                statement(
                        "general_agg_duplicate_empty_grouping_sets",
                        AGGREGATION,
                        "SELECT grouping(orderstatus), count(*), array_agg(orderkey ORDER BY orderkey) FROM orders WHERE orderkey <= 50 GROUP BY GROUPING SETS ((), (), (orderstatus))")
                        .runsOnV2("TableScanBatchSource", "GroupIdOperator", "HashAggregationOperator")
                        .build(),
                statement(
                        "general_agg_spilled",
                        AGGREGATION,
                        """
                        SELECT custkey,
                               count(*),
                               array_sort(array_agg(orderstatus)),
                               round(corr(CAST(orderkey AS DOUBLE), totalprice), 6),
                               reduce_agg(orderkey, CAST(0 AS BIGINT), (a, b) -> a + b, (a, b) -> a + b)
                        FROM orders
                        GROUP BY custkey
                        """)
                        .session(SPILL_ENABLED, "true")
                        .runsOnV2("TableScanBatchSource", "HashAggregationOperator")
                        .build(),

                // Joins
                statement("hash_join", JOIN, "SELECT count(*), sum(o.totalprice) FROM orders o JOIN customer c ON o.custkey = c.custkey WHERE c.mktsegment = 'BUILDING'")
                        .operators("HashBuilderOperator", "LookupJoinOperator", "DynamicFilterSourceOperator")
                        // V2 scans both sides and joins them, the probe side under the filter the V2 join publishes
                        .runsOnV2("TableScanBatchSource", "FilterOperator", "PartitionedOutputSink", "HashBuilderSink", "HashJoinOperator")
                        .build(),
                // Two same-typed BIGINT probe columns referenced out of layout order in an asymmetric cross-side filter
                statement(
                        "partitioned_asymmetric_residual_join",
                        JOIN,
                        """
                        SELECT l.returnflag, l.linestatus, ps.suppkey, ps.availqty
                        FROM lineitem l
                        JOIN partsupp ps ON l.partkey = ps.partkey
                        WHERE l.partkey % 50 = 0 AND ps.partkey % 50 = 0
                          AND l.suppkey + ps.partkey > l.orderkey - ps.suppkey
                        """)
                        .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                        .operators("HashBuilderOperator", "LookupJoinOperator")
                        .runsOnV2("TableScanBatchSource", "HashBuilderSink", "HashJoinOperator")
                        .build(),
                // Filtered scan probe with cross-side residual on a replicated BIGINT join without dynamic filtering
                statement(
                        "replicated_residual_no_df_join",
                        JOIN,
                        """
                        SELECT l.returnflag, l.linestatus, ps.suppkey, ps.availqty
                        FROM lineitem l
                        JOIN partsupp ps ON l.partkey = ps.partkey
                        WHERE l.partkey % 50 = 0 AND ps.partkey % 50 = 0
                          AND l.suppkey <> ps.suppkey
                        """)
                        .session(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                        .session(ENABLE_DYNAMIC_FILTERING, "false")
                        .operators("HashBuilderOperator", "LookupJoinOperator")
                        .runsOnV2("TableScanBatchSource", "HashBuilderSink", "HashJoinOperator")
                        .build(),
                // Computed BIGINT join key over stacked projections feeding a replicated join without dynamic filtering
                statement(
                        "replicated_computed_key_join",
                        JOIN,
                        """
                        SELECT l.returnflag, l.linestatus
                        FROM lineitem l
                        WHERE l.shipmode = 'AIR'
                          AND date_diff('day', l.shipdate, l.receiptdate) = (SELECT max(date_diff('day', shipdate, receiptdate)) FROM lineitem)
                        """)
                        .session(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                        .session(ENABLE_DYNAMIC_FILTERING, "false")
                        .operators("HashBuilderOperator", "LookupJoinOperator")
                        .runsOnV2("TableScanBatchSource", "HashBuilderSink", "HashJoinOperator")
                        .build(),
                statement("full_join", JOIN, "SELECT count(*), count(n.name), count(r.name) FROM nation n FULL JOIN region r ON n.regionkey = r.regionkey + 2")
                        .operators("LookupOuterOperator")
                        .runsOnV2("HashBuilderSink", "HashJoinOperator", "GlobalAggregationOperator")
                        .build(),
                // GroupId above a FULL join runs on both probe drivers and the outer driver, feeding partial distinct aggregates
                statement("full_join_multi_distinct", JOIN, "SELECT count(*), count(DISTINCT n.name), count(DISTINCT r.name) FROM nation n FULL JOIN region r ON n.regionkey = r.regionkey + 2")
                        .operators("LookupOuterOperator", "GroupIdOperator")
                        .runsOnV2("HashBuilderSink", "HashJoinOperator", "LookupOuterSource", "GroupIdOperator")
                        .build(),
                // The regions no nation matches come out unmatched. Statistics could flip the join into a replicated LEFT join.
                statement("right_join", JOIN, "SELECT count(*), count(n.name), count(r.name) FROM nation n RIGHT JOIN region r ON n.regionkey = r.regionkey + 2")
                        .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                        .operators("LookupOuterOperator")
                        .runsOnV2("HashBuilderSink", "HashJoinOperator", "LookupOuterSource", "GlobalAggregationOperator")
                        .build(),
                // On a BOOLEAN key, the build rows of the value no probe row holds come out unmatched, and so do those with a null key
                nullKeyJoin("boolean_key_right_join", "SELECT p.v, b.w FROM (SELECT k > 3 k, v FROM memory.default.v2_null_key_probe) p RIGHT JOIN (SELECT k > 3 k, w FROM memory.default.v2_null_key_build) b ON p.k = b.k")
                        .operators("HashBuilderOperator", "LookupJoinOperator", "LookupOuterOperator")
                        .runsOnV2("HashBuilderSink", "HashJoinOperator", "LookupOuterSource")
                        .build(),
                statement("semi_join", JOIN, "SELECT count(*) FROM orders WHERE custkey NOT IN (SELECT custkey FROM customer WHERE acctbal > 9000)")
                        .operators("SetBuilderOperator", "HashSemiJoinOperator")
                        .runsOnV2("TableScanBatchSource", "SetBuilderSink", "HashSemiJoinOperator", "FilterOperator")
                        .build(),
                // One task builds the set from a single stream and probes it from parallel streams
                broadcastSemiJoin("single_task_semi_join", "SELECT value, value IN (SELECT key FROM (VALUES 3, 5, 5) t(key)) FROM (VALUES 3, 4, 5, NULL) t(value)")
                        .runsOnV2("ValuesSource", "SetBuilderSink", "LocalExchangeSink", "LocalExchangeSource", "HashSemiJoinOperator", "TaskOutputSink")
                        .build(),
                // NOT IN with a NULL on the build side and a NULL probe key returns (3->false, 4->null, null->null)
                broadcastSemiJoin("semi_join_not_in_build_null", "SELECT value, value NOT IN (SELECT key FROM (VALUES 3, NULL) t(key)) FROM (VALUES 3, 4, NULL) t(value)")
                        .runsOnV2("ValuesSource", "SetBuilderSink", "HashSemiJoinOperator", "ProjectOperator")
                        .build(),
                // Empty filtered build returns false even for NULL probe values
                broadcastSemiJoin("semi_join_empty_build", "SELECT value, value IN (SELECT key FROM (VALUES 3) t(key) WHERE key < 0) FROM (VALUES 3, NULL) t(value)")
                        .runsOnV2("ValuesSource", "SetBuilderSink", "HashSemiJoinOperator")
                        .build(),
                statement("index_join", JOIN, "SELECT count(*), sum(o.totalprice) FROM (SELECT orderkey FROM tpch_indexed.tiny.lineitem WHERE partkey % 8 = 0) l JOIN tpch_indexed.tiny.orders o ON l.orderkey = o.orderkey")
                        .operators("IndexSourceOperator", "IndexBuilder", "LookupJoinOperator")
                        .build(),
                // Broadcast LEFT joins in single-node and source fragments (padding on unmatched, empty build, NULL keys, and rejected filter)
                statement("single_left_broadcast_join", JOIN, "SELECT count(1), count(one) FROM (VALUES (1, 'a'), (2, 'a')) l(k, a) LEFT JOIN (SELECT k, 1 one FROM (VALUES 1) r(k)) r ON l.k = r.k GROUP BY a")
                        .operators("HashBuilderOperator", "LookupJoinOperator")
                        .runsOnV2("ValuesSource", "HashBuilderSink", "HashJoinOperator")
                        .build(),
                statement("single_left_broadcast_null_keys", JOIN, "SELECT l.k, r.v FROM (VALUES 1, 2, NULL) l(k) LEFT JOIN (VALUES (1, 10), (NULL, 20)) r(k, v) ON l.k = r.k")
                        .session(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                        .operators("HashBuilderOperator", "LookupJoinOperator")
                        .runsOnV2("ValuesSource", "HashBuilderSink", "HashJoinOperator")
                        .build(),
                statement("filtered_left_broadcast_all_rejected", JOIN, "SELECT l.k, r.v FROM (VALUES (1, 10), (2, 20)) l(k, a) LEFT JOIN (VALUES (1, 5), (2, 15)) r(k, v) ON l.k = r.k AND l.a < r.v")
                        .session(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                        .operators("HashBuilderOperator", "LookupJoinOperator")
                        .runsOnV2("ValuesSource", "HashBuilderSink", "HashJoinOperator")
                        .build(),
                statement("source_left_broadcast_empty_build", JOIN, "SELECT count(*), count(r.name) FROM nation n LEFT JOIN (SELECT regionkey, name FROM region WHERE regionkey < 0) r ON n.regionkey = r.regionkey")
                        .session(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                        .operators("HashBuilderOperator", "LookupJoinOperator")
                        .runsOnV2("TableScanBatchSource", "HashBuilderSink", "HashJoinOperator")
                        .build(),
                statement("source_left_broadcast_topn", JOIN, "SELECT (SELECT true FROM (SELECT 1) t(a) WHERE a = nationkey) FROM nation WHERE (SELECT true FROM (SELECT 1) t(a) WHERE a = nationkey) OR TRUE ORDER BY nationkey LIMIT 2")
                        .operators("TopNOperator", "HashBuilderOperator", "LookupJoinOperator")
                        .runsOnV2("TableScanBatchSource", "TopNOperator", "HashBuilderSink", "HashJoinOperator")
                        .build(),
                // The lateral subquery's ORDER BY and LIMIT rank the rows of each correlation key above the exchange hashing
                // it, so each ranking stream holds whole keys and feeds the builder of their partition
                statement("ranked_build_left_join", JOIN, "SELECT regionkey, n.name FROM region LEFT JOIN LATERAL (SELECT name FROM nation WHERE region.regionkey = regionkey ORDER BY nationkey LIMIT 2) n ON TRUE")
                        .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("TopNRankingOperator", "HashBuilderOperator", "LookupJoinOperator")
                        .runsOnV2("TopNRankingOperator", "HashBuilderSink", "HashJoinOperator")
                        .build(),
                // A probe key computed from the correlated column, of the build key's type, routes to the same partition
                statement("ranked_build_projected_key_left_join", JOIN, "SELECT regionkey, n.name FROM region LEFT JOIN LATERAL (SELECT name FROM nation WHERE region.regionkey + 1 = regionkey ORDER BY nationkey LIMIT 2) n ON TRUE")
                        .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("TopNRankingOperator", "HashBuilderOperator", "LookupJoinOperator")
                        .runsOnV2("TopNRankingOperator", "HashBuilderSink", "HashJoinOperator")
                        .build(),
                // The decorrelated subquery counts VALUES grouped on the correlated key in the one task of a
                // single-node stage, so that task holds every group and each exchange reader builds its partition
                statement("values_grouped_build_left_join", JOIN, "SELECT (SELECT count(*) FROM (VALUES (7,1)) t(orderkey, value) WHERE orderkey = corr_key LIMIT 1) FROM (values 7) t(corr_key)")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("HashBuilderOperator", "LookupJoinOperator")
                        .runsOnV2("HashBuilderSink", "HashJoinOperator")
                        .build(),
                // An IN subquery over VALUES joins distinct MAP keys with no dynamic filter, so each exchange reader builds its partition
                statement("values_grouped_build_map_inner_join", JOIN, "SELECT x FROM (VALUES 2) t(x) WHERE MAP(ARRAY[8589934592], ARRAY[x]) IN (VALUES MAP(ARRAY[8589934592],ARRAY[2]))")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("HashBuilderOperator", "LookupJoinOperator")
                        .runsOnV2("HashBuilderSink", "HashJoinOperator")
                        .build(),
                // The probe comes repartitioned from another stage, so nothing waits for the distinct orders of each
                // task's buckets, and every exchange reader builds its partition
                colocatedJoin("colocated_remote_probe_join", "SELECT linenumber, min(orderkey) FROM lineitem GROUP BY linenumber HAVING min(orderkey) IN (SELECT orderkey FROM orders WHERE orderkey > 1)")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("HashBuilderOperator", "LookupJoinOperator")
                        .runsOnV2("HashBuilderSink", "HashJoinOperator")
                        .build(),
                // Without dynamic filters, every exchange reader builds the partition of its groups on both keys
                statement(
                        "multi_key_grouped_build_no_df_join",
                        JOIN,
                        """
                        SELECT a.orderdate, a.orderstatus, a.c, b.d
                        FROM (SELECT orderdate, orderstatus, count(*) c FROM orders GROUP BY orderdate, orderstatus) a
                        JOIN (SELECT orderdate, orderstatus, count(*) d FROM orders WHERE orderpriority = '1-URGENT' GROUP BY orderdate, orderstatus) b
                        ON a.orderdate = b.orderdate AND a.orderstatus = b.orderstatus
                        """)
                        .session(ENABLE_DYNAMIC_FILTERING, "false")
                        .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("HashBuilderOperator", "LookupJoinOperator")
                        .runsOnV2("HashBuilderSink", "HashJoinOperator")
                        .build(),
                // A null key matches nothing: a probe row with a null key pads, and a build row with one stays unmatched
                nullKeyJoin("null_key_left_join", "SELECT p.v, b.w FROM memory.default.v2_null_key_probe p LEFT JOIN memory.default.v2_null_key_build b ON p.k = b.k")
                        .runsOnV2("HashBuilderSink", "HashJoinOperator")
                        .build(),
                // An empty build pads every probe row, including those with a null key
                nullKeyJoin("empty_build_left_join", "SELECT p.v, b.w FROM memory.default.v2_null_key_probe p LEFT JOIN (SELECT * FROM memory.default.v2_null_key_build WHERE w < 0) b ON p.k = b.k")
                        .runsOnV2("HashBuilderSink", "HashJoinOperator")
                        .build(),
                // The unmatched rows of both sides pad, those with a null key among them
                nullKeyJoin("null_key_full_join", "SELECT p.v, b.w FROM memory.default.v2_null_key_probe p FULL JOIN memory.default.v2_null_key_build b ON p.k = b.k")
                        .operators("HashBuilderOperator", "LookupJoinOperator", "LookupOuterOperator")
                        .runsOnV2("HashBuilderSink", "HashJoinOperator", "LookupOuterSource")
                        .build(),
                // The same on VARCHAR keys too long to sit in the row
                nullKeyJoin("varchar_key_full_join", "SELECT p.v, b.w FROM (SELECT 'key ' || CAST(k AS varchar) k, v FROM memory.default.v2_null_key_probe) p FULL JOIN (SELECT 'key ' || CAST(k AS varchar) k, w FROM memory.default.v2_null_key_build) b ON p.k = b.k")
                        .operators("HashBuilderOperator", "LookupJoinOperator", "LookupOuterOperator")
                        .runsOnV2("HashBuilderSink", "HashJoinOperator", "LookupOuterSource")
                        .build(),
                typedKeyJoin("real_key_right_join", RIGHT, "r"),
                typedKeyJoin("real_key_left_join", LEFT, "r"),
                typedKeyJoin("double_key_right_join", RIGHT, "d"),
                typedKeyJoin("double_key_left_join", LEFT, "d"),
                // Replicated, each task pads the probe rows it reads
                typedKeyJoin("double_key_broadcast_left_join", LEFT, "d", "BROADCAST").build(),
                typedKeyJoin("short_decimal_key_join", INNER, "s"),
                typedKeyJoin("long_decimal_key_join", INNER, "n"),
                typedKeyJoin("long_decimal_key_right_join", RIGHT, "n"),
                typedKeyJoin("varchar_key_left_join", LEFT, "c"),
                typedKeyJoin("uuid_key_join", INNER, "u"),
                typedKeyJoin("map_key_join", INNER, "m"),
                // Replicated, each task's build publishes the filter its probe scan reads under, here of a floating
                // point, a long decimal and a map key
                typedKeyJoin("double_key_broadcast_join", INNER, "d", "BROADCAST").build(),
                typedKeyJoin("long_decimal_key_broadcast_join", INNER, "n", "BROADCAST").build(),
                typedKeyJoin("map_key_broadcast_join", INNER, "m", "BROADCAST").build(),
                // Replicated without a filter of its own, each task joins the probe rows it reads
                typedKeyJoin("double_key_unfiltered_broadcast_join", INNER, "d", "BROADCAST")
                        .session(ENABLE_DYNAMIC_FILTERING, "false")
                        .build(),
                // A BOOLEAN key from an IN-subquery on each side, which is NULL for a NULL key
                nullKeyJoin("boolean_in_subquery_key_join", "SELECT p.v, b.w FROM memory.default.v2_null_key_probe p JOIN memory.default.v2_null_key_build b ON (p.k IN (VALUES 1, 2)) = (b.k IN (VALUES 1, 4))")
                        .runsOnV2("HashBuilderSink", "HashJoinOperator")
                        .build(),
                // An INTEGER key IN a VALUES list, which a single-node fragment joins replicated without a filter of its own
                statement("integer_in_values_key_join", JOIN, "SELECT * FROM (VALUES (1, 1), (2, 2), (3, 3)) t(x, y) WHERE (x + y IN (VALUES 4, 5)) AND (x * y IN (VALUES 4, 5))")
                        .operators("HashBuilderOperator", "LookupJoinOperator")
                        .runsOnV2("HashBuilderSink", "HashJoinOperator")
                        .build(),
                // A VARCHAR build replicated from its own scan stage publishes the filter its task's probe scan reads under
                statement("broadcast_varchar_key_join", JOIN, "SELECT count(*), sum(o.totalprice) FROM memory.default.v2_orders o JOIN memory.default.v2_orders b ON o.comment = b.comment WHERE b.orderkey < 100")
                        .setup("CREATE TABLE IF NOT EXISTS memory.default.v2_orders AS SELECT * FROM tpch.tiny.orders")
                        .session(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("DynamicFilterSourceOperator", "HashBuilderOperator", "LookupJoinOperator")
                        .runsOnV2("TableScanBatchSource", "FilterOperator", "HashBuilderSink", "HashJoinOperator")
                        .build(),
                statement("multi_key_boolean_no_dynamic_filter", JOIN, "SELECT * FROM (VALUES 1, 2, 3, 4) t(x) JOIN (VALUES 1, 2, 3, 5) t2(y) ON (x IN (VALUES 1, 2, 3)) = (y IN (VALUES 1, 2, 3)) AND (x IN (VALUES 1, 2, 4)) = (y IN (VALUES 1, 2, 4))")
                        .operators("HashSemiJoinOperator", "HashBuilderOperator", "LookupJoinOperator")
                        .runsOnV2("HashSemiJoinOperator", "HashBuilderSink", "HashJoinOperator")
                        .build(),
                // Replicated multi-key join over a nested replicated join: the probe scan waits for both builds
                statement("broadcast_multi_key_nested_join", JOIN, "SELECT k0, k1, k2 FROM memory.default.v2_multi_join_t0, memory.default.v2_multi_join_t1, memory.default.v2_multi_join_t2 WHERE (k0 = k1) AND (k0 = k2) AND (v0 + v1 = v2)")
                        .setup(
                                "CREATE TABLE IF NOT EXISTS memory.default.v2_multi_join_t0 AS SELECT * FROM (VALUES (1, REAL '1.0'), (2, REAL '2.0'), (3, REAL '3.0')) t(k0, v0)",
                                "CREATE TABLE IF NOT EXISTS memory.default.v2_multi_join_t1 AS SELECT * FROM (VALUES (1, REAL '2.0'), (2, REAL '5.0')) t(k1, v1)",
                                "CREATE TABLE IF NOT EXISTS memory.default.v2_multi_join_t2 AS SELECT * FROM (VALUES (1, REAL '3.0'), (2, REAL '9.0')) t(k2, v2)")
                        .session(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                        .session(JOIN_REORDERING_STRATEGY, "NONE")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("DynamicFilterSourceOperator", "HashBuilderOperator", "LookupJoinOperator")
                        .runsOnV2("TableScanBatchSource", "FilterOperator", "ProjectOperator", "HashBuilderSink", "HashJoinOperator")
                        .build(),
                // With one side empty, every row of the other side pads
                nullKeyJoin("empty_side_full_join", "SELECT p.v, b.w FROM (SELECT * FROM memory.default.v2_null_key_probe WHERE v = 'none') p FULL JOIN memory.default.v2_null_key_build b ON p.k = b.k")
                        .operators("HashBuilderOperator", "LookupJoinOperator", "LookupOuterOperator")
                        .runsOnV2("HashBuilderSink", "HashJoinOperator", "LookupOuterSource")
                        .build(),
                // A FULL join keeps its criteria as written, so both probe keys compare with one build column
                nullKeyJoin("duplicate_build_key_full_join", "SELECT p.v, b.w FROM memory.default.v2_null_key_probe p FULL JOIN memory.default.v2_null_key_build b ON p.k = b.k AND abs(p.k) = b.k")
                        .operators("HashBuilderOperator", "LookupJoinOperator", "LookupOuterOperator")
                        .runsOnV2("HashBuilderSink", "HashJoinOperator", "LookupOuterSource")
                        .build(),
                // Broadcast cross joins in connector-partitioned, round-robin, single-node, and equi-join-probe fragments
                statement("connector_cross_join", JOIN, "SELECT count(*) FROM lineitem JOIN orders ON lineitem.orderkey = orders.orderkey AND lineitem.orderkey = 2")
                        .operators("NestedLoopBuildOperator", "NestedLoopJoinOperator")
                        .runsOnV2("TableScanBatchSource", "GlobalAggregationOperator", "NestedLoopBuildSink", "NestedLoopJoinOperator")
                        .build(),
                statement("round_robin_cross_join", JOIN, "SELECT c FROM UNNEST(ARRAY[1, 2, 3], ARRAY[4, 5]) t(a, b) CROSS JOIN (VALUES (8), (9)) t2(c)")
                        // Keep the unnest, which the unnest-over-values rule would fold into constants in a single fragment
                        .session(EVALUATE_UNNEST_OVER_VALUES_MAX_ROW_COUNT, "0")
                        .operators("NestedLoopBuildOperator", "NestedLoopJoinOperator")
                        .runsOnV2("UnnestOperator", "NestedLoopBuildSink", "NestedLoopJoinOperator")
                        .build(),
                statement("single_cross_join_topn", JOIN, "SELECT * FROM (SELECT orderkey FROM orders ORDER BY orderkey LIMIT 3) a, (SELECT orderkey FROM orders ORDER BY orderkey LIMIT 4) b")
                        .operators("NestedLoopBuildOperator", "NestedLoopJoinOperator")
                        .runsOnV2("TopNOperator", "NestedLoopBuildSink", "NestedLoopJoinOperator")
                        .build(),
                // Disable short circuit so the probe stage finishes cleanly; TestNestedLoopJoin covers empty-build pruning
                statement("single_cross_join_empty_build", JOIN, "SELECT count(*) FROM (SELECT orderkey FROM orders ORDER BY orderkey LIMIT 3) a CROSS JOIN (SELECT orderkey FROM orders WHERE orderkey < 0 ORDER BY orderkey LIMIT 4) b")
                        .session(JOIN_SHORT_CIRCUIT_ENABLED, "false")
                        .operators("NestedLoopBuildOperator", "NestedLoopJoinOperator")
                        .runsOnV2("NestedLoopBuildSink", "NestedLoopJoinOperator")
                        .build(),
                statement("single_cross_join_probe_topn", JOIN, "SELECT a.orderkey, b.m FROM (SELECT orderkey FROM orders ORDER BY orderkey LIMIT 5) a CROSS JOIN (SELECT avg(orderkey) m FROM orders) b")
                        .operators("NestedLoopBuildOperator", "NestedLoopJoinOperator")
                        .runsOnV2("TopNOperator", "GlobalAggregationOperator", "NestedLoopBuildSink", "NestedLoopJoinOperator")
                        .build(),
                statement("connector_cross_join_dynamic_filter", JOIN, "SELECT count(*) FROM (SELECT orderkey FROM lineitem WHERE orderkey < 1000) a JOIN (SELECT orderkey FROM orders WHERE orderkey < 2000) b ON NOT (a.orderkey <= b.orderkey)")
                        .operators("DynamicFilterSourceOperator", "NestedLoopBuildOperator", "NestedLoopJoinOperator")
                        .runsOnV2("TableScanBatchSource", "NestedLoopBuildSink", "NestedLoopJoinOperator")
                        .build(),
                statement("source_cross_join_over_equi_join", JOIN, "SELECT count(*) FROM tpch_unpartitioned.tiny.orders o JOIN nation n ON o.custkey = n.nationkey CROSS JOIN region r")
                        .session(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                        .operators("HashBuilderOperator", "LookupJoinOperator", "NestedLoopBuildOperator", "NestedLoopJoinOperator")
                        .runsOnV2("TableScanBatchSource", "HashBuilderSink", "HashJoinOperator", "NestedLoopBuildSink", "NestedLoopJoinOperator")
                        .build(),
                // As in Q54, cross joins with their own filters stack over the equi-join, and the scan waits for all three builds
                statement("source_cross_joins_with_filters_over_equi_join", JOIN, "SELECT count(*) FROM tpch_unpartitioned.tiny.orders o JOIN nation n ON o.custkey = n.nationkey " +
                        "WHERE o.orderkey BETWEEN (SELECT min(regionkey) FROM region) AND (SELECT max(nationkey) * 1000 FROM nation)")
                        .session(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                        .operators("HashBuilderOperator", "LookupJoinOperator", "NestedLoopBuildOperator", "NestedLoopJoinOperator")
                        .runsOnV2("TableScanBatchSource", "HashBuilderSink", "HashJoinOperator", "NestedLoopBuildSink", "NestedLoopJoinOperator")
                        .build(),
                // As Q54 does at scale, the cross joins bound a column of the equi-join's build, so only the stage scanning it consumes their filters
                statement("source_cross_joins_with_filters_for_other_stages", JOIN, "SELECT count(*), sum(o.orderkey) FROM tpch_unpartitioned.tiny.orders o JOIN nation n ON o.custkey = n.nationkey " +
                        "WHERE n.regionkey BETWEEN (SELECT min(regionkey) + 1 FROM region) AND (SELECT max(regionkey) - 1 FROM region)")
                        .session(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                        .session(JOIN_REORDERING_STRATEGY, "NONE")
                        .operators("DynamicFilterSourceOperator", "HashBuilderOperator", "LookupJoinOperator", "NestedLoopBuildOperator", "NestedLoopJoinOperator")
                        .runsOnV2("TableScanBatchSource", "HashBuilderSink", "HashJoinOperator", "NestedLoopBuildSink", "NestedLoopJoinOperator")
                        .build(),
                statement("connector_cross_join_over_partitioned_join", JOIN, "SELECT count(*), sum(l.orderkey + r.regionkey) FROM lineitem l JOIN orders o ON l.orderkey = o.orderkey CROSS JOIN (SELECT regionkey FROM region WHERE regionkey <= 2) r")
                        .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                        .session(SystemSessionProperties.COLOCATED_JOIN, "false")
                        .session(ENABLE_DYNAMIC_FILTERING, "false")
                        .operators("HashBuilderOperator", "LookupJoinOperator", "NestedLoopBuildOperator", "NestedLoopJoinOperator")
                        .runsOnV2("TableScanBatchSource", "HashBuilderSink", "HashJoinOperator", "NestedLoopBuildSink", "NestedLoopJoinOperator")
                        .build(),
                statement("connector_cross_join_over_partitioned_right_join", JOIN, "SELECT count(*), sum(o.orderkey + r.regionkey) FROM (SELECT orderkey FROM lineitem WHERE orderkey % 2 = 0) l RIGHT JOIN orders o ON l.orderkey = o.orderkey CROSS JOIN (SELECT regionkey FROM region WHERE regionkey <= 2) r")
                        .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                        .session(SystemSessionProperties.COLOCATED_JOIN, "false")
                        .session(ENABLE_DYNAMIC_FILTERING, "false")
                        .operators("HashBuilderOperator", "LookupJoinOperator", "LookupOuterOperator", "NestedLoopBuildOperator", "NestedLoopJoinOperator")
                        .runsOnV2("TableScanBatchSource", "HashBuilderSink", "HashJoinOperator", "LookupOuterSource", "NestedLoopBuildSink", "NestedLoopJoinOperator")
                        .build(),
                statement("correlated_exists_cross_join", JOIN, "SELECT count(*) FROM orders o WHERE EXISTS (SELECT 1 FROM orders i WHERE o.orderkey < i.orderkey AND i.orderkey % 1000 = 0)")
                        .operators("AssignUniqueIdOperator", "DynamicFilterSourceOperator", "NestedLoopBuildOperator", "NestedLoopJoinOperator")
                        .runsOnV2("TableScanBatchSource", "AssignUniqueIdOperator", "NestedLoopBuildSink", "NestedLoopJoinOperator", "HashAggregationOperator")
                        .build(),
                statement("correlated_union_cross_join", JOIN, "SELECT count(*) FROM (SELECT (SELECT count(*) WHERE c = 1) a FROM (SELECT CASE orderkey WHEN 1 THEN orderkey ELSE 1 END FROM (SELECT orderkey FROM orders WHERE orderkey < 50 UNION ALL SELECT orderkey FROM orders WHERE orderkey < 50)) o(c)) WHERE a = 1")
                        .operators("AssignUniqueIdOperator", "NestedLoopBuildOperator", "NestedLoopJoinOperator")
                        .runsOnV2("TableScanBatchSource", "AssignUniqueIdOperator", "NestedLoopBuildSink", "NestedLoopJoinOperator", "HashAggregationOperator")
                        .build(),
                // A join above a FULL join runs on both the probe pipeline and the FULL join's outer branch
                statement("join_above_full_join", JOIN,
                        """
                        SELECT p.v, b.w, c.w
                        FROM (SELECT CAST(k AS BIGINT) k, v FROM memory.default.v2_null_key_probe) p
                        FULL JOIN (SELECT CAST(k AS BIGINT) k, w FROM memory.default.v2_null_key_build) b ON p.k = b.k
                        JOIN (SELECT CAST(k AS BIGINT) k, w FROM memory.default.v2_null_key_build) c ON coalesce(p.k, b.k) = c.k
                        """)
                        .setup(
                                "CREATE TABLE IF NOT EXISTS memory.default.v2_null_key_probe AS SELECT * FROM (VALUES (1, 'a'), (2, 'b'), (3, 'c'), (NULL, 'n1'), (NULL, 'n2')) t(k, v)",
                                "CREATE TABLE IF NOT EXISTS memory.default.v2_null_key_build AS SELECT * FROM (VALUES (1, 10), (1, 11), (4, 40), (NULL, 90), (NULL, 91)) t(k, w)")
                        .session(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                        .operators("HashBuilderOperator", "LookupJoinOperator", "LookupOuterOperator")
                        .runsOnV2("HashBuilderSink", "HashJoinOperator", "LookupOuterSource")
                        .build(),
                // Nondeterministic join filters (random() and TRY()) run on V2 with mid-probe eviction disabled
                statement("nondeterministic_inner_join_all_match", JOIN, "SELECT count(*) FROM customer c1 JOIN customer c2 ON c1.nationkey = c2.nationkey WHERE c1.custkey - random(c1.custkey) <= c2.custkey + 2000")
                        .operators("HashBuilderOperator", "LookupJoinOperator")
                        .runsOnV2("HashBuilderSink", "HashJoinOperator")
                        .build(),
                statement("nondeterministic_zero_key_join_all_match", JOIN, "SELECT count(*), count(n2.nationkey) FROM nation n1 LEFT JOIN nation n2 ON n1.nationkey - random(n1.nationkey + 1) <= n2.nationkey + 25")
                        .operators("HashBuilderOperator", "LookupJoinOperator")
                        .runsOnV2("HashBuilderSink", "HashJoinOperator")
                        .build(),
                statement("nondeterministic_inner_join_none_match", JOIN, "SELECT count(*) FROM customer c1 JOIN customer c2 ON c1.nationkey = c2.nationkey WHERE c1.custkey - random(c1.custkey) > c2.custkey + 2000")
                        .operators("HashBuilderOperator", "LookupJoinOperator")
                        .runsOnV2("HashBuilderSink", "HashJoinOperator")
                        .build(),
                statement("nondeterministic_left_join_try", JOIN, "SELECT * FROM (VALUES (1, 1), (1, 2)) t1(a, b) LEFT OUTER JOIN (VALUES (1, 1), (1, 2)) t2(c, d) ON a = c AND TRY(1 / (b - a) != 1000)")
                        .operators("HashBuilderOperator", "LookupJoinOperator")
                        .runsOnV2("HashBuilderSink", "HashJoinOperator")
                        .build(),
                // Build-only join filter on a FIXED partitioned INTEGER build without dynamic filters;
                // unmatched build rows with r = 0 must not trigger division by zero
                statement("fixed_build_only_join_filter", JOIN, "SELECT count(*) FROM (SELECT CAST(nationkey AS INTEGER) k FROM customer WHERE nationkey IN (1, 2, 3, 4)) a JOIN (SELECT CAST(nationkey AS INTEGER) k, CAST(regionkey AS INTEGER) r FROM nation) b ON a.k = b.k AND 1 / b.r > 0")
                        .session(ENABLE_DYNAMIC_FILTERING, "false")
                        .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                        .session(JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT, "0")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("HashBuilderOperator", "LookupJoinOperator")
                        .runsOnV2("HashBuildStagingSink", "HashBuildFinalizer", "HashJoinOperator")
                        .build(),
                // Customer points probe the buffered nation points. A customer pads when it is in no
                // buffer or when the residual rejects its only match.
                spatialJoin("spatial_left_join",
                        """
                        SELECT c.custkey, n.name
                        FROM customer c
                        LEFT JOIN nation n ON ST_Contains(ST_Buffer(ST_Point(n.nationkey, n.regionkey), 0.5), ST_Point(c.nationkey, c.custkey % 5))
                          AND c.acctbal > n.nationkey * 300
                        """)
                        .build(),
                // Empty and null polygons match nothing on either side. The count keeps no column in
                // the index or the probe output, which stock never prunes
                spatialJoin("spatial_intersects_join",
                        """
                        WITH polygons(wkt, name) AS (VALUES
                            ('POLYGON ((-0.5 -0.6, 1.5 0, 1 1, 0 1, -0.5 -0.6))', 'a'),
                            ('POLYGON ((2 2, 3 2, 2.5 3, 2 2))', 'b'),
                            ('POLYGON ((0.8 0.7, 0.8 4, 5 4, 4.5 0.8, 0.8 0.7))', 'c'),
                            ('POLYGON EMPTY', 'empty'),
                            (NULL, 'null'))
                        SELECT count(*)
                        FROM polygons a
                        JOIN polygons b ON ST_Intersects(ST_GeometryFromText(a.wkt), ST_GeometryFromText(b.wkt))
                        """)
                        .build(),
                // Each region reaches the nations within its own radius, zero for the first
                spatialJoin("spatial_distance_join",
                        """
                        SELECT n.name, r.name
                        FROM nation n
                        JOIN (SELECT regionkey, name, regionkey * 1.5e0 AS radius FROM region) r
                          ON ST_Distance(ST_Point(n.nationkey, 0), ST_Point(r.regionkey * 6, 0)) <= r.radius
                        """)
                        .build(),
                // Both sides repartition on the leaves of a tree with about one point each. A build point
                // goes to every leaf within the radius and a probe point to its own, so a probe can meet
                // several copies of one build point and keeps only the copy in its own leaf
                spatialJoin("partitioned_spatial_join",
                        """
                        SELECT a.name, b.name
                        FROM nation a
                        JOIN nation b ON ST_Distance(ST_Point(a.nationkey, a.regionkey), ST_Point(b.nationkey, b.regionkey)) <= 1.5e0
                        """)
                        // The coordinator reads the tree while planning, which a memory table cannot serve
                        .setup("CREATE TABLE IF NOT EXISTS iceberg.default.v2_kdb AS SELECT spatial_partitioning(ST_Point(nationkey, regionkey)) AS v FROM nation")
                        .session(SPATIAL_PARTITIONING_TABLE_NAME, "iceberg.default.v2_kdb")
                        .runsOnV2("SpatialIndexBuilderSink", "SpatialJoinOperator", "UnnestOperator")
                        .build(),
                // An empty build pads every probe row
                spatialJoin("spatial_empty_build_left_join",
                        """
                        SELECT c.custkey, n.name
                        FROM customer c
                        LEFT JOIN (SELECT * FROM nation WHERE nationkey < 0) n ON ST_Contains(ST_Buffer(ST_Point(n.nationkey, n.regionkey), 0.5), ST_Point(c.nationkey, c.custkey % 5))
                        """)
                        .build(),
                // The RIGHT join's outer driver probes the spatial index with the unmatched points: y hits,
                // x misses as the index leaves out its own point, and the null point never reaches the index
                spatialJoin("spatial_over_right_join",
                        """
                        WITH points(latitude, longitude, name) AS (VALUES (-0.1, -0.1, 'x'), (2.1, 2.1, 'y'), (7.1, 7.2, 'z'), (NULL, 1.2, 'null'))
                        SELECT a.name, b.name, c.name
                        FROM points a
                        RIGHT JOIN points b ON a.latitude = b.latitude AND a.longitude = b.longitude AND a.latitude > 5
                        JOIN points c ON ST_Distance(ST_Point(b.latitude, b.longitude), ST_Point(c.latitude, c.longitude)) < 1 AND c.name <> 'x'
                        """)
                        .operators("SpatialIndexBuilderOperator", "SpatialJoinOperator", "LookupOuterOperator")
                        .runsOnV2("SpatialIndexBuilderSink", "SpatialJoinOperator", "HashBuilderSink", "HashJoinOperator", "LookupOuterSource")
                        .build(),
                // The unmatched points of both sides hit and miss alike, from the probe and the outer driver
                spatialJoin("spatial_over_full_join",
                        """
                        WITH points(latitude, longitude, name) AS (VALUES (-0.1, -0.1, 'x'), (2.1, 2.1, 'y'), (7.1, 7.2, 'z'), (NULL, 1.2, 'null'))
                        SELECT a.name, b.name, c.name
                        FROM points a
                        FULL JOIN points b ON a.latitude = b.latitude AND a.longitude = b.longitude AND a.latitude > 5
                        JOIN points c ON ST_Distance(ST_Point(COALESCE(a.latitude, b.latitude), COALESCE(a.longitude, b.longitude)), ST_Point(c.latitude, c.longitude)) < 1 AND c.name <> 'x'
                        """)
                        .operators("SpatialIndexBuilderOperator", "SpatialJoinOperator", "LookupOuterOperator")
                        .runsOnV2("SpatialIndexBuilderSink", "SpatialJoinOperator", "HashBuilderSink", "HashJoinOperator", "LookupOuterSource")
                        .build(),

                // Ordering
                // Each scan task keeps its own top rows, and the output task keeps the top rows of their union
                statement("top_n", ORDERING, "SELECT orderkey, totalprice FROM orders ORDER BY totalprice DESC, orderkey LIMIT 10")
                        .ordered()
                        .operators("TopNOperator")
                        .runsOnV2("TableScanBatchSource", "TopNOperator", "TaskOutputSink")
                        .build(),

                // Windows
                statement("window", WINDOW, "SELECT orderkey, sum(totalprice) OVER (PARTITION BY custkey ORDER BY orderdate, orderkey) FROM orders WHERE custkey < 100")
                        .operators("WindowOperator")
                        .runsOnV2("TableScanBatchSource", "WindowOperator")
                        .build(),
                statement(
                        "window_value_and_ranking_functions",
                        WINDOW,
                        """
                        SELECT
                            orderkey,
                            row_number() OVER w,
                            rank() OVER w,
                            dense_rank() OVER w,
                            percent_rank() OVER w,
                            cume_dist() OVER w,
                            ntile(3) OVER w,
                            lag(totalprice, 1, -1.0) OVER w,
                            lead(totalprice, 1, -1.0) OVER w,
                            first_value(orderpriority) OVER w,
                            last_value(orderpriority) OVER w,
                            nth_value(orderpriority, 2) OVER w
                        FROM orders
                        WHERE custkey < 60
                        WINDOW w AS (PARTITION BY custkey ORDER BY orderdate, orderkey)
                        """)
                        .session(TASK_CONCURRENCY, "4")
                        .operators("WindowOperator")
                        .runsOnV2("TableScanBatchSource", "WindowOperator")
                        .build(),
                statement(
                        "window_frames_rows_range_groups",
                        WINDOW,
                        """
                        SELECT
                            orderkey,
                            sum(totalprice) OVER (PARTITION BY custkey ORDER BY orderdate, orderkey ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING),
                            sum(totalprice) OVER (PARTITION BY custkey ORDER BY orderdate, orderkey ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING),
                            sum(orderkey) OVER (PARTITION BY custkey ORDER BY orderkey RANGE BETWEEN 500 PRECEDING AND 500 FOLLOWING),
                            sum(totalprice) OVER (PARTITION BY custkey ORDER BY orderstatus GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING)
                        FROM orders
                        WHERE custkey < 60
                        """)
                        .session(TASK_CONCURRENCY, "4")
                        .operators("WindowOperator")
                        .runsOnV2("TableScanBatchSource", "WindowOperator")
                        .build(),
                statement(
                        "window_exclude_and_ignore_nulls",
                        WINDOW,
                        """
                        SELECT
                            orderkey,
                            sum(totalprice) OVER (PARTITION BY custkey ORDER BY orderstatus ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW),
                            sum(totalprice) OVER (PARTITION BY custkey ORDER BY orderstatus RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE GROUP),
                            sum(totalprice) OVER (PARTITION BY custkey ORDER BY orderstatus RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE TIES),
                            first_value(CASE WHEN orderstatus = 'F' THEN NULL ELSE orderpriority END) IGNORE NULLS OVER w,
                            last_value(CASE WHEN orderstatus = 'F' THEN NULL ELSE orderpriority END) IGNORE NULLS OVER w,
                            nth_value(CASE WHEN orderstatus = 'F' THEN NULL ELSE orderpriority END, 2) IGNORE NULLS OVER w,
                            lag(CASE WHEN orderstatus = 'F' THEN NULL ELSE orderkey END) IGNORE NULLS OVER (PARTITION BY custkey ORDER BY orderdate, orderkey),
                            lead(CASE WHEN orderstatus = 'F' THEN NULL ELSE orderkey END) IGNORE NULLS OVER (PARTITION BY custkey ORDER BY orderdate, orderkey)
                        FROM orders
                        WHERE custkey < 60
                        WINDOW w AS (PARTITION BY custkey ORDER BY orderdate, orderkey ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
                        """)
                        .session(TASK_CONCURRENCY, "4")
                        .operators("WindowOperator")
                        .runsOnV2("TableScanBatchSource", "WindowOperator")
                        .build(),
                statement(
                        "window_aggregates_distinct_ordered_lambda_types",
                        WINDOW,
                        """
                        SELECT
                            orderkey,
                            count(DISTINCT orderstatus) OVER w,
                            array_agg(orderkey ORDER BY totalprice DESC, orderkey ASC) OVER w,
                            array_agg(DISTINCT orderstatus ORDER BY orderstatus DESC) OVER w,
                            reduce_agg(orderkey, BIGINT '0', (a, b) -> a + b, (a, b) -> a + b) OVER w,
                            min(orderdate) OVER w,
                            max(orderpriority) OVER w,
                            first_value(ROW(orderstatus, totalprice)) OVER w
                        FROM orders
                        WHERE custkey < 60
                        WINDOW w AS (PARTITION BY custkey ORDER BY orderdate, orderkey ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
                        """)
                        .session(TASK_CONCURRENCY, "4")
                        .operators("WindowOperator")
                        .runsOnV2("TableScanBatchSource", "WindowOperator")
                        .build(),
                statement(
                        "window_global_unordered_and_presorted",
                        WINDOW,
                        """
                        SELECT
                            nationkey,
                            sum(regionkey) OVER (),
                            count(*) OVER (),
                            rank() OVER (),
                            sum(nationkey) OVER (ORDER BY regionkey),
                            sum(nationkey) OVER (ORDER BY regionkey, nationkey)
                        FROM nation
                        ORDER BY regionkey DESC, nationkey DESC
                        """)
                        .ordered()
                        .operators("WindowOperator")
                        .runsOnV2("TableScanBatchSource", "WindowOperator")
                        .build(),
                statement(
                        "window_partitioned_over_values_and_aggregation",
                        WINDOW,
                        """
                        SELECT
                            custkey,
                            total,
                            sum(total) OVER (PARTITION BY custkey),
                            dense_rank() OVER (ORDER BY total DESC)
                        FROM (
                            SELECT custkey, sum(totalprice) AS total
                            FROM orders
                            WHERE custkey < 60
                            GROUP BY custkey
                        )
                        """)
                        .session(TASK_CONCURRENCY, "4")
                        .operators("WindowOperator")
                        .runsOnV2("TableScanBatchSource", "HashAggregationOperator", "WindowOperator")
                        .build(),
                statement(
                        "window_over_values_partitioned",
                        WINDOW,
                        "SELECT k, v, sum(v) OVER (PARTITION BY k ORDER BY v ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM (VALUES (2, 10), (2, 20), (1, 5), (1, 15)) t(k, v)")
                        .operators("WindowOperator")
                        .runsOnV2("ValuesSource", "WindowOperator")
                        .build(),
                statement(
                        "window_over_unnest_partition_stream",
                        WINDOW,
                        """
                        SELECT k, x, sum(s) OVER (PARTITION BY k ORDER BY x)
                        FROM (
                            SELECT custkey AS k, sum(totalprice) AS s
                            FROM orders
                            WHERE custkey < 60
                            GROUP BY custkey
                        )
                        CROSS JOIN UNNEST(ARRAY[1, 2]) t(x)
                        """)
                        .session(TASK_CONCURRENCY, "4")
                        .operators("HashAggregationOperator", "UnnestOperator", "WindowOperator")
                        .runsOnV2("TableScanBatchSource", "HashAggregationOperator", "UnnestOperator", "WindowOperator")
                        .build(),
                statement(
                        "window_over_semijoin_partition_stream",
                        WINDOW,
                        """
                        SELECT k, s, matched, sum(s) OVER (PARTITION BY k ORDER BY s)
                        FROM (
                            SELECT k, s, k IN (SELECT c.custkey FROM customer c WHERE c.acctbal > 9000) AS matched
                            FROM (
                                SELECT custkey AS k, sum(totalprice) AS s
                                FROM orders
                                WHERE custkey < 60
                                GROUP BY custkey
                            )
                        )
                        """)
                        .session(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("HashAggregationOperator", "SetBuilderOperator", "HashSemiJoinOperator", "WindowOperator")
                        .runsOnV2("TableScanBatchSource", "HashAggregationOperator", "SetBuilderSink", "HashSemiJoinOperator", "WindowOperator")
                        .build(),
                statement(
                        "window_over_join_partition_stream",
                        WINDOW,
                        """
                        SELECT o.custkey, n.regionkey, sum(o.total) OVER (PARTITION BY o.custkey ORDER BY n.regionkey)
                        FROM (
                            SELECT custkey, sum(totalprice) AS total
                            FROM orders
                            GROUP BY custkey
                        ) o
                        JOIN nation n ON o.custkey % 25 = n.nationkey
                        """)
                        .session(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                        .session(JOIN_REORDERING_STRATEGY, "NONE")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("HashAggregationOperator", "LookupJoinOperator", "WindowOperator")
                        .runsOnV2("TableScanBatchSource", "HashAggregationOperator", "HashJoinOperator", "WindowOperator")
                        .build(),
                statement(
                        "window_over_topn_ranking_partition_stream",
                        WINDOW,
                        """
                        SELECT custkey, orderkey, sum(totalprice) OVER (PARTITION BY custkey ORDER BY orderkey)
                        FROM (
                            SELECT custkey, orderkey, totalprice, row_number() OVER (PARTITION BY custkey ORDER BY totalprice DESC, orderkey) AS rn
                            FROM orders
                            WHERE custkey < 60
                        )
                        WHERE rn <= 3
                        """)
                        .session(TASK_CONCURRENCY, "4")
                        .operators("TopNRankingOperator", "WindowOperator")
                        .runsOnV2("TableScanBatchSource", "TopNRankingOperator", "WindowOperator")
                        .build(),
                statement(
                        "window_over_assign_unique_id_partition_stream",
                        WINDOW,
                        """
                        SELECT k, s, matched, sum(s) OVER (PARTITION BY k ORDER BY matched)
                        FROM (
                            SELECT k, s, EXISTS (
                                SELECT 1
                                FROM customer c
                                WHERE c.custkey = k AND c.acctbal > s / 100
                            ) AS matched
                            FROM (
                                SELECT custkey AS k, sum(totalprice) AS s
                                FROM orders
                                WHERE custkey < 60
                                GROUP BY custkey
                            )
                        )
                        """)
                        .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                        .session(JOIN_REORDERING_STRATEGY, "NONE")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("AssignUniqueIdOperator", "StreamingAggregationOperator", "WindowOperator")
                        .runsOnV2("AssignUniqueIdOperator", "StreamingAggregationOperator", "WindowOperator")
                        .build(),
                statement(
                        "window_over_row_number",
                        WINDOW,
                        "SELECT orderkey, orderstatus, sum(rn) OVER (PARTITION BY orderstatus) FROM (" +
                                "SELECT orderkey, orderstatus, row_number() OVER (PARTITION BY orderstatus) rn " +
                                "FROM (SELECT * FROM orders ORDER BY orderkey LIMIT 10))")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("RowNumberOperator", "WindowOperator")
                        .runsOnV2("RowNumberOperator", "WindowOperator")
                        .build(),
                statement("window_over_partitioned_scan", WINDOW, "SELECT orderkey, linenumber, rank() OVER (PARTITION BY orderkey ORDER BY linenumber DESC) FROM lineitem")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("WindowOperator")
                        .runsOnV2("TableScanBatchSource", "WindowOperator")
                        .build(),
                statement("window_over_bucketed_multi_file_table", WINDOW, "SELECT k, v, rank() OVER (PARTITION BY k ORDER BY v) FROM iceberg.default.v2_bucketed_multi_file_window")
                        .setup(
                                "DROP TABLE IF EXISTS iceberg.default.v2_bucketed_multi_file_window",
                                "CREATE TABLE iceberg.default.v2_bucketed_multi_file_window (k bigint, v bigint) WITH (partitioning = ARRAY['bucket(k, 4)'])",
                                "INSERT INTO iceberg.default.v2_bucketed_multi_file_window VALUES (1, 10), (2, 10), (3, 10), (4, 10)",
                                "INSERT INTO iceberg.default.v2_bucketed_multi_file_window VALUES (1, 20), (2, 20), (3, 20), (4, 20)",
                                "INSERT INTO iceberg.default.v2_bucketed_multi_file_window VALUES (1, 30), (2, 30), (3, 30), (4, 30)")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("LocalExchangeSinkOperator", "LocalExchangeSourceOperator", "WindowOperator")
                        .runsOnV2("TableScanBatchSource", "LocalExchangeSink", "LocalExchangeSource", "WindowOperator")
                        .build(),
                statement("aggregation_over_partitioned_scan", AGGREGATION, "SELECT orderkey, count(*), max(quantity) FROM lineitem GROUP BY orderkey")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("StreamingAggregationOperator")
                        .runsOnV2("TableScanBatchSource", "StreamingAggregationOperator")
                        .build(),
                statement("aggregation_over_bucketed_multi_file_table", AGGREGATION, "SELECT k, count(*), sum(v) FROM iceberg.default.v2_bucketed_multi_file_groups GROUP BY k")
                        .setup(
                                "DROP TABLE IF EXISTS iceberg.default.v2_bucketed_multi_file_groups",
                                "CREATE TABLE iceberg.default.v2_bucketed_multi_file_groups (k bigint, v bigint) WITH (partitioning = ARRAY['bucket(k, 4)'])",
                                "INSERT INTO iceberg.default.v2_bucketed_multi_file_groups VALUES (1, 10), (2, 10), (3, 10), (4, 10)",
                                "INSERT INTO iceberg.default.v2_bucketed_multi_file_groups VALUES (1, 20), (2, 20), (3, 20), (4, 20)")
                        .session(TASK_CONCURRENCY, "4")
                        .session(V2_RADIX_AGGREGATION_ENABLED, "false")
                        .operators("LocalExchangeSinkOperator", "LocalExchangeSourceOperator", "HashAggregationOperator")
                        .runsOnV2("TableScanBatchSource", "LocalExchangeSink", "LocalExchangeSource", "HashAggregationOperator")
                        .build(),
                // The radix aggregation takes the place of the local exchange and the final aggregation
                statement("radix_aggregation_over_bucketed_multi_file_table", AGGREGATION, "SELECT k, count(*), sum(v) FROM iceberg.default.v2_radix_bucketed_multi_file_groups GROUP BY k")
                        .setup(
                                "DROP TABLE IF EXISTS iceberg.default.v2_radix_bucketed_multi_file_groups",
                                "CREATE TABLE iceberg.default.v2_radix_bucketed_multi_file_groups (k bigint, v bigint) WITH (partitioning = ARRAY['bucket(k, 4)'])",
                                "INSERT INTO iceberg.default.v2_radix_bucketed_multi_file_groups VALUES (1, 10), (2, 10), (3, 10), (4, 10)",
                                "INSERT INTO iceberg.default.v2_radix_bucketed_multi_file_groups VALUES (1, 20), (2, 20), (3, 20), (4, 20)")
                        .session(TASK_CONCURRENCY, "4")
                        .session(SPILL_ENABLED, "true")
                        .session(V2_RADIX_AGGREGATION_ENABLED, "true")
                        .operators("LocalExchangeSinkOperator", "LocalExchangeSourceOperator", "HashAggregationOperator")
                        .runsOnV2("TableScanBatchSource", "RadixAggregationSink", "RadixAggregationOperator")
                        .build(),
                statement("radix_aggregation", AGGREGATION, "SELECT partkey, suppkey, count(*), sum(linenumber), max(shipdate), avg(quantity) FROM lineitem GROUP BY partkey, suppkey")
                        .session(TASK_CONCURRENCY, "4")
                        .session(SPILL_ENABLED, "true")
                        .session(V2_RADIX_AGGREGATION_ENABLED, "true")
                        .operators("LocalExchangeSinkOperator", "LocalExchangeSourceOperator", "HashAggregationOperator")
                        .runsOnV2("TableScanBatchSource", "HashAggregationOperator", "RadixAggregationSink", "RadixAggregationOperator")
                        .build(),
                statement("aggregation_over_partitioned_scan_group_id", AGGREGATION, "SELECT orderkey, partkey, suppkey, linenumber, sum(CAST(quantity AS BIGINT)) FROM lineitem WHERE orderkey < 100 GROUP BY orderkey, partkey, ROLLUP (suppkey, linenumber)")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("GroupIdOperator", "HashAggregationOperator")
                        .runsOnV2("TableScanBatchSource", "GroupIdOperator", "HashAggregationOperator")
                        .build(),
                statement("aggregation_over_partitioned_scan_system_sample", AGGREGATION, "SELECT DISTINCT orderkey, orderdate FROM orders TABLESAMPLE SYSTEM (99) WHERE orderkey BETWEEN 0 AND 0")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("HashAggregationOperator")
                        .runsOnV2("TableScanBatchSource", "HashAggregationOperator")
                        .unstableParallelism()
                        .build(),
                statement("aggregation_over_partitioned_scan_rollup_key", AGGREGATION, "SELECT orderkey, count(*) FROM orders WHERE orderkey < 100 GROUP BY ROLLUP (orderkey)")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("GroupIdOperator", "LocalExchangeSinkOperator", "LocalExchangeSourceOperator", "HashAggregationOperator")
                        .runsOnV2("TableScanBatchSource", "GroupIdOperator", "LocalExchangeSink", "LocalExchangeSource", "HashAggregationOperator")
                        .build(),
                statement("split_aggregation_colocated_join_probe", AGGREGATION, "SELECT count(*), count(x), sum(c), count_if(x IS NULL) FROM (SELECT x, y, COUNT(z) c FROM (SELECT CAST(lineitem.orderkey AS BIGINT) x, lineitem.linestatus y, SUM(lineitem.quantity) z FROM lineitem JOIN orders ON lineitem.orderkey = orders.orderkey GROUP BY 1, 2) GROUP BY GROUPING SETS ((x, y), ()))")
                        .operators("HashBuilderOperator", "LookupJoinOperator", "HashAggregationOperator", "GroupIdOperator")
                        .runsOnV2("TableScanBatchSource", "HashBuilderSink", "HashJoinOperator", "HashAggregationOperator", "GroupIdOperator")
                        .build(),
                statement("streaming_aggregation_colocated_join_probe", AGGREGATION, "SELECT count_if(passing = 0) FROM (SELECT count_if(l.extendedprice > o.totalprice) passing FROM orders o JOIN lineitem l ON l.orderkey = o.orderkey GROUP BY o.orderkey)")
                        .operators("HashBuilderOperator", "LookupJoinOperator", "StreamingAggregationOperator")
                        .runsOnV2("TableScanBatchSource", "HashBuilderSink", "HashJoinOperator", "StreamingAggregationOperator")
                        .build(),
                statement("row_number", WINDOW, "SELECT count(*), max(rn) FROM (SELECT row_number() OVER (PARTITION BY custkey) rn FROM orders)")
                        .operators("RowNumberOperator")
                        .runsOnV2("TableScanBatchSource", "RowNumberOperator")
                        .build(),
                statement("unpartitioned_unordered_row_number", WINDOW, "SELECT count(*), min(rn), max(rn) FROM (SELECT row_number() OVER () rn FROM orders)")
                        .operators("RowNumberOperator")
                        .runsOnV2("TableScanBatchSource", "RowNumberOperator")
                        .build(),
                statement("unpartitioned_bounded_row_number", WINDOW, "SELECT rn FROM (SELECT row_number() OVER () rn FROM orders) WHERE rn <= 5")
                        .operators("RowNumberOperator")
                        .runsOnV2("TableScanBatchSource", "RowNumberOperator")
                        .stopsEarly()
                        .build(),
                statement("multi_key_bounded_row_number", WINDOW, "SELECT custkey, orderstatus, rn FROM (SELECT custkey, orderstatus, row_number() OVER (PARTITION BY custkey, orderstatus) rn FROM orders WHERE custkey < 60) WHERE rn <= 2")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("RowNumberOperator")
                        .runsOnV2("TableScanBatchSource", "RowNumberOperator")
                        .build(),
                // A partitioned row number or rank bounded by a filter keeps the top rows of each partition
                statement("top_n_row_number", WINDOW, "SELECT orderkey FROM (SELECT orderkey, row_number() OVER (PARTITION BY custkey ORDER BY totalprice DESC, orderkey) rn FROM orders) WHERE rn <= 2")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("TopNRankingOperator")
                        .runsOnV2("TableScanBatchSource", "TopNRankingOperator")
                        .build(),
                statement("top_n_rank", WINDOW, "SELECT orderkey FROM (SELECT orderkey, rank() OVER (PARTITION BY custkey ORDER BY totalprice DESC) r FROM orders) WHERE r <= 2")
                        .operators("TopNRankingOperator")
                        .runsOnV2("TopNRankingOperator")
                        .build(),
                statement("spilled_top_n_rank", WINDOW, "SELECT orderkey, r FROM (SELECT orderkey, rank() OVER (PARTITION BY custkey ORDER BY orderstatus) r FROM orders) WHERE r <= 2")
                        .session(SPILL_ENABLED, "true")
                        .operators("TopNRankingOperator")
                        .runsOnV2("TableScanBatchSource", "TopNRankingOperator")
                        .build(),
                statement("global_top_n_row_number", WINDOW, "SELECT orderkey, rn FROM (SELECT orderkey, row_number() OVER (ORDER BY totalprice DESC, orderkey) rn FROM orders) WHERE rn <= 5")
                        .operators("TopNRankingOperator")
                        .runsOnV2("TableScanBatchSource", "TopNRankingOperator")
                        .build(),
                statement("limit_with_ties", WINDOW, "SELECT name, regionkey FROM nation ORDER BY regionkey FETCH FIRST 6 ROWS WITH TIES")
                        .operators("TopNRankingOperator")
                        .runsOnV2("TableScanBatchSource", "TopNRankingOperator")
                        .build(),
                statement("pattern_recognition", WINDOW,
                        """
                        SELECT custkey, matches FROM orders MATCH_RECOGNIZE(
                            PARTITION BY custkey ORDER BY orderdate, orderkey
                            MEASURES count(*) AS matches
                            ONE ROW PER MATCH
                            PATTERN (a b+)
                            DEFINE b AS b.totalprice > PREV(b.totalprice))
                        """)
                        .session(TASK_CONCURRENCY, "4")
                        .operators("WindowOperator")
                        .runsOnV2("WindowOperator")
                        .build(),
                statement("pattern_all_rows", WINDOW,
                        "SELECT custkey, orderdate, orderkey, c, mn, rsum, fsum, ucnt FROM orders MATCH_RECOGNIZE(" +
                                "PARTITION BY custkey ORDER BY orderdate, orderkey " +
                                "MEASURES CLASSIFIER() AS c, MATCH_NUMBER() AS mn, RUNNING sum(totalprice) AS rsum, FINAL sum(totalprice) AS fsum, count(up.*) AS ucnt " +
                                "ALL ROWS PER MATCH AFTER MATCH SKIP TO NEXT ROW PATTERN (down+ up+) " +
                                "DEFINE down AS totalprice < PREV(totalprice), up AS totalprice > PREV(totalprice))")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("WindowOperator")
                        .runsOnV2("WindowOperator")
                        .build(),
                statement("pattern_skip_to_last", WINDOW,
                        "SELECT custkey, avg_price, first_down FROM orders MATCH_RECOGNIZE(" +
                                "PARTITION BY custkey ORDER BY orderdate, orderkey " +
                                "MEASURES avg(u.totalprice) AS avg_price, FIRST(down.orderkey) AS first_down " +
                                "ONE ROW PER MATCH AFTER MATCH SKIP TO LAST up PATTERN (down+ up+) SUBSET u = (down, up) " +
                                "DEFINE down AS totalprice < PREV(totalprice), up AS totalprice > PREV(totalprice))")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("WindowOperator")
                        .runsOnV2("WindowOperator")
                        .build(),
                statement("pattern_skip_to_first_row", WINDOW,
                        "SELECT * FROM (VALUES (1, 10), (2, 20), (3, 30)) t(id, v) MATCH_RECOGNIZE(" +
                                "ORDER BY id MEASURES MATCH_NUMBER() AS mn ONE ROW PER MATCH AFTER MATCH SKIP TO FIRST a PATTERN (a b) DEFINE b AS v > PREV(v))")
                        .fails(GENERIC_USER_ERROR)
                        .runsOnV2("WindowOperator")
                        .build(),
                patternEmptyRow("pattern_empty_show", "ALL ROWS PER MATCH SHOW EMPTY MATCHES", "up*"),
                patternEmptyRow("pattern_empty_omit", "ALL ROWS PER MATCH OMIT EMPTY MATCHES", "up*"),
                patternEmptyRow("pattern_unmatched_rows", "ALL ROWS PER MATCH WITH UNMATCHED ROWS", "up+"),
                patternEmptyRow("pattern_empty_one_row", "ONE ROW PER MATCH", "up*"),
                statement("pattern_exclusion", WINDOW,
                        "SELECT id, v, mn, cnt FROM (VALUES (1, 30), (2, 20), (3, 10), (4, 25)) t(id, v) MATCH_RECOGNIZE(" +
                                "ORDER BY id MEASURES MATCH_NUMBER() AS mn, FINAL count(*) AS cnt ALL ROWS PER MATCH PATTERN (a {- down+ -} up) " +
                                "DEFINE down AS v < PREV(v), up AS v > PREV(v))")
                        .operators("WindowOperator")
                        .runsOnV2("WindowOperator")
                        .build(),
                statement("global_pattern_recognition", WINDOW,
                        "SELECT mn, cnt FROM orders MATCH_RECOGNIZE(" +
                                "ORDER BY orderkey MEASURES MATCH_NUMBER() AS mn, count(*) AS cnt ONE ROW PER MATCH AFTER MATCH SKIP PAST LAST ROW PATTERN (a b+) " +
                                "DEFINE b AS totalprice > PREV(totalprice))")
                        .operators("WindowOperator")
                        .runsOnV2("WindowOperator")
                        .build(),
                statement("global_pattern_union_all_rows", WINDOW,
                        "SELECT count() FROM (SELECT * FROM orders UNION ALL SELECT * FROM orders) big_input MATCH_RECOGNIZE(" +
                                "MEASURES CLASSIFIER() AS classy ALL ROWS PER MATCH PATTERN (A*) DEFINE A AS true)")
                        .operators("WindowOperator")
                        .runsOnV2("WindowOperator")
                        .build(),
                statement("global_pattern_union_unsuccessful", WINDOW,
                        "SELECT match FROM (SELECT * FROM orders WHERE orderkey <= 200 UNION ALL SELECT * FROM orders WHERE orderkey <= 200) big_input MATCH_RECOGNIZE(" +
                                "MEASURES MATCH_NUMBER() AS match ONE ROW PER MATCH PATTERN (^(A+)+B$) DEFINE A AS true, B AS false)")
                        .operators("WindowOperator")
                        .runsOnV2("WindowOperator")
                        .build(),
                statement("pattern_in_window", WINDOW,
                        "SELECT orderkey, m OVER w, count(*) OVER w, sum(totalprice) OVER w FROM orders " +
                                "WINDOW w AS (PARTITION BY custkey ORDER BY orderdate, orderkey MEASURES count(*) AS m " +
                                "ROWS BETWEEN CURRENT ROW AND 3 FOLLOWING AFTER MATCH SKIP PAST LAST ROW SEEK PATTERN (up+) DEFINE up AS totalprice > PREV(totalprice))")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("WindowOperator")
                        .runsOnV2("WindowOperator")
                        .build(),
                statement("spilled_pattern_recognition", WINDOW,
                        "SELECT orderstatus, orderdate, orderkey, c, mn, rsum, fsum, ucnt FROM orders MATCH_RECOGNIZE(" +
                                "PARTITION BY orderstatus ORDER BY orderdate, orderkey " +
                                "MEASURES CLASSIFIER() AS c, MATCH_NUMBER() AS mn, RUNNING sum(totalprice) AS rsum, FINAL sum(totalprice) AS fsum, count(up.*) AS ucnt " +
                                "ALL ROWS PER MATCH AFTER MATCH SKIP TO NEXT ROW PATTERN (down+ up+) " +
                                "DEFINE down AS totalprice < PREV(totalprice), up AS totalprice > PREV(totalprice))")
                        .session(SPILL_ENABLED, "true")
                        .operators("WindowOperator")
                        .runsOnV2("TableScanBatchSource", "WindowOperator")
                        .build(),
                statement("spilled_window", WINDOW, "SELECT orderkey, rank() OVER (PARTITION BY orderstatus ORDER BY totalprice, orderkey) FROM orders")
                        .session(SPILL_ENABLED, "true")
                        .operators("WindowOperator")
                        // V2 ranks where the window may spill
                        .runsOnV2("TableScanBatchSource", "WindowOperator")
                        .build(),

                // Exchanges
                statement("local_exchange", EXCHANGE, "SELECT * FROM (VALUES 1, 2) t(x) UNION ALL SELECT * FROM (VALUES 3) u(x)")
                        .operators("LocalExchangeSinkOperator", "LocalExchangeSourceOperator")
                        .runsOnV2("ValuesSource", "LocalExchangeSink", "LocalExchangeSource", "TaskOutputSink")
                        .build(),
                statement("limit_over_local_exchange", EXCHANGE, "SELECT x FROM (SELECT * FROM (VALUES 1, 2) t(x) UNION ALL SELECT * FROM (VALUES 3) u(x)) LIMIT 2")
                        .drawnFrom("VALUES 1, 2, 3")
                        .operators("LimitOperator", "LocalExchangeSourceOperator")
                        .runsOnV2("LimitOperator", "LocalExchangeSink", "LocalExchangeSource")
                        .stopsEarly()
                        .build(),
                statement("task_retries", EXCHANGE, "VALUES (1), (2), (3)")
                        .session("retry_policy", "TASK")
                        .operators("ValuesOperator", "TaskOutputOperator")
                        .runsOnV2("ValuesSource", "TaskOutputSink")
                        .build(),
                // A query retry gathers the partial counts of the scans
                statement("query_retry_gather", EXCHANGE, "SELECT count(*), sum(totalprice) FROM orders")
                        .session("retry_policy", "QUERY")
                        .operators("AggregationOperator", "ExchangeOperator")
                        .runsOnV2("TableScanBatchSource", "GlobalAggregationOperator", "RemoteExchangeSource", "TaskOutputSink")
                        .build(),
                // A query retry hashes the grouped partial counts to the final aggregation
                statement("query_retry_repartition", EXCHANGE, "SELECT orderstatus, count(*), sum(orderkey) FROM orders GROUP BY orderstatus")
                        .session("retry_policy", "QUERY")
                        .operators("PartitionedOutputOperator", "ExchangeOperator")
                        .runsOnV2("TableScanBatchSource", "HashAggregationOperator", "PartitionedOutputSink", "RemoteExchangeSource", "TaskOutputSink")
                        .build(),
                // A task retry spools the partial counts of the scans, and the final task reads them
                statement("task_retry_gather", EXCHANGE, "SELECT count(*), sum(totalprice) FROM orders")
                        .session("retry_policy", "TASK")
                        .session("fault_tolerant_execution_task_memory", "1GB")
                        .operators("AggregationOperator", "ExchangeOperator")
                        .runsOnV2("TableScanBatchSource", "GlobalAggregationOperator", "RemoteExchangeSource", "TaskOutputSink")
                        .build(),
                // A task retry spools the grouped partial counts in hash partitions for the final aggregation
                statement("task_retry_repartition", EXCHANGE, "SELECT orderstatus, count(*), sum(orderkey) FROM orders GROUP BY orderstatus")
                        .session("retry_policy", "TASK")
                        .session("fault_tolerant_execution_task_memory", "1GB")
                        .operators("PartitionedOutputOperator", "ExchangeOperator")
                        .runsOnV2("TableScanBatchSource", "HashAggregationOperator", "PartitionedOutputSink", "RemoteExchangeSource", "TaskOutputSink")
                        .build(),

                // Writes and specialized execution
                statement("create_table_as", WRITE_AND_SPECIALIZED, "CREATE TABLE ${target} AS SELECT nationkey, name, regionkey FROM nation")
                        .writes("memory.default")
                        .effect("SELECT * FROM ${target}")
                        .operators("TableWriterOperator", "TableFinishOperator", "DevNullOperator")
                        .unstableParallelism()
                        .build(),
                statement("insert", WRITE_AND_SPECIALIZED, "INSERT INTO ${target} SELECT orderkey, orderstatus FROM orders WHERE orderkey < 1000")
                        .writes("memory.default")
                        .setup("CREATE TABLE ${target} (orderkey bigint, orderstatus varchar(1))")
                        .effect("SELECT * FROM ${target}")
                        .operators("TableWriterOperator", "TableFinishOperator")
                        .unstableParallelism()
                        .build(),
                // Under task retries the writers spool their fragments, and the coordinator finishes the write from them
                statement("task_retry_create_table_as", WRITE_AND_SPECIALIZED, "CREATE TABLE ${target} AS SELECT nationkey, name, regionkey FROM nation")
                        .session("retry_policy", "TASK")
                        .session("fault_tolerant_execution_task_memory", "1GB")
                        .writes("memory.default")
                        .effect("SELECT * FROM ${target}")
                        .operators("TableWriterOperator", "TableFinishOperator", "DevNullOperator")
                        .runsOnV2("TableWriterOperator", "TableFinishOperator")
                        .unstableParallelism()
                        .build(),
                statement("task_retry_insert", WRITE_AND_SPECIALIZED, "INSERT INTO ${target} SELECT orderkey, orderstatus FROM orders WHERE orderkey < 1000")
                        .session("retry_policy", "TASK")
                        .session("fault_tolerant_execution_task_memory", "1GB")
                        .writes("memory.default")
                        .setup("CREATE TABLE ${target} (orderkey bigint, orderstatus varchar(1))")
                        .effect("SELECT * FROM ${target}")
                        .operators("TableWriterOperator", "TableFinishOperator")
                        .runsOnV2("TableWriterOperator", "TableFinishOperator")
                        .unstableParallelism()
                        .build(),
                statement("analyze", WRITE_AND_SPECIALIZED, "ANALYZE ${target}")
                        .writes("blackhole.default")
                        .setup("CREATE TABLE ${target} (key bigint) WITH (split_count = 1, pages_per_split = 1, rows_per_page = 5)")
                        .operators("StatisticsWriterOperator")
                        .runsOnV2("StatisticsWriterOperator")
                        .unstableParallelism()
                        .build(),
                // Iceberg drops the data files of a partition through its metadata alone
                statement("iceberg_partition_delete", WRITE_AND_SPECIALIZED, "DELETE FROM ${target} WHERE status = 'F'")
                        .writes("iceberg.default")
                        .setup("CREATE TABLE ${target} WITH (partitioning = ARRAY['status']) AS SELECT * FROM (VALUES (1, 'F'), (2, 'O'), (3, 'F')) t(key, status)")
                        .effect(ICEBERG_EFFECT)
                        .operators("TableMutationOperator")
                        .runsOnV2("TableMutationSource")
                        .build(),
                // A predicate on a data column deletes single rows of a file
                oneWriterIcebergWrite("iceberg_delete", "DELETE FROM ${target} WHERE key = 2")
                        .setup("CREATE TABLE ${target} AS SELECT * FROM (VALUES (1, 'F'), (2, 'O'), (3, 'F')) t(key, status)")
                        .operators("MergeWriterOperator", "TableFinishOperator")
                        .runsOnV2("MergeWriterOperator", "TableFinishOperator")
                        .build(),
                // Each updated row is deleted and inserted again
                oneWriterIcebergWrite("iceberg_update", "UPDATE ${target} SET status = 'X' WHERE key = 2")
                        .setup("CREATE TABLE ${target} AS SELECT * FROM (VALUES (1, 'F'), (2, 'O'), (3, 'F')) t(key, status)")
                        .operators("MergeProcessorOperator", "MergeWriterOperator", "TableFinishOperator")
                        .runsOnV2("MergeProcessorOperator", "MergeWriterOperator", "TableFinishOperator")
                        .build(),
                oneWriterIcebergWrite("iceberg_merge", ICEBERG_MERGE)
                        .setup("CREATE TABLE ${target} AS SELECT * FROM (VALUES (1, 'F'), (2, 'O'), (3, 'F')) t(key, status)")
                        .operators("MergeProcessorOperator", "MergeWriterOperator", "TableFinishOperator")
                        .runsOnV2("HashJoinOperator", "LookupOuterSource", "MergeProcessorOperator", "MergeWriterOperator", "TableFinishOperator")
                        .build(),
                // The changes route to the writer of their partition, and an update moves a row to another partition
                oneWriterIcebergWrite("iceberg_partitioned_merge", ICEBERG_MERGE)
                        .setup("CREATE TABLE ${target} WITH (partitioning = ARRAY['status']) AS SELECT * FROM (VALUES (1, 'F'), (2, 'O'), (3, 'F')) t(key, status)")
                        .operators("MergeProcessorOperator", "MergeWriterOperator", "TableFinishOperator")
                        .runsOnV2("HashJoinOperator", "LookupOuterSource", "MergeProcessorOperator", "MergeWriterOperator", "TableFinishOperator")
                        .build(),
                // Deletes a matched row and inserts an unmatched one on a VARCHAR key. One writer adds the one new row.
                oneWriterIcebergWrite("iceberg_varchar_merge", "MERGE INTO ${target} t USING (VALUES ('two', 'D'), ('four', 'I')) s(key, status) ON t.key = s.key WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT VALUES (s.key, s.status)")
                        .setup("CREATE TABLE ${target} AS SELECT * FROM (VALUES ('one', 'F'), ('two', 'O'), ('three', 'F')) t(key, status)")
                        .operators("MergeProcessorOperator", "MergeWriterOperator", "TableFinishOperator")
                        .runsOnV2("HashJoinOperator", "LookupOuterSource", "MergeProcessorOperator", "MergeWriterOperator", "TableFinishOperator")
                        .build(),
                // Two source rows match one target row, which fails the statement and changes nothing
                statement("iceberg_merge_multiple_matches", WRITE_AND_SPECIALIZED, "MERGE INTO ${target} t USING (VALUES (1, 'A'), (1, 'B')) s(key, status) ON t.key = s.key WHEN MATCHED THEN UPDATE SET status = s.status")
                        .writes("iceberg.default")
                        .setup("CREATE TABLE ${target} AS SELECT * FROM (VALUES (1, 'F'), (2, 'O'), (3, 'F')) t(key, status)")
                        .effect(ICEBERG_EFFECT)
                        .fails(MERGE_TARGET_ROW_MULTIPLE_MATCHES)
                        .operators("MarkDistinctOperator", "MergeProcessorOperator")
                        .runsOnV2("HashJoinOperator", "MarkDistinctOperator", "MergeProcessorOperator")
                        .build(),
                // Rewrites the files of three appends into one, and reports the files it rewrote and added
                oneWriterIcebergWrite("iceberg_optimize", "ALTER TABLE ${target} EXECUTE optimize")
                        .setup("CREATE TABLE ${target} AS SELECT * FROM (VALUES (1, 'F')) t(key, status)", "INSERT INTO ${target} VALUES (2, 'O')", "INSERT INTO ${target} VALUES (3, 'F')")
                        .operators("TableWriterOperator", "TableFinishOperator")
                        .runsOnV2("TableWriterOperator", "TableFinishOperator")
                        .build(),
                // Rewrites the two files of each partition into one, writing each partition in one writer
                oneWriterIcebergWrite("iceberg_partitioned_optimize", "ALTER TABLE ${target} EXECUTE optimize")
                        .setup("CREATE TABLE ${target} WITH (partitioning = ARRAY['status']) AS SELECT * FROM (VALUES (1, 'F'), (2, 'O')) t(key, status)", "INSERT INTO ${target} VALUES (3, 'F'), (4, 'O')")
                        .operators("TableWriterOperator", "TableFinishOperator")
                        .runsOnV2("TableWriterOperator", "TableFinishOperator")
                        .build(),
                // Rewrites the manifests of two appends into one, and reports what it rewrote
                statement("iceberg_optimize_manifests", WRITE_AND_SPECIALIZED, "ALTER TABLE ${target} EXECUTE optimize_manifests")
                        .writes("iceberg.default")
                        .setup("CREATE TABLE ${target} AS SELECT * FROM (VALUES (1, 'F')) t(key, status)", "INSERT INTO ${target} VALUES (2, 'O')")
                        .effect(ICEBERG_EFFECT)
                        .operators("SimpleTableExecuteOperator")
                        .runsOnV2("SimpleTableExecuteSource")
                        .build(),
                // No snapshot is old enough to expire, and the procedure reports nothing
                statement("iceberg_expire_snapshots", WRITE_AND_SPECIALIZED, "ALTER TABLE ${target} EXECUTE expire_snapshots(retention_threshold => '7d')")
                        .writes("iceberg.default")
                        .setup("CREATE TABLE ${target} AS SELECT * FROM (VALUES (1, 'F')) t(key, status)", "INSERT INTO ${target} VALUES (2, 'O')")
                        .effect(ICEBERG_EFFECT)
                        .operators("SimpleTableExecuteOperator")
                        .runsOnV2("SimpleTableExecuteSource")
                        .build(),
                // The distinct value counts the write collected are dropped, so only ANALYZE computes them
                statement("iceberg_analyze", WRITE_AND_SPECIALIZED, "ANALYZE ${target}")
                        .writes("iceberg.default")
                        .setup("CREATE TABLE ${target} AS SELECT nationkey, name, regionkey FROM nation", "ALTER TABLE ${target} EXECUTE drop_extended_stats")
                        .statistics()
                        .operators("StatisticsWriterOperator")
                        .runsOnV2("TableScanBatchSource", "StatisticsWriterOperator")
                        .build(),
                statement("explain_analyze", WRITE_AND_SPECIALIZED, "EXPLAIN ANALYZE SELECT count(*) FROM nation")
                        .incomparableResult()
                        .operators("ExplainAnalyzeOperator")
                        .runsOnV2("ExplainAnalyzeOperator")
                        .build(),
                statement("leaf_table_function", WRITE_AND_SPECIALIZED, "SELECT count(*), sum(x) FROM TABLE(sequence(start => 1, stop => 10000)) t(x)")
                        .operators("LeafTableFunctionOperator")
                        .runsOnV2("LeafTableFunctionSource")
                        .build(),
                statement("leaf_table_function_splits", WRITE_AND_SPECIALIZED, "SELECT count(*), sum(x) FROM TABLE(sequence(start => 1, stop => 2500000)) t(x)")
                        .operators("LeafTableFunctionOperator")
                        .runsOnV2("LeafTableFunctionSource")
                        .build(),
                statement("table_function", WRITE_AND_SPECIALIZED, "SELECT count(*), sum(nationkey) FROM TABLE(mock.system.identity_function(input => TABLE(nation)))")
                        .operators("TableFunctionOperator")
                        .runsOnV2("TableFunctionOperator")
                        .build(),
                statement("table_function_partitioned", WRITE_AND_SPECIALIZED, "SELECT * FROM TABLE(mock.system.identity_function(input => TABLE(nation) PARTITION BY regionkey ORDER BY nationkey))")
                        .operators("TableFunctionOperator")
                        .runsOnV2("TableFunctionOperator")
                        .build(),
                statement("table_function_pruned_partitions", WRITE_AND_SPECIALIZED, "SELECT count(*), sum(totalprice) FROM TABLE(mock.system.identity_function(input => TABLE(orders) PARTITION BY orderstatus PRUNE WHEN EMPTY))")
                        .session(TASK_CONCURRENCY, "4")
                        .operators("TableFunctionOperator")
                        .runsOnV2("TableFunctionOperator", "LocalExchangeSource")
                        .build(),
                statement("table_function_keep_when_empty", WRITE_AND_SPECIALIZED, "SELECT got_input FROM TABLE(mock.system.test_input(input => TABLE(SELECT * FROM nation WHERE nationkey > 100)))")
                        .operators("TableFunctionOperator")
                        .runsOnV2("TableFunctionOperator")
                        .build(),
                statement("table_function_prune_when_empty", WRITE_AND_SPECIALIZED, "SELECT got_input FROM TABLE(mock.system.test_input(input => TABLE(SELECT * FROM nation WHERE nationkey > 100) PRUNE WHEN EMPTY))")
                        .operators("TableFunctionOperator")
                        .runsOnV2("TableFunctionOperator")
                        .build(),
                statement("table_function_pass_through", WRITE_AND_SPECIALIZED, "SELECT * FROM TABLE(mock.system.identity_pass_through_function(input => TABLE(nation)))")
                        .operators("TableFunctionOperator")
                        .runsOnV2("TableFunctionOperator")
                        .build(),
                statement("json_table", WRITE_AND_SPECIALIZED, "SELECT n.nationkey, j.v FROM nation n, JSON_TABLE(format('[%s, %s]', n.nationkey, n.regionkey), 'lax $[*]' COLUMNS(v bigint PATH 'lax $')) j")
                        .operators("TableFunctionOperator")
                        .runsOnV2("TableFunctionOperator")
                        .build(),
                statement("table_function_copartitioned", WRITE_AND_SPECIALIZED, "SELECT * FROM TABLE(mock.system.pass_through(TABLE(nation) n PARTITION BY regionkey ORDER BY name, TABLE(region) r PARTITION BY regionkey ORDER BY name COPARTITION (n, r)))")
                        .operators("TableFunctionOperator")
                        .runsOnV2("TableFunctionOperator")
                        .build(),
                statement("spilled_table_function", WRITE_AND_SPECIALIZED, "SELECT count(*), sum(nationkey) FROM TABLE(mock.system.identity_function(input => TABLE(nation)))")
                        .session(SPILL_ENABLED, "true")
                        .operators("TableFunctionOperator")
                        .runsOnV2("TableFunctionOperator")
                        .build());
    }

    private static List<QualificationCase> allCases()
    {
        return ImmutableList.<QualificationCase>builder()
                .addAll(cases())
                .addAll(ROUTE_CASES)
                // Witnessed with spooled output in TestEngineParityControls
                .addAll(TestEngineParityControls.SPOOLED_CASES)
                .build();
    }

    @Test
    public void testWitnessesCoverEveryOperator()
    {
        assertThat(cases()).doesNotContainAnyElementsOf(ROUTE_CASES);
        List<QualificationCase> all = allCases();
        assertThat(all.stream().map(QualificationCase::name)).doesNotHaveDuplicates();

        Set<String> witnessed = all.stream()
                .flatMap(testCase -> testCase.operators().stream())
                .collect(toImmutableSet());
        Set<String> inventory = OPERATORS.stream()
                .map(ExecutionRouteInventory.OperatorRoute::operatorType)
                .collect(toImmutableSet());

        assertThat(witnessed).doesNotContainAnyElementsOf(UNREACHED);
        assertEqualsIgnoreOrder(Sets.union(witnessed, UNREACHED), inventory, "Witnessed and unreached operators");

        // Every V2 binding of a route the inventory declares runnable on V2 has a case that proves a V2 driver bound it
        Set<String> witnessedOnV2 = all.stream()
                .flatMap(testCase -> testCase.runsOnV2().stream())
                .collect(toImmutableSet());
        assertEqualsIgnoreOrder(
                witnessedOnV2,
                V2_BINDINGS.keySet().stream()
                        .filter(ExecutionEvidence::runsOnV2)
                        .collect(toImmutableSet()),
                "V2 bindings witnessed");
        assertEqualsIgnoreOrder(
                all.stream().flatMap(testCase -> testCase.family().stream()).collect(toImmutableSet()),
                ImmutableSet.copyOf(OperatorFamily.values()),
                "Families with a case");
    }

    @Test
    public void testDisabledRunIsNotV2()
    {
        QualificationCase values = statement("values_disabled", SCAN_AND_PROJECTION, "VALUES (1), (2), (3)").build();
        ExecutionRoute route = parity.run(values, EngineParity.Engine.STOCK).route();

        assertThat(violations(route, disabled())).isEmpty();
        assertThat(violations(route, fromInventory()))
                .anySatisfy(violation -> assertThat(violation).contains("expected V2 selection, found stock"));
    }

    @Test
    public void testSelectionAloneIsNotEvidence()
    {
        QualificationCase values = statement("values_selected", SCAN_AND_PROJECTION, "VALUES (1), (2), (3)").build();
        Comparison comparison = parity.assertParity(values);
        ExecutionRoute route = comparison.v2().route();
        assertThat(violations(route, fromInventory())).isEmpty();

        // The same task selection with the driver entries removed must not pass
        List<TaskRoute> withoutEntries = route.tasks().stream()
                .map(task -> new TaskRoute(task.taskId(), task.state(), task.output(), task.pipelines().stream()
                        .map(pipeline -> new PipelineRoute(pipeline.pipelineId(), pipeline.totalDrivers(), pipeline.queuedDrivers(), pipeline.runningDrivers(), pipeline.completedDrivers(), pipeline.operators(), pipeline.span()
                                .map(span -> new SpanView(span.name(), span.attributes(), ImmutableList.of()))))
                        .collect(toImmutableList()), task.end(), task.span()))
                .collect(toImmutableList());
        assertThat(violations(new ExecutionRoute(route.queryId(), withoutEntries, route.unmatchedEvidence()), fromInventory()))
                .anySatisfy(violation -> assertThat(violation).contains("V2 driver entries"));
    }

    @Test
    public void testStreamingAggregationRoute()
    {
        Comparison comparison = parity.assertParity(STREAMING_AGGREGATION);
        for (Outcome outcome : ImmutableList.of(comparison.stock(), comparison.v2())) {
            boolean v2 = outcome == comparison.v2();
            assertThat(outcome.route().tasks())
                    .describedAs("streaming aggregation tasks of %s%n%s", outcome.queryId(), describe(outcome.route()))
                    .filteredOn(task -> pipelines(task).stream().anyMatch(operators -> operators.contains("StreamingAggregationOperator")))
                    .isNotEmpty()
                    .allSatisfy(task -> {
                        assertThat(task.engine()).contains(v2 ? "v2" : "stock");
                        assertThat(pipelines(task)).anySatisfy(operators -> assertThat(operators).contains("AssignUniqueIdOperator"));
                        if (v2) {
                            // V2 aggregates each unique id's rows in the driver that assigned the id, right after the join probe
                            assertThat(pipelines(task)).anySatisfy(operators ->
                                    assertThat(operators).containsSequence("AssignUniqueIdOperator", "HashJoinOperator", "StreamingAggregationOperator"));
                        }
                    });
        }
    }

    @Test
    public void testGroupIdRoute()
    {
        Comparison comparison = parity.assertParity(GROUP_ID);
        for (Outcome outcome : ImmutableList.of(comparison.stock(), comparison.v2())) {
            String route = describe(outcome.route());
            List<StageInfo> stages = stages(outcome);
            assertThat(stages).describedAs(route).hasSize(2);
            StageInfo scan = getOnlyElement(stages.stream().filter(stage -> stage.plan().isLeaf()).toList());
            StageInfo grouped = getOnlyElement(stages.stream().filter(stage -> !stage.plan().isLeaf()).toList());
            assertGroupingSetCounts(scan.plan(), grouped.plan());

            assertThat(pipelineDrivers(outcome, scan)).describedAs(route).containsExactly(96);
            assertThat(tasks(outcome, scan)).describedAs(route).hasSize(3).allSatisfy(task ->
                    assertThat(getOnlyElement(pipelines(task))).containsSequence("GroupIdOperator", "HashAggregationOperator"));
            assertThat(tasks(outcome, grouped)).describedAs(route).hasSize(3).allSatisfy(task ->
                    assertThat(task.pipelines()).extracting(PipelineRoute::totalDrivers).containsExactly(4, 4));
            assertThat(outcome.route().tasks().stream().flatMap(task -> task.pipelines().stream()))
                    .describedAs(route)
                    .allMatch(pipeline -> pipeline.completedDrivers() == pipeline.totalDrivers());

            // Adaptive aggregation can vary the number of states. Each arm must merge every state it sent.
            assertThat(operatorRows(outcome, scan, "GroupIdOperator")).describedAs(route).containsExactly(15_000L, 45_000L);
            List<Long> partial = operatorRows(outcome, scan, "HashAggregationOperator");
            assertThat(partial.getFirst()).describedAs(route).isEqualTo(45_000L);
            assertThat(partial.getLast()).describedAs(route).isPositive();
            assertThat(operatorRows(outcome, grouped, "HashAggregationOperator")).describedAs(route).containsExactly(partial.getLast(), 9L);

            assertGroupingSetRows(outcome.result().orElseThrow().getMaterializedRows());
        }

        Outcome v2 = comparison.v2();
        assertExactRoute(v2.queryId().toString(), v2, ImmutableMap.of());
        assertThat(v2.route().tasks()).describedAs(describe(v2.route())).allSatisfy(task -> {
            if (task.output().orElseThrow().equals(FIXED_HASH_DISTRIBUTION)) {
                assertThat(pipelines(task)).containsExactly(ImmutableList.of("TableScanBatchSource", "GroupIdOperator", "HashAggregationOperator", "PartitionedOutputSink"));
            }
            else {
                assertThat(pipelines(task)).containsExactly(
                        ImmutableList.of("RemoteExchangeSource", "LocalExchangeSink"),
                        ImmutableList.of("LocalExchangeSource", "HashAggregationOperator", "ProjectOperator", "TaskOutputSink"));
            }
        });

        QualificationCase filteredGroupId = statement(
                "group_id_filtered",
                SIMPLE,
                "SELECT orderstatus, orderpriority, count(*) FROM orders WHERE orderkey % 3 <> 0 GROUP BY GROUPING SETS ((orderstatus), (orderpriority), ())")
                .operators("GroupIdOperator", "HashAggregationOperator")
                .runsOnV2("TableScanBatchSource", "FilterOperator", "GroupIdOperator", "HashAggregationOperator")
                .build();
        Outcome filtered = parity.assertParity(filteredGroupId).v2();
        StageInfo filteredScan = getOnlyElement(stages(filtered).stream().filter(stage -> stage.plan().isLeaf()).toList());
        List<Long> groupIdRows = operatorRows(filtered, filteredScan, "GroupIdOperator");
        assertThat(groupIdRows.getFirst()).isPositive();
        assertThat(groupIdRows.getLast()).isEqualTo(groupIdRows.getFirst() * 3L);
        assertExactRoute(filtered.queryId().toString(), filtered, ImmutableMap.of());
        assertThat(tasks(filtered, filteredScan)).hasSize(3).allSatisfy(task -> {
            assertThat(pipelines(task)).containsExactly(ImmutableList.of("TableScanBatchSource", "FilterOperator", "ProjectOperator", "GroupIdOperator", "HashAggregationOperator", "PartitionedOutputSink"));
            assertThat(task.pipelines()).singleElement().satisfies(pipeline ->
                    assertThat(pipeline.driverStartedEvents()).isPositive().isEqualTo(pipeline.totalDrivers()));
        });
    }

    private static void assertGroupingSetRows(List<MaterializedRow> rows)
    {
        assertThat(rows).filteredOn(row -> row.getField(1) == null).satisfiesExactlyInAnyOrder(
                row -> assertThat(row.getFields()).containsExactly("F", null, 7304L),
                row -> assertThat(row.getFields()).containsExactly("O", null, 7333L),
                row -> assertThat(row.getFields()).containsExactly("P", null, 363L),
                row -> assertThat(row.getFields()).containsExactly(null, null, 15_000L));
        List<MaterializedRow> priorities = rows.stream().filter(row -> row.getField(1) != null).toList();
        assertThat(priorities)
                .allSatisfy(row -> assertThat(row.getField(0)).isNull())
                .extracting(row -> row.getField(1))
                .containsExactlyInAnyOrder("1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW");
        assertThat(priorities.stream().mapToLong(row -> (long) row.getField(2)).sum()).isEqualTo(15_000L);
    }

    private static void assertGroupingSetCounts(PlanFragment scan, PlanFragment grouped)
    {
        var partial = (AggregationNode) scan.getRoot();
        var groups = (GroupIdNode) partial.getSource();
        var keys = partial.getGroupingKeys();
        assertThat(keys).hasSize(3);
        assertThat(groups.getGroupingSets()).containsExactly(ImmutableList.of(keys.getFirst()), ImmutableList.of(keys.get(1)), ImmutableList.of());
        assertThat(groups.getGroupIdSymbol()).isEqualTo(keys.getLast());
        assertThat(partial.getGroupIdSymbol()).contains(groups.getGroupIdSymbol());
        assertThat(partial.getStep()).isEqualTo(PARTIAL);
        assertThat(partial.getGlobalGroupingSets()).containsExactly(2);
        assertThat(partial.hasDefaultOutput()).isTrue();
        var count = getOnlyElement(partial.getAggregations().entrySet());
        assertThat(count.getValue().getResolvedFunction().name()).isEqualTo(builtinFunctionName("count"));
        assertThat(count.getValue().getArguments()).isEmpty();

        var aggregation = (AggregationNode) searchFrom(grouped.getRoot()).whereIsInstanceOfAny(AggregationNode.class).findOnlyElement();
        assertThat(aggregation.getStep()).isEqualTo(FINAL);
        assertThat(aggregation.hasDefaultOutput()).isFalse();
        assertThat(aggregation.getGroupingSetCount()).isEqualTo(3);
        assertThat(aggregation.getGlobalGroupingSets()).containsExactly(2);
        assertThat(aggregation.getGroupingKeys()).isEqualTo(keys);
        assertThat(aggregation.getGroupIdSymbol()).contains(groups.getGroupIdSymbol());
        var merge = getOnlyElement(aggregation.getAggregations().values());
        assertThat(merge.getResolvedFunction()).isEqualTo(count.getValue().getResolvedFunction());
        assertThat(merge.getArguments()).containsExactly(count.getKey().toSymbolReference());

        Partitioning hash = Partitioning.create(FIXED_HASH_DISTRIBUTION, keys);
        assertThat(scan.getOutputPartitioningScheme().getPartitioning()).isEqualTo(hash);
        assertThat(grouped.getPartitioning()).isEqualTo(FIXED_HASH_DISTRIBUTION);
        var local = (ExchangeNode) aggregation.getSource();
        assertThat(local.getScope()).isEqualTo(LOCAL);
        assertThat(local.getType()).isEqualTo(REPARTITION);
        assertThat(local.getPartitioningScheme().getPartitioning()).isEqualTo(hash);
        assertThat(getOnlyElement(local.getSources())).isInstanceOfSatisfying(RemoteSourceNode.class, remote ->
                assertThat(remote.getExchangeType()).isEqualTo(REPARTITION));
    }

    @Test
    public void testGroupIdExpansionRoute()
    {
        Outcome v2 = parity.assertParity(GROUP_ID_EXPANSION).v2();
        List<StageInfo> stages = stages(v2);
        assertThat(stages).hasSize(2);
        StageInfo scan = getOnlyElement(stages.stream().filter(stage -> stage.plan().isLeaf()).toList());
        StageInfo grouped = getOnlyElement(stages.stream().filter(stage -> !stage.plan().isLeaf()).toList());
        assertExactRoute(v2.queryId().toString(), v2, ImmutableMap.of());
        assertThat(tasks(v2, scan)).hasSize(3).allSatisfy(task -> {
            assertThat(pipelines(task)).containsExactly(ImmutableList.of("TableScanBatchSource", "GroupIdOperator", "PartitionedOutputSink"));
            assertThat(task.pipelines()).singleElement().satisfies(pipeline ->
                    assertThat(pipeline.driverStartedEvents()).isPositive().isEqualTo(pipeline.totalDrivers()));
        });
        assertThat(pipelineDrivers(v2, scan)).containsExactly(96);
        assertThat(operatorRows(v2, scan, "GroupIdOperator")).containsExactly(15_000L, 30_000L);
        var single = (AggregationNode) searchFrom(grouped.plan().getRoot()).whereIsInstanceOfAny(AggregationNode.class).findOnlyElement();
        assertThat(single.getStep()).isEqualTo(AggregationNode.Step.SINGLE);
        assertThat(tasks(v2, grouped)).hasSize(3);
        assertThat(operatorRows(v2, grouped, "HashAggregationOperator")).containsExactly(30_000L, 8L);
    }

    @Test
    public void testGroupedAggregationRoute()
    {
        Comparison comparison = parity.assertParity(GROUPED_AGGREGATION);
        String plan = distributedPlan(GROUPED_AGGREGATION);
        List<StageInfo> stages = stages(comparison.stock());
        assertThat(stages).describedAs(plan).hasSize(2);

        // The scan stage filters and projects what the connector cannot, aggregates partially and repartitions by the key
        StageInfo scan = getOnlyElement(stages.stream().filter(stage -> !stage.plan().getPartitionedSources().isEmpty()).toList());
        assertThat(searchFrom(scan.plan().getRoot()).whereIsInstanceOfAny(FilterNode.class).matches()).describedAs(plan).isTrue();
        assertThat(searchFrom(scan.plan().getRoot()).where(node -> node instanceof ProjectNode project && !project.isIdentity()).matches()).describedAs(plan).isTrue();
        assertThat(aggregationSteps(scan.plan())).describedAs(plan).containsExactly(PARTIAL);
        assertThat(scan.plan().getOutputPartitioningScheme().getPartitioning().getHandle()).describedAs(plan).isEqualTo(FIXED_HASH_DISTRIBUTION);
        assertThat(scan.tasks()).describedAs(plan).allSatisfy(task -> assertThat(task.stats().totalDrivers()).isGreaterThan(1));
        assertThat(pipelines(comparison.stock(), scan)).describedAs(plan).containsExactly(
                ImmutableList.of("ScanFilterAndProjectOperator", "HashAggregationOperator", "PartitionedOutputOperator"));
        assertThat(pipelines(comparison.v2(), scan)).describedAs(plan).containsExactly(
                ImmutableList.of("TableScanBatchSource", "FilterOperator", "ProjectOperator", "HashAggregationOperator", "PartitionedOutputSink"));

        // The scan reads every row, and the filter after it passes on only those stock's fused operator passes on
        List<Long> sourceRows = scanRows(comparison.v2(), scan);
        assertThat(sourceRows).isEqualTo(sourceRows(comparison.stock(), scan));
        assertThat(sourceRows.getFirst()).isGreaterThan(sourceRows.getLast());

        // Each task of the output stage reads its partition through a local exchange, aggregates it and sends it to the client
        StageInfo grouped = getOnlyElement(stages.stream().filter(stage -> stage.plan().getRoot() instanceof OutputNode).toList());
        assertThat(aggregationSteps(grouped.plan())).describedAs(plan).containsExactly(FINAL);
        assertThat(remoteSources(grouped.plan())).describedAs(plan).containsExactly(REPARTITION);
        assertThat(searchFrom(grouped.plan().getRoot()).where(node -> node instanceof ExchangeNode exchange && exchange.getScope() == LOCAL).matches()).describedAs(plan).isTrue();
        assertThat(grouped.plan().getPartitioning()).describedAs(plan).isEqualTo(FIXED_HASH_DISTRIBUTION);
        assertThat(grouped.tasks().size()).describedAs(plan).isGreaterThan(1);
        assertThat(grouped.plan().getOutputPartitioningScheme().getPartitioning().getHandle()).describedAs(plan).isEqualTo(SINGLE_DISTRIBUTION);
        assertThat(pipelines(comparison.stock(), grouped)).describedAs(plan).containsExactly(
                ImmutableList.of("ExchangeOperator", "LocalExchangeSinkOperator"),
                ImmutableList.of("LocalExchangeSourceOperator", "HashAggregationOperator", "TaskOutputOperator"));
        assertThat(pipelines(comparison.v2(), grouped)).describedAs(plan).containsExactly(
                ImmutableList.of("RemoteExchangeSource", "LocalExchangeSink"),
                ImmutableList.of("LocalExchangeSource", "HashAggregationOperator", "TaskOutputSink"));
    }

    @Test
    public void testUnmaskedAverageBesideMaskedSumRunsOnV2()
    {
        // An unmasked AVG next to a masked SUM now binds the scan stage's PARTIAL aggregation
        // through the general fallback arm, so both stages execute on V2.
        QualificationCase testCase = statement(
                "grouped_unmasked_avg_beside_masked_sum",
                AGGREGATION,
                """
                SELECT orderstatus, IF(custkey % 5 = 0, custkey % 31) AS bucket,
                       count(*),
                       sum(orderkey) FILTER (WHERE orderstatus <> 'P' AND orderkey % 2 = 0),
                       avg(IF(nullif(orderkey % 5, 0) < 3, orderkey))
                FROM orders
                WHERE orderkey % 4 <> 3
                GROUP BY 1, 2
                """)
                .session(TASK_CONCURRENCY, "4")
                .runsOnV2("TableScanBatchSource", "HashAggregationOperator", "TaskOutputSink")
                .build();
        Outcome v2 = parity.assertParity(testCase).v2();
        StageInfo scan = getOnlyElement(stages(v2).stream().filter(stage -> stage.plan().isLeaf()).toList());
        AggregationNode partial = (AggregationNode) searchFrom(scan.plan().getRoot())
                .whereIsInstanceOfAny(AggregationNode.class)
                .findOnlyElement();
        assertThat(partial.getStep()).isEqualTo(PARTIAL);
        assertExactRoute(v2.queryId().toString(), v2, ImmutableMap.of());
        assertThat(tasks(v2, scan)).isNotEmpty();
        assertThat(v2.operatorTypes()).describedAs(describe(v2.route())).contains("TableScanBatchSource");
    }

    @Test
    public void testGroupedMasksAfterJoinRoute()
    {
        // SUM uses the build mask and AVG uses the selected probe mask; neither side can evaluate
        // all three calls before the join.
        assertGroupedMasksAfterJoin(
                "grouped_masks_after_join_direct",
                """
                SELECT i.description, count(*),
                       sum(s.id) FILTER (WHERE i.take_sum),
                       avg(s.id) FILTER (WHERE s.take_avg)
                FROM mock.default.v2_mask_sales s JOIN mock.default.v2_mask_items i
                  ON nullif(s.item, -1) = nullif(i.item, -1)
                WHERE s.id % 2 = 0
                GROUP BY 1
                """,
                false,
                List.of(
                        List.of("one", 8L, 88L, 12.0),
                        asList("two", 8L, null, 12.0),
                        asList("three", 4L, null, null)));

        // (alpha, one) has a null argument and (beta, two) has a null SUM mask. Both masks reject
        // the null group, which must still contribute to count(*).
        String projected =
                """
                SELECT nullif(i.description, 'three'), count(*),
                       sum(nullif(s.id, i.rejected_id)) FILTER (WHERE nullif(s.id - i.rejected_id, 12) < 15),
                       avg(nullif(s.id, i.rejected_id)) FILTER (WHERE s.id < i.rejected_id + 13)
                FROM mock.default.v2_mask_sales s JOIN mock.default.v2_mask_items i
                  ON nullif(s.item, -1) = nullif(i.item, -1)
                WHERE s.id % 2 = 0
                GROUP BY 1
                """;
        assertGroupedMasksAfterJoin(
                "grouped_masks_after_join_projected",
                projected,
                true,
                List.of(
                        List.of("one", 8L, 48L, 12.0),
                        List.of("two", 8L, 40L, 11.0),
                        asList(null, 4L, null, null)));

        // Unmasked AVG alongside masked SUM now runs both stages on V2 through the general fallback arm.
        assertGroupedMasksAfterJoin(
                "grouped_masks_after_join_unmasked_avg",
                projected.replace(" FILTER (WHERE s.id < i.rejected_id + 13)", ""),
                true,
                List.of(
                        List.of("one", 8L, 48L, 12.0),
                        List.of("two", 8L, 40L, 11.0),
                        asList(null, 4L, null, 18.0)));
    }

    private void assertGroupedMasksAfterJoin(String name, String sql, boolean projected, List<List<?>> expected)
    {
        QualificationCase.Builder builder = statement(name, JOIN, sql)
                .session(TASK_CONCURRENCY, "4")
                .session(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                .session(ENABLE_DYNAMIC_FILTERING, "false")
                .operators("HashBuilderOperator", "LookupJoinOperator", "HashAggregationOperator");
        if (projected) {
            builder.runsOnV2("TableScanBatchSource", "HashBuilderSink", "HashJoinOperator", "ProjectOperator", "HashAggregationOperator");
        }
        else {
            builder.runsOnV2("TableScanBatchSource", "HashBuilderSink", "HashJoinOperator", "HashAggregationOperator");
        }
        Outcome v2 = parity.assertParity(builder.build()).v2();
        assertEqualsIgnoreOrder(
                v2.result().orElseThrow().getMaterializedRows().stream().map(MaterializedRow::getFields).toList(),
                expected,
                name);

        List<StageInfo> allStages = stages(v2);
        List<AggregationNode> aggregations = allStages.stream()
                .flatMap(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(AggregationNode.class).findAll().stream())
                .map(AggregationNode.class::cast)
                .toList();
        assertThat(aggregations).extracting(AggregationNode::getStep).containsExactlyInAnyOrder(PARTIAL, FINAL);
        AggregationNode partial = getOnlyElement(aggregations.stream().filter(node -> node.getStep() == PARTIAL).toList());
        AggregationNode merge = getOnlyElement(aggregations.stream().filter(node -> node.getStep() == FINAL).toList());
        assertThat(merge.getAggregations().values()).allSatisfy(call -> assertThat(call.getMask()).isEmpty());
        StageInfo probeStage = getOnlyElement(allStages.stream()
                .filter(stage -> searchFrom(stage.plan().getRoot()).where(node -> node.getId().equals(partial.getId())).matches())
                .toList());
        JoinNode join = (JoinNode) searchFrom(probeStage.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).findOnlyElement();
        assertThat(join.getType()).isEqualTo(INNER);
        assertThat(join.getDistributionType()).contains(REPLICATED);
        assertThat(join.getFilter()).isEmpty();
        assertThat(join.getDynamicFilters()).isEmpty();
        assertThat(getOnlyElement(join.getCriteria()).getLeft().type()).isEqualTo(BIGINT);

        List<OperatorStats> operators = queryInfo(v2).getQueryStats().getOperatorSummaries();
        OperatorStats probe = operatorStats(operators, join, "HashJoinOperator");
        assertThat(probe.getTotalDrivers()).isEqualTo(4);
        assertThat(probe.getInputPositions()).isEqualTo(24);
        assertThat(probe.getOutputPositions()).isEqualTo(20);
        // Per split, three misses, one single match and two duplicate matches.
        assertThat(((JoinOperatorInfo) probe.getInfo()).getLogHistogramProbes()).startsWith(12L, 4L, 8L);

        PlanNode filter = join.getLeft() instanceof ProjectNode project ? project.getSource() : join.getLeft();
        assertOperatorFlow(operators, filter, "FilterOperator", 4, 28, 24);
        if (projected) {
            assertOperatorFlow(operators, partial.getSource(), "ProjectOperator", 4, 20, 20);
        }
        assertOperatorFlow(operators, partial, "HashAggregationOperator", 4, 20, 12);
        OperatorStats finalStats = operatorStats(operators, merge, "HashAggregationOperator");
        assertThat(finalStats.getInputPositions()).isEqualTo(12);
        assertThat(finalStats.getOutputPositions()).isEqualTo(3);

        List<PipelineRoute> probePipelines = tasks(v2, probeStage).stream()
                .flatMap(task -> task.pipelines().stream())
                .filter(pipeline -> pipeline.operators().stream().anyMatch(step -> step.operatorType().equals("HashJoinOperator")))
                .toList();
        assertThat(probePipelines).isNotEmpty().allSatisfy(pipeline -> {
            assertThat(pipeline.driverStartedEvents()).isPositive().isEqualTo(pipeline.totalDrivers());
            List<String> names = pipeline.operators().stream().map(OperatorStep::operatorType).toList();
            if (projected) {
                assertThat(names).containsSequence("HashJoinOperator", "ProjectOperator", "HashAggregationOperator");
            }
            else {
                assertThat(names).containsSequence("HashJoinOperator", "HashAggregationOperator");
            }
        });
        assertThat(probePipelines.stream().mapToLong(PipelineRoute::driverStartedEvents).sum()).isEqualTo(4);
    }

    private static OperatorStats operatorStats(List<OperatorStats> operators, PlanNode node, String name)
    {
        return getOnlyElement(operators.stream()
                .filter(operator -> operator.getPlanNodeId().equals(node.getId()) && operator.getOperatorType().equals(name))
                .toList());
    }

    private static void assertOperatorFlow(List<OperatorStats> operators, PlanNode node, String name, int drivers, long inputRows, long outputRows)
    {
        OperatorStats stats = operatorStats(operators, node, name);
        assertThat(stats.getTotalDrivers()).isEqualTo(drivers);
        assertThat(stats.getInputPositions()).isEqualTo(inputRows);
        assertThat(stats.getOutputPositions()).isEqualTo(outputRows);
    }

    @Test
    public void testGlobalOverGroupedErrorRoute()
    {
        // The control shows the two totals the failing query subtracts are equal and nonzero
        Comparison control = parity.assertParity(GLOBAL_OVER_GROUPED);
        List<Object> totals = getOnlyElement(control.v2().result().orElseThrow().getMaterializedRows()).getFields();
        assertThat((Long) totals.getFirst()).describedAs("totals").isPositive().isEqualTo(totals.getLast());

        Comparison comparison = parity.assertParity(GLOBAL_OVER_GROUPED_ERROR);
        String plan = distributedPlan(GLOBAL_OVER_GROUPED_ERROR);
        List<StageInfo> stages = stages(comparison.stock());
        assertThat(stages).describedAs(plan).hasSize(3);

        // The scan stage counts both expressions partially; the planner does not fold the cast count into count(*)
        StageInfo scan = getOnlyElement(stages.stream().filter(stage -> !stage.plan().getPartitionedSources().isEmpty()).toList());
        AggregationNode partial = (AggregationNode) getOnlyElement(searchFrom(scan.plan().getRoot()).whereIsInstanceOfAny(AggregationNode.class).findAll());
        assertThat(partial.getStep()).describedAs(plan).isEqualTo(PARTIAL);
        assertThat(partial.getAggregations().values().stream().map(aggregation -> aggregation.getResolvedFunction().signature().getArgumentTypes()).toList())
                .describedAs(plan)
                .containsExactlyInAnyOrder(ImmutableList.of(), ImmutableList.of(DOUBLE));

        // Each grouped task finishes its groups and totals them partially for the single output task
        StageInfo grouped = getOnlyElement(stages.stream().filter(stage -> stage.plan().getPartitioning().equals(FIXED_HASH_DISTRIBUTION)).toList());
        assertThat(aggregationSteps(grouped.plan())).describedAs(plan).containsExactly(PARTIAL, FINAL);
        assertThat(remoteSources(grouped.plan())).describedAs(plan).containsExactly(REPARTITION);
        assertThat(grouped.plan().getOutputPartitioningScheme().getPartitioning().getHandle()).describedAs(plan).isEqualTo(SINGLE_DISTRIBUTION);

        // One driver of the single output task gathers every partial total before its projection divides
        StageInfo root = getOnlyElement(stages.stream().filter(stage -> stage.plan().getRoot() instanceof OutputNode).toList());
        assertThat(aggregationSteps(root.plan())).describedAs(plan).containsExactly(FINAL);
        assertThat(remoteSources(root.plan())).describedAs(plan).containsExactly(GATHER);
        assertThat(drivers(comparison.stock(), root, "AggregationOperator")).describedAs(plan).containsExactly(1);
        assertThat(drivers(comparison.v2(), root, "GlobalAggregationOperator")).describedAs(plan).containsExactly(1);

        for (Outcome outcome : ImmutableList.of(comparison.stock(), comparison.v2())) {
            String route = describe(outcome.route());
            assertThat(pipelineDrivers(outcome, scan)).describedAs(route).containsExactly(96);
            assertThat(pipelineDrivers(outcome, grouped)).describedAs(route).containsExactly(12, 12);

            // Every scan and grouped driver completed, and the output task read all the grouped tasks sent
            List<TaskRoute> upstream = ImmutableList.<TaskRoute>builder()
                    .addAll(tasks(outcome, scan))
                    .addAll(tasks(outcome, grouped))
                    .build();
            assertThat(upstream).describedAs(route).noneMatch(task -> task.state() == FAILED);
            assertThat(upstream.stream().flatMap(task -> task.pipelines().stream()))
                    .describedAs(route)
                    .allMatch(pipeline -> pipeline.completedDrivers() == pipeline.totalDrivers());
            long sent = tasks(outcome, grouped).stream().mapToLong(task -> task.end().orElseThrow().rowsSent()).sum();
            assertThat(sent).describedAs(route).isPositive();
            assertThat(sourceRows(outcome, root).getFirst()).describedAs(route).isEqualTo(sent);

            // The division fails in the output task
            assertThat(tasks(outcome, root)).describedAs(route).singleElement().matches(task -> task.state() == FAILED);
            assertThat(outcome.failure().orElseThrow()).describedAs(route).contains("at io.trino.type.BigintOperators.divide");
        }
    }

    @Test
    public void testRepartitionedJoinRoute()
    {
        Comparison comparison = parity.assertParity(REPARTITIONED_JOIN);
        String plan = distributedPlan(REPARTITIONED_JOIN);
        List<StageInfo> stages = stages(comparison.stock());

        // Both sides are scanned and repartitioned on the join key, on V2
        List<StageInfo> scans = stages.stream().filter(stage -> !stage.plan().getPartitionedSources().isEmpty()).toList();
        assertThat(scans).describedAs(plan).hasSize(2);
        for (StageInfo scan : scans) {
            assertThat(scan.plan().getOutputPartitioningScheme().getPartitioning().getHandle()).describedAs(plan).isEqualTo(FIXED_HASH_DISTRIBUTION);
            assertThat(pipelines(comparison.v2(), scan)).describedAs(plan).containsExactly(ImmutableList.of("TableScanBatchSource", "PartitionedOutputSink"));
        }

        // One BIGINT equality with no residual or dynamic filter. The build reads a fixed local hash
        // exchange on its key, with one builder for each of the four streams.
        StageInfo joining = getOnlyElement(stages.stream().filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).matches()).toList());
        JoinNode join = (JoinNode) searchFrom(joining.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).findOnlyElement();
        assertThat(join.getType()).describedAs(plan).isEqualTo(INNER);
        EquiJoinClause clause = getOnlyElement(join.getCriteria());
        assertThat(clause.getRight().type()).describedAs(plan).isEqualTo(BIGINT);
        assertThat(join.getFilter()).describedAs(plan).isEmpty();
        assertThat(join.getDynamicFilters()).describedAs(plan).isEmpty();
        ExchangeNode build = (ExchangeNode) searchFrom(join.getRight()).where(node -> node instanceof ExchangeNode exchange && exchange.getScope() == LOCAL).findOnlyElement();
        assertThat(build.getType()).describedAs(plan).isEqualTo(REPARTITION);
        assertThat(build.getPartitioningScheme().getPartitioning().getHandle()).describedAs(plan).isEqualTo(FIXED_HASH_DISTRIBUTION);
        assertThat(build.getPartitioningScheme().getPartitioning().getColumns()).describedAs(plan).containsExactly(clause.getRight());
        assertThat(aggregationSteps(joining.plan())).describedAs(plan).containsExactly(PARTIAL);
        assertThat(tasks(comparison.stock(), joining)).describedAs(plan)
                .isNotEmpty()
                .allSatisfy(task -> assertThat(pipelines(task)).containsExactlyInAnyOrder(
                        ImmutableList.of("ExchangeOperator", "LocalExchangeSinkOperator"),
                        ImmutableList.of("LocalExchangeSourceOperator", "HashBuilderOperator"),
                        ImmutableList.of("ExchangeOperator", "LookupJoinOperator", "HashAggregationOperator", "PartitionedOutputOperator")));
        assertThat(drivers(comparison.stock(), joining, "HashBuilderOperator")).describedAs(plan).hasSize(joining.tasks().size()).containsOnly(4);
        assertThat(drivers(comparison.stock(), joining, "LookupJoinOperator")).describedAs(plan).hasSize(joining.tasks().size()).containsOnly(4);

        // V2 binds the same pipelines in every join task, with no build exchange: four remote readers
        // stage the build, a finalizer builds each of its four partitions, and four readers probe
        assertExactRoute(plan, comparison.v2(), ImmutableMap.of());
        assertThat(tasks(comparison.v2(), joining)).describedAs(plan)
                .isNotEmpty()
                .allSatisfy(task -> {
                    assertThat(pipelines(task)).containsExactlyInAnyOrder(
                            ImmutableList.of("RemoteExchangeSource", "HashBuildStagingSink"),
                            ImmutableList.of("HashBuildFinalizerSource", "HashBuildFinalizer"),
                            ImmutableList.of("RemoteExchangeSource", "HashJoinOperator", "HashAggregationOperator", "PartitionedOutputSink"));
                });
        assertThat(drivers(comparison.v2(), joining, "HashBuildStagingSink")).describedAs(plan).hasSize(joining.tasks().size()).containsOnly(4);
        assertThat(drivers(comparison.v2(), joining, "HashBuildFinalizer")).describedAs(plan).hasSize(joining.tasks().size()).containsOnly(4);
        assertThat(drivers(comparison.v2(), joining, "HashJoinOperator")).describedAs(plan).hasSize(joining.tasks().size()).containsOnly(4);
    }

    @Test
    public void testDynamicFilterRoute()
    {
        // The probe scan passes on only the few rows the completed filter admits
        List<Long> filtered = assertProbeScanOnV2(DYNAMIC_FILTER_JOIN, true);
        assertThat(filtered.getLast()).isPositive().isLessThan(filtered.getFirst() / 100);

        // Without row filtering, the same scan under the same completed filter passes on every row
        assertThat(assertProbeScanOnV2(DYNAMIC_FILTER_JOIN_WITHOUT_ROW_FILTERING, false)).containsExactly(filtered.getFirst(), filtered.getFirst());

        // Under task retries, the build tasks collect the filter, and the probe scan passes on the same rows
        assertThat(assertProbeScanOnV2(TASK_RETRY_DYNAMIC_FILTER_JOIN, true)).isEqualTo(filtered);

        // Replicated join with PARTIAL aggregation pushed onto its remote-replicated build reports
        // like a partitioned build (isBuildSideReplicated == false) and completes in both engines.
        var partialAggBuild = statement("replicated_partial_agg_build_df", JOIN, "SELECT p.brand, p.type, sum(l.extendedprice) FROM part p JOIN lineitem l ON p.partkey = l.partkey GROUP BY p.brand, p.type")
                .session(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                .session(JOIN_REORDERING_STRATEGY, "NONE")
                .session(PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN, "true")
                .session(TASK_CONCURRENCY, "4")
                .build();
        Comparison partialComparison = parity.assertParity(partialAggBuild);
        String partialPlan = distributedPlan(partialAggBuild);
        StageInfo partialStage = getOnlyElement(stages(partialComparison.stock()).stream().filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).matches()).toList());
        assertExactRoute(partialPlan, partialComparison.v2(), ImmutableMap.of());
        assertThat(tasks(partialComparison.v2(), partialStage)).describedAs(partialPlan).isNotEmpty();
        JoinNode partialJoin = (JoinNode) searchFrom(partialStage.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).findOnlyElement();
        assertThat(partialJoin.getDistributionType()).describedAs(partialPlan).contains(REPLICATED);
        assertThat(isBuildSideReplicated(partialJoin)).describedAs(partialPlan).isFalse();
        assertThat(searchFrom(partialJoin.getRight()).where(node -> node instanceof AggregationNode agg && agg.getStep() == PARTIAL).matches()).describedAs(partialPlan).isTrue();
        DynamicFilterId partialDf = getOnlyElement(partialJoin.getDynamicFilters().keySet());
        for (Outcome outcome : ImmutableList.of(partialComparison.stock(), partialComparison.v2())) {
            DynamicFiltersStats stats = queryInfo(outcome).getQueryStats().getDynamicFiltersStats();
            assertThat(stats.getTotalDynamicFilters()).describedAs(partialPlan).isEqualTo(1);
            assertThat(stats.getDynamicFiltersCompleted()).describedAs(partialPlan).isEqualTo(1);
            assertThat(getOnlyElement(stats.getDynamicFilterDomainStats()).getDynamicFilterId()).describedAs(partialPlan).isEqualTo(partialDf);
        }
    }

    // The V2 join, or under task retries its V2 build producers, publishes and completes the one dynamic
    // filter, and every task of the stage that consumes it scans the whole probe table on V2. With row
    // filtering, a filter after the scan applies the completed filter to the rows. Returns the rows the
    // probe scan read and passed on.
    private List<Long> assertProbeScanOnV2(QualificationCase testCase, boolean rowFiltering)
    {
        Comparison comparison = parity.assertParity(testCase);
        String plan = distributedPlan(testCase);
        List<StageInfo> stages = stages(comparison.stock());

        StageInfo joining = getOnlyElement(stages.stream().filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).matches()).toList());
        JoinNode join = (JoinNode) searchFrom(joining.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).findOnlyElement();
        // Under task retries, the planner moves the join's filter to the fragment that produces the build rows
        DynamicFilterId filter = getOnlyElement(Sets.union(join.getDynamicFilters().keySet(), stages.stream()
                .flatMap(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(DynamicFilterSourceNode.class).findAll().stream())
                .flatMap(source -> ((DynamicFilterSourceNode) source).getDynamicFilters().keySet().stream())
                .collect(toImmutableSet())));
        for (Outcome outcome : ImmutableList.of(comparison.stock(), comparison.v2())) {
            DynamicFiltersStats filters = queryInfo(outcome).getQueryStats().getDynamicFiltersStats();
            assertThat(filters.getTotalDynamicFilters()).describedAs(plan).isEqualTo(1);
            assertThat(filters.getDynamicFiltersCompleted()).describedAs(plan).isEqualTo(1);
            assertThat(getOnlyElement(filters.getDynamicFilterDomainStats()).getDynamicFilterId()).describedAs(plan).isEqualTo(filter);
        }
        // Every join task builds and probes on V2, and no stock operator collects the filter
        assertThat(comparison.stock().operatorTypes()).describedAs(plan).contains("DynamicFilterSourceOperator");
        assertThat(comparison.v2().operatorTypes()).describedAs(plan).doesNotContain("DynamicFilterSourceOperator");
        assertExactRoute(plan, comparison.v2(), ImmutableMap.of());
        assertThat(tasks(comparison.v2(), joining)).describedAs(plan)
                .isNotEmpty()
                .allSatisfy(task -> {
                    assertThat(pipelines(task).stream().flatMap(List::stream)).contains("HashBuilderSink", "HashJoinOperator");
                });

        StageInfo probe = getOnlyElement(stages.stream()
                .filter(stage -> searchFrom(stage.plan().getRoot())
                        .where(node -> node instanceof FilterNode filterNode && DynamicFilters.extractDynamicFilters(filterNode.getPredicate()).dynamicConjuncts().stream()
                                .anyMatch(descriptor -> descriptor.getId().equals(filter)))
                        .matches())
                .toList());
        assertThat(probe).describedAs(plan).isNotEqualTo(joining);
        assertThat(tasks(comparison.stock(), probe)).describedAs(plan)
                .isNotEmpty()
                .allSatisfy(task -> assertThat(pipelines(task)).containsExactly(ImmutableList.of("ScanFilterAndProjectOperator", "PartitionedOutputOperator")));
        assertThat(tasks(comparison.v2(), probe)).describedAs(plan)
                .isNotEmpty()
                .allSatisfy(task -> {
                    assertThat(pipelines(task)).containsExactly(rowFiltering
                            ? ImmutableList.of("TableScanBatchSource", "FilterOperator", "PartitionedOutputSink")
                            : ImmutableList.of("TableScanBatchSource", "PartitionedOutputSink"));
                });

        long lineitems = (long) computeScalar("SELECT count(*) FROM memory.default.v2_lineitem");
        List<Long> rows = scanRows(comparison.v2(), probe);
        assertThat(rows).describedAs(plan).isEqualTo(sourceRows(comparison.stock(), probe));
        assertThat(rows.getFirst()).describedAs(plan).isEqualTo(lineitems);
        return rows;
    }

    @Test
    public void testColocatedJoinRoute()
    {
        for (QualificationCase testCase : ImmutableList.of(
                COLOCATED_JOIN,
                COLOCATED_PROJECTED_PROBE_JOIN,
                COLOCATED_RANGE_FILTER_JOIN,
                COLOCATED_MULTI_KEY_JOIN,
                COLOCATED_GROUPED_BUILD_JOIN,
                UNFORCED_REPARTITION,
                COLOCATED_UNION_PROBE_JOIN,
                COLOCATED_MERGE,
                REPARTITIONED_SOURCE_MERGE)) {
            assertColocatedJoin(testCase);
        }
        assertStagedBuild(assertColocatedJoin(COLOCATED_LARGE_BUILD_JOIN));
    }

    @Test
    public void testSpilledColocatedJoin()
    {
        // The large build with eight copies of each order outgrows a tight budget on V2. Stock cannot spill a join
        // whose probe stream is not FIXED, so its reference runs without the budget. V2 spills the staged build and
        // the probe rows that hash to spilled partitions, and replays them on the branch driver of the split-driven
        // probe. It fails at a 3MB budget, and spills at 4MB and at 6MB.
        String sql = "SELECT count(*), sum(length(o.comment)) FROM lineitem l JOIN (SELECT orderkey, comment, copy FROM orders CROSS JOIN UNNEST(sequence(1, 8)) t(copy)) o ON l.orderkey = o.orderkey";
        QualificationCase reference = colocatedJoin("spilled_colocated_join_reference", sql)
                .session(JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT, "0")
                .session(TASK_CONCURRENCY, "4")
                .build();
        QualificationCase spilled = colocatedJoin("spilled_colocated_join", sql)
                .session(JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT, "0")
                .session(TASK_CONCURRENCY, "4")
                .session(SPILL_ENABLED, "true")
                .session(QUERY_MAX_MEMORY_PER_NODE, "5MB")
                // The replay driver is a pipeline stock does not have
                .unstableParallelism()
                .build();
        Outcome stock = parity.run(reference, EngineParity.Engine.STOCK);
        Outcome v2 = parity.run(spilled, EngineParity.Engine.V2);
        assertThat(stock.errorCode()).isEmpty();
        EngineParity.assertSameOutcome(spilled, stock, v2);
        assertStagedBuild(assertColocatedJoin(reference, stock, v2));
        assertExactRoute(v2.queryId().toString(), v2, ImmutableMap.of());
        Set<String> joinOperators = ImmutableSet.of("HashBuildStagingSink", "HashBuildFinalizerSource", "HashBuildFinalizer", "HashJoinOperator", "ReplayAndOuterSource");
        assertThat(v2.operatorTypes()).containsAll(joinOperators);
        // The join wrote spill runs, and its replay read them back
        assertThat(spillTotal(v2, joinOperators, "Spill runs written")).isPositive();
        assertThat(spillTotal(v2, ImmutableSet.of("ReplayAndOuterSource"), "Spill disk bytes read")).isPositive();
    }

    @Test
    public void testSpillableScanProbeJoin()
    {
        parity.assertParity(SPILLABLE_SCAN_PROBE_JOIN);
    }

    // The total of a V2 spill counter over the operators of these types
    private long spillTotal(Outcome outcome, Set<String> operatorTypes, String metric)
    {
        return spillTotal(parity, outcome, operatorTypes, metric);
    }

    private static long spillTotal(EngineParity parity, Outcome outcome, Set<String> operatorTypes, String metric)
    {
        return parity.queryInfo(outcome).getQueryStats().getOperatorSummaries().stream()
                .filter(summary -> operatorTypes.contains(summary.getOperatorType()))
                .map(summary -> summary.getMetrics().getMetrics().get(metric))
                .filter(LongCount.class::isInstance)
                .mapToLong(count -> ((LongCount) count).getTotal())
                .sum();
    }

    // The build is staged from a local exchange hashing exactly its key
    private static void assertStagedBuild(JoinNode join)
    {
        assertThat(join.getRight()).isInstanceOfSatisfying(ExchangeNode.class, build -> {
            assertThat(build.getScope()).isEqualTo(LOCAL);
            assertThat(build.getPartitioningScheme().getPartitioning()).isEqualTo(Partitioning.create(FIXED_HASH_DISTRIBUTION, ImmutableList.of(getOnlyElement(join.getCriteria()).getRight())));
        });
    }

    private JoinNode assertColocatedJoin(QualificationCase testCase)
    {
        Comparison comparison = parity.assertParity(testCase);
        return assertColocatedJoin(testCase, comparison.stock(), comparison.v2());
    }

    // Every scan of the join's stage is a source the connector partitions, and every filter of the join completes on
    // both engines
    private JoinNode assertColocatedJoin(QualificationCase testCase, Outcome stock, Outcome v2)
    {
        // The target of a write exists only while the case runs
        String plan = testCase.targetSchema().isPresent() ? testCase.name() : distributedPlan(testCase);
        PlanFragment stage = getOnlyElement(stages(stock).stream()
                .map(StageInfo::plan)
                .filter(fragment -> searchFrom(fragment.getRoot()).whereIsInstanceOfAny(JoinNode.class).matches())
                .toList());
        JoinNode join = (JoinNode) searchFrom(stage.getRoot()).whereIsInstanceOfAny(JoinNode.class).findOnlyElement();
        assertThat(stage.getPartitioning().getCatalogHandle()).describedAs(plan).isPresent();
        assertEqualsIgnoreOrder(stage.getPartitionedSources(), searchFrom(stage.getRoot()).whereIsInstanceOfAny(TableScanNode.class).findAll().stream().map(PlanNode::getId).toList(), plan);
        // The build scans the stage's buckets as the probe does, or reads the one remote source, which
        // repartitions its rows to them
        List<PlanNode> remotes = searchFrom(join.getRight()).whereIsInstanceOfAny(RemoteSourceNode.class).findAll();
        if (remotes.isEmpty()) {
            assertThat(stage.getPartitionedSources()).describedAs(plan).hasSizeGreaterThan(1);
        }
        else {
            assertThat(((RemoteSourceNode) getOnlyElement(remotes)).getExchangeType()).describedAs(plan).isEqualTo(REPARTITION);
        }
        for (Outcome outcome : ImmutableList.of(stock, v2)) {
            DynamicFiltersStats filters = queryInfo(outcome).getQueryStats().getDynamicFiltersStats();
            assertThat(filters.getDynamicFiltersCompleted()).describedAs(plan).isEqualTo(join.getDynamicFilters().size());
            assertEqualsIgnoreOrder(filters.getDynamicFilterDomainStats().stream().map(domain -> domain.getDynamicFilterId()).toList(), join.getDynamicFilters().keySet(), plan);
        }
        return join;
    }

    @Test
    public void testSemiJoinDynamicFilterRoute()
    {
        for (QualificationCase testCase : ImmutableList.of(BROADCAST_DYNAMIC_FILTER_SEMI_JOIN, DYNAMIC_FILTER_SEMI_JOIN, NESTED_DYNAMIC_FILTER_SEMI_JOIN)) {
            Comparison comparison = parity.assertParity(testCase);
            String plan = distributedPlan(testCase);
            List<StageInfo> stages = stages(comparison.stock());
            List<DynamicFilterId> filters = stages.stream()
                    .flatMap(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(SemiJoinNode.class).findAll().stream())
                    .map(join -> ((SemiJoinNode) join).getDynamicFilterId().orElseThrow())
                    .toList();
            for (Outcome outcome : ImmutableList.of(comparison.stock(), comparison.v2())) {
                DynamicFiltersStats stats = queryInfo(outcome).getQueryStats().getDynamicFiltersStats();
                assertThat(stats.getDynamicFiltersCompleted()).describedAs(plan).isEqualTo(filters.size());
                assertEqualsIgnoreOrder(stats.getDynamicFilterDomainStats().stream().map(domain -> domain.getDynamicFilterId()).toList(), filters, plan);
            }

            // The scan that consumes the filters reads every line item and passes on only the few they admit
            StageInfo probe = getOnlyElement(stages.stream()
                    .filter(stage -> searchFrom(stage.plan().getRoot())
                            .where(node -> node instanceof FilterNode filterNode && DynamicFilters.extractDynamicFilters(filterNode.getPredicate()).dynamicConjuncts().stream()
                                    .anyMatch(descriptor -> filters.contains(descriptor.getId())))
                            .matches())
                    .toList());
            long lineitems = (long) computeScalar("SELECT count(*) FROM memory.default.v2_lineitem");
            List<Long> rows = scanRows(comparison.v2(), probe);
            assertThat(rows).describedAs(plan).isEqualTo(operatorRows(comparison.stock(), probe, "ScanFilterAndProjectOperator"));
            assertThat(rows.getFirst()).describedAs(plan).isEqualTo(lineitems);
            assertThat(rows.getLast()).describedAs(plan).isPositive().isLessThan(lineitems / 100);
        }
    }

    @Test
    public void testResidualJoinRoute()
    {
        Comparison comparison = parity.assertParity(TPCH_Q19);
        String plan = distributedPlan(TPCH_Q19);
        List<StageInfo> stages = stages(comparison.stock());
        assertThat((Double) comparison.v2().result().orElseThrow().getOnlyValue()).describedAs("revenue").isPositive();

        // The join matches each repartitioned line item to its part, then keeps only the combinations of the residual predicate
        StageInfo joining = getOnlyElement(stages.stream().filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).matches()).toList());
        JoinNode join = (JoinNode) searchFrom(joining.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).findOnlyElement();
        assertThat(join.getType()).describedAs(plan).isEqualTo(INNER);
        assertThat(join.getCriteria()).describedAs(plan).hasSize(1);
        assertThat(join.getFilter()).describedAs(plan).isPresent();
        assertThat(join.getLeft()).describedAs(plan).isInstanceOfSatisfying(RemoteSourceNode.class, probe ->
                assertThat(probe.getExchangeType()).isEqualTo(REPARTITION));
        DynamicFilterId filter = getOnlyElement(join.getDynamicFilters().keySet());

        // Both arms publish and complete the one filter on the part key
        ImmutableMap.of("stock", comparison.stock(), "v2", comparison.v2()).forEach((arm, outcome) -> {
            DynamicFiltersStats filters = queryInfo(outcome).getQueryStats().getDynamicFiltersStats();
            assertThat(filters.getTotalDynamicFilters()).describedAs("%s %s%n%s", arm, outcome.queryId(), plan).isEqualTo(1);
            assertThat(filters.getDynamicFiltersCompleted()).describedAs("%s %s%n%s", arm, outcome.queryId(), plan).isEqualTo(1);
            assertThat(getOnlyElement(filters.getDynamicFilterDomainStats()).getDynamicFilterId()).describedAs("%s %s%n%s", arm, outcome.queryId(), plan).isEqualTo(filter);
        });

        // Every join task builds, probes with the residual predicate and aggregates partially on V2,
        // and no stock operator collects the filter
        assertThat(tasks(comparison.stock(), joining)).describedAs(plan)
                .hasSize(joining.tasks().size())
                .allSatisfy(task -> assertThat(pipelines(task)).containsExactlyInAnyOrder(
                        ImmutableList.of("ExchangeOperator", "LocalExchangeSinkOperator"),
                        ImmutableList.of("LocalExchangeSourceOperator", "DynamicFilterSourceOperator", "HashBuilderOperator"),
                        ImmutableList.of("ExchangeOperator", "LookupJoinOperator", "FilterAndProjectOperator", "AggregationOperator", "TaskOutputOperator")));
        assertExactRoute(plan, comparison.v2(), ImmutableMap.of());
        assertThat(tasks(comparison.v2(), joining)).describedAs(plan)
                .hasSize(joining.tasks().size())
                .allSatisfy(task -> {
                    assertThat(pipelines(task)).containsExactlyInAnyOrder(
                            ImmutableList.of("RemoteExchangeSource", "LocalExchangeSink"),
                            ImmutableList.of("LocalExchangeSource", "HashBuilderSink"),
                            ImmutableList.of("RemoteExchangeSource", "HashJoinOperator", "ProjectOperator", "GlobalAggregationOperator", "TaskOutputSink"));
                });

        // The V2 join reads the same probe rows and keeps the same matches as stock's
        assertThat(operatorRows(comparison.v2(), joining, "HashJoinOperator")).describedAs(plan)
                .isEqualTo(operatorRows(comparison.stock(), joining, "LookupJoinOperator"));
    }

    @Test
    public void testBroadcastDynamicFilterRoute()
    {
        // The probe scans pass on only the few rows the completed filter admits
        List<Long> filtered = assertBroadcastProbeOnV2(BROADCAST_DYNAMIC_FILTER_JOIN, true);
        assertThat(filtered.getLast()).isPositive().isLessThan(filtered.getFirst() / 100);

        // Without row filtering, the same scans under the same completed filter pass on every row
        assertThat(assertBroadcastProbeOnV2(BROADCAST_DYNAMIC_FILTER_JOIN_WITHOUT_ROW_FILTERING, false)).containsExactly(filtered.getFirst(), filtered.getFirst());
    }

    // Every join task builds the whole replicated build on V2, collects the one dynamic filter for the probe
    // scan it reads directly, and probes on V2. As on stock, only the first task also reports the filter to
    // the coordinator, which completes it from that task alone. With row filtering, a filter after each probe
    // scan applies the completed filter to the rows. Returns the rows the probe scans read and passed on.
    private List<Long> assertBroadcastProbeOnV2(QualificationCase testCase, boolean rowFiltering)
    {
        Comparison comparison = parity.assertParity(testCase);
        String plan = distributedPlan(testCase);
        List<StageInfo> stages = stages(comparison.stock());

        // One BIGINT equality, with the build replicated from an independent scan stage
        StageInfo joining = getOnlyElement(stages.stream().filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).matches()).toList());
        JoinNode join = (JoinNode) searchFrom(joining.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).findOnlyElement();
        assertThat(join.getType()).describedAs(plan).isEqualTo(INNER);
        assertThat(join.getDistributionType()).describedAs(plan).contains(REPLICATED);
        EquiJoinClause clause = getOnlyElement(join.getCriteria());
        assertThat(clause.getRight().type()).describedAs(plan).isEqualTo(BIGINT);
        RemoteSourceNode build = (RemoteSourceNode) searchFrom(join.getRight()).whereIsInstanceOfAny(RemoteSourceNode.class).findOnlyElement();
        assertThat(build.getExchangeType()).describedAs(plan).isEqualTo(REPLICATE);
        // The join task gathers the replicated input into the single stream of its one builder
        assertThat(join.getRight()).describedAs(plan).isInstanceOfSatisfying(ExchangeNode.class, exchange -> {
            assertThat(exchange.getScope()).isEqualTo(LOCAL);
            assertThat(exchange.getType()).isEqualTo(GATHER);
            assertThat(exchange.getPartitioningScheme().getPartitioning().getHandle()).isEqualTo(SINGLE_DISTRIBUTION);
            assertThat(exchange.getSources()).containsExactly(build);
        });
        StageInfo building = producer(stages, build);
        assertThat(building.plan().getOutputPartitioningScheme().getPartitioning().getHandle()).describedAs(plan).isEqualTo(FIXED_BROADCAST_DISTRIBUTION);
        assertThat(tasks(comparison.stock(), building)).describedAs(plan)
                .isNotEmpty()
                .allSatisfy(task -> assertThat(pipelines(task)).containsExactly(ImmutableList.of("ScanFilterAndProjectOperator", "TaskOutputOperator")));
        assertExactRoute(plan, comparison.v2(), ImmutableMap.of());
        assertThat(tasks(comparison.v2(), building)).describedAs(plan)
                .isNotEmpty()
                .allSatisfy(task -> {
                    assertThat(task.output()).contains(FIXED_BROADCAST_DISTRIBUTION);
                    assertThat(pipelines(task)).containsExactly(ImmutableList.of("TableScanBatchSource", "FilterOperator", "ProjectOperator", "TaskOutputSink"));
                });

        // The filter on the build key has one consumer in the plan: the filtered scan the join probes directly
        DynamicFilterId filter = getOnlyElement(join.getDynamicFilters().keySet());
        assertThat(join.getDynamicFilters()).describedAs(plan).containsEntry(filter, clause.getRight());
        PlanNode probe = join.getLeft() instanceof ProjectNode project ? project.getSource() : join.getLeft();
        assertThat(probe).describedAs(plan).isInstanceOfSatisfying(FilterNode.class, filterNode -> assertThat(filterNode.getSource()).isInstanceOf(TableScanNode.class));
        assertThat(stages.stream()
                .flatMap(stage -> searchFrom(stage.plan().getRoot())
                        .where(node -> node instanceof FilterNode filterNode && DynamicFilters.extractDynamicFilters(filterNode.getPredicate()).dynamicConjuncts().stream()
                                .anyMatch(descriptor -> descriptor.getId().equals(filter)))
                        .findAll().stream())
                .map(PlanNode::getId))
                .describedAs(plan)
                .containsExactly(probe.getId());
        PlanNodeId probeScan = getOnlyElement(probe.getSources()).getId();
        assertThat(joining.plan().getPartitionedSources()).describedAs(plan).containsExactly(probeScan);

        // Each engine completes the one replicated filter at the coordinator, from the first join task only
        for (Outcome outcome : ImmutableList.of(comparison.stock(), comparison.v2())) {
            DynamicFiltersStats filters = queryInfo(outcome).getQueryStats().getDynamicFiltersStats();
            assertThat(filters.getTotalDynamicFilters()).describedAs(plan).isEqualTo(1);
            assertThat(filters.getReplicatedDynamicFilters()).describedAs(plan).isEqualTo(1);
            assertThat(filters.getDynamicFiltersCompleted()).describedAs(plan).isEqualTo(1);
            assertThat(getOnlyElement(filters.getDynamicFilterDomainStats()).getDynamicFilterId()).describedAs(plan).isEqualTo(filter);
            StageInfo joined = getOnlyElement(stages(outcome).stream().filter(stage -> stage.stageId().id() == joining.stageId().id()).toList());
            assertThat(joined.tasks()).describedAs(plan)
                    .hasSizeGreaterThan(1)
                    .allSatisfy(task -> assertThat(task.taskStatus().dynamicFiltersVersion() > 0)
                            .describedAs("%s reported dynamic filters to the coordinator", task.taskStatus().taskId())
                            .isEqualTo(task.taskStatus().taskId().partitionId() == 0));
        }

        // Every join task builds the replicated input from a single stream and probes the split-driven scan
        // on V2, and no stock operator collects the filter
        assertThat(tasks(comparison.stock(), joining)).describedAs(plan)
                .isNotEmpty()
                .allSatisfy(task -> assertThat(pipelines(task)).containsExactlyInAnyOrder(
                        ImmutableList.of("ExchangeOperator", "LocalExchangeSinkOperator"),
                        ImmutableList.of("LocalExchangeSourceOperator", "DynamicFilterSourceOperator", "HashBuilderOperator"),
                        ImmutableList.of("ScanFilterAndProjectOperator", "LookupJoinOperator", "AggregationOperator", "TaskOutputOperator")));
        assertThat(comparison.v2().operatorTypes()).describedAs(plan).doesNotContain("DynamicFilterSourceOperator");
        assertThat(tasks(comparison.v2(), joining)).describedAs(plan)
                .isNotEmpty()
                .allSatisfy(task -> {
                    assertThat(pipelines(task)).containsExactlyInAnyOrder(
                            ImmutableList.of("RemoteExchangeSource", "LocalExchangeSink"),
                            ImmutableList.of("LocalExchangeSource", "HashBuilderSink"),
                            rowFiltering
                                    ? ImmutableList.of("TableScanBatchSource", "FilterOperator", "HashJoinOperator", "GlobalAggregationOperator", "TaskOutputSink")
                                    : ImmutableList.of("TableScanBatchSource", "HashJoinOperator", "GlobalAggregationOperator", "TaskOutputSink"));
                    assertThat(task.end().orElseThrow().noMoreSplits()).contains(probeScan);
                });
        assertThat(drivers(comparison.stock(), joining, "HashBuilderOperator")).describedAs(plan).hasSize(joining.tasks().size()).containsOnly(1);
        assertThat(drivers(comparison.v2(), joining, "HashBuilderSink")).describedAs(plan).hasSize(joining.tasks().size()).containsOnly(1);

        long lineitems = (long) computeScalar("SELECT count(*) FROM memory.default.v2_lineitem");
        List<Long> rows = scanRows(comparison.v2(), joining);
        assertThat(rows).describedAs(plan).isEqualTo(operatorRows(comparison.stock(), joining, "ScanFilterAndProjectOperator"));
        assertThat(rows.getFirst()).describedAs(plan).isEqualTo(lineitems);
        return rows;
    }

    @Test
    public void testCharacterKeyJoinRoute()
    {
        assertKeyJoinStageOnV2(CHARACTER_KEY_JOIN, VarcharType.class, 1, false);
    }

    @Test
    public void testDateKeyJoinRoute()
    {
        assertKeyJoinStageOnV2(DATE_KEY_JOIN, DateType.class, 1, true);

        // Replicated, the outer DATE join probes the replicated join below it and runs on V2 too
        Comparison broadcast = parity.assertParity(BROADCAST_DATE_KEY_JOIN);
        StageInfo joining = getOnlyElement(stages(broadcast.v2()).stream().filter(stage -> !keyJoins(stage, DateType.class).isEmpty()).toList());
        assertThat(keyJoins(joining, DateType.class)).singleElement().satisfies(join -> {
            assertThat(join.getDistributionType()).contains(REPLICATED);
            assertThat(join.getDynamicFilters()).isNotEmpty();
        });
        assertExactRoute(broadcast.v2().queryId().toString(), broadcast.v2(), ImmutableMap.of());
        assertThat(tasks(broadcast.v2(), joining)).isNotEmpty();
    }

    @Test
    public void testChainedKeyJoinRoute()
    {
        assertKeyJoinStageOnV2(CHAINED_KEY_JOIN, VarcharType.class, 2, true);
    }

    @Test
    public void testMultiKeyHashJoinRoute()
    {
        // Heterogeneous (INTEGER, CHAR(10)) join with both-sides residual filter, NULL keys/filter values, and CHAR(10) padding ('a' vs 'a   ').
        QualificationCase.Builder residualCharJoin = statement(
                "multi_key_char_residual_join",
                JOIN,
                """
                SELECT l.id, r.rid
                FROM memory.default.v2_multikey_lhs l
                JOIN memory.default.v2_multikey_rhs r
                  ON l.k_int = r.k_int AND l.k_zip = r.k_zip
                WHERE l.country <> r.country
                """)
                .setup(
                        """
                        CREATE TABLE IF NOT EXISTS memory.default.v2_multikey_lhs AS
                        SELECT * FROM (VALUES
                          (1, 10, CAST('a' AS CHAR(10)), 'CA'),
                          (2, 10, CAST('a' AS CHAR(10)), 'US'),
                          (3, 10, CAST('a' AS CHAR(10)), CAST(NULL AS VARCHAR)),
                          (4, CAST(NULL AS INTEGER), CAST('a' AS CHAR(10)), 'CA'),
                          (5, 10, CAST(NULL AS CHAR(10)), 'CA'),
                          (6, 20, CAST('b' AS CHAR(10)), 'JP')) AS t(id, k_int, k_zip, country)
                        """,
                        """
                        CREATE TABLE IF NOT EXISTS memory.default.v2_multikey_rhs AS
                        SELECT * FROM (VALUES
                          (100, 10, CAST('a   ' AS CHAR(10)), 'US'),
                          (101, 10, CAST('a   ' AS CHAR(10)), CAST(NULL AS VARCHAR)),
                          (102, CAST(NULL AS INTEGER), CAST('a   ' AS CHAR(10)), 'FR'),
                          (103, 20, CAST('b     ' AS CHAR(10)), 'DE')) AS t(rid, k_int, k_zip, country)
                        """)
                .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                .operators("HashBuilderOperator", "LookupJoinOperator")
                .runsOnV2("HashBuilderSink", "HashJoinOperator");
        Comparison residual = parity.assertParity(residualCharJoin.build());
        assertThat(residual.v2().result().orElseThrow().getMaterializedRows())
                .extracting(MaterializedRow::getFields)
                .containsExactlyInAnyOrder(ImmutableList.of(1, 100), ImmutableList.of(6, 103));
        assertExactRoute(residual.v2().queryId().toString(), residual.v2(), ImmutableMap.of());

        // q59 pattern: scan-free chained join probing an inner join and joining on (CHAR(16), INTEGER) with residual filters.
        QualificationCase.Builder chainedMultiKey = statement(
                "multi_key_chained_char_int_join",
                JOIN,
                """
                SELECT a.sid, a.wk, a.amt, b.amt, c.amt
                FROM memory.default.v2_multikey_sales a
                JOIN memory.default.v2_multikey_sales b ON a.sid = b.sid AND a.wk = b.wk AND a.p <> b.p
                JOIN memory.default.v2_multikey_sales c ON a.sid = c.sid AND a.wk = c.wk AND b.p <> c.p
                """)
                .setup(
                        """
                        CREATE TABLE IF NOT EXISTS memory.default.v2_multikey_sales AS
                        SELECT CAST(orderstatus AS CHAR(16)) sid, CAST(custkey % 7 AS INTEGER) wk, orderpriority p, totalprice amt
                        FROM tpch.tiny.orders
                        WHERE orderkey <= 120
                        """)
                .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                .operators("HashBuilderOperator", "LookupJoinOperator")
                .runsOnV2("HashBuilderSink", "HashJoinOperator");
        Comparison chained = parity.assertParity(chainedMultiKey.build());
        assertThat(chained.v2().result().orElseThrow().getRowCount()).isPositive();
        assertExactRoute(chained.v2().queryId().toString(), chained.v2(), ImmutableMap.of());

        // 3-key heterogeneous (INTEGER, DATE, VARCHAR) join with residual filter.
        QualificationCase.Builder threeKey = statement(
                "multi_key_three_types_residual_join",
                JOIN,
                """
                SELECT count(*)
                FROM memory.default.v2_multikey_orders3 a
                JOIN memory.default.v2_multikey_orders3 b
                  ON a.k1 = b.k1 AND a.k2 = b.k2 AND a.k3 = b.k3 AND a.val + 1 <> b.val
                """)
                .setup(
                        """
                        CREATE TABLE IF NOT EXISTS memory.default.v2_multikey_orders3 AS
                        SELECT CAST(custkey AS INTEGER) k1, orderdate k2, orderpriority k3, orderkey val
                        FROM tpch.tiny.orders
                        WHERE orderkey <= 500
                        """)
                .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                .operators("HashBuilderOperator", "LookupJoinOperator")
                .runsOnV2("HashBuilderSink", "HashJoinOperator");
        Comparison three = parity.assertParity(threeKey.build());
        assertThat(getOnlyElement(three.v2().result().orElseThrow().getMaterializedRows()).getFields()).singleElement().isNotEqualTo(0L);
        assertExactRoute(three.v2().queryId().toString(), three.v2(), ImmutableMap.of());
    }

    @Test
    public void testProbeOnlyJoinFilterRoute()
    {
        // q65 pattern: 1-key INTEGER partitioned INNER join with a probe-only residual filter
        // that cannot be pushed below the join because division by zero throws on non-matching probe rows.
        QualificationCase probeFilter = statement(
                "probe_only_join_filter",
                JOIN,
                """
                SELECT l.k, r.v
                FROM memory.default.v2_probe_only_l l
                JOIN memory.default.v2_probe_only_r r
                  ON l.k = r.k AND l.x / l.y > 1
                """)
                .setup(
                        """
                        CREATE TABLE IF NOT EXISTS memory.default.v2_probe_only_l AS
                        SELECT * FROM (VALUES (1, 10, 2), (2, 10, 100), (999, 10, 0)) t(k, x, y)
                        """,
                        """
                        CREATE TABLE IF NOT EXISTS memory.default.v2_probe_only_r AS
                        SELECT * FROM (VALUES (1, 100), (2, 200)) t(k, v)
                        """)
                .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                .operators("HashBuilderOperator", "LookupJoinOperator")
                .runsOnV2("HashBuilderSink", "HashJoinOperator")
                .build();
        Comparison comparison = parity.assertParity(probeFilter);
        assertThat(comparison.v2().result().orElseThrow().getMaterializedRows())
                .extracting(MaterializedRow::getFields)
                .containsExactly(ImmutableList.of(1, 100));
        assertExactRoute(comparison.v2().queryId().toString(), comparison.v2(), ImmutableMap.of());
        JoinNode join = getOnlyElement(stages(comparison.stock()).stream()
                .flatMap(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).findAll().stream())
                .map(JoinNode.class::cast)
                .toList());
        assertThat(join.getFilter()).isPresent();

        // Non-INTEGER (BIGINT) replicated join with a throwing one-sided probe filter (DF off so unmatched (999, 10, 0) reaches join)
        var bigintReplicated = statement("replicated_bigint_probe_only_filter", JOIN, "SELECT l.k, r.v FROM (SELECT CAST(k AS bigint) k, x, y FROM memory.default.v2_probe_only_l) l JOIN (SELECT CAST(k AS bigint) k, v FROM memory.default.v2_probe_only_r) r ON l.k = r.k AND l.x / l.y > 1")
                .session(JOIN_DISTRIBUTION_TYPE, "BROADCAST").session(JOIN_REORDERING_STRATEGY, "NONE").session(ENABLE_DYNAMIC_FILTERING, "false").build();
        Comparison repComp = parity.assertParity(bigintReplicated);
        assertThat(repComp.v2().result().orElseThrow().getMaterializedRows()).extracting(MaterializedRow::getFields).containsExactly(ImmutableList.of(1L, 100));
        assertExactRoute(repComp.v2().queryId().toString(), repComp.v2(), ImmutableMap.of());
        JoinNode repJoin = getOnlyElement(stages(repComp.stock()).stream().flatMap(s -> searchFrom(s.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).findAll().stream()).map(JoinNode.class::cast).toList());
        assertThat(repJoin.getDistributionType()).contains(REPLICATED);
        assertThat(repJoin.getFilter()).isPresent();

        // Multi-key replicated join with residual filter and non-key range dynamic filter (q72#2361 pattern)
        var multiKeyRange = statement("replicated_multikey_filtered_range_df", JOIN, "SELECT count(*), sum(l.extendedprice) FROM lineitem l JOIN partsupp ps ON l.partkey = ps.partkey AND l.suppkey = ps.suppkey AND l.linenumber < ps.availqty WHERE ps.availqty < 50")
                .session(JOIN_DISTRIBUTION_TYPE, "BROADCAST").session(JOIN_REORDERING_STRATEGY, "NONE").build();
        Comparison mkComp = parity.assertParity(multiKeyRange);
        assertExactRoute(mkComp.v2().queryId().toString(), mkComp.v2(), ImmutableMap.of());
        JoinNode mkJoin = getOnlyElement(stages(mkComp.stock()).stream().flatMap(s -> searchFrom(s.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).findAll().stream()).map(JoinNode.class::cast).toList());
        assertThat(mkJoin.getDistributionType()).contains(REPLICATED);
        assertThat(mkJoin.getCriteria()).hasSize(2);
        assertThat(mkJoin.getFilter()).isPresent();
        assertThat(mkJoin.getDynamicFilters()).hasSize(3);
    }

    @Test
    public void testRangeDynamicFilterJoinRoute()
    {
        // tpcds/q72 stage 11 pattern: partitioned single-key INTEGER INNER join with a range
        // filter that publishes both an EQUAL key DF and a GREATER_THAN non-key build-column DF. At
        // scale, tpcds/q72 joins the same way on two keys.
        String[] setup = {
                """
                CREATE TABLE IF NOT EXISTS memory.default.v2_rdf_probe AS
                SELECT CAST(k AS integer) AS k, CAST(j AS integer) AS j, CAST(q AS integer) AS q
                FROM (VALUES
                    (1, 10, 5), (1, 10, 10), (1, 10, 15), (1, 11, 25), (1, 10, NULL),
                    (2, 20, 10), (2, 20, 20), (2, 20, 30), (2, 20, 40), (2, 20, NULL),
                    (3, 30, 100), (3, 30, 200),
                    (4, 40, 1), (4, 40, 2), (4, 40, 3),
                    (NULL, 50, 500)) t(k, j, q)
                """,
                """
                CREATE TABLE IF NOT EXISTS memory.default.v2_rdf_build AS
                SELECT CAST(k AS integer) AS k, CAST(j AS integer) AS j, CAST(q AS integer) AS q
                FROM (VALUES (1, 10, 10), (1, 10, NULL), (2, 20, 20), (NULL, 50, 50)) t(k, j, q)
                """,
                """
                CREATE TABLE IF NOT EXISTS memory.default.v2_rdf_build_nulls AS
                SELECT CAST(k AS integer) AS k, CAST(q AS integer) AS q
                FROM (VALUES (1, CAST(NULL AS integer)), (2, CAST(NULL AS integer))) t(k, q)
                """,
        };

        record RangeCase(String name, JoinType type, int keys, String sql, long expectedResultRows, long expectedProbeOutputRows) {}

        List<RangeCase> cases = ImmutableList.of(
                // Key DF {1, 2} matches 10 probe rows; GREATER_THAN range DF (q > 10) further prunes to 5 rows;
                // join filter (b.q < p.q) keeps 4 matching rows: (1,15,10), (1,25,10), (2,30,20), (2,40,20).
                new RangeCase(
                        "values_and_nulls",
                        INNER,
                        1,
                        """
                        SELECT p.k, p.q, b.q
                        FROM memory.default.v2_rdf_probe p
                        JOIN memory.default.v2_rdf_build b ON p.k = b.k
                        WHERE b.q < p.q
                        """,
                        4,
                        5),
                // Key DF {1, 2} matches 10 rows, but all-NULL build q publishes ONLY_NULL -> GREATER_THAN prunes all rows.
                new RangeCase(
                        "all_null_range_column",
                        INNER,
                        1,
                        """
                        SELECT p.k, p.q, b.q
                        FROM memory.default.v2_rdf_probe p
                        JOIN memory.default.v2_rdf_build_nulls b ON p.k = b.k
                        WHERE b.q < p.q
                        """,
                        0,
                        0),
                // Empty build publishes NONE for both DFs -> consumer prunes all rows.
                new RangeCase(
                        "empty_build",
                        INNER,
                        1,
                        """
                        SELECT p.k, p.q, b.q
                        FROM memory.default.v2_rdf_probe p
                        JOIN memory.default.v2_rdf_build b ON p.k = b.k
                        WHERE b.k < 0 AND b.q < p.q
                        """,
                        0,
                        0),
                // The second key's DF also drops (1,11,25), and the join filter keeps (1,10,15), (2,20,30), (2,20,40).
                new RangeCase(
                        "two_keys",
                        INNER,
                        2,
                        """
                        SELECT p.k, p.q, b.q
                        FROM memory.default.v2_rdf_probe p
                        JOIN memory.default.v2_rdf_build b ON p.k = b.k AND p.j = b.j
                        WHERE b.q < p.q
                        """,
                        3,
                        4),
                // The two build rows with a NULL key or a NULL q also leave the join, unmatched.
                new RangeCase(
                        "two_keys_right_join",
                        RIGHT,
                        2,
                        """
                        SELECT p.k, p.q, b.q
                        FROM memory.default.v2_rdf_probe p
                        RIGHT JOIN memory.default.v2_rdf_build b ON p.k = b.k AND p.j = b.j AND b.q < p.q
                        """,
                        5,
                        4));

        for (RangeCase rangeCase : cases) {
            QualificationCase.Builder builder = statement(
                    "range_df_join_" + rangeCase.name(),
                    JOIN,
                    rangeCase.sql())
                    .setup(setup)
                    .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                    .session(JOIN_REORDERING_STRATEGY, "NONE")
                    .session(TASK_CONCURRENCY, "4")
                    .operators("DynamicFilterSourceOperator", "HashBuilderOperator", "LookupJoinOperator")
                    .runsOnV2("HashBuilderSink", "HashJoinOperator");
            if (rangeCase.keys() > 1) {
                // Several builders each collect their part of the domains
                builder.session(JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT, "0")
                        .runsOnV2("HashBuildStagingSink", "HashBuildFinalizerSource", "HashBuildFinalizer", "HashJoinOperator");
            }
            if (rangeCase.name().equals("empty_build")) {
                // Keep the probe stage running to exercise NONE dynamic-filter pruning instead of join short-circuit cancellation.
                builder.session(JOIN_SHORT_CIRCUIT_ENABLED, "false");
            }
            QualificationCase testCase = builder.build();
            Comparison comparison = parity.assertParity(testCase);
            String plan = distributedPlan(testCase);
            assertThat(comparison.v2().result().orElseThrow().getRowCount()).describedAs(plan).isEqualTo(rangeCase.expectedResultRows());
            assertThat(comparison.stock().operatorTypes()).describedAs(plan).contains("DynamicFilterSourceOperator");
            assertThat(comparison.v2().operatorTypes()).describedAs(plan).doesNotContain("DynamicFilterSourceOperator");
            assertExactRoute(plan, comparison.v2(), ImmutableMap.of());

            List<StageInfo> stages = stages(comparison.stock());
            StageInfo joining = getOnlyElement(stages.stream().filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).matches()).toList());
            JoinNode join = (JoinNode) searchFrom(joining.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).findOnlyElement();
            assertThat(join.getType()).describedAs(plan).isEqualTo(rangeCase.type());
            assertThat(join.getDistributionType()).describedAs(plan).contains(PARTITIONED);
            assertThat(join.getCriteria()).describedAs(plan).hasSize(rangeCase.keys()).allSatisfy(clause -> assertThat(clause.getLeft().type()).isEqualTo(IntegerType.INTEGER));
            assertThat(join.getFilter()).describedAs(plan).isPresent();
            assertThat(drivers(comparison.v2(), joining, rangeCase.keys() > 1 ? "HashBuildFinalizer" : "HashBuilderSink")).describedAs(plan).isNotEmpty().containsOnly(rangeCase.keys() > 1 ? 4 : 1);
            assertThat(join.getDynamicFilters()).describedAs(plan).hasSize(rangeCase.keys() + 1);
            assertThat(join.getDynamicFilters().values()).describedAs(plan).containsAll(join.getCriteria().stream().map(EquiJoinClause::getRight).toList());

            // Every dynamic filter completes on stock and V2 with identical simplified domains.
            DynamicFiltersStats stockFilters = queryInfo(comparison.stock()).getQueryStats().getDynamicFiltersStats();
            DynamicFiltersStats v2Filters = queryInfo(comparison.v2()).getQueryStats().getDynamicFiltersStats();
            assertThat(stockFilters.getTotalDynamicFilters()).describedAs(plan).isEqualTo(rangeCase.keys() + 1);
            assertThat(stockFilters.getDynamicFiltersCompleted()).describedAs(plan).isEqualTo(rangeCase.keys() + 1);
            assertThat(v2Filters.getTotalDynamicFilters()).describedAs(plan).isEqualTo(rangeCase.keys() + 1);
            assertThat(v2Filters.getDynamicFiltersCompleted()).describedAs(plan).isEqualTo(rangeCase.keys() + 1);
            assertEqualsIgnoreOrder(v2Filters.getDynamicFilterDomainStats(), stockFilters.getDynamicFilterDomainStats(), plan);

            // Consumer scan stage applies each EQUAL and the GREATER_THAN and prunes identically to stock.
            StageInfo probeStage = getOnlyElement(stages.stream()
                    .filter(stage -> searchFrom(stage.plan().getRoot())
                            .where(node -> node instanceof FilterNode filter && DynamicFilters.extractDynamicFilters(filter.getPredicate()).dynamicConjuncts().stream()
                                    .anyMatch(descriptor -> descriptor.getOperator() == GREATER_THAN && join.getDynamicFilters().containsKey(descriptor.getId())))
                            .matches())
                    .toList());
            assertThat(probeStage).describedAs(plan).isNotEqualTo(joining);
            List<DynamicFilters.Descriptor> consumerDescriptors = searchFrom(probeStage.plan().getRoot())
                    .whereIsInstanceOfAny(FilterNode.class)
                    .findAll().stream()
                    .flatMap(node -> DynamicFilters.extractDynamicFilters(((FilterNode) node).getPredicate()).dynamicConjuncts().stream())
                    .toList();
            assertEqualsIgnoreOrder(
                    consumerDescriptors.stream().map(DynamicFilters.Descriptor::getOperator).toList(),
                    ImmutableList.<ComparisonOperator>builder().addAll(nCopies(rangeCase.keys(), EQUAL)).add(GREATER_THAN).build(),
                    plan);
            List<TaskRoute> v2ProbeTasks = tasks(comparison.v2(), probeStage);
            List<TaskRoute> stockProbeTasks = tasks(comparison.stock(), probeStage);
            if (rangeCase.expectedProbeOutputRows() > 0) {
                assertThat(v2ProbeTasks).describedAs(plan).isNotEmpty();
            }
            long v2ProbeOut = v2ProbeTasks.isEmpty() ? 0L : operatorRows(comparison.v2(), probeStage, "PartitionedOutputSink").getFirst();
            long stockProbeOut = stockProbeTasks.isEmpty() ? 0L : operatorRows(comparison.stock(), probeStage, "PartitionedOutputOperator").getFirst();
            assertThat(v2ProbeOut).describedAs(plan).isEqualTo(stockProbeOut).isEqualTo(rangeCase.expectedProbeOutputRows());
        }
    }

    @Test
    public void testAssignUniqueIdFilteredIntegerJoinRoute()
    {
        // TPC-DS q16/q94 stage 2 JoinNode 338 pattern on default session properties (memory tables
        // keep default CBO PARTITIONED join distribution):
        // - order 1 has duplicate probe rows (1, 10) and multiple build warehouses {10, 20, 30}
        //   (both duplicates survive streaming distinct via unique IDs; probe row (1, NULL) does not match);
        // - order 2 has build warehouses {NULL, 10} against probe (2, 10) -> no match;
        // - order 3 has NULL warehouse on both sides -> no match;
        // - order 4 has only matching warehouse 99 -> no match;
        // - order 5 has a different warehouse on build (50 vs 51) -> excluded by NOT EXISTS on returns.
        QualificationCase testCase = statement(
                "assign_unique_id_filtered_integer_join",
                JOIN,
                """
                SELECT count(DISTINCT s1.order_number), sum(s1.cost), sum(s1.profit)
                FROM memory.default.v2_q16_sales s1
                WHERE EXISTS (
                    SELECT *
                    FROM memory.default.v2_q16_sales s2
                    WHERE s1.order_number = s2.order_number
                      AND s1.warehouse_sk <> s2.warehouse_sk
                )
                  AND NOT EXISTS (
                    SELECT *
                    FROM memory.default.v2_q16_returns r1
                    WHERE s1.order_number = r1.order_number
                )
                """)
                .setup(
                        """
                        CREATE TABLE IF NOT EXISTS memory.default.v2_q16_sales AS
                        SELECT CAST(order_number AS integer) AS order_number,
                               CAST(warehouse_sk AS integer) AS warehouse_sk,
                               CAST(cost AS decimal(7, 2)) AS cost,
                               CAST(profit AS decimal(7, 2)) AS profit
                        FROM (VALUES
                            (1, 10, 100.00, 10.00),
                            (1, 10, 100.00, 10.00),
                            (1, 20, 200.00, 20.00),
                            (1, 30, 300.00, 30.00),
                            (1, NULL, 400.00, 40.00),
                            (2, 10, 50.00, 5.00),
                            (2, NULL, 60.00, 6.00),
                            (3, NULL, 70.00, 7.00),
                            (4, 99, 80.00, 8.00),
                            (5, 50, 90.00, 9.00),
                            (5, 51, 95.00, 9.50)) t(order_number, warehouse_sk, cost, profit)
                        """,
                        """
                        CREATE TABLE IF NOT EXISTS memory.default.v2_q16_returns AS
                        SELECT CAST(order_number AS integer) AS order_number
                        FROM (VALUES (5)) t(order_number)
                        """)
                .operators("AssignUniqueIdOperator", "DynamicFilterSourceOperator", "HashBuilderOperator", "LookupJoinOperator", "StreamingAggregationOperator")
                .runsOnV2("AssignUniqueIdOperator", "HashBuilderSink", "HashJoinOperator", "StreamingAggregationOperator")
                .build();
        Comparison comparison = parity.assertParity(testCase);
        String plan = distributedPlan(testCase);
        // Only order 1's four non-NULL warehouse rows survive: (1,10) x2 + (1,20) + (1,30) -> cost=700.00, profit=70.00.
        List<Object> row = getOnlyElement(comparison.v2().result().orElseThrow().getMaterializedRows()).getFields();
        assertThat(row).describedAs(plan).containsExactly(1L, new BigDecimal("700.00"), new BigDecimal("70.00"));
        assertThat(comparison.stock().operatorTypes()).describedAs(plan).contains("DynamicFilterSourceOperator");
        assertThat(comparison.v2().operatorTypes()).describedAs(plan).doesNotContain("DynamicFilterSourceOperator");
        assertExactRoute(plan, comparison.v2(), ImmutableMap.of());
        assertThat(stages(comparison.stock()).stream()
                .flatMap(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).findAll().stream())
                .map(JoinNode.class::cast)
                .filter(join -> join.getType() == INNER &&
                        join.getDistributionType().equals(Optional.of(PARTITIONED)) &&
                        join.getCriteria().size() == 1 &&
                        join.getCriteria().getFirst().getLeft().type().equals(INTEGER) &&
                        join.getFilter().isPresent() &&
                        join.getDynamicFilters().size() == 1 &&
                        join.getLeft() instanceof AssignUniqueId unique &&
                        unique.getSource() instanceof RemoteSourceNode remote &&
                        remote.getExchangeType() == REPARTITION))
                .describedAs(plan)
                .hasSize(1);
    }

    @Test
    public void testMultiKeyGroupedBuildJoinRoute()
    {
        // Shape 1 (TPC-DS q14a s9/42/75): 3-key INTEGER INNER join over INTERSECT (multi-input LOCAL REPARTITION -> FINAL -> Filter).
        QualificationCase intersectGrouped = statement(
                "multi_key_intersect_grouped_build",
                JOIN,
                """
                WITH common AS (
                    SELECT CAST(partkey % 20 AS integer) AS k1, CAST(suppkey % 10 AS integer) AS k2, CAST(linenumber AS integer) AS k3
                    FROM lineitem
                    WHERE shipmode = 'AIR'
                    INTERSECT
                    SELECT CAST(partkey % 20 AS integer) AS k1, CAST(suppkey % 10 AS integer) AS k2, CAST(linenumber AS integer) AS k3
                    FROM lineitem
                    WHERE shipmode = 'MAIL'
                    INTERSECT
                    SELECT CAST(partkey % 20 AS integer) AS k1, CAST(suppkey % 10 AS integer) AS k2, CAST(linenumber AS integer) AS k3
                    FROM lineitem
                    WHERE shipmode = 'RAIL'
                )
                SELECT count(*)
                FROM lineitem l
                JOIN common c
                  ON CAST(l.partkey % 20 AS integer) = c.k1
                 AND CAST(l.suppkey % 10 AS integer) = c.k2
                 AND CAST(l.linenumber AS integer) = c.k3
                WHERE l.shipmode = 'SHIP'
                """)
                .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                .session(TASK_CONCURRENCY, "4")
                .operators("DynamicFilterSourceOperator", "HashBuilderOperator", "LookupJoinOperator", "HashAggregationOperator")
                .runsOnV2("HashBuilderSink", "HashJoinOperator", "HashAggregationOperator")
                .build();
        Comparison intersectComparison = parity.assertParity(intersectGrouped);
        String intersectPlan = distributedPlan(intersectGrouped);
        assertThat((Long) intersectComparison.v2().result().orElseThrow().getOnlyValue()).describedAs(intersectPlan).isPositive();
        assertExactRoute(intersectPlan, intersectComparison.v2(), ImmutableMap.of());
        assertThat(stages(intersectComparison.stock()).stream()
                .flatMap(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).findAll().stream())
                .map(JoinNode.class::cast)
                .filter(join -> join.getCriteria().size() == 3 &&
                        searchFrom(join.getRight()).where(node -> node instanceof ExchangeNode exchange &&
                                exchange.getScope() == LOCAL && exchange.getType() == REPARTITION && exchange.getSources().size() == 3).matches()))
                .describedAs(intersectPlan)
                .hasSize(1);

        // Shape 2 (TPC-DS q14b s1): 3-key INTEGER INNER join with Filter > CrossJoin > FINAL > LOCAL HASH on both probe and build.
        QualificationCase crossGrouped = statement(
                "multi_key_cross_grouped_build",
                JOIN,
                """
                WITH avg_qty AS (
                    SELECT avg(CAST(quantity AS decimal(17, 2))) AS avg_q
                    FROM lineitem
                    WHERE orderkey <= 2000
                ),
                left_groups AS (
                    SELECT CAST(partkey % 15 AS integer) AS k1, CAST(suppkey % 7 AS integer) AS k2, CAST(linenumber AS integer) AS k3,
                           sum(CAST(quantity AS decimal(17, 2))) AS total_q
                    FROM lineitem
                    WHERE shipmode = 'AIR'
                    GROUP BY CAST(partkey % 15 AS integer), CAST(suppkey % 7 AS integer), CAST(linenumber AS integer)
                    HAVING sum(CAST(quantity AS decimal(17, 2))) > (SELECT avg_q FROM avg_qty)
                ),
                right_groups AS (
                    SELECT CAST(partkey % 15 AS integer) AS k1, CAST(suppkey % 7 AS integer) AS k2, CAST(linenumber AS integer) AS k3,
                           sum(CAST(quantity AS decimal(17, 2))) AS total_q
                    FROM lineitem
                    WHERE shipmode = 'MAIL'
                    GROUP BY CAST(partkey % 15 AS integer), CAST(suppkey % 7 AS integer), CAST(linenumber AS integer)
                    HAVING sum(CAST(quantity AS decimal(17, 2))) > (SELECT avg_q FROM avg_qty)
                )
                SELECT 'store' AS channel, l.k1, l.k2, l.k3, l.total_q, r.total_q
                FROM left_groups l
                JOIN right_groups r ON l.k1 = r.k1 AND l.k2 = r.k2 AND l.k3 = r.k3
                ORDER BY l.k1, l.k2, l.k3
                LIMIT 20
                """)
                .ordered()
                .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                .session(TASK_CONCURRENCY, "4")
                .operators("DynamicFilterSourceOperator", "HashBuilderOperator", "LookupJoinOperator", "NestedLoopJoinOperator", "HashAggregationOperator")
                .runsOnV2("HashBuilderSink", "HashJoinOperator", "NestedLoopJoinOperator", "HashAggregationOperator")
                .build();
        Comparison crossComparison = parity.assertParity(crossGrouped);
        String crossPlan = distributedPlan(crossGrouped);
        assertThat(crossComparison.v2().result().orElseThrow().getRowCount()).describedAs(crossPlan).isPositive();
        assertExactRoute(crossPlan, crossComparison.v2(), ImmutableMap.of());
        assertThat(stages(crossComparison.stock()).stream()
                .flatMap(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).findAll().stream())
                .map(JoinNode.class::cast)
                .filter(join -> join.getCriteria().size() == 3 &&
                        searchFrom(join.getLeft()).where(node -> node instanceof JoinNode cross && cross.isCrossJoin()).matches() &&
                        searchFrom(join.getRight()).where(node -> node instanceof JoinNode cross && cross.isCrossJoin()).matches()))
                .describedAs(crossPlan)
                .hasSize(1);
    }

    @Test
    public void testGroupedProbeKeyJoinRoute()
    {
        assertKeyJoinStageOnV2(GROUPED_PROBE_KEY_JOIN, VarcharType.class, 1, true);
    }

    @Test
    public void testGroupedBuildKeyJoinRoute()
    {
        assertKeyJoinStageOnV2(GROUPED_BUILD_KEY_JOIN, CharType.class, 1, true);
        assertKeyJoinStageOnV2(GROUPED_JOIN_BUILD_JOIN, BigintType.class, 3, true);
    }

    /**
     * TPC-DS Q58 joins revenues grouped on the CHAR(16) item ID, and its empty answer on the tiny schema cannot
     * show a dynamic filter that drops build keys. Here the partitioned join on the CHAR(16) clerk, whose build
     * is grouped in the join's stage, completes its dynamic filters on V2 with the domains stock collects.
     */
    @Test
    public void testGroupedBuildKeyJoinDynamicFilters()
    {
        Comparison comparison = parity.assertParity(GROUPED_BUILD_KEY_JOIN);
        String plan = distributedPlan(GROUPED_BUILD_KEY_JOIN);
        JoinNode join = getOnlyElement(stages(comparison.stock()).stream()
                .flatMap(stage -> keyJoins(stage, CharType.class).stream())
                .toList());
        assertThat(join.getDistributionType()).describedAs(plan).contains(PARTITIONED);
        Set<DynamicFilterId> filters = join.getDynamicFilters().keySet();
        assertThat(filters).describedAs(plan).isNotEmpty();

        // The join's dynamic filters complete on stock and V2 with identical simplified domains.
        List<DynamicFilterDomainStats> stockDomains = queryInfo(comparison.stock()).getQueryStats().getDynamicFiltersStats().getDynamicFilterDomainStats().stream()
                .filter(domain -> filters.contains(domain.getDynamicFilterId()))
                .toList();
        List<DynamicFilterDomainStats> v2Domains = queryInfo(comparison.v2()).getQueryStats().getDynamicFiltersStats().getDynamicFilterDomainStats().stream()
                .filter(domain -> filters.contains(domain.getDynamicFilterId()))
                .toList();
        assertEqualsIgnoreOrder(stockDomains.stream().map(DynamicFilterDomainStats::getDynamicFilterId).toList(), filters, plan);
        assertEqualsIgnoreOrder(v2Domains, stockDomains, plan);
    }

    @Test
    public void testGroupedBuildLeftJoinRoute()
    {
        assertKeyJoinStageOnV2(GROUPED_BUILD_CHAR_LEFT_JOIN, CharType.class, LEFT, 1, false);
        assertKeyJoinStageOnV2(EMPTY_GROUPED_BUILD_LEFT_JOIN, IntegerType.class, LEFT, 1, false);
        assertKeyJoinStageOnV2(NULL_KEY_GROUPED_BUILD_LEFT_JOIN, IntegerType.class, LEFT, 1, false);
    }

    @Test
    public void testLeftJoinRoute()
    {
        // TPC-H Q17 pads the line items of a brand's parts with the average quantity of their part. Here the
        // inner join with the parts is the probe, and parts never shipped by AIR in large quantities pad.
        List<JoinNode> nested = assertLeftJoinStageOnV2(partitionedLeftJoin(
                "nested_probe_left_join",
                """
                SELECT count(*), count(a.average), sum(l.extendedprice)
                FROM memory.default.v2_lineitem l
                JOIN memory.default.v2_part p ON p.partkey = l.partkey
                LEFT JOIN (SELECT partkey, 0.2 * avg(quantity) average FROM memory.default.v2_lineitem WHERE shipmode = 'AIR' AND quantity > 45 GROUP BY partkey) a
                ON l.partkey = a.partkey
                WHERE p.brand = 'Brand#23'
                """), 1, ImmutableList.of(BIGINT), false);
        assertThat(searchFrom(getOnlyElement(nested).getLeft()).whereIsInstanceOfAny(JoinNode.class).matches()).isTrue();

        // TPC-H Q21 looks for another supplier's late line item of the same order. A line item whose
        // order has no other late line item matches only rows the filter rejects, and pads once.
        assertLeftJoinStageOnV2(partitionedLeftJoin(
                "filtered_left_join",
                """
                SELECT count(*), count(l3.suppkey), sum(l1.extendedprice)
                FROM memory.default.v2_lineitem l1
                LEFT JOIN (SELECT orderkey, suppkey FROM memory.default.v2_lineitem WHERE receiptdate > commitdate) l3
                ON l3.orderkey = l1.orderkey AND l3.suppkey <> l1.suppkey
                """), 1, ImmutableList.of(BIGINT), true);

        // TPC-H Q20 pads each part supplier with the quantity it shipped in a year, grouped on both keys
        assertLeftJoinStageOnV2(partitionedLeftJoin(
                "two_key_left_join",
                """
                SELECT count(*), count(s.quantity), sum(s.quantity), sum(ps.availqty)
                FROM memory.default.v2_partsupp ps
                LEFT JOIN (SELECT partkey, suppkey, 0.5 * sum(quantity) quantity FROM memory.default.v2_lineitem
                        WHERE shipdate >= DATE '1994-01-01' AND shipdate < DATE '1995-01-01' GROUP BY partkey, suppkey) s
                ON ps.partkey = s.partkey AND ps.suppkey = s.suppkey
                """), 1, ImmutableList.of(BIGINT, BIGINT), false);

        // TPC-DS Q78 pads store sales grouped on three INTEGER keys with web and catalog sales grouped on them.
        // Here TRUCK shipments meet the AIR and MAIL shipments of their part, supplier and year.
        assertLeftJoinStageOnV2(partitionedLeftJoin(
                "three_key_left_join",
                """
                SELECT count(*), count(a.quantity), count(m.quantity), sum(t.quantity - coalesce(a.quantity, 0) - coalesce(m.quantity, 0))
                FROM (SELECT partkey, suppkey, shipyear, sum(quantity) quantity FROM memory.default.v2_yearly_lineitem WHERE shipmode = 'TRUCK' GROUP BY partkey, suppkey, shipyear) t
                LEFT JOIN (SELECT partkey, suppkey, shipyear, sum(quantity) quantity FROM memory.default.v2_yearly_lineitem WHERE shipmode = 'AIR' GROUP BY partkey, suppkey, shipyear) a
                ON t.partkey = a.partkey AND t.suppkey = a.suppkey AND t.shipyear = a.shipyear
                LEFT JOIN (SELECT partkey, suppkey, shipyear, sum(quantity) quantity FROM memory.default.v2_yearly_lineitem WHERE shipmode = 'MAIL' GROUP BY partkey, suppkey, shipyear) m
                ON t.partkey = m.partkey AND t.suppkey = m.suppkey AND t.shipyear = m.shipyear
                """), 2, ImmutableList.of(INTEGER, INTEGER, INTEGER), false);

        // TPC-DS Q72 pads catalog sales with their INTEGER promotion from one gathered builder. Here line
        // items meet their part when it is small.
        List<JoinNode> gathered = assertLeftJoinStageOnV2(partitionedLeftJoin(
                "gathered_left_join",
                """
                SELECT count(*), count(p.retailprice), sum(l.extendedprice)
                FROM memory.default.v2_int_lineitem l
                LEFT JOIN memory.default.v2_small_int_part p ON l.partkey = p.partkey
                """), 1, ImmutableList.of(INTEGER), false);
        assertThat(getOnlyElement(gathered).getRight()).isInstanceOfSatisfying(ExchangeNode.class, exchange -> assertThat(exchange.getType()).isEqualTo(GATHER));
    }

    @Test
    public void testOuterBuildJoinRoute()
    {
        // An order whose every line item fails the filter matches on its key alone, so it comes out unmatched
        assertThat((long) computeScalar("SELECT count_if(passing = 0) FROM (SELECT count_if(l.extendedprice > o.totalprice) passing FROM orders o JOIN lineitem l ON l.orderkey = o.orderkey GROUP BY o.orderkey)"))
                .isPositive();
        for (String type : ImmutableList.of("RIGHT", "FULL")) {
            parity.assertParity(statement(
                    "filtered_%s_join".formatted(type.toLowerCase(Locale.ROOT)),
                    JOIN,
                    "SELECT count(*), count(l.orderkey), count(o.orderkey), sum(o.totalprice) FROM lineitem l %s JOIN orders o ON l.orderkey = o.orderkey AND l.extendedprice > o.totalprice".formatted(type))
                    // Keep the join as written: statistics could flip a RIGHT join into a replicated LEFT join
                    .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                    .operators("HashBuilderOperator", "LookupJoinOperator", "LookupOuterOperator")
                    .runsOnV2("TableScanBatchSource", "HashBuilderSink", "HashJoinOperator", "LookupOuterSource")
                    .build());
        }

        // Order 7's line items fill one of eight buckets, so some tasks of the colocated join get no
        // probe splits, and with no line item of negative quantity none do. Each task still emits
        // the orders of its buckets that nothing matched, with spill off or on.
        String lines = "iceberg.default.v2_bucketed_lines";
        for (String type : ImmutableList.of("RIGHT", "FULL")) {
            for (Map.Entry<String, String> probe : ImmutableMap.of("one_bucket", lines, "pruned", "(SELECT * FROM %s WHERE quantity < 0)".formatted(lines)).entrySet()) {
                for (boolean spill : ImmutableList.of(false, true)) {
                    String outer = spill ? "ReplayAndOuterSource" : "LookupOuterSource";
                    Comparison comparison = parity.assertParity(statement(
                            "%s_join_%s_probe%s".formatted(type.toLowerCase(Locale.ROOT), probe.getKey(), spill ? "_spilled" : ""),
                            JOIN,
                            "SELECT count(*), count(l.quantity), sum(o.totalprice) FROM %s l %s JOIN iceberg.default.v2_bucketed_orders o ON l.orderkey = o.orderkey".formatted(probe.getValue(), type))
                            .setup(
                                    "CREATE TABLE IF NOT EXISTS iceberg.default.v2_bucketed_orders WITH (partitioning = ARRAY['bucket(orderkey, 8)']) AS SELECT orderkey, totalprice FROM tpch.tiny.orders",
                                    "CREATE TABLE IF NOT EXISTS %s WITH (partitioning = ARRAY['bucket(orderkey, 8)']) AS SELECT orderkey, quantity FROM tpch.tiny.lineitem WHERE orderkey = 7".formatted(lines))
                            // Keep the join as written: statistics could flip a RIGHT join into a replicated LEFT join
                            .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                            .session(SPILL_ENABLED, String.valueOf(spill))
                            .operators("HashBuilderOperator", "LookupJoinOperator", "LookupOuterOperator")
                            .runsOnV2("TableScanBatchSource", "HashBuilderSink", outer)
                            .build());
                    StageInfo stage = getOnlyElement(stages(comparison.v2()).stream().filter(info -> searchFrom(info.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).matches()).toList());
                    assertThat(stage.plan().getPartitionedSources()).hasSize(2);
                    assertThat(tasks(comparison.v2(), stage)).anySatisfy(task -> {
                        assertThat(task.pipelineTypes()).noneMatch(operators -> operators.contains("HashJoinOperator"));
                        assertThat(ExecutionRoute.operatorRows(ImmutableList.of(task), outer).getLast()).isPositive();
                    });
                }
            }
        }
    }

    @Test
    public void testZeroKeyJoinRoute()
    {
        // An outer join without criteria runs as stock runs it, a hash join on no keys. Without a filter every pair matches,
        // so only a FULL join with no line items emits its orders unmatched. A filter decides each pair, testing an OR on
        // every pair or searching the one bucket sorted on a range. Stock moves the filter of an INNER join without criteria
        // above a cross join. A LEFT join replicates its build to the line items each task scans. A RIGHT or FULL join meets
        // both inputs in one task, which scans one order's line items when only those can match. Stock spills none of these:
        // their probes are scanned, or their builds are outer. So with spill on, V2 replays none.
        String join = "FROM (SELECT * FROM lineitem WHERE orderkey %% 1024 = 1 AND quantity > %s) l %s JOIN (SELECT * FROM orders WHERE orderkey %% 1024 = 1) o ON TRUE";
        String filtered = "FROM (SELECT * FROM lineitem WHERE orderkey %% 1024 = 1) l %s JOIN (SELECT * FROM orders WHERE orderkey %% 1024 = 1) o ON %s";
        Map<String, String> joins = ImmutableMap.<String, String>builder()
                .put("left_on_true", join.formatted(0, "LEFT"))
                .put("right_scanned", "FROM lineitem l RIGHT JOIN (SELECT * FROM orders WHERE orderkey % 1024 = 1) o ON l.orderkey = 1025")
                .put("full_on_true", join.formatted(0, "FULL"))
                .put("full_unmatched", join.formatted(50, "FULL"))
                .put("left_or", filtered.formatted("LEFT", "l.orderkey > o.orderkey OR l.quantity < 10"))
                .put("left_sortable", filtered.formatted("LEFT", "o.totalprice < l.extendedprice * 4"))
                .put("right_sortable", filtered.formatted("RIGHT", "o.totalprice < l.extendedprice * 4"))
                .put("full_or", filtered.formatted("FULL", "l.orderkey > o.orderkey OR o.totalprice > 300000"))
                .buildOrThrow();
        for (Map.Entry<String, String> entry : joins.entrySet()) {
            boolean outer = entry.getKey().startsWith("right") || entry.getKey().startsWith("full");
            for (boolean spill : ImmutableList.of(false, true)) {
                Comparison comparison = parity.assertParity(statement(
                        "zero_key_%s_join%s".formatted(entry.getKey(), spill ? "_spilled" : ""),
                        JOIN,
                        "SELECT count(*), count(l.orderkey), count(o.orderkey), sum(o.totalprice) " + entry.getValue())
                        // Keep the join as written: statistics could flip a RIGHT join into a replicated LEFT join
                        .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                        .session(SPILL_ENABLED, String.valueOf(spill))
                        .operators(outer ? new String[] {"HashBuilderOperator", "LookupJoinOperator", "LookupOuterOperator"} : new String[] {"HashBuilderOperator", "LookupJoinOperator"})
                        .runsOnV2(outer ? new String[] {"HashBuilderSink", "HashJoinOperator", "LookupOuterSource"} : new String[] {"HashBuilderSink", "HashJoinOperator"})
                        .build());
                assertThat(comparison.v2().route().tasks()).allSatisfy(task -> assertThat(task.pipelineTypes()).noneMatch(operators -> operators.contains("ReplayAndOuterSource")));
            }
        }

        // Without an external constant-key ProjectOperator under the join id, EXPLAIN ANALYZE VERBOSE
        // keeps HashBuilderSink and HashJoinOperator stats separate under the JoinNode instead of
        // merging build and probe inputs under ProjectOperator.
        Comparison explain = parity.assertParity(statement(
                "zero_key_explain_analyze_verbose",
                JOIN,
                "EXPLAIN ANALYZE VERBOSE SELECT count(*), count(l.orderkey), count(o.orderkey), sum(o.totalprice) " + join.formatted(0, "LEFT"))
                .incomparableResult()
                .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                .operators("ExplainAnalyzeOperator", "HashBuilderOperator", "LookupJoinOperator")
                .runsOnV2("ExplainAnalyzeOperator", "HashBuilderSink", "HashJoinOperator")
                .build());
        List<StageInfo> v2Stages = stages(explain.v2());
        StageInfo joinStage = getOnlyElement(v2Stages.stream()
                .filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).matches())
                .toList());
        JoinNode joinNode = (JoinNode) searchFrom(joinStage.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).findOnlyElement();
        PlanNodeStats joinStats = PlanNodeStatsSummarizer.aggregateStageStats(v2Stages).get(joinNode.getId());
        assertThat(joinStats.getOperatorTypes()).containsExactlyInAnyOrder("HashBuilderSink", "HashJoinOperator");
        assertThat(joinStats.getOperatorInputPositionsAverages()).containsOnlyKeys("HashBuilderSink", "HashJoinOperator");
        assertThat(joinStats.getOperatorInputPositionsStdDevs()).containsOnlyKeys("HashBuilderSink", "HashJoinOperator");
        assertThat(joinStats.getOperatorInputPositionsAverages().get("HashBuilderSink")).isPositive();
        assertThat(joinStats.getOperatorInputPositionsAverages().get("HashJoinOperator")).isPositive();
        assertThat(joinStage.tasks()).allSatisfy(task -> assertThat(task.stats().pipelines().stream()
                .flatMap(pipeline -> pipeline.getOperatorSummaries().stream())
                .filter(summary -> summary.getPlanNodeId().equals(joinNode.getId()))
                .map(summary -> summary.getOperatorType()))
                .doesNotContain("ProjectOperator"));
    }

    @Test
    public void testSortedJoinFilterRoute()
    {
        // Keyed joins with deterministic top-level AND inequality filters sort each equal-key build chain
        // and binary-search lower bounds while stopping early at upper bounds. Cover INNER, LEFT, RIGHT, FULL,
        // one-sided and BETWEEN bounds, NULL/NaN build sort values, all-NULL/NaN groups, NULL probe bounds,
        // unique-key and duplicate-key builds, VARCHAR sort columns, empty builds, and spill.
        // Key 0 is all-NULL, key 1 is all-NaN, keys 2..63 mix sorted values with NULL.
        // Mixed finite + NaN in one equal-key group is verified against the SQL oracle in TestHashJoin
        // and TestUnchainedJoinTable (stock SortedPositionLinks keeps NaN in the binary-search array).
        String dupBuild =
                """
                (SELECT orderkey % 64 AS k,
                        orderkey * 10 + linenumber AS rowid,
                        CASE
                            WHEN orderkey % 64 = 0 THEN NULL
                            WHEN orderkey % 64 = 1 THEN nan()
                            WHEN linenumber = 1 THEN NULL
                            ELSE extendedprice
                        END AS price,
                        CASE WHEN orderkey % 64 = 0 THEN NULL ELSE shipmode END AS shipmode,
                        CAST(extendedprice AS decimal(12, 2)) AS dec_price
                 FROM lineitem WHERE orderkey <= 2000) b""";
        String dupProbe =
                """
                (SELECT orderkey % 64 AS k,
                        orderkey * 10 + linenumber AS rowid,
                        CASE WHEN linenumber = 1 THEN NULL ELSE extendedprice END AS price,
                        shipmode
                 FROM lineitem WHERE orderkey <= 500) p""";
        String divProbe =
                """
                (SELECT orderkey % 64 AS k,
                        orderkey * 10 + linenumber AS rowid,
                        CAST(orderkey AS bigint) AS a,
                        CASE WHEN linenumber <= 2 THEN BIGINT '0' ELSE BIGINT '1' END AS d,
                        CASE WHEN linenumber = 1 THEN NULL WHEN linenumber = 2 THEN -1.0 ELSE extendedprice + 500.0 END AS hi
                 FROM lineitem WHERE orderkey <= 500) p""";

        record SortedCase(String name, String sql, boolean outer, boolean spill, Optional<ErrorCodeSupplier> expectedError)
        {
            SortedCase(String name, String sql, boolean outer, boolean spill)
            {
                this(name, sql, outer, spill, Optional.empty());
            }
        }

        List<SortedCase> cases = ImmutableList.of(
                new SortedCase("inner_gt", "SELECT count(*), sum(p.rowid), sum(b.rowid) FROM " + dupProbe + " JOIN " + dupBuild + " ON p.k = b.k AND b.price > p.price", false, false),
                new SortedCase("inner_between", "SELECT count(*), sum(p.rowid), sum(b.rowid) FROM " + dupProbe + " JOIN " + dupBuild + " ON p.k = b.k AND b.price BETWEEN p.price - 500.0 AND p.price + 500.0", false, false),
                new SortedCase("left_between", "SELECT count(*), count(b.rowid), sum(p.rowid), sum(b.rowid) FROM " + dupProbe + " LEFT JOIN " + dupBuild + " ON p.k = b.k AND b.price BETWEEN p.price - 500.0 AND p.price + 500.0", false, false),
                new SortedCase("right_gt", "SELECT count(*), count(p.rowid), count(b.rowid), sum(p.rowid), sum(b.rowid), count_if(is_nan(b.price)) FROM " + dupProbe + " RIGHT JOIN " + dupBuild + " ON p.k = b.k AND b.price > p.price", true, false),
                new SortedCase("full_between", "SELECT count(*), count(p.rowid), count(b.rowid), sum(p.rowid), sum(b.rowid), count_if(is_nan(b.price)) FROM " + dupProbe + " FULL JOIN " + dupBuild + " ON p.k = b.k AND b.price BETWEEN p.price - 500.0 AND p.price + 500.0", true, false),
                new SortedCase("unique_key_between", "SELECT count(*), sum(o.orderkey) FROM lineitem l JOIN orders o ON l.orderkey = o.orderkey AND o.totalprice BETWEEN l.extendedprice AND l.extendedprice + 50000.0", false, false),
                new SortedCase("varchar_between", "SELECT count(*), count(b.shipmode), sum(b.rowid) FROM " + dupProbe + " LEFT JOIN " + dupBuild + " ON p.k = b.k AND b.shipmode >= p.shipmode AND b.shipmode <= p.shipmode || 'Z'", false, false),
                new SortedCase("varchar_nonpacked_between", "SELECT count(*), count(b.shipmode), sum(b.dec_price) FROM " + dupProbe + " LEFT JOIN " + dupBuild + " ON p.k = b.k AND b.shipmode >= p.shipmode AND b.shipmode <= p.shipmode || 'Z'", false, false),
                new SortedCase("empty_build", "SELECT count(*), count(b.price), sum(p.rowid) FROM " + dupProbe + " LEFT JOIN (SELECT orderkey % 64 AS k, extendedprice AS price FROM lineitem WHERE quantity < 0) b ON p.k = b.k AND b.price < p.price", false, false),
                new SortedCase("left_between_spilled", "SELECT count(*), count(b.rowid), sum(p.rowid), sum(b.rowid) FROM " + dupProbe + " LEFT JOIN " + dupBuild + " ON p.k = b.k AND b.price BETWEEN p.price - 500.0 AND p.price + 500.0", false, true),
                // Use LEFT JOIN so ReorderJoins keeps p on the probe side and computed probe bounds stay in the join filter
                new SortedCase(
                        "multi_probe_computed_second",
                        "SELECT count(*), count(b.rowid), sum(p.rowid), sum(b.rowid) FROM (SELECT orderkey % 64 AS k, extendedprice AS lo, extendedprice + 5000.0 AS hi, orderkey * 10 + linenumber AS rowid FROM lineitem WHERE orderkey <= 500) p LEFT JOIN " + dupBuild + " ON p.k = b.k AND b.price >= p.lo AND b.price <= p.hi + 500.0",
                        false,
                        false),
                new SortedCase(
                        "multi_probe_varchar_slot0",
                        "SELECT count(*), count(b.rowid), sum(p.rowid), sum(b.rowid) FROM (SELECT orderkey % 64 AS k, orderstatus AS tag, totalprice AS hi, orderkey AS rowid FROM orders WHERE orderkey <= 2000) p LEFT JOIN " + dupBuild + " ON p.k = b.k AND b.shipmode <> p.tag AND b.price <= p.hi + 500.0",
                        false,
                        false),
                new SortedCase(
                        "upper_before_throwing_lower",
                        "SELECT count(*), count(b.rowid), sum(p.rowid), sum(b.rowid) FROM " + divProbe + " LEFT JOIN " + dupBuild + " ON p.k = b.k AND b.price < p.hi AND b.price > CAST(p.a / p.d AS double)",
                        false,
                        false),
                new SortedCase(
                        "throwing_lower_before_upper",
                        "SELECT count(*), count(b.rowid), sum(p.rowid), sum(b.rowid) FROM " + divProbe + " LEFT JOIN " + dupBuild + " ON p.k = b.k AND b.price > CAST(p.a / p.d AS double) AND b.price < p.hi",
                        false,
                        false,
                        Optional.of(DIVISION_BY_ZERO)),
                // G8: two build columns (VARCHAR, DOUBLE) and two probe columns (VARCHAR, DOUBLE) read
                // out of layout order with mixed types, exercising both non-sortable OR and sorted+residual
                // direct filter evaluation.
                new SortedCase(
                        "filter_out_of_order_mixed_or",
                        "SELECT count(*), count(b.rowid), sum(p.rowid), sum(b.rowid) FROM (SELECT orderkey % 64 AS k, comment AS unused_p, orderstatus AS p_tag, totalprice AS p_price, orderkey AS rowid FROM orders WHERE orderkey <= 2000) p LEFT JOIN (SELECT orderkey % 64 AS k, comment AS unused_b, extendedprice AS b_price, shipmode AS b_tag, orderkey * 10 + linenumber AS rowid FROM lineitem WHERE orderkey <= 2000) b ON p.k = b.k AND (b.b_tag <> p.p_tag AND (b.b_price > p.p_price * 0.2 OR b.b_tag = 'AIR'))",
                        false,
                        false),
                new SortedCase(
                        "filter_out_of_order_mixed_sorted",
                        "SELECT count(*), count(b.rowid), sum(p.rowid), sum(b.rowid) FROM (SELECT orderkey % 64 AS k, comment AS unused_p, orderstatus AS p_tag, totalprice AS p_price, orderkey AS rowid FROM orders WHERE orderkey <= 2000) p LEFT JOIN (SELECT orderkey % 64 AS k, comment AS unused_b, extendedprice AS b_price, shipmode AS b_tag, orderkey * 10 + linenumber AS rowid FROM lineitem WHERE orderkey <= 2000) b ON p.k = b.k AND b.b_tag <> p.p_tag AND b.b_price >= p.p_price * 0.1 AND b.b_price <= p.p_price * 0.3",
                        false,
                        false));

        for (SortedCase testCase : cases) {
            QualificationCase.Builder builder = statement("sorted_join_" + testCase.name(), JOIN, testCase.sql())
                    .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                    .session(SPILL_ENABLED, String.valueOf(testCase.spill()))
                    .operators(testCase.outer()
                            ? new String[] {"HashBuilderOperator", "LookupJoinOperator", "LookupOuterOperator"}
                            : new String[] {"HashBuilderOperator", "LookupJoinOperator"})
                    .runsOnV2(testCase.outer()
                            ? new String[] {"HashBuilderSink", "HashJoinOperator", "LookupOuterSource"}
                            : new String[] {"HashBuilderSink", "HashJoinOperator"});
            testCase.expectedError().ifPresent(builder::fails);
            parity.assertParity(builder.build());
        }
    }

    private static QualificationCase partitionedLeftJoin(String name, String sql)
    {
        return statement(name, JOIN, sql)
                .setup(
                        "CREATE TABLE IF NOT EXISTS memory.default.v2_lineitem AS SELECT * FROM tpch.tiny.lineitem",
                        "CREATE TABLE IF NOT EXISTS memory.default.v2_part AS SELECT * FROM tpch.tiny.part",
                        "CREATE TABLE IF NOT EXISTS memory.default.v2_partsupp AS SELECT * FROM tpch.tiny.partsupp",
                        "CREATE TABLE IF NOT EXISTS memory.default.v2_int_lineitem AS SELECT CAST(partkey AS integer) partkey, quantity, extendedprice, shipmode FROM tpch.tiny.lineitem",
                        "CREATE TABLE IF NOT EXISTS memory.default.v2_small_int_part AS SELECT CAST(partkey AS integer) partkey, retailprice FROM tpch.tiny.part WHERE size < 10",
                        "CREATE TABLE IF NOT EXISTS memory.default.v2_yearly_lineitem AS " +
                                "SELECT CAST(partkey AS integer) partkey, CAST(suppkey AS integer) suppkey, CAST(year(shipdate) AS integer) shipyear, quantity, shipmode FROM tpch.tiny.lineitem")
                // Small tables with statistics would otherwise replicate their build
                .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                .operators("HashBuilderOperator", "LookupJoinOperator")
                .runsOnV2("HashBuilderSink", "HashJoinOperator")
                .build();
    }

    // The LEFT joins sit in one stage, partitioned with no dynamic filter, and every task of that stage runs each
    // hash join of the stage on V2. Parity has compared the rows with stock.
    private List<JoinNode> assertLeftJoinStageOnV2(QualificationCase testCase, int joins, List<Type> keyTypes, boolean filtered)
    {
        Comparison comparison = parity.assertParity(testCase);
        String plan = distributedPlan(testCase);
        StageInfo joining = getOnlyElement(stages(comparison.v2()).stream().filter(stage -> !leftJoins(stage).isEmpty()).toList());
        List<JoinNode> leftJoins = leftJoins(joining);
        assertThat(leftJoins).describedAs(plan)
                .hasSize(joins)
                .allSatisfy(join -> {
                    assertThat(join.getDistributionType()).contains(PARTITIONED);
                    assertThat(join.getCriteria()).extracting(clause -> clause.getLeft().type()).containsExactlyElementsOf(keyTypes);
                    assertThat(join.getFilter().isPresent()).isEqualTo(filtered);
                    assertThat(join.getDynamicFilters()).isEmpty();
                });
        int hashJoins = searchFrom(joining.plan().getRoot()).where(node -> node instanceof JoinNode join && !join.getCriteria().isEmpty()).findAll().size();
        assertExactRoute(plan, comparison.v2(), ImmutableMap.of());
        assertThat(tasks(comparison.v2(), joining)).describedAs(plan)
                .isNotEmpty()
                .allSatisfy(task -> {
                    assertThat(pipelines(task).stream().flatMap(List::stream).filter("HashJoinOperator"::equals))
                            .hasSize(hashJoins);
                });
        return leftJoins;
    }

    private static List<JoinNode> leftJoins(StageInfo stage)
    {
        return searchFrom(stage.plan().getRoot())
                .where(node -> node instanceof JoinNode join && join.getType() == LEFT)
                .findAll().stream()
                .map(JoinNode.class::cast)
                .collect(toImmutableList());
    }

    // Every join on one key of the type sits in one stage, partitioned with no residual, and every task of
    // that stage builds and probes each of them on V2. Parity has compared the rows with stock.
    private void assertKeyJoinStageOnV2(QualificationCase testCase, Class<? extends Type> keyType, int joins, boolean dynamicFilters)
    {
        assertKeyJoinStageOnV2(testCase, keyType, INNER, joins, dynamicFilters);
    }

    private void assertKeyJoinStageOnV2(QualificationCase testCase, Class<? extends Type> keyType, JoinType joinType, int joins, boolean dynamicFilters)
    {
        Comparison comparison = parity.assertParity(testCase);
        String plan = distributedPlan(testCase);
        StageInfo joining = getOnlyElement(stages(comparison.v2()).stream().filter(stage -> !keyJoins(stage, keyType).isEmpty()).toList());
        assertThat(keyJoins(joining, keyType)).describedAs(plan)
                .hasSize(joins)
                .allSatisfy(join -> {
                    assertThat(join.getType()).isEqualTo(joinType);
                    assertThat(join.getDistributionType()).contains(PARTITIONED);
                    assertThat(join.getFilter()).isEmpty();
                    assertThat(join.getDynamicFilters().isEmpty()).isNotEqualTo(dynamicFilters);
                });
        assertExactRoute(plan, comparison.v2(), ImmutableMap.of());
        assertThat(tasks(comparison.v2(), joining)).describedAs(plan)
                .isNotEmpty()
                .allSatisfy(task -> {
                    assertThat(pipelines(task).stream().flatMap(List::stream).filter("HashJoinOperator"::equals)).hasSize(joins);
                });
    }

    private static List<JoinNode> keyJoins(StageInfo stage, Class<? extends Type> keyType)
    {
        return searchFrom(stage.plan().getRoot())
                .where(node -> node instanceof JoinNode join && join.getCriteria().size() == 1 && keyType.isInstance(getOnlyElement(join.getCriteria()).getLeft().type()))
                .findAll().stream()
                .map(JoinNode.class::cast)
                .collect(toImmutableList());
    }

    @Test
    public void testSpillableJoins()
    {
        // With spill enabled, V2 runs each join the planner marks spillable: a single builder, a partitioned
        // build, padded probe rows, both sides padded, and an empty probe. These builds fit the budget.
        String probe = "memory.default.v2_null_key_probe";
        for (QualificationCase.Builder join : List.of(
                nullKeyJoin("spillable_null_key_join", "SELECT p.v, b.w FROM %s p JOIN memory.default.v2_null_key_build b ON p.k = b.k".formatted(probe))
                        .runsOnV2("HashBuilderSink", "HashJoinOperator"),
                nullKeyJoin("spillable_partitioned_build_join", "SELECT p.v, b.w FROM %s p JOIN memory.default.v2_null_key_build b ON p.k = b.k".formatted(probe))
                        .session(JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT, "0")
                        .session(TASK_CONCURRENCY, "4")
                        .runsOnV2("HashBuildStagingSink", "HashBuildFinalizerSource", "HashBuildFinalizer", "HashJoinOperator"),
                nullKeyJoin("spillable_null_key_left_join", "SELECT p.v, b.w FROM %s p LEFT JOIN memory.default.v2_null_key_build b ON p.k = b.k".formatted(probe))
                        .runsOnV2("HashBuilderSink", "HashJoinOperator"),
                nullKeyJoin("spillable_null_key_full_join", "SELECT p.v, b.w FROM %s p FULL JOIN memory.default.v2_null_key_build b ON p.k = b.k".formatted(probe))
                        .operators("HashBuilderOperator", "LookupJoinOperator", "LookupOuterOperator")
                        .runsOnV2("HashBuilderSink", "HashJoinOperator", "LookupOuterSource"),
                nullKeyJoin("spillable_empty_side_full_join", "SELECT p.v, b.w FROM (SELECT * FROM %s WHERE v = 'none') p FULL JOIN memory.default.v2_null_key_build b ON p.k = b.k".formatted(probe))
                        .operators("HashBuilderOperator", "LookupJoinOperator", "LookupOuterOperator")
                        .runsOnV2("HashBuilderSink", "HashJoinOperator", "LookupOuterSource"))) {
            Comparison comparison = parity.assertParity(join.session(SPILL_ENABLED, "true").build());
            assertThat(stages(comparison.v2()).stream().flatMap(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).findAll().stream()))
                    .isNotEmpty()
                    .allSatisfy(node -> assertThat(((JoinNode) node).isSpillable()).contains(true));
        }

        // A forced spilling join and the aggregation above it run on V2 together
        assertThat(declines(SPILLED_JOIN)).isEmpty();
    }

    private static QualificationCase patternEmptyRow(String name, String rowsPerMatch, String pattern)
    {
        return statement(
                name,
                WINDOW,
                "SELECT * FROM (VALUES (1, 10), (2, 20), (3, 15), (4, 25)) t(id, v) MATCH_RECOGNIZE(" +
                        "ORDER BY id MEASURES MATCH_NUMBER() AS mn, count(*) AS cnt " + rowsPerMatch + " PATTERN (" + pattern + ") DEFINE up AS v > PREV(v))")
                .operators("WindowOperator")
                .runsOnV2("WindowOperator")
                .build();
    }

    // What each distinct decline of the V2 run names, and the plan node it names it at
    private List<Decline> declines(QualificationCase testCase)
    {
        Outcome v2 = parity.assertParity(testCase).v2();
        List<PlanNode> nodes = stages(v2).stream()
                .flatMap(stage -> searchFrom(stage.plan().getRoot()).findAll().stream())
                .collect(toImmutableList());
        return v2.route().tasks().stream()
                .flatMap(task -> task.fallback().stream())
                .distinct()
                .map(reason -> {
                    Matcher matcher = DECLINE.matcher(reason);
                    assertThat(matcher.matches()).describedAs(reason).isTrue();
                    PlanNode node = getOnlyElement(nodes.stream().filter(candidate -> candidate.getId().equals(new PlanNodeId(matcher.group(2)))).toList());
                    return new Decline(matcher.group(1), node);
                })
                .collect(toImmutableList());
    }

    private record Decline(String subject, PlanNode node) {}

    private static QualificationCase.Builder dateKeyJoin(String name)
    {
        return statement(
                name,
                JOIN,
                """
                SELECT count(*)
                FROM memory.default.v2_orders o JOIN memory.default.v2_lineitem l ON o.orderkey = l.orderkey
                WHERE l.shipmode = 'AIR' AND o.orderdate IN (
                    SELECT o2.orderdate FROM memory.default.v2_orders o2 JOIN memory.default.v2_lineitem l2 ON o2.orderkey = l2.orderkey
                    WHERE l2.shipmode = 'MAIL' AND l2.quantity = 50)
                """)
                .setup(
                        "CREATE TABLE IF NOT EXISTS memory.default.v2_orders AS SELECT * FROM tpch.tiny.orders",
                        "CREATE TABLE IF NOT EXISTS memory.default.v2_lineitem AS SELECT * FROM tpch.tiny.lineitem")
                .operators("DynamicFilterSourceOperator", "HashBuilderOperator", "LookupJoinOperator");
    }

    private static QualificationCase.Builder dynamicFilterJoin(String name)
    {
        return selectiveJoin(name, "PARTITIONED")
                .runsOnV2("TableScanBatchSource", "FilterOperator", "PartitionedOutputSink", "HashBuilderSink", "HashJoinOperator");
    }

    private static QualificationCase.Builder broadcastDynamicFilterJoin(String name)
    {
        return selectiveJoin(name, "BROADCAST")
                .runsOnV2("TableScanBatchSource", "FilterOperator", "HashBuilderSink", "HashJoinOperator", "TaskOutputSink");
    }

    private static QualificationCase.Builder colocatedJoin(String name, String sql)
    {
        return statement(name, JOIN, sql)
                // Statistics would otherwise replicate the orders build
                .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                .operators("DynamicFilterSourceOperator", "HashBuilderOperator", "LookupJoinOperator")
                .runsOnV2("TableScanBatchSource", "FilterOperator", "HashBuilderSink", "HashJoinOperator");
    }

    private static QualificationCase.Builder selectiveSemiJoin(String name, String distribution)
    {
        return selectiveSemiJoin(
                name,
                distribution,
                """
                SELECT count(*), sum(quantity)
                FROM memory.default.v2_lineitem
                WHERE orderkey IN (SELECT orderkey FROM memory.default.v2_orders WHERE orderpriority = '1-URGENT' AND orderdate < DATE '1992-02-01')
                """);
    }

    private static QualificationCase.Builder selectiveSemiJoin(String name, String distribution, @Language("SQL") String sql)
    {
        return statement(name, JOIN, sql)
                .setup(
                        "CREATE TABLE IF NOT EXISTS memory.default.v2_orders AS SELECT * FROM tpch.tiny.orders",
                        "CREATE TABLE IF NOT EXISTS memory.default.v2_lineitem AS SELECT * FROM tpch.tiny.lineitem",
                        "CREATE TABLE IF NOT EXISTS memory.default.v2_part AS SELECT * FROM tpch.tiny.part")
                .session(FILTERING_SEMI_JOIN_TO_INNER, "false")
                .session(JOIN_DISTRIBUTION_TYPE, distribution)
                .session(TASK_CONCURRENCY, "4")
                .operators("DynamicFilterSourceOperator", "SetBuilderOperator", "HashSemiJoinOperator");
    }

    private static QualificationCase unscaledCreateTableAs()
    {
        return unscaledWrite("unscaled_create_table_as", "CREATE TABLE ${target} AS SELECT nationkey, name, regionkey FROM nation")
                .session(CLOSE_IDLE_WRITERS_TRIGGER_DURATION, "0s")
                .runsOnV2("TableWriterOperator", "TableFinishOperator")
                .build();
    }

    private static QualificationCase unscaledInsert()
    {
        return unscaledWrite("unscaled_insert", "INSERT INTO ${target} SELECT orderkey, orderstatus FROM orders WHERE orderkey < 1000")
                .setup("CREATE TABLE ${target} (orderkey bigint, orderstatus varchar(1))")
                .session(CLOSE_IDLE_WRITERS_TRIGGER_DURATION, "0s")
                .runsOnV2("TableWriterOperator", "TableFinishOperator")
                .build();
    }

    private static QualificationCase periodicIdleInsert()
    {
        return unscaledWrite("periodic_idle_insert", "INSERT INTO ${target} SELECT orderkey, orderstatus FROM orders WHERE orderkey < 1000")
                .setup("CREATE TABLE ${target} (orderkey bigint, orderstatus varchar(1))")
                .runsOnV2("TableWriterOperator", "TableFinishOperator")
                .build();
    }

    // A write to the in-process memory connector with writer scaling off and two writers in each task
    private static QualificationCase.Builder unscaledWrite(String name, String sql)
    {
        return statement(name, WRITE_AND_SPECIALIZED, sql)
                .writes("memory.default")
                .effect("SELECT * FROM ${target}")
                .session(SCALE_WRITERS, "false")
                .session(TASK_SCALE_WRITERS_ENABLED, "false")
                .session(TASK_MIN_WRITER_COUNT, "2")
                .session(TASK_CONCURRENCY, "4")
                .operators("TableWriterOperator", "TableFinishOperator", "DevNullOperator");
    }

    // A write with the default writer settings, except that idle writers stay open
    private static QualificationCase.Builder defaultWrite(String name, String sql, String schema)
    {
        return statement(name, WRITE_AND_SPECIALIZED, sql)
                .writes(schema)
                .session(CLOSE_IDLE_WRITERS_TRIGGER_DURATION, "0s")
                .operators("TableWriterOperator", "TableFinishOperator")
                .runsOnV2("TableWriterOperator", "TableFinishOperator");
    }

    // An Iceberg write that collects no statistics
    private static QualificationCase.Builder icebergWrite(String name, String sql)
    {
        return defaultWrite(name, sql, "iceberg.default")
                .session("iceberg.collect_extended_statistics_on_write", "false")
                .effect(ICEBERG_EFFECT);
    }

    // An Iceberg rewrite or merge in one writer task with one writer. These writes do not scale their writers, so
    // each writer task otherwise runs the two writers the test servers start, and on either engine each writer
    // that happens to read rows writes its own file.
    private static QualificationCase.Builder oneWriterIcebergWrite(String name, String sql)
    {
        return statement(name, WRITE_AND_SPECIALIZED, sql)
                .writes("iceberg.default")
                .effect(ICEBERG_EFFECT)
                .session(TASK_MIN_WRITER_COUNT, "1")
                .session(MAX_WRITER_TASK_COUNT, "1");
    }

    // An Iceberg write that collects the default write statistics, which both engines must leave the same
    private static QualificationCase.Builder icebergStatisticsWrite(String name, String sql)
    {
        return defaultWrite(name, sql, "iceberg.default")
                .effect(ICEBERG_EFFECT)
                .statistics();
    }

    // An Iceberg write with every default setting, whose statistics both engines must leave the same
    private static QualificationCase.Builder defaultIcebergWrite(String name, String sql)
    {
        return statement(name, WRITE_AND_SPECIALIZED, sql)
                .writes("iceberg.default")
                .effect(ICEBERG_EFFECT)
                .statistics()
                .operators("TableWriterOperator", "TableFinishOperator")
                .runsOnV2("TableWriterOperator", "TableFinishOperator");
    }

    // Iceberg prefers to partition its writes on the table's partitioning, and scales its writers
    private static void createIcebergCatalog(QueryRunner queryRunner)
            throws IOException
    {
        Path dataDirectory = Files.createDirectories(queryRunner.getCoordinator().getBaseDataDir().resolve("iceberg_data"));
        queryRunner.installPlugin(new IcebergPlugin());
        queryRunner.createCatalog("iceberg", "iceberg", ImmutableMap.of(
                "iceberg.catalog.type", "TESTING_FILE_METASTORE",
                "hive.metastore.catalog.dir", "local:///",
                "fs.local.enabled", "true",
                "local.location", dataDirectory.toString()));
        queryRunner.execute("CREATE SCHEMA iceberg.default");
    }

    // A join whose small build admits few probe rows, on tables of the memory connector, which holds the
    // probe splits until the filter completes
    private static QualificationCase.Builder selectiveJoin(String name, String distribution)
    {
        return statement(
                name,
                JOIN,
                """
                SELECT count(*), sum(l.quantity)
                FROM memory.default.v2_lineitem l JOIN memory.default.v2_orders o ON l.orderkey = o.orderkey
                WHERE o.orderpriority = '1-URGENT' AND o.orderdate < DATE '1992-02-01'
                """)
                .setup(
                        "CREATE TABLE IF NOT EXISTS memory.default.v2_orders AS SELECT * FROM tpch.tiny.orders",
                        "CREATE TABLE IF NOT EXISTS memory.default.v2_lineitem AS SELECT * FROM tpch.tiny.lineitem")
                .session(JOIN_DISTRIBUTION_TYPE, distribution)
                .session(TASK_CONCURRENCY, "4")
                .operators("DynamicFilterSourceOperator", "HashBuilderOperator", "LookupJoinOperator");
    }

    @Test
    public void testBroadcastOutputRoute()
    {
        Comparison comparison = parity.assertParity(CROSS_JOIN);
        String plan = distributedPlan(CROSS_JOIN);
        List<StageInfo> stages = stages(comparison.stock());

        StageInfo joining = getOnlyElement(stages.stream().filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).matches()).toList());
        JoinNode join = (JoinNode) searchFrom(joining.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).findOnlyElement();
        RemoteSourceNode build = (RemoteSourceNode) searchFrom(join.getRight()).whereIsInstanceOfAny(RemoteSourceNode.class).findOnlyElement();
        assertThat(build.getExchangeType()).describedAs(plan).isEqualTo(REPLICATE);
        assertScanOutputOnV2(comparison, producer(stages, build), FIXED_BROADCAST_DISTRIBUTION, plan);

        // The nation scan probes the replicated build in a source-distributed fragment, so every
        // join task runs on V2.
        assertThat(joining.plan().getPartitioning()).describedAs(plan).isEqualTo(SOURCE_DISTRIBUTION);
        assertExactRoute(plan, comparison.v2(), ImmutableMap.of());
        assertThat(tasks(comparison.v2(), joining)).describedAs(plan)
                .isNotEmpty();
    }

    @Test
    public void testGlobalCrossJoinRoute()
    {
        Comparison comparison = parity.assertParity(GLOBAL_CROSS_JOIN);
        String plan = distributedPlan(GLOBAL_CROSS_JOIN);

        // The sum of nation keys 0 through 5, and the sum of no rows
        assertThat(getOnlyElement(comparison.v2().result().orElseThrow().getMaterializedRows()).getFields()).describedAs(plan)
                .containsExactly(new BigDecimal("15.00"), null);

        // The single-node output fragment crosses two final global aggregations, each gathering one
        // remote source. The probe side is spread round robin.
        StageInfo joining = getOnlyElement(stages(comparison.v2()).stream().filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).matches()).toList());
        assertThat(joining.plan().getPartitioning()).describedAs(plan).isEqualTo(SINGLE_DISTRIBUTION);
        JoinNode join = (JoinNode) searchFrom(joining.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).findOnlyElement();
        assertThat(join.isCrossJoin()).describedAs(plan).isTrue();
        assertThat(join.getDistributionType()).describedAs(plan).contains(REPLICATED);
        assertThat(join.getLeft()).describedAs(plan).isInstanceOfSatisfying(ExchangeNode.class, probe -> {
            assertThat(probe.getScope()).isEqualTo(LOCAL);
            assertThat(probe.getType()).isEqualTo(REPARTITION);
            assertThat(probe.getPartitioningScheme().getPartitioning().getHandle()).isEqualTo(FIXED_ARBITRARY_DISTRIBUTION);
            assertGatheredGlobalAggregation(plan, getOnlyElement(probe.getSources()));
        });
        assertGatheredGlobalAggregation(plan, join.getRight());

        // V2 probes from four drivers and builds from one, and the join reads and emits the one row
        assertExactRoute(plan, comparison.v2(), ImmutableMap.of());
        assertThat(tasks(comparison.v2(), joining)).describedAs(plan).singleElement().satisfies(task -> {
            assertThat(pipelines(task)).containsExactlyInAnyOrder(
                    ImmutableList.of("RemoteExchangeSource", "LocalExchangeSink"),
                    ImmutableList.of("RemoteExchangeSource", "LocalExchangeSink"),
                    ImmutableList.of("LocalExchangeSource", "GlobalAggregationOperator", "LocalExchangeSink"),
                    ImmutableList.of("LocalExchangeSource", "GlobalAggregationOperator", "NestedLoopBuildSink"),
                    ImmutableList.of("LocalExchangeSource", "NestedLoopJoinOperator", "TaskOutputSink"));
            assertThat(task.pipelines().stream().flatMap(pipeline -> pipeline.operators().stream()).filter(operator -> operator.operatorType().equals("NestedLoopJoinOperator")))
                    .singleElement()
                    .satisfies(operator -> {
                        assertThat(operator.inputPositions()).isOne();
                        assertThat(operator.outputPositions()).isOne();
                    });
        });
        assertThat(drivers(comparison.v2(), joining, "NestedLoopJoinOperator")).describedAs(plan).containsExactly(4);
        assertThat(drivers(comparison.v2(), joining, "NestedLoopBuildSink")).describedAs(plan).containsExactly(1);
    }

    @Test
    public void testBroadcastCrossJoinRoute()
    {
        // q44 pattern: expression outside the scalar subquery pushes a single ProjectNode between LOCAL GATHER and REPLICATE remote source.
        QualificationCase q44Pattern = statement(
                "broadcast_cross_join_projected",
                JOIN,
                """
                SELECT custkey, avg(CAST(totalprice AS DECIMAL(12, 2))) avg_price
                FROM orders
                GROUP BY custkey
                HAVING avg(CAST(totalprice AS DECIMAL(12, 2))) > (DECIMAL '0.9' * (
                    SELECT avg(CAST(totalprice AS DECIMAL(12, 2)))
                    FROM orders
                    WHERE orderstatus = 'F'
                    GROUP BY orderstatus))
                """)
                .operators("NestedLoopBuildOperator", "NestedLoopJoinOperator", "EnforceSingleRowOperator")
                .runsOnV2("NestedLoopBuildSink", "NestedLoopJoinOperator", "EnforceSingleRowOperator")
                .build();
        Comparison projected = parity.assertParity(q44Pattern);
        String projectedPlan = distributedPlan(q44Pattern);
        assertThat(projected.v2().result().orElseThrow().getRowCount()).isPositive();
        assertBroadcastCrossJoinOnV2(projected.v2(), projectedPlan, true);

        // Scalar subquery yielding NULL through the ProjectNode (NULL * DECIMAL '0.9'): both filter-out and projected-NULL cases.
        QualificationCase nullFilter = statement(
                "broadcast_cross_join_projected_null_filter",
                JOIN,
                """
                SELECT custkey, avg(CAST(totalprice AS DECIMAL(12, 2))) avg_price
                FROM orders
                GROUP BY custkey
                HAVING avg(CAST(totalprice AS DECIMAL(12, 2))) > (DECIMAL '0.9' * (
                    SELECT avg(CAST(totalprice AS DECIMAL(12, 2)))
                    FROM orders
                    WHERE orderstatus = 'X'
                    GROUP BY orderstatus))
                """)
                .operators("NestedLoopBuildOperator", "NestedLoopJoinOperator", "EnforceSingleRowOperator")
                .runsOnV2("NestedLoopBuildSink", "NestedLoopJoinOperator", "EnforceSingleRowOperator")
                .build();
        Comparison nullFiltered = parity.assertParity(nullFilter);
        assertThat(nullFiltered.v2().result().orElseThrow().getRowCount()).isZero();
        assertBroadcastCrossJoinOnV2(nullFiltered.v2(), distributedPlan(nullFilter), true);

        QualificationCase nullSelect = statement(
                "broadcast_cross_join_projected_null_value",
                JOIN,
                """
                SELECT custkey, DECIMAL '0.9' * (
                    SELECT avg(CAST(totalprice AS DECIMAL(12, 2)))
                    FROM orders
                    WHERE orderstatus = 'X'
                    GROUP BY orderstatus)
                FROM orders
                GROUP BY custkey
                """)
                .operators("NestedLoopBuildOperator", "NestedLoopJoinOperator", "EnforceSingleRowOperator")
                .runsOnV2("NestedLoopBuildSink", "NestedLoopJoinOperator", "EnforceSingleRowOperator")
                .build();
        Comparison nullSelected = parity.assertParity(nullSelect);
        assertThat(nullSelected.v2().result().orElseThrow().getMaterializedRows())
                .isNotEmpty()
                .allSatisfy(row -> assertThat(row.getField(1)).isNull());
        assertBroadcastCrossJoinOnV2(nullSelected.v2(), distributedPlan(nullSelect), false);

        // Direct gathered broadcast build without intervening ProjectNode (tpch/q11 pattern).
        QualificationCase directPattern = statement(
                "broadcast_cross_join_direct",
                JOIN,
                """
                SELECT custkey, sum(CAST(totalprice AS DECIMAL(12, 2))) total
                FROM orders
                GROUP BY custkey
                HAVING sum(CAST(totalprice AS DECIMAL(12, 2))) > (
                    SELECT sum(CAST(totalprice AS DECIMAL(12, 2))) * DECIMAL '0.002'
                    FROM orders)
                """)
                .operators("NestedLoopBuildOperator", "NestedLoopJoinOperator")
                .runsOnV2("NestedLoopBuildSink", "NestedLoopJoinOperator")
                .build();
        Comparison direct = parity.assertParity(directPattern);
        assertThat(direct.v2().result().orElseThrow().getRowCount()).isPositive();
        assertBroadcastCrossJoinOnV2(direct.v2(), distributedPlan(directPattern), false);

        // Probe ending early under LIMIT with exact deterministic stock parity.
        QualificationCase limitedProbe = statement(
                "broadcast_cross_join_limit",
                JOIN,
                """
                SELECT 1
                FROM (
                    SELECT custkey, avg(CAST(totalprice AS DECIMAL(12, 2))) avg_price
                    FROM orders
                    GROUP BY custkey)
                WHERE avg_price > (DECIMAL '0.9' * (
                    SELECT avg(CAST(totalprice AS DECIMAL(12, 2)))
                    FROM orders
                    WHERE orderstatus = 'F'
                    GROUP BY orderstatus))
                LIMIT 5
                """)
                .operators("NestedLoopBuildOperator", "NestedLoopJoinOperator", "EnforceSingleRowOperator", "LimitOperator")
                .runsOnV2("NestedLoopBuildSink", "NestedLoopJoinOperator", "EnforceSingleRowOperator", "LimitOperator")
                .stopsEarly()
                .build();
        Comparison limited = parity.assertParity(limitedProbe);
        assertThat(limited.v2().result().orElseThrow().getMaterializedRows())
                .hasSize(5)
                .allSatisfy(row -> assertThat(row.getFields()).containsExactly(1));
        EngineParity.assertV2Route(limitedProbe, limitedProbe.name(), limited.v2());

        // A single NULL row build (1 row from a global aggregation over empty input) extends every
        // probe row with NULL.
        QualificationCase.Builder nullRowBuild = statement(
                "broadcast_cross_join_null_row_build",
                JOIN,
                """
                SELECT o.custkey, o.total, b.threshold
                FROM (SELECT custkey, sum(CAST(totalprice AS DECIMAL(12, 2))) total FROM orders GROUP BY custkey) o
                CROSS JOIN (SELECT max(CAST(totalprice AS DECIMAL(12, 2))) threshold FROM orders WHERE totalprice < 0) b
                """)
                .session(JOIN_REORDERING_STRATEGY, "NONE")
                .session(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                .operators("NestedLoopBuildOperator", "NestedLoopJoinOperator")
                .runsOnV2("TableScanBatchSource", "NestedLoopBuildSink", "NestedLoopJoinOperator");
        QualificationCase nullRowCase = nullRowBuild.build();
        Comparison nullRow = parity.assertParity(nullRowCase);
        String nullRowPlan = distributedPlan(nullRowCase);
        assertThat(nullRow.v2().result().orElseThrow().getMaterializedRows())
                .describedAs(nullRowPlan)
                .isNotEmpty()
                .allSatisfy(row -> assertThat(row.getField(2)).isNull());
        assertBroadcastCrossJoinOnV2(nullRow.v2(), nullRowPlan, false);
        assertThat(nullRow.v2().route().tasks().stream()
                .flatMap(task -> task.pipelines().stream())
                .flatMap(pipeline -> pipeline.operators().stream())
                .filter(operator -> operator.operatorType().equals("NestedLoopBuildSink")))
                .describedAs(nullRowPlan)
                .isNotEmpty()
                .allSatisfy(build -> assertThat(build.inputPositions()).isOne());
    }

    @Test
    public void testSourceCrossJoinChainRoute()
    {
        // Q09 pattern: the split drivers of a filtered scan probe a chain of broadcast cross joins.
        // The last build is empty, so every probe driver must finish with stock's empty result.
        // Join short circuit is off: with it on, every engine may legally cancel the stage still
        // computing the first build once the empty build finishes the probes, and whether it does
        // is a race. TestNestedLoopJoin covers the short circuit through a chain.
        QualificationCase.Builder builder = statement(
                "source_cross_join_empty_build",
                JOIN,
                """
                SELECT o.orderkey, a.quantities, b.price
                FROM tpch_unpartitioned.tiny.orders o
                CROSS JOIN (SELECT count(*) quantities FROM lineitem WHERE quantity BETWEEN 1 AND 20) a
                CROSS JOIN (SELECT max(totalprice) price FROM orders WHERE totalprice < 0 GROUP BY orderstatus) b
                WHERE o.custkey < 100
                """)
                .session(JOIN_REORDERING_STRATEGY, "NONE")
                .session(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                .session(JOIN_SHORT_CIRCUIT_ENABLED, "false")
                .operators("NestedLoopBuildOperator", "NestedLoopJoinOperator")
                .runsOnV2("TableScanBatchSource", "NestedLoopBuildSink", "NestedLoopJoinOperator");
        QualificationCase testCase = builder.build();
        Comparison comparison = parity.assertParity(testCase);
        String plan = distributedPlan(testCase);
        assertThat(comparison.v2().result().orElseThrow().getRowCount()).describedAs(plan).isZero();
        assertExactRoute(plan, comparison.v2(), ImmutableMap.of());
        StageInfo joining = getOnlyElement(stages(comparison.v2()).stream()
                .filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).matches())
                .toList());
        assertThat(joining.plan().getPartitioning()).describedAs(plan).isEqualTo(SOURCE_DISTRIBUTION);
        List<PlanNode> joins = searchFrom(joining.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).findAll();
        assertThat(joins).describedAs(plan).hasSize(2).allSatisfy(node -> {
            JoinNode join = (JoinNode) node;
            assertThat(join.isCrossJoin()).isTrue();
            assertThat(join.getDistributionType()).contains(REPLICATED);
        });
        assertThat(comparison.v2().route().tasks().stream()
                .flatMap(task -> task.pipelines().stream())
                .flatMap(pipeline -> pipeline.operators().stream())
                .filter(operator -> operator.operatorType().equals("NestedLoopBuildSink")))
                .describedAs(plan)
                .anySatisfy(build -> assertThat(build.inputPositions()).isZero());

        // Paired control: removing GROUP BY makes the second build a global aggregation over
        // empty input (1 NULL row instead of 0 rows), producing all matching probe rows with NULL price.
        QualificationCase.Builder nullRowBuilder = statement(
                "source_cross_join_null_row_build",
                JOIN,
                """
                SELECT o.orderkey, a.quantities, b.price
                FROM tpch_unpartitioned.tiny.orders o
                CROSS JOIN (SELECT count(*) quantities FROM lineitem WHERE quantity BETWEEN 1 AND 20) a
                CROSS JOIN (SELECT max(totalprice) price FROM orders WHERE totalprice < 0) b
                WHERE o.custkey < 100
                """)
                .session(JOIN_REORDERING_STRATEGY, "NONE")
                .session(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                .operators("NestedLoopBuildOperator", "NestedLoopJoinOperator")
                .runsOnV2("TableScanBatchSource", "NestedLoopBuildSink", "NestedLoopJoinOperator");
        QualificationCase nullRowCase = nullRowBuilder.build();
        Comparison nullRowComparison = parity.assertParity(nullRowCase);
        String nullRowPlan = distributedPlan(nullRowCase);
        assertThat(nullRowComparison.v2().result().orElseThrow().getMaterializedRows())
                .describedAs(nullRowPlan)
                .isNotEmpty()
                .allSatisfy(row -> {
                    assertThat((Long) row.getField(1)).isPositive();
                    assertThat(row.getField(2)).isNull();
                });
        assertExactRoute(nullRowPlan, nullRowComparison.v2(), ImmutableMap.of());
        StageInfo nullRowJoining = getOnlyElement(stages(nullRowComparison.v2()).stream()
                .filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).matches())
                .toList());
        assertThat(nullRowJoining.plan().getPartitioning()).describedAs(nullRowPlan).isEqualTo(SOURCE_DISTRIBUTION);
        List<PlanNode> nullRowJoins = searchFrom(nullRowJoining.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).findAll();
        assertThat(nullRowJoins).describedAs(nullRowPlan).hasSize(2).allSatisfy(node -> {
            JoinNode join = (JoinNode) node;
            assertThat(join.isCrossJoin()).isTrue();
            assertThat(join.getDistributionType()).contains(REPLICATED);
        });
        assertThat(nullRowComparison.v2().route().tasks().stream()
                .flatMap(task -> task.pipelines().stream())
                .flatMap(pipeline -> pipeline.operators().stream())
                .filter(operator -> operator.operatorType().equals("NestedLoopBuildSink")))
                .describedAs(nullRowPlan)
                .isNotEmpty()
                .allSatisfy(build -> assertThat(build.inputPositions()).isOne());
    }

    @Test
    public void testProjectedGlobalCrossJoinRoute()
    {
        // Q28 pattern: each side of the single-node cross join is a global FINAL whose
        // distinct count is pre-aggregated, and a projection coalesces its count after the parallel
        // spread. The build reads no rows, yet its global aggregation still emits one row of a NULL
        // average and zero counts, so the build is never truly empty.
        QualificationCase testCase = statement(
                "projected_global_cross_join",
                JOIN,
                """
                SELECT *
                FROM (SELECT avg(quantity) quantity, count(quantity) quantities, count(DISTINCT quantity) distinct_quantities
                    FROM (SELECT CAST(quantity AS DECIMAL(7, 2)) quantity FROM lineitem WHERE quantity BETWEEN 1 AND 5))
                CROSS JOIN (SELECT avg(discount) discount, count(discount) discounts, count(DISTINCT discount) distinct_discounts FROM (SELECT CAST(discount AS DECIMAL(7, 2)) discount FROM lineitem WHERE discount < 0))
                """)
                .session(JOIN_REORDERING_STRATEGY, "NONE")
                .session(DISTINCT_AGGREGATIONS_STRATEGY, "pre_aggregate")
                .session(TASK_CONCURRENCY, "4")
                .operators("NestedLoopBuildOperator", "NestedLoopJoinOperator")
                .runsOnV2("NestedLoopBuildSink", "NestedLoopJoinOperator")
                .build();
        Comparison comparison = parity.assertParity(testCase);
        String plan = distributedPlan(testCase);
        StageInfo joining = getOnlyElement(stages(comparison.v2()).stream()
                .filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).matches())
                .toList());
        assertThat(joining.plan().getPartitioning()).describedAs(plan).isEqualTo(SINGLE_DISTRIBUTION);
        JoinNode join = (JoinNode) searchFrom(joining.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).findOnlyElement();
        assertThat(searchFrom(join.getRight()).whereIsInstanceOfAny(ProjectNode.class).matches()).describedAs(plan).isTrue();
        assertThat(comparison.v2().result().orElseThrow().getMaterializedRows()).describedAs(plan)
                .singleElement()
                .satisfies(row -> assertThat(row.getFields().subList(3, 6)).containsExactly(null, 0L, 0L));
        assertExactRoute(plan, comparison.v2(), ImmutableMap.of());
    }

    private void assertBroadcastCrossJoinOnV2(Outcome v2, String plan, boolean expectProjectOnBuild)
    {
        assertExactRoute(plan, v2, ImmutableMap.of());
        StageInfo joining = getOnlyElement(stages(v2).stream()
                .filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).matches())
                .toList());
        assertThat(joining.plan().getPartitioning()).describedAs(plan).isEqualTo(FIXED_HASH_DISTRIBUTION);
        JoinNode join = (JoinNode) searchFrom(joining.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).findOnlyElement();
        assertThat(join.isCrossJoin()).describedAs(plan).isTrue();
        assertThat(join.getDistributionType()).describedAs(plan).contains(REPLICATED);
        assertThat(join.getRight()).describedAs(plan).isInstanceOfSatisfying(ExchangeNode.class, gather -> {
            assertThat(gather.getScope()).isEqualTo(LOCAL);
            assertThat(gather.getType()).isEqualTo(GATHER);
            PlanNode source = getOnlyElement(gather.getSources());
            if (expectProjectOnBuild) {
                assertThat(source).isInstanceOf(ProjectNode.class);
                source = ((ProjectNode) source).getSource();
            }
            assertThat(source).isInstanceOfSatisfying(RemoteSourceNode.class, remote ->
                    assertThat(remote.getExchangeType()).isEqualTo(REPLICATE));
        });
        assertThat(tasks(v2, joining)).describedAs(plan).isNotEmpty().allSatisfy(task -> {
            assertThat(pipelines(task)).anySatisfy(pipeline -> assertThat(pipeline).contains("NestedLoopBuildSink"));
            assertThat(pipelines(task)).anySatisfy(pipeline -> assertThat(pipeline).contains("NestedLoopJoinOperator"));
        });
    }

    // A final aggregation without grouping keys over a local gather of one remote gather
    private static void assertGatheredGlobalAggregation(String plan, PlanNode node)
    {
        assertThat(node).describedAs(plan).isInstanceOfSatisfying(AggregationNode.class, aggregation -> {
            assertThat(aggregation.getStep()).isEqualTo(FINAL);
            assertThat(aggregation.getGroupingKeys()).isEmpty();
            assertThat(aggregation.getSource()).isInstanceOfSatisfying(ExchangeNode.class, gather -> {
                assertThat(gather.getScope()).isEqualTo(LOCAL);
                assertThat(gather.getType()).isEqualTo(GATHER);
                assertThat(getOnlyElement(gather.getSources())).isInstanceOfSatisfying(RemoteSourceNode.class, remote ->
                        assertThat(remote.getExchangeType()).isEqualTo(GATHER));
            });
        });
    }

    @Test
    public void testArbitraryOutputRoute()
    {
        Comparison comparison = assertParityUntilSpread(SPILLED_ORDER_BY);
        String plan = distributedPlan(SPILLED_ORDER_BY);
        List<StageInfo> stages = stages(comparison.stock());

        StageInfo sorting = sorting(stages);
        SortNode sort = (SortNode) searchFrom(sorting.plan().getRoot()).whereIsInstanceOfAny(SortNode.class).findOnlyElement();
        RemoteSourceNode input = (RemoteSourceNode) searchFrom(sort.getSource()).whereIsInstanceOfAny(RemoteSourceNode.class).findOnlyElement();
        assertThat(input.getExchangeType()).describedAs(plan).isEqualTo(REPARTITION);
        assertScanOutputOnV2(comparison, producer(stages, input), FIXED_ARBITRARY_DISTRIBUTION, plan);

        // Where the sort may spill, each sorting task still sorts and merges its share on V2
        assertExactRoute(plan, comparison.v2(), ImmutableMap.of());
        assertThat(tasks(comparison.v2(), sorting)).describedAs(plan)
                .hasSize(sorting.tasks().size())
                .allSatisfy(task -> {
                    assertThat(pipelines(task)).containsExactlyInAnyOrder(
                            ImmutableList.of("RemoteExchangeSource", "OrderByOperator", "LocalExchangeSink"),
                            ImmutableList.of("LocalMergeSource", "TaskOutputSink"));
                });

        StageInfo merging = getOnlyElement(stages.stream().filter(stage -> stage.plan().getRoot() instanceof OutputNode).toList());
        assertMergeOnV2(comparison, merging, sorting, plan);
    }

    @Test
    public void testDistributedSortRoute()
    {
        Comparison comparison = assertParityUntilSpread(ORDER_BY);
        String plan = distributedPlan(ORDER_BY);
        List<StageInfo> stages = stages(comparison.stock());

        // Several sorting tasks each sort their share in parallel drivers, then merge the drivers' sorted streams
        StageInfo sorting = sorting(stages);
        SortNode sort = (SortNode) searchFrom(sorting.plan().getRoot()).whereIsInstanceOfAny(SortNode.class).findOnlyElement();
        assertThat(sort.isPartial()).describedAs(plan).isTrue();
        assertThat(sorting.tasks().size()).describedAs(plan).isGreaterThan(1);
        assertThat(pipelines(comparison.stock(), sorting)).describedAs(plan).containsExactlyInAnyOrder(
                ImmutableList.of("ExchangeOperator", "OrderByOperator", "LocalExchangeSinkOperator"),
                ImmutableList.of("LocalMergeSourceOperator", "TaskOutputOperator"));
        assertExactRoute(plan, comparison.v2(), ImmutableMap.of());
        assertThat(tasks(comparison.v2(), sorting)).describedAs(plan)
                .hasSize(sorting.tasks().size())
                .allSatisfy(task -> {
                    assertThat(pipelines(task)).containsExactlyInAnyOrder(
                            ImmutableList.of("RemoteExchangeSource", "OrderByOperator", "LocalExchangeSink"),
                            ImmutableList.of("LocalMergeSource", "TaskOutputSink"));
                });
        assertThat(drivers(comparison.v2(), sorting, "OrderByOperator")).describedAs(plan).allSatisfy(drivers -> assertThat(drivers).isGreaterThan(1));
        assertThat(drivers(comparison.v2(), sorting, "LocalMergeSource")).describedAs(plan).containsOnly(1);

        StageInfo merging = getOnlyElement(stages.stream().filter(stage -> stage.plan().getRoot() instanceof OutputNode).toList());
        assertMergeOnV2(comparison, merging, sorting, plan);
    }

    // Stock gives the sorting stage one task on each active node, which is three in this runner: two
    // workers and the coordinator. A worker that misses the coordinator's node state poll counts as
    // inactive until a later poll, so a run can get fewer sorting tasks, and no session property can
    // raise the count above the active nodes. Each run therefore refreshes the coordinator's view of
    // the nodes first, and the statement runs again while stock's sorting stage has fewer than two tasks.
    // The scan hands its pages to the sorting tasks through an arbitrary output, which gives each page to
    // the task that asks first. One task can take every page, on stock as on V2, and then nothing proves
    // the merge of several sorted streams. Each run is a full parity check, and the statement also runs
    // again until more than one V2 sorting task sent rows. The caller's assertions fail on the last run
    // if no run had several stock sorting tasks and spread its rows.
    private Comparison assertParityUntilSpread(QualificationCase testCase)
    {
        for (int attempt = 1; ; attempt++) {
            getDistributedQueryRunner().getCoordinator().refreshNodes();
            Comparison comparison = parity.assertParity(testCase);
            StageInfo sorting = sorting(stages(comparison.stock()));
            List<Long> sent = rowsSent(comparison.v2(), sorting);
            log.info("Parity %s: run %s of %s: stock query %s had %s sorting tasks, which sent %s rows, and query %s sent %s rows by sorting task",
                    testCase,
                    attempt,
                    SORT_SPREAD_ATTEMPTS,
                    comparison.stock().queryId(),
                    sorting.tasks().size(),
                    rowsSent(comparison.stock(), sorting),
                    comparison.v2().queryId(),
                    sent);
            if (sorting.tasks().size() > 1 && sent.stream().filter(rows -> rows > 0).count() > 1) {
                return comparison;
            }
            if (attempt == SORT_SPREAD_ATTEMPTS) {
                return comparison;
            }
        }
    }

    // One V2 driver of the single output task merges the sorted streams of the sorting tasks, more than one of which sent rows
    private static void assertMergeOnV2(Comparison comparison, StageInfo merging, StageInfo sorting, String plan)
    {
        RemoteSourceNode merge = (RemoteSourceNode) searchFrom(merging.plan().getRoot()).whereIsInstanceOfAny(RemoteSourceNode.class).findOnlyElement();
        assertThat(merge.getOrderingScheme()).describedAs(plan).isPresent();
        assertThat(merge.getExchangeType()).describedAs(plan).isEqualTo(GATHER);
        assertThat(merging.tasks()).describedAs(plan).hasSize(1);
        assertThat(pipelines(comparison.stock(), merging)).describedAs(plan).containsExactly(ImmutableList.of("MergeOperator", "TaskOutputOperator"));
        assertExactRoute(plan, comparison.v2(), ImmutableMap.of());
        assertThat(tasks(comparison.v2(), merging)).describedAs(plan).singleElement().satisfies(task -> {
            assertThat(pipelines(task)).containsExactly(ImmutableList.of("RemoteMergeSource", "TaskOutputSink"));
        });
        assertThat(drivers(comparison.v2(), merging, "RemoteMergeSource")).describedAs(plan).containsExactly(1);
        List<Long> sent = rowsSent(comparison.v2(), sorting);
        assertThat(sent.stream().filter(rows -> rows > 0).count()).describedAs(plan).isGreaterThan(1);
        assertThat(operatorRows(comparison.v2(), merging, "RemoteMergeSource").getFirst()).describedAs(plan).isEqualTo(sent.stream().mapToLong(Long::longValue).sum());
    }

    @Test
    public void testOrderedOffsetRoute()
    {
        Comparison comparison = parity.assertParity(ORDERED_OFFSET);
        String plan = distributedPlan(ORDERED_OFFSET);
        List<StageInfo> stages = stages(comparison.stock());
        assertThat(comparison.v2().result().orElseThrow().getRowCount()).describedAs(plan).isEqualTo(137);

        // Several scan tasks keep their partial top rows on V2
        StageInfo scan = getOnlyElement(stages.stream().filter(stage -> !stage.plan().getPartitionedSources().isEmpty()).toList());
        assertThat(scan.tasks().size()).describedAs(plan).isGreaterThan(1);
        assertThat(topNSteps(scan.plan())).describedAs(plan).isNotEmpty().containsOnly(TopNNode.Step.PARTIAL);
        assertExactRoute(plan, comparison.v2(), ImmutableMap.of());
        assertThat(tasks(comparison.v2(), scan)).describedAs(plan)
                .hasSize(scan.tasks().size())
                .allSatisfy(task -> {
                    assertThat(pipelines(task)).containsExactlyInAnyOrder(
                            ImmutableList.of("TableScanBatchSource", "TopNOperator", "LocalExchangeSink"),
                            ImmutableList.of("LocalExchangeSource", "TopNOperator", "LocalExchangeSink"),
                            // The planner merges the sorted partial top rows and limits them, rather than ranking them again
                            ImmutableList.of("LocalMergeSource", "LimitOperator", "TaskOutputSink"));
                });

        // The output task keeps the top rows of their union, numbers them in a single driver and skips the offset
        StageInfo root = getOnlyElement(stages.stream().filter(stage -> stage.plan().getRoot() instanceof OutputNode).toList());
        assertThat(topNSteps(root.plan())).describedAs(plan).containsExactly(TopNNode.Step.FINAL);
        RowNumberNode numbering = (RowNumberNode) searchFrom(root.plan().getRoot()).whereIsInstanceOfAny(RowNumberNode.class).findOnlyElement();
        assertThat(numbering.isOrderSensitive()).describedAs(plan).isTrue();
        assertThat(numbering.getPartitionBy()).describedAs(plan).isEmpty();
        assertThat(numbering.getMaxRowCountPerPartition()).describedAs(plan).isEmpty();
        assertThat(pipelines(comparison.v2(), root)).describedAs(plan).containsExactlyInAnyOrder(
                ImmutableList.of("RemoteExchangeSource", "LocalExchangeSink"),
                ImmutableList.of("LocalExchangeSource", "TopNOperator", "RowNumberOperator", "FilterOperator", "ProjectOperator", "TaskOutputSink"));
        for (Outcome outcome : ImmutableList.of(comparison.stock(), comparison.v2())) {
            assertThat(drivers(outcome, root, "RowNumberOperator")).describedAs(plan).containsExactly(1);
            assertThat(operatorRows(outcome, root, "RowNumberOperator")).describedAs(plan).containsExactly(50_137L, 50_137L);
        }
    }

    @Test
    public void testConnectorOutputRoute()
    {
        Comparison comparison = parity.assertParity(CONNECTOR_OUTPUT);
        String plan = distributedPlan(CONNECTOR_OUTPUT);
        List<StageInfo> stages = stages(comparison.stock());

        // The inner join writes its rows by TPC-H's order buckets on a single orders column, unscaled and unskewed
        StageInfo producing = getOnlyElement(stages.stream()
                .filter(stage -> stage.plan().getOutputPartitioningScheme().getPartitioning().getHandle().getCatalogHandle().isPresent())
                .toList());
        PartitioningScheme scheme = producing.plan().getOutputPartitioningScheme();
        PartitioningHandle output = scheme.getPartitioning().getHandle();
        assertThat(output.getCatalogHandle().orElseThrow().getCatalogName().toString()).describedAs(plan).isEqualTo("tpch_four_splits");
        assertThat(output.getConnectorHandle()).describedAs(plan).isEqualTo(new TpchPartitioningHandle("orders", 15000));
        assertThat(output.isScaleWriters()).describedAs(plan).isFalse();
        assertThat(producing.plan().getOutputSkewedBucketCount()).describedAs(plan).isEmpty();
        assertThat(scheme.isReplicateNullsAndAny()).describedAs(plan).isFalse();
        ArgumentBinding argument = getOnlyElement(scheme.getPartitioning().getArguments());
        assertThat(argument.isVariable()).describedAs(plan).isTrue();

        // The producer probes the orders a scan stage repartitions to it on the customer key, and writes their orders key
        JoinNode inner = (JoinNode) searchFrom(producing.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).findOnlyElement();
        assertThat(inner.getType()).describedAs(plan).isEqualTo(INNER);
        assertThat(getOnlyElement(inner.getCriteria()).getRight().type()).describedAs(plan).isEqualTo(BIGINT);
        assertThat(inner.getLeftOutputSymbols()).describedAs(plan).contains(argument.getColumn());
        assertThat(inner.getLeft()).describedAs(plan).isInstanceOfSatisfying(RemoteSourceNode.class, probe ->
                assertThat(probe.getExchangeType()).isEqualTo(REPARTITION));
        assertThat(producer(stages, (RemoteSourceNode) inner.getLeft()).plan().getPartitionedSources()).describedAs(plan).hasSize(1);
        assertThat(tasks(comparison.stock(), producing)).describedAs(plan)
                .isNotEmpty()
                .allSatisfy(task -> assertThat(pipelines(task)).containsExactlyInAnyOrder(
                        ImmutableList.of("ExchangeOperator", "LocalExchangeSinkOperator"),
                        ImmutableList.of("LocalExchangeSourceOperator", "DynamicFilterSourceOperator", "HashBuilderOperator"),
                        ImmutableList.of("ExchangeOperator", "LookupJoinOperator", "PartitionedOutputOperator")));

        // Every producer task builds, probes and writes the connector's buckets on V2, with every pipeline's
        // drivers entered and as many drivers in each pipeline as stock
        assertExactRoute(plan, comparison.v2(), ImmutableMap.of());
        assertThat(tasks(comparison.v2(), producing)).describedAs(plan)
                .hasSize(producing.tasks().size())
                .allSatisfy(task -> {
                    // A handle carries its query's transaction, so compare the buckets it names
                    assertThat(task.output()).hasValueSatisfying(handle -> {
                        assertThat(handle.getCatalogHandle()).isEqualTo(output.getCatalogHandle());
                        assertThat(handle.getConnectorHandle()).isEqualTo(output.getConnectorHandle());
                        assertThat(handle.isScaleWriters()).isFalse();
                    });
                    assertThat(pipelines(task)).containsExactlyInAnyOrder(
                            ImmutableList.of("RemoteExchangeSource", "LocalExchangeSink"),
                            ImmutableList.of("LocalExchangeSource", "HashBuilderSink"),
                            ImmutableList.of("RemoteExchangeSource", "HashJoinOperator", "PartitionedOutputSink"));
                });
        assertEqualsIgnoreOrder(drivers(comparison.v2(), producing, "LocalExchangeSink"), drivers(comparison.stock(), producing, "LocalExchangeSinkOperator"), plan);
        assertEqualsIgnoreOrder(drivers(comparison.v2(), producing, "HashBuilderSink"), drivers(comparison.stock(), producing, "HashBuilderOperator"), plan);
        assertEqualsIgnoreOrder(drivers(comparison.v2(), producing, "HashJoinOperator"), drivers(comparison.stock(), producing, "LookupJoinOperator"), plan);

        // The outer join probes the lineitem scan in place, on the same buckets, and builds from the producer's rows
        StageInfo consuming = getOnlyElement(stages.stream()
                .filter(stage -> searchFrom(stage.plan().getRoot()).where(node -> node instanceof RemoteSourceNode source && source.getSourceFragmentIds().contains(producing.plan().getId())).matches())
                .toList());
        assertThat(consuming.plan().getPartitioning()).describedAs(plan).isEqualTo(output);
        JoinNode outer = (JoinNode) searchFrom(consuming.plan().getRoot()).whereIsInstanceOfAny(JoinNode.class).findOnlyElement();
        RemoteSourceNode edge = (RemoteSourceNode) searchFrom(outer.getRight()).whereIsInstanceOfAny(RemoteSourceNode.class).findOnlyElement();
        assertThat(edge.getSourceFragmentIds()).describedAs(plan).containsExactly(producing.plan().getId());
        assertThat(edge.getExchangeType()).describedAs(plan).isEqualTo(REPARTITION);
        PlanNodeId lineitems = ((TableScanNode) searchFrom(outer.getLeft()).whereIsInstanceOfAny(TableScanNode.class).findOnlyElement()).getId();
        assertThat(consuming.plan().getPartitionedSources()).describedAs(plan).containsExactly(lineitems);

        // The producer's rows reach several consumer tasks, each of which receives some
        assertThat(consuming.tasks().size()).describedAs(plan).isGreaterThan(1);
        ImmutableMap.of(comparison.stock(), "ExchangeOperator", comparison.v2(), "RemoteExchangeSource").forEach((outcome, exchange) -> {
            List<TaskRoute> destinations = tasks(outcome, consuming);
            assertThat(destinations).describedAs(plan)
                    .hasSize(consuming.tasks().size())
                    .allSatisfy(task -> assertThat(task.pipelines().stream()
                            .flatMap(pipeline -> pipeline.operators().stream())
                            .filter(operator -> operator.operatorType().equals(exchange))
                            .mapToLong(OperatorStep::inputPositions)
                            .sum())
                            .isPositive());
            assertThat(operatorRows(outcome, consuming, exchange).getFirst()).describedAs(plan)
                    .isEqualTo(tasks(outcome, producing).stream().mapToLong(task -> task.end().orElseThrow().rowsSent()).sum());
        });

        // The outer join probes the lineitems grouped on the unchanged join key, filtered by the producer's keys
        assertThat(outer.getLeft()).describedAs(plan).isInstanceOfSatisfying(AggregationNode.class, grouped -> {
            assertThat(grouped.getStep()).isEqualTo(AggregationNode.Step.PARTIAL);
            assertThat(grouped.getGroupingKeys()).containsExactly(getOnlyElement(outer.getCriteria()).getLeft());
            assertThat(grouped.getSource()).isInstanceOf(FilterNode.class);
        });
        ImmutableMap.of("stock", comparison.stock(), "v2", comparison.v2()).forEach((arm, outcome) -> {
            DynamicFiltersStats filters = queryInfo(outcome).getQueryStats().getDynamicFiltersStats();
            assertThat(filters.getTotalDynamicFilters()).describedAs("%s %s%n%s", arm, outcome.queryId(), plan).isEqualTo(2);
            assertThat(filters.getDynamicFiltersCompleted()).describedAs("%s %s%n%s", arm, outcome.queryId(), plan).isEqualTo(2);
            assertThat(filters.getReplicatedDynamicFilters()).describedAs("%s %s%n%s", arm, outcome.queryId(), plan).isZero();
        });

        // Every consumer task stages the producer's rows with no build exchange and finalizes each partition,
        // then scans, groups, probes and groups again on V2, with as many drivers in each pipeline as stock
        // and the same rows through the join
        assertThat(tasks(comparison.v2(), consuming)).describedAs(plan)
                .hasSize(consuming.tasks().size())
                .allSatisfy(task -> {
                    assertThat(pipelines(task)).containsExactlyInAnyOrder(
                            ImmutableList.of("RemoteExchangeSource", "HashBuildStagingSink"),
                            ImmutableList.of("HashBuildFinalizerSource", "HashBuildFinalizer"),
                            ImmutableList.of("TableScanBatchSource", "FilterOperator", "HashAggregationOperator", "HashJoinOperator", "HashAggregationOperator", "PartitionedOutputSink"));
                });
        assertEqualsIgnoreOrder(pipelineDrivers(comparison.v2(), consuming), pipelineDrivers(comparison.stock(), consuming), plan);
        assertThat(operatorRows(comparison.v2(), consuming, "HashJoinOperator")).describedAs(plan)
                .isEqualTo(operatorRows(comparison.stock(), consuming, "LookupJoinOperator"));
    }

    // Every task of the producer scans and writes the output on V2, and each of its drivers entered the V2 driver
    private static void assertScanOutputOnV2(Comparison comparison, StageInfo producer, PartitioningHandle output, String plan)
    {
        assertThat(producer.plan().getOutputPartitioningScheme().getPartitioning().getHandle()).describedAs(plan).isEqualTo(output);
        assertThat(tasks(comparison.stock(), producer)).describedAs(plan)
                .isNotEmpty()
                .allSatisfy(task -> assertThat(pipelines(task)).containsExactly(ImmutableList.of("TableScanOperator", "TaskOutputOperator")));
        assertExactRoute(plan, comparison.v2(), ImmutableMap.of());
        assertThat(tasks(comparison.v2(), producer)).describedAs(plan)
                .isNotEmpty()
                .allSatisfy(task -> {
                    assertThat(task.output()).contains(output);
                    assertThat(pipelines(task)).containsExactly(ImmutableList.of("TableScanBatchSource", "TaskOutputSink"));
                });
    }

    // The only stage that sorts
    private static StageInfo sorting(List<StageInfo> stages)
    {
        return getOnlyElement(stages.stream().filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(SortNode.class).matches()).toList());
    }

    // The stage whose output the remote source reads
    private static StageInfo producer(List<StageInfo> stages, RemoteSourceNode source)
    {
        return getOnlyElement(stages.stream().filter(stage -> source.getSourceFragmentIds().contains(stage.plan().getId())).toList());
    }

    private static List<TaskRoute> tasks(Outcome outcome, StageInfo stage)
    {
        return outcome.route().stageTasks(stage.stageId().id());
    }

    private static List<Long> rowsSent(Outcome outcome, StageInfo stage)
    {
        return tasks(outcome, stage).stream().map(task -> task.end().orElseThrow().rowsSent()).toList();
    }

    private String distributedPlan(QualificationCase testCase)
    {
        Session.SessionBuilder session = Session.builder(getSession());
        testCase.sessionProperties().forEach(session::setSystemProperty);
        return (String) computeScalar(session.build(), "EXPLAIN (TYPE DISTRIBUTED) " + testCase.sql());
    }

    private List<StageInfo> stages(Outcome outcome)
    {
        return parity.stages(outcome);
    }

    private QueryInfo queryInfo(Outcome outcome)
    {
        return parity.queryInfo(outcome);
    }

    // Drivers of each pipeline of the stage that holds the operator, over all its tasks
    private static List<Integer> drivers(Outcome outcome, StageInfo stage, String operatorType)
    {
        return tasks(outcome, stage).stream()
                .flatMap(task -> task.pipelines().stream())
                .filter(pipeline -> pipeline.operators().stream().anyMatch(operator -> operator.operatorType().equals(operatorType)))
                .map(PipelineRoute::totalDrivers)
                .collect(toImmutableList());
    }

    // Drivers of each pipeline of the stage, over all its tasks
    private static List<Integer> pipelineDrivers(Outcome outcome, StageInfo stage)
    {
        return ImmutableList.copyOf(tasks(outcome, stage).stream()
                .flatMap(task -> task.pipelines().stream())
                .collect(groupingBy(PipelineRoute::pipelineId, TreeMap::new, summingInt(PipelineRoute::totalDrivers)))
                .values());
    }

    private static List<List<String>> pipelines(Outcome outcome, StageInfo stage)
    {
        return pipelines(tasks(outcome, stage).getFirst());
    }

    private static List<List<String>> pipelines(TaskRoute task)
    {
        return task.pipelineTypes();
    }

    private static void assertSemiJoinDrivers(TaskRoute task, String probeSource)
    {
        assertThat(task.pipelines()).allSatisfy(pipeline -> {
            List<String> operators = pipeline.operators().stream().map(OperatorStep::operatorType).toList();
            if (operators.contains("HashSemiJoinOperator")) {
                assertThat(operators).describedAs("%s probe pipeline in %s", task.taskId(), pipelines(task)).startsWith(probeSource, "HashSemiJoinOperator");
                assertThat(pipeline.driverStartedEvents()).isPositive().isEqualTo(pipeline.totalDrivers());
            }
            else {
                assertThat(pipeline.driverStartedEvents()).describedAs("%s pipeline %s", task.taskId(), operators)
                        .isEqualTo(pipeline.totalDrivers());
            }
        });
    }

    // Rows the first operator of the stage read and passed on, over all its tasks
    private static List<Long> sourceRows(Outcome outcome, StageInfo stage)
    {
        List<OperatorStep> sources = tasks(outcome, stage).stream()
                .map(task -> task.pipelines().getFirst().operators().getFirst())
                .collect(toImmutableList());
        return ImmutableList.of(
                sources.stream().mapToLong(OperatorStep::inputPositions).sum(),
                sources.stream().mapToLong(OperatorStep::outputPositions).sum());
    }

    // Rows the batch scans of the stage read, and rows they passed on after the filter bound with them, if
    // any, over all its tasks. Stock's fused scan reads and passes on the same rows.
    private static List<Long> scanRows(Outcome outcome, StageInfo stage)
    {
        List<List<OperatorStep>> scans = tasks(outcome, stage).stream()
                .flatMap(task -> task.pipelines().stream())
                .map(PipelineRoute::operators)
                .filter(operators -> operators.getFirst().operatorType().equals("TableScanBatchSource"))
                .collect(toImmutableList());
        return ImmutableList.of(
                scans.stream().mapToLong(operators -> operators.getFirst().outputPositions()).sum(),
                scans.stream().mapToLong(operators -> (operators.get(1).operatorType().equals("FilterOperator") ? operators.get(1) : operators.getFirst()).outputPositions()).sum());
    }

    // Rows the operator read and passed on, over every task of the stage
    private static List<Long> operatorRows(Outcome outcome, StageInfo stage, String operatorType)
    {
        return ExecutionRoute.operatorRows(tasks(outcome, stage), operatorType);
    }

    private static List<AggregationNode.Step> aggregationSteps(PlanFragment fragment)
    {
        return searchFrom(fragment.getRoot()).whereIsInstanceOfAny(AggregationNode.class).findAll().stream()
                .map(node -> ((AggregationNode) node).getStep())
                .collect(toImmutableList());
    }

    @Test
    public void testPartitionedWindowRoute()
    {
        Comparison comparison = parity.assertParity(PARTITIONED_WINDOW);
        String plan = distributedPlan(PARTITIONED_WINDOW);
        List<StageInfo> stages = stages(comparison.stock());

        // Each window task owns whole customers: the scan stage hashes its orders to the tasks on the customer key,
        // and each task hashes them again to its drivers on the same key
        StageInfo windowing = getOnlyElement(stages.stream().filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(WindowNode.class).matches()).toList());
        WindowNode window = (WindowNode) searchFrom(windowing.plan().getRoot()).whereIsInstanceOfAny(WindowNode.class).findOnlyElement();
        assertThat(window.getWindowFunctions()).describedAs(plan).hasSize(3);
        Partitioning customers = Partitioning.create(FIXED_HASH_DISTRIBUTION, window.getPartitionBy());
        assertThat(window.getSource()).describedAs(plan).isInstanceOfSatisfying(ExchangeNode.class, local -> {
            assertThat(local.getScope()).isEqualTo(LOCAL);
            assertThat(local.getPartitioningScheme().getPartitioning()).isEqualTo(customers);
            assertThat(getOnlyElement(local.getSources())).isInstanceOfSatisfying(RemoteSourceNode.class, remote -> {
                assertThat(remote.getExchangeType()).isEqualTo(REPARTITION);
                assertThat(producer(stages, remote).plan().getOutputPartitioningScheme().getPartitioning()).isEqualTo(customers);
            });
        });

        // Every window task ranks and aggregates its customers in parallel drivers on V2, as many as stock's,
        // over the same rows. The projection drops the window's keys before the output.
        assertExactRoute(comparison.v2().queryId().toString(), comparison.v2(), ImmutableMap.of());
        assertThat(tasks(comparison.v2(), windowing)).describedAs(plan)
                .hasSize(windowing.tasks().size())
                .allSatisfy(task -> {
                    assertThat(pipelines(task)).containsExactlyInAnyOrder(
                            ImmutableList.of("RemoteExchangeSource", "LocalExchangeSink"),
                            ImmutableList.of("LocalExchangeSource", "WindowOperator", "ProjectOperator", "TaskOutputSink"));
                });
        List<Integer> drivers = drivers(comparison.v2(), windowing, "WindowOperator");
        assertThat(drivers).describedAs(plan).allSatisfy(count -> assertThat(count).isGreaterThan(1));
        assertEqualsIgnoreOrder(drivers, drivers(comparison.stock(), windowing, "WindowOperator"), plan);
        assertThat(operatorRows(comparison.v2(), windowing, "WindowOperator")).describedAs(plan)
                .isEqualTo(operatorRows(comparison.stock(), windowing, "WindowOperator"));

        QualificationCase filteredStatement = statement(
                "window_filtered",
                WINDOW,
                "SELECT orderkey, r, s + 1 FROM (SELECT orderkey, rank() OVER w AS r, sum(orderkey) OVER w AS s FROM orders WHERE custkey < 100 WINDOW w AS (PARTITION BY custkey ORDER BY orderstatus)) WHERE r <= 2")
                .session(TASK_CONCURRENCY, "4")
                .operators("WindowOperator")
                .runsOnV2("TableScanBatchSource", "WindowOperator", "FilterOperator", "ProjectOperator")
                .build();
        Comparison filtered = parity.assertParity(filteredStatement);
        StageInfo filteredWindow = getOnlyElement(stages(filtered.stock()).stream()
                .filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(WindowNode.class).matches())
                .toList());
        assertExactRoute(filtered.v2().queryId().toString(), filtered.v2(), ImmutableMap.of());
        assertThat(tasks(filtered.v2(), filteredWindow))
                .hasSize(filteredWindow.tasks().size())
                .allSatisfy(task -> {
                    assertThat(pipelines(task)).containsExactlyInAnyOrder(
                            ImmutableList.of("RemoteExchangeSource", "LocalExchangeSink"),
                            ImmutableList.of("LocalExchangeSource", "WindowOperator", "ProjectOperator", "FilterOperator", "ProjectOperator", "TaskOutputSink"));
                    assertThat(task.pipelines()).allSatisfy(pipeline ->
                            assertThat(pipeline.driverStartedEvents()).isEqualTo(pipeline.totalDrivers()));
                });
    }

    @Test
    public void testWindowRowsFrameAndStackedWindows()
    {
        // Tied ORDER BY orderstatus with unit decimal sum distinguishes ROWS (1, 2, ...) from RANGE (n, n, ...)
        // deterministically without depending on tie order.
        QualificationCase rowsTies = statement(
                "window_rows_ties",
                WINDOW,
                """
                SELECT
                    custkey,
                    orderstatus,
                    sum(CAST(1 AS DECIMAL(38, 2))) OVER (PARTITION BY custkey ORDER BY orderstatus ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
                FROM orders
                WHERE custkey < 100
                """)
                .session(TASK_CONCURRENCY, "4")
                .operators("WindowOperator")
                .runsOnV2("TableScanBatchSource", "WindowOperator")
                .build();
        Comparison tiesComparison = parity.assertParity(rowsTies);
        assertExactRoute(tiesComparison.v2().queryId().toString(), tiesComparison.v2(), ImmutableMap.of());
        List<WindowNode> tiesWindows = stages(tiesComparison.stock()).stream()
                .flatMap(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(WindowNode.class).findAll().stream())
                .map(WindowNode.class::cast)
                .toList();
        assertThat(tiesWindows).hasSize(1);
        assertThat(tiesWindows.getFirst().getWindowFunctions().values())
                .allSatisfy(function -> assertThat(function.getFrame().getType()).isEqualTo(WindowFrameType.ROWS));

        // Running sum, max and min over a nullable DECIMAL(38,2) on a unique ROWS order (matching q51's WindowNodes).
        QualificationCase rowsExtrema = statement(
                "window_rows_extrema",
                WINDOW,
                """
                SELECT
                    orderkey,
                    sum(CASE WHEN orderstatus = 'F' THEN NULL ELSE CAST(totalprice AS DECIMAL(38, 2)) END) OVER w,
                    max(CASE WHEN orderstatus = 'F' THEN NULL ELSE CAST(totalprice AS DECIMAL(38, 2)) END) OVER w,
                    min(CASE WHEN orderstatus = 'F' THEN NULL ELSE CAST(totalprice AS DECIMAL(38, 2)) END) OVER w
                FROM orders
                WHERE custkey < 100
                WINDOW w AS (PARTITION BY custkey ORDER BY orderdate, orderkey ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
                """)
                .session(TASK_CONCURRENCY, "4")
                .operators("WindowOperator")
                .runsOnV2("TableScanBatchSource", "WindowOperator")
                .build();
        Comparison extremaComparison = parity.assertParity(rowsExtrema);
        assertExactRoute(extremaComparison.v2().queryId().toString(), extremaComparison.v2(), ImmutableMap.of());
        List<WindowNode> extremaWindows = stages(extremaComparison.stock()).stream()
                .flatMap(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(WindowNode.class).findAll().stream())
                .map(WindowNode.class::cast)
                .toList();
        assertThat(extremaWindows).hasSize(1);
        assertThat(extremaWindows.getFirst().getWindowFunctions().values())
                .hasSize(3)
                .allSatisfy(function -> assertThat(function.getFrame().getType()).isEqualTo(WindowFrameType.ROWS));

        // Stacked pre-partitioned window over Filter over rank window (the q47/q57 stage-1 WindowNode shape).
        QualificationCase stacked = statement(
                "window_stacked_pre_partitioned",
                WINDOW,
                """
                SELECT custkey, orderstatus, orderkey, r, avg_price
                FROM (
                    SELECT
                        custkey,
                        orderstatus,
                        orderkey,
                        r,
                        avg(CAST(totalprice AS DECIMAL(38, 2))) OVER (PARTITION BY custkey, orderstatus) AS avg_price
                    FROM (
                        SELECT
                            custkey,
                            orderstatus,
                            orderkey,
                            totalprice,
                            rank() OVER (PARTITION BY custkey ORDER BY orderdate, orderkey) AS r
                        FROM orders
                        WHERE custkey < 100
                    )
                    WHERE orderstatus = 'F'
                )
                """)
                .session(TASK_CONCURRENCY, "4")
                .operators("WindowOperator")
                .runsOnV2("TableScanBatchSource", "WindowOperator")
                .build();
        Comparison stackedComparison = parity.assertParity(stacked);
        assertExactRoute(stackedComparison.v2().queryId().toString(), stackedComparison.v2(), ImmutableMap.of());
        StageInfo stackedStage = getOnlyElement(stages(stackedComparison.stock()).stream()
                .filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(WindowNode.class).matches())
                .toList());
        List<WindowNode> stackedWindows = searchFrom(stackedStage.plan().getRoot()).whereIsInstanceOfAny(WindowNode.class).findAll().stream()
                .map(WindowNode.class::cast)
                .toList();
        assertThat(stackedWindows).hasSize(2);
        assertThat(stackedWindows.getFirst().getPrePartitionedInputs()).isNotEmpty();
        assertThat(operatorRows(stackedComparison.v2(), stackedStage, "WindowOperator"))
                .isEqualTo(operatorRows(stackedComparison.stock(), stackedStage, "WindowOperator"));
    }

    @Test
    public void testTopNRankingRoute()
    {
        // Orderstatus creates multi-row ties within each customer partition, exercising RANK cutoff semantics.
        QualificationCase rankTiesRanking = statement(
                "top_n_rank_ties",
                WINDOW,
                "SELECT orderkey, r FROM (SELECT orderkey, rank() OVER (PARTITION BY custkey ORDER BY orderstatus) r FROM orders) WHERE r <= 2")
                .session(TASK_CONCURRENCY, "4")
                .operators("TopNRankingOperator")
                .runsOnV2("TableScanBatchSource", "TopNRankingOperator")
                .build();
        Comparison rankTies = parity.assertParity(rankTiesRanking);
        StageInfo scan = getOnlyElement(stages(rankTies.stock()).stream().filter(stage -> stage.plan().isLeaf()).toList());
        StageInfo finalRank = getOnlyElement(stages(rankTies.stock()).stream()
                .filter(stage -> !stage.plan().isLeaf() && searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(TopNRankingNode.class).matches())
                .toList());
        assertExactRoute(rankTies.v2().queryId().toString(), rankTies.v2(), ImmutableMap.of());
        assertThat(tasks(rankTies.v2(), scan)).allSatisfy(task -> {
            assertThat(pipelines(task)).containsExactly(ImmutableList.of("TableScanBatchSource", "TopNRankingOperator", "PartitionedOutputSink"));
            assertThat(task.pipelines()).singleElement().satisfies(pipeline ->
                    assertThat(pipeline.driverStartedEvents()).isPositive().isEqualTo(pipeline.totalDrivers()));
        });
        assertThat(tasks(rankTies.v2(), finalRank)).allSatisfy(task -> {
            assertThat(task.pipelines()).anySatisfy(pipeline ->
                    assertThat(pipeline.operators()).extracting(OperatorStep::operatorType).contains("TopNRankingOperator"));
            assertThat(task.pipelines()).allSatisfy(pipeline ->
                    assertThat(pipeline.driverStartedEvents()).isEqualTo(pipeline.totalDrivers()));
        });
    }

    @Test
    public void testGlobalTopNRankRoute()
    {
        for (String direction : ImmutableList.of("DESC", "ASC")) {
            QualificationCase.Builder builder = statement(
                    "global_top_n_rank_" + direction.toLowerCase(Locale.ROOT),
                    WINDOW,
                    "SELECT orderkey, orderdate, r FROM (SELECT orderkey, orderdate, rank() OVER (ORDER BY orderdate " + direction + ") r FROM orders) WHERE r <= 10")
                    .session(TASK_CONCURRENCY, "4")
                    .operators("TopNRankingOperator")
                    .runsOnV2("TableScanBatchSource", "TopNRankingOperator");
            Comparison comparison = parity.assertParity(builder.build());
            // Multiple orders share each orderdate across workers, so global rank <= 10 keeps ties beyond 10 rows.
            assertThat(comparison.v2().result().orElseThrow().getRowCount()).isGreaterThan(10);
            StageInfo partialStage = getOnlyElement(stages(comparison.stock()).stream().filter(stage -> stage.plan().isLeaf()).toList());
            StageInfo finalStage = getOnlyElement(stages(comparison.stock()).stream()
                    .filter(stage -> !stage.plan().isLeaf() && searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(TopNRankingNode.class).matches())
                    .toList());
            assertThat(searchFrom(partialStage.plan().getRoot()).whereIsInstanceOfAny(TopNRankingNode.class).findOnlyElement())
                    .isInstanceOfSatisfying(TopNRankingNode.class, node -> {
                        assertThat(node.getPartitionBy()).isEmpty();
                        assertThat(node.isPartial()).isTrue();
                    });
            assertThat(searchFrom(finalStage.plan().getRoot()).whereIsInstanceOfAny(TopNRankingNode.class).findOnlyElement())
                    .isInstanceOfSatisfying(TopNRankingNode.class, node -> {
                        assertThat(node.getPartitionBy()).isEmpty();
                        assertThat(node.isPartial()).isFalse();
                    });
            assertThat(finalStage.plan().getPartitioning()).isEqualTo(SINGLE_DISTRIBUTION);
            assertExactRoute(comparison.v2().queryId().toString(), comparison.v2(), ImmutableMap.of());
            assertThat(tasks(comparison.v2(), partialStage)).hasSize(3).allSatisfy(task -> {
                assertThat(task.pipelines()).singleElement().satisfies(pipeline -> {
                    assertThat(pipeline.operators()).extracting(OperatorStep::operatorType)
                            .contains("TableScanBatchSource", "TopNRankingOperator");
                    assertThat(pipeline.driverStartedEvents()).isPositive().isEqualTo(pipeline.totalDrivers());
                });
            });
            assertThat(tasks(comparison.v2(), finalStage)).singleElement().satisfies(task -> {
                assertThat(task.pipelines()).anySatisfy(pipeline -> {
                    assertThat(pipeline.operators()).extracting(OperatorStep::operatorType).contains("TopNRankingOperator");
                    assertThat(pipeline.totalDrivers()).isEqualTo(1);
                });
                assertThat(task.pipelines()).allSatisfy(pipeline ->
                        assertThat(pipeline.driverStartedEvents()).isEqualTo(pipeline.totalDrivers()));
            });
        }

        QualificationCase.Builder spilled = statement(
                "spilled_global_top_n_rank",
                WINDOW,
                "SELECT orderkey, orderdate, r FROM (SELECT orderkey, orderdate, rank() OVER (ORDER BY orderdate DESC) r FROM orders) WHERE r <= 10")
                .session(SPILL_ENABLED, "true")
                .operators("TopNRankingOperator")
                .runsOnV2("TableScanBatchSource", "TopNRankingOperator");
        parity.assertParity(spilled.build());
    }

    @Test
    public void testBoundedRowNumberRoute()
    {
        Comparison comparison = parity.assertParity(BOUNDED_ROW_NUMBER);
        String plan = distributedPlan(BOUNDED_ROW_NUMBER);

        // Each customer gets the numbers from one through the bound or its number of orders
        List<MaterializedRow> expected = computeActual("SELECT custkey, rn FROM (SELECT custkey, count(*) n FROM orders GROUP BY custkey) CROSS JOIN UNNEST(sequence(1, least(n, 2))) t(rn)")
                .getMaterializedRows();
        for (Outcome outcome : ImmutableList.of(comparison.stock(), comparison.v2())) {
            assertEqualsIgnoreOrder(outcome.result().orElseThrow().getMaterializedRows(), expected, "numbers of each customer in " + outcome.queryId());
        }

        // The numbering is unordered, partitioned by customer and bounded by the filter, and V2 executes it directly.
        StageInfo numbering = getOnlyElement(stages(comparison.stock()).stream()
                .filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(RowNumberNode.class).matches())
                .toList());
        RowNumberNode node = (RowNumberNode) searchFrom(numbering.plan().getRoot()).whereIsInstanceOfAny(RowNumberNode.class).findOnlyElement();
        assertThat(node.isOrderSensitive()).describedAs(plan).isFalse();
        assertThat(node.getPartitionBy()).describedAs(plan).hasSize(1);
        assertThat(node.getMaxRowCountPerPartition()).describedAs(plan).contains(2);
        assertExactRoute(plan, comparison.v2(), ImmutableMap.of());
        assertThat(tasks(comparison.v2(), numbering)).describedAs(plan)
                .isNotEmpty()
                .allSatisfy(task -> {
                    assertThat(pipelines(task)).anySatisfy(operators -> assertThat(operators).contains("RowNumberOperator"));
                });
    }

    @Test
    public void testUnscaledWriteRoute()
    {
        for (QualificationCase write : ImmutableList.of(unscaledCreateTableAs(), unscaledInsert(), periodicIdleInsert())) {
            Comparison comparison = parity.assertParity(write);
            List<StageInfo> stages = stages(comparison.stock());
            StageInfo writing = getOnlyElement(stages.stream().filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(TableWriterNode.class).matches()).toList());
            StageInfo finishing = getOnlyElement(stages.stream().filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(TableFinishNode.class).matches()).toList());

            // Every task of the write runs on V2. The operator names cannot show this, since V2 reports its writer
            // and finisher under the stock names.
            assertExactRoute(write.name(), comparison.v2(), ImmutableMap.of());
            assertThat(comparison.v2().route().tasks()).describedAs(write.name())
                    .allSatisfy(task -> {
                        assertThat(task.pipelines()).allSatisfy(pipeline ->
                                assertThat(pipeline.driverStartedEvents()).isPositive().isEqualTo(pipeline.totalDrivers()));
                    });

            // Each writer task writes the rows it reads in two drivers. The stock writers report beside an operator
            // that stands in for the statistics they do not collect.
            StageInfo v2Writing = getOnlyElement(stages(comparison.v2()).stream()
                    .filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(TableWriterNode.class).matches())
                    .toList());
            assertThat(v2Writing.tasks()).describedAs(write.name())
                    .hasSize(writing.tasks().size())
                    .allSatisfy(task -> assertThat(task.stats().maxWriterCount()).hasValue(2));
            assertThat(tasks(comparison.v2(), writing)).describedAs(write.name())
                    .hasSize(writing.tasks().size())
                    .allSatisfy(task -> assertThat(pipelines(task)).containsExactly(ImmutableList.of("RemoteExchangeSource", "TableWriterOperator", "TaskOutputSink")));
            assertThat(drivers(comparison.v2(), writing, "TableWriterOperator")).describedAs(write.name())
                    .hasSize(writing.tasks().size())
                    .containsOnly(2);
            assertThat(tasks(comparison.stock(), writing)).describedAs(write.name())
                    .allSatisfy(task -> assertThat(pipelines(task)).anySatisfy(pipeline -> assertThat(pipeline).contains("TableWriterOperator", "DevNullOperator")));

            // The coordinator gathers the writers' fragments in four readers and finishes the write in one driver
            assertThat(tasks(comparison.v2(), finishing)).describedAs(write.name())
                    .singleElement()
                    .satisfies(task -> {
                        assertThat(pipelines(task)).containsExactly(
                                ImmutableList.of("RemoteExchangeSource", "LocalExchangeSink"),
                                ImmutableList.of("LocalExchangeSource", "TableFinishOperator", "TaskOutputSink"));
                        assertThat(task.pipelines()).extracting(PipelineRoute::totalDrivers).containsExactly(4, 1);
                        assertThat(task.pipelines()).extracting(PipelineRoute::driverStartedEvents).containsExactly(4L, 1L);
                    });
        }

        // Memory limits cap unscaled writers to one driver and maxWriterCount = 1 per writer task
        QualificationCase memoryCapped = unscaledWrite("memory_capped_unscaled_insert", "INSERT INTO ${target} SELECT orderkey, orderstatus FROM orders WHERE orderkey < 1000")
                .setup("CREATE TABLE ${target} (orderkey bigint, orderstatus varchar(1))")
                .session(CLOSE_IDLE_WRITERS_TRIGGER_DURATION, "0s")
                .session(QUERY_MAX_MEMORY_PER_NODE, "64MB")
                .session(MAX_MEMORY_PER_PARTITION_WRITER, "64MB")
                .runsOnV2("TableWriterOperator", "TableFinishOperator")
                .build();
        Comparison capped = parity.assertParity(memoryCapped);
        StageInfo cappedWriting = getOnlyElement(stages(capped.v2()).stream()
                .filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(TableWriterNode.class).matches())
                .toList());
        assertThat(cappedWriting.tasks()).isNotEmpty().allSatisfy(task -> assertThat(task.stats().maxWriterCount()).hasValue(1));
        assertThat(drivers(capped.v2(), cappedWriting, "TableWriterOperator")).hasSize(cappedWriting.tasks().size()).containsOnly(1);

        // A failing unscaled INSERT preserves pre-existing rows in the target table (every row fails: the memory sink publishes its pages on finish and abort rolls nothing back)
        QualificationCase failedInsertCase = unscaledWrite("unscaled_insert_failure", "INSERT INTO ${target} SELECT orderkey, 10 / IF(orderkey > 0, 0, 1), orderstatus FROM orders")
                .setup(
                        "CREATE TABLE ${target} (orderkey bigint, value bigint, orderstatus varchar(1))",
                        "INSERT INTO ${target} VALUES (-1, 0, 'X')")
                .session(CLOSE_IDLE_WRITERS_TRIGGER_DURATION, "0s")
                .fails(DIVISION_BY_ZERO)
                .runsOnV2("TableWriterOperator", "TableFinishOperator")
                .build();
        Comparison failedInsert = parity.assertParity(failedInsertCase);
        assertThat(failedInsert.v2().effect().orElseThrow().getMaterializedRows())
                .extracting(MaterializedRow::getFields)
                .containsExactly(ImmutableList.of(-1L, 0L, "X"));

        // A failing unscaled CTAS publishes zero rows (memory registers the empty table before writers run; every row fails, as in the INSERT case)
        QualificationCase failedCtasCase = unscaledWrite("unscaled_create_table_as_failure", "CREATE TABLE ${target} AS SELECT orderkey, 10 / IF(orderkey > 0, 0, 1) AS value, orderstatus FROM orders")
                .session(CLOSE_IDLE_WRITERS_TRIGGER_DURATION, "0s")
                .fails(DIVISION_BY_ZERO)
                .runsOnV2("TableWriterOperator", "TableFinishOperator")
                .build();
        Comparison failedCtas = parity.assertParity(failedCtasCase);
        assertThat(failedCtas.v2().effect().orElseThrow().getMaterializedRows()).isEmpty();
    }

    private static List<TopNNode.Step> topNSteps(PlanFragment fragment)
    {
        return searchFrom(fragment.getRoot()).whereIsInstanceOfAny(TopNNode.class).findAll().stream()
                .map(node -> ((TopNNode) node).getStep())
                .collect(toImmutableList());
    }

    private static List<ExchangeNode.Type> remoteSources(PlanFragment fragment)
    {
        return searchFrom(fragment.getRoot()).whereIsInstanceOfAny(RemoteSourceNode.class).findAll().stream()
                .map(node -> ((RemoteSourceNode) node).getExchangeType())
                .collect(toImmutableList());
    }

    // Writes under the default writer settings, except that most keep idle writers open and most Iceberg writes collect
    // no write statistics. A local exchange feeds the writers: a gather for the memory connector, and for Iceberg one
    // that scales its writers, partitioned on the table's identity or transform partitioning when it has one.
    public static List<QualificationCase> writeShapes()
    {
        return ImmutableList.of(
                defaultWrite("memory_create_table_as", "CREATE TABLE ${target} AS SELECT nationkey, name, regionkey FROM nation", "memory.default")
                        .effect("SELECT * FROM ${target}")
                        .build(),
                defaultWrite("memory_insert", "INSERT INTO ${target} SELECT orderkey, orderstatus FROM orders WHERE orderkey < 1000", "memory.default")
                        .setup("CREATE TABLE ${target} (orderkey bigint, orderstatus varchar(1))")
                        .effect("SELECT * FROM ${target}")
                        .build(),
                icebergWrite("iceberg_create_table_as", "CREATE TABLE ${target} AS SELECT nationkey, name, regionkey FROM nation").build(),
                icebergWrite("iceberg_insert", "INSERT INTO ${target} SELECT orderkey, orderstatus FROM orders WHERE orderkey < 1000")
                        .setup("CREATE TABLE ${target} (orderkey bigint, orderstatus varchar)")
                        .build(),
                icebergWrite("iceberg_identity_partitioned_create_table_as", "CREATE TABLE ${target} WITH (partitioning = ARRAY['orderstatus']) AS SELECT orderkey, orderstatus FROM orders WHERE orderkey < 1000").build(),
                icebergWrite("iceberg_identity_partitioned_insert", "INSERT INTO ${target} SELECT orderkey, orderstatus FROM orders WHERE orderkey < 1000")
                        .setup("CREATE TABLE ${target} (orderkey bigint, orderstatus varchar) WITH (partitioning = ARRAY['orderstatus'])")
                        .build(),
                icebergWrite("iceberg_bucketed_create_table_as", "CREATE TABLE ${target} WITH (partitioning = ARRAY['bucket(orderkey, 4)']) AS SELECT orderkey, orderstatus FROM orders WHERE orderkey < 1000").build(),
                icebergWrite("iceberg_bucketed_insert", "INSERT INTO ${target} SELECT orderkey, orderstatus FROM orders WHERE orderkey < 1000")
                        .setup("CREATE TABLE ${target} (orderkey bigint, orderstatus varchar) WITH (partitioning = ARRAY['bucket(orderkey, 4)'])")
                        .build(),
                icebergWrite("iceberg_create_or_replace", "CREATE OR REPLACE TABLE ${target} AS SELECT orderkey, orderstatus FROM orders WHERE orderkey < 1000")
                        .setup("CREATE TABLE ${target} AS SELECT orderkey, orderstatus FROM orders WHERE orderkey < 100")
                        .build(),
                // The refresh records the snapshot of the view's source, so the view reads what it wrote as fresh
                icebergWrite("iceberg_refresh_materialized_view", "REFRESH MATERIALIZED VIEW ${target}_view")
                        .setup("CREATE TABLE ${target} AS SELECT nationkey, name, regionkey FROM nation", "CREATE MATERIALIZED VIEW ${target}_view AS SELECT * FROM ${target}")
                        .effect(
                                """
                                SELECT v.*, m.freshness
                                FROM ${target}_view v CROSS JOIN system.metadata.materialized_views m
                                WHERE m.catalog_name = 'iceberg' AND m.schema_name = 'default' AND m.name = '${table}_view'
                                """)
                        .teardown("DROP MATERIALIZED VIEW ${target}_view")
                        .build(),
                icebergStatisticsWrite("iceberg_statistics_create_table_as", "CREATE TABLE ${target} AS SELECT nationkey, name, regionkey FROM nation").build(),
                icebergStatisticsWrite("iceberg_statistics_insert", "INSERT INTO ${target} SELECT orderkey, orderstatus, clerk FROM orders WHERE orderkey < 1000")
                        .setup("CREATE TABLE ${target} (orderkey bigint, orderstatus varchar, clerk varchar)")
                        .build(),
                icebergStatisticsWrite("iceberg_statistics_partitioned_create_table_as", "CREATE TABLE ${target} WITH (partitioning = ARRAY['orderstatus']) AS SELECT orderkey, orderstatus, clerk FROM orders WHERE orderkey < 1000").build(),
                icebergStatisticsWrite("iceberg_statistics_partitioned_insert", "INSERT INTO ${target} SELECT orderkey, orderstatus, clerk FROM orders WHERE orderkey < 1000")
                        .setup("CREATE TABLE ${target} (orderkey bigint, orderstatus varchar, clerk varchar) WITH (partitioning = ARRAY['orderstatus'])")
                        .build(),
                defaultIcebergWrite("default_iceberg_create_table_as", "CREATE TABLE ${target} AS SELECT nationkey, name, regionkey FROM nation").build(),
                defaultIcebergWrite("default_iceberg_insert", "INSERT INTO ${target} SELECT orderkey, orderstatus FROM orders WHERE orderkey < 1000")
                        .setup("CREATE TABLE ${target} (orderkey bigint, orderstatus varchar)")
                        .build());
    }

    @ParameterizedTest
    @MethodSource("writeShapes")
    public void testWriteShapeRoute(QualificationCase write)
    {
        EngineParity.assertV2Route(write, write.name(), parity.assertParity(write).v2());
    }

    // EXPLAIN ANALYZE gathers the commit from a fragment of its own. The snapshots show the write committed once with
    // stock's rows, and both engines render the stats of the writer and the commit.
    @Test
    public void testExplainAnalyzeWriteRoute()
    {
        QualificationCase write = icebergWrite("iceberg_explain_analyze_insert", "EXPLAIN ANALYZE INSERT INTO ${target} SELECT orderkey, orderstatus FROM orders WHERE orderkey < 1000")
                .setup("CREATE TABLE ${target} (orderkey bigint, orderstatus varchar)")
                .incomparableResult()
                .operators("ExplainAnalyzeOperator", "TableWriterOperator", "TableFinishOperator")
                .runsOnV2("ExplainAnalyzeOperator", "TableWriterOperator", "TableFinishOperator")
                .build();
        Comparison comparison = parity.assertParity(write);
        EngineParity.assertV2Route(write, write.name(), comparison.v2());
        for (Outcome outcome : ImmutableList.of(comparison.stock(), comparison.v2())) {
            String plan = (String) outcome.result().orElseThrow().getOnlyValue();
            for (String node : ImmutableList.of("TableWriter", "TableCommit")) {
                // The stats follow the node's layout and any estimates
                assertThat(Pattern.compile(node + "\\[.*\n.*Layout: .*\n(?:.*Estimates: .*\n)*.*CPU: .*, Output: \\d+ rows? \\(").matcher(plan).find())
                        .describedAs("%s stats of %s\n%s", node, outcome.queryId(), plan)
                        .isTrue();
            }
        }
    }

    // A write through UNION ALL gives each leg its own writers, which the root exchange of the writer fragment merges.
    // Scaled writers read their leg through the leg's own scaling exchange.
    record UnionWrite(QualificationCase write, int legs, boolean scaled) {}

    public static List<UnionWrite> unionWrites()
    {
        String union = "SELECT * FROM region UNION ALL SELECT * FROM region";
        return ImmutableList.of(
                new UnionWrite(defaultWrite("memory_union_create_table_as", "CREATE TABLE ${target} AS " + union, "memory.default")
                        .effect("SELECT * FROM ${target}")
                        .build(), 2, false),
                new UnionWrite(defaultWrite("memory_union_insert", "INSERT INTO ${target} " + union, "memory.default")
                        .setup("CREATE TABLE ${target} AS SELECT * FROM region WITH NO DATA")
                        .effect("SELECT * FROM ${target}")
                        .build(), 2, false),
                // Memory doesn't scale writers, so with writes not redistributed the scan leg writes in its source stage
                // and the VALUES leg at the root. Each writer task writes one leg.
                new UnionWrite(defaultWrite("memory_union_create_table_as_no_redistribution", "CREATE TABLE ${target} AS SELECT CAST(nationkey AS BIGINT) nationkey, regionkey FROM nation UNION ALL SELECT 1234567890, 123", "memory.default")
                        .session(REDISTRIBUTE_WRITES, "false")
                        .effect("SELECT * FROM ${target}")
                        .build(), 1, false),
                new UnionWrite(defaultIcebergWrite("iceberg_union_create_table_as", "CREATE TABLE ${target} AS " + union).build(), 2, true),
                // The legs read two different tables and VALUES
                new UnionWrite(defaultIcebergWrite("iceberg_mixed_union_insert", "INSERT INTO ${target} SELECT regionkey, name FROM region UNION ALL SELECT nationkey, name FROM nation UNION ALL VALUES (BIGINT '100', 'extra')")
                        .setup("CREATE TABLE ${target} (key bigint, name varchar)")
                        .build(), 3, true));
    }

    // Every writer task runs each leg's writers in a pipeline of their own, as many as stock, and scaled legs four wide
    @ParameterizedTest
    @MethodSource("unionWrites")
    public void testUnionWriteRoute(UnionWrite union)
    {
        QualificationCase write = union.write();
        Comparison comparison = parity.assertParity(write);
        EngineParity.assertV2Route(write, write.name(), comparison.v2());
        List<List<Integer>> writers = legWriters(comparison.v2());
        assertThat(writers).describedAs(write.name())
                .isEqualTo(legWriters(comparison.stock()))
                .isNotEmpty()
                .allSatisfy(task -> assertThat(task).hasSize(union.legs()));
        if (union.scaled()) {
            assertThat(searchFrom(getOnlyElement(writingStages(comparison.v2())).plan().getRoot())
                    .where(node -> node instanceof ExchangeNode exchange && exchange.getPartitioningScheme().getPartitioning().getHandle().isScaleWriters())
                    .findAll())
                    .describedAs(write.name())
                    .hasSize(union.legs());
            assertThat(writers).describedAs(write.name()).allSatisfy(task -> assertThat(task).containsOnly(4));
        }
    }

    // The drivers of each writer pipeline in each task of the writing stages
    private List<List<Integer>> legWriters(Outcome outcome)
    {
        return writingStages(outcome).stream()
                .flatMap(stage -> tasks(outcome, stage).stream())
                .map(task -> task.pipelines().stream()
                        .filter(pipeline -> pipeline.operators().stream().anyMatch(operator -> operator.operatorType().equals("TableWriterOperator")))
                        .map(PipelineRoute::totalDrivers)
                        .sorted()
                        .toList())
                .sorted(comparing(List::toString))
                .toList();
    }

    private List<StageInfo> writingStages(Outcome outcome)
    {
        return stages(outcome).stream()
                .filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(TableWriterNode.class).matches())
                .toList();
    }

    // Writers scale within a task by default: a large write grows its one writer task past one writer, as stock's
    // connector tests require, and every task runs on V2
    @Test
    public void testTaskScaledWriters()
    {
        QualificationCase write = icebergWrite("task_scaled_writers", "CREATE TABLE ${target} AS SELECT * FROM tpch.sf1.orders")
                .session(SCALE_WRITERS, "false")
                .session(WRITER_SCALING_MIN_DATA_PROCESSED, "200kB")
                .session(TASK_MAX_WRITER_COUNT, "4")
                .session(MAX_WRITER_TASK_COUNT, "1")
                .effect("SELECT count(*), checksum(orderkey), checksum(comment), count(DISTINCT \"$path\") > 1 FROM ${target}")
                .build();
        Comparison comparison = parity.assertParity(write);
        EngineParity.assertV2Route(write, write.name(), comparison.v2());
        // The engines wrote the same rows, each with more than one writer
        assertThat(getOnlyElement(comparison.v2().effect().orElseThrow().getMaterializedRows()).getField(3)).isEqualTo(true);
    }

    // A merge and OPTIMIZE, which do not scale their writers, run every writer task on V2 with two writers reading
    // the remote exchange
    @Test
    public void testUnscaledMergeAndOptimizeRoute()
    {
        Map<QualificationCase, String> writers = ImmutableMap.of(UNSCALED_MERGE, "MergeWriterOperator", UNSCALED_ICEBERG_OPTIMIZE, "TableWriterOperator");
        writers.forEach((write, writer) -> {
            Comparison comparison = parity.assertParity(write);
            StageInfo writing = getOnlyElement(stages(comparison.v2()).stream()
                    .filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(MergeWriterNode.class, TableExecuteNode.class).matches())
                    .toList());
            assertExactRoute(write.name(), comparison.v2(), ImmutableMap.of());
            assertThat(tasks(comparison.v2(), writing)).describedAs(write.name())
                    .isNotEmpty()
                    .allSatisfy(task -> {
                        assertThat(pipelines(task)).contains(ImmutableList.of("RemoteExchangeSource", writer, "TaskOutputSink"));
                    });
            assertThat(drivers(comparison.v2(), writing, writer)).describedAs(write.name())
                    .isNotEmpty()
                    .containsOnly(2);
        });
    }

    @Test
    public void testEnforceSingleRowRoute()
    {
        Comparison single = parity.assertParity(ENFORCE_SINGLE_ROW);
        assertThat(getOnlyElement(single.v2().result().orElseThrow().getMaterializedRows()).getFields()).containsExactly("AMERICA");
        StageInfo singleScalar = getOnlyElement(stages(single.stock()).stream()
                .filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(EnforceSingleRowNode.class).matches())
                .toList());
        assertExactRoute(single.v2().queryId().toString(), single.v2(), ImmutableMap.of());
        assertThat(single.v2().route().tasks()).allSatisfy(task -> {
            assertThat(task.pipelines()).allSatisfy(pipeline ->
                    assertThat(pipeline.driverStartedEvents()).isEqualTo(pipeline.totalDrivers()));
        });
        assertThat(tasks(single.v2(), singleScalar)).singleElement().satisfies(task -> {
            assertThat(pipelines(task)).containsExactlyInAnyOrder(
                    ImmutableList.of("RemoteExchangeSource", "LocalExchangeSink"),
                    ImmutableList.of("LocalExchangeSource", "EnforceSingleRowOperator", "TaskOutputSink"));
            assertThat(task.pipelines())
                    .filteredOn(pipeline -> pipeline.operators().stream().map(OperatorStep::operatorType).anyMatch("EnforceSingleRowOperator"::equals))
                    .singleElement()
                    .satisfies(pipeline -> assertThat(pipeline.driverStartedEvents()).isPositive());
        });

        Comparison empty = parity.assertParity(ENFORCE_SINGLE_ROW_EMPTY);
        assertThat(getOnlyElement(empty.v2().result().orElseThrow().getMaterializedRows()).getFields()).singleElement().isNull();
        assertExactRoute(empty.v2().queryId().toString(), empty.v2(), ImmutableMap.of());

        QualificationCase projectedEmpty = statement("enforce_single_row_empty_projected", SIMPLE, "SELECT coalesce((SELECT name FROM region WHERE regionkey = 42), 'none')")
                .operators("EnforceSingleRowOperator")
                .runsOnV2("TableScanBatchSource", "EnforceSingleRowOperator", "ProjectOperator")
                .build();
        Comparison projected = parity.assertParity(projectedEmpty);
        assertThat(getOnlyElement(projected.v2().result().orElseThrow().getMaterializedRows()).getFields()).containsExactly("none");
        StageInfo projectedScalar = getOnlyElement(stages(projected.stock()).stream()
                .filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(EnforceSingleRowNode.class).matches())
                .toList());
        assertExactRoute(projected.v2().queryId().toString(), projected.v2(), ImmutableMap.of());
        assertThat(tasks(projected.v2(), projectedScalar)).singleElement().satisfies(task -> {
            assertThat(pipelines(task)).containsExactlyInAnyOrder(
                    ImmutableList.of("RemoteExchangeSource", "LocalExchangeSink"),
                    ImmutableList.of("LocalExchangeSource", "EnforceSingleRowOperator", "LocalExchangeSink"),
                    ImmutableList.of("LocalExchangeSource", "ProjectOperator", "TaskOutputSink"));
            assertThat(task.pipelines()).allSatisfy(pipeline ->
                    assertThat(pipeline.driverStartedEvents()).isEqualTo(pipeline.totalDrivers()));
            assertThat(task.pipelines().stream()
                    .filter(pipeline -> pipeline.operators().stream().map(OperatorStep::operatorType).anyMatch("ProjectOperator"::equals))
                    .mapToLong(PipelineRoute::driverStartedEvents)
                    .sum()).isPositive();
        });

        Comparison error = parity.assertParity(ENFORCE_SINGLE_ROW_ERROR);
        assertThat(error.v2().failure().orElseThrow()).contains("Scalar sub-query has returned multiple rows");
        StageInfo errorScalar = getOnlyElement(stages(error.stock()).stream()
                .filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(EnforceSingleRowNode.class).matches())
                .toList());
        // Not the exact route, since the failure ends other tasks early, some before they are planned
        assertThat(error.v2().route().tasks()).allSatisfy(task -> {
            if (!task.neverPlanned()) {
                assertThat(task.engine()).contains("v2");
                assertThat(task.fallback()).isEmpty();
                if (task.state() == FINISHED) {
                    assertThat(task.pipelines()).allSatisfy(pipeline ->
                            assertThat(pipeline.driverStartedEvents()).isEqualTo(pipeline.totalDrivers()));
                }
            }
        });
        assertThat(tasks(error.v2(), errorScalar)).singleElement().satisfies(task -> {
            assertThat(task.engine()).contains("v2");
            assertThat(task.fallback()).isEmpty();
            assertThat(task.state()).isEqualTo(FAILED);
            assertThat(pipelines(task)).contains(ImmutableList.of("LocalExchangeSource", "EnforceSingleRowOperator", "TaskOutputSink"));
        });
    }

    @Test
    public void testTopNSinkReportsProjectedRows()
    {
        // The final TopN holds both sort keys, which only the sink drops
        Comparison comparison = parity.assertParity(SINGLE_TASK_TOP_N);
        OperatorStep stock = getOnlyElement(clientSinks(comparison.stock()));
        OperatorStep v2 = getOnlyElement(clientSinks(comparison.v2()));
        assertThat(v2.outputPositions()).isEqualTo(4);
        assertThat(v2.outputBytes()).isEqualTo(stock.outputBytes());
    }

    @Test
    public void testSemiJoinRoute()
    {
        // SQL three-valued IN semantics with NULL in both build and probe.
        Comparison inNulls = parity.assertParity(broadcastSemiJoin(
                "semi_join_in_nulls",
                "SELECT value, value IN (SELECT key FROM (VALUES 3, NULL) t(key)) FROM (VALUES 3, 4, NULL) t(value)")
                .runsOnV2("ValuesSource", "SetBuilderSink", "LocalExchangeSink", "LocalExchangeSource", "HashSemiJoinOperator", "TaskOutputSink")
                .build());
        assertExactRoute(inNulls.v2().queryId().toString(), inNulls.v2(), ImmutableMap.of());
        assertThat(inNulls.v2().route().tasks()).allSatisfy(task -> {
            assertSemiJoinDrivers(task, "LocalExchangeSource");
        });

        // NOT IN with a NULL on the build side and a NULL probe key filters to 0 rows.
        Comparison notInFilter = parity.assertParity(broadcastSemiJoin(
                "semi_join_not_in_filter_nulls",
                "SELECT value FROM (VALUES 3, 4, NULL) t(value) WHERE value NOT IN (SELECT key FROM (VALUES 3, NULL) t(key))")
                .runsOnV2("ValuesSource", "SetBuilderSink", "HashSemiJoinOperator", "FilterOperator")
                .build());
        assertThat(notInFilter.v2().result().orElseThrow().getMaterializedRows()).isEmpty();
        assertExactRoute(notInFilter.v2().queryId().toString(), notInFilter.v2(), ImmutableMap.of());
        assertThat(notInFilter.v2().route().tasks()).allSatisfy(task -> {
            assertThat(task.pipelines()).allSatisfy(pipeline ->
                    assertThat(pipeline.driverStartedEvents()).isEqualTo(pipeline.totalDrivers()));
        });

        // NOT IN with a non-null build drops both matching keys and NULL probe keys.
        Comparison notInProbeNull = parity.assertParity(broadcastSemiJoin(
                "semi_join_not_in_probe_null",
                "SELECT value FROM (VALUES 3, 4, NULL) t(value) WHERE value NOT IN (SELECT key FROM (VALUES 3) t(key))")
                .runsOnV2("ValuesSource", "SetBuilderSink", "HashSemiJoinOperator", "FilterOperator")
                .build());
        assertThat(notInProbeNull.v2().result().orElseThrow().getMaterializedRows())
                .singleElement()
                .satisfies(row -> assertThat(row.getFields()).containsExactly(4));

        // Stock SemiJoin has no spill path, so spill-enabled sessions still run on V2 with exact stock parity.
        Comparison spilled = parity.assertParity(broadcastSemiJoin(
                "semi_join_spilled",
                "SELECT value, value IN (SELECT key FROM (VALUES 3, NULL) t(key)) FROM (VALUES 3, 4, NULL) t(value)")
                .session(SPILL_ENABLED, "true")
                .runsOnV2("ValuesSource", "SetBuilderSink", "HashSemiJoinOperator")
                .build());
        assertExactRoute(spilled.v2().queryId().toString(), spilled.v2(), ImmutableMap.of());
        assertThat(spilled.v2().route().tasks()).allSatisfy(task -> {
            assertSemiJoinDrivers(task, "LocalExchangeSource");
        });

        // Empty build (0 rows -> NOT IN keeps all probe rows) paired with a single NULL row build
        // (1 NULL row from global aggregation over empty input -> NOT IN drops all probe rows).
        QualificationCase.Builder emptyNotIn = statement(
                "semi_join_empty_build_not_in",
                JOIN,
                """
                SELECT orderkey
                FROM orders
                WHERE orderkey % 100 = 0
                  AND orderkey NOT IN (SELECT orderkey FROM orders WHERE totalprice < 0)
                """)
                .operators("SetBuilderOperator", "HashSemiJoinOperator")
                .runsOnV2("TableScanBatchSource", "SetBuilderSink", "HashSemiJoinOperator", "FilterOperator");
        QualificationCase.Builder nullRowNotIn = statement(
                "semi_join_null_row_build_not_in",
                JOIN,
                """
                SELECT orderkey
                FROM orders
                WHERE orderkey % 100 = 0
                  AND orderkey NOT IN (SELECT max(orderkey) FROM orders WHERE totalprice < 0)
                """)
                .operators("SetBuilderOperator", "HashSemiJoinOperator")
                .runsOnV2("TableScanBatchSource", "SetBuilderSink", "HashSemiJoinOperator", "FilterOperator");
        Comparison empty = parity.assertParity(emptyNotIn.build());
        assertThat(empty.v2().result().orElseThrow().getRowCount()).isPositive();
        assertExactRoute(empty.v2().queryId().toString(), empty.v2(), ImmutableMap.of());
        assertThat(empty.v2().route().tasks().stream()
                .flatMap(task -> task.pipelines().stream())
                .flatMap(pipeline -> pipeline.operators().stream())
                .filter(operator -> operator.operatorType().equals("SetBuilderSink")))
                .isNotEmpty()
                .allSatisfy(build -> assertThat(build.inputPositions()).isZero());

        Comparison nullRow = parity.assertParity(nullRowNotIn.build());
        assertThat(nullRow.v2().result().orElseThrow().getRowCount()).isZero();
        assertExactRoute(nullRow.v2().queryId().toString(), nullRow.v2(), ImmutableMap.of());
        assertThat(nullRow.v2().route().tasks().stream()
                .flatMap(task -> task.pipelines().stream())
                .flatMap(pipeline -> pipeline.operators().stream())
                .filter(operator -> operator.operatorType().equals("SetBuilderSink")))
                .isNotEmpty()
                .allSatisfy(build -> assertThat(build.inputPositions()).isOne());
    }

    @Test
    public void testJoinBuildInputFailure()
    {
        // Both hash join (colocated aggregated build with local dynamic filter) and broadcast
        // cross join (on the scalar subquery checked by EnforceSingleRowOperator) fail in the
        // pipeline that feeds the join build, while probes or waiting scans are parked in the same
        // task. The query must report the same error as stock. Which join operators ran before the
        // failure stopped the query is timing, on either engine, so the cases name no join operator.
        // The single row check always runs first, since the failing division reads its row.
        QualificationCase.Builder hashBuildFailure = statement(
                "hash_join_build_input_failure",
                JOIN,
                """
                SELECT o.orderkey
                FROM orders o
                JOIN (
                    SELECT orderkey
                    FROM lineitem
                    GROUP BY orderkey
                    HAVING 1 / (count(*) - count(linenumber)) > 0
                ) b ON o.orderkey = b.orderkey
                """)
                .fails(DIVISION_BY_ZERO);
        QualificationCase.Builder crossBuildFailure = statement(
                "cross_join_build_input_failure",
                JOIN,
                """
                SELECT custkey, avg(CAST(totalprice AS DECIMAL(12, 2))) avg_price
                FROM orders
                GROUP BY custkey
                HAVING avg(CAST(totalprice AS DECIMAL(12, 2))) > (DECIMAL '1.0' / ((
                    SELECT count(*)
                    FROM orders
                    WHERE orderstatus = 'F'
                    GROUP BY orderstatus) % 1))
                """)
                .fails(DIVISION_BY_ZERO)
                .operators("EnforceSingleRowOperator")
                .runsOnV2("EnforceSingleRowOperator");
        Comparison hash = parity.assertParity(hashBuildFailure.build());
        String hashPlan = distributedPlan(hashBuildFailure.build());
        assertThat(stages(hash.v2()).stream()
                .anyMatch(stage -> searchFrom(stage.plan().getRoot()).where(node -> node instanceof JoinNode join && !join.getCriteria().isEmpty()).matches()))
                .describedAs(hashPlan)
                .isTrue();
        // Not the exact route, since the failure ends other tasks early, some before they are planned
        assertThat(hash.v2().route().tasks()).allSatisfy(task -> {
            if (!task.neverPlanned()) {
                assertThat(task.engine()).contains("v2");
                assertThat(task.fallback()).isEmpty();
            }
        });
        Comparison cross = parity.assertParity(crossBuildFailure.build());
        String crossPlan = distributedPlan(crossBuildFailure.build());
        // The predicate reads both sides and may become a join filter, so look for a join without criteria, not a cross join
        assertThat(stages(cross.v2()).stream()
                .anyMatch(stage -> searchFrom(stage.plan().getRoot()).where(node -> node instanceof JoinNode join && join.getCriteria().isEmpty()).matches()))
                .describedAs(crossPlan)
                .isTrue();
        // As above, not the exact route
        assertThat(cross.v2().route().tasks()).allSatisfy(task -> {
            if (!task.neverPlanned()) {
                assertThat(task.engine()).contains("v2");
                assertThat(task.fallback()).isEmpty();
            }
        });
    }

    @Test
    public void testRowProjectionRepartitionRoute()
    {
        // PackRow (ROW(b, c) and ROW(b, 42) next to b, c) and ExtractRowField (r, r.b, r.c over a
        // row column with null rows and null fields) in a batch projection feeding a remote
        // partitioned exchange (PartitionedOutputSink).
        QualificationCase.Builder pack = statement(
                "row_pack_repartition",
                SCAN_AND_PROJECTION,
                """
                SELECT o.custkey, o.b, o.c, o.pair, o.tagged, cu.nationkey
                FROM (
                    SELECT
                        custkey,
                        orderpriority AS b,
                        clerk AS c,
                        ROW(orderpriority, clerk) AS pair,
                        ROW(orderpriority, 42) AS tagged
                    FROM tpch_unpartitioned.tiny.orders
                    WHERE orderkey % 5 = 0
                ) o
                JOIN tpch_unpartitioned.tiny.customer cu
                  ON o.custkey = cu.custkey
                """)
                .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                .operators("ScanFilterAndProjectOperator", "PartitionedOutputOperator", "HashBuilderOperator", "LookupJoinOperator");
        QualificationCase.Builder extract = statement(
                "row_extract_repartition",
                SCAN_AND_PROJECTION,
                """
                SELECT t.custkey, t.r, t.b, t.c, cu.nationkey
                FROM (
                    SELECT custkey, r, r.b AS b, r.c AS c
                    FROM memory.default.v2_row_orders
                    WHERE orderkey % 5 = 0
                ) t
                JOIN tpch_unpartitioned.tiny.customer cu
                  ON t.custkey = cu.custkey
                """)
                .setup(
                        """
                        CREATE TABLE IF NOT EXISTS memory.default.v2_row_orders AS
                        SELECT
                            orderkey,
                            custkey,
                            CASE
                                WHEN orderkey % 7 = 0 THEN NULL
                                ELSE CAST(ROW(
                                    CASE WHEN orderkey % 3 = 0 THEN NULL ELSE orderpriority END,
                                    clerk) AS ROW(b VARCHAR, c VARCHAR))
                            END AS r
                        FROM tpch.tiny.orders
                        """)
                .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                .operators("ScanFilterAndProjectOperator", "PartitionedOutputOperator", "HashBuilderOperator", "LookupJoinOperator");
        pack.runsOnV2("TableScanBatchSource", "FilterOperator", "ProjectOperator", "PartitionedOutputSink", "HashBuilderSink", "HashJoinOperator");
        extract.runsOnV2("TableScanBatchSource", "FilterOperator", "ProjectOperator", "PartitionedOutputSink", "HashBuilderSink", "HashJoinOperator");

        Comparison packComparison = parity.assertParity(pack.build());
        assertRowRepartitionStage(packComparison.v2(), Row.class);

        Comparison extractComparison = parity.assertParity(extract.build());
        assertRowRepartitionStage(extractComparison.v2(), FieldReference.class);
    }

    private void assertRowRepartitionStage(Outcome v2, Class<?> expressionClass)
    {
        assertThat(v2.result().orElseThrow().getRowCount()).isPositive();
        assertExactRoute(v2.queryId().toString(), v2, ImmutableMap.of());
        StageInfo repartitionStage = getOnlyElement(stages(v2).stream()
                .filter(stage -> stage.plan().getOutputPartitioningScheme().getPartitioning().getHandle().equals(FIXED_HASH_DISTRIBUTION))
                .filter(stage -> searchFrom(stage.plan().getRoot())
                        .whereIsInstanceOfAny(ProjectNode.class)
                        .findAll().stream()
                        .map(ProjectNode.class::cast)
                        .anyMatch(project -> project.getAssignments().expressions().stream().filter(expressionClass::isInstance).count() == 2))
                .toList());
        assertThat(tasks(v2, repartitionStage)).isNotEmpty().allSatisfy(task -> {
            assertThat(task.output()).contains(FIXED_HASH_DISTRIBUTION);
            assertThat(pipelines(task)).containsExactly(
                    ImmutableList.of("TableScanBatchSource", "FilterOperator", "ProjectOperator", "PartitionedOutputSink"));
            assertThat(task.pipelines()).singleElement().satisfies(pipeline ->
                    assertThat(pipeline.driverStartedEvents()).isPositive().isEqualTo(pipeline.totalDrivers()));
        });
    }

    // Small output buffers and partial aggregation memory, so that a tight per-node budget leaves room for the
    // state that spills. Local exchanges keep their configured size, which V2 bounds by the budget.
    private static DistributedQueryRunner tightBudgetRunner(Session session, Path spillDirectory)
            throws Exception
    {
        DistributedQueryRunner runner = DistributedQueryRunner.builder(session)
                .setWorkerCount(1)
                .setExtraProperties(ImmutableMap.<String, String>builder()
                        .put("experimental.v2-execution-enabled", "true")
                        .put("task.info.max-age", "1m")
                        .put("spiller-spill-path", spillDirectory.toString())
                        .put("spiller-max-used-space-threshold", "1.0")
                        .put("memory-revoking-threshold", "0.0")
                        .put("memory-revoking-target", "0.0")
                        .put("sink.max-buffer-size", "2MB")
                        .put("task.max-partial-aggregation-memory", "2MB")
                        // Output partitioners retain their pooled serializer buffers between pages and cannot spill them
                        .put("driver.max-page-partitioning-buffer-size", "1MB")
                        .put("driver.page-partitioning-buffer-pool-size", "0")
                        .buildOrThrow())
                .build();
        runner.installPlugin(new TpchPlugin());
        runner.createCatalog("tpch", "tpch", ImmutableMap.of("tpch.splits-per-node", "2"));
        return runner;
    }

    @Test
    public void testSpilledVarcharOuterBuild(@TempDir Path tightSpillDir)
            throws Exception
    {
        Session session = testSessionBuilder()
                .setCatalog("tpch")
                .setSchema(TINY_SCHEMA_NAME)
                .build();
        try (DistributedQueryRunner runner = tightBudgetRunner(session, tightSpillDir)) {
            EngineParity tightParity = new EngineParity(runner, session, Optional.of(tightSpillDir));
            // The VARCHAR-keyed build of eight copies of the line items outgrows an 18MB budget, so V2 spills its
            // partitions as it builds, and reloads each with fresh marks to probe it and to emit the line items no
            // urgent order matched. The budget also covers the exchange buffers, which V2 counts against it and
            // cannot spill. Stock never spills an outer build, so it runs without the limit.
            String sql =
                    """
                    SELECT count(*), count(o.k), sum(length(l.comment))
                    FROM (SELECT CAST(orderkey AS varchar) || '-' || CAST(c AS varchar) k FROM orders CROSS JOIN UNNEST(sequence(1, 8)) t(c) WHERE orderpriority = '1-URGENT') o
                    RIGHT JOIN (SELECT CAST(orderkey AS varchar) || '-' || CAST(c AS varchar) k, comment FROM lineitem CROSS JOIN UNNEST(sequence(1, 8)) t(c)) l ON o.k = l.k
                    """;
            QualificationCase unlimited = statement("varchar_right_join", JOIN, sql).session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED").build();
            QualificationCase spilled = statement("spilled_varchar_right_join", JOIN, sql)
                    .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                    .session(JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT, "0")
                    .session(TASK_CONCURRENCY, "4")
                    .session(SPILL_ENABLED, "true")
                    .session(QUERY_MAX_MEMORY_PER_NODE, "18MB")
                    .unstableParallelism()
                    .build();
            Outcome v2 = tightParity.run(spilled, EngineParity.Engine.V2);
            EngineParity.assertSameOutcome(spilled, tightParity.run(unlimited, EngineParity.Engine.STOCK), v2);
            assertExactRoute(v2.queryId().toString(), v2, ImmutableMap.of());
            Map<String, Long> metrics = new HashMap<>();
            tightParity.queryInfo(v2).getQueryStats().getOperatorSummaries().forEach(summary -> summary.getMetrics().getMetrics().forEach((name, metric) -> {
                if (metric instanceof LongCount count) {
                    metrics.merge(summary.getOperatorType() + ": " + name, count.getTotal(), Long::sum);
                }
            }));
            // Timing decides whether the staging sink or the finalizer spills a partition
            assertThat(metrics.getOrDefault("HashBuildStagingSink: Spill runs written", 0L) + metrics.getOrDefault("HashBuildFinalizer: Spill runs written", 0L))
                    .describedAs(describe(v2.route()))
                    .isPositive();
            assertThat(metrics).describedAs(describe(v2.route()))
                    .hasEntrySatisfying("HashJoinOperator: Spill disk bytes read", bytes -> assertThat(bytes).isPositive());
        }
    }

    // Under forced spills, a partitioned join replays its spilled probe rows on the driver that read them, so the
    // operators above it still see each key on one driver: here a right-deep grouped build, and a single-step
    // aggregation over unique row ids that the join leaves unordered
    @Test
    public void testSpilledReplayStaysOnProducingDriver(@TempDir Path tightSpillDir)
            throws Exception
    {
        Session session = testSessionBuilder()
                .setCatalog("tpch")
                .setSchema(TINY_SCHEMA_NAME)
                .build();
        try (DistributedQueryRunner runner = tightBudgetRunner(session, tightSpillDir)) {
            EngineParity tightParity = new EngineParity(runner, session, Optional.of(tightSpillDir));

            Outcome rightDeep = assertSpilledJoin(
                    tightParity,
                    "right_deep_grouped_build_spilled",
                    """
                    SELECT count(*), sum(a.s + bc.bs + length(a.ac || bc.pad))
                    FROM (SELECT orderkey + 1 k, sum(length(comment)) s, min(comment) ac FROM orders GROUP BY 1) a
                    JOIN (
                        SELECT b.k, b.s bs, c.pad
                        FROM (SELECT orderkey + 1 k, sum(length(comment)) s FROM lineitem GROUP BY 1) b
                        JOIN (SELECT orderkey + 1 k, comment || comment pad FROM orders CROSS JOIN UNNEST(sequence(1, 24)) t(copy)) c ON b.k = c.k
                    ) bc ON a.k = bc.k
                    """);
            assertRightDeepBuildersSpill(tightParity, rightDeep);

            // As in TPC-DS Q95, the build also joins a set of orders that another join of its stage feeds
            Outcome rightDeepJoin = assertSpilledJoin(
                    tightParity,
                    "right_deep_grouped_join_build_spilled",
                    """
                    SELECT count(*), sum(a.s + bc.bs + length(a.ac || bc.pad))
                    FROM (SELECT orderkey + 1 k, sum(length(comment)) s, min(comment) ac FROM orders GROUP BY 1) a
                    JOIN (
                        SELECT b.k, b.s bs, c.pad
                        FROM (
                            SELECT y.k, sum(y.n) s
                            FROM (SELECT orderkey + 1 k, length(comment) n FROM lineitem) y
                            JOIN (SELECT orderkey + 1 k FROM orders) z ON y.k = z.k
                            GROUP BY y.k) b
                        JOIN (SELECT orderkey + 1 k, comment || comment pad FROM orders CROSS JOIN UNNEST(sequence(1, 24)) t(copy)) c ON b.k = c.k
                    ) bc ON a.k = bc.k
                    """);
            assertRightDeepBuildersSpill(tightParity, rightDeepJoin);

            Outcome correlated = assertSpilledJoin(
                    tightParity,
                    "unique_id_non_streamable_agg_spilled",
                    """
                    SELECT count(*), sum(cnt)
                    FROM (
                        SELECT o.k, (
                            SELECT count(*)
                            FROM (SELECT orderkey + 1 k, comment || comment pad, copy FROM orders CROSS JOIN UNNEST(sequence(1, 24)) t(copy)) b
                            WHERE b.k = o.k AND length(b.pad || o.comment) > 80) AS cnt
                        FROM (SELECT orderkey + 1 k, min(comment) comment FROM orders GROUP BY 1) o
                    )
                    """);
            assertThat(tightParity.stages(correlated)).anyMatch(stage -> searchFrom(stage.plan().getRoot())
                    .where(node -> node instanceof AggregationNode aggregation && aggregation.getStep() == AggregationNode.Step.SINGLE && !aggregation.isStreamable() &&
                            searchFrom(aggregation.getSource()).whereIsInstanceOfAny(AssignUniqueId.class).matches())
                    .matches());
        }
    }

    // Matches stock, which runs without the limit, while the join spills and reads its runs back
    private static Outcome assertSpilledJoin(EngineParity tightParity, String name, String sql)
    {
        QualificationCase reference = statement(name + "_ref", JOIN, sql)
                .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                .session(JOIN_REORDERING_STRATEGY, "NONE")
                .session(JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT, "0")
                .session(TASK_CONCURRENCY, "4")
                .build();
        QualificationCase spilled = statement(name, JOIN, sql)
                .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                .session(JOIN_REORDERING_STRATEGY, "NONE")
                .session(JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT, "0")
                .session(TASK_CONCURRENCY, "4")
                .session(SPILL_ENABLED, "true")
                .session(QUERY_MAX_MEMORY_PER_NODE, "18MB")
                .build();
        Outcome v2 = tightParity.run(spilled, EngineParity.Engine.V2);
        EngineParity.assertSameOutcome(spilled, tightParity.run(reference, EngineParity.Engine.STOCK), v2);
        assertExactRoute(v2.queryId().toString(), v2, ImmutableMap.of());
        assertThat(spillTotal(tightParity, v2, ImmutableSet.of("HashBuilderSink", "HashBuildStagingSink", "HashBuildFinalizer", "HashJoinOperator"), "Spill runs written")).isPositive();
        assertThat(spillTotal(tightParity, v2, ImmutableSet.of("HashJoinOperator"), "Spill disk bytes read")).isPositive();
        return v2;
    }

    // The outer join of a right-deep build runs one builder for each partition of the exchange below its build,
    // and they spill their rows
    private static void assertRightDeepBuildersSpill(EngineParity tightParity, Outcome v2)
    {
        Predicate<PlanNode> rightDeep = node -> node instanceof JoinNode join && searchFrom(join.getRight()).whereIsInstanceOfAny(JoinNode.class).matches();
        StageInfo stage = getOnlyElement(tightParity.stages(v2).stream().filter(info -> searchFrom(info.plan().getRoot()).where(rightDeep).matches()).toList());
        PlanNodeId outer = searchFrom(stage.plan().getRoot()).where(rightDeep).findOnlyElement().getId();
        assertThat(drivers(v2, stage, "HashBuilderSink")).isNotEmpty().containsOnly(4);
        assertThat(tightParity.queryInfo(v2).getQueryStats().getOperatorSummaries().stream()
                .filter(summary -> summary.getPlanNodeId().equals(outer) && summary.getOperatorType().equals("HashBuilderSink"))
                .toList())
                .singleElement()
                .satisfies(sink -> assertThat(((LongCount) sink.getMetrics().getMetrics().get("Spill runs written")).getTotal()).isPositive());
    }

    @Test
    public void testSpilledAggregationUnderTightBudget(@TempDir Path tightSpillDir)
            throws Exception
    {
        Session session = testSessionBuilder()
                .setCatalog("tpch")
                .setSchema(TINY_SCHEMA_NAME)
                .build();
        try (DistributedQueryRunner runner = tightBudgetRunner(session, tightSpillDir)) {
            EngineParity tightParity = new EngineParity(runner, session, Optional.of(tightSpillDir));
            // Compare V2 under a 24MB per-node budget with 4 concurrent FINAL drivers per node against
            // stock at default memory (stock's single-pass MergeSortedPages opens all revoked runs at once
            // and exceeds 24MB when memory-revoking-threshold=0.0).
            String sql = "SELECT count(*), sum(cnt), sum(custkey), round(sum(total_price), 2), round(sum(avg_price), 2), sum(length(min_prio)), sum(length(max_prio)) " +
                    "FROM (" +
                    "SELECT copy, custkey, totalprice, comment, " +
                    "count(*) AS cnt, sum(totalprice) AS total_price, avg(totalprice) AS avg_price, min(orderpriority) AS min_prio, max(orderpriority) AS max_prio " +
                    "FROM orders CROSS JOIN UNNEST(sequence(1, 24)) AS t(copy) " +
                    "GROUP BY copy, custkey, totalprice, comment" +
                    ")";
            QualificationCase stockReference = statement("spilled_aggregation_tight_budget_stock_ref", AGGREGATION, sql)
                    .session(MAX_HASH_PARTITION_COUNT, "4")
                    .session(MIN_HASH_PARTITION_COUNT, "4")
                    .session(TASK_CONCURRENCY, "4")
                    .operators("HashAggregationOperator")
                    .build();
            QualificationCase v2TightBudget = statement("spilled_aggregation_tight_budget", AGGREGATION, sql)
                    .session(SPILL_ENABLED, "true")
                    .session(QUERY_MAX_MEMORY_PER_NODE, "24MB")
                    .session(MAX_HASH_PARTITION_COUNT, "4")
                    .session(MIN_HASH_PARTITION_COUNT, "4")
                    .session(TASK_CONCURRENCY, "4")
                    .operators("HashAggregationOperator")
                    .runsOnV2("HashAggregationOperator")
                    .build();
            Outcome stock = tightParity.run(stockReference, EngineParity.Engine.STOCK);
            Outcome v2 = tightParity.run(v2TightBudget, EngineParity.Engine.V2);
            assertThat(stock.errorCode()).isEmpty();
            EngineParity.assertSameOutcome(v2TightBudget, stock, v2);
            assertThat(v2.result().orElseThrow().getRowCount()).isEqualTo(1);
            assertExactRoute(v2.queryId().toString(), v2, ImmutableMap.of());
            QueryInfo v2Info = tightParity.queryInfo(v2);
            assertThat(v2Info.getQueryStats().getSpilledDataSize().toBytes()).isPositive();
            long runsWritten = v2Info.getQueryStats().getOperatorSummaries().stream()
                    .filter(summary -> summary.getOperatorType().equals("HashAggregationOperator"))
                    .map(summary -> summary.getMetrics().getMetrics().get("Spill runs written"))
                    .filter(LongCount.class::isInstance)
                    .mapToLong(metric -> ((LongCount) metric).getTotal())
                    .sum();
            assertThat(runsWritten).isGreaterThanOrEqualTo(4L);
        }
    }

    @Test
    public void testSpilledOrderByUnderTightBudget(@TempDir Path tightSpillDir)
            throws Exception
    {
        Session session = testSessionBuilder()
                .setCatalog("tpch")
                .setSchema(TINY_SCHEMA_NAME)
                .build();
        try (DistributedQueryRunner runner = tightBudgetRunner(session, tightSpillDir)) {
            EngineParity tightParity = new EngineParity(runner, session, Optional.of(tightSpillDir));
            // Four sort drivers spill sf10 partsupp under a 128MB per-node budget, so their final merges, together
            // with the buffers of the local exchange that merges their streams, must fit the budget. The offset
            // keeps the last five rows, which stock finds as the first five of the reverse order, since sorting the
            // whole table on stock does not fit the test heap.
            String sql = "SELECT partkey, suppkey, supplycost, comment FROM tpch.sf10.partsupp ORDER BY comment, partkey, suppkey OFFSET 7999995";
            String reverseSql = "SELECT partkey, suppkey, supplycost, comment FROM (" +
                    "SELECT partkey, suppkey, supplycost, comment FROM tpch.sf10.partsupp ORDER BY comment DESC, partkey DESC, suppkey DESC LIMIT 5) " +
                    "ORDER BY comment, partkey, suppkey";
            QualificationCase stockReference = statement("spilled_order_by_tight_budget_stock_ref", ORDERING, reverseSql)
                    .build();
            QualificationCase v2TightBudget = statement("spilled_order_by_tight_budget", ORDERING, sql)
                    .ordered()
                    .unstableParallelism()
                    .session(SPILL_ENABLED, "true")
                    .session(QUERY_MAX_MEMORY_PER_NODE, "128MB")
                    .session(TASK_CONCURRENCY, "4")
                    .build();
            Outcome stock = tightParity.run(stockReference, EngineParity.Engine.STOCK);
            Outcome v2 = tightParity.run(v2TightBudget, EngineParity.Engine.V2);
            assertThat(stock.errorCode()).isEmpty();
            EngineParity.assertSameOutcome(v2TightBudget, stock, v2);
            assertExactRoute(v2.queryId().toString(), v2, ImmutableMap.of());
            assertThat(tightParity.queryInfo(v2).getQueryStats().getSpilledDataSize().toBytes()).isPositive();
        }
    }

    @Test
    public void testWideProjectionUnderTightBudget(@TempDir Path tightSpillDir)
            throws Exception
    {
        Session session = testSessionBuilder()
                .setCatalog("tpch")
                .setSchema(TINY_SCHEMA_NAME)
                .build();
        try (DistributedQueryRunner runner = tightBudgetRunner(session, tightSpillDir)) {
            EngineParity tightParity = new EngineParity(runner, session, Optional.of(tightSpillDir));
            String sql = "SELECT count(*), sum(length(b.pad)) FROM orders a " +
                    "JOIN (SELECT orderkey, rpad(comment, 2000, 'x') pad FROM orders) b ON a.orderkey = b.orderkey";
            QualificationCase testCase = statement("wide_projection_tight_budget", JOIN, sql)
                    .session(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                    .session(TASK_CONCURRENCY, "4")
                    .session(SPILL_ENABLED, "true")
                    .session(QUERY_MAX_MEMORY_PER_NODE, "16MB")
                    .unstableParallelism()
                    .runsOnV2("ProjectOperator", "HashJoinOperator")
                    .build();
            tightParity.assertParity(testCase);
        }
    }
}
