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
import com.google.inject.Key;
import io.airlift.bootstrap.LifeCycleManager;
import io.airlift.json.JsonMapperProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.execution.QueryInfo;
import io.trino.execution.StagesInfo;
import io.trino.memory.LocalMemoryManager;
import io.trino.operator.OperatorStats;
import io.trino.operator.PipelineStats;
import io.trino.plugin.tpch.DecimalTypeMapping;
import io.trino.plugin.tpch.TpchConfig;
import io.trino.plugin.tpch.TpchConnector;
import io.trino.plugin.tpch.TpchConnectorFactory;
import io.trino.plugin.tpch.TpchMetadata;
import io.trino.plugin.tpch.TpchNodePartitioningProvider;
import io.trino.plugin.tpch.TpchPageSourceProvider;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.plugin.tpch.TpchSplitManager;
import io.trino.plugin.tpch.TpchTableHandle;
import io.trino.plugin.tpch.TpchTransactionManager;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorContext;
import io.trino.spi.connector.ConnectorFactory;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTablePartitioning;
import io.trino.spi.connector.ConnectorTableProperties;
import io.trino.spi.connector.FixedSplitSource;
import io.trino.sql.DynamicFilters;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.optimizations.PlanNodeSearcher;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.testing.StandaloneQueryRunner;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.DISTINCT_AGGREGATIONS_STRATEGY;
import static io.trino.SystemSessionProperties.ENABLE_INTERMEDIATE_AGGREGATIONS;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.PREFER_PARTIAL_AGGREGATION;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.connector.MockConnector.MockConnectorSplit.MOCK_CONNECTOR_SPLIT;
import static io.trino.execution.TestingV2Tasks.assertCompleted;
import static io.trino.execution.TestingV2Tasks.spans;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.SqlDecimal.decimal;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.tracing.TrinoAttributes.EXECUTION_ENGINE;
import static io.trino.tracing.TrinoAttributes.TASK_ID;
import static io.trino.tracing.TrinoAttributes.V2_OPERATORS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

// Shared StandaloneQueryRunner spans and memory-pool checks require one query at a time.
@TestInstance(PER_CLASS)
@Execution(SAME_THREAD)
final class TestV2PlannerExecution
{
    private StandaloneQueryRunner runner;

    @BeforeAll
    void setupRunner()
    {
        runner = new StandaloneQueryRunner(TEST_SESSION, builder -> builder.addProperty("experimental.v2-execution-enabled", "true"));
        runner.installPlugin(new TpchWithReducedProperties());
        runner.createCatalog("tpch_no_sorting", "tpch_reduced", ImmutableMap.of("layout", LineitemLayout.NO_SORTING.name()));
        runner.createCatalog("tpch_no_split_guarantee", "tpch_reduced", ImmutableMap.of("layout", LineitemLayout.NO_SPLIT_GUARANTEE.name()));
    }

    @AfterAll
    void teardownRunner()
    {
        if (runner != null) {
            runner.close();
            runner = null;
        }
    }

    @BeforeEach
    @AfterEach
    void assertSharedMemoryPoolEmpty()
    {
        var pool = runner.getCoordinator().getInstance(Key.get(LocalMemoryManager.class)).getMemoryPool();
        assertThat(pool.getReservedBytes()).isZero();
        assertThat(pool.getReservedRevocableBytes()).isZero();
    }

    @Test
    void testGroupingSetExpansionWithoutPartialAggregation()
    {
        // V2 is on for the cluster, so the stock control opts out
        Session stock = Session.builder(TEST_SESSION).setSystemProperty(V2_EXECUTION_ENABLED, "false").setSystemProperty(TASK_CONCURRENCY, "4").build();
        try (var runner = new StandaloneQueryRunner(stock, builder -> builder.addProperty("experimental.v2-execution-enabled", "true"))) {
            runner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                    .withGetColumns(_ -> ImmutableList.of(new ColumnMetadata("orderstatus", createVarcharType(1)), new ColumnMetadata("orderpriority", createVarcharType(15))))
                    .withSplitSources(_ -> Optional.of(new FixedSplitSource(ImmutableList.of(MOCK_CONNECTOR_SPLIT, MOCK_CONNECTOR_SPLIT, MOCK_CONNECTOR_SPLIT, MOCK_CONNECTOR_SPLIT))))
                    .withData(_ -> ImmutableList.of(ImmutableList.of("F", "A"), ImmutableList.of("F", "B"), ImmutableList.of("O", "B")))
                    .build()));
            runner.createCatalog("mock", "mock", ImmutableMap.of());
            // Without a grand total and with partial aggregation disabled, both expansion and SINGLE aggregation run on V2.
            Session noPartial = Session.builder(stock)
                    .setSystemProperty(V2_EXECUTION_ENABLED, "true")
                    .setSystemProperty(PREFER_PARTIAL_AGGREGATION, "false")
                    .build();
            var stockExpansion = runner.executeWithPlan(
                    Session.builder(stock).setSystemProperty(PREFER_PARTIAL_AGGREGATION, "false").build(),
                    "SELECT orderstatus, orderpriority, count(*) FROM mock.default.orders GROUP BY GROUPING SETS ((orderstatus), (orderpriority))");
            assertCompleted(runner, stockExpansion.queryId());
            var expansion = runner.executeWithPlan(noPartial, "SELECT orderstatus, orderpriority, count(*) FROM mock.default.orders GROUP BY GROUPING SETS ((orderstatus), (orderpriority))");
            assertCompleted(runner, expansion.queryId());
            var single = getOnlyElement(aggregations(expansion));
            assertThat(single.getStep()).isEqualTo(AggregationNode.Step.SINGLE);
            assertEqualsIgnoreOrder(expansion.result().getMaterializedRows(), stockExpansion.result().getMaterializedRows());
            assertEventually(() -> {
                assertThat(spans(runner, expansion, "task")).hasSize(2).allSatisfy(task ->
                        assertThat(task.getAttributes().get(EXECUTION_ENGINE)).isEqualTo("v2"));
                assertThat(spans(runner, expansion, "pipeline")).anySatisfy(pipeline ->
                        assertPipeline(pipeline, 4, "0:TableScanBatchSource", "1:GroupIdOperator", "2:PartitionedOutputSink"));
                assertThat(spans(runner, expansion, "pipeline")).anySatisfy(pipeline ->
                        assertPipeline(pipeline, 4, "0:LocalExchangeSource", "1:HashAggregationOperator", "2:ProjectOperator", "3:TaskOutputSink"));
            });
        }
    }

    @Test
    void testAggregationCallShapes()
    {
        Session stock = Session.builder(TEST_SESSION)
                .setSystemProperty(V2_EXECUTION_ENABLED, "false")
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "single_step")
                .build();
        Session v2 = Session.builder(stock).setSystemProperty(V2_EXECUTION_ENABLED, "true").build();
        try (var runner = new StandaloneQueryRunner(stock, builder -> builder.addProperty("experimental.v2-execution-enabled", "true"))) {
            for (String calls : List.of(
                    "count(DISTINCT x), count(DISTINCT y)",
                    "array_agg(x ORDER BY y)",
                    "sum(x) FILTER (WHERE y > 1)",
                    "reduce_agg(x, 0, (a, b) -> a + b, (a, b) -> a + b)")) {
                String sql = "SELECT k, %s FROM (VALUES (1, 10, 3), (2, 30, 4), (1, 10, 1), (2, NULL, 5), (1, 20, 2)) t(k, x, y) GROUP BY k".formatted(calls);
                MaterializedResultWithPlan expected = runner.executeWithPlan(stock, sql);
                assertCompleted(runner, expected.queryId());
                MaterializedResultWithPlan actual = runner.executeWithPlan(v2, sql);
                assertCompleted(runner, actual.queryId());
                assertThat(expected.result().getMaterializedRows()).hasSize(2);
                assertEqualsIgnoreOrder(actual.result().getMaterializedRows(), expected.result().getMaterializedRows());
                assertEventually(() -> {
                    assertThat(spans(runner, actual, "task")).as(calls).isNotEmpty().allSatisfy(task ->
                            assertThat(task.getAttributes().get(EXECUTION_ENGINE)).isEqualTo("v2"));
                    assertThat(spans(runner, actual, "pipeline")).as(calls).anySatisfy(pipeline ->
                            assertThat(pipeline.getAttributes().get(V2_OPERATORS)).anyMatch(operator -> operator.endsWith(":HashAggregationOperator")));
                });
            }
        }
    }

    private enum LineitemLayout
    {
        NO_SORTING("tpch_no_sorting"),
        NO_SPLIT_GUARANTEE("tpch_no_split_guarantee");

        private final String catalog;

        LineitemLayout(String catalog)
        {
            this.catalog = catalog;
        }

        String catalog()
        {
            return catalog;
        }
    }

    private static class TpchWithReducedProperties
            extends TpchPlugin
    {
        @Override
        public Iterable<ConnectorFactory> getConnectorFactories()
        {
            return List.of(new TpchConnectorFactory()
            {
                @Override
                public String getName()
                {
                    return "tpch_reduced";
                }

                @Override
                public Connector create(String catalogName, Map<String, String> properties, ConnectorContext context)
                {
                    var layout = LineitemLayout.valueOf(properties.get("layout"));
                    var config = new TpchConfig().setSplitsPerNode(4).setDecimalTypeMapping(DecimalTypeMapping.DECIMAL);
                    var transactions = new TpchTransactionManager(context.getNodeManager());
                    var metadata = new TpchMetadata(config, new JsonMapperProvider().get(), context.getExpressionEvaluator())
                    {
                        @Override
                        public ConnectorTableProperties getTableProperties(ConnectorSession session, ConnectorTableHandle table)
                        {
                            var properties = super.getTableProperties(session, table);
                            if (!((TpchTableHandle) table).tableName().equals("lineitem")) {
                                return properties;
                            }
                            var original = properties.getTablePartitioning().orElseThrow();
                            assertThat(original.isSingleSplitPerPartition()).isTrue();
                            assertThat(properties.getLocalProperties()).isNotEmpty();
                            if (layout == LineitemLayout.NO_SORTING) {
                                return new ConnectorTableProperties(properties.getPredicate(), properties.getTablePartitioning(), properties.getDiscretePredicates(), List.of());
                            }
                            var partitioning = new ConnectorTablePartitioning(original.getPartitioningHandle(), original.getPartitioningColumns(), false);
                            return new ConnectorTableProperties(properties.getPredicate(), Optional.of(partitioning), properties.getDiscretePredicates(), properties.getLocalProperties());
                        }
                    };
                    return new TpchConnector(
                            new LifeCycleManager("test", List.of(), null),
                            transactions,
                            metadata,
                            new TpchSplitManager(transactions, config),
                            new TpchNodePartitioningProvider(transactions, config),
                            new TpchPageSourceProvider(config.getMaxRowsPerPage(), config.getDecimalTypeMapping()));
                }
            });
        }
    }

    @ParameterizedTest
    @EnumSource(LineitemLayout.class)
    void testDistinctProbeWithoutPreGroupedKeys(LineitemLayout layout)
    {
        Session stock = Session.builder(TEST_SESSION).setSystemProperty(V2_EXECUTION_ENABLED, "false").setSystemProperty(TASK_CONCURRENCY, "4").build();
        Session v2 = Session.builder(stock).setSystemProperty(V2_EXECUTION_ENABLED, "true").build();
        // TPC-H Q04
        String sql =
                """
                SELECT o.orderpriority, count(*) AS order_count
                FROM %s.tiny.orders o
                WHERE o.orderdate >= DATE '1993-07-01'
                  AND o.orderdate < DATE '1993-07-01' + INTERVAL '3' MONTH
                  AND EXISTS (
                      SELECT *
                      FROM %s.tiny.lineitem l
                      WHERE l.orderkey = o.orderkey AND l.commitdate < l.receiptdate)
                GROUP BY o.orderpriority
                ORDER BY o.orderpriority
                """.formatted(layout.catalog(), layout.catalog());
        var control = runner.executeWithPlan(stock, sql);
        var stockTasks = assertCompleted(runner, control.queryId());
        var query = runner.executeWithPlan(v2, sql);
        var tasks = assertCompleted(runner, query.queryId());
        assertThat(query.result().getMaterializedRows()).isEqualTo(control.result().getMaterializedRows())
                .extracting(row -> row.getFields())
                .containsExactly(
                        List.of("1-URGENT", 93L),
                        List.of("2-HIGH", 103L),
                        List.of("3-MEDIUM", 109L),
                        List.of("4-NOT SPECIFIED", 102L),
                        List.of("5-LOW", 128L));
        assertEqualsIgnoreOrder(tasks.stream().map(task -> task.stats().totalDrivers()).toList(), stockTasks.stream().map(task -> task.stats().totalDrivers()).toList());

        var info = runner.getCoordinator().getQueryManager().getFullQueryInfo(query.queryId());
        var stage = getOnlyElement(StagesInfo.getAllStages(info.getStages()).stream().filter(candidate -> candidate.plan().isLeaf()).toList());
        var plan = stage.plan();
        var join = onlyStageJoin(info);
        var key = getOnlyElement(join.getCriteria()).getLeft();
        assertThat(join.getType()).isEqualTo(INNER);
        assertThat(join.getDistributionType()).contains(JoinNode.DistributionType.PARTITIONED);
        assertThat(join.getFilter()).isEmpty();
        var gather = (ExchangeNode) join.getRight();
        assertThat(gather.getScope()).isEqualTo(ExchangeNode.Scope.LOCAL);
        assertThat(gather.getType()).isEqualTo(ExchangeNode.Type.GATHER);
        var build = (ProjectNode) getOnlyElement(gather.getSources());
        var orders = (TableScanNode) ((FilterNode) build.getSource()).getSource();
        var distinct = (AggregationNode) join.getLeft();
        assertThat(distinct.producesDistinctRows()).isTrue();
        assertThat(distinct.getGroupingKeys()).containsExactly(key);
        assertThat(key.type()).isEqualTo(BIGINT);
        var input = distinct.getSource();
        if (layout == LineitemLayout.NO_SPLIT_GUARANTEE) {
            assertThat(distinct.getStep()).isEqualTo(FINAL);
            var exchange = (ExchangeNode) input;
            assertThat(exchange.getScope()).isEqualTo(ExchangeNode.Scope.LOCAL);
            assertThat(exchange.getPartitioningScheme().getPartitioning()).isEqualTo(Partitioning.create(FIXED_HASH_DISTRIBUTION, List.of(key)));
            var partial = (AggregationNode) getOnlyElement(exchange.getSources());
            assertThat(partial.getStep()).isEqualTo(PARTIAL);
            assertThat(partial.producesDistinctRows()).isTrue();
            input = partial.getSource();
        }
        else {
            assertThat(distinct.getStep()).isEqualTo(AggregationNode.Step.SINGLE);
        }
        var project = (ProjectNode) input;
        assertThat(project.isIdentity()).isTrue();
        assertThat(project.getOutputSymbols()).containsExactly(key);
        var filter = (FilterNode) project.getSource();
        var scan = (TableScanNode) filter.getSource();
        assertThat(plan.getPartitionedSources()).containsExactly(orders.getId(), scan.getId());
        assertThat(plan.getPartitioning().getCatalogHandle()).isPresent();
        assertThat(scan.isUseConnectorNodePartitioning()).isTrue();
        var conjuncts = DynamicFilters.extractDynamicFilters(filter.getPredicate());
        var id = getOnlyElement(join.getDynamicFilters().keySet());
        assertThat(join.getDynamicFilters()).containsEntry(id, getOnlyElement(join.getCriteria()).getRight());
        assertThat(conjuncts.dynamicConjuncts()).containsExactly(new DynamicFilters.Descriptor(id, key.toSymbolReference()));
        assertThat(conjuncts.staticConjuncts()).hasSize(1);
        var task = getOnlyElement(stage.tasks());
        assertThat(distinct.getPreGroupedSymbols()).isEmpty();
        // The probe waits for the build either way. A SINGLE distinct without pre-grouped keys runs per
        // split over the scan, while a FINAL reads complete groups from the local exchange. Neither streams.
        assertThat(task.stats().pipelines())
                .flatExtracting(PipelineStats::getOperatorSummaries)
                .extracting(OperatorStats::getOperatorType)
                .isNotEmpty()
                .doesNotContain(StreamingDistinctOperator.class.getSimpleName());
        assertEventually(() -> assertThat(spans(runner, query, "task"))
                .filteredOn(span -> task.taskStatus().taskId().toString().equals(span.getAttributes().get(TASK_ID)))
                .singleElement().satisfies(span -> assertThat(span.getAttributes().get(EXECUTION_ENGINE)).isEqualTo("v2")));
    }

    @Test
    void testSingleAggregationOnJoinProbe()
    {
        Session stock = Session.builder(TEST_SESSION)
                .setSystemProperty(V2_EXECUTION_ENABLED, "false")
                .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                .setSystemProperty(TASK_CONCURRENCY, "4")
                .build();
        Session v2 = Session.builder(stock).setSystemProperty(V2_EXECUTION_ENABLED, "true").build();
        String catalog = LineitemLayout.NO_SPLIT_GUARANTEE.catalog();
        // TPC-H Q03
        String sql =
                """
                SELECT l.orderkey, sum(l.extendedprice * (1 - l.discount)) AS revenue, o.orderdate, o.shippriority
                FROM %s.tiny.customer c, %s.tiny.orders o, %s.tiny.lineitem l
                WHERE c.mktsegment = 'BUILDING'
                  AND c.custkey = o.custkey
                  AND l.orderkey = o.orderkey
                  AND o.orderdate < DATE '1995-03-15'
                  AND l.shipdate > DATE '1995-03-15'
                GROUP BY l.orderkey, o.orderdate, o.shippriority
                ORDER BY revenue DESC, o.orderdate
                LIMIT 10
                """.formatted(catalog, catalog, catalog);
        var control = runner.executeWithPlan(stock, sql);
        var stockTasks = assertCompleted(runner, control.queryId());
        var query = runner.executeWithPlan(v2, sql);
        var tasks = assertCompleted(runner, query.queryId());
        assertThat(query.result().getMaterializedRows()).isEqualTo(control.result().getMaterializedRows())
                .extracting(row -> row.getField(0))
                .containsExactly(47714L, 22276L, 32965L, 21956L, 1637L, 10916L, 30497L, 450L, 47204L, 9696L);
        assertThat(query.result().getMaterializedRows().getFirst().getField(1)).isEqualTo(decimal("267010.5894", createDecimalType(38, 4)));
        var drivers = tasks.stream().map(task -> task.stats().totalDrivers()).toList();
        assertEqualsIgnoreOrder(drivers, stockTasks.stream().map(task -> task.stats().totalDrivers()).toList());

        var info = runner.getCoordinator().getQueryManager().getFullQueryInfo(query.queryId());
        var plan = getOnlyElement(StagesInfo.getAllStages(info.getStages()).stream()
                .map(stage -> stage.plan())
                .filter(fragment -> PlanNodeSearcher.searchFrom(fragment.getRoot()).where(AggregationNode.class::isInstance).matches())
                .toList());
        var nodes = PlanNodeSearcher.searchFrom(plan.getRoot()).where(AggregationNode.class::isInstance).findAll().stream().map(AggregationNode.class::cast).toList();
        var scan = (TableScanNode) PlanNodeSearcher.searchFrom(plan.getRoot()).where(TableScanNode.class::isInstance).findOnlyElement();
        assertThat(plan.getPartitionedSources()).containsExactly(scan.getId());
        assertThat(scan.isUseConnectorNodePartitioning()).isTrue();
        assertThat(plan.getPartitioning().getCatalogHandle()).isPresent();
        var join = (JoinNode) PlanNodeSearcher.searchFrom(plan.getRoot()).where(JoinNode.class::isInstance).findOnlyElement();
        assertThat(join.getCriteria()).hasSize(1);
        // Same connector distribution, but the coordinator kept the local hash exchange.
        assertThat(nodes).extracting(AggregationNode::getStep).containsExactly(FINAL, PARTIAL);
        var exchange = (ExchangeNode) nodes.getFirst().getSource();
        assertThat(exchange.getScope()).isEqualTo(ExchangeNode.Scope.LOCAL);
        assertThat(exchange.getPartitioningScheme().getPartitioning()).isEqualTo(Partitioning.create(FIXED_HASH_DISTRIBUTION, nodes.getFirst().getGroupingKeys()));
        assertThat(getOnlyElement(exchange.getSources())).isSameAs(join);
        assertThat(join.getLeft()).isSameAs(nodes.getLast());
        // The join stages its build from the local hash exchange, and its grouped probe scan waits for it
        assertThat(join.getRight()).isInstanceOfSatisfying(ExchangeNode.class, build -> assertThat(build.getScope()).isEqualTo(ExchangeNode.Scope.LOCAL));
        assertEventually(() -> assertThat(spans(runner, query, "task"))
                .isNotEmpty()
                .allSatisfy(task -> assertThat(task.getAttributes().get(EXECUTION_ENGINE)).isEqualTo("v2")));
    }

    @Test
    void testRangeFrameWithNanSortKey()
    {
        Session v2 = Session.builder(TEST_SESSION)
                .setSystemProperty(V2_EXECUTION_ENABLED, "true")
                .build();
        // NaN sorts before finite values
        var result = runner.executeWithPlan(
                v2,
                """
                SELECT nationkey, count(*) OVER (ORDER BY x ASC NULLS FIRST RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING)
                FROM (
                    SELECT nationkey, CASE nationkey WHEN 0 THEN NULL WHEN 1 THEN nan() ELSE CAST(nationkey AS double) END x
                    FROM %s.tiny.nation
                    WHERE nationkey < 5)
                """.formatted(LineitemLayout.NO_SORTING.catalog()));
        assertCompleted(runner, result.queryId());
        assertThat(result.result().getMaterializedRows()).containsExactlyInAnyOrder(
                new MaterializedRow(List.of(0L, 1L)),
                new MaterializedRow(List.of(1L, 1L)),
                new MaterializedRow(List.of(2L, 2L)),
                new MaterializedRow(List.of(3L, 3L)),
                new MaterializedRow(List.of(4L, 2L)));
        assertEventually(() -> assertThat(spans(runner, result, "task"))
                .isNotEmpty()
                .allSatisfy(task -> assertThat(task.getAttributes().get(EXECUTION_ENGINE)).isEqualTo("v2")));
    }

    @Test
    void testFastAggregationPathPreserved()
    {
        // Perf guard: representative TPC-H aggregation shapes must stay on the fast-path arms,
        // while new general shapes bind to V2 via the general fallback arm.
        Session v2 = Session.builder(TEST_SESSION)
                .setSystemProperty(TASK_CONCURRENCY, "4")
                .setSystemProperty(V2_EXECUTION_ENABLED, "true")
                .build();
        String tpch = LineitemLayout.NO_SPLIT_GUARANTEE.catalog();
        List<String> fastQueries = List.of(
                // TPC-H Q01 grouped decimal/scalar sums and averages
                """
                SELECT returnflag, linestatus, sum(quantity), sum(extendedprice),
                       sum(extendedprice * (1 - discount)), avg(quantity), avg(discount), count(*)
                FROM %s.tiny.lineitem
                GROUP BY returnflag, linestatus
                """.formatted(tpch),
                // TPC-H Q06 global decimal sum
                "SELECT sum(extendedprice * discount) FROM %s.tiny.lineitem WHERE quantity < 24".formatted(tpch),
                // Grouped VARCHAR extrema + count + avg
                "SELECT orderstatus, min(comment), max(clerk), count(*), avg(totalprice) FROM %s.tiny.orders GROUP BY orderstatus".formatted(tpch),
                // Grouped mixed DISTINCT (ClickBench c23 shape)
                "SELECT orderstatus, min(comment), count(*), count(DISTINCT custkey) FROM %s.tiny.orders GROUP BY orderstatus".formatted(tpch),
                // ROLLUP long-decimal + BIGINT sums
                "SELECT orderstatus, orderpriority, sum(CAST(totalprice AS DECIMAL(38, 2))), sum(orderkey) FROM %s.tiny.orders GROUP BY ROLLUP (orderstatus, orderpriority)".formatted(tpch),
                // Masked PARTIAL aggregation
                "SELECT orderstatus, count(*), sum(orderkey) FILTER (WHERE orderkey %% 2 = 0) FROM %s.tiny.orders GROUP BY orderstatus".formatted(tpch));
        for (String sql : fastQueries) {
            var result = runner.executeWithPlan(v2, sql);
            assertCompleted(runner, result.queryId());
            QueryInfo info = runner.getCoordinator().getQueryManager().getFullQueryInfo(result.queryId());
            List<AggregationNode> checked = StagesInfo.getAllStages(info.getStages()).stream()
                    .flatMap(stage -> PlanNodeSearcher.searchFrom(stage.plan().getRoot())
                            .where(AggregationNode.class::isInstance)
                            .findAll().stream()
                            .map(AggregationNode.class::cast)
                            .peek(agg -> assertThat(V2LocalExecutionPlanner.usesFastAggregationPath(v2, stage.plan(), agg))
                                    .describedAs("Expected fast aggregation path for %s (%s) in: %s", agg.getId(), agg.getStep(), sql)
                                    .isTrue()))
                    .toList();
            assertThat(checked).isNotEmpty();
        }

        // General shapes bind on V2 with at least one AggregationNode taking the general fallback arm.
        Session intermediateV2 = Session.builder(v2)
                .setSystemProperty(ENABLE_INTERMEDIATE_AGGREGATIONS, "true")
                .build();
        List<Map.Entry<Session, String>> generalQueries = List.of(
                Map.entry(v2, "SELECT orderstatus, array_agg(orderkey ORDER BY orderkey) FROM %s.tiny.orders GROUP BY orderstatus".formatted(tpch)),
                Map.entry(v2, "SELECT min(comment), max(comment) FROM %s.tiny.orders".formatted(tpch)),
                Map.entry(v2, "SELECT reduce_agg(orderkey, CAST(0 AS BIGINT), (a, b) -> a + b, (a, b) -> a + b) FROM %s.tiny.orders".formatted(tpch)),
                Map.entry(intermediateV2, "SELECT count(*), sum(orderkey) FROM %s.tiny.orders".formatted(tpch)));
        for (var entry : generalQueries) {
            Session session = entry.getKey();
            String sql = entry.getValue();
            var result = runner.executeWithPlan(session, sql);
            assertCompleted(runner, result.queryId());
            QueryInfo info = runner.getCoordinator().getQueryManager().getFullQueryInfo(result.queryId());
            long generalCount = StagesInfo.getAllStages(info.getStages()).stream()
                    .flatMap(stage -> PlanNodeSearcher.searchFrom(stage.plan().getRoot())
                            .where(AggregationNode.class::isInstance)
                            .findAll().stream()
                            .map(AggregationNode.class::cast)
                            .filter(agg -> !V2LocalExecutionPlanner.usesFastAggregationPath(session, stage.plan(), agg)))
                    .count();
            assertThat(generalCount).describedAs("Expected general aggregation path for: %s", sql).isPositive();
            assertEventually(() -> assertThat(spans(runner, result, "task"))
                    .isNotEmpty()
                    .allSatisfy(task -> assertThat(task.getAttributes().get(EXECUTION_ENGINE)).isEqualTo("v2")));
        }
    }

    private static JoinNode onlyStageJoin(QueryInfo info)
    {
        return getOnlyElement(stageJoins(info));
    }

    private static List<JoinNode> stageJoins(QueryInfo info)
    {
        return StagesInfo.getAllStages(info.getStages()).stream()
                .flatMap(stage -> PlanNodeSearcher.searchFrom(stage.plan().getRoot()).where(JoinNode.class::isInstance).findAll().stream())
                .map(JoinNode.class::cast)
                .toList();
    }

    private static List<AggregationNode> aggregations(MaterializedResultWithPlan query)
    {
        return PlanNodeSearcher.searchFrom(query.queryPlan().orElseThrow().getRoot())
                .where(AggregationNode.class::isInstance)
                .findAll().stream()
                .map(AggregationNode.class::cast)
                .toList();
    }

    private static void assertPipeline(SpanData pipeline, int drivers, String... operators)
    {
        assertThat(pipeline.getAttributes().get(V2_OPERATORS)).containsExactly(operators);
        assertThat(pipeline.getEvents().stream().filter(event -> event.getName().equals("v2-driver-started"))).hasSize(drivers);
    }
}
