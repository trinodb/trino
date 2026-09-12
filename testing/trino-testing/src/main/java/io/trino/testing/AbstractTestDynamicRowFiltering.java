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
package io.trino.testing;

import com.google.common.collect.ImmutableList;
import io.trino.Session;
import io.trino.operator.OperatorStats;
import io.trino.plugin.base.metrics.DurationTiming;
import io.trino.spi.QueryId;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.metrics.Count;
import io.trino.spi.metrics.Metric;
import io.trino.sql.planner.OptimizerConfig.JoinDistributionType;
import io.trino.sql.planner.optimizations.PlanNodeSearcher;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.sql.TestTable;
import io.trino.tpch.TpchTable;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.SystemSessionProperties.DYNAMIC_ROW_FILTERING_SELECTIVITY_THRESHOLD;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_ROW_FILTERING;
import static io.trino.operator.project.PageProcessorMetrics.DYNAMIC_FILTER_OUTPUT_POSITIONS;
import static io.trino.operator.project.PageProcessorMetrics.DYNAMIC_FILTER_TIME;
import static io.trino.testing.QueryAssertions.assertEqualsIgnoreOrder;
import static io.trino.tpch.TpchTable.CUSTOMER;
import static io.trino.tpch.TpchTable.NATION;
import static org.assertj.core.api.Assertions.assertThat;

public abstract class AbstractTestDynamicRowFiltering
        extends AbstractTestQueryFramework
{
    protected static final List<TpchTable<?>> REQUIRED_TPCH_TABLES = ImmutableList.of(CUSTOMER, NATION);

    protected abstract SchemaTableName getSchemaTableName(ConnectorTableHandle connectorTableHandle);

    @Test
    public void verifyDynamicFilteringEnabled()
    {
        assertQuery(
                "SHOW SESSION LIKE 'enable_dynamic_filtering'",
                "VALUES ('enable_dynamic_filtering', 'true', 'true', 'boolean', 'Enable dynamic filtering')");
    }

    @Test
    @Timeout(30)
    public void testJoinWithSelectiveRowFiltering()
    {
        for (JoinDistributionType joinDistributionType : JoinDistributionType.values()) {
            assertRowFiltering(
                    "SELECT * FROM customer c, nation n WHERE c.nationkey = n.nationkey and n.name = 'ALGERIA'",
                    joinDistributionType);
        }
    }

    @Test
    @Timeout(30)
    public void testJoinWithNonSelectiveRowFiltering()
    {
        for (JoinDistributionType joinDistributionType : JoinDistributionType.values()) {
            assertNoRowFiltering(
                    "SELECT * FROM  customer c, nation n WHERE c.nationkey = n.nationkey",
                    joinDistributionType);
        }
    }

    @Test
    @Timeout(30)
    public void testRowFilteringWithStrings()
    {
        for (JoinDistributionType joinDistributionType : JoinDistributionType.values()) {
            // name is high cardinality, VariableWidthBlock is used
            assertRowFiltering(
                    "SELECT * FROM customer c1, customer c2 WHERE c1.name = c2.name AND c2.acctbal > 9000",
                    joinDistributionType);

            // mktsegment is low cardinality, DictionaryBlock is used
            assertRowFiltering(
                    "SELECT * FROM customer c1, customer c2 WHERE c1.mktsegment = c2.mktsegment AND c2.custkey = 1",
                    joinDistributionType);

            assertNoRowFiltering(
                    "SELECT * FROM customer c1, customer c2 WHERE c1.mktsegment = c2.mktsegment AND c2.custkey < 10",
                    joinDistributionType);
        }
    }

    @Test
    @Timeout(30)
    public void testJoinWithMultipleDynamicFilters()
    {
        for (JoinDistributionType joinDistributionType : JoinDistributionType.values()) {
            assertNoRowFiltering(
                    "SELECT a.* FROM customer a INNER JOIN customer b ON a.nationkey = b.nationkey" +
                            " AND a.mktsegment = b.mktsegment",
                    joinDistributionType);

            assertRowFiltering(
                    "SELECT * FROM (" +
                            "SELECT a.* FROM customer a INNER JOIN customer b ON a.mktsegment = b.mktsegment AND a.custkey = b.custkey) c" +
                            " INNER JOIN nation on c.nationkey = nation.nationkey AND  nation.name IN ('ALGERIA')",
                    joinDistributionType);
        }
    }

    @Test
    @Timeout(30)
    public void testIsNotDistinctFromStructuralValuesWithNulls()
    {
        // structural values containing nulls or NaN are not equal to themselves, but IS NOT DISTINCT FROM matches them
        try (TestTable table = newTrinoTable(
                "test_not_distinct_structural",
                "(id integer, r row(x integer), a array(integer), m map(integer, integer), d array(double))",
                ImmutableList.of(
                        "1, ROW(1), ARRAY[1], MAP(ARRAY[1], ARRAY[1]), ARRAY[1e0]",
                        "2, ROW(NULL), ARRAY[NULL], MAP(ARRAY[1], ARRAY[NULL]), ARRAY[nan()]",
                        "3, ROW(NULL), ARRAY[NULL], MAP(ARRAY[1], ARRAY[NULL]), ARRAY[nan()]"))) {
            for (JoinDistributionType joinDistributionType : JoinDistributionType.values()) {
                Session session = dynamicRowFiltering(joinDistributionType);
                for (String column : ImmutableList.of("r", "a", "m", "d")) {
                    assertThat(query(session, "SELECT count(*) FROM %s WHERE %s IS NOT DISTINCT FROM (SELECT %s FROM %s WHERE id = 3)".formatted(table.getName(), column, column, table.getName())))
                            .matches("VALUES BIGINT '2'");
                }
            }
        }
    }

    protected void assertRowFiltering(@Language("SQL") String sql, JoinDistributionType joinDistributionType, String tableName)
    {
        QueryRunner.MaterializedResultWithPlan rowFilteringResultWithQueryId = getDistributedQueryRunner().executeWithPlan(
                dynamicRowFiltering(joinDistributionType),
                sql);

        QueryRunner.MaterializedResultWithPlan noRowFilteringResultWithQueryId = getDistributedQueryRunner().executeWithPlan(
                noDynamicRowFiltering(joinDistributionType),
                sql);

        // ensure results are correct
        MaterializedResult expected = computeExpected(sql, rowFilteringResultWithQueryId.result().getTypes());
        assertEqualsIgnoreOrder(rowFilteringResultWithQueryId.result(), expected, "Rows for query [%s]".formatted(sql));
        assertEqualsIgnoreOrder(noRowFilteringResultWithQueryId.result(), expected, "Rows for query [%s]".formatted(sql));

        OperatorStats rowFilteringProbeStats = getScanFilterAndProjectOperatorStats(
                rowFilteringResultWithQueryId.queryId(),
                tableName);
        // input positions is same as physical input positions
        assertThat(rowFilteringProbeStats.getInputPositions())
                .isEqualTo(rowFilteringProbeStats.getPhysicalInputPositions());
        // output positions is less than input positions due to row filtering
        assertThat(rowFilteringProbeStats.getOutputPositions())
                .isLessThan(rowFilteringProbeStats.getInputPositions());

        OperatorStats noRowFilteringProbeStats = getScanFilterAndProjectOperatorStats(
                noRowFilteringResultWithQueryId.queryId(),
                tableName);
        assertThat(noRowFilteringProbeStats.getInputPositions())
                .isEqualTo(noRowFilteringProbeStats.getPhysicalInputPositions());
        assertThat(noRowFilteringProbeStats.getOutputPositions())
                .isEqualTo(noRowFilteringProbeStats.getInputPositions());
        // output positions is smaller in row filtering case than in no row filtering case
        assertThat(rowFilteringProbeStats.getOutputPositions())
                .isLessThan(noRowFilteringProbeStats.getOutputPositions());

        Map<String, Metric<?>> metrics = rowFilteringProbeStats.getMetrics().getMetrics();
        long filterOutputPositions = ((Count<?>) metrics.get(DYNAMIC_FILTER_OUTPUT_POSITIONS)).getTotal();
        assertThat(filterOutputPositions).isLessThan(rowFilteringProbeStats.getInputPositions());
        assertThat(((DurationTiming) metrics.get(DYNAMIC_FILTER_TIME)).getDuration())
                .isGreaterThan(Duration.ZERO);
    }

    private void assertRowFiltering(@Language("SQL") String sql, JoinDistributionType joinDistributionType)
    {
        assertRowFiltering(sql, joinDistributionType, "customer");
    }

    protected void assertNoRowFiltering(@Language("SQL") String sql, JoinDistributionType joinDistributionType, String tableName)
    {
        QueryRunner.MaterializedResultWithPlan rowFilteringResultWithQueryId = getDistributedQueryRunner().executeWithPlan(
                dynamicRowFiltering(joinDistributionType),
                sql);

        // ensure results are correct
        MaterializedResult expected = computeExpected(sql, rowFilteringResultWithQueryId.result().getTypes());
        assertEqualsIgnoreOrder(rowFilteringResultWithQueryId.result(), expected, "Rows for query [%s]".formatted(sql));

        OperatorStats rowFilteringProbeStats = getScanFilterAndProjectOperatorStats(
                rowFilteringResultWithQueryId.queryId(),
                tableName);
        // input positions is equal to physical input positions due to no row filtering
        assertThat(rowFilteringProbeStats.getInputPositions())
                .isEqualTo(rowFilteringProbeStats.getPhysicalInputPositions());

        Map<String, Metric<?>> metrics = rowFilteringProbeStats.getMetrics().getMetrics();
        long filterInputPositions = ((Count<?>) metrics.get(DYNAMIC_FILTER_OUTPUT_POSITIONS)).getTotal();
        assertThat(rowFilteringProbeStats.getOutputPositions()).isEqualTo(filterInputPositions);
        assertThat(((DurationTiming) metrics.get(DYNAMIC_FILTER_TIME)).getDuration())
                .isGreaterThan(Duration.ZERO);
    }

    private void assertNoRowFiltering(@Language("SQL") String sql, JoinDistributionType joinDistributionType)
    {
        assertNoRowFiltering(sql, joinDistributionType, "customer");
    }

    private OperatorStats getScanFilterAndProjectOperatorStats(QueryId queryId, String tableName)
    {
        Set<PlanNodeId> candidateNodeIds = getDistributedQueryRunner().getCoordinator().getQueryManager().getFullQueryInfo(queryId)
                .getStages().orElseThrow().getStages().stream()
                .map(stage -> stage.plan())
                .filter(Objects::nonNull)
                .flatMap(fragment -> PlanNodeSearcher.searchFrom(fragment.getRoot())
                        .where(node -> getScanFilterAndProjectTableScan(node)
                                .filter(scan -> getSchemaTableName(scan.getTable().connectorHandle())
                                        .equals(new SchemaTableName("tpch", tableName)))
                                .isPresent())
                        .findAll().stream()
                        .map(PlanNode::getId))
                .collect(toImmutableSet());

        // More than one ScanFilterAndProjectOperator summary can match the table; only the one that
        // received the dynamic filter records its filtering time.
        List<OperatorStats> candidates = getDistributedQueryRunner().getCoordinator().getQueryManager().getFullQueryInfo(queryId)
                .getQueryStats().getOperatorSummaries().stream()
                .filter(summary -> candidateNodeIds.contains(summary.getPlanNodeId()))
                .filter(summary -> summary.getOperatorType().equals("ScanFilterAndProjectOperator"))
                .toList();
        return candidates.stream()
                .filter(summary -> summary.getMetrics().getMetrics().containsKey(DYNAMIC_FILTER_TIME))
                .findFirst()
                .orElseGet(() -> candidates.stream()
                        .max(Comparator.comparingLong(OperatorStats::getOutputPositions))
                        .orElseThrow());
    }

    private Session dynamicRowFiltering(JoinDistributionType distributionType)
    {
        return Session.builder(noJoinReordering(distributionType))
                .setSystemProperty(ENABLE_DYNAMIC_ROW_FILTERING, "true")
                .setSystemProperty(DYNAMIC_ROW_FILTERING_SELECTIVITY_THRESHOLD, "1")
                .build();
    }

    private Session noDynamicRowFiltering(JoinDistributionType distributionType)
    {
        return Session.builder(noJoinReordering(distributionType))
                .setSystemProperty(ENABLE_DYNAMIC_ROW_FILTERING, "false")
                .build();
    }
}
