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
package io.trino.faulttolerant;

import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.execution.StageInfo;
import io.trino.plugin.blackhole.BlackHolePlugin;
import io.trino.plugin.memory.MemoryQueryRunner;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.testing.AbstractDistributedEngineOnlyQueries;
import io.trino.testing.FaultTolerantExecutionConnectorTestHelper;
import io.trino.testing.QueryFailedException;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.testing.Closeables.closeAllSuppress;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.FAULT_TOLERANT_EXECUTION_ADAPTIVE_JOIN_REORDERING_ENABLED;
import static io.trino.SystemSessionProperties.FAULT_TOLERANT_EXECUTION_ADAPTIVE_JOIN_REORDERING_MIN_SIZE_THRESHOLD;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.execution.StageState.ABORTED;
import static io.trino.execution.scheduler.faulttolerant.EventDrivenFaultTolerantQueryScheduler.NO_FINAL_TASK_INFO_CHECK_INTERVAL;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestDistributedFaultTolerantEngineOnlyQueries
        extends AbstractDistributedEngineOnlyQueries
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        QueryRunner queryRunner = MemoryQueryRunner.builder()
                .setExtraProperties(FaultTolerantExecutionConnectorTestHelper.getExtraProperties())
                .withExchange("filesystem")
                .setInitialTables(REQUIRED_TPCH_TABLES)
                .build();

        queryRunner.getCoordinator().getSessionPropertyManager().addSystemSessionProperties(TEST_SYSTEM_PROPERTIES);
        try {
            queryRunner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                    .withSessionProperties(TEST_CATALOG_PROPERTIES)
                    .build()));
            queryRunner.createCatalog(TESTING_CATALOG, "mock");
            queryRunner.installPlugin(new BlackHolePlugin());
            queryRunner.createCatalog("blackhole", "blackhole");
        }
        catch (RuntimeException e) {
            throw closeAllSuppress(e, queryRunner);
        }
        return queryRunner;
    }

    @Override
    @Test
    @Disabled
    public void testExplainAnalyzeVerbose()
    {
        // Spooling exchange does not prove output buffer utilization histogram
    }

    @Test
    @Override
    @Disabled
    public void testSelectiveLimit()
    {
        // FTE mode does not terminate query when limit is reached
    }

    @Test
    public void testIssue18383()
    {
        String tableName = "test_issue_18383_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (id VARCHAR)");

        assertQueryReturnsEmptyResult(
                """
                WITH
                t1 AS (
                    SELECT NULL AS address_id FROM %s i1
                        INNER JOIN %s i2 ON i1.id = i2.id),
                t2 AS (
                    SELECT id AS address_id FROM %s
                    UNION
                    SELECT * FROM t1)
                SELECT * FROM t2
                    INNER JOIN %s i ON i.id = t2.address_id
                """.formatted(tableName, tableName, tableName, tableName));

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testIssue25080()
    {
        // regression test for verifying logic for catching queries with taks missing final info works correctly.
        // https://github.com/trinodb/trino/pull/25080
        assertUpdate(
                """
                CREATE TABLE blackhole.default.fast (dummy BIGINT)
                WITH (split_count = 1,
                      pages_per_split = 1,
                      rows_per_page = 1)
                """);
        assertUpdate(
                """
                CREATE TABLE blackhole.default.delay (dummy BIGINT)
                WITH (split_count = 1,
                      pages_per_split = 1,
                      rows_per_page = 1,
                      page_processing_delay = '%ss')
                """.formatted(((int) NO_FINAL_TASK_INFO_CHECK_INTERVAL.getValue(SECONDS)) + 5));
        assertThat(query("SELECT * FROM blackhole.default.delay UNION ALL SELECT * FROM blackhole.default.fast"))
                .succeeds()
                .matches("VALUES BIGINT '0', BIGINT '0'");
    }

    @Test
    public void testAdaptiveJoinReorderingWithUnionBranchesInDifferentColumnOrder()
    {
        assertQuery(
                adaptiveJoinReorderingSession(),
                """
                SELECT count(*), sum(x.v), sum(length(x.c))
                FROM (SELECT nationkey AS k FROM nation WHERE regionkey = 0) s
                JOIN (
                    SELECT nationkey AS k, custkey AS v, comment AS c FROM customer
                    UNION ALL
                    SELECT nationkey AS k, suppkey AS v, comment AS c FROM supplier) x
                ON s.k = x.k
                """,
                "VALUES (323, 231668, 22803)");
        assertQuery(
                adaptiveJoinReorderingSession(),
                """
                SELECT count(*), sum(s.v), sum(length(s.c)), sum(length(x.comment))
                FROM (
                    SELECT nationkey AS k, custkey AS v, comment AS c FROM customer WHERE custkey < 40
                    UNION ALL
                    SELECT nationkey AS k, suppkey AS v, comment AS c FROM supplier WHERE suppkey < 40) s
                JOIN customer x ON s.k = x.nationkey
                """,
                "VALUES (4766, 95759, 316087, 348135)");
    }

    @Test
    public void testAdaptiveJoinReorderingBelowAggregation()
    {
        assertQuery(
                adaptiveJoinReorderingSession(),
                """
                SELECT count(*), sum(line_count)
                FROM (
                    SELECT a.suppkey, a.partkey, count(*) line_count
                    FROM (SELECT suppkey, partkey FROM lineitem WHERE orderkey % 8 = 0 GROUP BY suppkey, partkey) a
                    JOIN lineitem l ON a.suppkey = l.suppkey AND a.partkey = l.partkey
                    GROUP BY a.suppkey, a.partkey)
                """,
                "VALUES (4857, 39316)");
    }

    @Test
    public void testAdaptiveJoinReorderingBelowWindow()
    {
        assertQuery(
                adaptiveJoinReorderingSession(),
                """
                SELECT count(*), sum(row_number)
                FROM (
                    SELECT row_number() OVER (PARTITION BY a.custkey ORDER BY b.orderkey) row_number
                    FROM (SELECT custkey FROM orders GROUP BY custkey) a
                    JOIN orders b ON a.custkey = b.custkey)
                """,
                "VALUES (15000, 139210)");
    }

    @Test
    public void testAdaptiveJoinReorderingWithProbePartitionedInAnotherKeyOrder()
    {
        assertQuery(
                adaptiveJoinReorderingSession(),
                """
                SELECT count(*), sum(a.line_count), sum(length(l.comment))
                FROM (SELECT suppkey, partkey, count(*) line_count FROM lineitem GROUP BY suppkey, partkey) a
                JOIN lineitem l ON a.partkey = l.partkey AND a.suppkey = l.suppkey
                """,
                "VALUES (60175, 511733, 1598371)");
    }

    private Session adaptiveJoinReorderingSession()
    {
        return Session.builder(getSession())
                .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                .setSystemProperty(JOIN_REORDERING_STRATEGY, "NONE")
                .setSystemProperty(TASK_CONCURRENCY, "4")
                .setSystemProperty(JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT, "0")
                .setSystemProperty(ENABLE_DYNAMIC_FILTERING, "false")
                .setSystemProperty(FAULT_TOLERANT_EXECUTION_ADAPTIVE_JOIN_REORDERING_ENABLED, "true")
                .setSystemProperty(FAULT_TOLERANT_EXECUTION_ADAPTIVE_JOIN_REORDERING_MIN_SIZE_THRESHOLD, "0B")
                .build();
    }

    @Test
    public void testGroupingSetsWithEmptySetOverTableWithoutSplits()
    {
        String tableName = "blackhole.default.no_splits_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (dummy BIGINT) WITH (split_count = 0)");
        assertThat(query("SELECT dummy, count(*) FROM " + tableName + " GROUP BY GROUPING SETS ((dummy), ())"))
                .matches("VALUES (CAST(NULL AS BIGINT), BIGINT '0')");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testTablesOfStageWhichWasNotCreated()
    {
        // the stage which scans nation is not created, as the stage it reads the other side of the join from fails
        Session session = Session.builder(getSession())
                .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                .setSystemProperty(JOIN_REORDERING_STRATEGY, "NONE")
                .build();
        assertThatThrownBy(() -> getQueryRunner().execute(
                session,
                "SELECT count(*) FROM nation n JOIN (SELECT regionkey / (regionkey - regionkey) AS regionkey FROM region) r ON n.regionkey = r.regionkey"))
                .isInstanceOfSatisfying(QueryFailedException.class, exception -> {
                    List<StageInfo> stages = getDistributedQueryRunner().getCoordinator().getQueryManager().getFullQueryInfo(exception.getQueryId())
                            .getStages().orElseThrow()
                            .getStages();
                    assertThat(stages).anyMatch(stage -> stage.state() == ABORTED && stage.tasks().isEmpty() && !stage.tables().isEmpty());
                    assertThat(stages).allSatisfy(stage -> assertThat(stage.tables().keySet()).isEqualTo(
                            searchFrom(stage.plan().getRoot())
                                    .where(TableScanNode.class::isInstance)
                                    .findAll().stream()
                                    .map(PlanNode::getId)
                                    .collect(toImmutableSet())));
                });
    }
}
