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
package io.trino.sql.planner.optimizations;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorTableHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.planner.assertions.PlanAssert;
import io.trino.sql.planner.assertions.PlanMatchPattern;
import io.trino.testing.PlanTester;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.Optional;
import java.util.function.Predicate;

import static io.trino.SystemSessionProperties.ALLOW_PUSHDOWN_INTO_CONNECTORS;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
final class TestMetadataQueryOptimizer
{
    private static final String MOCK_CATALOG = "mock_catalog";
    private static final String TEST_SCHEMA = "test_schema";
    private static final Session SESSION = testSessionBuilder().setCatalog(MOCK_CATALOG).setSchema(TEST_SCHEMA).build();

    private PlanTester planTester;

    @BeforeAll
    void setUp()
    {
        planTester = PlanTester.create(SESSION);
        planTester.createCatalog(
                MOCK_CATALOG,
                MockConnectorFactory.builder()
                        .withGetTableHandle((_, schemaTableName) -> new MockConnectorTableHandle(schemaTableName))
                        .withGetColumns(_ -> ImmutableList.of(
                                new ColumnMetadata("a", INTEGER),
                                new ColumnMetadata("b", INTEGER)))
                        // The returned handle is marked by its column list
                        .withApplyPartitionValuesScan((_, handle, columns) -> {
                            MockConnectorTableHandle table = (MockConnectorTableHandle) handle;
                            return Optional.of(new MockConnectorTableHandle(table.getTableName(), table.getConstraint(), Optional.of(ImmutableList.copyOf(columns))));
                        })
                        .build(),
                ImmutableMap.of());
    }

    @AfterAll
    void tearDown()
    {
        planTester.close();
        planTester = null;
    }

    @Test
    void testCardinalityInsensitiveAggregations()
    {
        assertPartitionValuesScan("SELECT min(a), max(a) FROM t");
        assertPartitionValuesScan("SELECT count(DISTINCT a) FROM t");
        assertPartitionValuesScan("SELECT approx_distinct(a) FROM t");
        assertPartitionValuesScan("SELECT DISTINCT a, b FROM t");
        assertPartitionValuesScan("SELECT a, count(DISTINCT b) FROM t GROUP BY a");
        assertPartitionValuesScan("SELECT max(a) FROM t WHERE a > 1");
    }

    @Test
    void testNotApplicable()
    {
        // sensitive to row count
        assertFullScan("SELECT count(*) FROM t");
        assertFullScan("SELECT sum(a) FROM t");
        assertFullScan("SELECT count(DISTINCT a), sum(b) FROM t");
        // the n-value overloads count duplicate rows
        assertFullScan("SELECT max(a, 2) FROM t");
        assertFullScan("SELECT min(a, 2) FROM t");
        // limit and non-deterministic filter change the row count
        assertFullScan("SELECT count(DISTINCT a) FROM (SELECT a FROM t LIMIT 5)");
        assertFullScan("SELECT max(a) FROM t WHERE random() < 0.5");
    }

    @Test
    void testPushdownDisabled()
    {
        Session session = Session.builder(SESSION)
                .setSystemProperty(ALLOW_PUSHDOWN_INTO_CONNECTORS, "false")
                .build();
        assertPlan(session, "SELECT max(a) FROM t", false);
    }

    private void assertPartitionValuesScan(@Language("SQL") String sql)
    {
        assertPlan(SESSION, sql, true);
    }

    private void assertFullScan(@Language("SQL") String sql)
    {
        assertPlan(SESSION, sql, false);
    }

    private void assertPlan(Session session, @Language("SQL") String sql, boolean partitionValuesScan)
    {
        Predicate<ConnectorTableHandle> expected = handle -> ((MockConnectorTableHandle) handle).getColumns().isPresent() == partitionValuesScan;
        PlanMatchPattern pattern = anyTree(tableScan(expected, TupleDomain.all(), ImmutableMap.of()));
        planTester.inTransaction(session, transactionSession -> {
            PlanAssert.assertPlan(
                    transactionSession,
                    planTester.getPlannerContext().getMetadata(),
                    planTester.getPlannerContext().getFunctionManager(),
                    planTester.getStatsCalculator(),
                    planTester.createPlan(transactionSession, sql),
                    pattern);
            return null;
        });
    }
}
