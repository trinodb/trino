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
package io.trino.plugin.databricks;

import com.google.common.collect.ImmutableMap;
import com.google.inject.util.Modules;
import io.trino.plugin.jdbc.ConnectionFactory;
import io.trino.plugin.jdbc.DriverConnectionFactory;
import io.trino.plugin.jdbc.ForBaseJdbc;
import io.trino.plugin.jdbc.JdbcPlugin;
import io.trino.plugin.jdbc.credential.EmptyCredentialProvider;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import org.h2.Driver;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;

import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.node;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs the connector on an H2 database in place of a SQL warehouse, to verify which operations the
 * connector pushes down and that the SQL it generates gives the results Trino computes itself.
 * It says nothing about the Databricks JDBC driver or the SQL warehouse: that is what
 * {@link TestDatabricksConnectorTest} is for.
 */
final class TestDatabricksPushdown
        extends AbstractTestQueryFramework
{
    // MySQL mode for identifiers quoted with backticks
    private static final String URL = "jdbc:h2:mem:databricks_pushdown;MODE=MySQL;DATABASE_TO_UPPER=FALSE;DB_CLOSE_DELAY=-1";

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        try (Connection connection = new Driver().connect(URL, new Properties());
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA sales");
            statement.execute("CREATE TABLE sales.orders (id BIGINT, customer_id INTEGER, status VARCHAR(20), total DECIMAL(10, 2), rating DOUBLE PRECISION, ordered DATE, created TIMESTAMP(6), code CHAR(3), `select` INTEGER)");
            statement.execute(
                    """
                    INSERT INTO sales.orders VALUES
                        (1, 10, 'open', 12.50, 4.5, DATE '2024-03-01', TIMESTAMP '2024-02-01 10:15:30.123456', 'a', 1),
                        (2, 10, 'Open', 0.00, 1.0, DATE '2024-03-02', TIMESTAMP '2024-02-02 00:00:00', 'b', 2),
                        (3, 20, 'closed', 99.99, NULL, NULL, TIMESTAMP '2024-02-03 23:59:59.999999', 'a', 3),
                        (4, 30, 'open', 1.25, 2.0, DATE '2024-03-04', NULL, NULL, 4),
                        (5, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
                    """);
            statement.execute("CREATE TABLE sales.customers (id INTEGER, name VARCHAR(50))");
            statement.execute("INSERT INTO sales.customers VALUES (10, 'alice'), (20, 'bob'), (40, 'carol')");
            statement.execute("CREATE VIEW sales.open_orders AS SELECT id, total FROM sales.orders WHERE status = 'open'");
        }
        catch (SQLException e) {
            throw new RuntimeException(e);
        }

        ConnectionFactory h2 = DriverConnectionFactory.builder(new Driver(), URL, new EmptyCredentialProvider()).build();
        return DatabricksQueryRunner.createQueryRunner(
                new JdbcPlugin("databricks", () -> Modules.override(new DatabricksClientModule())
                        .with(binder -> binder.bind(ConnectionFactory.class).annotatedWith(ForBaseJdbc.class).toInstance(h2))),
                "sales",
                ImmutableMap.of(
                        "connection-url", "jdbc:databricks://example.cloud.databricks.com:443;httpPath=/sql/1.0/warehouses/0123456789abcdef",
                        "join-pushdown.enabled", "true"));
    }

    @Test
    void testMetadata()
    {
        assertThat(computeActual("SHOW SCHEMAS").getOnlyColumnAsSet()).contains("sales");
        assertThat(computeActual("SHOW TABLES").getOnlyColumnAsSet()).containsExactlyInAnyOrder("orders", "customers", "open_orders");
        assertThat(query("SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = 'sales' AND table_name = 'orders'"))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            ('id', 'bigint'), ('customer_id', 'integer'), ('status', 'varchar'), ('total', 'decimal(10,2)'), ('rating', 'double'),
                            ('ordered', 'date'), ('created', 'timestamp(6) with time zone'), ('code', 'varchar'), ('select', 'integer')
                        """);
        assertThat(query("SELECT id, total FROM open_orders")).matches("VALUES (BIGINT '1', CAST(12.50 AS decimal(10, 2))), (4, 1.25)");
    }

    @Test
    void testPredicatePushdown()
    {
        assertThat(query("SELECT id FROM orders WHERE customer_id = 10")).isFullyPushedDown();
        assertThat(query("SELECT id FROM orders WHERE total BETWEEN 1 AND 50")).isFullyPushedDown();
        // strings compare by code point in Databricks, like in Trino
        assertThat(query("SELECT id FROM orders WHERE status = 'open'")).matches("VALUES BIGINT '1', 4").isFullyPushedDown();
        assertThat(query("SELECT id FROM orders WHERE status > 'b'")).isFullyPushedDown();
        assertThat(query("SELECT id FROM orders WHERE ordered >= DATE '2024-03-02'")).matches("VALUES BIGINT '2', 4").isFullyPushedDown();
        assertThat(query("SELECT id FROM orders WHERE \"select\" IN (1, 3)")).matches("VALUES BIGINT '1', 3").isFullyPushedDown();
        assertThat(query("SELECT id FROM orders WHERE rating IS NULL")).isFullyPushedDown();
    }

    @Test
    void testExpressionPushdown()
    {
        assertThat(query("SELECT id FROM orders WHERE customer_id = \"select\" OR status IS NULL")).matches("VALUES BIGINT '5'").isFullyPushedDown();
        assertThat(query("SELECT id FROM orders WHERE customer_id <> \"select\" AND NOT (customer_id > \"select\")")).isFullyPushedDown();
        // a comparison that needs a cast stays in Trino
        assertThat(query("SELECT id FROM orders WHERE id > customer_id")).isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT id FROM orders WHERE customer_id IN (\"select\", 10)")).matches("VALUES BIGINT '1', 2").isFullyPushedDown();
        assertThat(query("SELECT id FROM orders WHERE nullif(customer_id, 10) IS NULL")).isFullyPushedDown();
        assertThat(query("SELECT id FROM orders WHERE status = 'open' OR customer_id = 20 OR total = 0.00")).matches("VALUES BIGINT '1', 2, 3, 4").isFullyPushedDown();
        // not rewritten for Databricks, so Trino evaluates it
        assertThat(query("SELECT id FROM orders WHERE status LIKE 'o%'")).matches("VALUES BIGINT '1', 4").isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT id FROM orders WHERE customer_id + 1 = 11")).isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT id FROM orders WHERE coalesce(customer_id, \"select\") = 10")).isNotFullyPushedDown(FilterNode.class);
    }

    @Test
    void testLimitAndTopNPushdown()
    {
        assertThat(query("SELECT id FROM orders LIMIT 2")).skipResultsCorrectnessCheckForPushdown().isFullyPushedDown();
        assertThat(query("SELECT id FROM orders ORDER BY total DESC NULLS LAST LIMIT 2")).ordered().matches("VALUES BIGINT '3', 1").isFullyPushedDown();
        assertThat(query("SELECT id FROM orders ORDER BY status, id LIMIT 3")).ordered().matches("VALUES BIGINT '2', 3, 1").isFullyPushedDown();
    }

    @Test
    void testAggregationPushdown()
    {
        assertThat(query("SELECT count(*) FROM orders")).isFullyPushedDown();
        assertThat(query("SELECT status, count(*), count(total), sum(total), min(total), max(ordered) FROM orders GROUP BY status")).isFullyPushedDown();
        assertThat(query("SELECT customer_id, avg(total), avg(rating), avg(id) FROM orders GROUP BY customer_id")).isFullyPushedDown();
        assertThat(query("SELECT customer_id, count(DISTINCT status) FROM orders GROUP BY customer_id")).isFullyPushedDown();
        assertThat(query("SELECT stddev(rating), stddev_pop(rating), variance(rating), var_pop(rating), covar_samp(rating, rating), corr(rating, rating) FROM orders")).isFullyPushedDown();
        assertThat(query("SELECT sum(total) FROM orders WHERE status = 'open'")).matches("VALUES CAST(13.75 AS decimal(38, 2))").isFullyPushedDown();
    }

    @Test
    void testJoinPushdown()
    {
        assertThat(query("SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer_id = c.id")).isFullyPushedDown();
        assertThat(query("SELECT o.id, c.name FROM orders o LEFT JOIN customers c ON o.customer_id = c.id")).isFullyPushedDown();
        assertThat(query("SELECT c.name, count(*) FROM orders o JOIN customers c ON o.customer_id = c.id GROUP BY c.name")).isFullyPushedDown();
    }

    @Test
    void testColumnReadAsTextIsNotPushedDown()
    {
        // CHAR is padded in Databricks, so its comparisons differ from those of the varchar Trino reads it as
        assertThat(query("SELECT id FROM orders WHERE code = 'a'")).matches("VALUES BIGINT '1', 3").isNotFullyPushedDown(FilterNode.class);
        assertThat(query("SELECT code, count(*) FROM orders GROUP BY code")).isNotFullyPushedDown(AggregationNode.class);
        assertThat(query("SELECT min(code) FROM orders")).isNotFullyPushedDown(AggregationNode.class);
        assertThat(query("SELECT id FROM orders ORDER BY code LIMIT 2")).isNotFullyPushedDown(TopNNode.class);
        assertThat(query("SELECT a.id FROM orders a JOIN orders b ON a.code = b.code"))
                .isNotFullyPushedDown(node(JoinNode.class, anyTree(node(TableScanNode.class)), anyTree(node(TableScanNode.class))));
    }

    @Test
    void testTimestamp()
    {
        assertThat(query("SELECT id FROM orders WHERE created = (SELECT created FROM orders WHERE id = 1)")).matches("VALUES BIGINT '1'");
        assertThat(query("SELECT count(*) FROM orders WHERE created < current_timestamp")).matches("VALUES BIGINT '3'").isFullyPushedDown();
    }

    @Test
    void testCrossCatalogJoin()
    {
        assertThat(query("SELECT n.name, c.name FROM tpch.tiny.nation n JOIN customers c ON n.nationkey = c.id"))
                .skippingTypesCheck()
                .matches("VALUES ('IRAN', 'alice'), ('SAUDI ARABIA', 'bob')");
    }

    @Test
    void testWritesAreDenied()
    {
        assertQueryFails("INSERT INTO customers VALUES (1, 'x')", "Access Denied: Cannot insert into table .*");
        assertQueryFails("DELETE FROM customers", "Access Denied: Cannot delete from table .*");
        assertQueryFails("CREATE TABLE t (a integer)", "Access Denied: Cannot create table .*");
        assertQueryFails("DROP TABLE customers", "Access Denied: Cannot drop table .*");
        assertQueryFails("CALL system.execute('DELETE FROM sales.customers')", "Access Denied: Cannot execute procedure .*");
    }
}
