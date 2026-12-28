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
package io.trino.plugin.cdata;

import cdata.jdbc.testing.TestingDriver;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.execution.QueryManager;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.server.BasicQueryInfo;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import org.h2.Driver;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLInvalidAuthorizationSpecException;
import java.sql.SQLTransientConnectionException;
import java.sql.Statement;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

import static com.google.common.base.Throwables.getStackTraceAsString;
import static io.trino.execution.QueryState.RUNNING;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.util.concurrent.Executors.newSingleThreadExecutor;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

/// Runs the connector against [TestingDriver]. All data is synthetic.
@Execution(SAME_THREAD) // TestingDriver state is shared
final class TestCDataConnector
        extends AbstractTestQueryFramework
{
    private static final String DATABASE = "connector";
    private static final String ACCESS_TOKEN = "test-access-token-value";
    private static final String RUNTIME_KEY = "test-runtime-key-value";

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        createTables();

        Session session = testSessionBuilder()
                .setCatalog("zendesk")
                .setSchema("zendesk")
                .build();
        QueryRunner queryRunner = DistributedQueryRunner.builder(session).build();
        try {
            queryRunner.installPlugin(new TpchPlugin());
            queryRunner.createCatalog("tpch", "tpch");

            queryRunner.installPlugin(new CDataPlugin());
            queryRunner.createCatalog("zendesk", "cdata", ImmutableMap.<String, String>builder()
                    .put("cdata.driver-class", "cdata.jdbc.testing.TestingDriver")
                    .put("connection-url", TestingDriver.URL_PREFIX + DATABASE)
                    .put("cdata.connection-properties", "OAuthAccessToken=" + ACCESS_TOKEN + ";OAuthRefreshToken=;RTK=" + RUNTIME_KEY)
                    .put("cdata.fetch-size", "500")
                    .put("cdata.query-timeout", "2m")
                    .put("case-insensitive-name-matching", "true")
                    .buildOrThrow());
            // same source, with the connector's pushdown switched off and unsupported types converted
            queryRunner.createCatalog("zendesk_plain", "cdata", ImmutableMap.<String, String>builder()
                    .put("cdata.driver-class", "cdata.jdbc.testing.TestingDriver")
                    .put("connection-url", TestingDriver.URL_PREFIX + DATABASE)
                    .put("cdata.predicate-pushdown.enabled", "false")
                    .put("cdata.limit-pushdown.enabled", "false")
                    .put("unsupported-type-handling", "CONVERT_TO_VARCHAR")
                    .put("case-insensitive-name-matching", "true")
                    .buildOrThrow());
            return queryRunner;
        }
        catch (Throwable e) {
            queryRunner.close();
            throw e;
        }
    }

    private static void createTables()
            throws SQLException
    {
        try (Connection connection = new Driver().connect("jdbc:h2:mem:" + DATABASE + ";DB_CLOSE_DELAY=-1", new Properties());
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE SCHEMA \"Zendesk\"");
            statement.execute(
                    """
                    CREATE TABLE "Zendesk"."Tickets" (
                        "Id" BIGINT PRIMARY KEY,
                        "Subject" VARCHAR(255),
                        "Status" VARCHAR(20),
                        "IsPublic" BOOLEAN,
                        "Followers" INTEGER,
                        "Score" DECIMAL(10, 2),
                        "Rating" DOUBLE PRECISION,
                        "DueDate" DATE,
                        "CreatedAt" TIMESTAMP(3),
                        "Attachment" VARBINARY(100),
                        "Custom Field" VARCHAR(50),
                        "Payload" JSON)
                    """);
            statement.execute(
                    """
                    INSERT INTO "Zendesk"."Tickets" VALUES
                        (1, 'Printer on fire', 'open', TRUE, 3, 12.50, 4.5, DATE '2024-03-01', TIMESTAMP '2024-02-01 10:15:30.123', X'CAFE', 'red', JSON '{"a": 1}'),
                        (2, 'Password reset', 'open', FALSE, 0, 0.00, 1.0, DATE '2024-03-02', TIMESTAMP '2024-02-02 00:00:00.000', NULL, 'blue', NULL),
                        (3, 'Invoice question', 'solved', TRUE, 1, 99.99, NULL, NULL, TIMESTAMP '2024-02-03 23:59:59.999', NULL, NULL, NULL),
                        (4, 'Upper case status', 'OPEN', TRUE, 7, 1.25, 2.0, DATE '2024-03-04', TIMESTAMP '2024-02-04 12:00:00.000', NULL, NULL, NULL),
                        (5, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
                    """);
            statement.execute("CREATE TABLE \"Zendesk\".\"Bad]Name\" (\"Id\" BIGINT)");
            statement.execute("CREATE ALIAS SLOW FOR \"cdata.jdbc.testing.TestingDriver.slow\"");
            statement.execute("CREATE VIEW \"Zendesk\".\"SlowTickets\" AS SELECT SLOW(X) AS \"Id\" FROM SYSTEM_RANGE(1, 10000)");
        }
    }

    @BeforeEach
    void resetDriver()
    {
        TestingDriver.reset();
    }

    @Test
    void testMetadataDiscovery()
    {
        assertThat(query("SHOW CATALOGS")).result().onlyColumnAsSet().contains("zendesk");
        assertThat(query("SHOW SCHEMAS FROM zendesk")).result().onlyColumnAsSet().contains("zendesk");
        assertThat(query("SHOW TABLES FROM zendesk.zendesk")).result().onlyColumnAsSet().contains("tickets", "slowtickets");
        assertThat(query("SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = 'zendesk' AND table_name = 'tickets'"))
                .skippingTypesCheck()
                .matches(
                        """
                        VALUES
                            ('id', 'bigint'),
                            ('subject', 'varchar'),
                            ('status', 'varchar'),
                            ('ispublic', 'boolean'),
                            ('followers', 'integer'),
                            ('score', 'decimal(10,2)'),
                            ('rating', 'double'),
                            ('duedate', 'date'),
                            ('createdat', 'timestamp(3)'),
                            ('attachment', 'varbinary'),
                            ('custom field', 'varchar')
                        """);
    }

    @Test
    void testUnsupportedTypes()
    {
        // ignored by default
        assertQueryFails("SELECT payload FROM tickets", ".*Column 'payload' cannot be resolved");
        // and readable as varchar on request
        assertThat(query("SELECT typeof(payload), payload FROM zendesk_plain.zendesk.tickets WHERE id = 1"))
                .matches("VALUES (VARCHAR 'varchar', VARCHAR '{\"a\":1}')");
    }

    @Test
    void testTypeMappingAndNulls()
    {
        assertThat(query("SELECT id, subject, status, ispublic, followers, score, rating, duedate, createdat, attachment, \"custom field\" FROM tickets WHERE id IN (1, 5)"))
                .matches(
                        """
                        VALUES
                            (BIGINT '1', VARCHAR 'Printer on fire', VARCHAR 'open', true, 3, CAST(12.50 AS decimal(10, 2)), DOUBLE '4.5',
                                DATE '2024-03-01', TIMESTAMP '2024-02-01 10:15:30.123', X'CAFE', VARCHAR 'red'),
                            (BIGINT '5', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
                        """);
        assertThat(query("SELECT count(*) FROM tickets WHERE status IS NULL")).matches("VALUES BIGINT '1'");
    }

    @Test
    void testPredicatePushdown()
    {
        assertThat(query("SELECT subject FROM tickets WHERE id = 2")).isFullyPushedDown();
        assertThat(query("SELECT id FROM tickets WHERE followers > 0 AND ispublic")).isFullyPushedDown();
        assertThat(query("SELECT id FROM tickets WHERE score >= 12.50")).isFullyPushedDown();
        assertThat(query("SELECT id FROM tickets WHERE id IN (1, 3) AND status IS NULL")).isFullyPushedDown();

        // equality on character columns is sent to the driver, and checked again by Trino in case the driver compares case-insensitively
        TestingDriver.reset();
        assertThat(query("SELECT id FROM tickets WHERE status = 'open'"))
                .isNotFullyPushedDown(FilterNode.class)
                .matches("VALUES BIGINT '1', BIGINT '2'");
        assertThat(TestingDriver.preparedSql()).contains("SELECT [Id], [Status] FROM [CONNECTOR].[Zendesk].[Tickets] WHERE [Status] = ?");

        // adjacent values and small ranges are sent as IN lists, since the driver only turns = and IN into API lookups
        for (String predicate : ImmutableList.of("id IN (2, 3)", "id BETWEEN 2 AND 3", "id > 1 AND id < 4")) {
            TestingDriver.reset();
            assertThat(query("SELECT subject FROM tickets WHERE " + predicate))
                    .isFullyPushedDown()
                    .matches("VALUES VARCHAR 'Password reset', VARCHAR 'Invoice question'");
            assertThat(TestingDriver.preparedSql()).contains("SELECT [Subject] FROM [CONNECTOR].[Zendesk].[Tickets] WHERE [Id] IN (?,?)");
        }
        // large and unbounded ranges stay ranges
        TestingDriver.reset();
        assertThat(query("SELECT id FROM tickets WHERE id BETWEEN 2 AND 1000")).isFullyPushedDown();
        assertThat(TestingDriver.preparedSql()).contains("SELECT [Id] FROM [CONNECTOR].[Zendesk].[Tickets] WHERE ([Id] >= ? AND [Id] <= ?)");
        TestingDriver.reset();
        assertThat(query("SELECT id FROM tickets WHERE id > 3")).isFullyPushedDown();
        assertThat(TestingDriver.preparedSql()).contains("SELECT [Id] FROM [CONNECTOR].[Zendesk].[Tickets] WHERE [Id] > ?");

        // not pushed down: ranges on character columns, floating point and temporal predicates
        for (String predicate : ImmutableList.of(
                "status > 'o'",
                "status <> 'open'",
                "rating > 1.5",
                "duedate = DATE '2024-03-01'",
                "createdat >= TIMESTAMP '2024-02-02 00:00:00.000'")) {
            TestingDriver.reset();
            assertThat(query("SELECT id FROM tickets WHERE " + predicate)).isNotFullyPushedDown(FilterNode.class);
            assertThat(TestingDriver.preparedSql()).isNotEmpty().noneMatch(sql -> sql.contains("WHERE"));
        }
        assertThat(query("SELECT id FROM tickets WHERE createdat >= TIMESTAMP '2024-02-02 00:00:00.000'")).matches("VALUES BIGINT '2', BIGINT '3', BIGINT '4'");
    }

    @Test
    void testPredicatePushdownDisabled()
    {
        assertThat(query("SELECT subject FROM zendesk_plain.zendesk.tickets WHERE id = 2"))
                .isNotFullyPushedDown(FilterNode.class)
                .matches("VALUES VARCHAR 'Password reset'");
        assertThat(TestingDriver.preparedSql()).isNotEmpty().noneMatch(sql -> sql.contains("WHERE"));
    }

    @Test
    void testProjectionPushdown()
    {
        assertThat(query("SELECT id, \"custom field\" FROM tickets WHERE id = 1")).matches("VALUES (BIGINT '1', VARCHAR 'red')");
        assertThat(lastSql()).startsWith("SELECT [Id], [Custom Field] FROM [CONNECTOR].[Zendesk].[Tickets]");
    }

    @Test
    void testLimit()
    {
        assertThat(query("SELECT id FROM tickets LIMIT 2")).result().rowCount().isEqualTo(2);
        assertThat(lastSql()).endsWith(" LIMIT 2");

        assertThat(query("SELECT id FROM tickets WHERE id > 1 LIMIT 3")).result().rowCount().isEqualTo(3);
        assertThat(lastSql()).contains("WHERE [Id] > ?").endsWith(" LIMIT 3");

        // a limit is not pushed below a predicate that Trino has to evaluate
        TestingDriver.reset();
        assertThat(query("SELECT id FROM tickets WHERE status = 'open' LIMIT 1")).result().rowCount().isEqualTo(1);
        assertThat(lastSql()).doesNotContain("LIMIT");

        TestingDriver.reset();
        assertThat(query("SELECT id FROM zendesk_plain.zendesk.tickets LIMIT 2")).result().rowCount().isEqualTo(2);
        assertThat(lastSql()).doesNotContain("LIMIT");
    }

    @Test
    void testAggregationOrderByAndJoinRunInTrino()
    {
        assertThat(query("SELECT status, count(*) FROM tickets GROUP BY status"))
                .matches("VALUES (VARCHAR 'open', BIGINT '2'), (VARCHAR 'solved', BIGINT '1'), (VARCHAR 'OPEN', BIGINT '1'), (NULL, BIGINT '1')");
        assertThat(lastSql()).doesNotContain("GROUP BY").doesNotContain("count");

        // only a count of all rows is pushed down, also together with a filter that the driver applies exactly
        assertThat(query("SELECT count(*) FROM tickets")).matches("VALUES BIGINT '5'");
        assertThat(lastSql()).contains("count(*)");
        assertThat(query("SELECT count(*) FROM tickets WHERE id > 2")).matches("VALUES BIGINT '3'");
        assertThat(lastSql()).contains("count(*)").contains("WHERE");
        // a filter on text is checked again by Trino, so the rows are needed
        assertThat(query("SELECT count(*) FROM tickets WHERE status = 'open'")).matches("VALUES BIGINT '2'");
        assertThat(lastSql()).doesNotContain("count");
        assertThat(query("SELECT count(status), max(id) FROM tickets")).matches("VALUES (BIGINT '4', BIGINT '5')");
        assertThat(lastSql()).doesNotContain("count").doesNotContain("max");

        assertThat(query("SELECT id FROM tickets ORDER BY id DESC LIMIT 2")).ordered().matches("VALUES BIGINT '5', BIGINT '4'");
        assertThat(lastSql()).doesNotContain("ORDER BY").doesNotContain("LIMIT");

        // federated with another catalog
        assertThat(query("SELECT t.id, n.name FROM tickets t JOIN tpch.tiny.nation n ON t.id = n.nationkey WHERE t.id <= 2"))
                .matches("VALUES (BIGINT '1', CAST('ARGENTINA' AS varchar(25))), (BIGINT '2', CAST('BRAZIL' AS varchar(25)))");
    }

    @Test
    void testIdentifierQuoting()
    {
        assertQueryFails("SELECT * FROM \"bad]name\"", "Identifiers containing ']' are not supported: Bad]Name");
    }

    @Test
    void testWritesAreRejected()
    {
        assertQueryFails("INSERT INTO tickets (id) VALUES (6)", "Access Denied: Cannot insert into table zendesk.tickets");
        assertQueryFails("UPDATE tickets SET status = 'closed' WHERE id = 1", "Access Denied: Cannot update columns .*");
        assertQueryFails("DELETE FROM tickets WHERE id = 1", "Access Denied: Cannot delete from table zendesk.tickets");
        assertQueryFails("TRUNCATE TABLE tickets", "Access Denied: .*");
        assertQueryFails("CREATE TABLE new_table (id bigint)", "Access Denied: Cannot create table zendesk.new_table");
        assertQueryFails("CREATE TABLE new_table AS SELECT * FROM tickets", "Access Denied: Cannot create table zendesk.new_table");
        assertQueryFails("DROP TABLE tickets", "Access Denied: Cannot drop table zendesk.tickets");
        assertQueryFails("ALTER TABLE tickets ADD COLUMN extra bigint", "Access Denied: Cannot add a column to table zendesk.tickets");
        assertQueryFails("CREATE SCHEMA zendesk.new_schema", "Access Denied: .*");
        assertQueryFails("CALL system.execute('DELETE FROM \"Zendesk\".\"Tickets\"')", "Access Denied: .*");
        assertQueryFails("SELECT * FROM TABLE(system.query(query => 'SELECT 1'))", ".*Table function 'system.query' not registered");

        assertThat(query("SELECT count(*) FROM tickets")).matches("VALUES BIGINT '5'");
    }

    @Test
    void testConnectionProperties()
    {
        assertQuerySucceeds("SELECT count(*) FROM tickets");
        // secrets reach the driver as connection properties, and empty ones are left out
        assertThat(TestingDriver.lastConnectionProperties())
                .containsEntry("OAuthAccessToken", ACCESS_TOKEN)
                .containsEntry("RTK", RUNTIME_KEY)
                .doesNotContainKey("OAuthRefreshToken");
        assertThat(TestingDriver.lastFetchSize()).isEqualTo(500);
        assertThat(TestingDriver.lastQueryTimeout()).isEqualTo(120);
    }

    @Test
    void testAuthenticationFailureIsRedactedAndNotRetried()
    {
        // a single failure is injected, so the query would succeed if the connection attempt was retried
        TestingDriver.failNextConnections(ImmutableList.of(new SQLInvalidAuthorizationSpecException(
                "401 Unauthorized: token " + ACCESS_TOKEN + " rejected, RTK=" + RUNTIME_KEY,
                "28000",
                new RuntimeException("request header: Bearer " + ACCESS_TOKEN))));

        assertThatThrownBy(() -> computeActual("SELECT count(*) FROM tickets"))
                .hasMessageContaining("401 Unauthorized: token *** rejected, RTK=***")
                .satisfies(failure -> assertThat(getStackTraceAsString(failure)).doesNotContain(ACCESS_TOKEN).doesNotContain(RUNTIME_KEY));
    }

    @Test
    void testExpiredTokenFailsQueryAndConnectorRecovers()
    {
        TestingDriver.failNextConnections(ImmutableList.of(new SQLException("The OAuth access token has expired", "28000")));
        assertQueryFails("SELECT count(*) FROM tickets", ".*The OAuth access token has expired");

        // nothing is cached from the failed attempt
        assertThat(query("SELECT count(*) FROM tickets")).matches("VALUES BIGINT '5'");
    }

    @Test
    void testRateLimitIsRetriedWithBound()
    {
        TestingDriver.failNextConnections(Collections.nCopies(2, new SQLTransientConnectionException("429 Too Many Requests")));
        assertThat(query("SELECT count(*) FROM tickets")).matches("VALUES BIGINT '5'");

        TestingDriver.reset();
        TestingDriver.failNextConnections(Collections.nCopies(100, new SQLTransientConnectionException("429 Too Many Requests")));
        assertQueryFails("SELECT count(*) FROM tickets", ".*429 Too Many Requests");
        // base JDBC makes at most 5 attempts per metadata operation, so most of the injected failures are left
        assertThat(TestingDriver.connectionAttempts()).isBetween(5, 25);
    }

    @Test
    void testConnectionsAndStatementsAreClosed()
    {
        assertQuerySucceeds("SELECT * FROM tickets");
        assertQuerySucceeds("SELECT id FROM tickets WHERE status = 'open' LIMIT 1");
        assertQueryFails("SELECT * FROM \"bad]name\"", ".*");
        assertEventually(() -> {
            assertThat(TestingDriver.openStatements()).isEqualTo(0);
            assertThat(TestingDriver.openConnections()).isEqualTo(0);
        });
    }

    @Test
    void testQueryCancellation()
            throws Exception
    {
        QueryManager queryManager = getDistributedQueryRunner().getCoordinator().getQueryManager();
        try (ExecutorService executor = newSingleThreadExecutor()) {
            Future<?> future = executor.submit(() -> computeActual("SELECT count(*) FROM slowtickets"));
            assertEventually(() -> assertThat(TestingDriver.runningQueries()).isEqualTo(1));

            BasicQueryInfo running = queryManager.getQueries().stream()
                    .filter(info -> info.getState() == RUNNING)
                    .findFirst()
                    .orElseThrow();
            queryManager.cancelQuery(running.getQueryId());

            assertThatThrownBy(future::get).hasMessageContaining("Query was canceled");
        }
        assertEventually(() -> {
            assertThat(TestingDriver.cancelledStatements()).isGreaterThanOrEqualTo(1);
            assertThat(TestingDriver.runningQueries()).isEqualTo(0);
            assertThat(TestingDriver.openConnections()).isEqualTo(0);
        });
    }

    private static String lastSql()
    {
        return TestingDriver.preparedSql().getLast();
    }
}
