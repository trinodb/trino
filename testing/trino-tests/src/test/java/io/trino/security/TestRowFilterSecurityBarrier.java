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
package io.trino.security;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableMultiset;
import com.google.common.collect.Multiset;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.StringResponseHandler.StringResponse;
import io.airlift.http.client.jetty.JettyHttpClient;
import io.airlift.json.JsonCodec;
import io.trino.Session;
import io.trino.client.StatementStats;
import io.trino.dispatcher.DispatchQuery;
import io.trino.metadata.QualifiedObjectName;
import io.trino.plugin.iceberg.IcebergPlugin;
import io.trino.spi.QueryId;
import io.trino.spi.security.Identity;
import io.trino.spi.security.ViewExpression;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.testing.tpch.IndexedTpchPlugin;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.MatchResult;
import java.util.regex.Pattern;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.http.client.Request.Builder.prepareGet;
import static io.airlift.http.client.StringResponseHandler.createStringResponseHandler;
import static io.trino.SystemSessionProperties.ADAPTIVE_FILTER_REORDERING_ENABLED;
import static io.trino.SystemSessionProperties.ALLOW_UNSAFE_PUSHDOWN;
import static io.trino.SystemSessionProperties.COLUMNAR_FILTER_EVALUATION_ENABLED;
import static io.trino.execution.v2.V2SessionProperties.V2_CONTROL_PLANE_ENABLED;
import static io.trino.execution.v2.V2SessionProperties.V2_CONTROL_PLANE_STRICT;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.sql.planner.v2.V2OptimizerSessionProperties.V2_OPTIMIZER_ENABLED;
import static io.trino.sql.planner.v2.V2OptimizerSessionProperties.V2_OPTIMIZER_ROW_FILTER_SECURITY_BARRIER_ENABLED;
import static io.trino.testing.AbstractTestIndexedQueries.INDEX_SPEC;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.nio.file.Files.createTempDirectory;
import static java.util.stream.Collectors.toList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.SoftAssertions.assertSoftly;

/**
 * Checks that a query of a table with a row filter tells nothing about the rows that the filter hides.
 * <p>
 * The schema {@code complete} has all rows, and the schema {@code visible} has only those that the row filters select.
 * So a query must return the same rows, or fail with the same error, for a restricted user of the complete tables as for
 * an unrestricted user of the visible ones.
 */
final class TestRowFilterSecurityBarrier
        extends AbstractTestQueryFramework
{
    private static final String ADMIN = "admin";
    // Sees the rows of one tenant
    private static final String TENANT = "tenant";
    // Sees the same rows, which a subquery in the row filter selects
    private static final String GRANTEE = "grantee";
    // Sees the rows of one tenant in a view
    private static final String VIEWER = "viewer";

    // Each of these fails for the hidden rows, and for none of the visible ones
    private static final List<String> FAILING_PREDICATES = ImmutableList.of(
            // Arithmetic
            "1 / (secret - 42) = 0",
            "1 % (secret - 42) = 1",
            "big + 1 > 0",
            "big * 999999999999 >= 0",
            "CAST(big AS integer) >= 0",
            "amount * 10 > 0",
            // Conversions
            "CAST(text AS integer) >= 0",
            "CAST(text AS bigint) BETWEEN 0 AND 100",
            "CAST(nested.value AS integer) IN (1, 2, 3)",
            "CAST(day AS date) > DATE '2020-01-01'",
            "date_parse(day, '%Y-%m-%d') > TIMESTAMP '2020-01-01 00:00:00'",
            "json_parse(document) IS NOT NULL",
            // Subscripts
            "elements[position] > 0",
            "element_at(elements, position - 42) IS NULL",
            "labels[label] = 1",
            // Patterns
            "regexp_like(text, pattern)",
            "text LIKE '1%' ESCAPE escape_character",
            // Conditional expressions, which the query itself guards in the wrong way
            "CASE WHEN secret = 42 THEN 1 / (secret - 42) ELSE 1 END = 1",
            "IF(text = 'classified', CAST(text AS integer), 0) = 0",
            "COALESCE(1 / (secret - 42), 0) = 0",
            "NULLIF(1 / (secret - 42), 1) IS NOT NULL",
            "IF(secret = 42, CAST(fail('hidden row') AS boolean), true)",
            "any_match(elements, element -> element / (secret - 42) = 0)",
            // Terms that could be evaluated in any order
            "secret = 42 AND 1 / (secret - 42) = 0",
            "1 / (secret - 42) = 0 AND secret > 10",
            "secret < 10 OR 1 / (secret - 42) = 0",
            "1 / (secret - 42) = 0 OR text = '11'",
            "text <> '11' AND CAST(text AS integer) >= 0 AND 1 / (secret - 42) = 0",
            "NOT (secret > 10 AND 1 / (secret - 42) > 0)");

    private static final String FAILING_FOR_VISIBLE_ROWS = "SELECT id FROM items WHERE 1 / ((secret - 42) * (secret - 7)) = 0";

    private static final List<String> FAILING_QUERIES = ImmutableList.<String>builder()
            .addAll(FAILING_PREDICATES.stream()
                    .map("SELECT id FROM items WHERE %s"::formatted)
                    .collect(toImmutableList()))
            .add(
                    // Projections
                    "SELECT 1 / (secret - 42), CAST(text AS integer), elements[position] FROM items",
                    "SELECT id, CAST(text AS integer) number FROM items ORDER BY number, id LIMIT 5",
                    "SELECT id FROM (SELECT id, CAST(text AS integer) number FROM items) WHERE number > 30",
                    "SELECT number FROM (SELECT DISTINCT text number FROM items) WHERE CAST(number AS integer) > 0",
                    // Aggregations
                    "SELECT secret, sum(1 / (secret - 42)) FROM items GROUP BY secret",
                    "SELECT CAST(text AS integer), count(*) FROM items GROUP BY CAST(text AS integer)",
                    "SELECT sum(big) FROM items",
                    "SELECT count(*) FILTER (WHERE 1 / (secret - 42) = 0), count(DISTINCT CAST(text AS integer)) FROM items",
                    "SELECT secret, count(*) FROM items GROUP BY secret HAVING 1 / (secret - 42) = 0",
                    "SELECT text, max(secret) FROM items GROUP BY text HAVING 1 / (max(secret) - 42) = 0",
                    // Window functions
                    "SELECT * FROM (SELECT id, secret, row_number() OVER (PARTITION BY secret ORDER BY id) position FROM items) WHERE position = 1 AND 1 / (secret - 42) = 0",
                    "SELECT id, sum(big) OVER (PARTITION BY text) FROM items",
                    // Unnest
                    "SELECT id, element FROM items CROSS JOIN UNNEST(elements) t(element) WHERE element / (secret - 42) = 0",
                    "SELECT id, element FROM items CROSS JOIN UNNEST(sequence(1, elements[position])) t(element)",
                    // Set operations
                    "SELECT id FROM items WHERE secret = 1 UNION ALL SELECT CAST(text AS bigint) FROM items",
                    "SELECT CAST(text AS bigint) FROM items INTERSECT SELECT id FROM numbers",
                    "SELECT CAST(text AS bigint) FROM items EXCEPT SELECT id FROM numbers WHERE id > 5",
                    // Subqueries
                    "SELECT id FROM numbers WHERE id = (SELECT secret FROM items WHERE secret = 42)",
                    "SELECT id FROM numbers WHERE id = (SELECT min(CAST(text AS integer)) FROM items)",
                    "SELECT id FROM numbers n WHERE EXISTS (SELECT 1 FROM items i WHERE i.secret = n.id + 2 AND 1 / (i.secret - 42) = 0)",
                    "SELECT id FROM numbers n WHERE EXISTS (SELECT 1 FROM items i WHERE CAST(i.text AS integer) = n.id)",
                    "SELECT id FROM numbers n WHERE NOT EXISTS (SELECT 1 FROM items i WHERE CAST(i.text AS integer) = n.id)",
                    "SELECT id, (SELECT max(CAST(i.text AS integer)) FROM items i WHERE i.secret <= n.id + 2) FROM numbers n",
                    "SELECT id FROM items i WHERE EXISTS (SELECT 1 FROM numbers n WHERE n.id = 1 / (i.secret - 42))",
                    "SELECT id, (SELECT count(*) FROM numbers n WHERE n.id = 1 / (i.secret - 42)) FROM items i",
                    "SELECT id FROM items WHERE 1 / (secret - 42) IN (SELECT id FROM numbers)",
                    "SELECT id FROM items WHERE CAST(text AS bigint) NOT IN (SELECT id FROM numbers WHERE id < 30)",
                    // Joins, whose dynamic filters can be for an expression as well
                    "SELECT i.id, n.id FROM items i JOIN numbers n ON CAST(i.text AS bigint) = n.id",
                    "SELECT i.id, n.id FROM items i JOIN (SELECT id FROM numbers WHERE id < 3) n ON 1 / (i.secret - 42) = n.id",
                    "SELECT i.id, n.id FROM items i JOIN numbers n ON i.secret > n.id AND 1 / (i.secret - 42) = n.id",
                    "SELECT i.id, n.id FROM numbers n LEFT JOIN items i ON i.secret = n.id + 2 AND CAST(i.text AS integer) >= 0",
                    "SELECT i.id, n.id FROM items i LEFT JOIN numbers n ON i.secret > n.id AND 1 / (i.secret - 42) = n.id",
                    "SELECT i.id, n.id FROM items i FULL JOIN numbers n ON CAST(i.text AS bigint) = n.id",
                    "SELECT a.id FROM items a JOIN items b ON a.id = b.id WHERE CAST(a.text AS integer) + CAST(b.text AS integer) > 10",
                    "WITH x AS (SELECT id, secret, 1 / (secret - 42) quotient FROM items) SELECT a.id FROM x a JOIN x b ON a.id = b.id AND a.quotient = b.quotient",
                    // Fails for visible rows too, so it must still fail
                    FAILING_FOR_VISIBLE_ROWS)
            .build();

    // These do not fail for the hidden rows, but would return them or count them
    private static final List<String> QUERIES = ImmutableList.of(
            "SELECT id FROM items WHERE TRY(1 / (secret - 42)) IS NULL",
            "SELECT id FROM items WHERE TRY(CAST(text AS integer)) IS NULL",
            "SELECT TRY(CAST(text AS integer)), count(*) FROM items GROUP BY 1",
            "SELECT id, TRY(elements[position]) FROM items",
            "SELECT id FROM items WHERE secret = 42 OR text = 'classified'",
            "SELECT count(*), max(secret), min(text) FROM items",
            "SELECT count(*) FROM items WHERE secret >= 30",
            "SELECT i.id, n.id FROM items i JOIN (SELECT id FROM numbers WHERE id < 3) n ON i.secret = n.id",
            "SELECT i.id, n.id FROM items i JOIN (SELECT id FROM numbers WHERE id < 3) n ON i.secret = n.id WHERE CAST(i.text AS integer) / (i.secret - 42) = 0 AND i.big + 1 > 0",
            // The join makes the filter on the numbers one on the items, for which it fails
            "SELECT i.id FROM items i JOIN numbers n ON i.secret = n.id WHERE 1 / (n.id - 42) = 0");

    private static final List<String> ALL_QUERIES = ImmutableList.<String>builder()
            .addAll(FAILING_QUERIES)
            .addAll(QUERIES)
            .build();

    private HttpClient httpClient;

    private enum Evaluator
    {
        ROWS(ImmutableMap.of(COLUMNAR_FILTER_EVALUATION_ENABLED, "false")),
        COLUMNAR(ImmutableMap.of(COLUMNAR_FILTER_EVALUATION_ENABLED, "true"));

        private final Map<String, String> properties;

        Evaluator(Map<String, String> properties)
        {
            this.properties = properties;
        }
    }

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        httpClient = closeAfterClass(new JettyHttpClient());
        DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(testSessionBuilder().build())
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                .addExtraProperty("v2-optimizer.row-filter-security-barrier-enabled", "true")
                .addCoordinatorProperty("web-ui.authentication.type", "fixed")
                .addCoordinatorProperty("web-ui.user", ADMIN)
                .build();
        try {
            queryRunner.installPlugin(new IcebergPlugin());
            queryRunner.createCatalog("iceberg", "iceberg", ImmutableMap.of(
                    "iceberg.catalog.type", "TESTING_FILE_METASTORE",
                    "hive.metastore.catalog.dir", "local:///",
                    "fs.local.enabled", "true",
                    "local.location", createTempDirectory(queryRunner.getCoordinator().getBaseDataDir(), "iceberg").toString()));
            queryRunner.installPlugin(new IndexedTpchPlugin(INDEX_SPEC));
            queryRunner.createCatalog("indexed", "tpch_indexed", ImmutableMap.of());
            for (String schema : ImmutableList.of("complete", "visible")) {
                Session session = session(ADMIN, schema);
                queryRunner.execute(session, "CREATE SCHEMA iceberg." + schema);
                // One of ten rows is visible, and every page has both visible and hidden rows
                queryRunner.execute(
                        session,
                        """
                        CREATE TABLE items AS
                        SELECT
                            id,
                            if(visible, 'allowed', 'other') tenant_id,
                            if(visible, number, 42) secret,
                            if(visible, CAST(number AS varchar), 'classified') text,
                            CAST(ROW(if(visible, CAST(number AS varchar), 'classified')) AS ROW(value varchar)) nested,
                            if(visible, '2026-01-02', 'yesterday') day,
                            if(visible, '{"a": 1}', '{"a": ') document,
                            if(visible, '1.*', '((') pattern,
                            if(visible, '#', 'two') escape_character,
                            if(visible, number, 9223372036854775807) big,
                            if(visible, DECIMAL '1', DECIMAL '99999999999999999999999999999999999999') amount,
                            ARRAY[1, 2, 3] elements,
                            if(visible, number % 3 + 1, 42) position,
                            MAP(ARRAY['known'], ARRAY[1]) labels,
                            if(visible, 'known', 'unknown') label
                        FROM (
                            SELECT a * 2000 + b id, b % 10 = 0 visible, (b / 10) % 40 number
                            FROM UNNEST(sequence(0, 9)) t(a)
                            CROSS JOIN UNNEST(sequence(0, 1999)) u(b))
                        """ + (schema.equals("visible") ? "WHERE visible" : ""));
                queryRunner.execute(session, "CREATE TABLE numbers AS SELECT id FROM UNNEST(sequence(0, 40)) t(id)");
                queryRunner.execute(session, "CREATE TABLE revoked AS SELECT * FROM (VALUES 'other', 'another') t(tenant_id)");
                queryRunner.execute(session, "CREATE VIEW items_view AS SELECT * FROM items");
                // Each day is a partition, and its files have many row groups with different keys
                queryRunner.execute(
                        Session.builder(session)
                                .setCatalogSessionProperty("iceberg", "parquet_writer_row_group_max_row_count", "1000")
                                .build(),
                        """
                        CREATE TABLE orders WITH (partitioning = ARRAY['order_date'], sorted_by = ARRAY['order_key']) AS
                        SELECT
                            order_key,
                            if(order_key % 2 = 0, 'allowed', 'other') tenant_id,
                            if(order_key % 4 < 2, 'US', 'EU') region,
                            date_add('day', day, DATE '2025-12-30') order_date
                        FROM UNNEST(sequence(1, 10000)) t(order_key)
                        CROSS JOIN UNNEST(sequence(0, 3)) u(day)
                        """ + (schema.equals("visible") ? "WHERE order_key % 2 = 0" : ""));
            }

            ViewExpression tenant = ViewExpression.builder()
                    .identity(ADMIN)
                    .expression("tenant_id = 'allowed'")
                    .build();
            ViewExpression notRevoked = ViewExpression.builder()
                    .identity(ADMIN)
                    .expression("tenant_id NOT IN (SELECT tenant_id FROM iceberg.complete.revoked)")
                    .build();
            for (String schema : ImmutableList.of("complete", "visible")) {
                queryRunner.getAccessControl().rowFilter(new QualifiedObjectName("iceberg", schema, "items"), TENANT, tenant);
                queryRunner.getAccessControl().rowFilter(new QualifiedObjectName("iceberg", schema, "orders"), TENANT, tenant);
                queryRunner.getAccessControl().rowFilter(new QualifiedObjectName("iceberg", schema, "items"), GRANTEE, notRevoked);
                queryRunner.getAccessControl().rowFilter(new QualifiedObjectName("iceberg", schema, "items_view"), VIEWER, tenant);
            }
            queryRunner.getAccessControl().rowFilter(new QualifiedObjectName("indexed", "tiny", "lineitem"), TENANT, ViewExpression.builder()
                    .identity(ADMIN)
                    .expression("orderkey < 100")
                    .build());
            return queryRunner;
        }
        catch (Throwable e) {
            queryRunner.close();
            throw e;
        }
    }

    /**
     * Without a row filter, every failing query fails. So it would also fail for a restricted user if it evaluated its
     * expressions for a hidden row.
     */
    @Test
    void testQueriesFailForHiddenRows()
    {
        assertSoftly(softly -> {
            for (String query : FAILING_QUERIES) {
                softly.assertThat(execute(session(Evaluator.COLUMNAR, ADMIN, "complete"), query).failure()).as(query).isPresent();
                softly.assertThat(execute(session(Evaluator.COLUMNAR, ADMIN, "visible"), query).failure().isPresent()).as(query).isEqualTo(query.equals(FAILING_FOR_VISIBLE_ROWS));
            }
        });
    }

    @ParameterizedTest
    @EnumSource(Evaluator.class)
    void testTableWithRowFilter(Evaluator evaluator)
    {
        assertHidden(evaluator, TENANT, ALL_QUERIES);
    }

    @ParameterizedTest
    @EnumSource(Evaluator.class)
    void testTableWithSubqueryInRowFilter(Evaluator evaluator)
    {
        assertHidden(evaluator, GRANTEE, ALL_QUERIES);
    }

    @ParameterizedTest
    @EnumSource(Evaluator.class)
    void testViewWithRowFilter(Evaluator evaluator)
    {
        assertHidden(evaluator, VIEWER, FAILING_PREDICATES.stream()
                .map("SELECT id FROM items_view WHERE %s"::formatted)
                .collect(toImmutableList()));
    }

    private void assertHidden(Evaluator evaluator, String user, List<String> queries)
    {
        assertSoftly(softly -> {
            for (String query : queries) {
                Outcome expected = execute(session(ADMIN, "visible"), query);
                Outcome actual = execute(session(evaluator, user, "complete"), query);
                String description = "%s, user %s: %s".formatted(evaluator, user, query);
                softly.assertThat(actual.failure()).as(description).isEqualTo(expected.failure());
                // Not the rows themselves, which are too many for a message
                softly.assertThat(actual.rows().equals(expected.rows())).as(description).isTrue();
            }
        });
    }

    @Test
    void testSafePredicatesReachTheScan()
    {
        Session tenant = session(Evaluator.COLUMNAR, TENANT, "complete");
        Session admin = session(Evaluator.COLUMNAR, ADMIN, "complete");

        // Partitions
        assertScannedRows(tenant, "order_date >= DATE '2026-01-01' AND region = 'US'", 20_000);
        assertScannedRows(tenant, "order_date BETWEEN DATE '2026-01-01' AND DATE '2026-01-01'", 10_000);
        assertScannedRows(tenant, "order_date IN (DATE '2025-12-30', DATE '2025-12-31', DATE '2026-01-02')", 30_000);
        // Statistics of the files
        assertScannedRows(tenant, "order_key > 10000", 0);
        assertScannedRows(tenant, "region = 'ASIA' OR region > 'Z'", 0);
        assertScannedRows(tenant, "tenant_id IS NULL", 0);
        // Row groups, as for a query that has the row filter itself
        String predicate = "order_date = DATE '2026-01-01' AND order_key < 100";
        assertThat(scannedRows(tenant, "SELECT * FROM orders WHERE " + predicate))
                .isEqualTo(scannedRows(admin, "SELECT * FROM orders WHERE tenant_id = 'allowed' AND " + predicate))
                .isPositive()
                .isLessThan(5_000);
        // Dynamic filters
        assertThat(scannedRows(tenant, "SELECT count(*) FROM orders o JOIN (VALUES DATE '2026-01-01') t(day) ON o.order_date = t.day")).isEqualTo(10_000);

        // This would reach the scan for a table without a row filter
        assertScannedRows(tenant, "order_date >= DATE '2026-01-01' AND CAST(order_date AS varchar) <> '1' AND 1 / (order_key - 1) = 0", 20_000);
    }

    private void assertScannedRows(Session session, String predicate, long expected)
    {
        assertThat(scannedRows(session, "SELECT * FROM orders WHERE " + predicate)).as(predicate).isEqualTo(expected);
    }

    private long scannedRows(Session session, @Language("SQL") String query)
    {
        DistributedQueryRunner queryRunner = getDistributedQueryRunner();
        return queryRunner.getCoordinator()
                .getQueryManager()
                .getFullQueryInfo(queryRunner.executeWithPlan(session, query).queryId())
                .getQueryStats()
                .getPhysicalInputPositions();
    }

    @Test
    void testUserCannotDisableBarrier()
    {
        Session session = Session.builder(session(TENANT, "complete"))
                .setSystemProperty(V2_OPTIMIZER_ROW_FILTER_SECURITY_BARRIER_ENABLED, "false")
                .build();
        assertThatThrownBy(() -> getQueryRunner().execute(session, "SELECT id FROM items WHERE 1 / (secret - 42) = 0"))
                .hasMessageContaining("v2_optimizer_row_filter_security_barrier_enabled cannot be disabled, because it is enabled in the server configuration");
    }

    @Test
    void testRowFiltersNeedV2()
    {
        for (String property : ImmutableList.of(V2_OPTIMIZER_ENABLED, V2_EXECUTION_ENABLED)) {
            for (String user : ImmutableList.of(TENANT, GRANTEE)) {
                assertThatThrownBy(() -> getQueryRunner().execute(withoutProperty(user, property), "SELECT id FROM items WHERE 1 / (secret - 42) = 0"))
                        .hasMessageContaining("A table or view with row filters can only be queried with the V2 optimizer and V2 execution");
            }
            // A table without a row filter has nothing to protect
            assertThat(getQueryRunner().execute(withoutProperty(ADMIN, property), "SELECT count(*) FROM items").getOnlyValue()).isEqualTo(20_000L);
        }

        // The V2 optimizer leaves a query that can use an index to the default optimizer
        String indexJoin = "SELECT count(*) FROM indexed.tiny.lineitem l JOIN indexed.tiny.orders o ON l.orderkey = o.orderkey";
        assertThat(getQueryRunner().execute(session(ADMIN, "complete"), indexJoin).getOnlyValue()).isEqualTo(60_175L);
        assertThatThrownBy(() -> getQueryRunner().execute(session(TENANT, "complete"), indexJoin))
                .hasMessageContaining("The V2 optimizer does not support this query, and the security barrier for row filters needs it: Index join");
    }

    /**
     * The security barrier is a filter in the plan that only V2 execution knows. Any other evaluation of it must fail.
     */
    @Test
    void testBarrierCannotBeEvaluated()
    {
        for (String query : ImmutableList.of("SELECT \"$security_barrier\"()", "SELECT id FROM items WHERE \"$security_barrier\"() OR id = 1")) {
            assertThatThrownBy(() -> getQueryRunner().execute(session(ADMIN, "complete"), query))
                    .hasMessageContaining("Security barrier requires V2 execution");
        }
    }

    @Test
    void testShowStatsHidesHiddenRows()
    {
        for (String relation : ImmutableList.of("items", "(SELECT * FROM items WHERE secret > 41)", "(SELECT count(*), max(big) FROM items)")) {
            String query = "SHOW STATS FOR " + relation;
            assertThat(statistics(ADMIN, query)).as(query).isNotEmpty();
            assertThat(statistics(TENANT, query)).as(query).isEmpty();
            assertThat(statistics(GRANTEE, query)).as(query).isEmpty();
        }
        assertThat(statistics(VIEWER, "SHOW STATS FOR (SELECT * FROM items_view)")).isEmpty();
    }

    private List<Object> statistics(String user, @Language("SQL") String query)
    {
        return getQueryRunner().execute(session(user, "complete"), query).getMaterializedRows().stream()
                // The first field is the name of the column
                .flatMap(row -> row.getFields().stream().skip(1))
                .filter(Objects::nonNull)
                .collect(toImmutableList());
    }

    /**
     * Two tables with the same visible rows print the same plan for a restricted user, whichever rows are hidden from that user.
     * <p>
     * This has no joins or aggregations, because the optimizer chooses how to run those from the statistics of all rows.
     */
    @Test
    void testExplainHidesHiddenRows()
    {
        List<String> queries = ImmutableList.of(
                "SELECT * FROM items",
                "SELECT id FROM items WHERE secret > 41 AND big > 1000",
                "SELECT id + 1 FROM items WHERE 1 / (secret - 42) = 0");
        for (String type : ImmutableList.of("", "(FORMAT JSON)", "(FORMAT GRAPHVIZ)")) {
            for (String query : queries) {
                String explain = "EXPLAIN %s %s".formatted(type, query);
                for (String user : ImmutableList.of(TENANT, GRANTEE)) {
                    assertThat(explain(user, "complete", explain)).as("%s: %s", user, explain)
                            .isEqualTo(explain(user, "visible", explain))
                            .doesNotContain("tenant_id = ", "'allowed'", "classified");
                }
                if (!type.equals("(FORMAT GRAPHVIZ)")) {
                    assertThat(explain(ADMIN, "complete", explain)).as(explain).isNotEqualTo(explain(ADMIN, "visible", explain));
                }
            }
        }
        // Names the tables, without estimates or constraints
        for (String query : queries) {
            String explain = "EXPLAIN (TYPE IO, FORMAT JSON) " + query;
            assertThat(explain(ADMIN, "complete", explain)).as(explain).containsPattern("[0-9]");
            for (String user : ImmutableList.of(TENANT, GRANTEE)) {
                assertThat(explain(user, "complete", explain)).as("%s: %s", user, explain).contains("\"table\":\"items\"").doesNotContainPattern("[0-9]");
            }
        }
        assertThat(explain(TENANT, "complete", "EXPLAIN SELECT id FROM items"))
                .contains("SecurityBarrier[]")
                .doesNotContain("TableScan", "ScanFilter", "Estimates");
    }

    private String explain(String user, String schema, @Language("SQL") String query)
    {
        return (String) getQueryRunner().execute(session(user, schema), query).getOnlyValue();
    }

    @Test
    void testExplainAnalyzeHidesHiddenRows()
    {
        for (String explain : ImmutableList.of("EXPLAIN ANALYZE", "EXPLAIN ANALYZE VERBOSE")) {
            for (String query : ImmutableList.of(
                    "SELECT id FROM items",
                    "SELECT id FROM items WHERE secret < 50",
                    "SELECT i.id, n.id FROM items i JOIN numbers n ON i.secret = n.id")) {
                String statement = explain + " " + query;
                assertThat(mostRows(explain(ADMIN, "complete", statement))).as(statement).isGreaterThan(2_000);
                for (String user : ImmutableList.of(TENANT, GRANTEE)) {
                    String plan = explain(user, "complete", statement);
                    assertThat(plan).contains("SecurityBarrier[]", "Output: 2000 rows").doesNotContain("revoked", "tenant_id = ", "Estimates");
                    assertThat(mostRows(plan)).as(plan).isEqualTo(2_000);
                    assertThat(rows(plan)).as(plan).isEqualTo(rows(explain(user, "visible", statement)));
                }
            }
        }
    }

    private static List<String> rows(String plan)
    {
        // With the size of the rows
        return Pattern.compile("[0-9.]+ rows( \\([^)]*\\))?").matcher(plan).results()
                .map(MatchResult::group)
                .collect(toImmutableList());
    }

    private static double mostRows(String plan)
    {
        return Pattern.compile("([0-9.]+) rows").matcher(plan).results()
                .mapToDouble(rows -> Double.parseDouble(rows.group(1)))
                .max()
                .orElseThrow();
    }

    /**
     * Two tables with the same visible rows have the same numbers of rows, bytes, splits, and tasks for a restricted user, in the
     * progress of the client, the Web UI, and the system tables.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testQueryStatisticsHideHiddenRows(boolean controlPlane)
    {
        for (String query : ImmutableList.of(
                "SELECT id, text FROM items",
                "SELECT id FROM items WHERE secret < 50 AND position < 50",
                "SELECT secret, sum(id) FROM items GROUP BY secret",
                "SELECT * FROM items i JOIN numbers n ON i.secret = n.id")) {
            ReportedQuery unrestricted = report(controlPlane, ADMIN, "complete", query);
            assertThat(unrestricted.client().getProcessedRows()).as(query).isGreaterThanOrEqualTo(20_000);
            assertThat(unrestricted.tasks()).as(query).doesNotContainNull();
            assertThat(unrestricted.workerStatus()).as(query).isEqualTo(200);

            for (String user : ImmutableList.of(TENANT, GRANTEE)) {
                String description = "%s: %s".formatted(user, query);
                ReportedQuery complete = report(controlPlane, user, "complete", query);
                // The join reads the numbers as well, from the table and then from the other stage
                assertThat(complete.client().getProcessedRows()).as(description).isEqualTo(query.contains("JOIN") ? 2_000 + 41 + 41 : 2_000);
                assertThat(complete.numbers()).as(description).isEqualTo(report(controlPlane, user, "visible", query).numbers());
                assertThat(complete.json()).as(description).doesNotContain("tenant_id = ", "revoked");
                assertThat(complete.tasks()).as(description).containsOnlyNulls();
                assertThat(complete.workerStatus()).as(description).isEqualTo(403);

                // The server itself still knows what the query has read, also to limit it
                DispatchQuery dispatchQuery = getDistributedQueryRunner().getCoordinator().getDispatchManager().getQuery(complete.queryId());
                assertThat(dispatchQuery.getFullQueryInfo().getQueryStats().getPhysicalInputPositions()).as(description).isGreaterThanOrEqualTo(20_000);
                // Pruning drops the plan that has the barrier
                dispatchQuery.pruneInfo();
                assertThat(numbers(get("/ui/api/query/" + complete.queryId()).getBody())).as(description)
                        .contains("\"processedInputPositions\":" + complete.client().getProcessedRows())
                        .isSubsetOf(complete.numbers());
            }
        }
    }

    private ReportedQuery report(boolean controlPlane, String user, String schema, @Language("SQL") String query)
    {
        Session session = Session.builder(session(user, schema))
                .setSystemProperty(V2_CONTROL_PLANE_ENABLED, Boolean.toString(controlPlane))
                .setSystemProperty(V2_CONTROL_PLANE_STRICT, Boolean.toString(controlPlane))
                .build();
        MaterializedResultWithPlan result = getDistributedQueryRunner().executeWithPlan(session, query);
        QueryId queryId = result.queryId();
        StatementStats client = result.result().getStatementStats().orElseThrow();
        List<MaterializedRow> tasks = getQueryRunner().execute(session(user, schema),
                """
                SELECT
                    node_id,
                    task_id,
                    splits, queued_splits, running_splits, completed_splits,
                    internal_network_input_bytes, processed_input_bytes, processed_input_rows, output_bytes, output_rows, physical_input_bytes
                FROM system.runtime.tasks
                WHERE query_id = '%s'
                """.formatted(queryId)).getMaterializedRows();
        String json = JsonCodec.jsonCodec(StatementStats.class).toJson(client) +
                get("/ui/api/query/" + queryId).getBody() +
                get("/ui/api/query/" + queryId + "/plan").getBody();
        return new ReportedQuery(
                queryId,
                client,
                json,
                numbers(json),
                tasks.stream()
                        .flatMap(task -> task.getFields().stream().skip(2))
                        .collect(toList()),
                get("/ui/api/worker/%s/task/%s".formatted(tasks.getFirst().getField(0), tasks.getFirst().getField(1))).getStatusCode());
    }

    private static List<String> numbers(String json)
    {
        return Pattern.compile("\"(?!peakMemory|spilled)\\w*(Positions|Rows|DataSize|Bytes|Drivers|Splits|[tT]asks)\":(\"[^\"]*\"|\\d+)").matcher(json).results()
                .map(MatchResult::group)
                .collect(toImmutableList());
    }

    private StringResponse get(String path)
    {
        return httpClient.execute(
                prepareGet()
                        .setUri(getDistributedQueryRunner().getCoordinator().getBaseUrl().resolve(path))
                        .build(),
                createStringResponseHandler());
    }

    private record ReportedQuery(QueryId queryId, StatementStats client, String json, List<String> numbers, List<Object> tasks, int workerStatus) {}

    private static Session withoutProperty(String user, String property)
    {
        return Session.builder(session(user, "complete"))
                .setSystemProperty(property, "false")
                .build();
    }

    private Outcome execute(Session session, @Language("SQL") String query)
    {
        try {
            return new Outcome(ImmutableMultiset.copyOf(getQueryRunner().execute(session, query).getMaterializedRows()), Optional.empty());
        }
        catch (RuntimeException e) {
            return new Outcome(ImmutableMultiset.of(), Optional.of(e.getMessage()));
        }
    }

    private static Session session(Evaluator evaluator, String user, String schema)
    {
        Session.SessionBuilder session = Session.builder(session(user, schema))
                .setSystemProperty(ADAPTIVE_FILTER_REORDERING_ENABLED, "true")
                // A user can set this, and it moves expressions that could fail to where they see more rows
                .setSystemProperty(ALLOW_UNSAFE_PUSHDOWN, "true");
        evaluator.properties.forEach(session::setSystemProperty);
        return session.build();
    }

    private static Session session(String user, String schema)
    {
        return testSessionBuilder()
                .setIdentity(Identity.ofUser(user))
                .setCatalog("iceberg")
                .setSchema(schema)
                .setSystemProperty(V2_OPTIMIZER_ENABLED, "true")
                .setSystemProperty(V2_EXECUTION_ENABLED, "true")
                .build();
    }

    private record Outcome(Multiset<MaterializedRow> rows, Optional<String> failure) {}
}
