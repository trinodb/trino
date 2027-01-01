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
package io.trino.tests;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableMultiset;
import io.trino.Session;
import io.trino.plugin.memory.MemoryPlugin;
import io.trino.spi.type.Type;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryFailedException;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.planner.v2.V2OptimizerSessionProperties.V2_OPTIMIZER_ENABLED;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Checks that random correlated subqueries return the rows that they return when they run once for each row of the
 * outer query.
 */
final class TestSubqueryUnnesting
        extends AbstractTestQueryFramework
{
    private static final int QUERIES = 100;
    private static final String ACCEPTED_FAILURES = String.join("|", ImmutableList.of(
            // The query is not valid
            "not allowed in this context",
            "must be an aggregate expression",
            // Only some plans compute the row that this fails for
            "Division by zero",
            // Some subqueries need the rows of the outer query more than once, and it cannot be read twice
            "Given correlated subquery is not supported",
            // Known bugs of the analyzer
            "Grouping field .* should originate from",
            "Cannot resolve symbol"));

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        QueryRunner queryRunner = DistributedQueryRunner.builder(testSessionBuilder().setCatalog("memory").setSchema("default").build())
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                .setWorkerCount(0)
                .build();
        queryRunner.installPlugin(new MemoryPlugin());
        // Waiting for a dynamic filter can block a query forever when an empty join ends the task that collects it
        queryRunner.createCatalog("memory", "memory", ImmutableMap.of("memory.enable-lazy-dynamic-filtering", "false"));
        // Duplicate rows, nulls in all columns, and doubles that are equal but not the same
        createTable(queryRunner, "t1", "(1, 1, 'x', 0e0), (1, 1, 'x', 0e0), (2, 1, 'yy', -0e0), (2, NULL, NULL, 1e0), (NULL, 2, 'x', nan()), (NULL, NULL, 'yy', NULL), (3, 0, '', -1e0)");
        createTable(queryRunner, "t2", "(1, 1, 'x', -0e0), (1, 2, 'x', 0e0), (1, 2, 'x', 0e0), (2, NULL, 'yy', 1e0), (NULL, 1, NULL, nan()), (NULL, NULL, 'x', NULL), (4, 3, '', 2e0), (2, 0, 'z', -1e0)");
        createTable(queryRunner, "t3", "(2, 1, 'x', 0e0), (NULL, 2, 'yy', 1e0), (3, NULL, NULL, -0e0), (3, 3, 'z', nan())");
        queryRunner.execute("CREATE TABLE no_rows AS SELECT * FROM t1 WHERE false");
        return queryRunner;
    }

    private static void createTable(QueryRunner queryRunner, String name, String rows)
    {
        queryRunner.execute("CREATE TABLE %s AS SELECT CAST(a AS bigint) a, CAST(b AS bigint) b, CAST(s AS varchar) s, d FROM (VALUES %s) AS v (a, b, s, d)".formatted(name, rows));
    }

    @Test
    void testRandomQueries()
    {
        Session session = Session.builder(getSession())
                .setSystemProperty(V2_OPTIMIZER_ENABLED, "true")
                .build();
        int checked = 0;
        for (int seed = 0; seed < QUERIES; seed++) {
            RandomCorrelatedQuery query = new RandomCorrelatedQuery(seed);
            Map<String, List<List<String>>> results = new HashMap<>();
            List<List<String>> expected;
            try {
                expected = execute(getSession(), query.evaluate(sql -> results.computeIfAbsent(sql, _ -> execute(getSession(), sql))));
            }
            catch (QueryFailedException _) {
                continue;
            }
            List<List<String>> actual;
            try {
                actual = execute(session, query.sql());
            }
            catch (QueryFailedException e) {
                assertThat(e).as("seed %s: %s", seed, query.sql())
                        .hasMessageFindingMatch(ACCEPTED_FAILURES);
                continue;
            }
            assertThat(ImmutableMultiset.copyOf(withoutSignOfZero(actual)))
                    .as("seed %s: %s", seed, query.sql())
                    .isEqualTo(ImmutableMultiset.copyOf(withoutSignOfZero(expected)));
            checked++;
        }
        assertThat(checked).isGreaterThan(QUERIES / 2);
    }

    /**
     * Exchanges can replace a value by an equal one, depending on how the rows are split into pages.
     */
    private static List<List<String>> withoutSignOfZero(List<List<String>> rows)
    {
        return rows.stream()
                .map(row -> row.stream()
                        .map(value -> value.replace("'-0.0'", "'0.0'"))
                        .collect(toImmutableList()))
                .collect(toImmutableList());
    }

    /**
     * Returns the rows of a query as SQL literals.
     */
    private List<List<String>> execute(Session session, String sql)
    {
        MaterializedResult result = getQueryRunner().execute(session, sql);
        List<Type> types = result.getTypes();
        return result.getMaterializedRows().stream()
                .map(row -> IntStream.range(0, types.size())
                        .mapToObj(i -> literal(row.getField(i), types.get(i)))
                        .collect(toImmutableList()))
                .collect(toImmutableList());
    }

    private static String literal(Object value, Type type)
    {
        return switch (value) {
            case null -> "CAST(NULL AS %s)".formatted(type.getDisplayName());
            case Boolean condition -> condition.toString();
            case Double number when number.isNaN() -> "nan()";
            case Double number when number.isInfinite() -> number < 0 ? "-infinity()" : "infinity()";
            case String text -> "CAST('%s' AS varchar)".formatted(text.replace("'", "''"));
            default -> "%s '%s'".formatted(type.getDisplayName(), value);
        };
    }
}
