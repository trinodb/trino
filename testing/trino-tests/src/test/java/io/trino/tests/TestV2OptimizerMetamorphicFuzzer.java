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
import com.google.common.collect.Multiset;
import com.google.common.collect.Multisets;
import io.trino.Session;
import io.trino.plugin.memory.MemoryPlugin;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryFailedException;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.QUERY_MAX_RUN_TIME;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.sql.planner.v2.V2OptimizerSessionProperties.V2_OPTIMIZER_ENABLED;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs random queries to find plans that return wrong rows, or that fail although the query should not. There are two ways to
 * tell that the rows of a query are wrong:
 * <ul>
 *     <li>The query and the same query in three parts, for the rows where a predicate is true, false and null, return
 *         different rows. This also finds bugs that both optimizers have.</li>
 *     <li>The query returns different rows with the V2 optimizer than with the default optimizer.</li>
 * </ul>
 * Queries are numbered, and the number is all that is needed to run one again. To look for bugs, run more of them:
 * {@code -Dtrino.optimizer-fuzzer.queries=10000 -Dtrino.optimizer-fuzzer.first-query=1000}
 */
final class TestV2OptimizerMetamorphicFuzzer
        extends AbstractTestQueryFramework
{
    private static final int QUERIES = Integer.getInteger("trino.optimizer-fuzzer.queries", 200);
    private static final int FIRST_QUERY = Integer.getInteger("trino.optimizer-fuzzer.first-query", 0);
    private static final int MAX_SHRINK_ATTEMPTS = Integer.getInteger("trino.optimizer-fuzzer.shrink-attempts", 400);
    private static final int THREADS = Runtime.getRuntime().availableProcessors();
    private static final int MAX_REPORTED_ROWS = 5;

    private static final String DEFAULT_OPTIMIZER = "default optimizer";

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        QueryRunner queryRunner = DistributedQueryRunner.builder(testSessionBuilder().setCatalog("memory").setSchema("default").build())
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                .setWorkerCount(1)
                .build();
        queryRunner.installPlugin(new MemoryPlugin());
        // Waiting for a dynamic filter can block a query forever when an empty join ends the task that collects it
        queryRunner.createCatalog("memory", "memory", ImmutableMap.of("memory.enable-lazy-dynamic-filtering", "false"));
        // Duplicate rows, nulls in all columns, zeros to divide by, and doubles that are equal but not the same
        createTable(queryRunner, "t1", "(1, 1, 'x', 0e0), (1, 1, 'x', 0e0), (2, 1, 'yy', -0e0), (2, NULL, NULL, 1e0), (NULL, 2, 'x', nan()), (NULL, NULL, 'yy', NULL), (3, 0, '', -1e0)");
        createTable(queryRunner, "t2", "(1, 1, 'x', -0e0), (1, 2, 'x', 0e0), (1, 2, 'x', 0e0), (2, NULL, 'yy', 1e0), (NULL, 1, NULL, nan()), (NULL, NULL, 'x', NULL), (4, 3, '', 2e0), (2, 0, 'z', -1e0)");
        createTable(queryRunner, "t3", "(2, 1, 'x', 0e0), (NULL, 2, 'yy', 1e0), (3, NULL, NULL, -0e0), (3, 3, 'z', nan())");
        createTable(queryRunner, "only_nulls", "(NULL, NULL, CAST(NULL AS varchar), CAST(NULL AS double)), (NULL, NULL, NULL, NULL)");
        queryRunner.execute("CREATE TABLE no_rows AS SELECT * FROM t1 WHERE false");
        return queryRunner;
    }

    private static void createTable(QueryRunner queryRunner, String name, String rows)
    {
        queryRunner.execute("CREATE TABLE %s AS SELECT CAST(a AS bigint) a, CAST(b AS bigint) b, CAST(s AS varchar) s, d FROM (VALUES %s) AS v (a, b, s, d)".formatted(name, rows));
    }

    @Test
    void testPartitionedQueries()
            throws Exception
    {
        int queriesWithRows = 0;
        List<String> findings = new ArrayList<>();
        try (ExecutorService executor = newFixedThreadPool(THREADS)) {
            List<Future<CheckedQuery>> futures = IntStream.range(FIRST_QUERY, FIRST_QUERY + QUERIES)
                    .mapToObj(seed -> executor.submit(() -> checkAndMinimize(seed)))
                    .collect(toImmutableList());
            for (Future<CheckedQuery> future : futures) {
                queriesWithRows += future.get().hasRows() ? 1 : 0;
                findings.addAll(future.get().findings());
            }
        }
        assertThat(findings).isEmpty();
        // No plan can be wrong about a query without rows
        assertThat(queriesWithRows).isGreaterThanOrEqualTo(QUERIES / 3);
    }

    private CheckedQuery checkAndMinimize(int seed)
    {
        Result result = check(RandomChoices.ofSeed(seed));
        return new CheckedQuery(result.hasRows(), result.findings().stream()
                .map(finding -> minimize(seed, finding))
                .collect(toImmutableList()));
    }

    private Map<String, Session> sessions(Map<String, String> properties)
    {
        return ImmutableMap.of(
                DEFAULT_OPTIMIZER, session(properties, false, false),
                "V2 optimizer", session(properties, true, false),
                "V2 optimizer with V2 engine", session(properties, true, true));
    }

    private Session session(Map<String, String> properties, boolean optimizer, boolean engine)
    {
        Session.SessionBuilder session = Session.builder(getSession());
        properties.forEach(session::setSystemProperty);
        return session
                .setSystemProperty(V2_OPTIMIZER_ENABLED, Boolean.toString(optimizer))
                .setSystemProperty(V2_EXECUTION_ENABLED, Boolean.toString(engine))
                .setSystemProperty(QUERY_MAX_RUN_TIME, "1m")
                .build();
    }

    private Result check(RandomChoices choices)
    {
        RandomPartitionedQuery query = new RandomPartitionedQuery(choices);
        Map<String, Session> sessions = sessions(query.sessionProperties());
        Map<String, Outcome> whole = new LinkedHashMap<>();
        Map<String, Outcome> partitioned = new LinkedHashMap<>();
        sessions.forEach((name, session) -> {
            whole.put(name, execute(session, query.whole()));
            partitioned.put(name, execute(session, query.partitioned()));
        });
        Outcome expected = whole.get(DEFAULT_OPTIMIZER);
        ImmutableList.Builder<Finding> findings = ImmutableList.builder();
        whole.forEach((name, outcome) -> {
            compare(name + ", whole query", query.whole(), expected, query.whole(), outcome)
                    .ifPresent(finding -> findings.add(finding.withChoices(choices)));
            compare(name + ", partitions", query.whole(), outcome, query.partitioned(), partitioned.get(name))
                    .ifPresent(finding -> findings.add(finding.withChoices(choices)));
        });
        return new Result(!expected.rows().isEmpty(), findings.build());
    }

    private static Optional<Finding> compare(String check, String expectedSql, Outcome expected, String sql, Outcome actual)
    {
        if (actual.equals(expected)) {
            return Optional.empty();
        }
        String kind = actual.error()
                .or(expected::error)
                .map(error -> "fails: " + error)
                .orElse("wrong rows");
        return Optional.of(new Finding(check, kind, expectedSql, expected, sql, actual, null));
    }

    /**
     * Looks for a simpler query with the same problem
     */
    private String minimize(int seed, Finding finding)
    {
        RandomChoices choices = finding.choices().shrink(candidate -> sameFinding(finding, candidate).isPresent(), MAX_SHRINK_ATTEMPTS);
        return "query %s, %s%n%s".formatted(seed, sameFinding(finding, choices).orElse(finding), new RandomPartitionedQuery(choices).sessionProperties());
    }

    private Optional<Finding> sameFinding(Finding finding, RandomChoices choices)
    {
        return check(choices).findings().stream()
                .filter(candidate -> candidate.check().equals(finding.check()) && candidate.kind().equals(finding.kind()))
                .findFirst();
    }

    private Outcome execute(Session session, String sql)
    {
        try {
            return new Outcome(
                    getQueryRunner().execute(session, sql).getMaterializedRows().stream()
                            .map(TestV2OptimizerMetamorphicFuzzer::withoutSignOfZero)
                            .collect(ImmutableMultiset.toImmutableMultiset()),
                    Optional.empty());
        }
        catch (QueryFailedException e) {
            return new Outcome(ImmutableMultiset.of(), Optional.of(e.getMessage().replaceAll("line \\d+:\\d+: ", "").replaceAll("\\d+", "N")));
        }
    }

    /**
     * Joins, groups and exchanges can replace a value by an equal one
     */
    private static List<Object> withoutSignOfZero(MaterializedRow row)
    {
        List<Object> values = new ArrayList<>();
        for (Object value : row.getFields()) {
            values.add(value instanceof Double number && number == 0 ? (Object) 0.0 : value);
        }
        return values;
    }

    /**
     * @param findings descriptions of what went wrong
     */
    private record CheckedQuery(boolean hasRows, List<String> findings) {}

    private record Result(boolean hasRows, List<Finding> findings) {}

    /**
     * @param error the message of the failure, without what depends on the text of the query
     */
    private record Outcome(Multiset<List<Object>> rows, Optional<String> error)
    {
        String describe(Outcome other)
        {
            return error.orElseGet(() -> "%s rows, only here: %s".formatted(
                    rows.size(),
                    Multisets.difference(rows, other.rows()).stream()
                            .limit(MAX_REPORTED_ROWS)
                            .map(Object::toString)
                            .collect(joining(", "))));
        }
    }

    private record Finding(String check, String kind, String expectedSql, Outcome expected, String sql, Outcome actual, RandomChoices choices)
    {
        Finding withChoices(RandomChoices choices)
        {
            return new Finding(check, kind, expectedSql, expected, sql, actual, choices);
        }

        @Override
        public String toString()
        {
            return "%s: %s%nexpected: %s%n%s%nactual: %s%n%s%n".formatted(check, kind, expected.describe(actual), expectedSql, actual.describe(expected), sql);
        }
    }
}
