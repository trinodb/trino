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
package io.trino.sql.planner.verifier;

import com.google.common.collect.ImmutableList;
import io.trino.Session;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.rewrite.UnusedOuterJoinRows;
import io.trino.sql.planner.verifier.VerifierPlans.Optimizer;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.verifier.Verdict.Kind.EQUIVALENT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

/**
 * Proves that the optimizers return plans with the same rows as the query, for all tables with a few rows, and that no plan
 * fails unless the query does.
 */
@TestInstance(PER_CLASS)
class TestVerifiedOptimizers
{
    private static final List<String> JOIN_TYPES = ImmutableList.of("JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN");

    private final PlanVerifier verifier = new PlanVerifier(2);
    private VerifierPlans plans;

    @BeforeAll
    void setUp()
    {
        plans = new VerifierPlans();
    }

    @AfterAll
    void tearDown()
    {
        plans.close();
        plans = null;
    }

    @Test
    void testJoins()
    {
        List<String> queries = new ArrayList<>();
        for (String first : JOIN_TYPES) {
            for (String second : JOIN_TYPES) {
                for (String condition : ImmutableList.of("s.b = t.b", "r.b = t.b", "coalesce(s.b, 1) = t.b", "r.b = t.b AND s.c > 0")) {
                    for (String filter : ImmutableList.of("", " WHERE s.c > 0", " WHERE t.c IS NULL", " WHERE r.a = t.c OR s.c IS NULL")) {
                        queries.add("SELECT r.c, s.c, t.a FROM r %s s ON r.a = s.a %s t ON %s%s".formatted(first, second, condition, filter));
                    }
                }
            }
        }
        // Each of the tables is the smallest and the largest one for a third of the queries
        List<String> schemas = ImmutableList.of("10_1000_100000", "100000_10_1000", "1000_100000_10");
        for (int i = 0; i < schemas.size(); i++) {
            int remainder = i;
            assertEquivalent(
                    IntStream.range(0, queries.size())
                            .filter(query -> query % schemas.size() == remainder)
                            .mapToObj(queries::get)
                            .collect(toImmutableList()),
                    ImmutableList.of(schemas.get(i)));
        }
    }

    /**
     * The terms of AND and OR can be evaluated in any order, but IF, CASE, COALESCE and TRY protect an expression that fails
     */
    @Test
    void testProtectedExpressions()
    {
        assertEquivalent(ImmutableList.of(
                "SELECT r.a, s.b FROM r LEFT JOIN s ON r.a = s.a AND IF(r.b <> 0, 10 / r.b < s.a, false)",
                "SELECT r.a, s.b FROM r RIGHT JOIN s ON r.a = s.a AND CASE WHEN s.b <> 0 THEN 10 / s.b < r.a ELSE false END",
                "SELECT r.a, s.b FROM r FULL JOIN s ON r.a = s.a AND CASE WHEN s.b <> 0 THEN 10 / s.b < r.a END",
                "SELECT r.a, s.b FROM r LEFT JOIN s ON IF(r.b <> 0 AND s.b > 1, 10 / r.b <= 10 / s.b, false)",
                "SELECT r.a, s.b FROM r LEFT JOIN s ON IF(r.b <> 0, 10 / r.b) = IF(s.b > 1, 10 / s.b)",
                "SELECT r.a, s.b FROM r JOIN s ON r.a = s.a AND TRY(10 / s.b) > r.b",
                "SELECT r.a, s.b FROM r LEFT JOIN s ON r.a = s.a WHERE IF(s.b <> 0, 10 / s.b > 2, true)",
                "SELECT r.a, s.b FROM r LEFT JOIN s ON r.a = s.a WHERE IF(s.b IS NULL, 10 / r.b > 2, false)",
                "SELECT b FROM r WHERE IF(b <> 0, 10 / b > 2, false)",
                "SELECT b FROM r WHERE IF(b <> 0, 10 / b > 2, true)",
                "SELECT b FROM r WHERE IF(b <> 0, 10 / b > 2)",
                "SELECT b FROM r WHERE NOT IF(b <> 0, 10 / b > 2, false)",
                "SELECT b FROM r WHERE CASE WHEN b = 0 THEN false WHEN 10 / b > 2 THEN a > 0 ELSE a IS NULL END",
                "SELECT b FROM r WHERE CASE b WHEN 0 THEN false ELSE 10 / b > 2 END",
                "SELECT b FROM r WHERE TRY(10 / b) > 2",
                "SELECT b FROM r WHERE TRY(10 / b > 2) OR a > 0",
                "SELECT b FROM r WHERE coalesce(a > 0, 10 / b > 2)",
                "SELECT b FROM r WHERE a > 0 AND IF(b <> 0, 10 / b > 2, false)",
                "SELECT b FROM r WHERE IF(b <> 0, 10 / b > 2, false) OR a > 0",
                "SELECT b FROM r WHERE IF(b <> 0, 10 / b > 2, false) OR IF(b = 1, 10 / b > 2, false)",
                "SELECT b FROM r WHERE a = 1 OR IF(b <> 0, 10 / b > 2, false) OR a = 2",
                "SELECT b FROM r WHERE (a = 1 OR IF(b <> 0, 10 / b > 2, false)) AND (a = 2 OR IF(b <> 0, 10 / b > 2, false))",
                "SELECT a, b FROM (SELECT DISTINCT a, b FROM r) WHERE IF(b <> 0, 10 / b = a, false)",
                "SELECT a, b FROM r WHERE IF(b <> 0, 10 / b) = a",
                "SELECT a, b FROM (SELECT a, b FROM r ORDER BY a FETCH FIRST 1 ROW WITH TIES) WHERE IF(b <> 0, 10 / b = a, false)",
                "SELECT r.b, s.b FROM r LEFT JOIN s ON r.a = s.a WHERE IF(r.b <> 0, 10 / r.b) = r.a",
                "SELECT b FROM r WHERE EXISTS (SELECT 1 FROM s WHERE s.b = r.b AND IF(r.b <> 0, 10 / r.b <> s.a, false))",
                "SELECT b FROM r WHERE NOT EXISTS (SELECT 1 FROM s WHERE s.b = r.b AND IF(r.b <> 0, 10 / r.b <> s.a, false))",
                "SELECT b FROM r WHERE EXISTS (SELECT 1 FROM s WHERE r.a = s.a AND CASE WHEN s.b <> 0 THEN 10 / s.b > 2 END)",
                "SELECT b FROM r WHERE EXISTS (SELECT 1 FROM s WHERE IF(r.b <> 0, 10 / r.b >= s.a, false))",
                "SELECT b FROM r WHERE EXISTS (SELECT 1 FROM s WHERE s.b = r.b AND TRY(10 / (s.b - r.a)) > 1)",
                "SELECT b FROM r WHERE NOT EXISTS (SELECT 1 FROM s WHERE IF(r.b <> 0, 10 / r.b) = s.a)",
                "SELECT b, EXISTS (SELECT 1 FROM s WHERE IF(r.b <> 0, 10 / r.b) = s.a) FROM r",
                "SELECT b, (SELECT count(*) FROM s WHERE IF(r.b <> 0, 10 / r.b) = s.a) FROM r",
                "SELECT b, (SELECT max(s.b) FROM s WHERE s.a = r.a AND IF(r.b <> 0, 10 / r.b > s.b, false)) FROM r",
                "SELECT b, (SELECT max(IF(s.b <> 0, 10 / s.b)) FROM s WHERE s.a = r.a) FROM r",
                "SELECT b FROM r WHERE a IN (SELECT a FROM s WHERE IF(r.b <> 0, 10 / r.b > s.b, false))",
                "SELECT b FROM r WHERE a NOT IN (SELECT a FROM s) AND IF(b <> 0, 10 / b > 2, false)",
                "SELECT b FROM r WHERE a IN (SELECT IF(b <> 0, 10 / b) FROM s)",
                "SELECT b FROM (SELECT a, b, row_number() OVER (PARTITION BY b ORDER BY a) n FROM r) WHERE IF(n = 2, 10 / b > 2, false)",
                "SELECT b FROM (SELECT a, b, row_number() OVER (PARTITION BY b ORDER BY a) n FROM r) WHERE n = 2 AND IF(b <> 0, 10 / b > 2, false)",
                "SELECT b FROM (SELECT b, count(*) OVER (PARTITION BY b) n FROM r) WHERE IF(n > 1, 10 / b > 2, false)",
                "SELECT b FROM (SELECT b, a + c x FROM r) WHERE IF(x * x > 1, 10 / b > 2, false)",
                "SELECT a, count(*) FROM r GROUP BY a HAVING IF(count(*) > 1, 10 / a > 2, false)",
                "SELECT a, b, count(*) FROM r GROUP BY a, b HAVING IF(a <> 0, 10 / a > 2, false)",
                "SELECT a, count(*) FROM r GROUP BY ROLLUP (a) HAVING IF(a <> 0, 10 / a > 2, true)",
                "SELECT a, sum(IF(b <> 0, 10 / b)), count(*) FROM r GROUP BY a",
                "SELECT a, max(10 / nullif(b, 0)) FROM r GROUP BY a",
                "SELECT s.b, sum(IF(r.b <> 0, 10 / r.b)) FROM r JOIN s ON r.a = s.a GROUP BY s.b",
                "SELECT s.b, sum(CASE WHEN s.b <> 0 THEN r.b / s.b END) FROM r JOIN s ON r.a = s.a GROUP BY s.b",
                "SELECT x FROM (SELECT IF(b <> 0, 10 / b) AS x FROM r) WHERE x > 2",
                "SELECT x, s.b FROM (SELECT a, TRY(10 / b) AS x FROM r) r JOIN s ON r.a = s.a WHERE x > 2",
                "SELECT x, s.b FROM (SELECT CASE WHEN b <> 0 THEN 10 / b END AS x FROM r) r LEFT JOIN s ON r.x = s.a",
                "SELECT r.a, s.b FROM r JOIN s ON r.a = s.a WHERE IF(s.b <> 0, 10 / s.b > 2, false)",
                "SELECT a FROM r INTERSECT SELECT IF(b <> 0, 10 / b) FROM s"));
    }

    /**
     * An expression that may fail must not see rows that an earlier step of the query drops
     */
    @Test
    void testUnprotectedExpressions()
    {
        assertEquivalent(ImmutableList.of(
                "SELECT r.a, s.b FROM r JOIN s ON r.a = s.a WHERE 10 / s.b > 2",
                "SELECT r.a, s.b FROM r JOIN s ON r.a = s.a AND 10 / s.b > r.b",
                "SELECT r.a, s.b FROM r LEFT JOIN s ON r.a = s.a WHERE 10 / r.b > 2",
                "SELECT r.a, s.b FROM r LEFT JOIN s ON r.a = s.a WHERE 10 / s.b > 2",
                "SELECT r.a, s.b FROM r FULL JOIN s ON r.a = s.a WHERE 10 / s.b > 2",
                "SELECT r.a FROM r LEFT JOIN s ON r.a = s.a AND r.b = 10 / s.b",
                "SELECT a, count(*) FROM r GROUP BY ROLLUP (a) HAVING 10 / a > 2",
                "SELECT a, max(10 / b) FROM r WHERE b <> 0 GROUP BY a",
                "SELECT a, sum(10 / b) FILTER (WHERE b <> 0), count(*) FROM r GROUP BY a",
                "SELECT b FROM r WHERE a IN (SELECT 10 / b FROM s WHERE b <> 0)",
                "SELECT 10 / b FROM (SELECT b FROM r WHERE b <> 0) WHERE b > -2",
                "SELECT x, s.b FROM (SELECT 10 / b AS x FROM r WHERE b <> 0) r LEFT JOIN s ON r.x = s.a",
                "SELECT a, 10 / b FROM r INTERSECT SELECT a, b FROM s"));
    }

    @Test
    void testSubqueries()
    {
        assertEquivalent(ImmutableList.of(
                "SELECT b FROM r WHERE a IN (SELECT a FROM s)",
                "SELECT b FROM r WHERE a NOT IN (SELECT a FROM s)",
                "SELECT b, a IN (SELECT a FROM s) FROM r",
                "SELECT b FROM r WHERE a IN (SELECT a FROM s) OR b > 0",
                "SELECT b FROM r WHERE a IN (SELECT a FROM s WHERE s.b = r.b)",
                "SELECT b FROM r WHERE a NOT IN (SELECT a FROM s WHERE s.b = r.b)",
                "SELECT b, a IN (SELECT a FROM s WHERE s.b = r.b) FROM r",
                "SELECT b FROM r WHERE EXISTS (SELECT 1 FROM s WHERE s.a = r.a)",
                "SELECT b FROM r WHERE NOT EXISTS (SELECT 1 FROM s WHERE s.a = r.a AND s.b > r.b)",
                "SELECT b, EXISTS (SELECT 1 FROM s WHERE s.a = r.a) FROM r",
                "SELECT b FROM r WHERE NOT EXISTS (SELECT 1 FROM (SELECT IF(a <> ALL (SELECT a FROM s), 1, 0) AS x FROM t) WHERE x IS NULL)",
                "SELECT b FROM r WHERE EXISTS (SELECT 1 FROM s WHERE s.a = r.a) OR EXISTS (SELECT 1 FROM t WHERE t.b = r.b)",
                "SELECT b FROM r WHERE a IS NOT NULL AND a NOT IN (SELECT a FROM s WHERE a IS NOT NULL)",
                "SELECT b FROM r WHERE a > ALL (SELECT a FROM s)",
                "SELECT b FROM r WHERE a > ANY (SELECT a FROM s)",
                "SELECT b, a <> ALL (SELECT a FROM s) FROM r",
                "SELECT b, a = ALL (SELECT a FROM s) FROM r",
                "SELECT b, (SELECT count(*) FROM s WHERE s.a = r.a) FROM r",
                "SELECT b, (SELECT max(b) FROM s WHERE s.a = r.a) FROM r",
                "SELECT b, (SELECT count(*) FROM s WHERE s.a > r.a) FROM r",
                "SELECT b, (SELECT sum(b) FROM s WHERE s.a = r.a AND s.b > r.b) FROM r",
                "SELECT b, (SELECT b FROM s WHERE s.a = r.a) FROM r",
                "SELECT b FROM r WHERE b = (SELECT max(b) FROM r r2 WHERE r2.a = r.a)",
                "SELECT r.b, x.n FROM r CROSS JOIN LATERAL (SELECT count(*) n FROM s WHERE s.a = r.a) x",
                "SELECT r.b, x.b FROM r LEFT JOIN LATERAL (SELECT DISTINCT b FROM s WHERE s.a = r.a) x ON true"));
    }

    @Test
    void testAggregations()
    {
        assertEquivalent(
                ImmutableList.of(
                        "SELECT s.b, count(*) FROM r JOIN s ON r.a = s.a GROUP BY s.b",
                        "SELECT s.b, sum(r.b), count(r.b) FROM r JOIN s ON r.a = s.a GROUP BY s.b",
                        "SELECT s.b, min(r.b) FROM r LEFT JOIN s ON r.a = s.a GROUP BY s.b",
                        "SELECT r.b, count(s.b) FROM r LEFT JOIN s ON r.a = s.a GROUP BY r.b",
                        "SELECT r.a, count(s.b) FROM (SELECT DISTINCT a FROM r) r LEFT JOIN s ON r.a = s.a GROUP BY r.a",
                        "SELECT count(*) FROM r CROSS JOIN s",
                        "SELECT r.b, count(*) FROM r CROSS JOIN s GROUP BY r.b",
                        "SELECT count(*), sum(s.b) FROM r JOIN s ON r.a = s.a",
                        "SELECT a, b, count(*) FROM r GROUP BY ROLLUP (a, b)",
                        "SELECT a, b, max(c) FROM r GROUP BY CUBE (a, b) HAVING a > 0",
                        "SELECT a, count(*) FROM r GROUP BY ROLLUP (a) HAVING a IS NULL",
                        "SELECT a, b, count(*) FROM r GROUP BY GROUPING SETS ((a), (b), ())",
                        "SELECT a, count(DISTINCT b) FROM r GROUP BY a",
                        "SELECT a, b, IF(CAST(NULL AS boolean), c, 1) FROM (SELECT a, count(DISTINCT a) b, max(c) c FROM r GROUP BY a)",
                        "SELECT a, count(DISTINCT b), count(DISTINCT c) FROM r GROUP BY a",
                        "SELECT count(DISTINCT b), count(c) FROM r",
                        "SELECT a, count(DISTINCT b), count(*) FROM r GROUP BY a",
                        "SELECT a, sum(CASE WHEN b > 0 THEN c ELSE 0 END), sum(c) FROM r GROUP BY a",
                        "SELECT a, count(*) FILTER (WHERE b > 0) FROM r GROUP BY a",
                        "SELECT a, sum(n) FROM (SELECT a, count(*) n FROM r GROUP BY a UNION ALL SELECT a, count(*) n FROM s GROUP BY a) GROUP BY a",
                        "SELECT a, count(*) FROM (SELECT a FROM r UNION ALL SELECT b FROM s) GROUP BY a"),
                ImmutableList.of("1000_1000_1000", "100000000_10_10", "10_100000000_10", "100000000_1000000_10"));
    }

    @Test
    void testSetOperations()
    {
        assertEquivalent(
                ImmutableList.of(
                        "SELECT a FROM r INTERSECT SELECT a FROM s",
                        "SELECT a, b FROM r INTERSECT ALL SELECT a, b FROM s",
                        "SELECT a FROM r EXCEPT SELECT a FROM s",
                        "SELECT a FROM r EXCEPT ALL SELECT a FROM s",
                        "SELECT a FROM r INTERSECT SELECT a FROM s INTERSECT SELECT a FROM t",
                        "SELECT a FROM r EXCEPT SELECT a FROM s EXCEPT SELECT a FROM t",
                        "SELECT r.b FROM r JOIN s ON r.a = s.a INTERSECT SELECT b FROM t",
                        "SELECT r.b FROM r LEFT JOIN s ON r.a = s.a INTERSECT SELECT b FROM t",
                        "SELECT a FROM r INTERSECT (SELECT s.b FROM s JOIN t ON s.a = t.a)",
                        "SELECT a FROM r UNION SELECT a FROM s",
                        "SELECT a FROM (SELECT a FROM r UNION ALL SELECT b FROM s) WHERE a > 0",
                        "SELECT r.b FROM r JOIN s ON r.a = s.a EXCEPT SELECT b FROM t",
                        "SELECT r.b FROM r JOIN s ON r.a = s.a INTERSECT ALL SELECT b FROM t"),
                ImmutableList.of("1000_1000_1000", "100000_10_10", "10_100000_10", "10_10_100000"));
    }

    @Test
    void testConditions()
    {
        assertEquivalent(ImmutableList.of(
                "SELECT a FROM r WHERE NOT (a > 0 AND b > 0)",
                "SELECT a FROM r WHERE NOT (a > 0 OR b IS NULL)",
                "SELECT a = a, a <> a, a IS NOT DISTINCT FROM a FROM r",
                "SELECT a FROM r WHERE a = a",
                "SELECT CASE WHEN a > 0 THEN true ELSE false END, CASE WHEN a > 0 THEN false ELSE true END FROM r",
                "SELECT CASE WHEN a > 0 THEN b > 0 END, IF(a > 0, b = 1, CAST(NULL AS boolean)) FROM r",
                "SELECT CASE WHEN a > 0 THEN 1 WHEN a > 0 THEN 2 WHEN a <= 0 THEN 3 ELSE 4 END FROM r",
                "SELECT CASE a WHEN 1 THEN 2 WHEN 2 THEN b WHEN NULL THEN 4 ELSE 5 END FROM r",
                "SELECT CASE a WHEN 1 THEN 2 WHEN b THEN 3 WHEN NULL THEN 4 ELSE 5 END FROM r",
                "SELECT a FROM r WHERE CASE WHEN a > 0 THEN b > 0 ELSE false END",
                "SELECT a FROM r WHERE CASE WHEN a > 0 THEN b > 0 ELSE NULL END IS NULL",
                "SELECT a IN (1, 2, NULL), a NOT IN (1, b) FROM r",
                "SELECT a BETWEEN 0 AND b, a NOT BETWEEN b AND 1 FROM r",
                "SELECT nullif(a, b), coalesce(a, b, 1), coalesce(NULL, a) FROM r",
                "SELECT a FROM r WHERE (a > 0 AND b > 0) OR (a > 0 AND c > 0)",
                "SELECT a FROM r WHERE (a = 1 AND b = 1) OR (a = 1 AND b = 2) OR a IS NULL",
                "SELECT a FROM r WHERE (a > 0 AND a < 0) IS NULL",
                "SELECT (a > 0) = (b > 0), (a > 0) <> true FROM r",
                "SELECT a FROM r WHERE a = b AND b = c AND a > 0",
                "SELECT a FROM r WHERE a = 1 AND b = a AND c > b",
                "SELECT TRY(10 / b), IF(b <> 0, 10 / b), 10 / nullif(b, 0) FROM r"));
    }

    private void assertEquivalent(List<String> queries)
    {
        assertEquivalent(queries, ImmutableList.of("1000_1000_1000"));
    }

    private void assertEquivalent(List<String> queries, List<String> schemas)
    {
        List<String> problems = queries.parallelStream()
                .flatMap(query -> schemas.stream().flatMap(schema -> Stream.of(Optimizer.values())
                        .filter(optimizer -> optimizer != Optimizer.V2_NORMALIZER || schema.equals(schemas.getFirst()))
                        .flatMap(optimizer -> check(query, schema, optimizer))))
                .collect(toImmutableList());
        assertThat(problems).isEmpty();
    }

    private Stream<String> check(@Language("SQL") String query, String schema, Optimizer optimizer)
    {
        Session session = plans.session(schema);
        try {
            PlanNode optimized = plans.optimize(session, query, optimizer);
            Verdict verdict = verifier.verify(plans.original(session, query), optimized);
            return verdict.kind() == EQUIVALENT ? Stream.empty() : Stream.of("%s %s: %s%n%s".formatted(optimizer, schema, query, verdict));
        }
        catch (RuntimeException e) {
            return Stream.of("%s %s: %s%n%s".formatted(optimizer, schema, query, e));
        }
    }

    /**
     * Checks for many predicates whether an outer join can become another join, and not only the ones that a query has
     */
    @Test
    void testUnusedOuterJoinRows()
    {
        List<String> predicates = ImmutableList.of(
                "s.b > 0",
                "r.b > 0",
                "s.b = r.b",
                "s.b IS NULL",
                "s.b IS NOT NULL",
                "NOT (s.b IS NULL)",
                "coalesce(s.b, 1) > 0",
                "coalesce(s.b, 0) > 0",
                "s.b > 0 OR r.b > 0",
                "s.b > 0 OR s.c > 0",
                "s.b > 0 OR s.c IS NULL",
                "s.b > 0 AND r.b IS NULL",
                "s.b IS NOT DISTINCT FROM r.b",
                "s.b IS DISTINCT FROM 1",
                "CASE WHEN s.b > 0 THEN true END",
                "CASE WHEN s.b > 0 THEN false ELSE true END",
                "(s.b > 0) IS NULL",
                "s.b NOT IN (1, 2)",
                "IF(s.b IS NULL, r.b > 0, s.c > 0)",
                "TRY(10 / s.b) > 2",
                "s.b = s.b",
                "NOT (s.b > 0 AND r.b > 0)");
        int changed = 0;
        for (String type : ImmutableList.of("LEFT", "RIGHT", "FULL")) {
            for (String predicate : predicates) {
                PlanNode plan = plans.original("SELECT * FROM r %s JOIN s ON r.a = s.a WHERE %s".formatted(type, predicate));
                FilterNode filter = find(plan, FilterNode.class);
                JoinNode join = find(filter, JoinNode.class);
                Expression condition = filter.getPredicate();
                JoinNode simplified = new UnusedOuterJoinRows(plans.plannerContext(), plans.session("1000_1000_1000"), new SymbolAllocator(join.getOutputSymbols())).remove(join, condition);
                if (simplified.getType() == join.getType()) {
                    continue;
                }
                changed++;
                PlanNodeIdAllocator ids = new PlanNodeIdAllocator(1000);
                assertThat(new PlanVerifier(3).verify(new FilterNode(ids.getNextId(), join, condition), new FilterNode(ids.getNextId(), simplified, condition)).kind())
                        .as("%s to %s for %s", join.getType(), simplified.getType(), predicate)
                        .isEqualTo(EQUIVALENT);
            }
        }
        assertThat(changed).isGreaterThan(predicates.size() / 2);
    }

    private static <T extends PlanNode> T find(PlanNode plan, Class<T> type)
    {
        return searchFrom(plan)
                .where(type::isInstance)
                .findFirst()
                .map(type::cast)
                .orElseThrow();
    }
}
