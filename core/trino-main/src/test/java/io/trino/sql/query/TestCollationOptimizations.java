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
package io.trino.sql.query;

import io.trino.Session;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

/// Optimizer rewrites that assume equal values are the same value must not apply to collated
/// strings, where `'a'` and `'A'` can be equal under the collation and still be told apart.
/// Each case has an uncollated control that the rewrite still applies to.
@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestCollationOptimizations
{
    private static final String CASE_VARIANTS = "(VALUES 'a' COLLATE unicode_ci, 'A' COLLATE unicode_ci) t(ci)";

    private final QueryAssertions assertions = new QueryAssertions();

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testFilterStaysAboveGroupsOfCollatedKeys()
    {
        // a filter telling apart strings of one group must not split the group
        assertThat(assertions.query("SELECT * FROM (SELECT ci, count(*) OVER (PARTITION BY ci) c FROM %s) WHERE CAST(ci AS varchar) = 'A'".formatted(CASE_VARIANTS)))
                .matches("VALUES ('A' COLLATE unicode_ci, BIGINT '2')");
        assertThat(assertions.query("SELECT c FROM (SELECT ci, count(*) c FROM %s GROUP BY ci) WHERE CAST(ci AS varchar) IN ('a', 'A')".formatted(CASE_VARIANTS)))
                .matches("VALUES BIGINT '2'");
        assertThat(assertions.query("SELECT count(*) FROM %s GROUP BY ci HAVING CAST(arbitrary(ci) AS varchar) IN ('a', 'A') AND count(*) = 2".formatted(CASE_VARIANTS)))
                .matches("VALUES BIGINT '2'");
        assertThat(assertions.query("SELECT max(rn) FROM (SELECT ci, row_number() OVER (PARTITION BY ci) rn FROM %s) WHERE CAST(ci AS varchar) IN ('a', 'A')".formatted(CASE_VARIANTS)))
                .matches("VALUES BIGINT '2'");
        assertThat(assertions.query("SELECT count(*) FROM (SELECT ci, rank() OVER (PARTITION BY ci ORDER BY CAST(ci AS varchar)) r FROM %s) WHERE r = 1 AND CAST(ci AS varchar) = 'a'".formatted(CASE_VARIANTS)))
                .matches("VALUES BIGINT '0'");
        assertThat(assertions.query("SELECT count(DISTINCT ci), count(*) FROM (SELECT * FROM %s) WHERE CAST(ci AS varchar) = 'A'".formatted(CASE_VARIANTS)))
                .matches("VALUES (BIGINT '1', BIGINT '1')");
        // an uncollated key: the filter is pushed below and the group is the value's own
        assertThat(assertions.query("SELECT * FROM (SELECT x, count(*) OVER (PARTITION BY x) c FROM (VALUES 'a', 'A') t(x)) WHERE x = 'A'"))
                .matches("VALUES ('A', BIGINT '1')");
    }

    @Test
    public void testUnionOfCollatedConstants()
    {
        // constants equal under a collation are not the same constant
        assertThat(assertions.query("SELECT CAST(c AS varchar) FROM (SELECT x, 'A' COLLATE unicode_ci c FROM (VALUES 1, 2) t(x) UNION ALL SELECT x, 'a' COLLATE unicode_ci FROM (VALUES 1, 2) t(x))"))
                .matches("VALUES varchar 'A', varchar 'A', varchar 'a', varchar 'a'");
        assertThat(assertions.query("SELECT CAST(c AS varchar), count(*) FROM (SELECT x, 'x' COLLATE unicode_ci c FROM (VALUES 1, 2) t(x) UNION ALL SELECT x, 'y' COLLATE unicode_ci FROM (VALUES 1, 2) t(x)) GROUP BY c"))
                .matches("VALUES (varchar 'x', BIGINT '2'), (varchar 'y', BIGINT '2')");
        // a join on a collated key does not transfer a constant from one side to the other
        assertThat(assertions.query("SELECT CAST(r.k AS varchar) FROM (SELECT 'a' COLLATE unicode_ci k) l JOIN (VALUES 'a' COLLATE unicode_ci, 'A' COLLATE unicode_ci) r(k) ON l.k = r.k"))
                .matches("VALUES varchar 'a', varchar 'A'");
    }

    @Test
    public void testDuplicateInsensitiveJoinKeepsCollatedMatches()
    {
        // every build row matching a probe row under the collation can hold a different string
        Session session = Session.builder(assertions.getDefaultSession())
                .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                .setSystemProperty(JOIN_REORDERING_STRATEGY, "NONE")
                .build();
        assertThat(assertions.query(session,
                """
                SELECT DISTINCT CAST(r.ci AS varchar)
                FROM (VALUES 'a' COLLATE unicode_ci, 'b' COLLATE unicode_ci, 'c' COLLATE unicode_ci) l(ci)
                JOIN (VALUES 'a' COLLATE unicode_ci, 'A' COLLATE unicode_ci) r(ci) ON l.ci = r.ci
                """))
                .matches("VALUES varchar 'a', varchar 'A'");
    }

    @Test
    public void testPreAggregationKeepsCollatedSpellings()
    {
        // grouping by the case operand would merge the spellings the case conditions tell apart
        assertThat(assertions.query(
                """
                SELECT k,
                    sum(CASE WHEN CAST(ci AS varchar) = 'a' THEN x END),
                    sum(CASE WHEN CAST(ci AS varchar) = 'A' THEN x END),
                    sum(CASE WHEN CAST(ci AS varchar) = 'b' THEN x END),
                    sum(CASE WHEN CAST(ci AS varchar) = 'B' THEN x END)
                FROM (VALUES (1, 'a' COLLATE unicode_ci, 1), (1, 'A' COLLATE unicode_ci, 10)) t(k, ci, x)
                GROUP BY k
                """))
                .matches("VALUES (1, BIGINT '1', BIGINT '10', CAST(NULL AS bigint), CAST(NULL AS bigint))");
    }
}
