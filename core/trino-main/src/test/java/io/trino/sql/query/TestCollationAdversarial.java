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

import com.google.common.collect.ImmutableList;
import io.trino.Session;
import io.trino.execution.StoredPreparedStatement;
import io.trino.spi.type.Collation;
import io.trino.spi.type.CollationComparison;
import io.trino.testing.MaterializedResult;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.spi.StandardErrorCode.COLLATION_MISMATCH;
import static io.trino.spi.StandardErrorCode.COLLATION_NOT_FOUND;
import static io.trino.spi.StandardErrorCode.EXPRESSION_NOT_AGGREGATE;
import static io.trino.spi.StandardErrorCode.EXPRESSION_NOT_IN_DISTINCT;
import static io.trino.spi.StandardErrorCode.INVALID_COLUMN_REFERENCE;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.StandardErrorCode.INVALID_SESSION_PROPERTY;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.TYPE_MISMATCH;
import static io.trino.type.collation.CollationRegistry.collationRegistry;
import static java.util.Locale.ENGLISH;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

/// Adversarial queries over collated strings: forms that existing tests do not reach, and
/// forms whose plans rewrite comparisons, so a missed collation would give a wrong result
/// rather than an error. Case ids refer to `adversarial-tests.md`. Where the expected value
/// depends on ICU's root collation, it is computed with the engine's own comparison, so the test
/// checks that every operator agrees with it.
@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestCollationAdversarial
{
    private final QueryAssertions assertions = new QueryAssertions();
    private final Session ci = assertions.sessionBuilder().setCollation(Optional.of(collationRegistry().parseCollation("unicode_ci"))).build();
    private final Session basic = assertions.sessionBuilder().setCollation(Optional.of(collationRegistry().parseCollation("ucs_basic"))).build();

    // 100,000 rows of 100 keys, each spelled in lower case in half of its rows and in upper case in the other half
    private static final String MIXED_KEYS =
            """
            (SELECT CASE WHEN (n + m) % 2 = 0 THEN 'key' || CAST(n % 100 AS varchar) ELSE upper('key' || CAST(n % 100 AS varchar)) END x
             FROM UNNEST(sequence(1, 10000)) a(n) CROSS JOIN UNNEST(sequence(1, 10)) b(m))""";
    private static final String LOWER_KEYS = "(SELECT 'key' || CAST(n AS varchar) y FROM UNNEST(sequence(0, 99)) a(n))";
    private static final String U_CI = " FROM (VALUES ('a' COLLATE unicode, 'A' COLLATE unicode_ci)) t(u, ci)";

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    // ---- CMP: quantified comparisons, which the planner rewrites to min and max -------------

    @Test
    public void testQuantifiedComparisonsRewrittenToBounds()
    {
        // CMP-01, CMP-02: x > ALL is x > max(y); the code-point max of ('a', 'B') is 'a'
        assertThat(assertions.query("SELECT 'b' COLLATE unicode_ci > ALL (SELECT y FROM (VALUES 'a', 'B') t(y))"))
                .matches("VALUES false");
        assertThat(assertions.query(ci, "SELECT 'b' > ALL (SELECT y FROM (VALUES 'a', 'B') t(y))"))
                .matches("VALUES false");
        // CMP-03, CMP-04: x = ALL is min = max AND x = max
        assertThat(assertions.query("SELECT 'A' COLLATE unicode_ci = ALL (SELECT y FROM (VALUES 'a', 'A') t(y))"))
                .matches("VALUES true");
        assertThat(assertions.query(ci, "SELECT 'A' = ALL (SELECT y FROM (VALUES 'a', 'A') t(y))"))
                .matches("VALUES true");
        // CMP-05: <> ALL is NOT IN
        assertThat(assertions.query("SELECT 'a' COLLATE unicode_ci <> ALL (SELECT y FROM (VALUES 'A', 'b') t(y))"))
                .matches("VALUES false");
        // CMP-06: x > ANY is x > min(y); the code-point min of ('a', 'B') is 'B'
        assertThat(assertions.query("SELECT 'b' COLLATE unicode_ci > ANY (SELECT y FROM (VALUES 'a', 'B') t(y))"))
                .matches("VALUES true");
    }

    // ---- CMP: predicates and special forms under the SQL-session collation -------------------

    @Test
    public void testSessionCollationPredicateValues()
    {
        // CMP-07 .. CMP-10
        assertThat(assertions.query("SELECT 'B' BETWEEN 'a' AND 'c'")).matches("VALUES false");
        assertThat(assertions.query(ci, "SELECT 'B' BETWEEN 'a' AND 'c'")).matches("VALUES true");
        assertThat(assertions.query(ci, "SELECT nullif('a', 'A')")).matches("VALUES CAST(NULL AS varchar(1))");
        assertThat(assertions.query(ci, "SELECT CAST(greatest('ä', 'z') AS varchar), CAST(least('ä', 'z') AS varchar)"))
                .matches("VALUES (varchar 'z', varchar 'ä')");
        assertThat(assertions.query("SELECT CAST(greatest('ä', 'z') AS varchar)")).matches("VALUES varchar 'ä'");
        assertThat(assertions.query(ci, "SELECT 'a' IS DISTINCT FROM 'A', 'a' IS NOT DISTINCT FROM 'A'"))
                .matches("VALUES (false, true)");
        // CMP-28
        assertThat(assertions.query(ci, "SELECT coalesce(NULL, 'a') = 'A', CASE WHEN 'a' = 'A' THEN 1 ELSE 0 END"))
                .matches("VALUES (true, 1)");
        // CMP-29: a long IN list, evaluated with a hash set
        String rows = IntStream.rangeClosed(1, 30).mapToObj(i -> (i % 2 == 0 ? "'k%s'" : "'K%s'").formatted(i)).collect(joining(", "));
        String items = IntStream.rangeClosed(1, 30).mapToObj(i -> (i % 2 == 0 ? "'K%s'" : "'k%s'").formatted(i)).collect(joining(", "));
        assertThat(assertions.query(ci, "SELECT count(*) FROM (VALUES %s) t(x) WHERE x IN (%s)".formatted(rows, items)))
                .matches("VALUES BIGINT '30'");
        assertThat(assertions.query("SELECT count(*) FROM (VALUES %s) t(x) WHERE x IN (%s)".formatted(rows, items)))
                .matches("VALUES BIGINT '0'");
    }

    // ---- CMP: composites, ordering of rows and arrays ------------------------------------------

    @Test
    public void testCompositeOrdering()
    {
        // CMP-11 .. CMP-13
        assertThat(assertions.query("SELECT ROW('a' COLLATE unicode_ci, 'b') < ROW('A', 'c')")).matches("VALUES true");
        assertThat(assertions.query("SELECT ARRAY['ä' COLLATE unicode] < ARRAY['z'], ARRAY['ä'] < ARRAY['z']")).matches("VALUES (true, false)");
        assertThat(assertions.query("SELECT ROW('a' COLLATE unicode_ci, NULL) = ROW('A', NULL)")).matches("VALUES CAST(NULL AS boolean)");
    }

    // ---- CMP: characters ICU ignores, expands, or composes -----------------------------------

    @Test
    public void testSpecialCharacters()
    {
        // CMP-14: a control character below the space is ignorable under ICU, and sorts below the padding by code point
        assertThat(assertions.query("SELECT ('a' || chr(1)) COLLATE unicode = 'a', ('a' || chr(1)) COLLATE ucs_basic_pad < 'a'"))
                .matches("VALUES (%s, true)".formatted(equal("unicode", "a\u0001", "a")));
        // CMP-15: a string of ignorable characters equals the empty string, and does not count toward the padding
        assertThat(assertions.query("SELECT '' COLLATE unicode_ci = chr(8203), '' COLLATE ucs_basic = chr(8203), '' COLLATE unicode_ci_pad = chr(8203) || ' '"))
                .matches("VALUES (true, false, true)");
        // CMP-16 .. CMP-18
        assertThat(assertions.query("SELECT 'ß' COLLATE unicode_ci = 'SS', 'ß' COLLATE unicode = 'ss'"))
                .matches("VALUES (%s, %s)".formatted(equal("unicode_ci", "ß", "SS"), equal("unicode", "ß", "ss")));
        assertThat(assertions.query("SELECT 'é' COLLATE unicode = 'e' || chr(769), 'é' COLLATE ucs_basic = 'e' || chr(769)"))
                .matches("VALUES (%s, false)".formatted(equal("unicode", "é", "é")));
        assertThat(assertions.query("SELECT 'İ' COLLATE unicode_ci = 'i', 'İ' COLLATE unicode_ci = 'i' || chr(775), 'ı' COLLATE unicode_ci = 'i'"))
                .matches("VALUES (%s, %s, %s)".formatted(equal("unicode_ci", "İ", "i"), equal("unicode_ci", "İ", "i̇"), equal("unicode_ci", "ı", "i")));
        // CMP-19, CMP-20: a value of a bounded type equals a longer constant under the collation
        assertThat(assertions.query("SELECT count(*) FROM (SELECT CAST(x AS varchar(1)) COLLATE unicode_ci k FROM (VALUES 'ß') t(x)) WHERE k = 'SS'"))
                .matches("VALUES BIGINT '%s'".formatted(equal("unicode_ci", "ß", "SS") ? 1 : 0));
        assertThat(assertions.query("SELECT count(*) FROM (SELECT CAST(x AS varchar(1)) COLLATE ucs_basic_pad k FROM (VALUES 'a') t(x)) WHERE k = 'a   '"))
                .matches("VALUES BIGINT '1'");
        // CMP-21
        assertThat(assertions.query("SELECT ('a ' COLLATE unicode_ci_pad) IN ('A', 'b')")).matches("VALUES true");
    }

    // ---- CMP: LIKE escape, combination of explicit collations, casts --------------------------

    @Test
    public void testEscapeAndCombination()
    {
        // CMP-22, CMP-23: the escape character takes part in determining the collation (ISO/IEC 9075-2 8.5)
        assertThat(assertions.query("SELECT 'a_' LIKE 'a#_' ESCAPE '#' COLLATE unicode_ci")).failure().hasErrorCode(NOT_SUPPORTED);
        assertThat(assertions.query("SELECT x LIKE 'A%' ESCAPE '#' COLLATE ucs_basic FROM (VALUES 'Abc' COLLATE unicode_ci) t(x)")).matches("VALUES true");
        // CMP-24 .. CMP-26: explicit collations conflict when combined, whether or not the result is compared (9.5)
        assertThat(assertions.query("SELECT 'a' COLLATE unicode || 'b' COLLATE unicode_ci")).failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT ARRAY['a' COLLATE unicode, 'b' COLLATE unicode_ci]")).failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT greatest('a' COLLATE unicode, 'b' COLLATE unicode_ci)")).failure().hasErrorCode(COLLATION_MISMATCH);
        // CMP-27: a map's keys and values combine separately
        assertThat(assertions.query("SELECT CAST(m['a'] AS varchar), COLLATION FOR (m['a']) FROM (SELECT map(ARRAY['a' COLLATE unicode], ARRAY['b' COLLATE unicode_ci]) m)"))
                .matches("VALUES (varchar 'b', varchar 'unicode_ci')");
        // CMP-30: a function result that does not derive from its arguments' text is implicit in the default collation
        assertThat(assertions.query("SELECT format('%s', 'a') = x FROM (VALUES 'A' COLLATE unicode_ci) t(x)")).failure().hasErrorCode(COLLATION_MISMATCH);
        // CMP-31, CMP-32
        assertThat(assertions.query("SELECT CAST('12' COLLATE unicode_ci AS bigint), CAST('a' COLLATE unicode_ci AS varbinary) = CAST('A' AS varbinary)"))
                .matches("VALUES (BIGINT '12', false)");
        assertThat(assertions.query("SELECT TRY_CAST(ROW('a') AS row(f varchar COLLATE unicode_ci))"))
                .failure().hasMessageContaining("COLLATE is not allowed in a CAST target type");
    }

    // ---- JOIN ------------------------------------------------------------------------------

    @Test
    public void testOuterAndNullSafeJoins()
    {
        // JOIN-01
        assertThat(assertions.query("SELECT CAST(l.x AS varchar), CAST(r.y AS varchar) FROM (VALUES 'a' COLLATE unicode_ci, 'b' COLLATE unicode_ci) l(x) LEFT JOIN (VALUES 'A' COLLATE unicode_ci) r(y) ON l.x = r.y"))
                .matches("VALUES (varchar 'a', varchar 'A'), (varchar 'b', NULL)");
        // JOIN-02: the merged column of a full join keeps the value of the side that has one
        assertThat(assertions.query(ci, "SELECT CAST(k AS varchar) FROM (VALUES 'a', 'c') l(k) FULL JOIN (VALUES 'A', 'b') r(k) USING (k)"))
                .matches("VALUES varchar 'a', varchar 'c', varchar 'b'");
        // JOIN-03
        assertThat(assertions.query("SELECT * FROM (VALUES 'a' COLLATE unicode_ci) l(k) NATURAL JOIN (VALUES 'A') r(k)")).failure().hasErrorCode(NOT_SUPPORTED);
        // JOIN-04, JOIN-05: a disjunction is a filter over a cross join
        assertThat(assertions.query("SELECT count(*) FROM (VALUES (1, 'a' COLLATE unicode_ci)) l(id, x) JOIN (VALUES (2, 'A' COLLATE unicode_ci)) r(id, y) ON l.x = r.y OR l.id = r.id"))
                .matches("VALUES BIGINT '1'");
        assertThat(assertions.query(ci, "SELECT count(*) FROM (VALUES (1, 'a')) l(id, x) JOIN (VALUES (2, 'A')) r(id, y) ON l.x = r.y OR l.id = r.id"))
                .matches("VALUES BIGINT '1'");
        // JOIN-06
        assertThat(assertions.query("SELECT count(*) FROM (VALUES 'a' COLLATE unicode_ci, NULL) l(x) JOIN (VALUES 'A' COLLATE unicode_ci, NULL) r(y) ON l.x IS NOT DISTINCT FROM r.y"))
                .matches("VALUES BIGINT '2'");
    }

    @Test
    public void testSubqueriesUnderSessionCollation()
    {
        // JOIN-07 .. JOIN-10
        assertThat(assertions.query(ci, "SELECT count(*) FROM (VALUES 'a', 'B', 'c') t(x) WHERE x IN (SELECT y FROM (VALUES 'A', 'b') s(y))"))
                .matches("VALUES BIGINT '2'");
        assertThat(assertions.query(ci, "SELECT count(*) FROM (VALUES 'a', 'b') t(x) WHERE x NOT IN (SELECT y FROM (VALUES 'A') s(y))"))
                .matches("VALUES BIGINT '1'");
        assertThat(assertions.query(ci, "SELECT count(*) FROM (VALUES 'a', 'b') t(x) WHERE x NOT IN (SELECT y FROM (VALUES 'A', NULL) s(y))"))
                .matches("VALUES BIGINT '0'");
        assertThat(assertions.query(ci, "SELECT x FROM (VALUES 'a', 'b') l(x) WHERE EXISTS (SELECT 1 FROM (VALUES 'A') r(y) WHERE r.y = l.x)"))
                .matches("VALUES 'a'");
        assertThat(assertions.query(ci, "SELECT x, (SELECT count(*) FROM (VALUES 'A', 'a', 'b') r(y) WHERE r.y = l.x) FROM (VALUES 'a', 'b') l(x)"))
                .matches("VALUES ('a', BIGINT '2'), ('b', BIGINT '1')");
    }

    @Test
    public void testDecorrelationKeepsInnerValues()
    {
        // JOIN-11: an inner string equal to the outer one under the collation is not a constant
        assertThat(assertions.query("SELECT (SELECT count(DISTINCT CAST(r.y AS varchar)) FROM (VALUES 'a' COLLATE unicode_ci, 'A' COLLATE unicode_ci) r(y) WHERE r.y = l.x) FROM (VALUES 'a' COLLATE unicode_ci) l(x)"))
                .matches("VALUES BIGINT '2'");
        // JOIN-12
        assertThat(assertions.query("SELECT CAST(l.x AS varchar), c FROM (VALUES 'a' COLLATE unicode_ci) l(x) CROSS JOIN LATERAL (SELECT count(*) c FROM (VALUES 'A' COLLATE unicode_ci, 'a' COLLATE unicode_ci, 'b' COLLATE unicode_ci) r(y) WHERE r.y = l.x)"))
                .matches("VALUES (varchar 'a', BIGINT '2')");
        // JOIN-13: the inner value must not be replaced by the outer one
        assertThat(assertions.query("SELECT (SELECT max(CAST(r.y AS varchar)) FROM (VALUES 'A' COLLATE unicode_ci) r(y) WHERE r.y = l.x) FROM (VALUES 'a' COLLATE unicode_ci) l(x)"))
                .matches("VALUES varchar 'A'");
        assertThat(assertions.query(ci, "SELECT (SELECT max(CAST(r.y AS varchar)) FROM (VALUES 'A') r(y) WHERE r.y = l.x) FROM (VALUES 'a') l(x)"))
                .matches("VALUES varchar 'A'");
    }

    @Test
    public void testCompositeAndRangeJoinKeys()
    {
        // JOIN-14, JOIN-15: composite keys hash their strings under the collation
        assertThat(assertions.query("SELECT count(*) FROM (VALUES ARRAY['a' COLLATE unicode_ci]) l(x) JOIN (VALUES ARRAY['A' COLLATE unicode_ci]) r(y) ON l.x = r.y"))
                .matches("VALUES BIGINT '1'");
        assertThat(assertions.query("SELECT count(*) FROM (VALUES ROW('a ' COLLATE ucs_basic_pad)) l(x) JOIN (VALUES ROW('a' COLLATE ucs_basic_pad)) r(y) ON l.x = r.y"))
                .matches("VALUES BIGINT '1'");
        // JOIN-18: equality inference must not rewrite a function of one key into a function of the other
        assertThat(assertions.query("SELECT count(*) FROM (VALUES 'a' COLLATE ucs_basic_pad) l(x) JOIN (VALUES 'a  ' COLLATE ucs_basic_pad) r(y) ON l.x = r.y WHERE length(r.y) = 3"))
                .matches("VALUES BIGINT '1'");
        // JOIN-19, JOIN-20: a range condition beside an equi-join condition; by code point 'b' > 'C'
        String collated = "SELECT count(*) FROM (VALUES (1, 'b' COLLATE unicode_ci)) l(id, x) JOIN (VALUES (1, 'A' COLLATE unicode_ci), (1, 'a' COLLATE unicode_ci), (1, 'C' COLLATE unicode_ci)) r(id, y) ON l.id = r.id AND l.x > r.y";
        assertThat(assertions.query(collated)).matches("VALUES BIGINT '2'");
        String plain = "SELECT count(*) FROM (VALUES (1, 'b')) l(id, x) JOIN (VALUES (1, 'A'), (1, 'a'), (1, 'C')) r(id, y) ON l.id = r.id AND l.x > r.y";
        assertThat(assertions.query(ci, plain)).matches("VALUES BIGINT '2'");
        assertThat(assertions.query(plain)).matches("VALUES BIGINT '3'");
        // JOIN-21
        Session dynamicFilters = Session.builder(ci).setSystemProperty(ENABLE_DYNAMIC_FILTERING, "true").setSystemProperty(JOIN_DISTRIBUTION_TYPE, "PARTITIONED").build();
        assertThat(assertions.query(dynamicFilters, "SELECT count(*) FROM (VALUES 'a') l(x) JOIN (VALUES 'A') r(y) ON l.x = r.y"))
                .matches("VALUES BIGINT '1'");
        // JOIN-22
        assertThat(assertions.query("SELECT CAST(r.y AS varchar) FROM (VALUES 'zz') l(x) CROSS JOIN NEAREST (FROM (VALUES 'a' COLLATE unicode_ci, 'A' COLLATE unicode_ci, 'B' COLLATE unicode_ci) t(y) MATCH y <= l.x COLLATE unicode_ci) r"))
                .matches("VALUES varchar 'B'");
    }

    @Test
    public void testManyRowsAcrossPartitions()
    {
        // JOIN-16, JOIN-17, GRP-30: equal strings in different rows hash together through partitioned exchanges
        for (String distribution : new String[] {"PARTITIONED", "BROADCAST"}) {
            Session explicit = Session.builder(assertions.getDefaultSession()).setSystemProperty(JOIN_DISTRIBUTION_TYPE, distribution).build();
            Session session = Session.builder(ci).setSystemProperty(JOIN_DISTRIBUTION_TYPE, distribution).build();
            assertThat(assertions.query(explicit, "SELECT count(*) FROM %s r JOIN %s l ON r.x COLLATE unicode_ci = l.y".formatted(MIXED_KEYS, LOWER_KEYS)))
                    .as(distribution).matches("VALUES BIGINT '100000'");
            assertThat(assertions.query(session, "SELECT count(*) FROM %s r JOIN %s l ON r.x = l.y".formatted(MIXED_KEYS, LOWER_KEYS)))
                    .as(distribution).matches("VALUES BIGINT '100000'");
            assertThat(assertions.query(explicit, "SELECT count(*) FROM %s r JOIN %s l ON r.x = l.y".formatted(MIXED_KEYS, LOWER_KEYS)))
                    .as(distribution).matches("VALUES BIGINT '50000'");
        }
        assertThat(assertions.query("SELECT count(*) FROM (SELECT x COLLATE unicode_ci FROM %s GROUP BY 1)".formatted(MIXED_KEYS))).matches("VALUES BIGINT '100'");
        assertThat(assertions.query(ci, "SELECT count(*) FROM (SELECT x FROM %s GROUP BY x)".formatted(MIXED_KEYS))).matches("VALUES BIGINT '100'");
        assertThat(assertions.query("SELECT count(*) FROM (SELECT x FROM %s GROUP BY x)".formatted(MIXED_KEYS))).matches("VALUES BIGINT '200'");
        assertThat(assertions.query(ci, "SELECT count(DISTINCT x), approx_distinct(x) <= 110 FROM %s".formatted(MIXED_KEYS))).matches("VALUES (BIGINT '100', true)");
        assertThat(assertions.query(ci, "SELECT count(*) FROM (SELECT x FROM %1$s INTERSECT ALL SELECT y FROM %2$s)".formatted(MIXED_KEYS, LOWER_KEYS))).matches("VALUES BIGINT '100'");
    }

    // ---- GRP -------------------------------------------------------------------------------

    @Test
    public void testGroupingSetsUnderSessionCollation()
    {
        String data = " FROM (VALUES ('a', 'p'), ('A', 'P'), ('b', 'p')) t(x, y)";
        // GRP-01, GRP-02
        assertThat(assertions.query(ci, "SELECT count(*) FROM (SELECT x, y, count(*)" + data + " GROUP BY GROUPING SETS ((x), (x, y), ()))"))
                .matches("VALUES BIGINT '5'");
        assertThat(assertions.query(ci, "SELECT grouping(x, y), count(*)" + data + " GROUP BY CUBE (x, y)"))
                .skippingTypesCheck()
                .matches("VALUES (0, BIGINT '2'), (0, 1), (1, 2), (1, 1), (2, 3), (3, 3)");
        // GRP-03
        assertThat(assertions.query("SELECT k IS NULL, count(*) FROM (SELECT x COLLATE unicode_ci k FROM (VALUES 'a', 'A', 'b') t(x)) GROUP BY ROLLUP (k)"))
                .matches("VALUES (false, BIGINT '2'), (false, BIGINT '1'), (true, BIGINT '3')");
        // GRP-04: a column grouped under a collation is a grouping column, with one value per group,
        // but an expression over it that is not a grouping key is not
        assertThat(assertions.query("SELECT lower(x), count(*) FROM (VALUES 'a', 'A') t(x) GROUP BY x COLLATE unicode_ci")).matches("VALUES ('a', BIGINT '2')");
        assertThat(assertions.query("SELECT y, count(*) FROM (VALUES ('a', 1), ('A', 2)) t(x, y) GROUP BY x COLLATE unicode_ci")).failure().hasErrorCode(EXPRESSION_NOT_AGGREGATE);
        // GRP-05
        assertThat(assertions.query(ci, "SELECT count(*) FROM (VALUES 'a', 'A', 'b') t(x) GROUP BY x HAVING x = 'A'")).matches("VALUES BIGINT '2'");
        // GRP-04 control: the ordinal of an explicit key groups under it
        assertThat(assertions.query("SELECT count(*) FROM (SELECT x COLLATE unicode_ci, count(*) FROM (VALUES 'a', 'A') t(x) GROUP BY 1)")).matches("VALUES BIGINT '1'");
    }

    @Test
    public void testFiltersStayAboveSessionCollationGroups()
    {
        // GRP-06: the grouping column, relabeled back to its type, must not let a code-point filter split the group
        assertThat(assertions.query(ci, "SELECT count(*) FROM (SELECT x, count(*) c FROM (VALUES 'a', 'A', 'b') t(x) GROUP BY x) WHERE x COLLATE ucs_basic = 'A' AND c = 1"))
                .matches("VALUES BIGINT '0'");
        // GRP-07: likewise for a window partition
        assertThat(assertions.query(ci, "SELECT c FROM (SELECT x, count(*) OVER (PARTITION BY x) c FROM (VALUES 'a', 'A') t(x)) WHERE x COLLATE ucs_basic = 'A'"))
                .matches("VALUES BIGINT '2'");
    }

    @Test
    public void testDistinctAggregations()
    {
        // GRP-08, GRP-09: several distinct aggregations are rewritten to mark distinct or grouping
        assertThat(assertions.query(ci, "SELECT count(DISTINCT x), count(DISTINCT y) FROM (VALUES ('a', 'x'), ('A', 'X'), ('b', 'x')) t(x, y)"))
                .matches("VALUES (BIGINT '2', BIGINT '1')");
        assertThat(assertions.query("SELECT count(DISTINCT x COLLATE unicode_ci), count(DISTINCT y), sum(n) FROM (VALUES ('a', 'p', 1), ('A', 'p', 2)) t(x, y, n)"))
                .matches("VALUES (BIGINT '1', BIGINT '1', BIGINT '3')");
        // GRP-10, GRP-11
        assertThat(assertions.query(ci, "SELECT approx_distinct(x) FROM (VALUES 'a', 'A', 'b') t(x)")).matches("VALUES BIGINT '2'");
        assertThat(assertions.query("SELECT approx_distinct(x COLLATE unicode_ci) FROM (VALUES 'a', 'A', 'b') t(x)")).matches("VALUES BIGINT '2'");
        // GRP-27
        assertThat(assertions.query(ci, "SELECT count(*) FILTER (WHERE x = 'A') FROM (VALUES 'a', 'A', 'b') t(x)")).matches("VALUES BIGINT '2'");
        // GRP-35: distinct with a limit is its own operator
        assertThat(assertions.query("SELECT count(*) FROM (SELECT DISTINCT x COLLATE unicode_ci FROM (VALUES 'a', 'A', 'b', 'B') t(x) LIMIT 10)")).matches("VALUES BIGINT '2'");
        assertThat(assertions.query(ci, "SELECT count(*) FROM (SELECT DISTINCT x FROM (VALUES 'a', 'A', 'b', 'B') t(x) LIMIT 10)")).matches("VALUES BIGINT '2'");
    }

    @Test
    public void testMapBuildingAggregations()
    {
        // GRP-12 .. GRP-18: a map's keys are distinct under their own collation
        assertThat(assertions.query("SELECT cardinality(h), element_at(h, 'a') FROM (SELECT histogram(x COLLATE unicode_ci) h FROM (VALUES 'a', 'A') t(x))"))
                .matches("VALUES (BIGINT '1', BIGINT '2')");
        assertThat(assertions.query(ci, "SELECT cardinality(histogram(x)) FROM (VALUES 'a', 'A') t(x)")).matches("VALUES BIGINT '2'");
        assertThat(assertions.query("SELECT cardinality(map_agg(x COLLATE unicode_ci, n)) FROM (VALUES ('a', 1), ('A', 2)) t(x, n)")).matches("VALUES BIGINT '1'");
        assertThat(assertions.query(ci, "SELECT cardinality(map_agg(x, n)) FROM (VALUES ('a', 1), ('A', 2)) t(x, n)")).matches("VALUES BIGINT '2'");
        assertThat(assertions.query("SELECT cardinality(m), cardinality(element_at(m, 'A')) FROM (SELECT multimap_agg(x COLLATE unicode_ci, n) m FROM (VALUES ('a', 1), ('A', 2)) t(x, n))"))
                .matches("VALUES (BIGINT '1', BIGINT '2')");
        assertThat(assertions.query("SELECT cardinality(map_union(m)) FROM (VALUES map(ARRAY['a' COLLATE unicode_ci], ARRAY[1]), map(ARRAY['A' COLLATE unicode_ci], ARRAY[2])) t(m)"))
                .matches("VALUES BIGINT '1'");
        assertThat(assertions.query("SELECT cardinality(array_histogram(ARRAY['a' COLLATE unicode_ci, 'A', 'b']))")).matches("VALUES BIGINT '2'");
        // GRP-19, GRP-20: counting equal strings by code point is not supported
        assertThat(assertions.query("SELECT approx_most_frequent(2, x COLLATE unicode_ci, 10) FROM (VALUES 'a') t(x)")).failure().hasErrorCode(NOT_SUPPORTED);
        assertThat(assertions.query(ci, "SELECT approx_most_frequent(2, x, 10) FROM (VALUES 'a') t(x)")).failure().hasErrorCode(NOT_SUPPORTED);
    }

    @Test
    public void testOrderingAggregationsUnderSessionCollation()
    {
        // GRP-21 .. GRP-24
        assertThat(assertions.query(ci, "SELECT CAST(max(x) AS varchar), CAST(min(x) AS varchar) FROM (VALUES 'z', 'ä') t(x)")).matches("VALUES (varchar 'z', varchar 'ä')");
        assertThat(assertions.query("SELECT CAST(max(x) AS varchar), CAST(min(x) AS varchar) FROM (VALUES 'z', 'ä') t(x)")).matches("VALUES (varchar 'ä', varchar 'z')");
        assertThat(assertions.query(ci, "SELECT max_by(id, x), min_by(id, x) FROM (VALUES (1, 'z'), (2, 'ä')) t(id, x)")).matches("VALUES (1, 2)");
        assertThat(assertions.query("SELECT CAST(min(x COLLATE unicode, 2) AS array(varchar)) FROM (VALUES 'z', 'ä', 'a') t(x)")).matches("VALUES ARRAY[varchar 'a', varchar 'ä']");
        assertThat(assertions.query(ci, "SELECT CAST(min(x, 2) AS array(varchar)) FROM (VALUES 'z', 'ä', 'a') t(x)")).matches("VALUES ARRAY[varchar 'a', varchar 'ä']");
    }

    @Test
    public void testChecksumFollowsCollatedHash()
    {
        // GRP-25, GRP-26: checksum hashes with the type's hash, so equal strings checksum alike (a decision to document)
        assertThat(assertions.query("SELECT (SELECT checksum(x COLLATE unicode_ci) FROM (VALUES 'a') t(x)) = (SELECT checksum(x COLLATE unicode_ci) FROM (VALUES 'A') t(x))"))
                .matches("VALUES true");
        assertThat(assertions.query(ci, "SELECT (SELECT checksum(x) FROM (VALUES 'a') t(x)) = (SELECT checksum(x) FROM (VALUES 'A') t(x))"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT (SELECT checksum(x) FROM (VALUES 'a') t(x)) = (SELECT checksum(x) FROM (VALUES 'A') t(x))"))
                .matches("VALUES false");
    }

    @Test
    public void testCompositeDistinct()
    {
        // GRP-28, GRP-29: composites have no collation keys, so their hashes must follow the collation
        assertThat(assertions.query("SELECT count(DISTINCT ROW(x COLLATE unicode_ci)), count(DISTINCT ARRAY[x COLLATE unicode_ci]), count(DISTINCT map(ARRAY[1], ARRAY[x COLLATE unicode_ci])), count(DISTINCT map(ARRAY[x COLLATE unicode_ci], ARRAY[1])) FROM (VALUES 'a', 'A') t(x)"))
                .matches("VALUES (BIGINT '1', BIGINT '1', BIGINT '1', BIGINT '1')");
        assertThat(assertions.query(ci, "SELECT count(DISTINCT map(ARRAY[x], ARRAY[1])), count(DISTINCT map(ARRAY[1], ARRAY[x])) FROM (VALUES 'a', 'A') t(x)"))
                .matches("VALUES (BIGINT '2', BIGINT '1')");
    }

    @Test
    public void testGroupsOfSpecialCharacters()
    {
        // GRP-31, GRP-32
        assertThat(assertions.query("SELECT count(*) FROM (SELECT x COLLATE unicode_ci FROM (VALUES '', chr(8203), chr(8203) || chr(8203), NULL) t(x) GROUP BY 1)"))
                .matches("VALUES BIGINT '2'");
        List<String> sharpS = List.of("ß", "ss", "SS", "Ss");
        assertThat(assertions.query("SELECT count(*) FROM (SELECT x COLLATE unicode_ci FROM (VALUES 'ß', 'ss', 'SS', 'Ss') t(x) GROUP BY 1)"))
                .matches("VALUES BIGINT '%s'".formatted(classes("unicode_ci", sharpS)));
        assertThat(assertions.query("SELECT count(*) FROM (SELECT x COLLATE unicode FROM (VALUES 'é', 'e' || chr(769)) t(x) GROUP BY 1)"))
                .matches("VALUES BIGINT '%s'".formatted(classes("unicode", List.of("é", "é"))));
    }

    @Test
    public void testDistinctOrderingAndSessionUcsBasic()
    {
        // GRP-33: the sort key is not the select list's expression
        assertThat(assertions.query("SELECT DISTINCT x FROM (VALUES 'a', 'A') t(x) ORDER BY x COLLATE unicode_ci")).failure().hasErrorCode(EXPRESSION_NOT_IN_DISTINCT);
        // GRP-34
        MaterializedResult distinct = assertions.execute(ci, "SELECT DISTINCT x FROM (VALUES 'b', 'A', 'a') t(x) ORDER BY x");
        assertThat(distinct.getRowCount()).isEqualTo(2);
        assertThat(((String) distinct.getMaterializedRows().get(0).getField(0)).toLowerCase(ENGLISH)).isEqualTo("a");
        assertThat(distinct.getMaterializedRows().get(1).getField(0)).isEqualTo("b");
        // GRP-36: a ucs_basic session collation groups collated strings by code point, and they keep their type
        assertThat(assertions.query(basic, "SELECT count(*), min(c) FROM (SELECT ci, COLLATION FOR (ci) c FROM (VALUES 'a' COLLATE unicode_ci, 'A' COLLATE unicode_ci) t(ci) GROUP BY ci)"))
                .matches("VALUES (BIGINT '2', varchar 'unicode_ci')");
    }

    // ---- ORD -------------------------------------------------------------------------------

    @Test
    public void testTiesAndTopN()
    {
        // ORD-01, ORD-02: ties are the rows equal under the collation
        assertThat(assertions.query("SELECT CAST(x AS varchar) FROM (VALUES 'a', 'A', 'b') t(x) ORDER BY x COLLATE unicode_ci FETCH FIRST 1 ROW WITH TIES"))
                .matches("VALUES varchar 'a', varchar 'A'");
        assertThat(assertions.query(ci, "SELECT CAST(x AS varchar) FROM (VALUES 'a', 'A', 'b') t(x) ORDER BY x FETCH FIRST 1 ROW WITH TIES"))
                .matches("VALUES varchar 'a', varchar 'A'");
        // ORD-03, ORD-04
        assertThat(assertions.query(ci, "SELECT CAST(x AS varchar) FROM (VALUES 'z', 'ä', 'b') t(x) ORDER BY x LIMIT 1")).matches("VALUES varchar 'ä'");
        assertThat(assertions.query("SELECT CAST(x AS varchar) FROM (VALUES 'z', 'ä', 'a') t(x) ORDER BY x COLLATE unicode OFFSET 1 ROWS FETCH NEXT 1 ROWS ONLY")).matches("VALUES varchar 'ä'");
        // ORD-05: a ucs_basic session collation orders collated strings by code point
        assertThat(assertions.query(basic, "SELECT CAST(ci AS varchar) FROM (VALUES 'b' COLLATE unicode_ci, 'A' COLLATE unicode_ci, 'a' COLLATE unicode_ci) t(ci) ORDER BY ci"))
                .ordered().matches("VALUES varchar 'A', varchar 'a', varchar 'b'");
        // ORD-06
        assertThat(assertions.query(ci, "SELECT CAST(x AS varchar) FROM (VALUES 'b', NULL, 'A') t(x) ORDER BY x NULLS FIRST"))
                .ordered().matches("VALUES CAST(NULL AS varchar), varchar 'A', varchar 'b'");
        // ORD-07: ranking top-n partitions by the relabeled key
        assertThat(assertions.query(ci, "SELECT count(*) FROM (SELECT row_number() OVER (PARTITION BY x ORDER BY id) rn FROM (VALUES (1, 'a'), (2, 'A'), (3, 'b')) t(id, x)) WHERE rn = 1"))
                .matches("VALUES BIGINT '2'");
        // ORD-08, ORD-09
        assertThat(assertions.query(ci, "SELECT g FROM (VALUES (1, 'z'), (2, 'ä')) t(g, x) GROUP BY g ORDER BY max(x)")).ordered().matches("VALUES 2, 1");
        assertThat(assertions.query(ci, "SELECT CAST(x AS varchar) FROM (VALUES 'z', 'ä') t(x) ORDER BY ARRAY[x]")).ordered().matches("VALUES varchar 'ä', varchar 'z'");
        // ORD-10
        assertThat(assertions.query("SELECT CAST(x AS varchar) FROM (VALUES 'z', 'ä', 'a', NULL) t(x) ORDER BY x COLLATE unicode DESC NULLS LAST LIMIT 2"))
                .ordered().matches("VALUES varchar 'z', varchar 'ä'");
    }

    // ---- WIN -------------------------------------------------------------------------------

    @Test
    public void testFramePeers()
    {
        String data = " FROM (VALUES 'a', 'A', 'b') t(x)";
        // WIN-01 .. WIN-03: the peers of a row are the rows equal under the collation
        assertThat(assertions.query(ci, "SELECT CAST(x AS varchar), count(*) OVER (ORDER BY x RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)" + data))
                .matches("VALUES (varchar 'a', BIGINT '2'), (varchar 'A', BIGINT '2'), (varchar 'b', BIGINT '3')");
        assertThat(assertions.query("SELECT CAST(x AS varchar), count(*) OVER (ORDER BY x COLLATE unicode_ci GROUPS BETWEEN CURRENT ROW AND CURRENT ROW)" + data))
                .matches("VALUES (varchar 'a', BIGINT '2'), (varchar 'A', BIGINT '2'), (varchar 'b', BIGINT '1')");
        assertThat(assertions.query("SELECT CAST(x AS varchar), count(*) OVER (ORDER BY x COLLATE unicode_ci ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE TIES)" + data))
                .matches("VALUES (varchar 'a', BIGINT '2'), (varchar 'A', BIGINT '2'), (varchar 'b', BIGINT '3')");
        assertThat(assertions.query("SELECT CAST(x AS varchar), count(*) OVER (ORDER BY x COLLATE unicode_ci ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE GROUP)" + data))
                .matches("VALUES (varchar 'a', BIGINT '1'), (varchar 'A', BIGINT '1'), (varchar 'b', BIGINT '2')");
        // WIN-08
        assertThat(assertions.query(ci, "SELECT CAST(x AS varchar), dense_rank() OVER (ORDER BY x), percent_rank() OVER (ORDER BY x)" + data))
                .matches("VALUES (varchar 'a', BIGINT '1', 0e0), (varchar 'A', BIGINT '1', 0e0), (varchar 'b', BIGINT '2', 1e0)");
    }

    @Test
    public void testNamedWindows()
    {
        String data = " FROM (VALUES 'a', 'A', 'b') t(x)";
        // WIN-04, WIN-05
        assertThat(assertions.query(ci, "SELECT CAST(x AS varchar), rank() OVER w" + data + " WINDOW w AS (ORDER BY x)"))
                .matches("VALUES (varchar 'a', BIGINT '1'), (varchar 'A', BIGINT '1'), (varchar 'b', BIGINT '3')");
        assertThat(assertions.query(ci, "SELECT CAST(x AS varchar), count(*) OVER (w), rank() OVER (w ORDER BY x)" + data + " WINDOW w AS (PARTITION BY x)"))
                .matches("VALUES (varchar 'a', BIGINT '2', BIGINT '1'), (varchar 'A', BIGINT '2', BIGINT '1'), (varchar 'b', BIGINT '1', BIGINT '1')");
    }

    @Test
    public void testWindowValuesAndSpecifications()
    {
        // WIN-06, WIN-07
        assertThat(assertions.query("SELECT id, lag(x) OVER (ORDER BY id) = 'A', lead(x) OVER (ORDER BY id) = 'B' FROM (SELECT id, x COLLATE unicode_ci x FROM (VALUES (1, 'a'), (2, 'b')) t(id, x))"))
                .matches("VALUES (1, CAST(NULL AS boolean), true), (2, true, CAST(NULL AS boolean))");
        assertThat(assertions.query("SELECT CAST(first_value(x) OVER (ORDER BY x COLLATE unicode) AS varchar) FROM (VALUES 'z', 'ä', 'a') t(x)"))
                .matches("VALUES varchar 'a', varchar 'a', varchar 'a'");
        // WIN-09: the partition key is relabeled, while the order key of the same column is explicit
        assertThat(assertions.query(ci, "SELECT CAST(x AS varchar), row_number() OVER (PARTITION BY x ORDER BY x COLLATE ucs_basic) FROM (VALUES 'a', 'A') t(x)"))
                .matches("VALUES (varchar 'A', BIGINT '1'), (varchar 'a', BIGINT '2')");
        // WIN-10, WIN-11: windows over one column under different collations are different windows
        assertThat(assertions.query("SELECT count(*) OVER (PARTITION BY x), count(*) OVER (PARTITION BY x COLLATE unicode_ci) FROM (VALUES 'a', 'A') t(x)"))
                .matches("VALUES (BIGINT '1', BIGINT '2'), (BIGINT '1', BIGINT '2')");
        assertThat(assertions.query(ci, "SELECT count(*) OVER (PARTITION BY x), count(*) OVER (PARTITION BY x COLLATE ucs_basic) FROM (VALUES 'a', 'A') t(x)"))
                .matches("VALUES (BIGINT '2', BIGINT '1'), (BIGINT '2', BIGINT '1')");
    }

    // ---- SET -------------------------------------------------------------------------------

    @Test
    public void testSetOperationsWithAll()
    {
        // SET-01 .. SET-03
        assertThat(assertions.query("SELECT count(*) FROM (SELECT x COLLATE unicode_ci FROM (VALUES 'a', 'A', 'b') t(x) INTERSECT ALL SELECT y FROM (VALUES 'A', 'A', 'A') s(y))"))
                .matches("VALUES BIGINT '2'");
        assertThat(assertions.query("SELECT count(*) FROM (SELECT x COLLATE unicode_ci FROM (VALUES 'a', 'a', 'A') t(x) EXCEPT ALL SELECT 'A')"))
                .matches("VALUES BIGINT '2'");
        assertThat(assertions.query(ci, "SELECT count(*) FROM (SELECT x FROM (VALUES 'a', 'a', 'A') t(x) EXCEPT ALL SELECT 'A')"))
                .matches("VALUES BIGINT '2'");
        // SET-04: columns of different implicit collations are deduplicated under the session collation
        assertThat(assertions.query(ci, "SELECT count(*) FROM (SELECT u FROM (VALUES 'a' COLLATE unicode) t(u) UNION SELECT ci FROM (VALUES 'A' COLLATE unicode_ci) s(ci))"))
                .matches("VALUES BIGINT '1'");
        // SET-08 .. SET-10
        assertThat(assertions.query(ci, "SELECT count(*) FROM (SELECT ARRAY['a'] UNION SELECT ARRAY['A'])")).matches("VALUES BIGINT '1'");
        assertThat(assertions.query(ci, "SELECT count(*) FROM (SELECT ROW('a', 1) INTERSECT SELECT ROW('A', 1))")).matches("VALUES BIGINT '1'");
        assertThat(assertions.query(ci, "SELECT count(*), min(COLLATION FOR (x)) FROM (SELECT 'a' x UNION SELECT 'A' COLLATE unicode)"))
                .matches("VALUES (BIGINT '2', varchar 'unicode')");
    }

    @Test
    public void testCorrespondingAlignsCollationsByName()
    {
        // SET-05: the columns are matched by name, so x is unicode_ci and the rows are equal
        assertThat(assertions.query("SELECT count(*) FROM (SELECT 'a' COLLATE unicode_ci AS x, 'b' AS y UNION CORRESPONDING SELECT 'b' AS y, 'A' AS x)"))
                .matches("VALUES BIGINT '1'");
        // SET-06: by position the explicit collations would conflict
        assertThat(assertions.query("SELECT COLLATION FOR (x), COLLATION FOR (y) FROM (SELECT 'a' COLLATE unicode AS x, 'b' COLLATE unicode_ci AS y UNION ALL CORRESPONDING SELECT 'b' COLLATE unicode_ci AS y, 'a' COLLATE unicode AS x)"))
                .matches("VALUES (varchar 'unicode', varchar 'unicode_ci'), (varchar 'unicode', varchar 'unicode_ci')");
        // SET-07
        assertThat(assertions.query("SELECT 'a' COLLATE unicode_ci AS x UNION CORRESPONDING BY (x) SELECT 'A' AS x")).failure().hasErrorCode(NOT_SUPPORTED);
    }

    // ---- REL -------------------------------------------------------------------------------

    @Test
    public void testRecursiveQueries()
    {
        // REL-01 .. REL-03
        assertThat(assertions.query("WITH RECURSIVE r(x, n) AS (SELECT 'a' COLLATE unicode_ci, 1 UNION ALL SELECT upper(x), n + 1 FROM r WHERE n < 3) SELECT count(DISTINCT x), min(COLLATION FOR (x)) FROM r"))
                .matches("VALUES (BIGINT '1', varchar 'unicode_ci')");
        // COLLATION_MISMATCH (ISO/IEC 9075-2 9.5) or TYPE_MISMATCH from the recursion's type check, but never a silent result
        assertThat(assertions.query("WITH RECURSIVE r(x, n) AS (SELECT 'a' COLLATE unicode_ci, 1 UNION ALL SELECT x COLLATE unicode, n + 1 FROM r WHERE n < 3) SELECT count(*) FROM r"))
                .failure().hasErrorCode(COLLATION_MISMATCH, TYPE_MISMATCH);
        assertThat(assertions.query(ci, "WITH RECURSIVE r(x, n) AS (SELECT 'a', 1 UNION ALL SELECT upper(x), n + 1 FROM r WHERE x <> 'A' AND n < 5) SELECT max(n) FROM r"))
                .matches("VALUES 1");
        assertThat(assertions.query("WITH RECURSIVE r(x, n) AS (SELECT 'a', 1 UNION ALL SELECT upper(x), n + 1 FROM r WHERE x <> 'A' AND n < 5) SELECT max(n) FROM r"))
                .matches("VALUES 2");
    }

    @Test
    public void testUnnestPivotAndCte()
    {
        // REL-04, REL-05
        assertThat(assertions.query("SELECT count(DISTINCT e) FROM UNNEST(ARRAY['a' COLLATE unicode_ci, 'A', 'b']) WITH ORDINALITY t(e, i)")).matches("VALUES BIGINT '2'");
        assertThat(assertions.query("SELECT a = b FROM UNNEST(ARRAY['a' COLLATE unicode_ci], ARRAY['A' COLLATE unicode]) t(a, b)")).failure().hasErrorCode(COLLATION_MISMATCH);
        // REL-06, REL-07
        assertThat(assertions.query(ci, "SELECT * FROM (VALUES ('a', 1), ('A', 2)) t(p, v) PIVOT (sum(v) FOR p IN ('a' AS a))")).matches("VALUES BIGINT '3'");
        assertThat(assertions.query(ci, "SELECT count(*) FROM (SELECT * FROM (VALUES ('g', 1, 'x'), ('G', 2, 'x')) t(g, v, p) PIVOT (sum(v) FOR p IN ('x' AS x) GROUP BY g))"))
                .matches("VALUES BIGINT '1'");
        // REL-11, REL-12
        assertThat(assertions.query("SELECT CAST(x AS varchar) FROM (VALUES 'a' COLLATE unicode_ci, 'A', 'b') t(x) WHERE x = 'A'")).matches("VALUES varchar 'a', varchar 'A'");
        assertThat(assertions.query(ci, "WITH c AS (SELECT 'a' AS x) SELECT count(*) FROM c JOIN (VALUES 'A') t(y) ON c.x = t.y")).matches("VALUES BIGINT '1'");
        assertThat(assertions.query("WITH c AS (SELECT 'a' AS x) SELECT count(*) FROM c JOIN (VALUES 'A') t(y) ON c.x = t.y")).matches("VALUES BIGINT '0'");
    }

    @Test
    public void testPatternRecognition()
    {
        // REL-08: DEFINE compares under the session collation
        String query = "SELECT m FROM (VALUES (1, 'a'), (2, 'A'), (3, 'b')) t(id, x) MATCH_RECOGNIZE (ORDER BY id MEASURES count(*) AS m ONE ROW PER MATCH PATTERN (A B+) DEFINE B AS B.x = PREV(B.x))";
        assertThat(assertions.query(ci, query)).matches("VALUES BIGINT '2'");
        assertThat(assertions.query(query)).returnsEmptyResult();
        // REL-09: ORDER BY a collated column
        assertThat(assertions.query("SELECT f FROM (SELECT x COLLATE unicode x, id FROM (VALUES (1, 'z'), (2, 'ä'), (3, 'a')) t(id, x)) MATCH_RECOGNIZE (ORDER BY x MEASURES FIRST(A.id) AS f ONE ROW PER MATCH PATTERN (A+) DEFINE A AS true)"))
                .matches("VALUES 3");
        // REL-10: a collate clause on a partitioning column is not supported
        assertThat(assertions.query("SELECT * FROM (VALUES (1, 'a')) t(id, x) MATCH_RECOGNIZE (PARTITION BY x COLLATE unicode_ci ORDER BY id MEASURES count(*) AS c PATTERN (A) DEFINE A AS true)"))
                .failure().hasErrorCode(INVALID_COLUMN_REFERENCE);
    }

    // ---- CPX -------------------------------------------------------------------------------

    @Test
    public void testArrayFunctions()
    {
        // CPX-01 .. CPX-06
        assertThat(assertions.query("SELECT cardinality(d), CAST(d[1] AS varchar) FROM (SELECT array_distinct(ARRAY['a' COLLATE unicode_ci, 'A', 'b']) d)"))
                .matches("VALUES (BIGINT '2', varchar 'a')");
        assertThat(assertions.query("SELECT cardinality(array_union(ARRAY['a' COLLATE unicode_ci], ARRAY['A'])), CAST(array_except(ARRAY['a' COLLATE unicode_ci, 'b'], ARRAY['A']) AS array(varchar)), cardinality(array_intersect(ARRAY['a' COLLATE unicode_ci, 'b'], ARRAY['A']))"))
                .matches("VALUES (BIGINT '1', ARRAY[varchar 'b'], BIGINT '1')");
        assertThat(assertions.query("SELECT CAST(array_remove(ARRAY['a' COLLATE unicode_ci, 'A', 'b'], 'a') AS array(varchar))")).matches("VALUES ARRAY[varchar 'b']");
        assertThat(assertions.query("SELECT arrays_overlap(ARRAY['a' COLLATE unicode_ci], ARRAY['A']), contains_sequence(ARRAY['a' COLLATE unicode_ci, 'b'], ARRAY['A', 'B'])"))
                .matches("VALUES (true, true)");
        assertThat(assertions.query("SELECT CAST(array_max(ARRAY['ä' COLLATE unicode, 'z']) AS varchar), CAST(array_min(ARRAY['ä' COLLATE unicode, 'z']) AS varchar)"))
                .matches("VALUES (varchar 'z', varchar 'ä')");
        CollationComparison unicode = collationRegistry().comparison(collationRegistry().getCollation("unicode"));
        String sorted = List.of("b", "A", "a").stream()
                .sorted((left, right) -> unicode.compare(utf8Slice(left), utf8Slice(right)))
                .map("varchar '%s'"::formatted)
                .collect(joining(", ", "VALUES ARRAY[", "]"));
        assertThat(assertions.query("SELECT CAST(array_sort(ARRAY['b' COLLATE unicode, 'A', 'a']) AS array(varchar))")).matches(sorted);
        // CPX-07, CPX-08, CPX-17
        assertThat(assertions.query(ci, "SELECT CAST(array_sort(ARRAY['ä', 'z', 'a']) AS array(varchar)), contains(ARRAY['a'], 'A'), array_position(ARRAY['x', 'A'], 'a'), cardinality(array_distinct(ARRAY['a', 'A']))"))
                .matches("VALUES (ARRAY[varchar 'a', varchar 'ä', varchar 'z'], true, BIGINT '2', BIGINT '1')");
        assertThat(assertions.query(ci, "SELECT ARRAY['a'] = ARRAY['A'], ROW('a') = ROW('A')")).matches("VALUES (true, true)");
        // CPX-16
        assertThat(assertions.query("SELECT contains(ARRAY['a' COLLATE unicode_ci] || ARRAY['b'], 'A')")).matches("VALUES true");
        assertThat(assertions.query("SELECT ARRAY['a' COLLATE unicode] || ARRAY['b' COLLATE unicode_ci]")).failure().hasErrorCode(COLLATION_MISMATCH);
    }

    @Test
    public void testMapKeysEqualUnderCollation()
    {
        // CPX-09 .. CPX-13: keys equal under their collation are duplicates, whether or not the map is constant
        for (String query : new String[] {
                "SELECT map(ARRAY['a' COLLATE unicode_ci, 'A'], ARRAY[1, 2])",
                "SELECT map(ARRAY[x, y], ARRAY[1, 2]) FROM (VALUES ('a' COLLATE unicode_ci, 'A' COLLATE unicode_ci)) t(x, y)",
                "SELECT map_from_entries(ARRAY[ROW('a' COLLATE unicode_ci, 1), ROW('A', 2)])",
                "SELECT map(ARRAY['a' COLLATE ucs_basic_pad, 'a '], ARRAY[1, 2])",
                "SELECT transform_keys(map(ARRAY['a' COLLATE unicode_ci, 'b'], ARRAY[1, 2]), (k, v) -> IF(v = 2, 'A', k))",
        }) {
            assertThat(assertions.query(query)).as(query).failure().hasErrorCode(INVALID_FUNCTION_ARGUMENT);
        }
        // CPX-14
        assertThat(assertions.query("SELECT map(ARRAY['a' COLLATE unicode_ci], ARRAY[1]) = map(ARRAY['A' COLLATE unicode_ci], ARRAY[1])")).matches("VALUES true");
    }

    @Test
    public void testFunctionsOverUncollatedMaps()
    {
        // CPX-15: cosine_similarity is declared over map(varchar, double) and matches keys by their bytes,
        // so it must reject collated keys rather than compare code points (or match them under the collation)
        assertThat(assertions.query("SELECT cosine_similarity(map(ARRAY['a' COLLATE unicode_ci], ARRAY[1e0]), map(ARRAY['A' COLLATE unicode_ci], ARRAY[1e0]))"))
                .failure().hasErrorCode(NOT_SUPPORTED);
        assertThat(assertions.query("SELECT cosine_distance(map(ARRAY['a' COLLATE unicode_ci], ARRAY[1e0]), map(ARRAY['A' COLLATE unicode_ci], ARRAY[1e0]))"))
                .failure().hasErrorCode(NOT_SUPPORTED);
    }

    // ---- STR -------------------------------------------------------------------------------

    @Test
    public void testCollationBlindMethodsAndFunctions()
    {
        // STR-01: methods resolve to the same built-in functions
        for (String method : new String[] {
                ".replace('b')", ".replace('b', 'x')", ".strpos('b')", ".strpos('b', 1)", ".starts_with('a')", ".ends_with('c')",
                ".split('b')", ".split('b', 2)", ".translate('a', 'x')", ".trim('a')", ".ltrim('a')", ".rtrim('a')",
        }) {
            assertThat(assertions.query("SELECT ('ABC' COLLATE unicode_ci)" + method)).as(method).failure().hasErrorCode(NOT_SUPPORTED);
        }
        // STR-02, STR-09
        for (String query : new String[] {
                "SELECT translate('ABC' COLLATE unicode_ci, 'a', 'x')",
                "SELECT ends_with('ABC' COLLATE unicode_ci, 'c')",
                "SELECT split_part('A,B' COLLATE unicode_ci, ',', 1)",
                "SELECT split_to_map('a=1' COLLATE unicode_ci, ',', '=')",
                "SELECT split_to_multimap('a=1' COLLATE unicode_ci, ',', '=')",
                "SELECT levenshtein_distance('ABC' COLLATE unicode_ci, 'abc')",
                "SELECT hamming_distance('ABC' COLLATE unicode_ci, 'abc')",
                "SELECT regexp_replace('ABC' COLLATE unicode_ci, 'b', 'x')",
                "SELECT regexp_extract('ABC' COLLATE unicode_ci, 'b')",
                "SELECT regexp_extract_all('ABC' COLLATE unicode_ci, 'b')",
                "SELECT regexp_count('ABC' COLLATE unicode_ci, 'b')",
                "SELECT regexp_position('ABC' COLLATE unicode_ci, 'b')",
                "SELECT regexp_split('ABC' COLLATE unicode_ci, 'b')",
                "SELECT split('a,b', ',' COLLATE unicode_ci)",
        }) {
            assertThat(assertions.query(query)).as(query).failure().hasErrorCode(NOT_SUPPORTED);
        }
        // STR-03, STR-04: under another SQL-session collation, even literals need an explicit collation
        for (String query : new String[] {
                "SELECT replace('abc', 'b', 'x')",
                "SELECT strpos('abc', 'b')",
                "SELECT regexp_like('abc', 'b')",
                "SELECT starts_with('abc', 'a')",
                "SELECT split('a,b', ',')",
        }) {
            assertThat(assertions.query(ci, query)).as(query).failure().hasErrorCode(NOT_SUPPORTED);
        }
        assertThat(assertions.query(ci, "SELECT CAST(replace('abc' COLLATE ucs_basic, 'b', 'x') AS varchar), strpos('abc', 'b' COLLATE ucs_basic)"))
                .matches("VALUES (varchar 'axc', BIGINT '2')");
        // STR-13: a lambda body in a query uses the session collation
        assertThat(assertions.query(ci, "SELECT any_match(ARRAY['abc'], e -> e LIKE 'a%')")).failure().hasErrorCode(NOT_SUPPORTED);
        assertThat(assertions.query(ci, "SELECT any_match(ARRAY['abc'], e -> e LIKE 'a%' COLLATE ucs_basic)")).matches("VALUES true");
    }

    @Test
    public void testStringFunctionResultCollations()
    {
        // STR-05 .. STR-08
        assertThat(assertions.query("SELECT reverse('ab' COLLATE unicode_ci) = 'BA', COLLATION FOR (reverse('ab' COLLATE unicode_ci))"))
                .matches("VALUES (true, varchar 'unicode_ci')");
        assertThat(assertions.query("SELECT COLLATION FOR (lpad('a' COLLATE unicode_ci, 3, 'x' COLLATE unicode)), COLLATION FOR (lpad('a', 3, 'x' COLLATE unicode))"))
                .matches("VALUES (varchar 'unicode_ci', varchar 'ucs_basic')");
        assertThat(assertions.query("SELECT concat_ws(',', 'a' COLLATE unicode, 'b' COLLATE unicode_ci)")).failure().hasErrorCode(COLLATION_MISMATCH);
        // STR-10 .. STR-12
        assertThat(assertions.query("SELECT substr('ßa' COLLATE unicode_ci, 1, 1) = 'SS'")).matches("VALUES %s".formatted(equal("unicode_ci", "ß", "SS")));
        assertThat(assertions.query("SELECT url_extract_host('http://A.com/' COLLATE unicode_ci) = 'a.com'")).matches("VALUES true");
        assertThat(assertions.query("SELECT json_extract_scalar('{\"a\":\"A\"}' COLLATE unicode_ci, '$.a') = 'a'")).matches("VALUES true");
    }

    // ---- CAST ------------------------------------------------------------------------------

    @Test
    public void testJsonAndCasts()
    {
        // CAST-01 .. CAST-03
        assertThat(assertions.query("SELECT COLLATION FOR (CAST('abc' COLLATE unicode_ci AS varchar(2)))")).matches("VALUES varchar 'ucs_basic'");
        assertThat(assertions.query("SELECT json_format(CAST(ARRAY['a' COLLATE unicode_ci] AS json))")).matches("VALUES varchar '[\"a\"]'");
        // a decision to document: JSON object keys are ordered by code point
        assertThat(assertions.query("SELECT json_format(CAST(map(ARRAY['a' COLLATE unicode_ci, 'B'], ARRAY[1, 2]) AS json))")).matches("VALUES varchar '{\"B\":2,\"a\":1}'");
        // CAST-04, CAST-06: SQL/JSON path compares strings by code point, whatever the collation of the passed value or the session
        assertThat(assertions.query("SELECT JSON_EXISTS('{\"a\":\"A\"}', 'lax $?(@.a == $p)' PASSING 'a' COLLATE unicode_ci AS \"p\")")).matches("VALUES false");
        assertThat(assertions.query(ci, "SELECT JSON_EXISTS('{\"a\":\"A\"}', 'lax $?(@.a == \"a\")')")).matches("VALUES false");
        // CAST-05
        assertThat(assertions.query("SELECT COLLATION FOR (json_value('{\"a\":\"A\"}' COLLATE unicode_ci, 'lax $.a'))")).matches("VALUES varchar 'ucs_basic'");
    }

    // ---- STMT ------------------------------------------------------------------------------

    @Test
    public void testExplainAnalyzeUsesSessionCollation()
    {
        // STMT-01, STMT-02: EXPLAIN ANALYZE runs the statement, so it must analyze it as the statement itself is
        assertThat(assertions.query(ci, "SELECT 'a' LIKE 'a%'")).failure().hasErrorCode(NOT_SUPPORTED);
        assertThat(assertions.query(ci, "EXPLAIN ANALYZE SELECT 'a' LIKE 'a%'")).failure().hasErrorCode(NOT_SUPPORTED);
        assertions.execute(ci, "SELECT u = ci" + U_CI);
        assertions.execute(ci, "EXPLAIN ANALYZE SELECT u = ci" + U_CI);
        // STMT-03: the plan groups under the session collation
        String plan = (String) assertions.execute(ci, "EXPLAIN ANALYZE SELECT count(*) FROM (SELECT DISTINCT x FROM (VALUES 'a', 'A') t(x))").getOnlyValue();
        assertThat(plan).contains("unicode_ci");
        // STMT-04, STMT-05: EXPLAIN and EXPLAIN (TYPE VALIDATE) plan in the session
        assertions.execute(ci, "EXPLAIN SELECT u = ci" + U_CI);
        assertThat(assertions.query(ci, "EXPLAIN SELECT 'a' LIKE 'a%'")).failure().hasErrorCode(NOT_SUPPORTED);
        assertThat(assertions.query(ci, "EXPLAIN (TYPE VALIDATE) SELECT u = ci" + U_CI)).matches("VALUES true");
    }

    @Test
    public void testPreparedStatementCollations()
    {
        String query = "SELECT u = ci" + U_CI;
        // STMT-06: EXPLAIN of an executed statement uses the collation it was prepared in
        Session preparedWith = assertions.sessionBuilder()
                .addPreparedStatement("q", new StoredPreparedStatement(query, Optional.of("unicode_ci")).format())
                .build();
        assertThat(assertions.query(preparedWith, "EXECUTE q")).matches("VALUES true");
        assertions.execute(preparedWith, "EXPLAIN EXECUTE q");
        // STMT-15: the pad attribute is kept with the statement
        Session padSpace = assertions.sessionBuilder()
                .addPreparedStatement("q", new StoredPreparedStatement("SELECT 'a ' = 'A'", Optional.of("unicode_ci_pad")).format())
                .build();
        assertThat(assertions.query(padSpace, "EXECUTE q")).matches("VALUES true");
        // STMT-18: a statement prepared without a collation is described and executed without one
        Session preparedWithout = Session.builder(ci).addPreparedStatement("q", "SELECT 'a' LIKE 'a' x").build();
        assertThat(assertions.execute(preparedWithout, "DESCRIBE OUTPUT q").getRowCount()).isEqualTo(1);
        assertThat(assertions.query(preparedWithout, "EXECUTE q")).matches("VALUES true");
        // STMT-13, STMT-14: parameters of EXECUTE IMMEDIATE
        assertThat(assertions.query(ci, "EXECUTE IMMEDIATE 'SELECT ''abc'' LIKE ?' USING 'a%'")).failure().hasErrorCode(NOT_SUPPORTED);
        assertThat(assertions.query(ci, "EXECUTE IMMEDIATE 'SELECT ''abc'' LIKE ?' USING 'a%' COLLATE ucs_basic")).matches("VALUES true");
        assertThat(assertions.query(ci, "EXECUTE IMMEDIATE 'SELECT ? = ''A''' USING 'a' COLLATE ucs_basic")).matches("VALUES false");
        assertThat(assertions.query(ci, "EXECUTE IMMEDIATE 'SELECT ? = ''A''' USING 'a'")).matches("VALUES true");
    }

    @Test
    public void testShowStatementsMatchCodePoints()
    {
        // STMT-07 .. STMT-10: the queries of SHOW statements match names by code point, and LIKE does not fail
        assertThat(assertions.execute(ci, "SHOW COLLATIONS LIKE 'UNI%'").getRowCount()).isEqualTo(0);
        assertThat(assertions.execute(ci, "SHOW COLLATIONS LIKE 'uni%'").getRowCount()).isEqualTo(4);
        // explaining a SHOW statement plans the system's query as it runs, without the session collation
        assertThat(assertions.execute(ci, "EXPLAIN SHOW COLLATIONS LIKE 'uni%'").getRowCount()).isEqualTo(1);
        assertThat(assertions.execute(ci, "EXPLAIN SHOW SESSION LIKE 'query_max_run_time'").getRowCount()).isEqualTo(1);
        assertThat(assertions.execute(ci, "SHOW SESSION LIKE 'QUERY_MAX_RUN_TIME'").getRowCount()).isEqualTo(0);
        assertThat(assertions.execute(ci, "SHOW SESSION LIKE 'query_max_run_time'").getRowCount()).isEqualTo(1);
        assertThat(assertions.execute(ci, "SHOW FUNCTIONS LIKE 'UPPER'").getRowCount()).isEqualTo(0);
        assertThat(assertions.execute(ci, "SHOW SCHEMAS FROM system LIKE 'RUNTIME'").getRowCount()).isEqualTo(0);
        assertThat(assertions.execute(ci, "SHOW SCHEMAS FROM system LIKE 'runtime'").getRowCount()).isEqualTo(1);
        // STMT-11: a query written over information_schema uses the session collation
        assertThat(assertions.query(ci, "SELECT count(*) FROM system.information_schema.schemata WHERE schema_name = 'RUNTIME'")).matches("VALUES BIGINT '1'");
        assertThat(assertions.query("SELECT count(*) FROM system.information_schema.schemata WHERE schema_name = 'RUNTIME'")).matches("VALUES BIGINT '0'");
    }

    @Test
    public void testSessionCollationIsNotASessionProperty()
    {
        // STMT-12, STMT-16: SET COLLATION is the only way to set it
        assertThat(assertions.query("WITH SESSION session_collation = 'unicode_ci' SELECT 'a' = 'A'")).failure().hasErrorCode(INVALID_SESSION_PROPERTY);
        assertThat(assertions.query("SET SESSION session_collation = 'unicode_ci'")).failure().hasErrorCode(INVALID_SESSION_PROPERTY);
        assertThat(assertions.execute("SHOW SESSION LIKE 'session_collation'").getRowCount()).isEqualTo(0);
        assertThat(assertions.query("SET COLLATION \"UNICODE_CI\"")).failure().hasErrorCode(COLLATION_NOT_FOUND);
    }

    // ---- RTN -------------------------------------------------------------------------------

    @Test
    public void testRoutinesIgnoreSessionCollation()
    {
        // RTN-01, RTN-02, RTN-06, RTN-07: a routine's body is analyzed without the session collation
        assertThat(assertions.query(ci, "WITH FUNCTION f(a varchar) RETURNS boolean RETURN (a LIKE 'a%') SELECT f('abc')")).matches("VALUES true");
        assertThat(assertions.query(ci, "WITH FUNCTION f(a varchar) RETURNS bigint RETURN strpos(a, 'b') SELECT f('abc')")).matches("VALUES BIGINT '2'");
        assertThat(assertions.query(ci, "WITH FUNCTION f(a array(varchar)) RETURNS boolean RETURN contains(a, 'A') SELECT f(ARRAY['a'])")).matches("VALUES false");
        assertThat(assertions.query(ci, "WITH FUNCTION g(a varchar, b varchar) RETURNS varchar RETURN greatest(a, b) SELECT CAST(g('ä', 'z') AS varchar)")).matches("VALUES varchar 'ä'");
        // RTN-05: the query around the call still groups under it
        assertThat(assertions.query(ci, "WITH FUNCTION id(a varchar) RETURNS varchar RETURN a SELECT count(*) FROM (SELECT id(x) FROM (VALUES 'a', 'A') t(x) GROUP BY id(x))")).matches("VALUES BIGINT '1'");
    }

    @Test
    public void testRoutinesWithCollatedArguments()
    {
        // RTN-03, RTN-04: a routine's varchar parameter takes a default-collation string, so a
        // collated argument does not bind to it
        assertThat(assertions.query("WITH FUNCTION eq(a varchar, b varchar) RETURNS boolean RETURN (a = b) SELECT eq('a' COLLATE unicode_ci, 'A')"))
                .failure().hasErrorCode(NOT_SUPPORTED);
        assertThat(assertions.query("WITH FUNCTION id(a varchar) RETURNS varchar RETURN a SELECT id('a' COLLATE unicode_ci) = 'A'"))
                .failure().hasErrorCode(NOT_SUPPORTED);
    }

    private static boolean equal(String collation, String left, String right)
    {
        return comparison(collation).equal(utf8Slice(left), utf8Slice(right));
    }

    // the number of classes of strings equal under the collation
    private static long classes(String collation, List<String> strings)
    {
        CollationComparison comparison = comparison(collation);
        return IntStream.range(0, strings.size())
                .filter(i -> IntStream.range(0, i).noneMatch(j -> comparison.equal(utf8Slice(strings.get(i)), utf8Slice(strings.get(j)))))
                .count();
    }

    private static CollationComparison comparison(String collation)
    {
        Collation resolved = collationRegistry().getCollation(collation);
        return collationRegistry().comparison(resolved);
    }

    // ---- REV: review findings ----------------------------------------------------------------

    @Test
    public void testSessionCollationDecidesForOneString()
    {
        // a SQL-session collation takes precedence even over one implicit collation (ISO/IEC 9075-2
        // 9.15 SR 4), so a function that compares code points accepts a unicode_ci string under
        // SET COLLATION ucs_basic, as it does with COLLATE ucs_basic, and rejects it without either
        String data = " FROM (VALUES 'a' COLLATE unicode_ci, 'A' COLLATE unicode_ci) t(x)";
        assertThat(assertions.query(basic, "SELECT cardinality(approx_set(x))" + data)).matches("VALUES BIGINT '2'");
        assertThat(assertions.query("SELECT cardinality(approx_set(x COLLATE ucs_basic))" + data)).matches("VALUES BIGINT '2'");
        assertThat(assertions.query("SELECT cardinality(approx_set(x))" + data)).failure().hasErrorCode(NOT_SUPPORTED);
        assertThat(assertions.query(basic, "SELECT cardinality(approx_most_frequent(2, x, 10))" + data)).matches("VALUES BIGINT '2'");
        assertThat(assertions.query(basic, "SELECT json_array_contains(JSON '[\"a\"]', x)" + data)).matches("VALUES true, false");
        // make_set_digest compares its strings, so a set holds strings distinct under the session collation
        assertThat(assertions.query(ci, "SELECT cardinality(make_set_digest(x)) FROM (VALUES 'a', 'A') t(x)")).matches("VALUES BIGINT '1'");
        assertThat(assertions.query(basic, "SELECT cardinality(make_set_digest(x))" + data)).matches("VALUES BIGINT '2'");
    }

    @Test
    public void testMethodCallsBindCollationsAsFunctionCalls()
    {
        // the method form of a function determines and checks collations as the function form does
        String plain = " FROM (VALUES 'Abc') t(x)";
        for (String call : ImmutableList.of("starts_with(x, 'a')", "x.starts_with('a')", "x.ends_with('C')", "x.strpos('b')")) {
            assertThat(assertions.query(ci, "SELECT " + call + plain)).failure().hasErrorCode(NOT_SUPPORTED);
        }
        String collated = " FROM (VALUES 'abc' COLLATE unicode_ci) t(x)";
        assertThat(assertions.query(basic, "SELECT starts_with(x, 'a'), x.starts_with('a')" + collated)).matches("VALUES (true, true)");
    }

    @Test
    public void testCorrelatedSubqueryLimitations()
    {
        // documented on the SET COLLATION page: a subquery that limits, deduplicates, or groups the
        // rows it correlates by a string is not decorrelated under a session collation that
        // relabels the correlation, while it is without one
        String table = " FROM (VALUES (1, 'a', 10), (2, 'A', 20), (3, 'b', 30)) ";
        List<String> queries = ImmutableList.of(
                "SELECT id, (SELECT v" + table + "b(id, s, v) WHERE b.s = a.s ORDER BY v DESC LIMIT 1)" + table + "a(id, s, v)",
                "SELECT id, (SELECT count(*) FROM (SELECT DISTINCT v" + table + "b(id, s, v) WHERE b.s = a.s))" + table + "a(id, s, v)",
                "SELECT (SELECT max(b.id)" + table + "b(id, s, v) WHERE b.s = a.s GROUP BY b.id)" + table + "a(id, s, v)",
                "SELECT id" + table + "a(id, s, v) WHERE EXISTS (SELECT 1" + table + "b(id, s, v) WHERE b.s = a.s GROUP BY b.s)");
        for (String query : queries) {
            assertThat(assertions.query(query)).succeeds();
            assertThat(assertions.query(ci, query)).failure().hasErrorCode(NOT_SUPPORTED);
        }
    }

    @Test
    public void testDistinctMapKeysIgnoreSessionCollation()
    {
        // DISTINCT deduplicates the keys of the map an aggregation builds under their own collation,
        // as the map forms them, so the session collation neither merges nor splits them
        String plain = " FROM (VALUES (1, 'a'), (2, 'A'), (3, 'b'), (4, 'B')) t(id, s)";
        assertThat(assertions.query(ci, "SELECT cardinality(map_agg(DISTINCT s, id))" + plain)).matches("VALUES BIGINT '4'");
        assertThat(assertions.query(ci, "SELECT cardinality(multimap_agg(DISTINCT x, y)) FROM (VALUES ('a', 1), ('A', 2)) t(x, y)")).matches("VALUES BIGINT '2'");
        String collated = " FROM (VALUES 'a' COLLATE unicode_ci, 'A' COLLATE unicode_ci, 'b' COLLATE unicode_ci) t(s)";
        assertThat(assertions.query(basic, "SELECT cardinality(histogram(DISTINCT s))" + collated)).matches("VALUES BIGINT '2'");
        // an argument that is not a map key is still compared under the session collation
        assertThat(assertions.query(ci, "SELECT count(DISTINCT s)" + plain)).matches("VALUES BIGINT '2'");
    }

    @Test
    public void testBuiltMapKeysIgnoreSessionCollation()
    {
        // a map a function builds has keys distinct under their own collation, so the session
        // collation does not form its keys, unlike the groups of GROUP BY
        String data = " FROM (VALUES 'a' COLLATE unicode_ci, 'A' COLLATE unicode_ci) t(x)";
        assertThat(assertions.query(basic, "SELECT cardinality(histogram(x))" + data)).matches("VALUES BIGINT '1'");
        assertThat(assertions.query(basic, "SELECT count(*) FROM (SELECT x" + data + " GROUP BY x)")).matches("VALUES BIGINT '2'");
    }
}
