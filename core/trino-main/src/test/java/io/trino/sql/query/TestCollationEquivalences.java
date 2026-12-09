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
import io.trino.spi.type.Type;
import io.trino.testing.MaterializedResult;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;
import java.util.Optional;

import static io.trino.type.collation.CollationRegistry.collationRegistry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

/// Forms of the same comparison that must agree: an expression and a value supplied as a
/// parameter, a `CASE` statement in a SQL routine and the `CASE` expression, a method call and a
/// function call, and a value's type with and without a SQL-session collation. Each pair either
/// returns the same rows or fails in both forms, so a collation rule applied in one form and missed
/// in the other fails here.
@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestCollationEquivalences
{
    private static final String COLUMNS = " FROM (VALUES ('a' COLLATE unicode, 'A' COLLATE unicode_ci, CAST('A' AS varchar), CAST('Ab' AS char(2)))) t(u, ci, p, ch)";

    private final QueryAssertions assertions = new QueryAssertions();
    private final Session ci = assertions.sessionBuilder().setCollation(Optional.of(collationRegistry().parseCollation("unicode_ci"))).build();
    private final Session basic = assertions.sessionBuilder().setCollation(Optional.of(collationRegistry().parseCollation("ucs_basic"))).build();

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testParameterAndInlineValue()
    {
        // a value passed as a parameter is analyzed as the same value written in the query
        for (String[] pair : new String[][] {
                {"map(ARRAY['A'], ARRAY[1])", "map(ARRAY['a' COLLATE unicode_ci], ARRAY[1]) = %s"},
                {"map(ARRAY['A'], ARRAY[1])", "coalesce(%s, map(ARRAY['a' COLLATE unicode_ci], ARRAY[1]))"},
                {"map(ARRAY['A'], ARRAY[1])", "ARRAY[%s] = ARRAY[map(ARRAY['a' COLLATE unicode_ci], ARRAY[1])]"},
                {"map(ARRAY['A'], ARRAY[1])", "ROW(%s) = ROW(map(ARRAY['a' COLLATE unicode_ci], ARRAY[1]))"},
                {"map(ARRAY['A'], ARRAY[1])", "%s IN (map(ARRAY['a' COLLATE unicode_ci], ARRAY[1]))"},
                {"map(ARRAY['a' COLLATE unicode_ci], ARRAY[1])", "%s = map(ARRAY['A' COLLATE unicode_ci], ARRAY[1])"},
                {"map(ARRAY['a'], ARRAY[1])", "element_at(%s, 'A' COLLATE unicode_ci)"},
                {"'a' COLLATE unicode_ci", "%s = 'A'"},
                {"'a' COLLATE unicode_ci", "%s = u FROM (VALUES 'A' COLLATE unicode) t(u)"},
                {"ARRAY['a' COLLATE unicode_ci]", "contains(%s, 'A')"},
                {"CAST('A' AS char(1))", "%s = 'a' COLLATE unicode_ci"},
                {"ROW(CAST('A' AS char(1)))", "%s = ROW('a' COLLATE unicode_ci)"},
        }) {
            String value = pair[0];
            String query = "SELECT " + pair[1];
            assertSameOutcome(
                    assertions.getDefaultSession(),
                    "EXECUTE IMMEDIATE '%s' USING %s".formatted(query.formatted("?").replace("'", "''"), value),
                    query.formatted(value));
        }
    }

    @Test
    public void testCaseStatementAndCaseExpression()
    {
        // a CASE statement with a value compares it with each WHEN value as the CASE expression does;
        // y is a unicode_ci variable, z a unicode one, and c a char; a pair with a second WHEN puts
        // its THEN between the two
        for (String[] pair : new String[][] {
                {"y", "'C'"},
                {"y", "'C' COLLATE ucs_basic"},
                {"y", "z"},
                {"y", "CAST('C' AS char(1))"},
                {"y || z", "'CC'"},
                {"y || 'x'", "'CX'"},
                {"ARRAY[y]", "ARRAY['C']"},
                {"ARRAY[y]", "ARRAY[z]"},
                {"ROW(y)", "ROW('C')"},
                {"ROW(y)", "ROW(CAST('C' AS char(1)))"},
                {"c", "'C' COLLATE unicode_ci"},
                {"c", "'C'"},
                {"ROW(c)", "ROW('C' COLLATE unicode_ci)"},
                {"ARRAY[c]", "ARRAY['C' COLLATE unicode_ci]"},
                {"c || 'x'", "'CX' COLLATE unicode_ci"},
                // WHEN values of different types, each compared in its own common type with the value
                {"ARRAY[]", "ARRAY[1] THEN RETURN 1; WHEN ARRAY[1.5]"},
                {"1", "DECIMAL '1.0' THEN RETURN 1; WHEN DOUBLE '2.0'"},
                {"NULL", "1 THEN RETURN 1; WHEN 'a'"},
                {"y", "'C' THEN RETURN 1; WHEN z"},
                {"y", "z THEN RETURN 1; WHEN 'C'"},
        }) {
            String declarations =
                    """
                    DECLARE y varchar COLLATE unicode_ci DEFAULT a;
                    DECLARE z varchar COLLATE unicode DEFAULT a;
                    DECLARE c char(1) DEFAULT CAST(a AS char(1));
                    """;
            String statement =
                    """
                    WITH FUNCTION f(a varchar)
                    RETURNS integer
                    BEGIN
                    %s
                        CASE %s
                            WHEN %s THEN RETURN 1;
                            ELSE RETURN 0;
                        END CASE;
                    END
                    SELECT f('c')
                    """.formatted(declarations, pair[0], pair[1]);
            String expression =
                    """
                    WITH FUNCTION f(a varchar)
                    RETURNS integer
                    BEGIN
                    %s
                        RETURN CASE %s WHEN %s THEN 1 ELSE 0 END;
                    END
                    SELECT f('c')
                    """.formatted(declarations, pair[0], pair[1].replace("THEN RETURN 1;", "THEN 1"));
            assertSameOutcome(assertions.getDefaultSession(), statement, expression);
            assertSameOutcome(ci, statement, expression);
            // the routine itself is valid, so a failure comes from the comparison
            assertThat(outcome(assertions.getDefaultSession(), expression.replace("CASE %s WHEN %s THEN 1 ELSE 0 END".formatted(pair[0], pair[1].replace("THEN RETURN 1;", "THEN 1")), "0")).failure())
                    .as(pair[0])
                    .isNull();
        }
    }

    @Test
    public void testMethodAndFunctionCall()
    {
        // a method call is analyzed as the function call with the receiver as the first argument
        for (String[] pair : new String[][] {
                {"ci.starts_with('a')", "starts_with(ci, 'a')"},
                {"ci.upper() = 'a'", "upper(ci) = 'a'"},
                {"ci.lpad(3, 'x' COLLATE unicode)", "lpad(ci, 3, 'x' COLLATE unicode)"},
                {"p.starts_with('a' COLLATE unicode_ci)", "starts_with(p, 'a' COLLATE unicode_ci)"},
                {"ci.replace('a')", "replace(ci, 'a')"},
                {"ci.trim() = 'a'", "trim(ci) = 'a'"},
        }) {
            assertSameOutcome(assertions.getDefaultSession(), "SELECT " + pair[0] + COLUMNS, "SELECT " + pair[1] + COLUMNS);
            assertSameOutcome(ci, "SELECT " + pair[0] + COLUMNS, "SELECT " + pair[1] + COLUMNS);
        }
    }

    @Test
    public void testResultTypeIndependentOfSessionCollation()
    {
        // the SQL-session collation decides how values compare, not their types, so a result's type,
        // as CREATE TABLE AS stores it, is the same in every session
        for (String expression : List.of(
                "array_join(ARRAY[p], ci)",
                "array_join(ARRAY[p], ci, 'n')",
                "concat_ws(p, ARRAY[ci])",
                "p || ci",
                "upper(ci)",
                "CASE WHEN true THEN p ELSE ci END",
                "coalesce(p, ci)",
                "ARRAY[p, ci]",
                "ARRAY[p] || ARRAY[ci]",
                "lpad(p, 3, ci)",
                "max_by(p, ci)",
                "element_at(ARRAY[ci], 1)",
                "map(ARRAY[ci], ARRAY[1])",
                "reduce(ARRAY[1], '', (s, x) -> ci, s -> s || 'x')")) {
            String query = "SELECT typeof(" + expression + ")" + COLUMNS;
            List<Object> expected = typeOf(assertions.getDefaultSession(), query);
            assertThat(typeOf(basic, query)).as("%s under ucs_basic", expression).isEqualTo(expected);
            assertThat(typeOf(ci, query)).as("%s under unicode_ci", expression).isEqualTo(expected);
            // and so is the type of the projected column, as CREATE TABLE AS stores it
            String projected = "SELECT " + expression + COLUMNS;
            Type expectedColumn = columnType(assertions.getDefaultSession(), projected);
            assertThat(columnType(basic, projected)).as("column %s under ucs_basic", expression).isEqualTo(expectedColumn);
            assertThat(columnType(ci, projected)).as("column %s under unicode_ci", expression).isEqualTo(expectedColumn);
            assertThat(expectedColumn.getDisplayName()).as("column %s", expression).isEqualTo(expected.getFirst());
        }
    }

    @Test
    public void testHashingAgreesWithComparing()
    {
        // a function that hashes strings to tell them apart compares them as the function that
        // counts them by comparing does, including a char under a SQL-session collation
        String chars = " FROM (VALUES CAST('a' AS char(1)), CAST('A' AS char(1))) t(ch)";
        for (String function : List.of("cardinality(make_set_digest(ch))", "approx_set(ch) IS NOT NULL", "checksum(ch) IS NOT NULL", "count(DISTINCT ch)")) {
            assertSameOutcome(ci, "SELECT " + function + chars, "SELECT approx_distinct(ch) IS NOT NULL" + chars);
        }
        // without a SQL-session collation, both forms count the chars by code point
        for (String function : List.of("cardinality(make_set_digest(ch))", "count(DISTINCT ch)")) {
            assertSameOutcome(assertions.getDefaultSession(), "SELECT " + function + chars, "SELECT approx_distinct(ch)" + chars);
        }
    }

    private Type columnType(Session session, String query)
    {
        return assertions.execute(session, query).getTypes().getFirst();
    }

    private List<Object> typeOf(Session session, String query)
    {
        return assertions.execute(session, query).getOnlyColumnAsSet().stream().map(Object.class::cast).toList();
    }

    // both queries return the same rows, or both fail
    private void assertSameOutcome(Session session, String first, String second)
    {
        Outcome firstOutcome = outcome(session, first);
        Outcome secondOutcome = outcome(session, second);
        if (firstOutcome.failure() != null || secondOutcome.failure() != null) {
            if (firstOutcome.failure() == null || secondOutcome.failure() == null) {
                fail("Only one form fails:%n%s%n -> %s%n%s%n -> %s".formatted(first, firstOutcome, second, secondOutcome));
            }
            return;
        }
        assertThat(firstOutcome.rows())
                .as("%s%nagrees with%n%s", first, second)
                .isEqualTo(secondOutcome.rows());
    }

    private Outcome outcome(Session session, String query)
    {
        try {
            MaterializedResult result = assertions.execute(session, query);
            return new Outcome(result.getMaterializedRows().toString(), null);
        }
        catch (RuntimeException e) {
            return new Outcome(null, e.getMessage());
        }
    }

    private record Outcome(String rows, String failure)
    {
        @Override
        public String toString()
        {
            return failure == null ? rows : "failure: " + failure;
        }
    }
}
