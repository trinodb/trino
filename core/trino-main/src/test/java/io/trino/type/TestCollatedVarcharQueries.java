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
package io.trino.type;

import io.trino.sql.query.QueryAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import static io.trino.spi.StandardErrorCode.COLLATION_MISMATCH;
import static io.trino.spi.StandardErrorCode.COLLATION_NOT_FOUND;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.type.collation.CollationRegistry.collationRegistry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestCollatedVarcharQueries
{
    private final QueryAssertions assertions = new QueryAssertions();

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testCollate()
    {
        // COLLATE keeps the value and changes the type
        assertThat(assertions.expression("CAST(a AS varchar(10)) COLLATE unicode_ci")
                .binding("a", "'Müller'"))
                .hasType(createVarcharType(10, collationRegistry().getCollation("unicode_ci")))
                .isEqualTo("Müller");

        // a cast keeps the value and returns to the default collation
        assertThat(assertions.expression("CAST(a COLLATE unicode AS varchar)")
                .binding("a", "'abc'"))
                .hasType(VARCHAR)
                .isEqualTo("abc");

        // a narrowing cast truncates as for the default collation
        assertThat(assertions.expression("CAST(a AS varchar(3)) COLLATE unicode")
                .binding("a", "'banana'"))
                .hasType(createVarcharType(3, collationRegistry().getCollation("unicode")))
                .isEqualTo("ban");

        assertThat(assertions.query("SELECT 'a' COLLATE no_such_collation"))
                .failure().hasErrorCode(COLLATION_NOT_FOUND);
        // a collation name is an identifier: unquoted it folds to lower case, quoted it is taken as written
        for (String collation : new String[] {"UNICODE_CI", "\"unicode_ci\""}) {
            assertThat(assertions.expression("a COLLATE %s".formatted(collation))
                    .binding("a", "'x'"))
                    .hasType(createVarcharType(1, collationRegistry().getCollation("unicode_ci")));
        }
        assertThat(assertions.query("SELECT 'a' COLLATE \"UNICODE_CI\""))
                .failure().hasErrorCode(COLLATION_NOT_FOUND);
        // a cast target cannot name a collation
        assertThat(assertions.query("SELECT CAST('a' AS varchar COLLATE unicode)"))
                .failure().hasMessageContaining("COLLATE is not allowed in a CAST target type");
    }

    @Test
    public void testComparisonWithinCollation()
    {
        // operands of one collation compare under it
        assertThat(assertions.query("SELECT 'MÜLLER' COLLATE unicode_ci = 'müller' COLLATE unicode_ci"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT 'Müller' COLLATE unicode < 'Mutter' COLLATE unicode"))
                .matches("VALUES true");
        // code point order puts ü after t
        assertThat(assertions.query("SELECT 'Müller' < 'Mutter'"))
                .matches("VALUES false");
    }

    @Test
    public void testGroupingAndOrdering()
    {
        assertThat(assertions.query(
                """
                SELECT count(*) FROM (
                    SELECT DISTINCT name COLLATE unicode_ci
                    FROM (VALUES 'Alice', 'ALICE', 'alice', 'Bob') t(name))
                """))
                .matches("VALUES BIGINT '2'");
        assertThat(assertions.query(
                """
                SELECT CAST(name AS varchar)
                FROM (VALUES 'z', 'ä', 'a') t(name)
                ORDER BY name
                """))
                .ordered()
                .matches("VALUES varchar 'a', varchar 'z', varchar 'ä'");
        assertThat(assertions.query(
                """
                SELECT CAST(name AS varchar)
                FROM (VALUES 'z', 'ä', 'a') t(name)
                ORDER BY name COLLATE unicode
                """))
                .ordered()
                .matches("VALUES varchar 'a', varchar 'ä', varchar 'z'");
    }

    @Test
    public void testEqualValuesStayDistinct()
    {
        // equal under the collation is not the same string: projections must keep each side's value
        assertThat(assertions.query(
                """
                SELECT CAST(l AS varchar), CAST(r AS varchar)
                FROM (SELECT x COLLATE unicode_ci l FROM (VALUES 'Alice') t(x))
                JOIN (SELECT y COLLATE unicode_ci r FROM (VALUES 'ALICE') t(y))
                ON l = r
                """))
                .matches("VALUES (varchar 'Alice', varchar 'ALICE')");
        // a predicate on one join key must not be transferred to the other through the equality
        assertThat(assertions.query(
                """
                SELECT count(*)
                FROM (SELECT x COLLATE unicode_ci l FROM (VALUES 'Alice') t(x))
                JOIN (SELECT y COLLATE unicode_ci r FROM (VALUES 'ALICE') t(y))
                ON l = r
                WHERE CAST(l AS varchar) = 'Alice'
                """))
                .matches("VALUES BIGINT '1'");
        // a filter equal to a constant must not replace the column by the constant
        assertThat(assertions.query(
                """
                SELECT CAST(l AS varchar)
                FROM (SELECT x COLLATE unicode_ci l FROM (VALUES 'Alice', 'ALICE') t(x))
                WHERE l = 'alice' COLLATE unicode_ci
                """))
                .matches("VALUES varchar 'Alice', varchar 'ALICE'");
    }

    @Test
    public void testJoinOverConstantRows()
    {
        // the planner derives a predicate from the rows of a VALUES; for a collated column the
        // rows are not a domain, and the constants here are not in byte order
        for (String collation : new String[] {"unicode", "unicode_ci"}) {
            assertThat(assertions.query(
                    """
                    SELECT count(*)
                    FROM (VALUES 'zitrone' COLLATE %1$s, 'Äpfel' COLLATE %1$s, 'Birne' COLLATE %1$s, CAST(NULL AS varchar) COLLATE %1$s) a(k)
                    JOIN (VALUES 'Äpfel' COLLATE %1$s, 'birne' COLLATE %1$s) b(k)
                    ON a.k = b.k
                    """.formatted(collation)))
                    .as(collation)
                    .matches(collation.equals("unicode") ? "VALUES BIGINT '1'" : "VALUES BIGINT '2'");
        }
    }

    @Test
    public void testConstants()
    {
        // equal constants of a collated type are distinct values: neither list deduplication,
        // subscripts, nor a comparison with a constant may replace one value with another
        assertThat(assertions.query(
                "SELECT CAST(x AS varchar) FROM (VALUES 'Alice' COLLATE unicode_ci, 'ALICE' COLLATE unicode_ci) t(x) WHERE x IN ('alice' COLLATE unicode_ci, 'ALICE' COLLATE unicode_ci)"))
                .matches("VALUES varchar 'Alice', varchar 'ALICE'");
        assertThat(assertions.query(
                "SELECT ARRAY['Alice' COLLATE unicode_ci, 'ALICE' COLLATE unicode_ci][2]"))
                .matches("VALUES 'ALICE' COLLATE unicode_ci");
        assertThat(assertions.query(
                "SELECT CAST(x AS varchar) FROM (VALUES 'Alice' COLLATE unicode_ci) t(x) WHERE x = 'ALICE' COLLATE unicode_ci"))
                .matches("VALUES varchar 'Alice'");
    }

    @Test
    public void testNoImplicitCollationChange()
    {
        // implicit collations never combine: comparing them needs an explicit COLLATE
        assertThat(assertions.query(
                "SELECT u = ci FROM (VALUES ('a' COLLATE unicode, 'a' COLLATE unicode_ci)) t(u, ci)"))
                .failure().hasErrorCode(COLLATION_MISMATCH).hasMessageContaining("Collations [unicode, unicode_ci] conflict");
        // pattern matching compares code points, so it rejects other collations
        assertThat(assertions.query("SELECT 'ALICE' COLLATE unicode_ci LIKE 'al%'"))
                .failure().hasErrorCode(NOT_SUPPORTED).hasMessageContaining("LIKE does not support collation unicode_ci");
    }
}
