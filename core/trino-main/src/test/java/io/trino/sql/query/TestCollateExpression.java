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

import io.airlift.slice.Slice;
import io.trino.Session;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.operator.scalar.ArrayAnyMatchFunction;
import io.trino.operator.scalar.ArrayContains;
import io.trino.operator.scalar.LongToBooleanFunction;
import io.trino.operator.scalar.ObjectToBooleanFunction;
import io.trino.spi.block.Block;
import io.trino.spi.function.Convention;
import io.trino.spi.function.Name;
import io.trino.spi.function.OperatorDependency;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeParameter;
import io.trino.spi.type.StandardTypes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.lang.invoke.MethodHandle;

import static io.trino.spi.StandardErrorCode.COLLATION_MISMATCH;
import static io.trino.spi.StandardErrorCode.COLLATION_NOT_FOUND;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.TYPE_MISMATCH;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.spi.function.OperatorType.EQUAL;
import static io.trino.spi.function.OperatorType.READ_VALUE;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.type.collation.CollationRegistry.collationRegistry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestCollateExpression
{
    private final QueryAssertions assertions = new QueryAssertions();

    {
        assertions.addFunctions(InternalFunctionBundle.builder()
                .scalars(ProbeMatchFunctions.class)
                .build());
    }

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testCollate()
    {
        assertThat(assertions.expression("a COLLATE unicode_ci")
                .binding("a", "'Alice'"))
                .hasType(createVarcharType(5, collationRegistry().getCollation("unicode_ci")))
                .isEqualTo("Alice");
        assertThat(assertions.query("SELECT 'Alice' COLLATE unicode_ci = 'ALICE'"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT 'Alice' = 'ALICE'"))
                .matches("VALUES false");
        // COLLATE binds tighter than concatenation, which keeps the operand's collation
        assertThat(assertions.query("SELECT COLLATION FOR ('a' || 'b' COLLATE unicode)"))
                .matches("VALUES varchar 'unicode'");
        assertThat(assertions.query("SELECT COLLATION FOR ('a' || 'b')"))
                .matches("VALUES varchar 'ucs_basic'");
        assertThat(assertions.query("SELECT NULL COLLATE unicode"))
                .matches("VALUES CAST(NULL AS varchar) COLLATE unicode");

        assertThat(assertions.query("SELECT 'a' COLLATE no_such_collation"))
                .failure().hasErrorCode(COLLATION_NOT_FOUND);
        // a collation name is an identifier: unquoted it folds to lower case, quoted it is taken as written
        assertThat(assertions.query("SELECT COLLATION FOR ('a' COLLATE UNICODE_CI)"))
                .matches("VALUES varchar 'unicode_ci'");
        assertThat(assertions.query("SELECT COLLATION FOR ('a' COLLATE \"unicode_ci\")"))
                .matches("VALUES varchar 'unicode_ci'");
        assertThat(assertions.query("SELECT 'a' COLLATE \"UNICODE_CI\""))
                .failure().hasErrorCode(COLLATION_NOT_FOUND);
        assertThat(assertions.query("SELECT 1 COLLATE unicode"))
                .failure().hasErrorCode(TYPE_MISMATCH);
        // a second COLLATE applies to a parenthesized expression (ISO/IEC 9075-2 6.32)
        assertThat(assertions.query("SELECT COLLATION FOR (('a' COLLATE unicode) COLLATE unicode_ci)"))
                .matches("VALUES varchar 'unicode_ci'");
        assertThat(assertions.query("SELECT 'a' COLLATE unicode COLLATE unicode_ci"))
                .failure().hasMessageContaining("An expression can have only one COLLATE clause");
    }

    @Test
    public void testLiteralsYield()
    {
        // a literal takes the collation of the column it is compared with
        assertThat(assertions.query(
                """
                SELECT count(*) FROM (VALUES 'Alice' COLLATE unicode_ci, 'ALICE' COLLATE unicode_ci, 'Bob' COLLATE unicode_ci) t(name)
                WHERE name = 'alice'
                """))
                .matches("VALUES BIGINT '2'");
        assertThat(assertions.query(
                """
                SELECT count(*) FROM (VALUES 'Alice' COLLATE unicode_ci, 'Bob' COLLATE unicode_ci) t(name)
                WHERE name IN ('ALICE', 'carol')
                """))
                .matches("VALUES BIGINT '1'");
        assertThat(assertions.query(
                """
                SELECT count(*) FROM (VALUES 'Müller' COLLATE unicode, 'Mutter' COLLATE unicode) t(name)
                WHERE name BETWEEN 'm' AND 'mv'
                """))
                .matches("VALUES BIGINT '2'");
    }

    @Test
    public void testDetermination()
    {
        // columns u and ci have the implicit collations unicode and unicode_ci
        String columns = " FROM (VALUES ('a' COLLATE unicode, 'A' COLLATE unicode_ci, CAST('a' AS varchar))) t(u, ci, plain)";
        // an explicit collation decides between implicit ones
        assertThat(assertions.query("SELECT u = ci COLLATE unicode_ci" + columns))
                .matches("VALUES true");
        assertThat(assertions.query(
                "SELECT 'a' COLLATE unicode = 'a' COLLATE unicode_ci"))
                .failure().hasErrorCode(COLLATION_MISMATCH).hasMessageContaining("Explicit collations [unicode, unicode_ci] conflict");
        // every comparison form applies collation determination
        for (String comparison : new String[] {"<", "<=", ">", ">=", "<>", "IS DISTINCT FROM", "IS NOT DISTINCT FROM"}) {
            assertThat(assertions.query(
                    "SELECT u %s ci".formatted(comparison) + columns))
                    .failure().hasErrorCode(COLLATION_MISMATCH);
        }
        assertThat(assertions.query("SELECT u IN (ci)" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT u BETWEEN ci AND 'z'" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT nullif(u, ci)" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT 'A' COLLATE unicode_ci IS DISTINCT FROM 'a'"))
                .matches("VALUES false");
        assertThat(assertions.query("SELECT nullif('A' COLLATE unicode_ci, 'a')"))
                .matches("VALUES CAST(NULL AS varchar(1)) COLLATE unicode_ci");
        assertThat(assertions.query("SELECT nullif(CAST('A' AS varchar), 'a' COLLATE unicode_ci)"))
                .matches("VALUES CAST(NULL AS varchar)");
        // a column of the default collation is implicit too, so it conflicts with a collated one
        assertThat(assertions.query("SELECT u = plain" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH);

        // a value of derivation none has no collation and takes no part (ISO/IEC 9075-2 9.15 4e),
        // so it is compared under the other operand's implicit collation
        String relation = "(VALUES (true, 'alice' COLLATE unicode_ci, CAST('ALICE' AS varchar))) t(flag, ci_name, plain_name)";
        String none = "CASE WHEN flag THEN ci_name ELSE plain_name END";
        assertThat(assertions.query("SELECT (%s) = plain_name FROM %s".formatted(none, relation)))
                .matches("VALUES false");
        assertThat(assertions.query("SELECT (%s) = ci_name FROM %s".formatted(none, relation)))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT (%s) = 'ALICE' COLLATE unicode_ci FROM %s".formatted(none, relation)))
                .matches("VALUES true");
        // a comparison needs one operand with a collation: a literal has the default collation
        // only by yielding, and two values of derivation none have none
        assertThat(assertions.query("SELECT (%s) = 'ALICE' FROM %s".formatted(none, relation)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT (%1$s) = (%1$s) FROM %2$s".formatted(none, relation)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
    }

    @Test
    public void testInList()
    {
        // x IN (a, b) is x = ANY (VALUES a, b) (ISO/IEC 9075-2 8.4): the items combine first, and
        // the value is compared with the result
        String columns = " FROM (VALUES ('A' COLLATE unicode_ci, 'a' COLLATE unicode, CAST('a' AS varchar))) t(ci, u, plain)";
        // items of different implicit collations combine to none, which takes no part
        assertThat(assertions.query("SELECT ci IN (u, plain)" + columns))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT ci IN ('x', u, plain)" + columns))
                .matches("VALUES true");
        // items of one implicit collation conflict with a value of another
        assertThat(assertions.query("SELECT ci IN (u, 'x')" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // an explicit item decides for the list, and literals yield to the value
        assertThat(assertions.query("SELECT plain IN ('A' COLLATE unicode_ci, u)" + columns))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT ci IN ('a', 'b')" + columns))
                .matches("VALUES true");
        // explicit items of different collations conflict
        assertThat(assertions.query("SELECT ci IN ('a' COLLATE unicode, 'b' COLLATE unicode_ci)" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH).hasMessageContaining("Explicit collations");
        // a value of derivation none still needs an item with a collation
        assertThat(assertions.query("SELECT (CASE WHEN true THEN ci ELSE u END) IN ('a')" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH);
    }

    @Test
    public void testBetween()
    {
        // x BETWEEN a AND b is x >= a AND x <= b (ISO/IEC 9075-2 8.3): each bound is compared with
        // the value under the collation determined from the two of them
        String columns = " FROM (VALUES ('b' COLLATE unicode_ci, 'b' COLLATE unicode, CAST('b' AS varchar))) t(ci, u, plain)";
        // 'b' >= 'a' under unicode_ci, and 'b' <= 'B' by code point is false
        assertThat(assertions.query("SELECT plain BETWEEN 'a' COLLATE unicode_ci AND 'B'" + columns))
                .matches("VALUES false");
        assertThat(assertions.query("SELECT plain BETWEEN 'a' COLLATE unicode_ci AND 'c'" + columns))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT plain NOT BETWEEN 'a' COLLATE unicode_ci AND 'B'" + columns))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT plain BETWEEN SYMMETRIC 'B' AND 'a' COLLATE unicode_ci" + columns))
                .matches("VALUES false");
        assertThat(assertions.query("SELECT plain BETWEEN SYMMETRIC 'c' AND 'a' COLLATE unicode_ci" + columns))
                .matches("VALUES true");
        // literal bounds yield to the value
        assertThat(assertions.query("SELECT ci BETWEEN 'A' AND 'B'" + columns))
                .matches("VALUES true");
        // a bound of another implicit collation conflicts with the value, whatever the other bound
        assertThat(assertions.query("SELECT ci BETWEEN u AND 'z'" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT ci BETWEEN 'a' AND u" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // a value of derivation none needs a collation in each comparison
        assertThat(assertions.query("SELECT (CASE WHEN true THEN ci ELSE u END) BETWEEN ci AND u" + columns))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT (CASE WHEN true THEN ci ELSE u END) BETWEEN ci AND 'z'" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // a value of another length still compares at one type
        assertThat(assertions.query("SELECT plain BETWEEN 'aaa' COLLATE unicode_ci AND 'bbb'" + columns))
                .matches("VALUES true");
    }

    @Test
    public void testSimpleCase()
    {
        // each WHEN of a simple CASE is a comparison of its own (ISO/IEC 9075-2 6.12 SR 2i)
        String columns = " FROM (VALUES ('A' COLLATE unicode_ci, 'a' COLLATE unicode, CAST('a' AS varchar))) t(ci, u, plain)";
        // an explicit collation in one clause does not decide for the others
        assertThat(assertions.query("SELECT CASE ci WHEN 'b' COLLATE unicode THEN 1 WHEN 'a' THEN 2 END" + columns))
                .matches("VALUES 2");
        assertThat(assertions.query("SELECT CASE plain WHEN 'A' COLLATE unicode_ci THEN 1 WHEN 'A' THEN 2 END" + columns))
                .matches("VALUES 1");
        assertThat(assertions.query("SELECT CASE plain WHEN 'b' COLLATE unicode_ci THEN 1 WHEN 'A' THEN 2 ELSE 3 END" + columns))
                .matches("VALUES 3");
        // clauses whose values have different implicit collations compare separately
        assertThat(assertions.query("SELECT CASE 'a' WHEN ci THEN 1 WHEN u THEN 2 END" + columns))
                .matches("VALUES 1");
        assertThat(assertions.query("SELECT CASE ci WHEN u THEN 1 END" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // the extended forms compare separately too
        assertThat(assertions.query("SELECT CASE plain WHEN = 'A' COLLATE unicode_ci THEN 1 WHEN > 'A' THEN 2 END" + columns))
                .matches("VALUES 1");
        assertThat(assertions.query("SELECT CASE plain WHEN IN ('x', 'A' COLLATE unicode_ci) THEN 1 WHEN IN ('A') THEN 2 END" + columns))
                .matches("VALUES 1");
        // in a BETWEEN, the bounds compare separately too: 'a' >= 'A' under unicode_ci, 'a' <= 'B' by code point
        assertThat(assertions.query("SELECT CASE plain WHEN BETWEEN 'A' COLLATE unicode_ci AND 'B' THEN 1 ELSE 2 END" + columns))
                .matches("VALUES 2");
        assertThat(assertions.query("SELECT CASE plain WHEN BETWEEN 'A' COLLATE unicode_ci AND 'b' THEN 1 ELSE 2 END" + columns))
                .matches("VALUES 1");
        // operand and values of different lengths still agree on one type
        assertThat(assertions.query("SELECT CASE ci WHEN 'aaa' COLLATE unicode THEN 1 WHEN 'a' THEN 2 END" + columns))
                .matches("VALUES 2");
    }

    @Test
    public void testCombination()
    {
        String columns = " FROM (VALUES ('a' COLLATE unicode, 'b' COLLATE unicode_ci, CAST(NULL AS varchar) COLLATE unicode)) t(u, ci, u_null)";
        // combining different implicit collations is valid until the result is compared
        assertThat(assertions.query("SELECT CASE WHEN true THEN u ELSE ci END" + columns))
                .matches("VALUES 'a'");
        assertThat(assertions.query("SELECT CASE WHEN true THEN u ELSE ci END = 'a'" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT COLLATION FOR (CASE WHEN true THEN u ELSE ci END)" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // a literal branch takes the column's collation
        assertThat(assertions.query("SELECT COLLATION FOR (coalesce(u_null, 'x'))" + columns))
                .matches("VALUES varchar 'unicode'");
        assertThat(assertions.query("SELECT COLLATION FOR (CASE WHEN true THEN u ELSE 'b' END)" + columns))
                .matches("VALUES varchar 'unicode'");
        // explicit collations in different branches conflict
        assertThat(assertions.query(
                "SELECT CASE WHEN true THEN 'a' COLLATE unicode ELSE 'b' COLLATE unicode_ci END"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
    }

    @Test
    public void testFunctionResults()
    {
        // string functions keep the collation of their arguments
        assertThat(assertions.query("SELECT COLLATION FOR (upper('a' COLLATE unicode))"))
                .matches("VALUES varchar 'unicode'");
        assertThat(assertions.query("SELECT COLLATION FOR (substr('abc' COLLATE unicode_ci, 2))"))
                .matches("VALUES varchar 'unicode_ci'");
        assertThat(assertions.query("SELECT upper('ä' COLLATE unicode) = 'Ä'"))
                .matches("VALUES true");
        // generic functions carry the collation through their type variable
        assertThat(assertions.query("SELECT COLLATION FOR (max(x)) FROM (VALUES 'a' COLLATE unicode) t(x)"))
                .matches("VALUES varchar 'unicode'");
        assertThat(assertions.query("SELECT COLLATION FOR (element_at(ARRAY['a' COLLATE unicode], 1))"))
                .matches("VALUES varchar 'unicode'");
        // a function of uncollated arguments keeps the default collation
        assertThat(assertions.query("SELECT COLLATION FOR (upper('a'))"))
                .matches("VALUES varchar 'ucs_basic'");
        // concatenating different implicit collations has no collation
        assertThat(assertions.query("SELECT u || ci = 'ab' FROM (VALUES ('a' COLLATE unicode, 'b' COLLATE unicode_ci)) t(u, ci)"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // a function declared over default-collation strings nested in an array accepts collated ones
        assertThat(assertions.query("SELECT CAST(concat_ws(',', ARRAY['a' COLLATE unicode_ci, 'b']) AS varchar)"))
                .matches("VALUES varchar 'a,b'");
        assertThat(assertions.query("SELECT CAST(array_join(ARRAY['a' COLLATE unicode_ci, 'b'], '-') AS varchar)"))
                .matches("VALUES varchar 'a-b'");
    }

    @Test
    public void testCollatedStringsAndChar()
    {
        // a char has no collation, so comparing it with a collated string would compare code
        // points; every comparison of the two is an error instead
        for (String query : new String[] {
                "SELECT 'a' COLLATE unicode_ci = CAST('A' AS char(1))",
                "SELECT 'a' COLLATE unicode_ci < CAST('B' AS char(1))",
                "SELECT 'a' COLLATE unicode_ci BETWEEN CAST('A' AS char(1)) AND CAST('B' AS char(1))",
                "SELECT 'a' COLLATE unicode_ci IN (CAST('A' AS char(1)))",
                "SELECT greatest('a' COLLATE unicode_ci, CAST('B' AS char(1)))",
                "SELECT contains(ARRAY['a' COLLATE unicode_ci], CAST('A' AS char(1)))",
                "SELECT ROW('a' COLLATE unicode_ci) = ROW(CAST('A' AS char(1)))",
                "SELECT x = CAST('A' AS char(1)) FROM (VALUES 'a' COLLATE unicode_ci) t(x)",
        }) {
            assertThat(assertions.query(query)).as(query)
                    .failure().hasErrorCode(COLLATION_MISMATCH);
        }
        // a char cast to varchar compares under the collation
        assertThat(assertions.query("SELECT 'a' COLLATE unicode_ci = CAST(CAST('A' AS char(1)) AS varchar)"))
                .matches("VALUES true");
        // a char and an uncollated string compare as before
        assertThat(assertions.query("SELECT CAST('a' AS varchar) = CAST('a' AS char(1))"))
                .matches("VALUES true");
    }

    @Test
    public void testRelationsDoNotCombineCollations()
    {
        // Set operations and VALUES rows combine column types without the collation rules, so
        // collated and uncollated columns do not combine and the query fails rather than mixing
        // collations
        assertThat(assertions.query("SELECT x FROM (SELECT 'a' COLLATE unicode UNION ALL SELECT 'b') t(x)"))
                .failure().hasErrorCode(TYPE_MISMATCH);
        assertThat(assertions.query("SELECT x FROM (VALUES 'a' COLLATE unicode, 'b') t(x)"))
                .failure().hasErrorCode(TYPE_MISMATCH);
        assertThat(assertions.query("SELECT x FROM (SELECT u FROM (VALUES 'a' COLLATE unicode) t(u) UNION SELECT ci FROM (VALUES 'a' COLLATE unicode_ci) t(ci)) t(x)"))
                .failure().hasErrorCode(TYPE_MISMATCH);
        // relations of one collation combine
        assertThat(assertions.query("SELECT COLLATION FOR (x) FROM (SELECT 'a' COLLATE unicode UNION ALL SELECT 'b' COLLATE unicode) t(x)"))
                .matches("VALUES varchar 'unicode', varchar 'unicode'");
    }

    @Test
    public void testSpecialFormResults()
    {
        // forms with their own syntax keep their argument's collation like ordinary functions
        assertThat(assertions.query("SELECT COLLATION FOR (trim(' a ' COLLATE unicode))"))
                .matches("VALUES varchar 'unicode'");
        assertThat(assertions.query("SELECT COLLATION FOR (overlay('abc' COLLATE unicode PLACING 'x' FROM 1))"))
                .matches("VALUES varchar 'unicode'");
        assertThat(assertions.query("SELECT COLLATION FOR (('abc' COLLATE unicode).upper())"))
                .matches("VALUES varchar 'unicode'");
        // the result is compared under that collation, not by code point
        assertThat(assertions.query("SELECT trim(' A ' COLLATE unicode_ci) = 'a'"))
                .matches("VALUES true");
        // and keeps it as a relation column, at the top of a select list
        assertThat(assertions.query("SELECT COLLATION FOR (x) FROM (SELECT upper('a' COLLATE unicode) x)"))
                .matches("VALUES varchar 'unicode'");
        assertThat(assertions.query("SELECT x = 'a' FROM (SELECT upper('a' COLLATE unicode_ci) x)"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT x = 'a' FROM (SELECT ('A' COLLATE unicode_ci).lower() x)"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT count(*) FROM (SELECT trim(x COLLATE unicode_ci) k FROM (VALUES ' a', 'A ') t(x)) GROUP BY k"))
                .matches("VALUES BIGINT '2'");
    }

    // columns u and ci have the implicit collations unicode and unicode_ci, so combining them has
    // derivation none
    private static final String COLUMNS = " FROM (VALUES ('a' COLLATE unicode, 'b' COLLATE unicode_ci, 1)) t(u, ci, x)";
    private static final String NONE_ARRAY = "ARRAY[u, ci]";
    private static final String NONE_VALUE = "CASE WHEN true THEN u ELSE ci END";

    @Test
    public void testCompositeValuesWithoutCollation()
    {
        // an array of strings of different implicit collations may be stored and returned, but
        // not compared: each element has derivation none
        assertThat(assertions.query("SELECT cardinality(%s)".formatted(NONE_ARRAY) + COLUMNS))
                .matches("VALUES BIGINT '2'");
        assertThat(assertions.query("SELECT CAST(%s AS array(varchar))".formatted(NONE_ARRAY) + COLUMNS))
                .matches("VALUES ARRAY[varchar 'a', varchar 'b']");
        for (String query : new String[] {
                "SELECT %s = ARRAY['A', 'B']".formatted(NONE_ARRAY),
                "SELECT contains(%s, 'A')".formatted(NONE_ARRAY),
                "SELECT %s[1] = 'A'".formatted(NONE_ARRAY),
                "SELECT element_at(%s, 1) = 'A'".formatted(NONE_ARRAY),
                "SELECT array_max(%s)".formatted(NONE_ARRAY),
                "SELECT array_sort(%s)".formatted(NONE_ARRAY),
                "SELECT array_distinct(%s)".formatted(NONE_ARRAY),
                "SELECT ROW(%s) = ROW('A')".formatted(NONE_VALUE),
                "SELECT ROW(1, %s) IN (ROW(1, 'A'))".formatted(NONE_VALUE),
                "SELECT ROW(%s)[1] = 'A'".formatted(NONE_VALUE),
                "SELECT x ORDER BY ROW(%s)".formatted(NONE_VALUE),
                "SELECT count(*) GROUP BY %s".formatted(NONE_ARRAY),
                "SELECT array_agg(DISTINCT ROW(%s))".formatted(NONE_VALUE),
                "SELECT greatest(u, ci)",
        }) {
            assertThat(assertions.query(query.replaceFirst("(?= ORDER BY| GROUP BY|$)", COLUMNS))).as(query)
                    .failure().hasErrorCode(COLLATION_MISMATCH);
        }
        // a cast gives every element the target type's collation
        assertThat(assertions.query("SELECT CAST(%s AS array(varchar)) = ARRAY['a', 'b']".formatted(NONE_ARRAY) + COLUMNS))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT CAST(ROW(%s) AS row(f varchar)).f = 'A'".formatted(NONE_VALUE) + COLUMNS))
                .matches("VALUES false");
        // explicit collations conflict inside composites as at the top level
        assertThat(assertions.query("SELECT ROW('a' COLLATE unicode) = ROW('a' COLLATE unicode_ci)"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
    }

    @Test
    public void testLiteralsYieldInsideComposites()
    {
        // a literal string inside a row, array, or map takes the collation it is compared with
        String ci = "ci";
        for (String query : new String[] {
                "SELECT ROW(1, %s) = ROW(1, 'A')".formatted(ci),
                "SELECT ROW(1, %s) IN (ROW(1, 'A'), ROW(2, 'B'))".formatted(ci),
                "SELECT ARRAY['A'] = ARRAY[%s]".formatted(ci),
                "SELECT contains(ARRAY[%s], 'A')".formatted(ci),
                "SELECT array_position(ARRAY[%s], 'A') = 1".formatted(ci),
                "SELECT map(ARRAY[1], ARRAY[%s]) = map(ARRAY[1], ARRAY['A'])".formatted(ci),
                "SELECT map(ARRAY[%s], ARRAY[1])['A'] = 1".formatted(ci),
                "SELECT greatest('A', %s) = 'a'".formatted(ci),
                "SELECT CASE %s WHEN 'A' THEN true ELSE false END".formatted(ci),
        }) {
            assertThat(assertions.query(query + " FROM (VALUES 'a' COLLATE unicode_ci) t(ci)")).as(query)
                    .matches("VALUES true");
        }
        // a literal yields to an element's collation, so ordering uses the collation
        assertThat(assertions.query("SELECT greatest('B', 'a' COLLATE unicode_ci)"))
                .matches("VALUES CAST('B' AS varchar(1)) COLLATE unicode_ci");
    }

    @Test
    public void testFunctionTypeVariables()
    {
        // the strings bound to each type variable combine separately, so a map's keys and values
        // keep their own collations
        String map = "map(ARRAY[k], ARRAY[v])";
        String columns = " FROM (VALUES ('k' COLLATE unicode_ci, 'v' COLLATE unicode)) t(k, v)";
        assertThat(assertions.query("SELECT element_at(%s, 'K') = 'v'".formatted(map) + columns))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT COLLATION FOR (element_at(%s, 'K'))".formatted(map) + columns))
                .matches("VALUES varchar 'unicode'");
        // an explicit index collation matching the keys' does not change the values' collation
        assertThat(assertions.query("SELECT COLLATION FOR (element_at(map(ARRAY[k], ARRAY[v]), 'K' COLLATE unicode_ci))" + columns))
                .matches("VALUES varchar 'unicode'");
        // element_at compares its key with the map's keys, so keys without a collation fail
        assertThat(assertions.query("SELECT element_at(map(ARRAY[%s], ARRAY[1]), 'a')".formatted(NONE_VALUE) + COLUMNS))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // NULLIF compares each string position
        assertThat(assertions.query("SELECT NULLIF(ROW(k), ROW('K')) IS NULL" + columns))
                .matches("VALUES true");
    }

    @Test
    public void testLambdaArgumentsKeepCollations()
    {
        // a lambda receives the elements with their collations
        for (String query : new String[] {
                "SELECT any_match(%s, x -> x = 'A')".formatted(NONE_ARRAY),
                "SELECT transform(%s, x -> x = 'A')".formatted(NONE_ARRAY),
                "SELECT zip_with(%s, ARRAY['A', 'B'], (x, y) -> x = y)".formatted(NONE_ARRAY),
                "SELECT array_sort(%s, (x, y) -> IF(x < y, -1, 1))".formatted(NONE_ARRAY),
        }) {
            assertThat(assertions.query(query + COLUMNS)).as(query)
                    .failure().hasErrorCode(COLLATION_MISMATCH);
        }
        String columns = " FROM (VALUES ('a' COLLATE unicode_ci, 'b' COLLATE unicode_ci)) t(a, b)";
        assertThat(assertions.query("SELECT any_match(ARRAY[a], x -> x = 'A')" + columns))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT filter(ARRAY[a, b], x -> x = 'A')" + columns))
                .matches("VALUES ARRAY['a' COLLATE unicode_ci]");
        assertThat(assertions.query("SELECT COLLATION FOR (transform(ARRAY['a' COLLATE unicode], x -> upper(x))[1])"))
                .matches("VALUES varchar 'unicode'");
    }

    @Test
    public void testElementsKeepCollations()
    {
        // an element or field selected from a composite has that element's collation
        assertThat(assertions.query("SELECT COLLATION FOR (ARRAY['a' COLLATE unicode][1])"))
                .matches("VALUES varchar 'unicode'");
        assertThat(assertions.query("SELECT COLLATION FOR (ROW(1, 'a' COLLATE unicode)[2])"))
                .matches("VALUES varchar 'unicode'");
        assertThat(assertions.query("SELECT COLLATION FOR (map(ARRAY[1], ARRAY['a' COLLATE unicode])[1])"))
                .matches("VALUES varchar 'unicode'");
        // the derivation of an element is kept: an explicit element conflicts with another explicit collation
        assertThat(assertions.query("SELECT ARRAY['a' COLLATE unicode][1] = 'a' COLLATE unicode_ci"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
    }

    @Test
    public void testCollationBlindStringFunctions()
    {
        // functions that search strings compare code points, which a collation would not
        for (String query : new String[] {
                "SELECT strpos('ABC' COLLATE unicode_ci, 'b')",
                "SELECT starts_with('ABC' COLLATE unicode_ci, 'a')",
                "SELECT replace('ABC' COLLATE unicode_ci, 'b', 'x')",
                "SELECT regexp_like('ABC' COLLATE unicode_ci, 'b')",
                "SELECT split('A,B' COLLATE unicode_ci, ',')",
                "SELECT approx_set('a' COLLATE unicode_ci)",
                "SELECT make_set_digest('a' COLLATE unicode_ci)",
                "SELECT ltrim('AaX' COLLATE unicode_ci, 'a')",
                "SELECT rtrim('XaA' COLLATE unicode_ci, 'a')",
                "SELECT \"trim\"('aXa' COLLATE unicode_ci, 'a')",
                "SELECT ltrim('AaX', 'a' COLLATE unicode_ci)",
                "SELECT url_extract_parameter('http://x/?NAME=1' COLLATE unicode_ci, 'name')",
                "SELECT json_array_contains('[\"A\"]', 'a' COLLATE unicode_ci)",
                "SELECT position('b' IN 'ABC' COLLATE unicode_ci)",
        }) {
            assertThat(assertions.query(query)).as(query)
                    .failure().hasErrorCode(NOT_SUPPORTED);
        }
        // a cast to the default collation compares code points
        assertThat(assertions.query("SELECT strpos(CAST('ABC' COLLATE unicode_ci AS varchar), 'B')"))
                .matches("VALUES BIGINT '2'");
        // functions that do not compare contents keep binding
        assertThat(assertions.query("SELECT length('ABC' COLLATE unicode_ci), upper('a' COLLATE unicode_ci) = 'A'"))
                .matches("VALUES (BIGINT '3', true)");
        assertThat(assertions.query("SELECT word_stem('running' COLLATE unicode_ci) = 'RUN'"))
                .matches("VALUES true");
    }

    @Test
    public void testAggregateResultsKeepCollations()
    {
        // a string aggregate or window function returns its argument's collation
        String values = "(SELECT v COLLATE unicode_ci x FROM (VALUES 'b', 'A', 'a') t(v))";
        assertThat(assertions.query("SELECT listagg(x, ',') WITHIN GROUP (ORDER BY x) = 'a,a,b' FROM %s".formatted(values)))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT DISTINCT listagg(x, ',') WITHIN GROUP (ORDER BY x) OVER () = 'A,A,B' FROM %s".formatted(values)))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT max(x) = 'B', COLLATION FOR (max(x)) FROM %s".formatted(values)))
                .matches("VALUES (true, varchar 'unicode_ci')");
        assertThat(assertions.query("SELECT DISTINCT max(x) OVER () = 'B' FROM %s".formatted(values)))
                .matches("VALUES true");
    }

    @Test
    public void testUncollatedKeys()
    {
        String relation = "(VALUES (1, 'a' COLLATE unicode, 'b' COLLATE unicode_ci)) t(x, u, ci)";
        String uncollated = "CASE WHEN x = 1 THEN u ELSE ci END";
        for (String query : new String[] {
                "SELECT x FROM %2$s ORDER BY %1$s",
                "SELECT count(*) FROM %2$s GROUP BY %1$s",
                "SELECT DISTINCT %1$s FROM %2$s",
                "SELECT row_number() OVER (PARTITION BY %1$s) FROM %2$s",
                "SELECT row_number() OVER (ORDER BY %1$s) FROM %2$s",
                "SELECT count(DISTINCT %1$s) FROM %2$s",
                "SELECT max(%1$s) FROM %2$s",
                "SELECT max_by(x, %1$s) FROM %2$s",
                "SELECT histogram(%1$s) FROM %2$s",
                "SELECT approx_distinct(%1$s) FROM %2$s",
                "SELECT map_agg(%1$s, x) FROM %2$s",
                "SELECT array_agg(x ORDER BY %1$s) FROM %2$s",
        }) {
            assertThat(assertions.query(query.formatted(uncollated, relation))).as(query)
                    .failure().hasErrorCode(COLLATION_MISMATCH);
        }
        // an aggregation that does not compare its argument accepts one without a collation
        // (ISO/IEC 9075-2 10.9)
        assertThat(assertions.query("SELECT count(%1$s), CAST(arbitrary(%1$s) AS varchar), cardinality(array_agg(%1$s)), CAST(map_agg(x, %1$s) AS map(integer, varchar)) FROM %2$s".formatted(uncollated, relation)))
                .matches("VALUES (BIGINT '1', varchar 'a', BIGINT '1', map(ARRAY[1], ARRAY[varchar 'a']))");
        assertThat(assertions.query("SELECT CAST(listagg(%1$s, ',') WITHIN GROUP (ORDER BY x) AS varchar) FROM %2$s".formatted(uncollated, relation)))
                .matches("VALUES varchar 'a'");
        // an explicit collation makes the key orderable
        assertThat(assertions.query("SELECT x FROM %2$s ORDER BY (%1$s) COLLATE unicode".formatted(uncollated, relation)))
                .matches("VALUES 1");
    }

    @Test
    public void testReviewRegressions()
    {
        String columns = " FROM (VALUES ('a' COLLATE unicode, 'A' COLLATE unicode_ci, CAST('a' AS varchar(1)))) t(u, ci, plain)";
        // a simple CASE fragment does not relabel the operand for the next fragment, in either order
        assertThat(assertions.query("SELECT CASE plain WHEN = 'x' COLLATE unicode_ci THEN 1 WHEN = CAST('a' AS varchar(1)) THEN 2 ELSE 3 END" + columns))
                .matches("VALUES 2");
        assertThat(assertions.query("SELECT CASE plain WHEN = CAST('x' AS varchar(1)) THEN 1 WHEN = 'A' COLLATE unicode_ci THEN 2 ELSE 3 END" + columns))
                .matches("VALUES 2");
        // a function result keeps an explicit argument collation (6.32 SR 3, 6.33 SR 9)
        assertThat(assertions.query("SELECT upper('a' COLLATE ucs_basic) = ('A' COLLATE unicode_ci)"))
                .failure().hasErrorCode(COLLATION_MISMATCH).hasMessageContaining("Explicit collations");
        assertThat(assertions.query("SELECT ('a' COLLATE ucs_basic || 'b') = ('AB' COLLATE unicode_ci)"))
                .failure().hasErrorCode(COLLATION_MISMATCH).hasMessageContaining("Explicit collations");
        // a result computed only from literals yields, as CASE and COALESCE results do
        assertThat(assertions.query("SELECT ci = upper('a'), ci = 'A' || '', ci = coalesce('a', 'b')" + columns))
                .matches("VALUES (true, true, true)");
        // a result that does not derive from its argument's text keeps the default collation
        assertThat(assertions.query("SELECT COLLATION FOR (typeof(ci)), typeof(ci) = upper(typeof(ci))" + columns))
                .matches("VALUES (varchar 'ucs_basic', false)");
        // TRIM's result is the trimmed source (6.33 SR 14d), and matching characters by code point
        // is not supported under a collation
        assertThat(assertions.query("SELECT COLLATION FOR (trim(plain))" + columns))
                .matches("VALUES varchar 'ucs_basic'");
        assertThat(assertions.query("SELECT COLLATION FOR (trim(ci))" + columns))
                .matches("VALUES varchar 'unicode_ci'");
        assertThat(assertions.query("SELECT trim('A' COLLATE unicode_ci FROM 'aXa')"))
                .failure().hasErrorCode(NOT_SUPPORTED);
        assertThat(assertions.query("SELECT trim(BOTH ('x' COLLATE unicode_ci) FROM CAST('xA' AS varchar(2)))"))
                .failure().hasErrorCode(NOT_SUPPORTED);
        // strings joined from an array carry the array's collation
        assertThat(assertions.query("SELECT concat_ws(',', ARRAY['a' COLLATE unicode_ci, 'b']) = 'A,B', array_join(ARRAY['a' COLLATE unicode_ci, 'b'], ',') = 'A,B'"))
                .matches("VALUES (true, true)");
        // a char compares with a char at the same position of a row, and a collated string with a string
        assertThat(assertions.query("SELECT ROW('a' COLLATE unicode_ci, CAST('x' AS char(1))) = ROW('A', CAST('x' AS char(1)))"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT ROW('a' COLLATE unicode_ci, CAST('x' AS char(1))) = ROW('A' COLLATE unicode_ci, CAST('x' AS char(1)))"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT ROW('a' COLLATE unicode_ci) = ROW(CAST('A' AS char(1)))"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
    }

    @Test
    public void testFunctionArgumentsAlignPerPosition()
    {
        String columns = " FROM (VALUES ('a' COLLATE unicode, 'b' COLLATE unicode_ci, 'A' COLLATE unicode_ci)) t(u, ci, p)";
        // the fields of a row bound to one type variable keep their own collations
        assertThat(assertions.query("SELECT contains(ARRAY[ROW('a' COLLATE unicode_ci, 'b' COLLATE unicode)], ROW('A', 'b'))"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT contains(ARRAY[ROW('A' COLLATE unicode_ci, CAST('B' AS varchar))], ROW('a' COLLATE unicode_ci, CAST('b' AS varchar)))"))
                .matches("VALUES false");
        // a comparison determined after binding is the one the function uses
        assertThat(assertions.query("SELECT ARRAY[u, ci][1] = p, contains(ARRAY[u, ci], p)" + columns))
                .matches("VALUES (true, true)");
        // a generic result takes its declared variable's derivations: the value, not the key
        assertThat(assertions.query("SELECT max_by(CAST('a' AS varchar(1)), 'k' COLLATE unicode_ci) = 'A'"))
                .matches("VALUES false");
        assertThat(assertions.query("SELECT max_by(CAST('a' AS varchar(1)), 'k' COLLATE unicode_ci) OVER () = 'A'"))
                .matches("VALUES false");
    }

    @Test
    public void testMapLookupsKeepKeyCollation()
    {
        // a map's keys are found under their own collation only
        assertThat(assertions.query("SELECT map(ARRAY[CAST('a' AS varchar(1))], ARRAY[1])['A' COLLATE unicode_ci]"))
                .failure().hasErrorCode(COLLATION_MISMATCH).hasMessageContaining("cannot be looked up under collation unicode_ci");
        assertThat(assertions.query("SELECT element_at(map(ARRAY['a', 'A', 'b'], ARRAY[1, 2, 3]), 'B' COLLATE unicode_ci)"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT element_at(map(ARRAY['a' COLLATE unicode_ci], ARRAY[1]), 'A' COLLATE unicode_ci)"))
                .matches("VALUES 1");
        // the value's collation is not changed by the index
        assertThat(assertions.query("SELECT element_at(map(ARRAY['k'], ARRAY[CAST('v' AS varchar(1))]), 'k') = 'V'"))
                .matches("VALUES false");
        // functions that build maps find equal keys, so the keys need a collation
        String columns = " FROM (VALUES (map(ARRAY['a' COLLATE unicode], ARRAY[1]), map(ARRAY['a' COLLATE unicode_ci], ARRAY[1]))) t(mu, mci)";
        assertThat(assertions.query("SELECT map_concat(mu, mci)" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT map_zip_with(mu, mci, (k, x, y) -> x)" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT transform_keys(mu, (k, v) -> CASE WHEN v = 1 THEN k ELSE element_at(map_keys(mci), 1) END)" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH);
    }

    @Test
    public void testLambdasCarryDerivations()
    {
        String columns = " FROM (VALUES ('a' COLLATE unicode, 'b' COLLATE unicode_ci, 'a' COLLATE unicode_ci)) t(u, ci, x)";
        // a lambda parameter has its argument's derivation while the call is resolved
        assertThat(assertions.query("SELECT any_match(ARRAY['a' COLLATE unicode_ci], e -> e = CAST('A' AS varchar(1)))"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT transform(ARRAY['A'], e -> e = x)" + columns))
                .matches("VALUES ARRAY[true]");
        // a lambda result has its body's derivation
        assertThat(assertions.query("SELECT transform(ARRAY[1], e -> CASE WHEN e = 1 THEN u ELSE ci END)[1] = 'a'" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT zip_with(ARRAY[1], ARRAY[1], (l, r) -> 'a' COLLATE unicode)[1] = 'a' COLLATE unicode_ci"))
                .failure().hasErrorCode(COLLATION_MISMATCH).hasMessageContaining("Explicit collations");
        assertThat(assertions.query("SELECT transform_values(map(ARRAY[1], ARRAY[1]), (k, v) -> CASE WHEN v = 1 THEN u ELSE ci END)[1] = 'a'" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH);
    }

    @Test
    public void testNamedArgumentsAlignInDeclaredOrder()
    {
        // naming arguments in another order binds the same collations
        assertThat(assertions.query(
                """
                WITH FUNCTION probe_contains(items array(varchar), probe varchar) RETURNS boolean RETURN contains(items, probe)
                SELECT probe_contains(ARRAY['a'], 'a'), probe_contains(probe => 'a', items => ARRAY['a'])
                """))
                .matches("VALUES (true, true)");
        assertThat(assertions.query("SELECT contains(ARRAY['a' COLLATE unicode_ci], 'A')"))
                .matches("VALUES true");
        // and named collated arguments bind as the positional call does
        assertThat(assertions.query("SELECT probe_named(ARRAY['a' COLLATE unicode_ci], 'A'), probe_named(probe => 'A', items => ARRAY['a' COLLATE unicode_ci])"))
                .matches("VALUES (true, true)");
        assertThat(assertions.query("SELECT probe_named(probe => 'A' COLLATE unicode, items => ARRAY['a' COLLATE unicode_ci])"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
    }

    @Test
    public void testNullOperandsYield()
    {
        String relation = " FROM (SELECT 'a' COLLATE unicode_ci x)";
        // an untyped NULL operand yields, as in a comparison
        assertThat(assertions.query("SELECT NULL BETWEEN x AND x" + relation))
                .matches("VALUES CAST(NULL AS boolean)");
        assertThat(assertions.query("SELECT CASE NULL WHEN x THEN 1 ELSE 0 END" + relation))
                .matches("VALUES 0");
        assertThat(assertions.query("SELECT NULL = x, x BETWEEN NULL AND 'z'" + relation))
                .matches("VALUES (CAST(NULL AS boolean), CAST(NULL AS boolean))");
        // a cast is implicit, null or not (ISO/IEC 9075-2 6.13 SR 11)
        for (String cast : new String[] {"CAST(NULL AS varchar)", "CAST(NULLIF(1, 1) AS varchar)", "CAST('a' AS varchar)"}) {
            assertThat(assertions.query("SELECT x = %s".formatted(cast) + relation)).as(cast)
                    .failure().hasErrorCode(COLLATION_MISMATCH);
        }
        // a parameter yields like a literal, including the null cast JDBC binds for a null string
        for (String value : new String[] {"NULL", "CAST(NULL AS varchar)", "CAST(NULL AS varchar(10))"}) {
            assertThat(assertions.query("EXECUTE IMMEDIATE 'SELECT x = ? FROM (SELECT ''a'' COLLATE unicode_ci x)' USING %s".formatted(value))).as(value)
                    .matches("VALUES CAST(NULL AS boolean)");
        }
        assertThat(assertions.query("EXECUTE IMMEDIATE 'SELECT x = ?, COLLATION FOR (?) FROM (SELECT ''a'' COLLATE unicode_ci x)' USING CAST('A' AS varchar), CAST('A' AS varchar)"))
                .matches("VALUES (true, varchar 'ucs_basic')");
        // a parameter value with COLLATE keeps its collation
        assertThat(assertions.query("EXECUTE IMMEDIATE 'SELECT COLLATION FOR (?)' USING 'a' COLLATE unicode_ci"))
                .matches("VALUES varchar 'unicode_ci'");
        assertThat(assertions.query("EXECUTE IMMEDIATE 'SELECT x COLLATE unicode_ci = ? FROM (SELECT ''a'' x)' USING 'A' COLLATE unicode"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
    }

    @Test
    public void testInListIsAnyComparison()
    {
        // IN is = ANY over the combined list: a value of derivation none takes no part
        assertThat(assertions.query("SELECT coalesce(a, b) IN (b), coalesce(a, b) = b FROM (VALUES (CAST('A' AS varchar), 'a' COLLATE unicode_ci)) t(a, b)"))
                .matches("VALUES (true, true)");
        // the list's collation is not the boolean result's
        assertThat(assertions.query("VALUES ('x' IN ('a' COLLATE unicode_ci)), ('x' IN ('b' COLLATE unicode))"))
                .matches("VALUES false, false");
    }

    @Test
    public void testRoutineSignaturesRejectCollations()
    {
        assertThat(assertions.query("WITH FUNCTION f(x varchar COLLATE unicode_ci) RETURNS bigint RETURN 1 SELECT f('a')"))
                .failure().hasErrorCode(NOT_SUPPORTED).hasMessageContaining("Collated types are not supported in function signatures");
        assertThat(assertions.query("WITH FUNCTION g(x varchar) RETURNS varchar COLLATE unicode_ci RETURN x SELECT g('a')"))
                .failure().hasErrorCode(NOT_SUPPORTED);
        assertThat(assertions.query("WITH FUNCTION h(x array(varchar COLLATE unicode_ci)) RETURNS bigint RETURN 1 SELECT h(ARRAY['a'])"))
                .failure().hasErrorCode(NOT_SUPPORTED);
    }

    @Test
    public void testOrderAndGroup()
    {
        assertThat(assertions.query(
                "SELECT x FROM (VALUES 'z', 'ä', 'a') t(x) ORDER BY x"))
                .ordered()
                .matches("VALUES 'a', 'z', 'ä'");
        assertThat(assertions.query(
                "SELECT x FROM (VALUES 'z', 'ä', 'a') t(x) ORDER BY x COLLATE unicode"))
                .ordered()
                .matches("VALUES 'a', 'ä', 'z'");
        assertThat(assertions.query(
                "SELECT count(*) FROM (SELECT DISTINCT x COLLATE unicode_ci FROM (VALUES 'Alice', 'ALICE', 'Bob') t(x))"))
                .matches("VALUES BIGINT '2'");
        assertThat(assertions.query(
                "SELECT count(*) FROM (SELECT x COLLATE unicode_ci, count(*) FROM (VALUES 'Alice', 'ALICE', 'Bob') t(x) GROUP BY x COLLATE unicode_ci)"))
                .matches("VALUES BIGINT '2'");
    }

    @Test
    public void testPatternNavigationKeepsDerivations()
    {
        // a navigation function returns a value of another row, with the operand's derivation
        String relation = " FROM (VALUES ('a' COLLATE unicode, 'b' COLLATE unicode_ci)) t(x, y)";
        for (String navigation : new String[] {"FIRST", "LAST", "PREV", "NEXT"}) {
            assertThat(assertions.query("SELECT m" + relation + " MATCH_RECOGNIZE (MEASURES %s(coalesce(A.x, A.y)) = 'a' AS m PATTERN (A) DEFINE A AS true)".formatted(navigation)))
                    .as(navigation)
                    .failure().hasErrorCode(COLLATION_MISMATCH);
            assertThat(assertions.query("SELECT m" + relation + " MATCH_RECOGNIZE (MEASURES %s(A.x COLLATE ucs_basic) = ('A' COLLATE unicode_ci) AS m PATTERN (A) DEFINE A AS true)".formatted(navigation)))
                    .as(navigation)
                    .failure().hasErrorCode(COLLATION_MISMATCH);
        }
        assertThat(assertions.query("SELECT m" + relation + " MATCH_RECOGNIZE (MEASURES FIRST(A.y) = 'B' AS m PATTERN (A) DEFINE A AS true)"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT m" + relation + " MATCH_RECOGNIZE (MEASURES LAST(A.x COLLATE unicode_ci) = 'A' AS m PATTERN (A) DEFINE A AS true)"))
                .matches("VALUES true");
    }

    @Test
    public void testWindowMeasuresKeepDerivations()
    {
        // a window measure has its expression's derivation
        String relation = " FROM (VALUES (1, 'a' COLLATE unicode, 'b' COLLATE unicode_ci)) t(id, x, y)";
        String window = "(ORDER BY id MEASURES %s AS m ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING PATTERN (A) DEFINE A AS true)";
        assertThat(assertions.query("SELECT COLLATION FOR (m OVER %s)".formatted(window.formatted("coalesce(A.x, A.y)")) + relation))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT (m OVER %s) = 'B'".formatted(window.formatted("coalesce(A.x, A.y)")) + relation))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT COLLATION FOR (m OVER %s), (m OVER %1$s) = 'B'".formatted(window.formatted("A.y")) + relation))
                .matches("VALUES (varchar 'unicode_ci', true)");
    }

    @Test
    public void testTransformingFunctionsKeepCollation()
    {
        // the result of NORMALIZE is the normalized string (ISO/IEC 9075-2 6.33 SR 18a)
        assertThat(assertions.query("SELECT normalize(ci) = 'A', normalize(ci, NFD) = 'A', url_decode(ci) = 'A', url_encode(ci) = 'A', upper(ci) = 'a' FROM (VALUES 'a' COLLATE unicode_ci) t(ci)"))
                .matches("VALUES (true, true, true, true, true)");
        assertThat(assertions.query("SELECT COLLATION FOR (normalize('a' COLLATE unicode_ci, NFC)), COLLATION FOR (normalize('a'))"))
                .matches("VALUES (varchar 'unicode_ci', varchar 'ucs_basic')");
        // trimming whitespace, and trimming characters from a default-collation string, keep working
        assertThat(assertions.query("SELECT ltrim('aaX', 'a'), rtrim('Xaa', 'a'), \"trim\"('aXa', 'a'), ltrim('  X' COLLATE unicode_ci) = 'x', \"trim\"(' X ' COLLATE unicode_ci) = 'x'"))
                .matches("VALUES (CAST('X' AS varchar(3)), CAST('X' AS varchar(3)), CAST('X' AS varchar(3)), true, true)");
    }

    @Test
    public void testDistinctNeedsBoundCollation()
    {
        String values = "(SELECT v COLLATE unicode_ci k FROM (VALUES 'Alice', 'ALICE', 'bob') t(v))";
        // DISTINCT compares the arguments as bound, and listagg binds them to the default collation
        assertThat(assertions.query("SELECT listagg(DISTINCT k, ',') WITHIN GROUP (ORDER BY k) FROM %s".formatted(values)))
                .failure().hasErrorCode(NOT_SUPPORTED);
        assertThat(assertions.query("SELECT count(DISTINCT k), cardinality(array_agg(DISTINCT k)) FROM %s".formatted(values)))
                .matches("VALUES (BIGINT '2', BIGINT '2')");
        assertThat(assertions.query("SELECT listagg(DISTINCT CAST(k AS varchar), ',') WITHIN GROUP (ORDER BY CAST(k AS varchar)) FROM %s".formatted(values)))
                .matches("VALUES varchar 'ALICE,Alice,bob'");
    }

    @Test
    public void testCompositeMapKeysKeepKeyCollation()
    {
        String plainKeys = "map(ARRAY[ROW(CAST('a' AS varchar), 1)], ARRAY[10])";
        String ciKeys = "map(ARRAY[ROW('a' COLLATE unicode_ci, 1)], ARRAY[10])";
        // each string of a composite key is found under the key's collation only
        assertThat(assertions.query("SELECT %s[ROW('A' COLLATE unicode_ci, 1)]".formatted(plainKeys)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT element_at(%s, ROW('A' COLLATE unicode_ci, 1))".formatted(plainKeys)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT %1$s[ROW('A' COLLATE unicode_ci, 1)], element_at(%1$s, ROW('A' COLLATE unicode_ci, 1)), %1$s[ROW('A', 1)], element_at(%1$s, ROW('A', 1))".formatted(ciKeys)))
                .matches("VALUES (10, 10, 10, 10)");
        assertThat(assertions.query("SELECT element_at(%s, ROW('A', 1))".formatted(plainKeys)))
                .matches("VALUES CAST(NULL AS integer)");
        // and so is each string of a map-valued key
        String mapKeys = "map(ARRAY[map(ARRAY[1], ARRAY['a' COLLATE unicode_ci])], ARRAY[10])";
        assertThat(assertions.query("SELECT %1$s[map(ARRAY[1], ARRAY['A'])], element_at(%1$s, map(ARRAY[1], ARRAY['A']))".formatted(mapKeys)))
                .matches("VALUES (10, 10)");
        assertThat(assertions.query("SELECT %s[map(ARRAY[1], ARRAY['A' COLLATE unicode])]".formatted(mapKeys)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT element_at(%s, map(ARRAY[1], ARRAY['A' COLLATE unicode]))".formatted(mapKeys)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // a function that builds a map finds equal keys under one collation
        assertThat(assertions.query("SELECT cardinality(map_concat(map(ARRAY['a' COLLATE unicode_ci], ARRAY[1]), map(ARRAY[CAST('A' AS varchar(1))], ARRAY[2])))"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT cardinality(map_zip_with(map(ARRAY['a' COLLATE unicode_ci], ARRAY[1]), map(ARRAY[CAST('A' AS varchar(1))], ARRAY[2]), (k, x, y) -> x))"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT cardinality(map_concat(map(ARRAY['a' COLLATE unicode_ci], ARRAY[1]), map(ARRAY['A' COLLATE unicode_ci], ARRAY[2])))"))
                .matches("VALUES BIGINT '1'");
    }

    @Test
    public void testLambdaDerivationsAcrossOverloads()
    {
        // an overload that cannot accept the lambda does not change its parameters' derivations
        assertThat(assertions.query("SELECT probe_match(ARRAY['a' COLLATE unicode_ci], e -> e = CAST('A' AS varchar(1))), probe_match(1, 1)"))
                .matches("VALUES (true, true)");
        // nor does one that accepts the lambda but not the other arguments
        assertThat(assertions.query("SELECT probe_any(%s, e -> e = e)".formatted(NONE_ARRAY) + COLUMNS))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT probe_any(ARRAY['a' COLLATE unicode_ci], e -> e = e), probe_any(1, e -> e = 1)"))
                .matches("VALUES (true, true)");
        // nor one whose concrete parameter, varchar(1), does not take a varchar(10)
        assertThat(assertions.query("SELECT probe_bounded(ARRAY['a' COLLATE unicode_ci], CAST('x' AS varchar(10)), e -> e = CAST('A' AS varchar(1)))"))
                .matches("VALUES true");
        // a lambda computed only from literals yields like a literal
        assertThat(assertions.query("SELECT name = upper('alice'), name = transform(ARRAY[1], n -> upper('alice'))[1] FROM (VALUES 'Alice' COLLATE unicode_ci) t(name)"))
                .matches("VALUES (true, true)");
    }

    @Test
    public void testDescribeCollationForParameter()
    {
        Session session = assertions.sessionBuilder()
                .addPreparedStatement("collation_for", "SELECT COLLATION FOR (?) AS c")
                .build();
        // an unbound parameter is described as a string
        assertThat(assertions.getQueryRunner().execute(session, "DESCRIBE INPUT collation_for").getMaterializedRows().getFirst().getField(1))
                .isEqualTo("varchar");
        assertThat(assertions.getQueryRunner().execute(session, "DESCRIBE OUTPUT collation_for").getMaterializedRows().getFirst().getField(4))
                .isEqualTo("varchar");
        assertThat(assertions.query(session, "EXECUTE collation_for USING 'a' COLLATE unicode_ci"))
                .matches("VALUES varchar 'unicode_ci'");
    }

    public static final class ProbeMatchFunctions
    {
        private ProbeMatchFunctions() {}

        @ScalarFunction("probe_match")
        @TypeParameter("T")
        @SqlType(StandardTypes.BOOLEAN)
        @SqlNullable
        public static Boolean probeMatch(
                @OperatorDependency(operator = READ_VALUE, argumentTypes = "T", convention = @Convention(arguments = BLOCK_POSITION_NOT_NULL, result = FAIL_ON_NULL)) MethodHandle readValue,
                @SqlType("array(T)") Block array,
                @SqlType("function(T, boolean)") ObjectToBooleanFunction function)
                throws Throwable
        {
            return ArrayAnyMatchFunction.anyMatch(readValue, array, function);
        }

        @ScalarFunction("probe_match")
        @SqlType(StandardTypes.BOOLEAN)
        public static boolean probeMatch(@SqlType(StandardTypes.BIGINT) long left, @SqlType(StandardTypes.BIGINT) long right)
        {
            return left == right;
        }

        @ScalarFunction("probe_named")
        @TypeParameter("T")
        @SqlType(StandardTypes.BOOLEAN)
        @SqlNullable
        public static Boolean probeNamed(
                @OperatorDependency(operator = EQUAL, argumentTypes = {"T", "T"}, convention = @Convention(arguments = {BLOCK_POSITION_NOT_NULL, NEVER_NULL}, result = NULLABLE_RETURN)) MethodHandle equals,
                @Name("items") @SqlType("array(T)") Block items,
                @Name("probe") @SqlType("T") Object probe)
        {
            return ArrayContains.contains(equals, items, probe);
        }

        @ScalarFunction("probe_bounded")
        @TypeParameter("T")
        @SqlType(StandardTypes.BOOLEAN)
        @SqlNullable
        public static Boolean probeBounded(
                @OperatorDependency(operator = READ_VALUE, argumentTypes = "T", convention = @Convention(arguments = BLOCK_POSITION_NOT_NULL, result = FAIL_ON_NULL)) MethodHandle readValue,
                @SqlType("array(T)") Block array,
                @SqlType("varchar(10)") Slice bound,
                @SqlType("function(T, boolean)") ObjectToBooleanFunction function)
                throws Throwable
        {
            return ArrayAnyMatchFunction.anyMatch(readValue, array, function);
        }

        // accepts the lambda and array of the generic overload, but not its varchar(10)
        @ScalarFunction("probe_bounded")
        @SqlType(StandardTypes.BOOLEAN)
        @SqlNullable
        public static Boolean probeBounded(
                @SqlType("array(varchar)") Block array,
                @SqlType("varchar(1)") Slice bound,
                @SqlType("function(varchar, boolean)") ObjectToBooleanFunction function)
        {
            return false;
        }

        @ScalarFunction("probe_any")
        @TypeParameter("T")
        @SqlType(StandardTypes.BOOLEAN)
        @SqlNullable
        public static Boolean probeAny(
                @OperatorDependency(operator = READ_VALUE, argumentTypes = "T", convention = @Convention(arguments = BLOCK_POSITION_NOT_NULL, result = FAIL_ON_NULL)) MethodHandle readValue,
                @SqlType("array(T)") Block array,
                @SqlType("function(T, boolean)") ObjectToBooleanFunction function)
                throws Throwable
        {
            return ArrayAnyMatchFunction.anyMatch(readValue, array, function);
        }

        // accepts the lambda of the array overload, but not its array
        @ScalarFunction("probe_any")
        @SqlType(StandardTypes.BOOLEAN)
        @SqlNullable
        public static Boolean probeAny(@SqlType(StandardTypes.BIGINT) long value, @SqlType("function(bigint, boolean)") LongToBooleanFunction function)
        {
            return function.apply(value);
        }
    }
}
