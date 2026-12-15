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
import io.airlift.slice.Slice;
import io.trino.Session;
import io.trino.execution.StoredPreparedStatement;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.operator.scalar.ArrayAnyMatchFunction;
import io.trino.operator.scalar.ArrayContains;
import io.trino.operator.scalar.LongToBooleanFunction;
import io.trino.operator.scalar.ObjectToBooleanFunction;
import io.trino.spi.block.Block;
import io.trino.spi.function.CollationParameters;
import io.trino.spi.function.Convention;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.Name;
import io.trino.spi.function.OperatorDependency;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeParameter;
import io.trino.spi.type.CollationComparison;
import io.trino.spi.type.StandardTypes;
import io.trino.sql.gen.lambda.BinaryFunctionInterface;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.lang.invoke.MethodHandle;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.IntStream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SystemSessionProperties.LEGACY_VARCHAR_TO_CHAR_COERCION;
import static io.trino.spi.StandardErrorCode.COLLATION_MISMATCH;
import static io.trino.spi.StandardErrorCode.COLLATION_NOT_FOUND;
import static io.trino.spi.StandardErrorCode.EXPRESSION_NOT_AGGREGATE;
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
import static java.util.Comparator.comparing;
import static java.util.Comparator.naturalOrder;
import static java.util.Comparator.nullsFirst;
import static java.util.Comparator.nullsLast;
import static java.util.stream.Collectors.joining;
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
    public void testShowCollations()
    {
        assertThat(assertions.query("SHOW COLLATIONS"))
                .ordered()
                .skippingTypesCheck()
                .matches("VALUES ('ucs_basic', 'NO PAD'), ('ucs_basic_pad', 'PAD SPACE'), ('unicode', 'NO PAD'), ('unicode_ci', 'NO PAD'), ('unicode_ci_pad', 'PAD SPACE'), ('unicode_pad', 'PAD SPACE')");
        assertThat(assertions.query("SHOW COLLATIONS LIKE 'unicode\\_ci%' ESCAPE '\\'"))
                .skippingTypesCheck()
                .matches("VALUES ('unicode_ci', 'NO PAD'), ('unicode_ci_pad', 'PAD SPACE')");
        assertThat(assertions.query("SHOW COLLATIONS LIKE 'ucs%'"))
                .skippingTypesCheck()
                .matches("VALUES ('ucs_basic', 'NO PAD'), ('ucs_basic_pad', 'PAD SPACE')");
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
    public void testPadSpace()
    {
        // a PAD SPACE collation compares the shorter string as though padded with spaces, so it
        // disregards trailing spaces; the default collation, which is NO PAD, does not
        assertThat(assertions.query("SELECT 'abc  ' COLLATE ucs_basic_pad = 'abc'"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT 'ABC ' COLLATE unicode_ci_pad = 'abc'"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT 'abc ' = 'abc'"))
                .matches("VALUES false");
        assertThat(assertions.query("SELECT 'abc ' COLLATE unicode_ci = 'abc'"))
                .matches("VALUES false");
        assertThat(assertions.query("SELECT ' abc' COLLATE ucs_basic_pad = 'abc'"))
                .matches("VALUES false");
        // the padding orders a longer string by its characters past the end of the shorter: a tab
        // sorts below a space, and '!' above it
        assertThat(assertions.query("SELECT 'abc ' COLLATE ucs_basic_pad < 'abc!'"))
                .matches("VALUES true");
        for (String collation : new String[] {"ucs_basic", "unicode", "unicode_ci"}) {
            assertThat(assertions.query("SELECT ('abc' || chr(9)) COLLATE %s_pad < 'abc'".formatted(collation)))
                    .as(collation)
                    .matches("VALUES true");
            assertThat(assertions.query("SELECT ('abc' || chr(9)) COLLATE %s < 'abc'".formatted(collation)))
                    .as(collation)
                    .matches("VALUES false");
        }
        assertThat(assertions.query("SELECT 'abc ' < 'abc!'"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT 'abc  ' COLLATE ucs_basic_pad > 'abc '"))
                .matches("VALUES false");

        // the pad characteristic is part of the collation, which COLLATE names; it is not written
        // after the name
        for (String padAttribute : new String[] {"PAD SPACE", "NO PAD"}) {
            assertThat(assertions.query("SELECT 'a' COLLATE unicode " + padAttribute))
                    .failure().hasMessageContaining("mismatched input");
            assertThat(assertions.query("SELECT CAST(x AS varchar) FROM (VALUES CAST('a' AS varchar(1)) COLLATE unicode " + padAttribute + ") t(x)"))
                    .failure().hasMessageContaining("mismatched input");
        }
        assertThat(assertions.expression("a COLLATE unicode_pad")
                .binding("a", "'x'"))
                .hasType(createVarcharType(1, collationRegistry().getCollation("unicode_pad")));
        assertThat(assertions.query("SELECT COLLATION FOR ('a' COLLATE unicode_pad)"))
                .matches("VALUES varchar 'unicode_pad'");
        assertThat(assertions.query("SELECT COLLATION FOR ('a' COLLATE unicode)"))
                .matches("VALUES varchar 'unicode'");
        assertThat(assertions.query("SELECT COLLATION FOR ('a' COLLATE ucs_basic_pad)"))
                .matches("VALUES varchar 'ucs_basic_pad'");
        assertThat(assertions.query("SELECT CAST('a' AS varchar(3)) COLLATE ucs_basic_pad"))
                .matches("VALUES CAST('a' AS varchar(3)) COLLATE ucs_basic_pad");
        // a cast target cannot name a PAD SPACE collation either
        assertThat(assertions.query("SELECT CAST('a' AS varchar COLLATE ucs_basic_pad)"))
                .failure().hasMessageContaining("COLLATE is not allowed in a CAST target type");

        // collations that differ only in their pad characteristic are distinct, and conflict
        assertThat(assertions.query("SELECT 'a' COLLATE unicode_pad = 'a' COLLATE unicode"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        String columns = " FROM (VALUES ('a ' COLLATE unicode_pad, 'a' COLLATE unicode)) t(padded, unpadded)";
        assertThat(assertions.query("SELECT padded = unpadded" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // an explicit collation resolves the conflict
        assertThat(assertions.query("SELECT padded = unpadded COLLATE unicode_pad" + columns))
                .matches("VALUES true");

        // LIKE matches code points, so a PAD SPACE collation is not supported
        assertThat(assertions.query("SELECT 'a ' COLLATE ucs_basic_pad LIKE 'a'"))
                .failure().hasMessageContaining("LIKE does not support collation ucs_basic_pad");
    }

    @Test
    public void testPadSpaceGroupingAndJoins()
    {
        // grouping, distinct, joins, and set operations treat strings that differ in trailing
        // spaces as equal
        String values = "(VALUES 'a', 'a ', 'a  ', 'A', ' a', 'b', 'b ', '') v(x)";
        for (String collation : new String[] {"ucs_basic_pad", "unicode_ci_pad", "unicode_pad"}) {
            String keyed = "(SELECT x COLLATE %s k, x FROM %s)".formatted(collation, values);
            // only unicode_ci also disregards case
            boolean caseInsensitive = collation.startsWith("unicode_ci");
            long expectedGroups = caseInsensitive ? 4 : 5;
            assertThat(assertions.execute("SELECT count(*) FROM (SELECT k FROM %s t GROUP BY k)".formatted(keyed)).getOnlyValue())
                    .as(collation)
                    .isEqualTo(expectedGroups);
            assertThat(assertions.execute("SELECT count(DISTINCT k) FROM %s t".formatted(keyed)).getOnlyValue())
                    .as(collation)
                    .isEqualTo(expectedGroups);
            assertThat(assertions.execute("SELECT count(*) FROM (SELECT k FROM %1$s a INTERSECT SELECT k FROM %1$s b)".formatted(keyed)).getOnlyValue())
                    .as(collation)
                    .isEqualTo(expectedGroups);
            assertThat(assertions.execute("SELECT count(*) FROM %1$s a JOIN %1$s b ON a.k = b.k WHERE a.x = 'a'".formatted(keyed)).getOnlyValue())
                    .as(collation)
                    .isEqualTo(caseInsensitive ? 4L : 3L);
            assertThat(assertions.execute("SELECT count(*) FROM %s t WHERE k = 'a'".formatted(keyed)).getOnlyValue())
                    .as(collation)
                    .isEqualTo(caseInsensitive ? 4L : 3L);
            assertThat(assertions.execute("SELECT count(*) FROM %s t WHERE k IN ('a', 'b')".formatted(keyed)).getOnlyValue())
                    .as(collation)
                    .isEqualTo(caseInsensitive ? 6L : 5L);
        }
        // the empty string equals a string of spaces
        assertThat(assertions.query("SELECT '' COLLATE ucs_basic_pad = '   '"))
                .matches("VALUES true");
    }

    @Test
    public void testPadSpaceOrdering()
    {
        // sorting, top-n, and window partitions order strings as though the shorter were padded
        // with spaces: a tab sorts below the padding and '!' above it
        String values = "(VALUES (1, 'b'), (2, 'a  '), (3, 'a!'), (4, 'a'), (5, 'a '), (6, NULL), (7, ''), (8, ' '), (9, 'a' || chr(9)), (10, 'a ' || chr(9))) v(id, x)";
        for (String collation : new String[] {"ucs_basic_pad", "unicode_ci_pad", "unicode_pad"}) {
            String keyed = "(SELECT id, x COLLATE %s k FROM %s)".formatted(collation, values);
            assertThat(assertions.query("SELECT id FROM %s t ORDER BY k, id".formatted(keyed)))
                    .as(collation)
                    .ordered()
                    .matches("VALUES 7, 8, 9, 10, 2, 4, 5, 3, 1, 6");
            assertThat(assertions.query("SELECT id FROM %s t ORDER BY k DESC, id LIMIT 4".formatted(keyed)))
                    .as(collation)
                    .ordered()
                    .matches("VALUES 1, 3, 2, 4");
            assertThat(assertions.query("SELECT id, rank() OVER (ORDER BY k) FROM %s t ORDER BY id".formatted(keyed)))
                    .as(collation)
                    .ordered()
                    .matches("VALUES (1, bigint '9'), (2, 5), (3, 8), (4, 5), (5, 5), (6, 10), (7, 1), (8, 1), (9, 3), (10, 4)");
            assertThat(assertions.query("SELECT id, row_number() OVER (PARTITION BY k ORDER BY id) FROM %s t ORDER BY id".formatted(keyed)))
                    .as(collation)
                    .ordered()
                    .matches("VALUES (1, bigint '1'), (2, 1), (3, 1), (4, 2), (5, 3), (6, 1), (7, 1), (8, 2), (9, 1), (10, 1)");
            assertThat(assertions.query(
                    "SELECT id FROM (VALUES (1, 'b'), (2, 'a  '), (3, 'a!'), (4, 'a'), (5, 'a '), (6, 'a' || chr(9)), (7, 'a ' || chr(9))) v(id, x) ORDER BY x COLLATE %s, id".formatted(collation)))
                    .as(collation)
                    .ordered()
                    .matches("VALUES 6, 7, 2, 4, 5, 3, 1");
        }
        assertThat(assertions.query("SELECT id FROM (VALUES (1, 'b'), (2, 'a  '), (3, 'a!'), (4, 'a'), (5, 'a ')) v(id, x) ORDER BY x, id"))
                .ordered()
                .matches("VALUES 4, 5, 2, 3, 1");
        assertThat(assertions.query("SELECT max(x COLLATE ucs_basic_pad) = 'a' FROM (VALUES 'a', 'a ') v(x)"))
                .matches("VALUES true");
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
        // so does joining strings of one collation with a separator of another
        String joined = " FROM (VALUES (CAST(',' AS varchar), 'a' COLLATE unicode_ci)) t(p, ci)";
        assertThat(assertions.query("SELECT array_join(ARRAY[ci], p) = 'A'" + joined))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT array_join(ARRAY[ci], p), typeof(array_join(ARRAY[ci], p))" + joined))
                .matches("VALUES (varchar 'a', varchar 'varchar')");
        // the projected value has that type too, so DISTINCT compares it under it
        String words = " FROM (VALUES ('ab', ',' COLLATE unicode_ci), ('AB', ',' COLLATE unicode_ci), ('Ab', ',' COLLATE unicode_ci)) t(p, ci)";
        assertThat(assertions.query("SELECT count(DISTINCT array_join(ARRAY[p COLLATE unicode], ci)), (SELECT count(*) FROM (SELECT DISTINCT array_join(ARRAY[p COLLATE unicode], ci)" + words + "))" + words))
                .matches("VALUES (BIGINT '3', BIGINT '3')");
        // a null with no type has no collation, so the other arguments decide it wherever it is
        String collated = " FROM (VALUES 'a' COLLATE unicode_ci) t(ci)";
        assertThat(assertions.query("SELECT concat(NULL, ci, 'x'), concat(ci, NULL, 'x'), typeof(concat(NULL, ci, 'x')), typeof(concat_ws(NULL, ci, 'x')), typeof(concat(NULL, NULL, 'x'))" + collated))
                .matches("VALUES (CAST(NULL AS varchar) COLLATE unicode_ci, CAST(NULL AS varchar) COLLATE unicode_ci, varchar 'varchar COLLATE \"unicode_ci\"', varchar 'varchar COLLATE \"unicode_ci\"', varchar 'varchar')");
        assertThat(assertions.query("SELECT array_join(ARRAY[ci], ',') = 'A', array_join(ARRAY[1, 2], p COLLATE unicode_ci)" + joined))
                .matches("VALUES (true, CAST('1,2' AS varchar) COLLATE unicode_ci)");
        // a string passed to a JSON path becomes a JSON string, which SQL/JSON compares by code point
        assertThat(assertions.query("SELECT JSON_EXISTS('{\"a\":\"A\"}', 'lax $?(@.a == $p)' PASSING 'a' COLLATE unicode_ci AS \"p\"), JSON_EXISTS('{\"a\":\"a\"}', 'lax $?(@.a == $p)' PASSING 'a' COLLATE unicode_ci AS \"p\")"))
                .matches("VALUES (false, true)");
        // concatenating arrays keeps their elements' collation, which a probe is compared under
        assertThat(assertions.query("SELECT contains(ARRAY['a' COLLATE unicode_ci] || ARRAY['b'], 'A'), COLLATION FOR (element_at(ARRAY['a' COLLATE unicode_ci] || ARRAY['b'], 2))"))
                .matches("VALUES (true, varchar 'unicode_ci')");
        // concat does not compare the elements, so elements of different implicit collations combine
        // into none, as in an array constructor or ||, and fail only where they are compared
        String implicitPair = " FROM (VALUES ('a' COLLATE unicode, 'b' COLLATE unicode_ci)) t(u, ci)";
        assertThat(assertions.query("SELECT CAST(ARRAY[u] || ARRAY[ci] AS array(varchar))" + implicitPair))
                .matches("VALUES ARRAY[varchar 'a', varchar 'b']");
        assertThat(assertions.query("SELECT cardinality(ARRAY[u] || ARRAY[ci])" + implicitPair))
                .matches("VALUES BIGINT '2'");
        assertThat(assertions.query("SELECT ARRAY[u] || ARRAY[ci] = ARRAY[u, ci]" + implicitPair))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT contains(ARRAY[u] || ARRAY[ci], 'a')" + implicitPair))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT COLLATION FOR (element_at(ARRAY[u] || ARRAY[ci], 1))" + implicitPair))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // explicit collations that differ still conflict
        assertThat(assertions.query("SELECT ARRAY['a' COLLATE unicode] || ARRAY['b' COLLATE unicode_ci]"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // strings nested in an array are joined in their collation
        assertThat(assertions.query("SELECT CAST(concat_ws(',', ARRAY['a' COLLATE unicode_ci, 'b']) AS varchar)"))
                .matches("VALUES varchar 'a,b'");
        assertThat(assertions.query("SELECT CAST(array_join(ARRAY['a' COLLATE unicode_ci, 'b'], '-') AS varchar)"))
                .matches("VALUES varchar 'a-b'");
    }

    @Test
    public void testCollatedStringsAndChar()
    {
        // a char takes no collation but the default, so comparing it with a collated string would compare code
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
                "SELECT CASE 'a' COLLATE unicode_ci WHEN CAST('A' AS char(1)) THEN 1 ELSE 0 END",
        }) {
            assertThat(assertions.query(query)).as(query)
                    .failure().hasErrorCode(COLLATION_MISMATCH);
        }
        // also where the legacy coercion turns the char into a varchar before the comparison
        Session legacy = assertions.sessionBuilder()
                .setSystemProperty(LEGACY_VARCHAR_TO_CHAR_COERCION, "true")
                .build();
        String operands = " FROM (VALUES ('Alice' COLLATE unicode_ci, CAST('ALICE' AS char(5)))) t(ci, c)";
        for (String query : new String[] {
                "SELECT ci = c" + operands,
                "SELECT CASE ci WHEN c THEN 1 ELSE 0 END" + operands,
                "SELECT ci BETWEEN c AND c" + operands,
        }) {
            assertThat(assertions.query(legacy, query)).as(query)
                    .failure().hasErrorCode(COLLATION_MISMATCH);
        }
        // a function that combines a char with collated strings names the char
        assertThat(assertions.query("SELECT ('Alice' COLLATE unicode_ci) || CAST('ab' AS char(2))"))
                .failure().hasErrorCode(COLLATION_MISMATCH)
                .hasMessageContaining("Function concat cannot combine a char(2) argument, which cannot take another collation, with strings of collation unicode_ci; cast the char to varchar");
        assertThat(assertions.query("SELECT ('Alice' COLLATE unicode_ci) || CAST(CAST('ab' AS char(2)) AS varchar)"))
                .matches("VALUES CAST('Aliceab' AS varchar) COLLATE unicode_ci");
        // a char cast to varchar compares under the collation
        assertThat(assertions.query("SELECT 'a' COLLATE unicode_ci = CAST(CAST('A' AS char(1)) AS varchar)"))
                .matches("VALUES true");
        // a char and an uncollated string compare as before
        assertThat(assertions.query("SELECT CAST('a' AS varchar) = CAST('a' AS char(1))"))
                .matches("VALUES true");
        // a char has the default collation with implicit derivation (ISO/IEC 9075-2 4.3.2), as a
        // plain varchar column does, so a string derived from it keeps that derivation: adding a
        // literal does not let it yield to another collation
        String columns = " FROM (VALUES (CAST('Alice' AS char(5)), 'alice' COLLATE unicode_ci, 'b' COLLATE unicode)) t(ch, ci, u)";
        assertThat(assertions.query("SELECT (ch || 'x') = ci" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH)
                .hasMessageContaining("[ucs_basic, unicode_ci]");
        assertThat(assertions.query("SELECT (ch || 'x') = 'ALICEX', (ch || 'x') = 'ALICEX' COLLATE unicode_ci, COLLATION FOR (ch || 'x')" + columns))
                .matches("VALUES (false, true, varchar 'ucs_basic')");
        // with another implicit collation, the combination has none, as for a varchar column
        assertThat(assertions.query("SELECT (CAST(ch AS varchar) || u) = 'x'" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // a char cannot take another collation, so it does not combine with a collated string
        // into one value, which would lose the string's collation
        for (String query : new String[] {
                "SELECT CASE WHEN true THEN ch ELSE ci END",
                "SELECT coalesce(ch, ci)",
                "SELECT ARRAY[ch, ci]",
        }) {
            assertThat(assertions.query(query + columns)).as(query)
                    .failure().hasErrorCode(COLLATION_MISMATCH)
                    .hasMessageContaining("cannot be combined with a char");
        }
    }

    @Test
    public void testSetOperations()
    {
        // a literal column takes the collation of the corresponding column
        assertThat(assertions.query("SELECT COLLATION FOR (x) FROM (SELECT 'a' COLLATE unicode UNION ALL SELECT 'b') t(x)"))
                .matches("VALUES varchar 'unicode', varchar 'unicode'");
        assertThat(assertions.query("SELECT COLLATION FOR (x) FROM (SELECT 'b' UNION ALL SELECT 'a' COLLATE unicode_ci) t(x)"))
                .matches("VALUES varchar 'unicode_ci', varchar 'unicode_ci'");
        // and the column is compared under it
        assertThat(assertions.query("SELECT count(*) FROM (SELECT 'Alice' COLLATE unicode_ci UNION SELECT 'ALICE') t(x)"))
                .matches("VALUES BIGINT '1'");
        assertThat(assertions.query("SELECT count(*), COLLATION FOR (arbitrary(x)) FROM (SELECT 'Alice' COLLATE unicode_ci INTERSECT SELECT 'ALICE') t(x)"))
                .matches("VALUES (BIGINT '1', varchar 'unicode_ci')");
        // * stands for references to the columns, so a literal column of a subquery is implicit
        assertThat(assertions.query("SELECT COLLATION FOR (x) FROM (SELECT * FROM (SELECT 'b') s(y) UNION ALL SELECT u FROM (VALUES 'a' COLLATE unicode) w(u)) t(x)"))
                .failure().hasErrorCode(COLLATION_MISMATCH);

        // a select output keeps an explicit collation (ISO/IEC 9075-2 7.16 SR 16), so different
        // explicit collations conflict when the inputs combine (7.17, 9.5)
        assertThat(assertions.query("SELECT 'a' COLLATE unicode UNION ALL SELECT 'b' COLLATE unicode_ci"))
                .failure().hasErrorCode(COLLATION_MISMATCH).hasMessageContaining("Explicit collations");
        assertThat(assertions.query("SELECT x FROM (VALUES 'a' COLLATE unicode, 'b' COLLATE unicode_ci) t(x)"))
                .failure().hasErrorCode(COLLATION_MISMATCH).hasMessageContaining("Explicit collations");
        // an explicit collation wins over an implicit one when they combine
        assertThat(assertions.query("SELECT COLLATION FOR (x) FROM (SELECT 'a' COLLATE unicode UNION ALL SELECT ci FROM (VALUES 'b' COLLATE unicode_ci) v(ci)) t(x)"))
                .matches("VALUES varchar 'unicode', varchar 'unicode'");
        // a reference to the combined column is implicit, so a COLLATE outside still decides
        assertThat(assertions.query("SELECT x = 'A' COLLATE unicode_ci FROM (SELECT 'a' COLLATE unicode UNION ALL SELECT 'b' COLLATE unicode) t(x)"))
                .matches("VALUES true, false");

        // columns of different implicit collations combine without a collation, valid until compared
        String mixed = "(SELECT u FROM (VALUES 'a' COLLATE unicode) v(u) UNION ALL SELECT ci FROM (VALUES 'b' COLLATE unicode_ci) w(ci)) t(x)";
        assertThat(assertions.query("SELECT CAST(x AS varchar) FROM " + mixed))
                .matches("VALUES varchar 'a', varchar 'b'");
        assertThat(assertions.query("SELECT x FROM %s WHERE x = 'a'".formatted(mixed)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT x FROM %s ORDER BY x".formatted(mixed)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT x COLLATE unicode FROM %s ORDER BY 1".formatted(mixed)))
                .ordered()
                .matches("VALUES 'a' COLLATE unicode, 'b' COLLATE unicode");
        // operations that compare rows need a collation
        for (String operation : new String[] {"UNION", "UNION DISTINCT", "INTERSECT", "EXCEPT"}) {
            assertThat(assertions.query("SELECT 'a' COLLATE unicode %s SELECT 'b' COLLATE unicode_ci".formatted(operation)))
                    .failure().hasErrorCode(COLLATION_MISMATCH);
        }
    }

    @Test
    public void testRelationsKeepDerivations()
    {
        // a literal yields only where it is written: a reference to a literal column of a WITH
        // query, a subquery, or a join is implicit with its type's collation, as a reference to a
        // stored column or a view's column is
        assertThat(assertions.query("WITH c(y) AS (SELECT 'b') SELECT COLLATION FOR (x) FROM (SELECT y FROM c UNION ALL SELECT u FROM (VALUES 'a' COLLATE unicode) w(u)) t(x)"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT COLLATION FOR (x) FROM (SELECT l.y FROM (SELECT 'b') l(y) CROSS JOIN (SELECT 1) r(z) UNION ALL SELECT u FROM (VALUES 'a' COLLATE unicode) w(u)) t(x)"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("WITH names AS (SELECT 'Alice' AS name) SELECT x = names.name FROM (VALUES 'alice' COLLATE unicode_ci) t(x), names"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // the referenced column has the default collation
        assertThat(assertions.query("WITH c(y) AS (SELECT 'b') SELECT COLLATION FOR (y) FROM c"))
                .matches("VALUES varchar 'ucs_basic'");
        // the literal forms of comparing a collated column with a default-collation string: only a
        // literal written in the comparison yields
        String relation = "(VALUES (true, 'alice' COLLATE unicode_ci, CAST('ALICE' AS varchar))) t(flag, ci_name, plain_name)";
        assertThat(assertions.query("SELECT ci_name = 'Alice' FROM " + relation))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT COLLATION FOR (CASE WHEN flag THEN ci_name ELSE 'Alice' END) FROM " + relation))
                .matches("VALUES varchar 'unicode_ci'");
        assertThat(assertions.query("SELECT ci_name = CAST('Alice' AS varchar) FROM " + relation))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT ci_name = plain_name FROM " + relation))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT ci_name = (SELECT 'Alice') FROM " + relation))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("WITH names AS (SELECT 'Alice' AS name) SELECT ci_name = names.name COLLATE unicode_ci FROM %s, names".formatted(relation)))
                .matches("VALUES true");
        // a parameter yields like a literal, whatever its spelling
        assertThat(assertions.query("EXECUTE IMMEDIATE 'SELECT x = ? FROM (VALUES ''alice'' COLLATE unicode_ci) t(x)' USING 'Alice'"))
                .matches("VALUES true");
        assertThat(assertions.query("EXECUTE IMMEDIATE 'SELECT x = ? FROM (VALUES ''alice'' COLLATE unicode_ci) t(x)' USING CAST('Alice' AS varchar)"))
                .matches("VALUES true");
        // a column of derivation none keeps it, through any number of references
        assertThat(assertions.query("SELECT x FROM (SELECT x FROM %s) u(x) ORDER BY x".formatted(NONE_COLUMN)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // and an ordinal that refers to it is reported as written
        assertThat(assertions.query("SELECT ci || p AS k FROM (VALUES ('A' COLLATE unicode_ci, CAST('a' AS varchar))) t(ci, p) ORDER BY 1"))
                .failure().hasErrorCode(COLLATION_MISMATCH)
                .hasMessageContaining("Collations conflict in ORDER BY 1")
                .hasLocation(1, 100);
        // a collated column keeps its collation through them
        assertThat(assertions.query("WITH c(y) AS (SELECT 'b' COLLATE unicode) SELECT COLLATION FOR (y), y = 'B' FROM c"))
                .matches("VALUES (varchar 'unicode', false)");
        assertThat(assertions.query("WITH c(y) AS (SELECT 'b' COLLATE unicode_ci) SELECT count(*) FROM c JOIN (VALUES 'B' COLLATE unicode_ci) v(z) ON c.y = v.z"))
                .matches("VALUES BIGINT '1'");
    }

    @Test
    public void testGroupingOperationsOverRelationColumns()
    {
        // UNIQUE and MATCH_RECOGNIZE group or order a relation's columns, so each needs a collation
        String none = "(SELECT CASE WHEN id = 1 THEN u ELSE ci END x, id FROM (VALUES (1, 'a' COLLATE unicode, 'A' COLLATE unicode_ci), (2, 'a' COLLATE unicode, 'A' COLLATE unicode_ci)) t(id, u, ci))";
        assertThat(assertions.query("SELECT UNIQUE (SELECT x FROM %s)".formatted(none)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT UNIQUE (SELECT x COLLATE unicode_ci FROM %s)".formatted(none)))
                .matches("VALUES false");
        String pattern = "MEASURES count(*) AS c ONE ROW PER MATCH PATTERN (A+) DEFINE A AS true";
        assertThat(assertions.query("SELECT * FROM %s MATCH_RECOGNIZE (PARTITION BY x ORDER BY id %s)".formatted(none, pattern)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT * FROM %s MATCH_RECOGNIZE (ORDER BY x %s)".formatted(none, pattern)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        String collated = "(SELECT x COLLATE unicode_ci x, id FROM (VALUES ('a', 1), ('A', 2)) t(x, id))";
        assertThat(assertions.query("SELECT count(*) FROM %s MATCH_RECOGNIZE (PARTITION BY x ORDER BY id %s)".formatted(collated, pattern)))
                .matches("VALUES BIGINT '1'");
    }

    @Test
    public void testJoinsAndSubqueries()
    {
        // join criteria compare columns of the joined relations under the determined collation;
        // a literal column of the other relation is implicit
        assertThat(assertions.query("SELECT count(*) FROM (SELECT 'a' COLLATE unicode_ci x) l JOIN (SELECT 'A' y) r ON l.x = r.y"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT count(*) FROM (SELECT 'a' COLLATE unicode_ci x) l JOIN (SELECT 'A' COLLATE unicode_ci y) r ON l.x = r.y"))
                .matches("VALUES BIGINT '1'");
        assertThat(assertions.query("SELECT count(*) FROM (SELECT 'a' COLLATE unicode x) l JOIN (SELECT 'a' COLLATE unicode_ci y) r ON l.x = r.y"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT 'ALICE' COLLATE unicode_ci IN (SELECT 'alice' COLLATE unicode_ci)"))
                .matches("VALUES true");
        // a subquery's rows are compared with the value under the determined collation
        assertThat(assertions.query("SELECT 'ALICE' COLLATE unicode_ci IN (SELECT 'alice')"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT 'ALICE' IN (SELECT 'alice' COLLATE unicode_ci)"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT 'ALICE' IN (SELECT 'alice')"))
                .matches("VALUES false");
        // a reference to a literal column of a relation is implicit, so it does not yield
        assertThat(assertions.query("SELECT ci IN (SELECT x FROM (VALUES 'alice', 'bob') t(x)) FROM (VALUES 'ALICE' COLLATE unicode_ci) c(ci)"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT ci IN (SELECT x COLLATE unicode_ci FROM (VALUES 'alice', 'bob') t(x)) FROM (VALUES 'ALICE' COLLATE unicode_ci) c(ci)"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT count(*) FROM (VALUES 'Alice', 'ALICE', 'carol') v(x) WHERE x COLLATE unicode_ci IN (SELECT 'alice')"))
                .matches("VALUES BIGINT '2'");
        assertThat(assertions.query("SELECT count(*) FROM (VALUES 'Alice', 'ALICE', 'carol') v(x) WHERE x COLLATE unicode_ci NOT IN (SELECT 'alice')"))
                .matches("VALUES BIGINT '1'");
        // quantified comparisons and rows of several columns
        assertThat(assertions.query("SELECT 'ALICE' COLLATE unicode_ci = ANY (SELECT 'alice')"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT 'b' COLLATE unicode_ci > ALL (SELECT x FROM (VALUES 'A', 'a') t(x))"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT ROW(1, 'ALICE' COLLATE unicode_ci) IN (SELECT 1, 'alice')"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT ROW(1, 'ALICE' COLLATE unicode_ci) MATCH (VALUES (1, 'alice'))"))
                .matches("VALUES true");
        // collations that cannot be determined
        assertThat(assertions.query("SELECT u IN (SELECT ci FROM (VALUES 'a' COLLATE unicode_ci) s(ci)) FROM (VALUES 'a' COLLATE unicode) c(u)"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // a subquery column keeps its explicit collation (7.19 SR 7, 8.9 SR 1), so two explicit
        // collations conflict, and an explicit one decides against an implicit one
        assertThat(assertions.query("SELECT 'A' COLLATE unicode_ci IN (SELECT 'a' COLLATE unicode)"))
                .failure().hasErrorCode(COLLATION_MISMATCH).hasMessageContaining("Explicit collations");
        assertThat(assertions.query("SELECT 'A' COLLATE unicode_ci = ANY (SELECT 'a' COLLATE unicode)"))
                .failure().hasErrorCode(COLLATION_MISMATCH).hasMessageContaining("Explicit collations");
        assertThat(assertions.query("SELECT u IN (SELECT 'A' COLLATE unicode_ci) FROM (VALUES 'a' COLLATE unicode) t(u)"))
                .matches("VALUES true");
        // USING compares the key columns under the determined collation
        assertThat(assertions.query("SELECT k FROM (SELECT 'A' COLLATE unicode_ci k) l JOIN (SELECT 'a' COLLATE unicode_ci k) r USING (k)"))
                .matches("VALUES 'A' COLLATE unicode_ci");
        assertThat(assertions.query("SELECT COLLATION FOR (k) FROM (SELECT 'A' COLLATE unicode_ci k) l JOIN (SELECT 'a' COLLATE unicode_ci k) r USING (k)"))
                .matches("VALUES varchar 'unicode_ci'");
        // the key columns are references, so a literal column is implicit, as with ON
        assertThat(assertions.query("SELECT k FROM (SELECT 'A' COLLATE unicode_ci k) l JOIN (SELECT 'a' k) r USING (k)"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // the output column is COALESCE(l.k, r.k): with a key of derivation none it has derivation
        // none, while the keys are compared under the other key's collation
        String noneKey = "(SELECT CASE WHEN id = 1 THEN u ELSE ci END k FROM (VALUES (1, 'a' COLLATE unicode, 'A' COLLATE unicode_ci)) t(id, u, ci)) l";
        assertThat(assertions.query("SELECT count(*) FROM %s JOIN (SELECT 'A' COLLATE unicode k) r USING (k)".formatted(noneKey)))
                .matches("VALUES BIGINT '0'");
        assertThat(assertions.query("SELECT COLLATION FOR (k) FROM %s JOIN (SELECT 'a' COLLATE unicode k) r USING (k)".formatted(noneKey)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT k FROM %s JOIN (SELECT 'a' COLLATE unicode k) r USING (k) ORDER BY k".formatted(noneKey)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT * FROM (SELECT 'a' COLLATE unicode k) l JOIN (SELECT 'a' COLLATE unicode_ci k) r USING (k)"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // a scalar subquery has its column's declared type (7.19 SR 5): a literal column is
        // implicit, and an explicit one stays explicit
        assertThat(assertions.query("SELECT ('A' COLLATE unicode_ci) = (SELECT 'a' COLLATE unicode)"))
                .failure().hasErrorCode(COLLATION_MISMATCH).hasMessageContaining("Explicit collations");
        assertThat(assertions.query("SELECT ci = (SELECT 'x' COLLATE unicode) FROM (VALUES 'X' COLLATE unicode_ci) t(ci)"))
                .matches("VALUES false");
        String ciColumn = " FROM (VALUES 'X' COLLATE unicode_ci) t(ci)";
        assertThat(assertions.query("SELECT ci = (SELECT 'x')" + ciColumn))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT (SELECT 'X') = ci" + ciColumn))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT ci = (SELECT 'x' COLLATE unicode_ci)" + ciColumn))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT (SELECT x FROM %s) = 'A'".formatted(NONE_COLUMN)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
    }

    @Test
    public void testValuesKeepRowFieldDerivations()
    {
        // a row-valued VALUES row contributes its fields' derivations, as a row constructor does (7.3 SR 3)
        String columns = "(VALUES ('a' COLLATE unicode, 'A' COLLATE unicode_ci)) t(u, ci)";
        assertThat(assertions.query("SELECT v.x = 'a' FROM %s CROSS JOIN LATERAL (VALUES CASE WHEN true THEN ROW(u, 1) ELSE ROW(ci, 1) END) v(x, n)".formatted(columns)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT v.x = 'a' FROM %s CROSS JOIN LATERAL (VALUES (CASE WHEN true THEN u ELSE ci END, 1)) v(x, n)".formatted(columns)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // a row-valued expression of one field is a row too
        assertThat(assertions.query("SELECT v.x = 'a' FROM %s CROSS JOIN LATERAL (VALUES CASE WHEN true THEN ROW(u) ELSE ROW(ci) END) v(x)".formatted(columns)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT v.x = 'a' FROM %s CROSS JOIN LATERAL (VALUES ROW(CASE WHEN true THEN u ELSE ci END)) v(x)".formatted(columns)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT v.x = 'A' FROM %s CROSS JOIN LATERAL (VALUES CASE WHEN true THEN ROW(ci) ELSE ROW(ci) END) v(x)".formatted(columns)))
                .matches("VALUES true");
    }

    @Test
    public void testPivotValueGroupsCompareSeparately()
    {
        // each value group compares the pivot column under its own collation
        assertThat(assertions.query("SELECT * FROM (VALUES ('a', 1), ('A', 2), ('b', 3)) t(p, v) PIVOT (sum(v) FOR p IN ('A' COLLATE unicode_ci AS a, 'b' AS b))"))
                .matches("VALUES (BIGINT '3', BIGINT '3')");
        assertThat(assertions.query("SELECT * FROM (VALUES ('a', 1), ('b', 2)) t(p, v) PIVOT (count(*) FOR p IN ('a' COLLATE unicode_ci AS a, 'b' AS b))"))
                .matches("VALUES (BIGINT '1', BIGINT '1')");
    }

    @Test
    public void testPivot()
    {
        // a pivot value is compared with the pivot column under the determined collation
        String input = "(SELECT k COLLATE unicode_ci k, v FROM (VALUES ('A', 1), ('a', 2), ('b', 3)) t(k, v))";
        assertThat(assertions.query("SELECT * FROM %s PIVOT (sum(v) FOR k IN ('a' AS a, 'B' AS b))".formatted(input)))
                .matches("VALUES (BIGINT '3', BIGINT '3')");
        assertThat(assertions.query("SELECT * FROM (SELECT x k, 1 v FROM %s) PIVOT (sum(v) FOR k IN ('a' AS a))".formatted(NONE_COLUMN)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // a string aggregate in a pivot keeps its argument's collation
        assertThat(assertions.query("SELECT x = 'A' FROM (SELECT k COLLATE unicode_ci k, v FROM (VALUES ('a', 'x')) t(k, v)) PIVOT (listagg(k, ',') WITHIN GROUP (ORDER BY k) FOR v IN ('x' AS x))"))
                .matches("VALUES true");
        // a pivot column keeps its expression's derivations, so one without a collation still
        // needs COLLATE
        String columns = "(VALUES ('a' COLLATE unicode, 'b' COLLATE unicode_ci, 'x')) t(u, c, v)";
        assertThat(assertions.query("SELECT COLLATION FOR (k) FROM %s PIVOT (coalesce(max(u), max(c)) FOR v IN ('x' AS k))".formatted(columns)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT k FROM %s PIVOT (coalesce(max(u), max(c)) FOR v IN ('x' AS k)) ORDER BY k".formatted(columns)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT COLLATION FOR (k) FROM %s PIVOT (max(c) FOR v IN ('x' AS k))".formatted(columns)))
                .matches("VALUES varchar 'unicode_ci'");
    }

    @Test
    public void testPatternRecognitionMeasures()
    {
        // a measure keeps its expression's derivations
        String input = "(VALUES (1, 'a' COLLATE unicode, 'b' COLLATE unicode_ci)) t(id, u, c)";
        assertThat(assertions.query("SELECT COLLATION FOR (k) FROM %s MATCH_RECOGNIZE (ORDER BY id MEASURES coalesce(max(u), max(c)) AS k PATTERN (A) DEFINE A AS true)".formatted(input)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT k FROM %s MATCH_RECOGNIZE (ORDER BY id MEASURES coalesce(max(u), max(c)) AS k PATTERN (A) DEFINE A AS true) ORDER BY k".formatted(input)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT COLLATION FOR (k) FROM %s MATCH_RECOGNIZE (ORDER BY id MEASURES max(c) AS k PATTERN (A) DEFINE A AS true)".formatted(input)))
                .matches("VALUES varchar 'unicode_ci'");
    }

    @Test
    public void testUnnest()
    {
        // an unnested element, field, key, or value has its collation
        String none = "(SELECT ARRAY[CASE WHEN rand() >= 0 THEN u ELSE ci END] a FROM (VALUES ('a' COLLATE unicode, 'b' COLLATE unicode_ci)) t(u, ci))";
        for (String query : new String[] {
                "SELECT x FROM %s CROSS JOIN UNNEST(a) t(x) ORDER BY x".formatted(none),
                "SELECT x FROM %s CROSS JOIN UNNEST(a) t(x) GROUP BY x".formatted(none),
                "SELECT x = 'A' FROM %s CROSS JOIN UNNEST(a) t(x)".formatted(none),
        }) {
            assertThat(assertions.query(query)).as(query)
                    .failure().hasErrorCode(COLLATION_MISMATCH);
        }
        assertThat(assertions.query("SELECT x = 'A' FROM UNNEST(ARRAY['a' COLLATE unicode_ci]) t(x)"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT COLLATION FOR (k), COLLATION FOR (v) FROM UNNEST(map(ARRAY['k' COLLATE unicode_ci], ARRAY['v' COLLATE unicode])) t(k, v)"))
                .matches("VALUES (varchar 'unicode_ci', varchar 'unicode')");
        assertThat(assertions.query("SELECT f = 'A' FROM UNNEST(ARRAY[ROW('a' COLLATE unicode_ci)]) t(f)"))
                .matches("VALUES true");
    }

    @Test
    public void testCompositeColumns()
    {
        // a composite relation column keeps the derivations of its strings, and a literal string
        // in it is implicit once referenced
        String ciColumn = ", (VALUES 'A' COLLATE unicode_ci) c(ci)";
        assertThat(assertions.query("SELECT r = ROW(ci) FROM (SELECT ROW('a')) t(r)" + ciColumn))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT r = ROW(ci) FROM (SELECT ROW('a' COLLATE unicode_ci)) t(r)" + ciColumn))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT r[1] = 'A' FROM (SELECT ROW(x) FROM %s) t(r)".formatted(NONE_COLUMN)))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT ARRAY['a' COLLATE unicode] UNION SELECT ARRAY['b' COLLATE unicode_ci]"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT CAST(x AS array(varchar)) FROM (SELECT ARRAY['a' COLLATE unicode] UNION ALL SELECT ARRAY['b' COLLATE unicode_ci]) t(x)"))
                .failure().hasErrorCode(COLLATION_MISMATCH).hasMessageContaining("Explicit collations");
        assertThat(assertions.query("SELECT CAST(x AS array(varchar)) FROM (SELECT ARRAY[u] FROM (VALUES 'a' COLLATE unicode) v(u) UNION ALL SELECT ARRAY[ci] FROM (VALUES 'b' COLLATE unicode_ci) w(ci)) t(x)"))
                .matches("VALUES ARRAY[CAST('a' AS varchar)], ARRAY[CAST('b' AS varchar)]");
        // SELECT DISTINCT * compares every column
        assertThat(assertions.query("SELECT DISTINCT * FROM " + NONE_COLUMN))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT count(*) FROM (SELECT DISTINCT * FROM (SELECT 'a' COLLATE unicode_ci x UNION ALL SELECT 'A'))"))
                .matches("VALUES BIGINT '1'");
    }

    @Test
    public void testValues()
    {
        assertThat(assertions.query("SELECT COLLATION FOR (x) FROM (VALUES 'a' COLLATE unicode, 'b') t(x)"))
                .matches("VALUES varchar 'unicode', varchar 'unicode'");
        assertThat(assertions.query("SELECT COLLATION FOR (y) FROM (VALUES (1, 'a'), (2, 'b' COLLATE unicode)) t(x, y)"))
                .matches("VALUES varchar 'unicode', varchar 'unicode'");
        assertThat(assertions.query("SELECT count(*) FROM (VALUES 'Alice' COLLATE unicode_ci, 'ALICE') t(x) WHERE x = 'alice'"))
                .matches("VALUES BIGINT '2'");
        // a reference to an uncollated VALUES column of literals is implicit
        assertThat(assertions.query("SELECT COLLATION FOR (x) FROM (SELECT x FROM (VALUES 'a', 'b') v(x) UNION ALL SELECT u FROM (VALUES 'a' COLLATE unicode) w(u)) t(x)"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT x FROM (VALUES 'a' COLLATE unicode, 'b' COLLATE unicode_ci) t(x)"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // rows of different implicit collations combine without a collation
        String implicitRows = "(VALUES ('a' COLLATE unicode, 'b' COLLATE unicode_ci)) s(u, ci) CROSS JOIN LATERAL (VALUES u, ci) t(x)";
        assertThat(assertions.query("SELECT COLLATION FOR (x) FROM " + implicitRows))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT x = 'a' FROM " + implicitRows))
                .failure().hasErrorCode(COLLATION_MISMATCH);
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
    // a relation whose column x has derivation none
    private static final String NONE_COLUMN = "(SELECT %s x%s)".formatted(NONE_VALUE, COLUMNS);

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
                "SELECT approx_set(%s)".formatted(NONE_VALUE),
                "SELECT approx_distinct(%s)".formatted(NONE_VALUE),
                "SELECT checksum(%s)".formatted(NONE_VALUE),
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
                "SELECT ltrim('AaX' COLLATE unicode_ci, 'a')",
                "SELECT rtrim('XaA' COLLATE unicode_ci, 'a')",
                "SELECT \"trim\"('aXa' COLLATE unicode_ci, 'a')",
                "SELECT ltrim('AaX', 'a' COLLATE unicode_ci)",
                "SELECT url_extract_parameter('http://x/?NAME=1' COLLATE unicode_ci, 'name')",
                "SELECT cosine_similarity(MAP(ARRAY['a' COLLATE unicode_ci], ARRAY[1e0]), MAP(ARRAY['A' COLLATE unicode_ci], ARRAY[1e0]))",
                "SELECT json_array_contains('[\"A\"]', 'a' COLLATE unicode_ci)",
                "SELECT position('b' IN 'ABC' COLLATE unicode_ci)",
        }) {
            assertThat(assertions.query(query)).as(query)
                    .failure().hasErrorCode(NOT_SUPPORTED);
        }
        // a set digest hashes collated strings under their collation, so equal strings count once
        assertThat(assertions.query("SELECT cardinality(make_set_digest(x COLLATE unicode_ci)) FROM (VALUES 'a', 'A') t(x)"))
                .matches("VALUES BIGINT '1'");
        // strings of the default collation, and values of other types, are added as they are
        assertThat(assertions.query("SELECT cardinality(make_set_digest(x)) FROM (VALUES 'a', 'A') t(x)"))
                .matches("VALUES BIGINT '2'");
        assertThat(assertions.query("SELECT cardinality(make_set_digest(x)) FROM (VALUES X'61', X'41', X'61') t(x)"))
                .matches("VALUES BIGINT '2'");
        // so are values of types that are not comparable
        assertThat(assertions.query("SELECT cardinality(make_set_digest(h)) FROM (SELECT approx_set(x) AS h FROM (VALUES 1, 2) t(x))"))
                .matches("VALUES BIGINT '1'");
        assertThat(assertions.query("SELECT cardinality(make_set_digest(ch)) FROM (VALUES CAST('a' AS char(1)), CAST('A' AS char(1)), CAST('a' AS char(1))) t(ch)"))
                .matches("VALUES BIGINT '2'");
        // a cast to the default collation compares code points
        assertThat(assertions.query("SELECT strpos(CAST('ABC' COLLATE unicode_ci AS varchar), 'B')"))
                .matches("VALUES BIGINT '2'");
        // and so does an explicit default collation on another operand, which decides the
        // collation the operands are compared under; the result of TRIM keeps the source's (ISO/IEC
        // 9075-2 6.33 SR 14d), and a function's is the collation its signature declares
        String column = " FROM (SELECT 'AaX' COLLATE unicode_ci) t(x)";
        assertThat(assertions.query("SELECT position('a' COLLATE ucs_basic IN x), strpos(x, 'a' COLLATE ucs_basic)" + column))
                .matches("VALUES (BIGINT '2', BIGINT '2')");
        assertThat(assertions.query("SELECT trim(LEADING 'A' COLLATE ucs_basic FROM x), COLLATION FOR (trim(LEADING 'A' COLLATE ucs_basic FROM x)), COLLATION FOR (ltrim(x, 'A' COLLATE ucs_basic))" + column))
                .matches("VALUES (CAST('aX' AS varchar(3)) COLLATE unicode_ci, varchar 'unicode_ci', varchar 'ucs_basic')");
        // a pattern is matched by code point, so it is compared in the default collation determined for it
        assertThat(assertions.query("SELECT regexp_like(x, 'a' COLLATE ucs_basic), regexp_like(x, '^a' COLLATE ucs_basic)" + column))
                .matches("VALUES (true, false)");
        // LIKE matches in the default collation determined for its operands
        assertThat(assertions.query("SELECT x LIKE 'A%' COLLATE ucs_basic, x LIKE 'a%' COLLATE ucs_basic" + column))
                .matches("VALUES (true, false)");
        // functions that do not compare contents keep binding
        assertThat(assertions.query("SELECT length('ABC' COLLATE unicode_ci), upper('a' COLLATE unicode_ci) = 'A'"))
                .matches("VALUES (BIGINT '3', true)");
        assertThat(assertions.query("SELECT word_stem('running' COLLATE unicode_ci) = 'RUN'"))
                .matches("VALUES true");
    }

    @Test
    public void testNearestRanksUnderMatchCollation()
    {
        // the candidates are ranked in the collation MATCH compares them in, and keep their values
        String nearest = "SELECT r.y, COLLATION FOR (r.y) FROM (VALUES 'zz') l(x) CROSS JOIN NEAREST (FROM (VALUES 'a', 'B') t(y) MATCH %s) r";
        assertThat(assertions.query(nearest.formatted("y <= l.x")))
                .matches("VALUES (CAST('a' AS varchar(1)), varchar 'ucs_basic')");
        assertThat(assertions.query(nearest.formatted("y <= l.x COLLATE unicode_ci")))
                .matches("VALUES (CAST('B' AS varchar(1)), varchar 'ucs_basic')");
        assertThat(assertions.query(nearest.formatted("y COLLATE unicode_ci <= l.x")))
                .matches("VALUES (CAST('B' AS varchar(1)), varchar 'ucs_basic')");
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
    public void testCompositeSubqueries()
    {
        // the strings inside composite values are compared with a subquery's under the determined collations
        assertThat(assertions.query("SELECT ARRAY['A'] IN (SELECT ARRAY['a' COLLATE unicode_ci])"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT ROW(1, ARRAY['A']) IN (SELECT 1, ARRAY['a' COLLATE unicode_ci])"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT ARRAY[u] IN (SELECT ARRAY[ci] FROM (VALUES 'a' COLLATE unicode_ci) s(ci)) FROM (VALUES 'a' COLLATE unicode) c(u)"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // an explicit collation in the subquery decides
        assertThat(assertions.query("SELECT ARRAY[u] IN (SELECT ARRAY['A' COLLATE unicode_ci]) FROM (VALUES 'a' COLLATE unicode) c(u)"))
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
        // an existing map is not rebuilt with other keys: comparing or combining maps whose keys have
        // different collations fails during analysis, even where one collation is explicit
        String map = " FROM (VALUES map(ARRAY['a', 'A'], ARRAY[1, 2])) t(m)";
        for (String query : new String[] {
                "SELECT m = map(ARRAY['A' COLLATE unicode_ci], ARRAY[1])" + map,
                "SELECT CASE WHEN true THEN m ELSE map(ARRAY['A' COLLATE unicode_ci], ARRAY[1]) END" + map,
                "SELECT coalesce(m, map(ARRAY['A' COLLATE unicode_ci], ARRAY[1]))" + map,
        }) {
            assertThat(assertions.query(query)).as(query)
                    .failure().hasErrorCode(COLLATION_MISMATCH);
        }
        // keys of one collation still combine
        assertThat(assertions.query("SELECT cardinality(coalesce(m, map(ARRAY['b'], ARRAY[3])))" + map))
                .matches("VALUES BIGINT '2'");
        // a map built from literal keys has keys of the default collation from then on, which
        // another map's keys do not relabel
        assertThat(assertions.query("SELECT map(ARRAY['a'], ARRAY[1]) = map(ARRAY['A' COLLATE unicode_ci], ARRAY[1])"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT COLLATION FOR (map_keys(map(ARRAY['a'], ARRAY[1]))[1]), map(ARRAY['a'], ARRAY[1]) = map(ARRAY['a'], ARRAY[1])"))
                .matches("VALUES (varchar 'ucs_basic', true)");
        // the keys' collation is given when the map is built
        assertThat(assertions.query("SELECT map(ARRAY['a' COLLATE unicode_ci], ARRAY[1]) = map(ARRAY['A' COLLATE unicode_ci], ARRAY[1])"))
                .matches("VALUES true");
        // the keys are compared position by position, so a row key whose fields have different
        // collations matches one whose fields have the same ones
        assertThat(assertions.query("SELECT m = m FROM (VALUES map(ARRAY[ROW('a' COLLATE unicode, 'b' COLLATE unicode_ci)], ARRAY[1])) t(m)"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT m = map(ARRAY[ROW(CAST('a' AS varchar) COLLATE unicode_ci, 'b' COLLATE unicode_ci)], ARRAY[1]) FROM (VALUES map(ARRAY[ROW('a' COLLATE unicode, 'b' COLLATE unicode_ci)], ARRAY[1])) t(m)"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // a map passed as a parameter was built with its keys, which keep their collation, as for
        // a map written in the query
        assertThat(assertions.query("EXECUTE IMMEDIATE 'SELECT map(ARRAY[''a'' COLLATE unicode_ci], ARRAY[1]) = ?' USING map(ARRAY['A'], ARRAY[1])"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("EXECUTE IMMEDIATE 'SELECT coalesce(?, map(ARRAY[''a'' COLLATE unicode_ci], ARRAY[1]))' USING map(ARRAY['A'], ARRAY[1])"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("EXECUTE IMMEDIATE 'SELECT ? = map(ARRAY[''A'' COLLATE unicode_ci], ARRAY[1])' USING map(ARRAY['a' COLLATE unicode_ci], ARRAY[1])"))
                .matches("VALUES true");
        // element_at looks the key up as the subscript does
        String lookup = " FROM (VALUES (map(ARRAY[CAST('a' AS varchar)], ARRAY[1]), 'A' COLLATE unicode_ci)) t(m, ci)";
        assertThat(assertions.query("SELECT m[ci]" + lookup))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT element_at(m, ci)" + lookup))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT element_at(m, 'a')" + lookup))
                .matches("VALUES 1");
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
    public void testRoutineStoreAssignmentTakesDeclaredType()
    {
        // each WHEN of a CASE statement is a comparison of its own, coerced to its own common type,
        // with the value evaluated once
        assertThat(assertions.query(
                """
                WITH FUNCTION f(x integer) RETURNS integer
                BEGIN
                    CASE x
                        WHEN DECIMAL '1.0' THEN RETURN 1;
                        WHEN DOUBLE '2.0' THEN RETURN 2;
                        ELSE RETURN 0;
                    END CASE;
                END
                SELECT f(1), f(2), f(3)
                """))
                .matches("VALUES (1, 2, 0)");
        assertThat(assertions.query(
                """
                WITH FUNCTION f() RETURNS integer
                BEGIN
                    CASE 1
                        WHEN DECIMAL '1.0' THEN RETURN 1;
                        WHEN DOUBLE '2.0' THEN RETURN 2;
                        ELSE RETURN 0;
                    END CASE;
                END
                SELECT f()
                """))
                .matches("VALUES 1");
        // whatever the value, as an empty array whose element type each WHEN decides
        assertThat(assertions.query(
                """
                WITH FUNCTION f() RETURNS integer
                BEGIN
                    CASE ARRAY[]
                        WHEN ARRAY[1] THEN RETURN 1;
                        WHEN ARRAY[1.5] THEN RETURN 2;
                        ELSE RETURN 0;
                    END CASE;
                END
                SELECT f(), CASE ARRAY[] WHEN ARRAY[1] THEN 1 WHEN ARRAY[1.5] THEN 2 ELSE 0 END
                """))
                .matches("VALUES (0, 0)");
        // RETURN, SET, and DEFAULT are store assignments (ISO/IEC 9075-2 16.2, 9.2): the value takes
        // the declared type's collation, as a value stored into a column does
        assertThat(assertions.query("WITH FUNCTION f(x varchar) RETURNS varchar RETURN x COLLATE unicode_ci SELECT f('a'), COLLATION FOR (f('a')), f('a') = 'A'"))
                .matches("VALUES (varchar 'a', varchar 'ucs_basic', false)");
        assertThat(assertions.query(
                """
                WITH FUNCTION f(x varchar)
                RETURNS varchar
                BEGIN
                    DECLARE y varchar DEFAULT x COLLATE unicode;
                    SET y = upper(y COLLATE unicode_ci);
                    RETURN y;
                END
                SELECT f('a'), COLLATION FOR (f('a'))
                """))
                .matches("VALUES (varchar 'A', varchar 'ucs_basic')");
        // a CASE statement compares its value as a CASE expression does, under the collation
        // determined for the value and each WHEN value
        assertThat(assertions.query(
                """
                WITH FUNCTION f(x varchar)
                RETURNS integer
                BEGIN
                    DECLARE y varchar COLLATE unicode_ci DEFAULT x;
                    CASE y
                        WHEN 'C' THEN RETURN 1;
                        ELSE RETURN 0;
                    END CASE;
                END
                SELECT f('c'), f('d')
                """))
                .matches("VALUES (1, 0)");
        assertThat(assertions.query(
                """
                WITH FUNCTION f(x varchar)
                RETURNS integer
                BEGIN
                    DECLARE y varchar COLLATE unicode_ci DEFAULT x;
                    CASE y
                        WHEN 'C' COLLATE ucs_basic THEN RETURN 1;
                        ELSE RETURN 0;
                    END CASE;
                END
                SELECT f('c')
                """))
                .matches("VALUES 0");
        assertThat(assertions.query(
                """
                WITH FUNCTION f(x varchar, z varchar)
                RETURNS integer
                BEGIN
                    DECLARE y varchar COLLATE unicode_ci DEFAULT x;
                    DECLARE w varchar COLLATE unicode DEFAULT z;
                    CASE y
                        WHEN w THEN RETURN 1;
                        ELSE RETURN 0;
                    END CASE;
                END
                SELECT f('c', 'C')
                """))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // as for the CASE expression, a value that combines different implicit collations, or a char
        // inside a row compared with a collated string, cannot be compared
        for (String caseValue : new String[] {"CASE y || w WHEN 'CC'", "CASE ROW(c) WHEN ROW('C' COLLATE unicode_ci)", "CASE ARRAY[c] WHEN ARRAY['C' COLLATE unicode_ci]"}) {
            assertThat(assertions.query(
                    """
                    WITH FUNCTION f(x varchar)
                    RETURNS integer
                    BEGIN
                        DECLARE y varchar COLLATE unicode_ci DEFAULT x;
                        DECLARE w varchar COLLATE unicode DEFAULT x;
                        DECLARE c char(1) DEFAULT CAST(x AS char(1));
                        %s THEN RETURN 1;
                            ELSE RETURN 0;
                        END CASE;
                    END
                    SELECT f('c')
                    """.formatted(caseValue)))
                    .as(caseValue)
                    .failure().hasErrorCode(COLLATION_MISMATCH);
        }
    }

    @Test
    public void testCollationKeyFunction()
    {
        // the hidden key function computes the key of its argument's collation, and accepts only strings
        assertThat(assertions.query("SELECT \"$collation_key\"('a' COLLATE unicode_ci) = \"$collation_key\"('A' COLLATE unicode_ci)"))
                .matches("VALUES true");
        assertThat(assertions.query("SELECT \"$collation_key\"('a') = \"$collation_key\"('A')"))
                .matches("VALUES false");
        assertThat(assertions.query("SELECT \"$collation_key\"(1)"))
                .failure().hasErrorCode(TYPE_MISMATCH);
    }

    @Test
    public void testCollationKeysPreserveResults()
    {
        // grouping and joining by collation keys forms the groups and matches that comparing the
        // strings under the collation forms
        List<String> strings = List.of("Alice", "ALICE", "alice", "Bob", "BOB", "Ærøskøbing", "ærøskøbing", "Strasse", "STRASSE");
        String values = strings.stream().map("'%s'"::formatted).collect(joining(", ", "(VALUES ", ") v(x)"));
        for (String collation : new String[] {"ucs_basic", "unicode", "unicode_ci"}) {
            CollationComparison comparison = collationRegistry().comparison(collationRegistry().getCollation(collation));
            long groups = 0;
            long matches = 0;
            for (int i = 0; i < strings.size(); i++) {
                boolean first = true;
                for (int j = 0; j < strings.size(); j++) {
                    if (comparison.equal(utf8Slice(strings.get(i)), utf8Slice(strings.get(j)))) {
                        matches++;
                        first &= j >= i;
                    }
                }
                groups += first ? 1 : 0;
            }
            String keyed = "(SELECT x COLLATE %s k, x FROM %s)".formatted(collation, values);
            assertCount("SELECT count(*) FROM (SELECT k FROM %s t GROUP BY k)", keyed, groups);
            assertCount("SELECT count(*) FROM (SELECT DISTINCT k FROM %s t)", keyed, groups);
            assertCount("SELECT count(DISTINCT k) FROM %s t", keyed, groups);
            assertCount("SELECT count(*) FROM %1$s a JOIN %1$s b ON a.k = b.k", keyed, matches);
            // the strings are distinct, so every match but a string's match with itself pairs different strings
            assertCount("SELECT count(*) FROM (SELECT a.x, b.x FROM %1$s a JOIN %1$s b ON a.k = b.k WHERE a.x <> b.x)", keyed, matches - strings.size());
        }
    }

    private void assertCount(String query, String relation, long expected)
    {
        String sql = query.formatted(relation);
        assertThat(assertions.query(sql)).as(sql).matches("VALUES bigint '%s'".formatted(expected));
    }

    @Test
    public void testCollationKeysPreserveOrder()
    {
        // sorting and partitioning by collation keys order and partition rows as the collation
        // orders and compares the strings
        List<String> strings = Arrays.asList("Zoë", "zoe", "Ångström", "angstrom", "Müller", "Mutter", "mull", "Ä", "a", "z", "Straße", "strasse", null, "résumé", "resume");
        String values = IntStream.range(0, strings.size())
                .mapToObj(i -> "(%s, %s)".formatted(i + 1, strings.get(i) == null ? "NULL" : "'%s'".formatted(strings.get(i))))
                .collect(joining(", ", "(VALUES ", ") v(id, x)"));
        for (String collation : new String[] {"unicode_ci", "unicode"}) {
            CollationComparison comparison = collationRegistry().comparison(collationRegistry().getCollation(collation));
            Comparator<String> byCollation = (left, right) -> comparison.compare(utf8Slice(left), utf8Slice(right));
            Comparator<Integer> byString = comparing(id -> strings.get(id - 1), nullsLast(byCollation));
            Comparator<Integer> ascending = byString.thenComparing(naturalOrder());
            Comparator<Integer> descending = comparing((Integer id) -> strings.get(id - 1), nullsFirst(byCollation.reversed())).thenComparing(naturalOrder());
            List<Integer> ids = IntStream.rangeClosed(1, strings.size()).boxed().toList();
            List<Integer> sorted = ids.stream().sorted(ascending).toList();
            // the rows in each row's partition, in id order
            Function<Integer, List<Integer>> peers = id -> ids.stream()
                    .filter(other -> byString.compare(id, other) == 0)
                    .toList();
            List<Integer> firstPeers = ids.stream().filter(id -> peers.apply(id).getFirst().equals(id)).toList();

            String keyed = "(SELECT id, x COLLATE %s k FROM %s)".formatted(collation, values);
            assertOrdered("SELECT id FROM %s t ORDER BY k, id", keyed, rows(sorted));
            assertOrdered("SELECT id FROM %s t ORDER BY k DESC NULLS FIRST, id", keyed, rows(ids.stream().sorted(descending).toList()));
            assertOrdered("SELECT id FROM %s t ORDER BY k, id LIMIT 5", keyed, rows(sorted.subList(0, 5)));
            assertOrdered(
                    "SELECT id, row_number() OVER (ORDER BY k, id) FROM %s t ORDER BY id",
                    keyed,
                    rows(ids.stream().map(id -> "(%s, bigint '%s')".formatted(id, sorted.indexOf(id) + 1)).toList()));
            assertOrdered(
                    "SELECT id, rank() OVER (PARTITION BY k ORDER BY id) FROM %s t ORDER BY id",
                    keyed,
                    rows(ids.stream().map(id -> "(%s, bigint '%s')".formatted(id, peers.apply(id).indexOf(id) + 1)).toList()));
            assertOrdered("SELECT id FROM (SELECT id, row_number() OVER (PARTITION BY k ORDER BY id) r FROM %s t) WHERE r = 1 ORDER BY id", keyed, rows(firstPeers));
            // an unordered row number partitions without sorting
            long largestPartition = ids.stream().mapToLong(id -> peers.apply(id).size()).max().orElseThrow();
            assertOrdered(
                    "SELECT count(*), max(r) FROM (SELECT row_number() OVER (PARTITION BY k) r FROM %s t)",
                    keyed,
                    "VALUES (bigint '%s', bigint '%s')".formatted(strings.size(), largestPartition));
            assertOrdered(
                    "SELECT count(*) FROM (SELECT row_number() OVER (PARTITION BY k) r FROM %s t) WHERE r <= 1",
                    keyed,
                    "VALUES bigint '%s'".formatted(firstPeers.size()));
        }
    }

    private void assertOrdered(String query, String relation, String expected)
    {
        String sql = query.formatted(relation);
        assertThat(assertions.query(sql)).as(sql).ordered().matches(expected);
    }

    private static String rows(List<?> rows)
    {
        return rows.stream().map(Object::toString).collect(joining(", ", "VALUES ", ""));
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
    public void testJsonFunctionsReturnTheirReturnedType()
    {
        // JSON_VALUE and JSON_QUERY return the default collation, or the collation of the type
        // RETURNING names
        assertThat(assertions.query("SELECT COLLATION FOR (json_value('{\"a\": \"x\"}', 'lax $.a')), COLLATION FOR (json_query('{\"a\": \"x\"}', 'lax $.a'))"))
                .matches("VALUES (varchar 'ucs_basic', varchar 'ucs_basic')");
        assertThat(assertions.query("SELECT COLLATION FOR (json_value('{\"a\": \"x\"}', 'lax $.a' RETURNING varchar COLLATE unicode_ci)), json_value('{\"a\": \"x\"}', 'lax $.a' RETURNING varchar COLLATE unicode_ci) = 'X'"))
                .matches("VALUES (varchar 'unicode_ci', true)");
        assertThat(assertions.query("SELECT COLLATION FOR (json_query('{\"a\": \"x\"}', 'lax $.a' RETURNING varchar COLLATE unicode_ci))"))
                .matches("VALUES varchar 'unicode_ci'");
    }

    @Test
    public void testCodePointFunctionResultsAreImplicit()
    {
        // a function that searches or matches by code point returns an implicit default-collation
        // string, even from literals, so comparing it with another collation needs COLLATE
        String data = " FROM (VALUES 'alice' COLLATE unicode_ci, 'ALICE' COLLATE unicode_ci) t(ci)";
        for (String call : ImmutableList.of("replace('ali-ce', '-', '')", "split_part('alice,bob', ',', 1)", "regexp_replace('ali-ce', '-', '')")) {
            assertThat(assertions.query("SELECT count(*)" + data + " WHERE ci = " + call)).failure().hasErrorCode(COLLATION_MISMATCH);
            assertThat(assertions.query("SELECT count(*)" + data + " WHERE ci = " + call + " COLLATE unicode_ci")).matches("VALUES BIGINT '2'");
        }
    }

    @Test
    public void testCoercibleArgumentYieldsToLambdaResult()
    {
        // a coercible initial state yields to the collation the lambda combines it with, as the
        // state the lambda returns is the next state
        String data = " FROM (VALUES ('a' COLLATE unicode_ci)) t(ci)";
        assertThat(assertions.query("SELECT reduce(ARRAY[ci], '', (s, e) -> s || e, s -> s), COLLATION FOR (reduce(ARRAY[ci], '', (s, e) -> s || e, s -> s))" + data))
                .skippingTypesCheck()
                .matches("VALUES ('a', 'unicode_ci')");
        assertThat(assertions.query("SELECT length(reduce_agg(ci, '', (s, e) -> s || e, (a, b) -> a || b)) FROM (VALUES 'a' COLLATE unicode_ci, 'B' COLLATE unicode_ci) t(ci)"))
                .matches("VALUES BIGINT '2'");
        // only the coercible arguments the binding needs yield: a tag the function does not combine
        // with the folded elements keeps its own collation
        assertThat(assertions.query(
                """
                SELECT
                    tag_after_fold(ARRAY[ci], '', 'a', (s, e) -> s || e) = 'A',
                    tag_after_fold(ARRAY[ci], '' COLLATE unicode_ci, 'a', (s, e) -> s || e) = 'A'
                FROM (VALUES ('b' COLLATE unicode_ci)) t(ci)
                """))
                .matches("VALUES (false, false)");
        // with two states bound to the variable the lambda combines with the elements, both yield,
        // and the tag still keeps its own collation
        assertThat(assertions.query(
                """
                SELECT
                    tag_after_folds(ARRAY[ci], '', '', 'a', (s, e) -> s || e) = 'A',
                    tag_after_folds(ARRAY[ci], '' COLLATE unicode_ci, '' COLLATE unicode_ci, 'a', (s, e) -> s || e) = 'A'
                FROM (VALUES ('b' COLLATE unicode_ci)) t(ci)
                """))
                .matches("VALUES (false, false)");
        // a lambda that returns one of its parameters does not combine the others with it, so the
        // tag that the second lambda returns as it receives each element keeps its own collation
        assertThat(assertions.query(
                """
                SELECT
                    review_tag(ARRAY[ci], '', 'a', (s, e) -> s || e, (tag, e) -> tag) = 'A',
                    review_tag(ARRAY[ci], '' COLLATE unicode_ci, 'a', (s, e) -> s || e, (tag, e) -> tag) = 'A',
                    review_tag(ARRAY[ci], '', 'a', (s, e) -> s || e, (tag, e) -> IF(e IS NULL, tag, tag)) = 'A',
                    review_tag(ARRAY[ci], '', 'a', (s, e) -> s || e, (tag, e) -> CASE WHEN e = 'z' THEN tag ELSE tag END) = 'A'
                FROM (VALUES ('b' COLLATE unicode_ci)) t(ci)
                """))
                .matches("VALUES (false, false, false, false)");
        // the parameters a lambda returns are found through the references the analysis resolved,
        // so a parameter written with quotes is the parameter
        assertThat(assertions.query("SELECT reduce(ARRAY[ci], 'b', (s, x) -> \"x\", s -> s), reduce(ARRAY[ci], 'b', (s, x) -> x, s -> s) FROM (VALUES 'a' COLLATE unicode_ci) t(ci)"))
                .skippingTypesCheck()
                .matches("VALUES ('a', 'a')");
        // an overload that cannot accept a string state, such as one over a bigint state, does not
        // keep the string from yielding
        assertThat(assertions.query("SELECT COLLATION FOR (fold_with(ARRAY[ci], '', (s, e) -> s || e)) FROM (VALUES ('b' COLLATE unicode_ci)) t(ci)"))
                .matches("VALUES varchar 'unicode_ci'");
        // an initial state of the default collation is implicit, and conflicts with the elements'
        // collation as one of any other collation does
        assertThat(assertions.query("SELECT reduce(ARRAY[ci], CAST('' AS varchar), (s, e) -> s || e, s -> s)" + data))
                .failure().hasErrorCode(COLLATION_MISMATCH)
                .hasMessageContaining("Collations [ucs_basic, unicode_ci] of the arguments of function reduce conflict");
        // a result whose strings have no collation keeps derivation none with a literal or NULL
        // state, so it fails where it is compared, as the CASE does directly or through transform
        String pair = " FROM (VALUES ('a' COLLATE unicode_ci, 'B' COLLATE unicode)) t(ci, u)";
        assertThat(assertions.query("SELECT (CASE WHEN true THEN ci ELSE u END) = 'A'" + pair))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT transform(ARRAY[1], n -> CASE WHEN n > 0 THEN ci ELSE u END)[1] = 'A'" + pair))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        for (String state : new String[] {"''", "NULL"}) {
            assertThat(assertions.query("SELECT reduce(ARRAY[1], %s, (s, n) -> CASE WHEN n > 0 THEN ci ELSE u END, s -> s) = 'A'".formatted(state) + pair))
                    .as(state)
                    .failure().hasErrorCode(COLLATION_MISMATCH);
            assertThat(assertions.query("SELECT COLLATION FOR (reduce(ARRAY[1], %s, (s, n) -> CASE WHEN n > 0 THEN ci ELSE u END, s -> s))".formatted(state) + pair))
                    .as(state)
                    .failure().hasErrorCode(COLLATION_MISMATCH);
            assertThat(assertions.query("SELECT count(DISTINCT reduce(ARRAY[1], %s, (s, n) -> CASE WHEN n > 0 THEN ci ELSE u END, s -> s))".formatted(state) + pair))
                    .as(state)
                    .failure().hasErrorCode(COLLATION_MISMATCH);
        }
        // so does an explicit one: a state whose collation is explicit cannot take a result whose
        // strings have none
        assertThat(assertions.query("SELECT reduce(ARRAY[ci], '' COLLATE ucs_basic, (s, e) -> e || u, s -> s) FROM (VALUES ('a' COLLATE unicode_ci, 'b' COLLATE unicode)) t(ci, u)"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // an explicit initial state decides, and one of another implicit collation conflicts
        assertThat(assertions.query("SELECT COLLATION FOR (reduce(ARRAY[ci], '' COLLATE unicode, (s, e) -> s || e, s -> s))" + data))
                .matches("VALUES varchar 'unicode'");
        assertThat(assertions.query("SELECT reduce(ARRAY[ci], u, (s, e) -> s || e, s -> s) FROM (VALUES ('a' COLLATE unicode_ci, '' COLLATE unicode)) t(ci, u)"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // a lambda result whose collation is explicit decides over a literal state
        String plain = " FROM (VALUES (CAST('a' AS varchar), 'A' COLLATE unicode_ci)) t(p, ci)";
        assertThat(assertions.query("SELECT reduce_agg(p, '', (s, x) -> x COLLATE ucs_basic, (s, t) -> s) = any_value(ci), COLLATION FOR (reduce_agg(p, '', (s, x) -> x COLLATE ucs_basic, (s, t) -> s))" + plain))
                .matches("VALUES (false, varchar 'ucs_basic')");
        assertThat(assertions.query("SELECT reduce(ARRAY[p], '', (s, x) -> x COLLATE ucs_basic, s -> s) = ci" + plain))
                .matches("VALUES false");
        // and one whose collation is implicit conflicts with another implicit collation
        assertThat(assertions.query("SELECT reduce_agg(p, '', (s, x) -> x, (s, t) -> s) = any_value(ci)" + plain))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // once the state takes the collation of the combining function's result, the output
        // function is typed with that state, however it uses it
        String state = " FROM (VALUES 'a' COLLATE unicode_ci) t(ci)";
        assertThat(assertions.query("SELECT reduce(ARRAY[1], '', (s, x) -> ci, s -> s || 'x'), COLLATION FOR (reduce(ARRAY[1], '', (s, x) -> ci, s -> s || 'x'))" + state))
                .skippingTypesCheck()
                .matches("VALUES ('ax', 'unicode_ci')");
        assertThat(assertions.query("SELECT reduce(ARRAY[1], '', (s, x) -> ci, s -> ARRAY[s])[1] = 'A', reduce(ARRAY[1], '', (s, x) -> ci, s -> s = 'A')" + state))
                .matches("VALUES (true, true)");
        assertThat(assertions.query("SELECT transform(ARRAY[1], n -> reduce(ARRAY[1], '', (s, x) -> ci, s -> s || 'x'))[1]" + state))
                .skippingTypesCheck()
                .matches("VALUES 'ax'");
        // the literal state yields to the explicit collation of the lambda's result, and a literal
        // result of the lambda yields to the state's collation, as the operands of a CASE combine
        assertThat(assertions.query("SELECT reduce(ARRAY[p], '', (s, x) -> x COLLATE unicode_ci, s -> s) = 'A', COLLATION FOR (reduce(ARRAY[p], '', (s, x) -> x COLLATE unicode_ci, s -> s))" + plain))
                .matches("VALUES (true, varchar 'unicode_ci')");
        assertThat(assertions.query("SELECT reduce(ARRAY[1], ci, (s, x) -> 'b', s -> s) = 'B', COLLATION FOR (reduce(ARRAY[1], ci, (s, x) -> 'b', s -> s))" + plain))
                .matches("VALUES (true, varchar 'unicode_ci')");
        assertThat(assertions.query("SELECT reduce(ARRAY[1], NULL, (s, x) -> 'b' COLLATE unicode_ci, s -> s) = 'B'" + plain))
                .matches("VALUES true");
        // a state of the default collation is implicit, so a result with no collation conflicts
        // with it, whatever the other arguments are, and the error lists the result's collations
        for (String step : new String[] {"ci || u", "s || ci"}) {
            assertThat(assertions.query("SELECT reduce(ARRAY[1], CAST('' AS varchar), (s, n) -> %s, s -> s)".formatted(step) + pair))
                    .as(step)
                    .failure().hasErrorCode(COLLATION_MISMATCH);
        }
        assertThat(assertions.query("SELECT reduce(ARRAY[1], ci, (s, n) -> CASE WHEN n > 0 THEN ci ELSE u END, s -> s)" + pair))
                .failure().hasErrorCode(COLLATION_MISMATCH)
                .hasMessageContaining("Collations [unicode, unicode_ci] of the arguments of function reduce conflict");
        // the literal state also yields to an implicit collation the lambda's result takes, as the
        // state the lambda returns is the next state
        assertThat(assertions.query("SELECT COLLATION FOR (reduce(ARRAY[ci], '', (s, e) -> s || u, s -> s))" + pair))
                .matches("VALUES varchar 'unicode'");
        // a lambda result of another collation than the state's is a conflict, not a missing function
        assertThat(assertions.query("SELECT reduce(ARRAY[ci], CAST('' AS varchar), (s, e) -> s || u, s -> s)" + pair))
                .failure().hasErrorCode(COLLATION_MISMATCH)
                .hasMessageContaining("Collations [ucs_basic, unicode] of the arguments of function reduce conflict");
        assertThat(assertions.query("SELECT reduce(ARRAY[ci], ROW(''), (s, e) -> ROW(s[1] || e), s -> s[1])" + pair))
                .failure().hasErrorCode(COLLATION_MISMATCH)
                .hasMessageContaining("Collations [ucs_basic, unicode_ci] of the arguments of function reduce conflict");
    }

    @Test
    public void testExplicitDefaultCollationInSignature()
    {
        // a declaration may spell the default collation, which a bound type leaves out
        assertThat(assertions.query("SELECT probe_ucs_basic('abc'), probe_ucs_basic('abc' COLLATE ucs_basic)"))
                .matches("VALUES (BIGINT '3', BIGINT '3')");
        // a PAD SPACE string is of another collation, which the message names
        assertThat(assertions.query("SELECT probe_ucs_basic('abc' COLLATE ucs_basic_pad)"))
                .failure()
                .hasMessageContaining("ucs_basic_pad");
        // a declaration of the default collation is more specific than one of a collation
        // variable, which also accepts it, whichever the call's derivation, so a string of the
        // default collation binds it; a string of another collation binds only the variable's
        for (String function : new String[] {"probe_overloaded", "probe_overloaded_reversed"}) {
            assertThat(assertions.query("SELECT %1$s('abc'), %1$s(p), %1$s('abc' COLLATE ucs_basic), %1$s(ci) FROM (VALUES (CAST('a' AS varchar), 'b' COLLATE unicode_ci)) t(p, ci)".formatted(function)))
                    .as(function)
                    .matches("VALUES (varchar 'default', varchar 'default', varchar 'default', varchar 'collated')");
            // a PAD SPACE collation is another collation, so its strings bind only the variable's
            assertThat(assertions.query("SELECT %s('abc' COLLATE ucs_basic_pad)".formatted(function)))
                    .as(function)
                    .matches("VALUES varchar 'collated'");
        }
        // a declaration of plain strings, which cannot take another collation, does not keep the
        // strings bound to one collation variable from aligning: the call binds as with the
        // collation-variable declaration alone
        String pairs = " FROM (VALUES CAST('a' AS varchar)) t(p)";
        assertThat(assertions.query("SELECT probe_pair(p, p COLLATE unicode_ci), probe_pair_collated_only(p, p COLLATE unicode_ci), probe_pair(p, p)" + pairs))
                .matches("VALUES (varchar 'collated', varchar 'collated', varchar 'default')");
    }

    @Test
    public void testPaddedCharHasNoCollationOfPadding()
    {
        // padding a char changes its characters, not its collation: a char has the default one, so the result
        // has the default collation, whatever the padding's
        String data = " FROM (VALUES CAST('a' AS char(1))) t(c)";
        assertThat(assertions.query("SELECT lpad(c, 3, 'x' COLLATE unicode_ci), COLLATION FOR (lpad(c, 3, 'x' COLLATE unicode_ci))" + data))
                .matches("VALUES (varchar 'xxa', varchar 'ucs_basic')");
        assertThat(assertions.query("SELECT COLLATION FOR (c.lpad(3, 'x' COLLATE unicode_ci))" + data))
                .matches("VALUES varchar 'ucs_basic'");
    }

    @Test
    public void testTrimKeepsSourceDerivation()
    {
        // the result of TRIM is the trimmed source, with its derivation (ISO/IEC 9075-2 6.33 SR 14d),
        // even when the characters are compared in the source's type's collation
        String none = " FROM (VALUES ('xa' COLLATE unicode, 'xa' COLLATE unicode_ci)) t(u, c)";
        assertThat(assertions.query("SELECT TRIM(LEADING 'x' COLLATE ucs_basic FROM CASE WHEN true THEN u ELSE c END) = 'a'" + none))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT TRIM(LEADING 'x' COLLATE ucs_basic FROM CASE WHEN true THEN u ELSE c END) = 'a' COLLATE unicode" + none))
                .matches("VALUES true");
    }

    @Test
    public void testColumnGroupedUnderCollation()
    {
        // a column grouped under a collation is a grouping column (ISO/IEC 9075-2 7.13 SR 1): a
        // reference to it is one of its group's values, of the column's own type
        String data = " FROM (VALUES ('Alice', 1), ('ALICE', 2), ('Bob', 3)) t(x, y)";
        assertThat(assertions.query("SELECT lower(x), count(*), sum(y)" + data + " GROUP BY x COLLATE unicode_ci"))
                .matches("VALUES ('alice', BIGINT '2', BIGINT '3'), ('bob', 1, 3)");
        assertThat(assertions.query("SELECT x IN ('Alice', 'ALICE'), COLLATION FOR (x)" + data + " GROUP BY x COLLATE unicode_ci"))
                .matches("VALUES (true, varchar 'ucs_basic'), (false, 'ucs_basic')");
        // the grouping key itself, HAVING, and ORDER BY can refer to it
        assertThat(assertions.query("SELECT lower(x COLLATE unicode_ci), lower(x)" + data + " GROUP BY x COLLATE unicode_ci HAVING x = 'Bob'"))
                .skippingTypesCheck()
                .matches("VALUES ('bob', 'bob')");
        assertThat(assertions.query("SELECT lower(x)" + data + " GROUP BY x COLLATE unicode_ci ORDER BY x DESC"))
                .ordered()
                .matches("VALUES 'bob', 'alice'");
        // with other grouping sets, it is in every set, as the other simple keys are
        assertThat(assertions.query("SELECT lower(x), y, count(*)" + data + " GROUP BY x COLLATE unicode_ci, ROLLUP (y)"))
                .matches("VALUES ('alice', 1, BIGINT '1'), ('alice', 2, 1), ('alice', NULL, 2), ('bob', 3, 1), ('bob', NULL, 1)");
        // a column that is also a grouping key by itself keeps its own values
        assertThat(assertions.query("SELECT x, count(*)" + data + " GROUP BY x COLLATE unicode_ci, x"))
                .matches("VALUES ('Alice', BIGINT '1'), ('ALICE', 1), ('Bob', 1)");
        // other columns still are not grouping columns
        assertThat(assertions.query("SELECT y" + data + " GROUP BY x COLLATE unicode_ci"))
                .failure().hasErrorCode(EXPRESSION_NOT_AGGREGATE);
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
        // and so does one of a named window
        assertThat(assertions.query("SELECT COLLATION FOR (m OVER w)" + relation + " WINDOW w AS " + window.formatted("coalesce(A.x, A.y)")))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query("SELECT COLLATION FOR (m OVER w)" + relation + " WINDOW w AS " + window.formatted("A.y")))
                .matches("VALUES varchar 'unicode_ci'");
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
    public void testDistinctUsesBoundCollation()
    {
        String values = "(SELECT v COLLATE unicode_ci k FROM (VALUES 'Alice', 'ALICE', 'bob') t(v))";
        // DISTINCT compares the arguments as bound, and listagg binds their collation
        assertThat(assertions.query("SELECT cardinality(split(CAST(listagg(DISTINCT k, ',') WITHIN GROUP (ORDER BY k) AS varchar), ',')) FROM %s".formatted(values)))
                .matches("VALUES BIGINT '2'");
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
    public void testExcludeColumnsKeepsDerivations()
    {
        String source = "WITH src AS (SELECT CASE WHEN true THEN ci ELSE plain END AS k, ci, 1 AS unused FROM (VALUES ('a' COLLATE unicode_ci, CAST('b' AS varchar))) AS t(ci, plain)) ";
        String excluded = " FROM TABLE(system.builtin.exclude_columns(INPUT => TABLE(src), COLUMNS => DESCRIPTOR(unused)))";
        // the retained columns keep their derivations, as a projection of them does
        assertThat(assertions.query(source + "SELECT k = 'A' FROM src"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query(source + "SELECT k = 'A'" + excluded))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query(source + "SELECT ci = 'A', k COLLATE unicode_ci = 'A'" + excluded))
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

    @Test
    public void testSessionCollation()
    {
        Session ci = assertions.sessionBuilder().setCollation(Optional.of(collationRegistry().parseCollation("unicode_ci"))).build();
        String columns = " FROM (VALUES ('a' COLLATE unicode, 'A' COLLATE unicode_ci, CAST('A' AS varchar))) t(u, ci, plain)";
        // the SQL-session collation takes precedence over implicit and coercible collations, even
        // when they agree (ISO/IEC 9075-2 9.15 SR 4)
        assertThat(assertions.query("SELECT u = ci" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query(ci, "SELECT u = ci, u = plain, CASE u WHEN plain THEN 1 END" + columns))
                .matches("VALUES (true, true, 1)");
        assertThat(assertions.query("SELECT u = 'A', 'a' = 'A'" + columns))
                .matches("VALUES (false, false)");
        assertThat(assertions.query(ci, "SELECT u = 'A', 'a' = 'A', u = u" + columns))
                .matches("VALUES (true, true, true)");
        assertThat(assertions.query(ci, "SELECT u IN (ci, plain), u IN (ci), u IN ('A')" + columns))
                .matches("VALUES (true, true, true)");
        assertThat(assertions.query(ci, "SELECT count(*) FROM (VALUES 'a' COLLATE unicode) l(x) JOIN (VALUES 'A' COLLATE unicode_ci) r(y) ON l.x = r.y"))
                .matches("VALUES BIGINT '1'");
        // a value of derivation none compared with a value that has a collation uses it too
        assertThat(assertions.query(ci, "SELECT (CASE WHEN true THEN u ELSE plain END) = 'A'" + columns))
                .matches("VALUES true");
        // but some operand needs a collation (rule 2), which the SQL-session collation does not
        // make up for
        assertThat(assertions.query(ci, "SELECT (CASE WHEN true THEN u ELSE plain END) = (CASE WHEN true THEN ci ELSE plain END)" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // an explicit collation still decides, and explicit collations still conflict
        assertThat(assertions.query(ci, "SELECT u COLLATE unicode = ci, u = 'A' COLLATE unicode" + columns))
                .matches("VALUES (false, false)");
        assertThat(assertions.query(ci, "SELECT u COLLATE unicode = ci COLLATE ucs_basic" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // the pad attribute is part of the session collation
        Session padSpace = assertions.sessionBuilder().setCollation(Optional.of(collationRegistry().parseCollation("unicode_ci_pad"))).build();
        assertThat(assertions.query(padSpace, "SELECT u = concat(plain, ' ')" + columns))
                .matches("VALUES true");
        // UNIQUE groups the subquery's rows in the SQL-session collation
        assertThat(assertions.query("SELECT UNIQUE (SELECT x FROM (VALUES 'a', 'A') t(x))"))
                .matches("VALUES true");
        assertThat(assertions.query(ci, "SELECT UNIQUE (SELECT x FROM (VALUES 'a', 'A') t(x))"))
                .matches("VALUES false");
        assertThat(assertions.query(ci, "SELECT UNIQUE (SELECT x COLLATE ucs_basic FROM (VALUES 'a', 'A') t(x))"))
                .matches("VALUES true");
        // EXPLAIN ANALYZE runs the query in the SQL-session collation, as executing it does
        // a char compared under it is rejected, which shows the analysis uses it
        String charComparison = "SELECT CAST('a' AS char(1)) = CAST('A' AS char(1))";
        assertThat(assertions.execute("EXPLAIN ANALYZE " + charComparison).getRowCount()).isEqualTo(1);
        assertThat(assertions.query(ci, "EXPLAIN ANALYZE " + charComparison))
                .failure().hasErrorCode(NOT_SUPPORTED).hasMessageContaining("char");
        // so is a char in a CASE or BETWEEN, which coerce it to varchar before comparing
        String withChar = " FROM (VALUES ('Alice', CAST('ALICE' AS char(5)))) t(v, c)";
        for (String query : new String[] {
                "SELECT v = c" + withChar,
                "SELECT CASE v WHEN c THEN 1 ELSE 0 END" + withChar,
                "SELECT v BETWEEN c AND c" + withChar,
        }) {
            assertThat(assertions.query(ci, query)).as(query)
                    .failure().hasErrorCode(NOT_SUPPORTED).hasMessageContaining("char");
        }
        // a string derived from a char has its default collation, which the SQL-session collation
        // takes precedence over, so a function that compares only code points rejects it, as it
        // does a varchar column
        assertThat(assertions.query(ci, "SELECT starts_with(c, 'A')" + withChar))
                .failure().hasErrorCode(NOT_SUPPORTED);
        assertThat(assertions.query(ci, "SELECT starts_with(v, 'A')" + withChar))
                .failure().hasErrorCode(NOT_SUPPORTED);
        // and as for a varchar column, the SQL-session collation takes precedence over its
        // implicit collation and another implicit one (ISO/IEC 9075-2 9.15 SR 4)
        assertThat(assertions.query(ci, "SELECT (c || 'x') = ci FROM (VALUES (CAST('Alice' AS char(5)), 'alicex' COLLATE unicode)) t(c, ci)"))
                .matches("VALUES true");
        // a routine's body is analyzed as a view's is, without the SQL-session collation
        assertThat(assertions.query(ci, "WITH FUNCTION f(a varchar, b varchar) RETURNS boolean RETURN (a = b) SELECT f('a', 'A'), 'a' = 'A'"))
                .matches("VALUES (false, true)");
        // NEAREST ranks the candidates under the collation it matches them in
        assertThat(assertions.query(ci, "SELECT r.y FROM (VALUES 'zz') l(x) CROSS JOIN NEAREST (FROM (VALUES 'a', 'B') t(y) MATCH y <= l.x) r"))
                .matches("VALUES CAST('B' AS varchar(1))");
        // TRIM without characters removes spaces by code point, under any collation
        assertThat(assertions.query(ci, "SELECT trim(LEADING FROM chr(160) || 'x') = chr(160) || 'x' COLLATE ucs_basic, ' ' = chr(160)"))
                .matches("VALUES (true, true)");
        // LIKE supports only the default collation
        assertThat(assertions.query(ci, "SELECT plain LIKE 'a%'" + columns))
                .failure().hasErrorCode(NOT_SUPPORTED);
        assertThat(assertions.query(ci, "SELECT plain LIKE 'a%' COLLATE ucs_basic" + columns))
                .matches("VALUES false");
    }

    @Test
    public void testSessionCollationDoesNotChangeTypes()
    {
        Session ci = assertions.sessionBuilder().setCollation(Optional.of(collationRegistry().parseCollation("unicode_ci"))).build();
        String columns = " FROM (VALUES ('a' COLLATE unicode, 'A' COLLATE unicode_ci, CAST('A' AS varchar(1)))) t(u, ci, plain)";
        // COLLATION FOR reports the value's own collation
        assertThat(assertions.query(ci, "SELECT COLLATION FOR (u), COLLATION FOR (plain)" + columns))
                .matches("VALUES (varchar 'unicode', varchar 'ucs_basic')");
        assertThat(assertions.query(ci, "SELECT COLLATION FOR (CASE WHEN true THEN u ELSE ci END)" + columns))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // a function compares its arguments under the SQL-session collation, and its result keeps
        // their combined collations; one of derivation none has the default collation
        assertThat(assertions.query(ci, "SELECT COLLATION FOR (greatest(u, u)), COLLATION FOR (element_at(array_intersect(ARRAY[u], ARRAY['A']), 1))" + columns))
                .matches("VALUES (varchar 'unicode', varchar 'unicode')");
        assertThat(assertions.query(ci, "SELECT typeof(greatest(u, ci)), typeof(array_intersect(ARRAY[u], ARRAY[ci])), cardinality(array_intersect(ARRAY[u], ARRAY[ci]))" + columns))
                .matches("VALUES (varchar 'varchar(1)', varchar 'array(varchar(1))', BIGINT '1')");
        assertThat(assertions.query(ci, "SELECT greatest(u, u) = 'A' COLLATE unicode" + columns))
                .matches("VALUES false");
        // the column JOIN USING merges keeps the keys' combined collations
        assertThat(assertions.query(ci, "SELECT COLLATION FOR (k), count(*) OVER () FROM (SELECT u k" + columns + ") JOIN (SELECT 'A' COLLATE unicode k) USING (k)"))
                .matches("VALUES (varchar 'unicode', BIGINT '1')");
        assertThat(assertions.query(ci, "SELECT typeof(k) FROM (SELECT u k" + columns + ") JOIN (SELECT ci k" + columns + ") USING (k)"))
                .matches("VALUES varchar 'varchar(1)'");
        assertThat(assertions.query(ci, "SELECT typeof(k), COLLATION FOR (k) FROM (SELECT plain k" + columns + ") JOIN (SELECT plain k" + columns + ") USING (k)"))
                .matches("VALUES (varchar 'varchar(1)', varchar 'ucs_basic')");
        // a map's keys are looked up under their own collation
        assertThat(assertions.query(ci, "SELECT element_at(MAP(ARRAY[u], ARRAY[1]), 'A'), element_at(MAP(ARRAY[u], ARRAY[1]), 'a'), MAP(ARRAY[u], ARRAY[1])['a']" + columns))
                .matches("VALUES (CAST(NULL AS integer), 1, 1)");
    }

    @Test
    public void testSessionCollationGroupsAndOrders()
    {
        Session ci = assertions.sessionBuilder().setCollation(Optional.of(collationRegistry().parseCollation("unicode_ci"))).build();
        String data = " FROM (VALUES 'b', 'B', 'a') t(x)";
        assertThat(assertions.query("SELECT count(*) FROM (SELECT x" + data + " GROUP BY x)"))
                .matches("VALUES BIGINT '3'");
        assertThat(assertions.query(ci, "SELECT count(*) FROM (SELECT x" + data + " GROUP BY x)"))
                .matches("VALUES BIGINT '2'");
        // a grouping column keeps its type
        assertThat(assertions.query(ci, "SELECT COLLATION FOR (x), count(*)" + data + " GROUP BY x HAVING x = 'a' COLLATE ucs_basic"))
                .matches("VALUES (varchar 'ucs_basic', BIGINT '1')");
        assertThat(assertions.query(ci, "SELECT count(*) FROM (SELECT x" + data + " GROUP BY ROLLUP (x))"))
                .matches("VALUES BIGINT '3'");
        assertThat(assertions.query(ci, "SELECT count(*) FROM (SELECT concat(x, '')" + data + " GROUP BY concat(x, ''))"))
                .matches("VALUES BIGINT '2'");
        assertThat(assertions.query(ci, "SELECT count(*) FROM (SELECT x COLLATE ucs_basic" + data + " GROUP BY x COLLATE ucs_basic)"))
                .matches("VALUES BIGINT '3'");
        assertThat(assertions.query(ci, "SELECT count(*), min(COLLATION FOR (x)) FROM (SELECT DISTINCT x" + data + ")"))
                .matches("VALUES (BIGINT '2', varchar 'ucs_basic')");
        assertThat(assertions.query(ci, "SELECT count(*) FROM (SELECT DISTINCT *" + data + ")"))
                .matches("VALUES BIGINT '2'");
        assertThat(assertions.query(ci, "SELECT count(DISTINCT x), typeof(array_agg(DISTINCT x)), cardinality(array_agg(DISTINCT x))" + data))
                .matches("VALUES (BIGINT '2', varchar 'array(varchar(1))', BIGINT '2')");
        assertThat(assertions.query(ci, "SELECT count(*) OVER (PARTITION BY x)" + data))
                .matches("VALUES BIGINT '2', 2, 1");
        assertThat(assertions.query(ci, "SELECT count(*) FROM (SELECT x FROM (VALUES 'a') t(x) UNION SELECT y FROM (VALUES 'A') s(y))"))
                .matches("VALUES BIGINT '1'");
        assertThat(assertions.query(ci, "SELECT COLLATION FOR (x) FROM (SELECT x FROM (VALUES 'a') t(x) INTERSECT SELECT y FROM (VALUES 'A') s(y))"))
                .matches("VALUES varchar 'ucs_basic'");
        // ordering, with code points breaking the ties under the SQL-session collation
        assertThat(assertions.query("SELECT x" + data + " ORDER BY x"))
                .ordered()
                .matches("VALUES 'B', 'a', 'b'");
        assertThat(assertions.query(ci, "SELECT x" + data + " ORDER BY x, x COLLATE ucs_basic"))
                .ordered()
                .matches("VALUES 'a', 'B', 'b'");
        assertThat(assertions.query(ci, "SELECT x" + data + " ORDER BY 1, x COLLATE ucs_basic LIMIT 2"))
                .ordered()
                .matches("VALUES 'a', 'B'");
        assertThat(assertions.query(ci, "SELECT array_agg(x ORDER BY x, x COLLATE ucs_basic)" + data))
                .matches("VALUES ARRAY['a', 'B', 'b']");
        assertThat(assertions.query(ci, "SELECT x, rank() OVER (ORDER BY x)" + data))
                .matches("VALUES ('a', BIGINT '1'), ('B', 2), ('b', 2)");
        assertThat(assertions.query(ci, "SELECT m FROM (VALUES (1, 'a'), (2, 'A'), (3, 'b')) t(id, x) MATCH_RECOGNIZE (PARTITION BY x ORDER BY id MEASURES count(*) AS m PATTERN (A+) DEFINE A AS true)"))
                .matches("VALUES BIGINT '2', 1");
        // sorting or grouping a value without a collation still needs COLLATE (rule 2)
        String columns = " FROM (VALUES ('a' COLLATE unicode, 'A' COLLATE unicode_ci)) t(u, ci)";
        assertThat(assertions.query(ci, "SELECT u" + columns + " ORDER BY CASE WHEN true THEN u ELSE ci END"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        assertThat(assertions.query(ci, "SELECT count(*)" + columns + " GROUP BY CASE WHEN true THEN u ELSE ci END"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
    }

    @Test
    public void testSessionCollationKeepsMapKeys()
    {
        Session ci = assertions.sessionBuilder().setCollation(Optional.of(collationRegistry().parseCollation("unicode_ci"))).build();
        // a map's keys are distinct under their own collation, which comparing, grouping, or
        // deduplicating maps keeps
        String maps = " FROM (VALUES MAP(ARRAY['a', 'A'], ARRAY[1, 2])) t(m)";
        assertThat(assertions.query(ci, "SELECT m = m, cardinality(m)" + maps))
                .matches("VALUES (true, BIGINT '2')");
        assertThat(assertions.query(ci, "SELECT count(*) FROM (SELECT m" + maps + " GROUP BY m)"))
                .matches("VALUES BIGINT '1'");
        assertThat(assertions.query(ci, "SELECT count(*) FROM (SELECT DISTINCT m" + maps + ")"))
                .matches("VALUES BIGINT '1'");
        assertThat(assertions.query(ci, "SELECT m = m FROM (VALUES MAP(ARRAY[ROW('a'), ROW('A')], ARRAY[1, 2])) t(m)"))
                .matches("VALUES true");
        // the values are compared under the SQL-session collation
        assertThat(assertions.query(ci, "SELECT MAP(ARRAY['k'], ARRAY['a']) = MAP(ARRAY['k'], ARRAY['A'])"))
                .matches("VALUES true");
    }

    @Test
    public void testSessionCollationUnsupportedComparisons()
    {
        Session ci = assertions.sessionBuilder().setCollation(Optional.of(collationRegistry().parseCollation("unicode_ci"))).build();
        // searching, trimming characters, and comparing a char compare code points, so another
        // SQL-session collation is not supported, unless an explicit collation decides
        assertThat(assertions.query(ci, "SELECT position('A' IN 'a')"))
                .failure().hasErrorCode(NOT_SUPPORTED).hasMessageContaining("cannot be compared under collation unicode_ci; use COLLATE ucs_basic");
        assertThat(assertions.query(ci, "SELECT position('A' COLLATE ucs_basic IN 'a')"))
                .matches("VALUES BIGINT '0'");
        // a function that compares one string by code point, such as counting distinct ones, too
        assertThat(assertions.query(ci, "SELECT cardinality(approx_set(x)) FROM (VALUES 'a', 'A') t(x)"))
                .failure().hasErrorCode(NOT_SUPPORTED).hasMessageContaining("use COLLATE ucs_basic");
        assertThat(assertions.query(ci, "SELECT cardinality(approx_set(x COLLATE ucs_basic)) FROM (VALUES 'a', 'A') t(x)"))
                .matches("VALUES BIGINT '2'");
        assertThat(assertions.query(ci, "SELECT trim(LEADING 'a' FROM 'AaX')"))
                .failure().hasErrorCode(NOT_SUPPORTED);
        assertThat(assertions.query(ci, "SELECT trim(LEADING 'a' COLLATE ucs_basic FROM 'AaX')"))
                .matches("VALUES CAST('AaX' AS varchar(3))");
        assertThat(assertions.query(ci, "SELECT CAST('a' AS char(1)) = CAST('A' AS char(1))"))
                .failure().hasErrorCode(NOT_SUPPORTED).hasMessageContaining("char");
        assertThat(assertions.query(ci, "SELECT c FROM (VALUES CAST('a' AS char(1))) t(c) GROUP BY c"))
                .failure().hasErrorCode(NOT_SUPPORTED);
        assertThat(assertions.query(ci, "SELECT CAST('a' AS char(1)) = 'A' COLLATE ucs_basic, length(CAST('a' AS char(1)))"))
                .matches("VALUES (false, BIGINT '1')");
        Session basic = assertions.sessionBuilder().setCollation(Optional.of(collationRegistry().parseCollation("ucs_basic"))).build();
        // a ucs_basic session collation compares code points even for collated columns, whose
        // results keep their collations
        String column = " FROM (SELECT 'AaX' COLLATE unicode_ci) t(x)";
        assertThat(assertions.query(basic, "SELECT position('a' IN x), x LIKE 'A%', x LIKE 'a%', COLLATION FOR (trim(LEADING 'A' FROM x))" + column))
                .matches("VALUES (BIGINT '2', true, false, varchar 'unicode_ci')");
        assertThat(assertions.query(basic, "SELECT position('A' IN 'a'), CAST('a' AS char(1)) = CAST('A' AS char(1))"))
                .matches("VALUES (BIGINT '0', false)");
        // DISTINCT compares the values it deduplicates, and not a separator the same in every row
        String data = " FROM (VALUES 'b', 'B', 'a') t(x)";
        assertThat(assertions.query(ci, "SELECT listagg(DISTINCT x COLLATE ucs_basic, ',') WITHIN GROUP (ORDER BY x COLLATE ucs_basic)" + data))
                .matches("VALUES varchar 'B,a,b'");
        // under the SQL-session collation, with the separator taking it
        assertThat(assertions.query(ci, "SELECT length(listagg(DISTINCT x, ',') WITHIN GROUP (ORDER BY x))" + data))
                .matches("VALUES BIGINT '3'");
        // a value computed from literals still varies by row
        assertThat(assertions.query(ci, "SELECT count(DISTINCT CASE WHEN b THEN 'a' ELSE 'A' END) FROM (VALUES true, false) t(b)"))
                .matches("VALUES BIGINT '1'");
        // a char is compared by code point at its own position, which an explicit collation of
        // another field does not decide, and a map's keys are not compared under the session
        // collation
        assertThat(assertions.query(ci, "SELECT ROW(CAST('a' AS char(1)), 'x' COLLATE ucs_basic) = ROW(CAST('A' AS char(1)), 'x')"))
                .failure().hasErrorCode(NOT_SUPPORTED);
        assertThat(assertions.query(ci, "SELECT MAP(ARRAY[CAST('a' AS char(1))], ARRAY['x']) = MAP(ARRAY[CAST('a' AS char(1))], ARRAY['X'])"))
                .matches("VALUES true");
    }

    @Test
    public void testSessionCollationOfDescribedStatement()
    {
        // a prepared statement is described in the SQL-session collation it was prepared in
        String query = "SELECT u = ci AS x FROM (VALUES ('a' COLLATE unicode, 'A' COLLATE unicode_ci)) t(u, ci) WHERE u = ?";
        Session preparedWith = assertions.sessionBuilder()
                .addPreparedStatement("q", new StoredPreparedStatement(query, Optional.of("unicode_ci")).format())
                .build();
        assertThat(assertions.execute(preparedWith, "DESCRIBE OUTPUT q").getRowCount()).isEqualTo(1);
        assertThat(assertions.execute(preparedWith, "DESCRIBE INPUT q").getRowCount()).isEqualTo(1);
        assertThat(assertions.query(preparedWith, "EXECUTE q USING 'A'"))
                .matches("VALUES true");
        Session preparedWithout = assertions.sessionBuilder()
                .setCollation(Optional.of(collationRegistry().parseCollation("unicode_ci")))
                .addPreparedStatement("q", query)
                .build();
        assertThat(assertions.query(preparedWithout, "DESCRIBE OUTPUT q"))
                .failure().hasErrorCode(COLLATION_MISMATCH);
        // a WITH SESSION clause is not applied when describing, so it may take parameters
        Session withSessionParameter = assertions.sessionBuilder()
                .addPreparedStatement("q", new StoredPreparedStatement("WITH SESSION query_max_run_time = ? SELECT ? AS x", Optional.of("unicode_ci")).format())
                .build();
        assertThat(assertions.execute(withSessionParameter, "DESCRIBE OUTPUT q").getRowCount()).isEqualTo(1);
        assertThat(assertions.query(withSessionParameter, "EXECUTE q USING '1h', 5"))
                .matches("VALUES 5");
    }

    @Test
    public void testSessionCollationOfPreparedStatement()
    {
        Session ci = assertions.sessionBuilder().setCollation(Optional.of(collationRegistry().parseCollation("unicode_ci"))).build();
        // a statement prepared without a SQL-session collation is executed without one
        Session preparedWithout = Session.builder(ci)
                .addPreparedStatement("q", "SELECT 'a' = 'A'")
                .build();
        assertThat(assertions.query(preparedWithout, "EXECUTE q"))
                .matches("VALUES false");
        // and one prepared with one is executed with it, whatever the current one
        Session preparedWith = assertions.sessionBuilder()
                .addPreparedStatement("q", new StoredPreparedStatement("SELECT 'a' = 'A'", Optional.of("unicode_ci")).format())
                .build();
        assertThat(assertions.query(preparedWith, "EXECUTE q"))
                .matches("VALUES true");
        Session preparedWithOther = Session.builder(ci)
                .addPreparedStatement("q", new StoredPreparedStatement("SELECT 'a' = 'A'", Optional.of("ucs_basic")).format())
                .build();
        assertThat(assertions.query(preparedWithOther, "EXECUTE q"))
                .matches("VALUES false");
        // the SQL-session collation is not a session property, so a WITH SESSION clause cannot set it
        assertThat(assertions.query("WITH SESSION session_collation = 'unicode_ci' SELECT 'a' = 'A'"))
                .failure().hasMessageContaining("session_collation");
        // a statement executed at once uses the SQL-session collation it is executed in
        assertThat(assertions.query(ci, "EXECUTE IMMEDIATE 'SELECT ''a'' = ''A'''"))
                .matches("VALUES true");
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

        // folds the array into the state, then returns the tag, which the state does not affect
        @ScalarFunction("tag_after_fold")
        @TypeParameter("T")
        @TypeParameter("S")
        @TypeParameter("R")
        @SqlType("R")
        public static Object tagAfterFold(
                @SqlType("array(T)") Block array,
                @SqlType("S") Object state,
                @SqlType("R") Object tag,
                @SqlType("function(S, T, S)") BinaryFunctionInterface fold)
        {
            return tag;
        }

        // folds the array into the state, and passes the tag with each element to a second lambda,
        // whose result it returns
        @ScalarFunction("review_tag")
        @TypeParameter("T")
        @TypeParameter("S")
        @TypeParameter("R")
        @SqlType("R")
        public static Object reviewTag(
                @SqlType("array(T)") Block array,
                @SqlType("S") Object state,
                @SqlType("R") Object tag,
                @SqlType("function(S, T, S)") BinaryFunctionInterface fold,
                @SqlType("function(R, T, R)") BinaryFunctionInterface review)
        {
            return tag;
        }

        // folds the array into each of two states, then returns the tag, which the states do not affect
        @ScalarFunction("tag_after_folds")
        @TypeParameter("T")
        @TypeParameter("S")
        @TypeParameter("R")
        @SqlType("R")
        public static Object tagAfterFolds(
                @SqlType("array(T)") Block array,
                @SqlType("S") Object first,
                @SqlType("S") Object second,
                @SqlType("R") Object tag,
                @SqlType("function(S, T, S)") BinaryFunctionInterface fold)
        {
            return tag;
        }

        // folds the array into the state; with the overload below, which takes no lambda and whose
        // state cannot be a string
        @ScalarFunction("fold_with")
        @TypeParameter("T")
        @TypeParameter("S")
        @SqlType("S")
        public static Object foldWith(
                @SqlType("array(T)") Block array,
                @SqlType("S") Object state,
                @SqlType("function(S, T, S)") BinaryFunctionInterface fold)
        {
            return state;
        }

        @ScalarFunction("fold_with")
        @TypeParameter("T")
        @SqlType(StandardTypes.BIGINT)
        public static long foldWithCount(
                @SqlType("array(T)") Block array,
                @SqlType(StandardTypes.BIGINT) long state,
                @SqlType(StandardTypes.BIGINT) long step)
        {
            return state;
        }

        @ScalarFunction("probe_ucs_basic")
        @LiteralParameters("x")
        @SqlType(StandardTypes.BIGINT)
        public static long probeUcsBasic(@SqlType("varchar(x) COLLATE ucs_basic") Slice value)
        {
            return value.length();
        }

        // declared over default-collation strings and over strings of any collation
        @ScalarFunction("probe_overloaded")
        @LiteralParameters("x")
        @SqlType(StandardTypes.VARCHAR)
        public static Slice probeOverloadedDefault(@SqlType("varchar(x)") Slice value)
        {
            return utf8Slice("default");
        }

        @ScalarFunction("probe_overloaded")
        @LiteralParameters("x")
        @CollationParameters("c")
        @SqlType(StandardTypes.VARCHAR)
        public static Slice probeOverloadedCollated(@SqlType("varchar(x) COLLATE c") Slice value)
        {
            return utf8Slice("collated");
        }

        // over two plain strings and over two strings of one collation
        @ScalarFunction("probe_pair")
        @LiteralParameters({"x", "y"})
        @SqlType(StandardTypes.VARCHAR)
        public static Slice probePairDefault(@SqlType("varchar(x)") Slice left, @SqlType("varchar(y)") Slice right)
        {
            return utf8Slice("default");
        }

        @ScalarFunction("probe_pair")
        @LiteralParameters({"x", "y"})
        @CollationParameters("k")
        @SqlType(StandardTypes.VARCHAR)
        public static Slice probePairCollated(@SqlType("varchar(x) COLLATE k") Slice left, @SqlType("varchar(y) COLLATE k") Slice right)
        {
            return utf8Slice("collated");
        }

        @ScalarFunction("probe_pair_collated_only")
        @LiteralParameters({"x", "y"})
        @CollationParameters("k")
        @SqlType(StandardTypes.VARCHAR)
        public static Slice probePairCollatedOnly(@SqlType("varchar(x) COLLATE k") Slice left, @SqlType("varchar(y) COLLATE k") Slice right)
        {
            return utf8Slice("collated");
        }

        // the same declarations, in the other order
        @ScalarFunction("probe_overloaded_reversed")
        @LiteralParameters("x")
        @CollationParameters("c")
        @SqlType(StandardTypes.VARCHAR)
        public static Slice probeOverloadedReversedCollated(@SqlType("varchar(x) COLLATE c") Slice value)
        {
            return utf8Slice("collated");
        }

        @ScalarFunction("probe_overloaded_reversed")
        @LiteralParameters("x")
        @SqlType(StandardTypes.VARCHAR)
        public static Slice probeOverloadedReversedDefault(@SqlType("varchar(x)") Slice value)
        {
            return utf8Slice("default");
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
