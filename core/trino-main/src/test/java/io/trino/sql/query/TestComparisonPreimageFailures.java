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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static io.trino.SystemSessionProperties.ALLOW_UNSAFE_PUSHDOWN;
import static io.trino.SystemSessionProperties.FUNCTION_PREIMAGES_ENABLED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

/// A comparison over a function decides a row by the function's result alone, so when the
/// function fails on a row, the query must fail too. Rewriting the comparison must not replace
/// that failure with a result. `UNNEST` keeps the rows out of reach of constant folding.
@TestInstance(PER_CLASS)
public class TestComparisonPreimageFailures
{
    private final QueryAssertions assertions = new QueryAssertions();

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @ParameterizedTest
    @ValueSource(strings = {"= 1.00", "> 0.00", "< 2.00", "<> 1.00"})
    public void testDecimalScaleIncrease(String comparison)
    {
        assertFails(
                """
                SELECT d
                FROM (SELECT CAST(x AS decimal(5, 0)) d FROM UNNEST(ARRAY[1, 99999]) t(x))
                WHERE CAST(d AS decimal(5, 2)) %s
                """.formatted(comparison),
                "Cannot cast DECIMAL(5, 0) '99999' to DECIMAL(5, 2)");
    }

    @Test
    public void testUnsafePushdownKeepsFailures()
    {
        // Allowing unsafe pushdown only relaxes scan pruning through CAST(varchar AS date). It does not remove a cast
        // that may fail from a comparison, and it does not change the result of TRY.
        Session unsafePushdown = Session.builder(assertions.getDefaultSession())
                .setSystemProperty(ALLOW_UNSAFE_PUSHDOWN, "true")
                .build();
        String decimals = "SELECT CAST(x AS decimal(5, 0)) d FROM UNNEST(ARRAY[1, 99999]) t(x)";
        assertThat(assertions.query(unsafePushdown, "SELECT d FROM (%s) WHERE CAST(d AS decimal(5, 2)) = 1.00".formatted(decimals)))
                .failure()
                .hasMessageContaining("Cannot cast DECIMAL(5, 0) '99999' to DECIMAL(5, 2)");
        assertThat(assertions.query(unsafePushdown, "SELECT d, TRY(CAST(d AS decimal(5, 2)) = 1.00) FROM (%s)".formatted(decimals)))
                .matches("VALUES (CAST(1 AS decimal(5, 0)), true), (CAST(99999 AS decimal(5, 0)), NULL)");
        assertThat(assertions.query(unsafePushdown, "SELECT s FROM UNNEST(ARRAY['2020-01-01', 'bad']) t(s) WHERE CAST(s AS date) = DATE '2020-01-01'"))
                .failure()
                .hasMessageContaining("Value cannot be cast to date: bad");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "= DECIMAL '1.00000000000000000000'",
            "IS NOT DISTINCT FROM DECIMAL '1.00000000000000000000'",
            "IN (DECIMAL '1.00000000000000000000', DECIMAL '2.00000000000000000000')",
            "BETWEEN DECIMAL '0.50000000000000000000' AND DECIMAL '1.50000000000000000000'",
    })
    public void testImplicitDecimalCoercionAtMaximumPrecision(String comparison)
    {
        // The common type of decimal(38, 0) and decimal(38, 20) keeps the scale and has 18 integer digits, so the
        // implicit coercion of the column fails on a value with 19 digits
        assertFails(
                "SELECT d FROM UNNEST(ARRAY[CAST(1 AS decimal(38, 0)), CAST('1000000000000000000' AS decimal(38, 0))]) t(d) WHERE d " + comparison,
                "Cannot cast DECIMAL(38, 0) '1000000000000000000' to DECIMAL(38, 20)");
    }

    @Test
    public void testImplicitDecimalCoercionOfArrayElements()
    {
        assertFails(
                "SELECT a FROM UNNEST(ARRAY[ARRAY[CAST(1 AS decimal(38, 0))], ARRAY[CAST('1000000000000000000' AS decimal(38, 0))]]) t(a) WHERE a = ARRAY[DECIMAL '1.00000000000000000000']",
                "Cannot cast DECIMAL(38, 0) '1000000000000000000' to DECIMAL(38, 20)");
    }

    @Test
    public void testDateToTimestamp()
    {
        assertFails(
                "SELECT d FROM UNNEST(ARRAY[DATE '2020-01-01', DATE '1000000-01-01']) t(d) WHERE d = TIMESTAMP '2020-01-01 00:00:00'",
                "Date cannot be represented as timestamp");
    }

    @Test
    public void testTimestampToTimestampWithTimeZone()
    {
        assertFails(
                "SELECT t FROM UNNEST(ARRAY[TIMESTAMP '2020-01-01 00:00:00.000', TIMESTAMP '100000-01-01 00:00:00.000']) u(t) WHERE t = TIMESTAMP '2020-01-01 00:00:00.000 UTC'",
                "Out of range for timestamp with time zone");
    }

    @Test
    public void testFallibleCoercionNotMovedBelowJoin()
    {
        // The join removes the date that does not fit a timestamp, so the comparison above it never sees that date.
        // Moving the comparison below the join would evaluate the failing coercion on it. The comparison is against
        // another column, so no rule removes the coercion before the comparison is pushed down.
        String query =
                """
                SELECT t.d
                FROM UNNEST(ARRAY[DATE '2020-01-01', DATE '1000000-01-01'], ARRAY[TIMESTAMP '2020-01-01 00:00:00', TIMESTAMP '2020-01-01 00:00:00']) t(d, ts)
                JOIN (SELECT e FROM UNNEST(ARRAY[DATE '2020-01-01']) u(e)) u ON t.d = u.e
                WHERE CAST(t.d AS timestamp(6)) = ts
                """;
        assertThat(assertions.query(query)).matches("VALUES DATE '2020-01-01'");
        assertThat(assertions.query(withoutPreimages(), query)).matches("VALUES DATE '2020-01-01'");
    }

    @Test
    public void testDateTruncBelowMinimum()
    {
        // The truncation overflows with an internal error rather than a user error
        String query = "SELECT t FROM UNNEST(ARRAY[TIMESTAMP '2020-01-01 00:00:00.000000', TIMESTAMP '-290308-12-21 19:59:05.224192']) u(t) WHERE date_trunc('year', t) = TIMESTAMP '2020-01-01 00:00:00.000000'";
        assertThatThrownBy(() -> assertions.execute(query))
                .hasMessageContaining("overflow");
        assertThatThrownBy(() -> assertions.execute(withoutPreimages(), query))
                .hasMessageContaining("overflow");
    }

    @Test
    public void testDateTruncOfDateBelowMinimum()
    {
        // The start of the year of the minimum date is below the minimum date, so the truncation fails whether its
        // result is projected or compared
        String dates = "UNNEST(ARRAY[DATE '2020-01-01', DATE '-5877641-06-23']) t(d)";
        assertFails("SELECT date_trunc('year', d) FROM " + dates, "truncation falls below the minimum date");
        assertFails("SELECT d FROM " + dates + " WHERE date_trunc('year', d) < DATE '2021-01-01'", "truncation falls below the minimum date");
        assertFails("SELECT d FROM " + dates + " WHERE date_trunc('year', d) = DATE '2020-01-01'", "truncation falls below the minimum date");
    }

    @Test
    public void testArrayElementCast()
    {
        assertFails(
                "SELECT a FROM UNNEST(ARRAY[ARRAY[DATE '2020-01-01'], ARRAY[DATE '1000000-01-01']]) t(a) WHERE CAST(a AS array(timestamp(0))) = ARRAY[TIMESTAMP '2020-01-01 00:00:00']",
                "Date cannot be represented as timestamp");
    }

    @ParameterizedTest
    @ValueSource(strings = {"= BIGINT '2147483648'", "= BIGINT '100000000'", "= BIGINT '1000000000'", "> BIGINT '100000000'", "< BIGINT '-100000000'"})
    public void testYearBeyondType(String comparison)
    {
        // No value of the column satisfies the comparison, which matches no rows instead of failing to build its bounds
        for (String type : new String[] {"date", "timestamp(3)", "timestamp(6)", "timestamp(9)"}) {
            String query = "SELECT t FROM UNNEST(ARRAY[CAST('2020-01-01' AS %s)]) u(t) WHERE year(t) %s".formatted(type, comparison);
            assertThat(assertions.query(query)).returnsEmptyResult();
            assertThat(assertions.query(withoutPreimages(), query)).returnsEmptyResult();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "IS NOT DISTINCT FROM BIGINT '2147483648'",
            "= BIGINT '2147483648'",
            "<> BIGINT '2147483648'",
            "IN (BIGINT '2147483648', BIGINT '2147483649')",
            "BETWEEN BIGINT '2147483648' AND BIGINT '2147483649'",
            "BETWEEN BIGINT '-2147483649' AND BIGINT '2147483648'",
    })
    public void testFailingCastInput(String comparison)
    {
        // No integer satisfies the comparison, but the inner cast fails on 'bad', which decides the comparison
        assertFails(
                "SELECT s FROM UNNEST(ARRAY['1', 'bad']) t(s) WHERE CAST(CAST(s AS integer) AS bigint) " + comparison,
                "Cannot cast 'bad' to INT");
    }

    @Test
    public void testFailingDivisionInput()
    {
        // No integer is 2147483648, but dividing the minimum integer by -1 overflows, which decides the comparison
        assertFails(
                "SELECT i FROM UNNEST(ARRAY[1, -2147483648]) t(i) WHERE CAST(i / -1 AS bigint) = BIGINT '2147483648'",
                "integer division overflow");
    }

    /// Both the function preimages and the legacy unwrap rules must keep the failure
    private void assertFails(String query, String message)
    {
        assertThat(assertions.query(query))
                .failure()
                .hasMessageContaining(message);
        assertThat(assertions.query(withoutPreimages(), query))
                .failure()
                .hasMessageContaining(message);
    }

    private Session withoutPreimages()
    {
        return Session.builder(assertions.getDefaultSession())
                .setSystemProperty(FUNCTION_PREIMAGES_ENABLED, "false")
                .build();
    }
}
