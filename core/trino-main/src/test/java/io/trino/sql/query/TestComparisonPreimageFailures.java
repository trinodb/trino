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
        assertFailsWithPreimages(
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

    @Test
    public void testDateToTimestamp()
    {
        assertFailsWithPreimages(
                "SELECT d FROM UNNEST(ARRAY[DATE '2020-01-01', DATE '1000000-01-01']) t(d) WHERE d = TIMESTAMP '2020-01-01 00:00:00'",
                "Date cannot be represented as timestamp");
    }

    @Test
    public void testTimestampToTimestampWithTimeZone()
    {
        assertFailsWithPreimages(
                "SELECT t FROM UNNEST(ARRAY[TIMESTAMP '2020-01-01 00:00:00.000', TIMESTAMP '100000-01-01 00:00:00.000']) u(t) WHERE t = TIMESTAMP '2020-01-01 00:00:00.000 UTC'",
                "Out of range for timestamp with time zone");
    }

    @Test
    public void testDateTruncBelowMinimum()
    {
        // The truncation overflows with an internal error rather than a user error
        assertThatThrownBy(() -> assertions.execute("SELECT t FROM UNNEST(ARRAY[TIMESTAMP '2020-01-01 00:00:00.000000', TIMESTAMP '-290308-12-21 19:59:05.224192']) u(t) WHERE date_trunc('year', t) = TIMESTAMP '2020-01-01 00:00:00.000000'"))
                .hasMessageContaining("overflow");
    }

    @Test
    public void testDateTruncOfDateBelowMinimum()
    {
        // The start of the year of the minimum date is below the minimum date, so the truncation fails whether its
        // result is projected or compared
        String dates = "UNNEST(ARRAY[DATE '2020-01-01', DATE '-5877641-06-23']) t(d)";
        assertFailsWithPreimages("SELECT date_trunc('year', d) FROM " + dates, "truncation falls below the minimum date");
        assertFailsWithPreimages("SELECT d FROM " + dates + " WHERE date_trunc('year', d) < DATE '2021-01-01'", "truncation falls below the minimum date");
        assertFailsWithPreimages("SELECT d FROM " + dates + " WHERE date_trunc('year', d) = DATE '2020-01-01'", "truncation falls below the minimum date");
    }

    @Test
    public void testArrayElementCast()
    {
        assertFailsWithPreimages(
                "SELECT a FROM UNNEST(ARRAY[ARRAY[DATE '2020-01-01'], ARRAY[DATE '1000000-01-01']]) t(a) WHERE CAST(a AS array(timestamp(0))) = ARRAY[TIMESTAMP '2020-01-01 00:00:00']",
                "Date cannot be represented as timestamp");
    }

    private void assertFailsWithPreimages(String query, String message)
    {
        assertThat(assertions.query(query))
                .failure()
                .hasMessageContaining(message);
    }

    @Test
    public void testDecimalScaleIncreaseWithoutPreimages()
    {
        Session withoutPreimages = Session.builder(assertions.getDefaultSession())
                .setSystemProperty(FUNCTION_PREIMAGES_ENABLED, "false")
                .build();
        assertThat(assertions.query(withoutPreimages, "SELECT d FROM (SELECT CAST(x AS decimal(5, 0)) d FROM UNNEST(ARRAY[1, 99999]) t(x)) WHERE CAST(d AS decimal(5, 2)) = 1.00"))
                .failure()
                .hasMessageContaining("Cannot cast DECIMAL(5, 0) '99999' to DECIMAL(5, 2)");
    }
}
