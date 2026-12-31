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
package io.trino.operator.scalar.timestamp;

import io.trino.Session;
import io.trino.sql.query.QueryAssertions;
import io.trino.sql.query.QueryAssertions.QueryAssert;
import io.trino.testing.TestingSession;
import org.assertj.core.api.AssertProvider;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;
import java.util.stream.Stream;

import static io.trino.SystemSessionProperties.FUNCTION_PREIMAGES_ENABLED;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestDateTrunc
{
    private QueryAssertions assertions;

    @BeforeAll
    public void init()
    {
        Session session = testSessionBuilder()
                .setTimeZoneKey(TestingSession.DEFAULT_TIME_ZONE_KEY)
                .build();
        assertions = new QueryAssertions(session);
    }

    @AfterAll
    public void teardown()
    {
        assertions.close();
        assertions = null;
    }

    @Test
    public void testDateTruncYear()
    {
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56')")).matches("TIMESTAMP '2020-01-01 00:00:00'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56.1')")).matches("TIMESTAMP '2020-01-01 00:00:00.0'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56.12')")).matches("TIMESTAMP '2020-01-01 00:00:00.00'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56.123')")).matches("TIMESTAMP '2020-01-01 00:00:00.000'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56.1234')")).matches("TIMESTAMP '2020-01-01 00:00:00.0000'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56.12345')")).matches("TIMESTAMP '2020-01-01 00:00:00.00000'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56.123456')")).matches("TIMESTAMP '2020-01-01 00:00:00.000000'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56.1234567')")).matches("TIMESTAMP '2020-01-01 00:00:00.0000000'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56.12345678')")).matches("TIMESTAMP '2020-01-01 00:00:00.00000000'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56.123456789')")).matches("TIMESTAMP '2020-01-01 00:00:00.000000000'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56.1234567890')")).matches("TIMESTAMP '2020-01-01 00:00:00.0000000000'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56.12345678901')")).matches("TIMESTAMP '2020-01-01 00:00:00.00000000000'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56.123456789012')")).matches("TIMESTAMP '2020-01-01 00:00:00.000000000000'");
    }

    @Test
    public void testDateTruncQuarter()
    {
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56')")).matches("TIMESTAMP '2020-04-01 00:00:00'");
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56.1')")).matches("TIMESTAMP '2020-04-01 00:00:00.0'");
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56.12')")).matches("TIMESTAMP '2020-04-01 00:00:00.00'");
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56.123')")).matches("TIMESTAMP '2020-04-01 00:00:00.000'");
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56.1234')")).matches("TIMESTAMP '2020-04-01 00:00:00.0000'");
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56.12345')")).matches("TIMESTAMP '2020-04-01 00:00:00.00000'");
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56.123456')")).matches("TIMESTAMP '2020-04-01 00:00:00.000000'");
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56.1234567')")).matches("TIMESTAMP '2020-04-01 00:00:00.0000000'");
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56.12345678')")).matches("TIMESTAMP '2020-04-01 00:00:00.00000000'");
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56.123456789')")).matches("TIMESTAMP '2020-04-01 00:00:00.000000000'");
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56.1234567890')")).matches("TIMESTAMP '2020-04-01 00:00:00.0000000000'");
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56.12345678901')")).matches("TIMESTAMP '2020-04-01 00:00:00.00000000000'");
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56.123456789012')")).matches("TIMESTAMP '2020-04-01 00:00:00.000000000000'");
    }

    @Test
    public void testDateTruncMonth()
    {
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56')")).matches("TIMESTAMP '2020-05-01 00:00:00'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56.1')")).matches("TIMESTAMP '2020-05-01 00:00:00.0'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56.12')")).matches("TIMESTAMP '2020-05-01 00:00:00.00'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56.123')")).matches("TIMESTAMP '2020-05-01 00:00:00.000'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56.1234')")).matches("TIMESTAMP '2020-05-01 00:00:00.0000'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56.12345')")).matches("TIMESTAMP '2020-05-01 00:00:00.00000'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56.123456')")).matches("TIMESTAMP '2020-05-01 00:00:00.000000'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56.1234567')")).matches("TIMESTAMP '2020-05-01 00:00:00.0000000'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56.12345678')")).matches("TIMESTAMP '2020-05-01 00:00:00.00000000'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56.123456789')")).matches("TIMESTAMP '2020-05-01 00:00:00.000000000'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56.1234567890')")).matches("TIMESTAMP '2020-05-01 00:00:00.0000000000'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56.12345678901')")).matches("TIMESTAMP '2020-05-01 00:00:00.00000000000'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56.123456789012')")).matches("TIMESTAMP '2020-05-01 00:00:00.000000000000'");
    }

    @Test
    public void testDateTruncWeek()
    {
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56')")).matches("TIMESTAMP '2020-05-04 00:00:00'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56.1')")).matches("TIMESTAMP '2020-05-04 00:00:00.0'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56.12')")).matches("TIMESTAMP '2020-05-04 00:00:00.00'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56.123')")).matches("TIMESTAMP '2020-05-04 00:00:00.000'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56.1234')")).matches("TIMESTAMP '2020-05-04 00:00:00.0000'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56.12345')")).matches("TIMESTAMP '2020-05-04 00:00:00.00000'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56.123456')")).matches("TIMESTAMP '2020-05-04 00:00:00.000000'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56.1234567')")).matches("TIMESTAMP '2020-05-04 00:00:00.0000000'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56.12345678')")).matches("TIMESTAMP '2020-05-04 00:00:00.00000000'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56.123456789')")).matches("TIMESTAMP '2020-05-04 00:00:00.000000000'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56.1234567890')")).matches("TIMESTAMP '2020-05-04 00:00:00.0000000000'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56.12345678901')")).matches("TIMESTAMP '2020-05-04 00:00:00.00000000000'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56.123456789012')")).matches("TIMESTAMP '2020-05-04 00:00:00.000000000000'");
    }

    @Test
    public void testDateTruncDay()
    {
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56')")).matches("TIMESTAMP '2020-05-10 00:00:00'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56.1')")).matches("TIMESTAMP '2020-05-10 00:00:00.0'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56.12')")).matches("TIMESTAMP '2020-05-10 00:00:00.00'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56.123')")).matches("TIMESTAMP '2020-05-10 00:00:00.000'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56.1234')")).matches("TIMESTAMP '2020-05-10 00:00:00.0000'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56.12345')")).matches("TIMESTAMP '2020-05-10 00:00:00.00000'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56.123456')")).matches("TIMESTAMP '2020-05-10 00:00:00.000000'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56.1234567')")).matches("TIMESTAMP '2020-05-10 00:00:00.0000000'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56.12345678')")).matches("TIMESTAMP '2020-05-10 00:00:00.00000000'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56.123456789')")).matches("TIMESTAMP '2020-05-10 00:00:00.000000000'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56.1234567890')")).matches("TIMESTAMP '2020-05-10 00:00:00.0000000000'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56.12345678901')")).matches("TIMESTAMP '2020-05-10 00:00:00.00000000000'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56.123456789012')")).matches("TIMESTAMP '2020-05-10 00:00:00.000000000000'");
    }

    @Test
    public void testDateTruncHour()
    {
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56')")).matches("TIMESTAMP '2020-05-10 12:00:00'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56.1')")).matches("TIMESTAMP '2020-05-10 12:00:00.0'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56.12')")).matches("TIMESTAMP '2020-05-10 12:00:00.00'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56.123')")).matches("TIMESTAMP '2020-05-10 12:00:00.000'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56.1234')")).matches("TIMESTAMP '2020-05-10 12:00:00.0000'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56.12345')")).matches("TIMESTAMP '2020-05-10 12:00:00.00000'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56.123456')")).matches("TIMESTAMP '2020-05-10 12:00:00.000000'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56.1234567')")).matches("TIMESTAMP '2020-05-10 12:00:00.0000000'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56.12345678')")).matches("TIMESTAMP '2020-05-10 12:00:00.00000000'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56.123456789')")).matches("TIMESTAMP '2020-05-10 12:00:00.000000000'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56.1234567890')")).matches("TIMESTAMP '2020-05-10 12:00:00.0000000000'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56.12345678901')")).matches("TIMESTAMP '2020-05-10 12:00:00.00000000000'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56.123456789012')")).matches("TIMESTAMP '2020-05-10 12:00:00.000000000000'");
    }

    @Test
    public void testDateTruncMinute()
    {
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56')")).matches("TIMESTAMP '2020-05-10 12:34:00'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56.1')")).matches("TIMESTAMP '2020-05-10 12:34:00.0'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56.12')")).matches("TIMESTAMP '2020-05-10 12:34:00.00'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56.123')")).matches("TIMESTAMP '2020-05-10 12:34:00.000'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56.1234')")).matches("TIMESTAMP '2020-05-10 12:34:00.0000'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56.12345')")).matches("TIMESTAMP '2020-05-10 12:34:00.00000'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56.123456')")).matches("TIMESTAMP '2020-05-10 12:34:00.000000'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56.1234567')")).matches("TIMESTAMP '2020-05-10 12:34:00.0000000'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56.12345678')")).matches("TIMESTAMP '2020-05-10 12:34:00.00000000'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56.123456789')")).matches("TIMESTAMP '2020-05-10 12:34:00.000000000'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56.1234567890')")).matches("TIMESTAMP '2020-05-10 12:34:00.0000000000'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56.12345678901')")).matches("TIMESTAMP '2020-05-10 12:34:00.00000000000'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56.123456789012')")).matches("TIMESTAMP '2020-05-10 12:34:00.000000000000'");
    }

    @Test
    public void testDateTruncSecond()
    {
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56')")).matches("TIMESTAMP '2020-05-10 12:34:56'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56.1')")).matches("TIMESTAMP '2020-05-10 12:34:56.0'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56.12')")).matches("TIMESTAMP '2020-05-10 12:34:56.00'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56.123')")).matches("TIMESTAMP '2020-05-10 12:34:56.000'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56.1234')")).matches("TIMESTAMP '2020-05-10 12:34:56.0000'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56.12345')")).matches("TIMESTAMP '2020-05-10 12:34:56.00000'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56.123456')")).matches("TIMESTAMP '2020-05-10 12:34:56.000000'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56.1234567')")).matches("TIMESTAMP '2020-05-10 12:34:56.0000000'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56.12345678')")).matches("TIMESTAMP '2020-05-10 12:34:56.00000000'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56.123456789')")).matches("TIMESTAMP '2020-05-10 12:34:56.000000000'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56.1234567890')")).matches("TIMESTAMP '2020-05-10 12:34:56.0000000000'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56.12345678901')")).matches("TIMESTAMP '2020-05-10 12:34:56.00000000000'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56.123456789012')")).matches("TIMESTAMP '2020-05-10 12:34:56.000000000000'");
    }

    @Test
    public void testDateTruncMilliSecond()
    {
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56')")).matches("TIMESTAMP '2020-05-10 12:34:56'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56.1')")).matches("TIMESTAMP '2020-05-10 12:34:56.1'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56.12')")).matches("TIMESTAMP '2020-05-10 12:34:56.12'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56.123')")).matches("TIMESTAMP '2020-05-10 12:34:56.123'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56.1234')")).matches("TIMESTAMP '2020-05-10 12:34:56.1230'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56.12345')")).matches("TIMESTAMP '2020-05-10 12:34:56.12300'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56.123456')")).matches("TIMESTAMP '2020-05-10 12:34:56.123000'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56.1234567')")).matches("TIMESTAMP '2020-05-10 12:34:56.1230000'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56.12345678')")).matches("TIMESTAMP '2020-05-10 12:34:56.12300000'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56.123456789')")).matches("TIMESTAMP '2020-05-10 12:34:56.123000000'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56.1234567890')")).matches("TIMESTAMP '2020-05-10 12:34:56.1230000000'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56.12345678901')")).matches("TIMESTAMP '2020-05-10 12:34:56.12300000000'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56.123456789012')")).matches("TIMESTAMP '2020-05-10 12:34:56.123000000000'");
    }

    @Test
    public void testDateTruncBelowMinimumTimestamp()
    {
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '-290308-12-21 19:59:06.123')")).matches("TIMESTAMP '-290308-12-21 19:59:06.000'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '-290308-12-21 19:59:06.123456789')")).matches("TIMESTAMP '-290308-12-21 19:59:06.000000000'");

        for (String unit : List.of("minute", "hour", "day", "week", "month", "quarter", "year")) {
            assertDateTruncOutOfRange(unit, "TIMESTAMP '-290308-12-21 19:59:06'");
            assertDateTruncOutOfRange(unit, "TIMESTAMP '-290308-12-21 19:59:06.123456'");
            assertDateTruncOutOfRange(unit, "TIMESTAMP '-290308-12-21 19:59:06.123456789'");
        }
        for (String unit : List.of("millisecond", "second")) {
            assertDateTruncOutOfRange(unit, "TIMESTAMP '-290308-12-21 19:59:06.000192' - INTERVAL '0.776' SECOND");
            assertDateTruncOutOfRange(unit, "TIMESTAMP '-290308-12-21 19:59:06.000192000' - INTERVAL '0.776' SECOND");
        }
    }

    private void assertDateTruncOutOfRange(String unit, String timestamp)
    {
        assertTrinoExceptionThrownBy(assertions.expression("date_trunc('%s', %s)".formatted(unit, timestamp))::evaluate)
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessage("Timestamp out of range");
        assertTrinoExceptionThrownBy(assertions.expression("date_trunc('%s', a)".formatted(unit)).binding("a", timestamp)::evaluate)
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessage("Timestamp out of range");
    }

    @Test
    public void testDateTruncComparisonWithConstantTruncatedBelowMinimumTimestamp()
    {
        for (String fraction : List.of("", ".000000", ".000000000")) {
            for (String unit : List.of("hour", "day", "week", "month", "quarter", "year")) {
                String constant = "TIMESTAMP '-290308-12-21 19:59:06%s'".formatted(fraction);
                String values = "(VALUES TIMESTAMP '2020-05-10 12:34:56%s', TIMESTAMP '2021-05-10 12:34:56%1$s') t(a)".formatted(fraction);
                assertThat(assertions.query("SELECT count(*) FROM %s WHERE date_trunc('%s', a) > %s".formatted(values, unit, constant)))
                        .matches("VALUES BIGINT '2'");
                assertThat(assertions.query("SELECT count(*) FROM %s WHERE date_trunc('%s', a) <= %s".formatted(values, unit, constant)))
                        .matches("VALUES BIGINT '0'");
            }
        }
    }

    @Test
    public void testDateTruncComparisonNearTimestampRangeLimitsWithoutPreimages()
    {
        for (String fraction : List.of("", ".000000", ".000000000")) {
            for (String unit : List.of("month", "quarter", "year")) {
                assertThat(compareDateTruncWithoutPreimages(unit, "TIMESTAMP '294247-01-01 00:00:00%s'".formatted(fraction), "TIMESTAMP '2020-05-10 12:34:56%s', TIMESTAMP '294247-01-05 12:34:56%1$s', NULL".formatted(fraction)))
                        .matches("VALUES (false, true, true, true, false, false, true), (true, false, false, true, false, true, false), (NULL, NULL, NULL, NULL, NULL, NULL, true)");
                assertThat(compareDateTruncWithoutPreimages(unit, "TIMESTAMP '294247-01-02 00:00:00%s'".formatted(fraction), "TIMESTAMP '2020-05-10 12:34:56%s', TIMESTAMP '294247-01-05 12:34:56%1$s', NULL".formatted(fraction)))
                        .matches("VALUES (false, true, true, true, false, false, true), (false, true, true, true, false, false, true), (NULL, NULL, NULL, NULL, NULL, NULL, true)");
                assertThat(compareDateTruncWithoutPreimages(unit, "TIMESTAMP '-290308-12-21 19:59:06%s'".formatted(fraction), "TIMESTAMP '2020-05-10 12:34:56%s', NULL".formatted(fraction)))
                        .matches("VALUES (false, true, false, false, true, true, true), (NULL, NULL, NULL, NULL, NULL, NULL, true)");
            }
        }
    }

    @Test
    public void testDateTruncComparisonNearDateRangeLimitsWithoutPreimages()
    {
        assertThat(compareDateTruncWithoutPreimages("year", "DATE '5881580-01-01'", "DATE '2020-05-10', DATE '5881580-02-01', NULL"))
                .matches("VALUES (false, true, true, true, false, false, true), (true, false, false, true, false, true, false), (NULL, NULL, NULL, NULL, NULL, NULL, true)");
        assertThat(compareDateTruncWithoutPreimages("year", "DATE '5881580-01-02'", "DATE '2020-05-10', DATE '5881580-02-01', NULL"))
                .matches("VALUES (false, true, true, true, false, false, true), (false, true, true, true, false, false, true), (NULL, NULL, NULL, NULL, NULL, NULL, true)");
        assertThat(compareDateTruncWithoutPreimages("year", "DATE '-5877641-06-23'", "DATE '2020-05-10', NULL"))
                .matches("VALUES (false, true, false, false, true, true, true), (NULL, NULL, NULL, NULL, NULL, NULL, true)");
    }

    private AssertProvider<QueryAssert> compareDateTruncWithoutPreimages(String unit, String constant, String values)
    {
        Session session = Session.builder(assertions.getDefaultSession())
                .setSystemProperty(FUNCTION_PREIMAGES_ENABLED, "false")
                .build();
        String comparisons = Stream.of("=", "<>", "<", "<=", ">", ">=", "IS DISTINCT FROM")
                .map(operator -> "date_trunc('%s', a) %s %s".formatted(unit, operator, constant))
                .collect(joining(", "));
        return assertions.query(session, "SELECT %s FROM (VALUES %s) t(a)".formatted(comparisons, values));
    }
}
