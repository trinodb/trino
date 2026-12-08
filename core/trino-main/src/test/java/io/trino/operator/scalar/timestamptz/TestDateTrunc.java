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
package io.trino.operator.scalar.timestamptz;

import io.trino.sql.query.QueryAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;

import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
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
        assertions = new QueryAssertions();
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
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56 Asia/Kathmandu')")).matches("TIMESTAMP '2020-01-01 00:00:00 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56.1 Asia/Kathmandu')")).matches("TIMESTAMP '2020-01-01 00:00:00.0 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56.12 Asia/Kathmandu')")).matches("TIMESTAMP '2020-01-01 00:00:00.00 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56.123 Asia/Kathmandu')")).matches("TIMESTAMP '2020-01-01 00:00:00.000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56.1234 Asia/Kathmandu')")).matches("TIMESTAMP '2020-01-01 00:00:00.0000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56.12345 Asia/Kathmandu')")).matches("TIMESTAMP '2020-01-01 00:00:00.00000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56.123456 Asia/Kathmandu')")).matches("TIMESTAMP '2020-01-01 00:00:00.000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56.1234567 Asia/Kathmandu')")).matches("TIMESTAMP '2020-01-01 00:00:00.0000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56.12345678 Asia/Kathmandu')")).matches("TIMESTAMP '2020-01-01 00:00:00.00000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56.123456789 Asia/Kathmandu')")).matches("TIMESTAMP '2020-01-01 00:00:00.000000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56.1234567890 Asia/Kathmandu')")).matches("TIMESTAMP '2020-01-01 00:00:00.0000000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56.12345678901 Asia/Kathmandu')")).matches("TIMESTAMP '2020-01-01 00:00:00.00000000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '2020-05-10 12:34:56.123456789012 Asia/Kathmandu')")).matches("TIMESTAMP '2020-01-01 00:00:00.000000000000 Asia/Kathmandu'");
    }

    @Test
    public void testDateTruncQuarter()
    {
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56 Asia/Kathmandu')")).matches("TIMESTAMP '2020-04-01 00:00:00 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56.1 Asia/Kathmandu')")).matches("TIMESTAMP '2020-04-01 00:00:00.0 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56.12 Asia/Kathmandu')")).matches("TIMESTAMP '2020-04-01 00:00:00.00 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56.123 Asia/Kathmandu')")).matches("TIMESTAMP '2020-04-01 00:00:00.000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56.1234 Asia/Kathmandu')")).matches("TIMESTAMP '2020-04-01 00:00:00.0000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56.12345 Asia/Kathmandu')")).matches("TIMESTAMP '2020-04-01 00:00:00.00000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56.123456 Asia/Kathmandu')")).matches("TIMESTAMP '2020-04-01 00:00:00.000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56.1234567 Asia/Kathmandu')")).matches("TIMESTAMP '2020-04-01 00:00:00.0000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56.12345678 Asia/Kathmandu')")).matches("TIMESTAMP '2020-04-01 00:00:00.00000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56.123456789 Asia/Kathmandu')")).matches("TIMESTAMP '2020-04-01 00:00:00.000000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56.1234567890 Asia/Kathmandu')")).matches("TIMESTAMP '2020-04-01 00:00:00.0000000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56.12345678901 Asia/Kathmandu')")).matches("TIMESTAMP '2020-04-01 00:00:00.00000000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('quarter', TIMESTAMP '2020-05-10 12:34:56.123456789012 Asia/Kathmandu')")).matches("TIMESTAMP '2020-04-01 00:00:00.000000000000 Asia/Kathmandu'");
    }

    @Test
    public void testDateTruncMonth()
    {
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-01 00:00:00 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56.1 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-01 00:00:00.0 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56.12 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-01 00:00:00.00 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56.123 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-01 00:00:00.000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56.1234 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-01 00:00:00.0000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56.12345 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-01 00:00:00.00000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56.123456 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-01 00:00:00.000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56.1234567 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-01 00:00:00.0000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56.12345678 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-01 00:00:00.00000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56.123456789 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-01 00:00:00.000000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56.1234567890 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-01 00:00:00.0000000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56.12345678901 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-01 00:00:00.00000000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '2020-05-10 12:34:56.123456789012 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-01 00:00:00.000000000000 Asia/Kathmandu'");
    }

    @Test
    public void testDateTruncWeek()
    {
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-04 00:00:00 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56.1 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-04 00:00:00.0 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56.12 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-04 00:00:00.00 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56.123 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-04 00:00:00.000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56.1234 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-04 00:00:00.0000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56.12345 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-04 00:00:00.00000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56.123456 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-04 00:00:00.000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56.1234567 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-04 00:00:00.0000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56.12345678 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-04 00:00:00.00000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56.123456789 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-04 00:00:00.000000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56.1234567890 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-04 00:00:00.0000000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56.12345678901 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-04 00:00:00.00000000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '2020-05-10 12:34:56.123456789012 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-04 00:00:00.000000000000 Asia/Kathmandu'");
    }

    @Test
    public void testDateTruncDay()
    {
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 00:00:00 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56.1 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 00:00:00.0 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56.12 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 00:00:00.00 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56.123 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 00:00:00.000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56.1234 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 00:00:00.0000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56.12345 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 00:00:00.00000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56.123456 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 00:00:00.000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56.1234567 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 00:00:00.0000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56.12345678 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 00:00:00.00000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56.123456789 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 00:00:00.000000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56.1234567890 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 00:00:00.0000000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56.12345678901 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 00:00:00.00000000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2020-05-10 12:34:56.123456789012 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 00:00:00.000000000000 Asia/Kathmandu'");
    }

    @Test
    public void testDateTruncHour()
    {
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:00:00 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56.1 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:00:00.0 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56.12 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:00:00.00 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56.123 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:00:00.000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56.1234 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:00:00.0000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56.12345 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:00:00.00000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56.123456 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:00:00.000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56.1234567 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:00:00.0000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56.12345678 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:00:00.00000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56.123456789 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:00:00.000000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56.1234567890 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:00:00.0000000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56.12345678901 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:00:00.00000000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2020-05-10 12:34:56.123456789012 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:00:00.000000000000 Asia/Kathmandu'");
    }

    @Test
    public void testDateTruncMinute()
    {
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:00 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56.1 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:00.0 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56.12 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:00.00 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56.123 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:00.000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56.1234 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:00.0000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56.12345 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:00.00000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56.123456 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:00.000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56.1234567 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:00.0000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56.12345678 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:00.00000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56.123456789 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:00.000000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56.1234567890 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:00.0000000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56.12345678901 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:00.00000000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2020-05-10 12:34:56.123456789012 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:00.000000000000 Asia/Kathmandu'");
    }

    @Test
    public void testDateTruncSecond()
    {
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56.1 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56.0 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56.12 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56.00 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56.123 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56.000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56.1234 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56.0000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56.12345 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56.00000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56.123456 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56.000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56.1234567 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56.0000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56.12345678 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56.00000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56.123456789 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56.000000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56.1234567890 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56.0000000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56.12345678901 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56.00000000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2020-05-10 12:34:56.123456789012 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56.000000000000 Asia/Kathmandu'");
    }

    @Test
    public void testDateTruncMilliSecond()
    {
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56.1 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56.1 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56.12 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56.12 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56.123 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56.123 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56.1234 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56.1230 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56.12345 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56.12300 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56.123456 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56.123000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56.1234567 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56.1230000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56.12345678 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56.12300000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56.123456789 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56.123000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56.1234567890 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56.1230000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56.12345678901 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56.12300000000 Asia/Kathmandu'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2020-05-10 12:34:56.123456789012 Asia/Kathmandu')")).matches("TIMESTAMP '2020-05-10 12:34:56.123000000000 Asia/Kathmandu'");
    }

    @Test
    public void testDateTruncAmbiguousMidnight()
    {
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2025-11-02 10:00 America/Havana')")).matches("TIMESTAMP '2025-11-02 04:00 UTC' AT TIME ZONE 'America/Havana'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2025-11-02 10:00:00.123456 America/Havana')")).matches("TIMESTAMP '2025-11-02 04:00:00.000000 UTC' AT TIME ZONE 'America/Havana'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2025-11-02 05:30 UTC' AT TIME ZONE 'America/Havana')")).matches("TIMESTAMP '2025-11-02 04:00 UTC' AT TIME ZONE 'America/Havana'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2025-11-02 05:30:00.123456 UTC' AT TIME ZONE 'America/Havana')")).matches("TIMESTAMP '2025-11-02 04:00:00.000000 UTC' AT TIME ZONE 'America/Havana'");

        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2021-10-29 10:00 UTC' AT TIME ZONE 'Asia/Amman')")).matches("TIMESTAMP '2021-10-28 21:00 UTC' AT TIME ZONE 'Asia/Amman'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2021-10-29 10:00:00.123456 UTC' AT TIME ZONE 'Asia/Amman')")).matches("TIMESTAMP '2021-10-28 21:00:00.000000 UTC' AT TIME ZONE 'Asia/Amman'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2021-10-28 21:30 UTC' AT TIME ZONE 'Asia/Amman')")).matches("TIMESTAMP '2021-10-28 21:00 UTC' AT TIME ZONE 'Asia/Amman'");

        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '1978-10-01 10:00 UTC' AT TIME ZONE 'Africa/Tunis')")).matches("TIMESTAMP '1978-09-30 22:00 UTC' AT TIME ZONE 'Africa/Tunis'");
        assertThat(assertions.expression("date_trunc('month', TIMESTAMP '1978-10-01 10:00:00.123456 UTC' AT TIME ZONE 'Africa/Tunis')")).matches("TIMESTAMP '1978-09-30 22:00:00.000000 UTC' AT TIME ZONE 'Africa/Tunis'");
    }

    @Test
    public void testDateTruncRepeatedHour()
    {
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2025-11-02 05:30 UTC' AT TIME ZONE 'America/New_York')")).matches("TIMESTAMP '2025-11-02 05:00 UTC' AT TIME ZONE 'America/New_York'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2025-11-02 06:30 UTC' AT TIME ZONE 'America/New_York')")).matches("TIMESTAMP '2025-11-02 06:00 UTC' AT TIME ZONE 'America/New_York'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2025-11-02 06:30:15.123456 UTC' AT TIME ZONE 'America/New_York')")).matches("TIMESTAMP '2025-11-02 06:00:00.000000 UTC' AT TIME ZONE 'America/New_York'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2025-11-02 06:30:15 UTC' AT TIME ZONE 'America/New_York')")).matches("TIMESTAMP '2025-11-02 06:30:00 UTC' AT TIME ZONE 'America/New_York'");
        assertThat(assertions.expression("date_trunc('minute', TIMESTAMP '2025-11-02 06:30:15.123456 UTC' AT TIME ZONE 'America/New_York')")).matches("TIMESTAMP '2025-11-02 06:30:00.000000 UTC' AT TIME ZONE 'America/New_York'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2025-11-02 06:30:15.123 UTC' AT TIME ZONE 'America/New_York')")).matches("TIMESTAMP '2025-11-02 06:30:15.000 UTC' AT TIME ZONE 'America/New_York'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '2025-11-02 06:30:15.123456 UTC' AT TIME ZONE 'America/New_York')")).matches("TIMESTAMP '2025-11-02 06:30:15.000000 UTC' AT TIME ZONE 'America/New_York'");
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '2025-11-02 06:30:15.123456 UTC' AT TIME ZONE 'America/New_York')")).matches("TIMESTAMP '2025-11-02 06:30:15.123000 UTC' AT TIME ZONE 'America/New_York'");

        assertThat(assertions.expression("date_trunc('millisecond', ts) = ts")
                .binding("ts", "TIMESTAMP '2025-11-02 06:30:15.123000 UTC' AT TIME ZONE 'America/New_York'"))
                .matches("true");
    }

    @Test
    public void testDateTruncHourAcrossHalfHourOffsetChange()
    {
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2025-04-05 14:45 UTC' AT TIME ZONE 'Australia/Lord_Howe')")).matches("TIMESTAMP '2025-04-05 14:00 UTC' AT TIME ZONE 'Australia/Lord_Howe'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2025-04-05 15:15 UTC' AT TIME ZONE 'Australia/Lord_Howe')")).matches("TIMESTAMP '2025-04-05 15:00 UTC' AT TIME ZONE 'Australia/Lord_Howe'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2025-04-05 15:15:00.123456 UTC' AT TIME ZONE 'Australia/Lord_Howe')")).matches("TIMESTAMP '2025-04-05 15:00:00.000000 UTC' AT TIME ZONE 'Australia/Lord_Howe'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2025-04-05 15:45 UTC' AT TIME ZONE 'Australia/Lord_Howe')")).matches("TIMESTAMP '2025-04-05 15:30 UTC' AT TIME ZONE 'Australia/Lord_Howe'");

        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2025-10-05 02:45 Australia/Lord_Howe')")).matches("TIMESTAMP '2025-10-05 02:30 Australia/Lord_Howe'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2025-10-05 02:45:00.123456 Australia/Lord_Howe')")).matches("TIMESTAMP '2025-10-05 02:30:00.000000 Australia/Lord_Howe'");
    }

    @Test
    public void testDateTruncHourAfterGapNotOnHour()
    {
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2025-09-27 14:00 UTC' AT TIME ZONE 'Pacific/Chatham')")).matches("TIMESTAMP '2025-09-27 14:00 UTC' AT TIME ZONE 'Pacific/Chatham'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2025-09-27 14:05 UTC' AT TIME ZONE 'Pacific/Chatham')")).matches("TIMESTAMP '2025-09-27 14:00 UTC' AT TIME ZONE 'Pacific/Chatham'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2025-09-27 14:05:00.123456 UTC' AT TIME ZONE 'Pacific/Chatham')")).matches("TIMESTAMP '2025-09-27 14:00:00.000000 UTC' AT TIME ZONE 'Pacific/Chatham'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2025-09-27 14:30 UTC' AT TIME ZONE 'Pacific/Chatham')")).matches("TIMESTAMP '2025-09-27 14:15 UTC' AT TIME ZONE 'Pacific/Chatham'");
    }

    @Test
    public void testDateTruncRepeatedHourNotStartingOnHour()
    {
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2026-04-04 13:10 UTC' AT TIME ZONE 'Pacific/Chatham')")).matches("TIMESTAMP '2026-04-04 12:15 UTC' AT TIME ZONE 'Pacific/Chatham'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2026-04-04 13:50 UTC' AT TIME ZONE 'Pacific/Chatham')")).matches("TIMESTAMP '2026-04-04 13:15 UTC' AT TIME ZONE 'Pacific/Chatham'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2026-04-04 14:00 UTC' AT TIME ZONE 'Pacific/Chatham')")).matches("TIMESTAMP '2026-04-04 14:00 UTC' AT TIME ZONE 'Pacific/Chatham'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2026-04-04 14:10 UTC' AT TIME ZONE 'Pacific/Chatham')")).matches("TIMESTAMP '2026-04-04 14:00 UTC' AT TIME ZONE 'Pacific/Chatham'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2026-04-04 14:10:00.123456 UTC' AT TIME ZONE 'Pacific/Chatham')")).matches("TIMESTAMP '2026-04-04 14:00:00.000000 UTC' AT TIME ZONE 'Pacific/Chatham'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2026-04-04 14:20 UTC' AT TIME ZONE 'Pacific/Chatham')")).matches("TIMESTAMP '2026-04-04 14:15 UTC' AT TIME ZONE 'Pacific/Chatham'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '2026-04-04 15:00 UTC' AT TIME ZONE 'Pacific/Chatham')")).matches("TIMESTAMP '2026-04-04 14:15 UTC' AT TIME ZONE 'Pacific/Chatham'");
    }

    @Test
    public void testDateTruncSkippedMidnight()
    {
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2025-03-09 10:00 America/Havana')")).matches("TIMESTAMP '2025-03-09 01:00 America/Havana'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '2025-03-09 10:00:00.123456 America/Havana')")).matches("TIMESTAMP '2025-03-09 01:00:00.000000 America/Havana'");

        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '1919-03-31 04:30 UTC' AT TIME ZONE 'America/Toronto')")).matches("TIMESTAMP '1919-03-31 04:30 UTC' AT TIME ZONE 'America/Toronto'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '1919-03-31 04:40 UTC' AT TIME ZONE 'America/Toronto')")).matches("TIMESTAMP '1919-03-31 04:30 UTC' AT TIME ZONE 'America/Toronto'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '1919-03-31 05:10 UTC' AT TIME ZONE 'America/Toronto')")).matches("TIMESTAMP '1919-03-31 04:30 UTC' AT TIME ZONE 'America/Toronto'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '1919-03-31 05:10:00.123456 UTC' AT TIME ZONE 'America/Toronto')")).matches("TIMESTAMP '1919-03-31 04:30:00.000000 UTC' AT TIME ZONE 'America/Toronto'");
        assertThat(assertions.expression("date_trunc('week', TIMESTAMP '1919-03-31 15:00 UTC' AT TIME ZONE 'America/Toronto')")).matches("TIMESTAMP '1919-03-31 04:30 UTC' AT TIME ZONE 'America/Toronto'");
    }

    @Test
    public void testDateTruncJodaTransitionOneMillisecondEarly()
    {
        // Africa/Nairobi changed from +02:30 to +02:45 at 1936-12-31 24:00 local time, which is 21:30:00.000 UTC.
        // Joda cannot represent "Dec 31 24:00" in zone rules and uses 23:59:59.999, so it places the change at
        // 21:29:59.999 UTC. Since midnight was skipped, 1937 started when the offset changed, and date_trunc
        // returns the instant Joda reports. When Joda places the change correctly, the results end with 21:30:00.000 UTC.
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '1937-06-01 00:00:00.000 Africa/Nairobi')")).matches("TIMESTAMP '1936-12-31 21:29:59.999 UTC' AT TIME ZONE 'Africa/Nairobi'");
        assertThat(assertions.expression("date_trunc('year', TIMESTAMP '1937-06-01 00:00:00.000000 Africa/Nairobi')")).matches("TIMESTAMP '1936-12-31 21:29:59.999000 UTC' AT TIME ZONE 'Africa/Nairobi'");
        assertThat(assertions.expression("date_trunc('day', TIMESTAMP '1936-12-31 21:35:00.000 UTC' AT TIME ZONE 'Africa/Nairobi')")).matches("TIMESTAMP '1936-12-31 21:29:59.999 UTC' AT TIME ZONE 'Africa/Nairobi'");
        assertThat(assertions.expression("date_trunc('hour', TIMESTAMP '1936-12-31 21:35:00.000 UTC' AT TIME ZONE 'Africa/Nairobi')")).matches("TIMESTAMP '1936-12-31 21:29:59.999 UTC' AT TIME ZONE 'Africa/Nairobi'");
    }

    @Test
    public void testDateTruncBelowMinimumTimestamp()
    {
        assertThat(assertions.expression("date_trunc('millisecond', TIMESTAMP '-69387-04-22 03:45:15.123 UTC')")).matches("TIMESTAMP '-69387-04-22 03:45:15.123 UTC'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '-69387-04-22 03:45:15.123 UTC')")).matches("TIMESTAMP '-69387-04-22 03:45:15.000 UTC'");
        assertThat(assertions.expression("date_trunc('second', TIMESTAMP '-69387-04-22 03:45:15.123456 UTC')")).matches("TIMESTAMP '-69387-04-22 03:45:15.000000 UTC'");

        for (String unit : List.of("minute", "hour", "day", "week", "month", "quarter", "year")) {
            assertTrinoExceptionThrownBy(assertions.expression("date_trunc('%s', TIMESTAMP '-69387-04-22 03:45:15.123 UTC')".formatted(unit))::evaluate)
                    .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                    .hasMessage("Timestamp out of range");
            assertTrinoExceptionThrownBy(assertions.expression("date_trunc('%s', TIMESTAMP '-69387-04-22 03:45:15.123456 UTC')".formatted(unit))::evaluate)
                    .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                    .hasMessage("Timestamp out of range");
        }
    }
}
