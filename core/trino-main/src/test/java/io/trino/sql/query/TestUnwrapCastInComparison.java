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
import io.trino.spi.type.TimeZoneKey;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.LEGACY_VARCHAR_TO_CHAR_COERCION;
import static java.lang.Math.max;
import static java.lang.String.format;
import static java.util.Arrays.asList;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestUnwrapCastInComparison
{
    private static final List<String> COMPARISON_OPERATORS = asList("=", "<>", ">=", ">", "<=", "<", "IS DISTINCT FROM");
    private static final DateTimeFormatter DATE_TIME_FORMAT = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss[.SSS]");

    private final QueryAssertions assertions = new QueryAssertions();

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testTinyint()
    {
        for (Number from : asList(null, Byte.MIN_VALUE, 0, 1, Byte.MAX_VALUE)) {
            String fromType = "TINYINT";
            for (String operator : COMPARISON_OPERATORS) {
                for (Number to : asList(null, Byte.MIN_VALUE - 1, Byte.MIN_VALUE, 0, 1, Byte.MAX_VALUE, Byte.MAX_VALUE + 1)) {
                    validate(operator, fromType, from, "SMALLINT", to);
                }

                for (Number to : asList(null, Byte.MIN_VALUE - 1, Byte.MIN_VALUE, 0, 1, Byte.MAX_VALUE, Byte.MAX_VALUE + 1)) {
                    validate(operator, fromType, from, "INTEGER", to);
                }

                for (Number to : asList(null, Byte.MIN_VALUE - 1, Byte.MIN_VALUE, 0, 1, Byte.MAX_VALUE, Byte.MAX_VALUE + 1)) {
                    validate(operator, fromType, from, "BIGINT", to);
                }

                for (Number to : asList(null, Byte.MIN_VALUE - 1, Byte.MIN_VALUE, 0, 1, Byte.MAX_VALUE, Byte.MAX_VALUE + 1)) {
                    validate(operator, fromType, from, "REAL", to);
                }

                for (Number to : asList(null, Byte.MIN_VALUE - 1, Byte.MIN_VALUE, 0, 1, Byte.MAX_VALUE, Byte.MAX_VALUE + 1)) {
                    validate(operator, fromType, from, "DOUBLE", to);
                }
            }

            for (Number to : asList(null, Byte.MIN_VALUE - 1, Byte.MIN_VALUE, 0, 1, Byte.MAX_VALUE, Byte.MAX_VALUE + 1)) {
                validateBetween(fromType, from, "SMALLINT", to, to);
                validateBetween(fromType, from, "INTEGER", to, to);
                validateBetween(fromType, from, "BIGINT", to, to);
                validateBetween(fromType, from, "REAL", to, to);
                validateBetween(fromType, from, "DOUBLE", to, to);
            }
            for (String toType : asList("SMALLINT", "INTEGER", "BIGINT", "REAL", "DOUBLE")) {
                validateBetweenBounds(fromType, from, toType);
                validateInLists(fromType, from, toType, asList(Byte.MIN_VALUE - 1, Byte.MIN_VALUE, 0, 1, Byte.MAX_VALUE, Byte.MAX_VALUE + 1));
            }
        }
    }

    @Test
    public void testSmallint()
    {
        for (Number from : asList(null, Short.MIN_VALUE, 0, 1, Short.MAX_VALUE)) {
            String fromType = "SMALLINT";
            for (String operator : COMPARISON_OPERATORS) {
                for (Number to : asList(null, Short.MIN_VALUE - 1, Short.MIN_VALUE, 0, 1, Short.MAX_VALUE, Short.MAX_VALUE + 1)) {
                    validate(operator, fromType, from, "INTEGER", to);
                }

                for (Number to : asList(null, Short.MIN_VALUE - 1, Short.MIN_VALUE, 0, 1, Short.MAX_VALUE, Short.MAX_VALUE + 1)) {
                    validate(operator, fromType, from, "BIGINT", to);
                }

                for (Number to : asList(null, Short.MIN_VALUE - 1, Short.MIN_VALUE, 0, 1, Short.MAX_VALUE, Short.MAX_VALUE + 1)) {
                    validate(operator, fromType, from, "REAL", to);
                }

                for (Number to : asList(null, Short.MIN_VALUE - 1, Short.MIN_VALUE, 0, 1, Short.MAX_VALUE, Short.MAX_VALUE + 1)) {
                    validate(operator, fromType, from, "DOUBLE", to);
                }
            }

            for (Number to : asList(null, Short.MIN_VALUE - 1, Short.MIN_VALUE, 0, 1, Short.MAX_VALUE, Short.MAX_VALUE + 1)) {
                validateBetween(fromType, from, "INTEGER", to, to);
                validateBetween(fromType, from, "BIGINT", to, to);
                validateBetween(fromType, from, "REAL", to, to);
                validateBetween(fromType, from, "DOUBLE", to, to);
            }
            for (String toType : asList("INTEGER", "BIGINT", "REAL", "DOUBLE")) {
                validateBetweenBounds(fromType, from, toType);
                validateInLists(fromType, from, toType, asList(Short.MIN_VALUE - 1, Short.MIN_VALUE, 0, 1, Short.MAX_VALUE, Short.MAX_VALUE + 1));
            }
        }
    }

    @Test
    public void testInteger()
    {
        for (Number from : asList(null, Integer.MIN_VALUE, 0, 1, Integer.MAX_VALUE)) {
            String fromType = "INTEGER";
            for (String operator : COMPARISON_OPERATORS) {
                for (Number to : asList(null, Integer.MIN_VALUE - 1L, Integer.MIN_VALUE, 0, 1, Integer.MAX_VALUE, Integer.MAX_VALUE + 1L)) {
                    validate(operator, fromType, from, "BIGINT", to);
                }

                for (Number to : asList(null, Integer.MIN_VALUE - 1L, Integer.MIN_VALUE, 0, 0.1, 0.9, 1, Integer.MAX_VALUE, Integer.MAX_VALUE + 1L)) {
                    validate(operator, fromType, from, "DOUBLE", to);
                }

                for (Number to : asList(null, Integer.MIN_VALUE - 1L, Integer.MIN_VALUE, (-1L << 23) + 1, 0, 0.1, 0.9, 1, (1L << 23) - 1, Integer.MAX_VALUE, Integer.MAX_VALUE + 1L)) {
                    validate(operator, fromType, from, "REAL", to);
                }
            }

            for (Number to : asList(null, Integer.MIN_VALUE - 1L, Integer.MIN_VALUE, 0, 1, Integer.MAX_VALUE, Integer.MAX_VALUE + 1L)) {
                validateBetween(fromType, from, "BIGINT", to, to);
            }
            for (Number to : asList(null, Integer.MIN_VALUE - 1L, Integer.MIN_VALUE, 0, 0.1, 0.9, 1, Integer.MAX_VALUE, Integer.MAX_VALUE + 1L)) {
                validateBetween(fromType, from, "DOUBLE", to, to);
            }
            for (Number to : asList(null, Integer.MIN_VALUE - 1L, Integer.MIN_VALUE, (-1L << 23) + 1, 0, 0.1, 0.9, 1, (1L << 23) - 1, Integer.MAX_VALUE, Integer.MAX_VALUE + 1L)) {
                validateBetween(fromType, from, "REAL", to, to);
            }
            for (String toType : asList("BIGINT", "DOUBLE", "REAL")) {
                validateBetweenBounds(fromType, from, toType);
                validateInLists(fromType, from, toType, asList(Integer.MIN_VALUE - 1L, Integer.MIN_VALUE, 0, 0.1, 1, Integer.MAX_VALUE, Integer.MAX_VALUE + 1L));
            }
        }
    }

    @Test
    public void testBigint()
    {
        for (Number from : asList(null, Long.MIN_VALUE, 0, 1, Long.MAX_VALUE)) {
            String fromType = "BIGINT";
            for (String operator : COMPARISON_OPERATORS) {
                for (Number to : asList(null, Long.MIN_VALUE, Long.MIN_VALUE + 1, (-1L << 53) + 1, 0, 0.1, 0.9, 1, (1L << 53) - 1, Long.MAX_VALUE - 1, Long.MAX_VALUE)) {
                    validate(operator, fromType, from, "DOUBLE", to);
                }

                for (Number to : asList(null, Long.MIN_VALUE, Long.MIN_VALUE + 1, (-1L << 23) + 1, 0, 0.1, 0.9, 1, (1L << 23) - 1, Long.MAX_VALUE - 1, Long.MAX_VALUE)) {
                    validate(operator, fromType, from, "REAL", to);
                }
            }

            for (Number to : asList(null, Long.MIN_VALUE, Long.MIN_VALUE + 1, (-1L << 53) + 1, 0, 0.1, 0.9, 1, (1L << 53) - 1, Long.MAX_VALUE - 1, Long.MAX_VALUE)) {
                validateBetween(fromType, from, "DOUBLE", to, to);
            }
            for (Number to : asList(null, Long.MIN_VALUE, Long.MIN_VALUE + 1, (-1L << 23) + 1, 0, 0.1, 0.9, 1, (1L << 23) - 1, Long.MAX_VALUE - 1, Long.MAX_VALUE)) {
                validateBetween(fromType, from, "REAL", to, to);
            }
            for (String toType : asList("DOUBLE", "REAL")) {
                validateBetweenBounds(fromType, from, toType);
                validateInLists(fromType, from, toType, asList(Long.MIN_VALUE, (-1L << 23) + 1, 0, 0.1, 1, (1L << 23) - 1, Long.MAX_VALUE));
            }
        }
    }

    @Test
    public void testReal()
    {
        String fromType = "REAL";
        String toType = "DOUBLE";

        for (String from : toLiteral(fromType, asList(null, Float.NEGATIVE_INFINITY, -Float.MAX_VALUE, 0, 0.1, 0.9, 1, Float.MAX_VALUE, Float.POSITIVE_INFINITY, Float.NaN))) {
            for (String operator : COMPARISON_OPERATORS) {
                for (String to : toLiteral(toType, asList(null, Double.NEGATIVE_INFINITY, Math.nextDown((double) -Float.MIN_VALUE), (double) -Float.MIN_VALUE, 0, 0.1, 0.9, 1, (double) Float.MAX_VALUE, Math.nextUp((double) Float.MAX_VALUE), Double.POSITIVE_INFINITY, Double.NaN))) {
                    validate(operator, fromType, from, toType, to);
                }
            }
            for (String to : toLiteral(toType, asList(null, Double.NEGATIVE_INFINITY, Math.nextDown((double) -Float.MIN_VALUE), (double) -Float.MIN_VALUE, 0, 0.1, 0.9, 1, (double) Float.MAX_VALUE, Math.nextUp((double) Float.MAX_VALUE), Double.POSITIVE_INFINITY, Double.NaN))) {
                validateBetween(fromType, from, toType, to, to);
            }
            validateBetweenBounds(fromType, from, toType);
            validateInLists(fromType, from, toType, toLiteral(toType, asList(Double.NEGATIVE_INFINITY, 0, 0.1, (double) Float.MAX_VALUE, Double.POSITIVE_INFINITY, Double.NaN)));
        }
    }

    @Test
    public void testDecimal()
    {
        // decimal(15) -> double
        List<String> values = ImmutableList.of("-999999999999999", "999999999999999");
        for (String from : values) {
            for (String operator : COMPARISON_OPERATORS) {
                for (String to : values) {
                    validate(operator, "DECIMAL(15, 0)", from, "DOUBLE", Double.valueOf(to));
                }
            }
            for (String to : values) {
                validateBetween("DECIMAL(15, 0)", from, "DOUBLE", Double.valueOf(to), Double.valueOf(to));
            }
            validateBetweenBounds("DECIMAL(15, 0)", from, "DOUBLE");
        }

        // decimal(16) -> double
        values = ImmutableList.of("-9999999999999999", "9999999999999999");
        for (String from : values) {
            for (String operator : COMPARISON_OPERATORS) {
                for (String to : values) {
                    validate(operator, "DECIMAL(16, 0)", from, "DOUBLE", Double.valueOf(to));
                }
            }
            for (String to : values) {
                validateBetween("DECIMAL(16, 0)", from, "DOUBLE", Double.valueOf(to), Double.valueOf(to));
            }
            validateBetweenBounds("DECIMAL(16, 0)", from, "DOUBLE");
        }

        // decimal(7) -> real
        values = ImmutableList.of("-999999", "999999");
        for (String from : values) {
            for (String operator : COMPARISON_OPERATORS) {
                for (String to : values) {
                    validate(operator, "DECIMAL(7, 0)", from, "REAL", Double.valueOf(to));
                }
            }
            for (String to : values) {
                validateBetween("DECIMAL(7, 0)", from, "REAL", Double.valueOf(to), Double.valueOf(to));
            }
            validateBetweenBounds("DECIMAL(7, 0)", from, "REAL");
        }

        // decimal(8) -> real
        values = ImmutableList.of("-9999999", "9999999");
        for (String from : values) {
            for (String operator : COMPARISON_OPERATORS) {
                for (String to : values) {
                    validate(operator, "DECIMAL(8, 0)", from, "REAL", Double.valueOf(to));
                }
            }
            for (String to : values) {
                validateBetween("DECIMAL(8, 0)", from, "REAL", Double.valueOf(to), Double.valueOf(to));
            }
            validateBetweenBounds("DECIMAL(8, 0)", from, "REAL");
        }
    }

    @Test
    public void testVarchar()
    {
        for (String from : asList(null, "''", "'a'", "'b'")) {
            for (String operator : COMPARISON_OPERATORS) {
                for (String to : asList(null, "''", "'a'", "'aa'", "'b'", "'bb'")) {
                    validate(operator, "VARCHAR(1)", from, "VARCHAR(2)", to);
                }
            }
            for (String to : asList(null, "''", "'a'", "'aa'", "'b'", "'bb'")) {
                validateBetween("VARCHAR(1)", from, "VARCHAR(2)", to, to);
            }
        }

        // type with no range
        for (String operator : COMPARISON_OPERATORS) {
            for (String to : asList("'" + "a".repeat(200) + "'", "'" + "b".repeat(200) + "'")) {
                validate(operator, "VARCHAR(200)", "'" + "a".repeat(200) + "'", "VARCHAR(300)", to);
            }
        }
        for (String to : asList("'" + "a".repeat(200) + "'", "'" + "b".repeat(200) + "'")) {
            validateBetween("VARCHAR(200)", "'" + "a".repeat(200) + "'", "VARCHAR(300)", to, to);
        }
    }

    @Test
    public void testVarcharToChar()
    {
        Session legacyCoercion = Session.builder(assertions.getDefaultSession())
                .setSystemProperty(LEGACY_VARCHAR_TO_CHAR_COERCION, "true")
                .build();

        List<String> values = asList(null, "''", "'ab'", "'ab '", "'ab' || chr(0)", "'abc'");
        // VARCHAR(2) is shorter than the char, VARCHAR(3) matches it, VARCHAR(5) makes the cast truncate
        for (String fromType : asList("VARCHAR(2)", "VARCHAR(3)", "VARCHAR(5)")) {
            // the column value must survive the cast to fromType, since the expected value is derived by casting it
            // to the target type directly
            List<String> sourceValues = fromType.equals("VARCHAR(2)")
                    ? asList(null, "''", "'a'", "'ab'", "'a '", "'a' || chr(0)")
                    : values;
            for (String from : sourceValues) {
                for (String operator : COMPARISON_OPERATORS) {
                    for (String to : values) {
                        validate(operator, fromType, from, "CHAR(3)", to);
                        validate(legacyCoercion, operator, fromType, from, "CHAR(3)", to);
                    }
                }
                for (String to : values) {
                    validateBetween(fromType, from, "CHAR(3)", to, to);
                    validateBetween(legacyCoercion, fromType, from, "CHAR(3)", to, to);
                }
            }
        }
    }

    @Test
    public void testCastDateToTimestampWithTimeZone()
    {
        // The values in this test are chosen for Pacific/Apia's DST changes
        Session session = Session.builder(assertions.getDefaultSession())
                .setTimeZoneKey(TimeZoneKey.getTimeZoneKey("Pacific/Apia"))
                .build();

        for (String operator : COMPARISON_OPERATORS) {
            validate(session, operator, "date", "DATE '2020-07-03'", "timestamp(3) with time zone", "TIMESTAMP '2020-07-03 00:00:00 Europe/Warsaw'");
            validate(session, operator, "date", "DATE '2020-07-03'", "timestamp(3) with time zone", "TIMESTAMP '2020-07-03 01:23:45 UTC'");
            validate(session, operator, "date", "DATE '2020-07-03'", "timestamp(6) with time zone", "TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'");
            validate(session, operator, "date", "DATE '2020-07-03'", "timestamp(6) with time zone", "TIMESTAMP '2020-07-03 01:23:45 UTC'");
            validate(session, operator, "date", "DATE '2020-07-03'", "timestamp(9) with time zone", "TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'");
            validate(session, operator, "date", "DATE '2020-07-03'", "timestamp(9) with time zone", "TIMESTAMP '2020-07-03 01:23:45 UTC'");
            validate(session, operator, "date", "DATE '2020-07-03'", "timestamp(12) with time zone", "TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'");
            validate(session, operator, "date", "DATE '2020-07-03'", "timestamp(12) with time zone", "TIMESTAMP '2020-07-03 01:23:45 UTC'");
        }

        List<LocalDateTime> toLocalDateTimes = asList(
                // julian->gregorian switch
                LocalDateTime.parse("1582-10-04T23:59:59.999999999"),
                LocalDateTime.parse("1582-10-05T00:00:00.000000000"),
                LocalDateTime.parse("1582-10-14T23:59:59.999999999"),
                LocalDateTime.parse("1582-10-15T00:00:00.000000000"),
                // 2017-09-24 02:59:00 Pacific/Apia is 2017-09-23T13:59:00Z
                LocalDateTime.parse("2017-04-01T13:59:59.999999999"),
                // 2017-09-24 04:00:00 Pacific/Apia is 2017-09-23T14:00:00Z
                // 2017-09-24 03:00:00 gets interpreted as 2017-09-23T14:00:00Z too
                LocalDateTime.parse("2017-04-01T14:00:00"),
                LocalDateTime.parse("2017-04-01T14:00:00.000000001"),
                LocalDateTime.parse("2017-04-01T14:00:00.000000002"),
                LocalDateTime.parse("2017-04-01T14:59:59.999999999"),
                LocalDateTime.parse("2017-04-01T15:00:00"),
                LocalDateTime.parse("2017-04-01T15:00:00.000000001"),
                LocalDateTime.parse("2017-04-01T15:00:00.000000002"));

        for (LocalDateTime toLocalDateTime : toLocalDateTimes) {
            for (int timestampPrecision : asList(0, 3, 6, 9, 12)) {
                for (String operator : COMPARISON_OPERATORS) {
                    validate(
                            session,
                            operator,
                            "date",
                            "DATE '2017-09-24'",
                            format("timestamp(%s) with time zone", timestampPrecision),
                            format("TIMESTAMP '%s'", DATE_TIME_FORMAT.format(toLocalDateTime)));
                }
            }
        }

        toLocalDateTimes = asList(
                // julian->gregorian switch
                LocalDateTime.parse("1582-10-04T23:59:59.999999999"),
                LocalDateTime.parse("1582-10-05T00:00:00.000000000"),
                LocalDateTime.parse("1582-10-14T23:59:59.999999999"),
                LocalDateTime.parse("1582-10-15T00:00:00.000000000"),
                // 2017-04-02 02:59:00 Pacific/Apia is 2017-04-01T12:59:00Z
                LocalDateTime.parse("2017-04-01T12:59:59.999999999"),
                // 2017-04-02 03:00:00 Pacific/Apia is 2017-04-01T13:00:00Z
                LocalDateTime.parse("2017-04-01T13:00:00"),
                LocalDateTime.parse("2017-04-01T13:00:00.000000001"),
                LocalDateTime.parse("2017-04-01T13:00:00.000000002"),
                LocalDateTime.parse("2017-04-01T13:59:59.999999999"),
                // [2017-04-01T14:00:00Z - 2017-04-01T15:00:00Z) range is not addressable with TIMESTAMP to TIMESTAMP WITH TIME ZONE cast in Pacific/Apia zone
                LocalDateTime.parse("2017-04-01T14:00:00"),
                LocalDateTime.parse("2017-04-01T14:00:00.000000001"),
                LocalDateTime.parse("2017-04-01T14:00:00.000000002"),
                LocalDateTime.parse("2017-04-01T14:59:59.999999999"),
                // 2017-04-02 04:00:00 Pacific/Apia is 2017-04-01T15:00:00Z
                LocalDateTime.parse("2017-04-01T15:00:00"),
                LocalDateTime.parse("2017-04-01T15:00:00.000000001"),
                LocalDateTime.parse("2017-04-01T15:00:00.000000002"));

        for (LocalDateTime toLocalDateTime : toLocalDateTimes) {
            for (int timestampPrecision : asList(0, 3, 6, 9, 12)) {
                for (String operator : COMPARISON_OPERATORS) {
                    validate(
                            session,
                            operator,
                            "date",
                            "DATE '2017-09-24'",
                            format("timestamp(%s) with time zone", timestampPrecision),
                            format("TIMESTAMP '%s'", DATE_TIME_FORMAT.format(toLocalDateTime)));
                }
            }
        }
    }

    @Test
    public void testCastTimestampToTimestampWithTimeZone()
    {
        // The values in this test are chosen for Pacific/Apia's DST changes
        Session session = Session.builder(assertions.getDefaultSession())
                .setTimeZoneKey(TimeZoneKey.getTimeZoneKey("Pacific/Apia"))
                .build();

        for (String operator : COMPARISON_OPERATORS) {
            validate(session, operator, "timestamp(3)", "TIMESTAMP '2020-07-03 01:23:45.123'", "timestamp(3) with time zone", "TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'");
            validate(session, operator, "timestamp(3)", "TIMESTAMP '2020-07-03 01:23:45.123'", "timestamp(3) with time zone", "TIMESTAMP '2020-07-03 01:23:45 UTC'");
            validate(session, operator, "timestamp(6)", "TIMESTAMP '2020-07-03 01:23:45.123456'", "timestamp(6) with time zone", "TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'");
            validate(session, operator, "timestamp(6)", "TIMESTAMP '2020-07-03 01:23:45.123456'", "timestamp(6) with time zone", "TIMESTAMP '2020-07-03 01:23:45 UTC'");
            validate(session, operator, "timestamp(9)", "TIMESTAMP '2020-07-03 01:23:45.123456789'", "timestamp(9) with time zone", "TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'");
            validate(session, operator, "timestamp(9)", "TIMESTAMP '2020-07-03 01:23:45.123456789'", "timestamp(9) with time zone", "TIMESTAMP '2020-07-03 01:23:45 UTC'");
            validate(session, operator, "timestamp(12)", "TIMESTAMP '2020-07-03 01:23:45.123456789123'", "timestamp(12) with time zone", "TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'");
            validate(session, operator, "timestamp(12)", "TIMESTAMP '2020-07-03 01:23:45.123456789123'", "timestamp(12) with time zone", "TIMESTAMP '2020-07-03 01:23:45 UTC'");
        }

        validateBetween(session, "timestamp(3)", "TIMESTAMP '2020-07-03 01:23:45.123'", "timestamp(3) with time zone", "TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'", "TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'");
        validateBetween(session, "timestamp(3)", "TIMESTAMP '2020-07-03 01:23:45.123'", "timestamp(3) with time zone", "TIMESTAMP '2020-07-03 01:23:45 UTC'", "TIMESTAMP '2020-07-03 01:23:45 UTC'");
        validateBetween(session, "timestamp(6)", "TIMESTAMP '2020-07-03 01:23:45.123456'", "timestamp(6) with time zone", "TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'", "TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'");
        validateBetween(session, "timestamp(6)", "TIMESTAMP '2020-07-03 01:23:45.123456'", "timestamp(6) with time zone", "TIMESTAMP '2020-07-03 01:23:45 UTC'", "TIMESTAMP '2020-07-03 01:23:45 UTC'");
        validateBetween(session, "timestamp(9)", "TIMESTAMP '2020-07-03 01:23:45.123456789'", "timestamp(9) with time zone", "TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'", "TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'");
        validateBetween(session, "timestamp(9)", "TIMESTAMP '2020-07-03 01:23:45.123456789'", "timestamp(9) with time zone", "TIMESTAMP '2020-07-03 01:23:45 UTC'", "TIMESTAMP '2020-07-03 01:23:45 UTC'");
        validateBetween(session, "timestamp(12)", "TIMESTAMP '2020-07-03 01:23:45.123456789123'", "timestamp(12) with time zone", "TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'", "TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'");
        validateBetween(session, "timestamp(12)", "TIMESTAMP '2020-07-03 01:23:45.123456789123'", "timestamp(12) with time zone", "TIMESTAMP '2020-07-03 01:23:45 UTC'", "TIMESTAMP '2020-07-03 01:23:45 UTC'");

        // DST forward change (2017-09-24 03:00 -> 2017-09-24 04:00)
        List<LocalTime> fromLocalTimes = asList(
                LocalTime.parse("02:59:59.999999999"),
                LocalTime.parse("03:00:00"),
                LocalTime.parse("03:00:00.000000001"),
                LocalTime.parse("03:00:00.000000002"),
                LocalTime.parse("03:59:59.999999999"),
                LocalTime.parse("04:00:00"),
                LocalTime.parse("04:00:00.000000001"),
                LocalTime.parse("04:00:00.000000002"));

        List<LocalTime> toLocalTimes = asList(
                // 2017-09-24 02:59:00 Pacific/Apia is 2017-09-23T13:59:00Z
                LocalTime.parse("13:59:59.999999999"),
                // 2017-09-24 04:00:00 Pacific/Apia is 2017-09-23T14:00:00Z
                // 2017-09-24 03:00:00 gets interpreted as 2017-09-23T14:00:00Z too
                LocalTime.parse("14:00:00"),
                LocalTime.parse("14:00:00.000000001"),
                LocalTime.parse("14:00:00.000000002"),
                LocalTime.parse("14:59:59.999999999"),
                LocalTime.parse("15:00:00"),
                LocalTime.parse("15:00:00.000000001"),
                LocalTime.parse("15:00:00.000000002"));

        for (LocalTime fromLocalTime : fromLocalTimes) {
            for (LocalTime toLocalTime : toLocalTimes) {
                for (int timestampPrecision : asList(0, 3, 6, 9, 12)) {
                    for (String operator : COMPARISON_OPERATORS) {
                        validate(
                                session,
                                operator,
                                format("timestamp(%s)", timestampPrecision),
                                format("TIMESTAMP '2017-09-24 %s'", fromLocalTime),
                                format("timestamp(%s) with time zone", max(9, timestampPrecision)),
                                format("TIMESTAMP '2017-04-01 %s Z'", toLocalTime));
                    }
                }
            }
        }

        // DST backward change (2017-04-02 04:00 -> 2017-04-02 03:00)
        fromLocalTimes = asList(
                LocalTime.parse("02:59:59.999999999"),
                LocalTime.parse("03:00:00"),
                LocalTime.parse("03:00:00.000000001"),
                LocalTime.parse("03:00:00.000000002"),
                LocalTime.parse("03:59:59.999999999"),
                LocalTime.parse("04:00:00"),
                LocalTime.parse("04:00:00.000000001"),
                LocalTime.parse("04:00:00.000000002"));

        toLocalTimes = asList(
                // 2017-04-02 02:59:00 Pacific/Apia is 2017-04-01T12:59:00Z
                LocalTime.parse("12:59:59.999999999"),
                // 2017-04-02 03:00:00 Pacific/Apia is 2017-04-01T13:00:00Z
                LocalTime.parse("13:00:00"),
                LocalTime.parse("13:00:00.000000001"),
                LocalTime.parse("13:00:00.000000002"),
                LocalTime.parse("13:59:59.999999999"),
                // [2017-04-01T14:00:00Z - 2017-04-01T15:00:00Z) range is not addressable with TIMESTAMP to TIMESTAMP WITH TIME ZONE cast in Pacific/Apia zone
                LocalTime.parse("14:00:00"),
                LocalTime.parse("14:00:00.000000001"),
                LocalTime.parse("14:00:00.000000002"),
                LocalTime.parse("14:59:59.999999999"),
                // 2017-04-02 04:00:00 Pacific/Apia is 2017-04-01T15:00:00Z
                LocalTime.parse("15:00:00"),
                LocalTime.parse("15:00:00.000000001"),
                LocalTime.parse("15:00:00.000000002"));

        for (LocalTime fromLocalTime : fromLocalTimes) {
            for (LocalTime toLocalTime : toLocalTimes) {
                for (int timestampPrecision : asList(0, 3, 6, 9, 12)) {
                    for (String operator : COMPARISON_OPERATORS) {
                        validate(
                                session,
                                operator,
                                format("timestamp(%s)", timestampPrecision),
                                format("TIMESTAMP '2017-09-24 %s'", fromLocalTime),
                                format("timestamp(%s) with time zone", max(9, timestampPrecision)),
                                format("TIMESTAMP '2017-04-01 %s Z'", toLocalTime));
                    }
                }
            }
        }
    }

    @Test
    public void testCastTimestampToTimestampWithTimeZoneReducingPrecision()
    {
        Session session = Session.builder(assertions.getDefaultSession())
                .setTimeZoneKey(TimeZoneKey.UTC_KEY)
                .build();

        // https://github.com/trinodb/trino/issues/30496
        assertThat(assertions.query(
                session,
                "SELECT count(*) FROM (VALUES CAST(TIMESTAMP '2020-07-03 01:23:45.123456500' AS timestamp(9))) t(v) " +
                        "WHERE CAST(v AS timestamp(6) with time zone) = TIMESTAMP '2020-07-03 01:23:45.123457 UTC'"))
                .matches("VALUES BIGINT '1'");

        for (String operator : COMPARISON_OPERATORS) {
            // rounds up to the compared value
            validate(session, operator, "timestamp(9)", "TIMESTAMP '2020-07-03 01:23:45.123456500'", "timestamp(6) with time zone", "TIMESTAMP '2020-07-03 01:23:45.123457 UTC'");
            // rounds down to the compared value
            validate(session, operator, "timestamp(9)", "TIMESTAMP '2020-07-03 01:23:45.123456499'", "timestamp(6) with time zone", "TIMESTAMP '2020-07-03 01:23:45.123456 UTC'");
            validate(session, operator, "timestamp(12)", "TIMESTAMP '2020-07-03 01:23:45.999999999999'", "timestamp(3) with time zone", "TIMESTAMP '2020-07-03 01:23:46.000 UTC'");
            validate(session, operator, "timestamp(6)", "TIMESTAMP '2020-07-03 01:23:45.500000'", "timestamp(0) with time zone", "TIMESTAMP '2020-07-03 01:23:46 UTC'");
        }

        validateBetween(session, "timestamp(9)", "TIMESTAMP '2020-07-03 01:23:45.123456500'", "timestamp(6) with time zone", "TIMESTAMP '2020-07-03 01:23:45.123457 UTC'", "TIMESTAMP '2020-07-03 01:23:45.123457 UTC'");
        validateBetween(session, "timestamp(6)", "TIMESTAMP '2020-07-03 01:23:45.500000'", "timestamp(0) with time zone", "TIMESTAMP '2020-07-03 01:23:46 UTC'", "TIMESTAMP '2020-07-03 01:23:47 UTC'");
    }

    @Test
    public void testMap()
    {
        String from = "MAP(ARRAY['foo', 'bar'], ARRAY[1, 2])";
        String to = "MAP(ARRAY['foo', 'bar'], ARRAY[bigint '1', bigint '3'])";
        for (String operator : asList("=", "!=", "<>", "IS DISTINCT FROM", "IS NOT DISTINCT FROM")) {
            validate(operator, "MAP(VARCHAR(3),INTEGER)", from, "MAP(VARCHAR(3),BIGINT)", to);
        }
    }

    @Test
    public void testRow()
    {
        String from = "ROW(MAP(ARRAY['foo', 'bar'], ARRAY[1, 2]))";
        String to = "ROW(MAP(ARRAY['foo', 'bar'], ARRAY[bigint '1', bigint '3']))";
        for (String operator : asList("=", "!=", "<>", "IS DISTINCT FROM", "IS NOT DISTINCT FROM")) {
            validate(operator, "ROW(MAP(VARCHAR(3),INTEGER))", from, "ROW(MAP(VARCHAR(3),BIGINT))", to);
        }
    }

    private void validate(String operator, String fromType, Object fromValue, String toType, Object toValue)
    {
        validate(assertions.getDefaultSession(), operator, fromType, fromValue, toType, toValue);
    }

    private void validate(Session session, String operator, String fromType, Object fromValue, String toType, Object toValue)
    {
        String query = format(
                "SELECT (CAST(v AS %s) %s CAST(%s AS %s)) " +
                        "IS NOT DISTINCT FROM " +
                        "(CAST(%s AS %s) %s CAST(%s AS %s)) " +
                        "FROM (VALUES CAST(ROW(%s) AS ROW(%s))) t(v)",
                toType,
                operator,
                toValue,
                toType,
                fromValue,
                toType,
                operator,
                toValue,
                toType,
                fromValue,
                fromType);

        boolean result = (boolean) assertions.execute(session, query)
                .getMaterializedRows()
                .get(0)
                .getField(0);

        assertThat(result)
                .as("Query evaluated to false: " + query)
                .isTrue();
    }

    private void validateBetween(String fromType, Object fromValue, String toType, Object minValue, Object maxValue)
    {
        validateBetween(assertions.getDefaultSession(), fromType, fromValue, toType, minValue, maxValue);
    }

    private void validateBetween(Session session, String fromType, Object fromValue, String toType, Object minValue, Object maxValue)
    {
        String query = format(
                "SELECT (CAST(v AS %s) BETWEEN CAST(%s AS %s) AND CAST(%s AS %s)) " +
                        "IS NOT DISTINCT FROM " +
                        "(CAST(%s AS %s) BETWEEN CAST(%s AS %s) AND CAST(%s AS %s)) " +
                        "FROM (VALUES CAST(%s AS %s)) t(v)",
                toType,
                minValue,
                toType,
                maxValue,
                toType,
                fromValue,
                toType,
                minValue,
                toType,
                maxValue,
                toType,
                fromValue,
                fromType);

        boolean result = (boolean) assertions.execute(session, query)
                .getMaterializedRows()
                .get(0)
                .getField(0);

        assertThat(result)
                .as("Query evaluated to false: " + query)
                .isTrue();
    }

    /// Exercises the pool on its own and with a null appended, so that lists both with and without a null
    /// item are covered at every length, and then every pair drawn from the pool and a null. A pair is the
    /// shortest list that reaches the IN rewrite at all -- a single-item IN is desugared into a comparison --
    /// and pairs cover the lists where both items are kept, where one is dropped, and where both are.
    private void validateInLists(String fromType, Object fromValue, String toType, List<?> toValues)
    {
        List<Object> withNull = new ArrayList<>(toValues);
        withNull.add(null);

        validateIn(fromType, fromValue, toType, toValues);
        validateIn(fromType, fromValue, toType, withNull);
        for (Object first : withNull) {
            for (Object second : withNull) {
                validateIn(fromType, fromValue, toType, asList(first, second));
            }
        }
    }

    private void validateIn(String fromType, Object fromValue, String toType, List<?> toValues)
    {
        validateIn(assertions.getDefaultSession(), fromType, fromValue, toType, toValues);
    }

    private void validateIn(Session session, String fromType, Object fromValue, String toType, List<?> toValues)
    {
        // A list whose items cover a continuous range is collapsed into a BETWEEN before the cast in an IN is
        // unwrapped, so the pools above are kept sparse.
        String list = toValues.stream()
                .map(toValue -> format("CAST(%s AS %s)", toValue, toType))
                .collect(joining(", "));

        String query = format(
                "SELECT (CAST(v AS %s) IN (%s)) " +
                        "IS NOT DISTINCT FROM " +
                        "(CAST(%s AS %s) IN (%s)) " +
                        "FROM (VALUES CAST(ROW(%s) AS ROW(%s))) t(v)",
                toType,
                list,
                fromValue,
                toType,
                list,
                fromValue,
                fromType);

        boolean result = (boolean) assertions.execute(session, query)
                .getMaterializedRows()
                .get(0)
                .getField(0);

        assertThat(result)
                .as("Query evaluated to false: " + query)
                .isTrue();
    }

    private void validateBetweenBounds(String fromType, Object fromValue, String toType)
    {
        // distinct, reversed, and single-null endpoints exercise independent endpoint rewriting and BETWEEN three-valued logic
        validateBetween(fromType, fromValue, toType, 0, 1);
        validateBetween(fromType, fromValue, toType, 1, 0);
        validateBetween(fromType, fromValue, toType, null, 1);
        validateBetween(fromType, fromValue, toType, 0, null);
    }

    @Test
    public void testUnwrapTimestampToDate()
    {
        for (String from : asList(
                null,
                "1981-06-21 23:59:59.999",
                "1981-06-22 00:00:00.000",
                "1981-06-22 00:00:00.001",
                "1981-06-22 23:59:59.999",
                "1981-06-23 00:00:00.000",
                "1981-06-23 00:00:00.001")) {
            String fromLiteral = from == null ? "NULL" : format("TIMESTAMP '%s'", from);
            for (String operator : COMPARISON_OPERATORS) {
                for (String to : asList(
                        null,
                        "1981-06-21",
                        "1981-06-22",
                        "1981-06-23")) {
                    String toLiteral = to == null ? "NULL" : format("DATE '%s'", to);
                    validate(operator, "timestamp(3)", fromLiteral, "date", toLiteral);
                    validateWithDateFunction(operator, "timestamp(3)", fromLiteral, toLiteral);
                }
            }

            // Each item unwraps to a range rather than an equality, so the IN becomes a disjunction.
            validateInLists("timestamp(3)", fromLiteral, "date", asList("DATE '1981-06-20'", "DATE '1981-06-22'", "DATE '1981-06-24'"));

            // Longer than the rule expands into a disjunction, so the IN is left alone.
            validateIn("timestamp(3)", fromLiteral, "date", IntStream.rangeClosed(1, 11)
                    .mapToObj(day -> format("DATE '1981-06-%02d'", 2 * day - 1))
                    .collect(toImmutableList()));
        }
    }

    private static final String BIGINT_TRY_CAST_VALUES =
            "(VALUES (BIGINT '-200'), (BIGINT '-128'), (BIGINT '5'), (BIGINT '127'), (BIGINT '200'), (CAST(NULL AS BIGINT))) t(v)";

    @Test
    public void testTryCastIntegral()
    {
        // Projection preserves 3-valued NULL for out-of-range inputs as well as NULL inputs
        assertThat(assertions.query(
                """
                SELECT
                    v,
                    TRY_CAST(v AS TINYINT) = TINYINT '5',
                    NOT (TRY_CAST(v AS TINYINT) = TINYINT '5'),
                    TRY_CAST(v AS TINYINT) IS NULL,
                    TRY_CAST(v AS TINYINT) IS NOT NULL,
                    TRY_CAST(v AS TINYINT) IS NOT DISTINCT FROM TINYINT '5'
                FROM """ + BIGINT_TRY_CAST_VALUES))
                .matches(
                        """
                        VALUES
                            (BIGINT '-200', CAST(NULL AS BOOLEAN), CAST(NULL AS BOOLEAN), TRUE, FALSE, FALSE),
                            (BIGINT '-128', FALSE, TRUE, FALSE, TRUE, FALSE),
                            (BIGINT '5', TRUE, FALSE, FALSE, TRUE, TRUE),
                            (BIGINT '127', FALSE, TRUE, FALSE, TRUE, FALSE),
                            (BIGINT '200', CAST(NULL AS BOOLEAN), CAST(NULL AS BOOLEAN), TRUE, FALSE, FALSE),
                            (CAST(NULL AS BIGINT), CAST(NULL AS BOOLEAN), CAST(NULL AS BOOLEAN), TRUE, FALSE, FALSE)
                        """);

        // Filter predicates over narrowing integral TRY_CAST (including Let + Case, IN, BETWEEN)
        assertThat(assertions.query("SELECT v FROM " + BIGINT_TRY_CAST_VALUES + " WHERE TRY_CAST(v AS TINYINT) = TINYINT '5'"))
                .matches("VALUES (BIGINT '5')");

        assertThat(assertions.query("SELECT v FROM " + BIGINT_TRY_CAST_VALUES + " WHERE NOT (TRY_CAST(v AS TINYINT) = TINYINT '5')"))
                .matches("VALUES (BIGINT '-128'), (BIGINT '127')");

        assertThat(assertions.query("SELECT v FROM " + BIGINT_TRY_CAST_VALUES + " WHERE TRY_CAST(v AS TINYINT) IS NULL"))
                .matches("VALUES (BIGINT '-200'), (BIGINT '200'), (CAST(NULL AS BIGINT))");

        assertThat(assertions.query("SELECT v FROM " + BIGINT_TRY_CAST_VALUES + " WHERE TRY_CAST(v AS TINYINT) IS NOT NULL"))
                .matches("VALUES (BIGINT '-128'), (BIGINT '5'), (BIGINT '127')");

        assertThat(assertions.query("SELECT v FROM " + BIGINT_TRY_CAST_VALUES + " WHERE TRY_CAST(v + 1 AS TINYINT) = TINYINT '6'"))
                .matches("VALUES (BIGINT '5')");

        assertThat(assertions.query("SELECT v FROM " + BIGINT_TRY_CAST_VALUES + " WHERE TRY_CAST(v AS TINYINT) IN (TINYINT '-128', TINYINT '5')"))
                .matches("VALUES (BIGINT '-128'), (BIGINT '5')");

        assertThat(assertions.query("SELECT v FROM " + BIGINT_TRY_CAST_VALUES + " WHERE TRY_CAST(v AS TINYINT) BETWEEN TINYINT '-128' AND TINYINT '10'"))
                .matches("VALUES (BIGINT '-128'), (BIGINT '5')");
    }

    @Test
    public void testTryCastDecimalAndVarchar()
    {
        // Decimal narrowing TRY_CAST
        assertThat(assertions.query(
                """
                SELECT
                    v,
                    TRY_CAST(v AS DECIMAL(5, 2)) = DECIMAL '12.30',
                    TRY_CAST(v AS DECIMAL(5, 2)) IS NULL
                FROM (VALUES (DECIMAL '-1000.0'), (DECIMAL '-999.9'), (DECIMAL '12.3'), (DECIMAL '999.9'), (DECIMAL '1000.0'), (CAST(NULL AS DECIMAL(6, 1)))) t(v)
                """))
                .matches(
                        """
                        VALUES
                            (DECIMAL '-1000.0', CAST(NULL AS BOOLEAN), TRUE),
                            (DECIMAL '-999.9', FALSE, FALSE),
                            (DECIMAL '12.3', TRUE, FALSE),
                            (DECIMAL '999.9', FALSE, FALSE),
                            (DECIMAL '1000.0', CAST(NULL AS BOOLEAN), TRUE),
                            (CAST(NULL AS DECIMAL(6, 1)), CAST(NULL AS BOOLEAN), TRUE)
                        """);

        // Conservative VARCHAR -> DATE TRY_CAST
        assertThat(assertions.query(
                "SELECT v FROM (VALUES ('2025-03-15'), ('2025-3-15'), ('2024-03-15'), ('not-a-date'), (NULL)) t(v) WHERE TRY_CAST(v AS DATE) = DATE '2025-03-15'"))
                .matches("VALUES ('2025-03-15'), ('2025-3-15')");
        assertThat(assertions.query(
                "SELECT v FROM (VALUES ('2025-03-15'), ('not-a-date'), (NULL)) t(v) WHERE TRY_CAST(v AS DATE) IS NULL"))
                .matches("VALUES ('not-a-date'), (NULL)");
    }

    private void validateWithDateFunction(String operator, String fromType, Object fromValue, Object toValue)
    {
        validateWithDateFunction(assertions.getDefaultSession(), operator, fromType, fromValue, toValue);
    }

    private void validateWithDateFunction(Session session, String operator, String fromType, Object fromValue, Object toValue)
    {
        String query = format(
                "SELECT (date(v) %s CAST(%s AS date)) " +
                        "IS NOT DISTINCT FROM " +
                        "(CAST(%s AS date) %s CAST(%s AS date)) " +
                        "FROM (VALUES CAST(%s AS %s)) t(v)",
                operator,
                toValue,
                fromValue,
                operator,
                toValue,
                fromValue,
                fromType);

        boolean result = (boolean) assertions.execute(session, query)
                .getMaterializedRows()
                .get(0)
                .getField(0);

        assertThat(result)
                .as("Query evaluated to false: " + query)
                .isTrue();
    }

    private static List<String> toLiteral(String type, List<Number> values)
    {
        return values.stream()
                .map(value -> value == null ? "NULL" : type + "'" + value + "'")
                .collect(toImmutableList());
    }
}
