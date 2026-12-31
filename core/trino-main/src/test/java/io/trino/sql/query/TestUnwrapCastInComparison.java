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
import static io.trino.SystemSessionProperties.FUNCTION_PREIMAGES_ENABLED;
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
        List<Number> toValues = asList(null, Byte.MIN_VALUE - 1, Byte.MIN_VALUE, 0, 1, Byte.MAX_VALUE, Byte.MAX_VALUE + 1);
        for (Number from : asList(null, Byte.MIN_VALUE, 0, 1, Byte.MAX_VALUE)) {
            String fromType = "TINYINT";
            for (String toType : asList("SMALLINT", "INTEGER", "BIGINT", "REAL", "DOUBLE")) {
                validateComparisons(fromType, from, toType, toValues);
                validateBetweenPoints(fromType, from, toType, toValues);
                validateBetweenBounds(fromType, from, toType);
                validateInLists(fromType, from, toType, asList(Byte.MIN_VALUE - 1, Byte.MIN_VALUE, 0, 1, Byte.MAX_VALUE, Byte.MAX_VALUE + 1));
            }
        }
    }

    @Test
    public void testSmallint()
    {
        List<Number> toValues = asList(null, Short.MIN_VALUE - 1, Short.MIN_VALUE, 0, 1, Short.MAX_VALUE, Short.MAX_VALUE + 1);
        for (Number from : asList(null, Short.MIN_VALUE, 0, 1, Short.MAX_VALUE)) {
            String fromType = "SMALLINT";
            for (String toType : asList("INTEGER", "BIGINT", "REAL", "DOUBLE")) {
                validateComparisons(fromType, from, toType, toValues);
                validateBetweenPoints(fromType, from, toType, toValues);
                validateBetweenBounds(fromType, from, toType);
                validateInLists(fromType, from, toType, asList(Short.MIN_VALUE - 1, Short.MIN_VALUE, 0, 1, Short.MAX_VALUE, Short.MAX_VALUE + 1));
            }
        }
    }

    @Test
    public void testInteger()
    {
        List<Number> bigintToValues = asList(null, Integer.MIN_VALUE - 1L, Integer.MIN_VALUE, 0, 1, Integer.MAX_VALUE, Integer.MAX_VALUE + 1L);
        List<Number> doubleToValues = asList(null, Integer.MIN_VALUE - 1L, Integer.MIN_VALUE, 0, 0.1, 0.9, 1, Integer.MAX_VALUE, Integer.MAX_VALUE + 1L);
        List<Number> realToValues = asList(null, Integer.MIN_VALUE - 1L, Integer.MIN_VALUE, (-1L << 23) + 1, 0, 0.1, 0.9, 1, (1L << 23) - 1, Integer.MAX_VALUE, Integer.MAX_VALUE + 1L);
        for (Number from : asList(null, Integer.MIN_VALUE, 0, 1, Integer.MAX_VALUE)) {
            String fromType = "INTEGER";
            validateComparisons(fromType, from, "BIGINT", bigintToValues);
            validateComparisons(fromType, from, "DOUBLE", doubleToValues);
            validateComparisons(fromType, from, "REAL", realToValues);

            validateBetweenPoints(fromType, from, "BIGINT", bigintToValues);
            validateBetweenPoints(fromType, from, "DOUBLE", doubleToValues);
            validateBetweenPoints(fromType, from, "REAL", realToValues);
            for (String toType : asList("BIGINT", "DOUBLE", "REAL")) {
                validateBetweenBounds(fromType, from, toType);
                validateInLists(fromType, from, toType, asList(Integer.MIN_VALUE - 1L, Integer.MIN_VALUE, 0, 0.1, 1, Integer.MAX_VALUE, Integer.MAX_VALUE + 1L));
            }
        }
    }

    @Test
    public void testBigint()
    {
        List<Number> doubleToValues = asList(null, Long.MIN_VALUE, Long.MIN_VALUE + 1, (-1L << 53) + 1, 0, 0.1, 0.9, 1, (1L << 53) - 1, Long.MAX_VALUE - 1, Long.MAX_VALUE);
        List<Number> realToValues = asList(null, Long.MIN_VALUE, Long.MIN_VALUE + 1, (-1L << 23) + 1, 0, 0.1, 0.9, 1, (1L << 23) - 1, Long.MAX_VALUE - 1, Long.MAX_VALUE);
        for (Number from : asList(null, Long.MIN_VALUE, 0, 1, Long.MAX_VALUE)) {
            String fromType = "BIGINT";
            validateComparisons(fromType, from, "DOUBLE", doubleToValues);
            validateComparisons(fromType, from, "REAL", realToValues);

            validateBetweenPoints(fromType, from, "DOUBLE", doubleToValues);
            validateBetweenPoints(fromType, from, "REAL", realToValues);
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
        List<String> toValues = toLiteral(toType, asList(null, Double.NEGATIVE_INFINITY, Math.nextDown((double) -Float.MIN_VALUE), (double) -Float.MIN_VALUE, 0, 0.1, 0.9, 1, (double) Float.MAX_VALUE, Math.nextUp((double) Float.MAX_VALUE), Double.POSITIVE_INFINITY, Double.NaN));

        for (String from : toLiteral(fromType, asList(null, Float.NEGATIVE_INFINITY, -Float.MAX_VALUE, 0, 0.1, 0.9, 1, Float.MAX_VALUE, Float.POSITIVE_INFINITY, Float.NaN))) {
            validateComparisons(fromType, from, toType, toValues);
            validateBetweenPoints(fromType, from, toType, toValues);
            validateBetweenBounds(fromType, from, toType);
            validateInLists(fromType, from, toType, toLiteral(toType, asList(Double.NEGATIVE_INFINITY, 0, 0.1, (double) Float.MAX_VALUE, Double.POSITIVE_INFINITY, Double.NaN)));
        }
    }

    @Test
    public void testDecimal()
    {
        // decimal(15) -> double
        List<String> values = ImmutableList.of("-999999999999999", "999999999999999");
        List<Double> doubleValues = values.stream().map(Double::valueOf).collect(toImmutableList());
        for (String from : values) {
            validateComparisons("DECIMAL(15, 0)", from, "DOUBLE", doubleValues);
            validateBetweenPoints("DECIMAL(15, 0)", from, "DOUBLE", doubleValues);
            validateBetweenBounds("DECIMAL(15, 0)", from, "DOUBLE");
        }

        // decimal(16) -> double
        values = ImmutableList.of("-9999999999999999", "9999999999999999");
        doubleValues = values.stream().map(Double::valueOf).collect(toImmutableList());
        for (String from : values) {
            validateComparisons("DECIMAL(16, 0)", from, "DOUBLE", doubleValues);
            validateBetweenPoints("DECIMAL(16, 0)", from, "DOUBLE", doubleValues);
            validateBetweenBounds("DECIMAL(16, 0)", from, "DOUBLE");
        }

        // decimal(7) -> real
        values = ImmutableList.of("-999999", "999999");
        doubleValues = values.stream().map(Double::valueOf).collect(toImmutableList());
        for (String from : values) {
            validateComparisons("DECIMAL(7, 0)", from, "REAL", doubleValues);
            validateBetweenPoints("DECIMAL(7, 0)", from, "REAL", doubleValues);
            validateBetweenBounds("DECIMAL(7, 0)", from, "REAL");
        }

        // decimal(8) -> real
        values = ImmutableList.of("-9999999", "9999999");
        doubleValues = values.stream().map(Double::valueOf).collect(toImmutableList());
        for (String from : values) {
            validateComparisons("DECIMAL(8, 0)", from, "REAL", doubleValues);
            validateBetweenPoints("DECIMAL(8, 0)", from, "REAL", doubleValues);
            validateBetweenBounds("DECIMAL(8, 0)", from, "REAL");
        }
    }

    @Test
    public void testVarchar()
    {
        List<String> toValues = asList(null, "''", "'a'", "'aa'", "'b'", "'bb'");
        for (String from : asList(null, "''", "'a'", "'b'")) {
            validateComparisons("VARCHAR(1)", from, "VARCHAR(2)", toValues);
            validateBetweenPoints("VARCHAR(1)", from, "VARCHAR(2)", toValues);
        }

        // type with no range
        List<String> longToValues = asList("'" + "a".repeat(200) + "'", "'" + "b".repeat(200) + "'");
        validateComparisons("VARCHAR(200)", "'" + "a".repeat(200) + "'", "VARCHAR(300)", longToValues);
        validateBetweenPoints("VARCHAR(200)", "'" + "a".repeat(200) + "'", "VARCHAR(300)", longToValues);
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
                validateComparisons(fromType, from, "CHAR(3)", values);
                validateComparisons(legacyCoercion, fromType, from, "CHAR(3)", values);
                validateBetweenPoints(fromType, from, "CHAR(3)", values);
                validateBetweenPoints(legacyCoercion, fromType, from, "CHAR(3)", values);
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

        validateComparisons(session, "date", "DATE '2020-07-03'", "timestamp(3) with time zone", asList("TIMESTAMP '2020-07-03 00:00:00 Europe/Warsaw'", "TIMESTAMP '2020-07-03 01:23:45 UTC'"));
        validateComparisons(session, "date", "DATE '2020-07-03'", "timestamp(6) with time zone", asList("TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'", "TIMESTAMP '2020-07-03 01:23:45 UTC'"));
        validateComparisons(session, "date", "DATE '2020-07-03'", "timestamp(9) with time zone", asList("TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'", "TIMESTAMP '2020-07-03 01:23:45 UTC'"));
        validateComparisons(session, "date", "DATE '2020-07-03'", "timestamp(12) with time zone", asList("TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'", "TIMESTAMP '2020-07-03 01:23:45 UTC'"));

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

        List<String> toLiterals = toLocalDateTimes.stream()
                .map(toLocalDateTime -> format("TIMESTAMP '%s'", DATE_TIME_FORMAT.format(toLocalDateTime)))
                .collect(toImmutableList());
        for (int timestampPrecision : asList(0, 3, 6, 9, 12)) {
            validateComparisons(
                    session,
                    "date",
                    "DATE '2017-09-24'",
                    format("timestamp(%s) with time zone", timestampPrecision),
                    toLiterals);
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

        toLiterals = toLocalDateTimes.stream()
                .map(toLocalDateTime -> format("TIMESTAMP '%s'", DATE_TIME_FORMAT.format(toLocalDateTime)))
                .collect(toImmutableList());
        for (int timestampPrecision : asList(0, 3, 6, 9, 12)) {
            validateComparisons(
                    session,
                    "date",
                    "DATE '2017-09-24'",
                    format("timestamp(%s) with time zone", timestampPrecision),
                    toLiterals);
        }
    }

    @Test
    public void testCastTimestampToTimestampWithTimeZone()
    {
        // The values in this test are chosen for Pacific/Apia's DST changes
        Session session = Session.builder(assertions.getDefaultSession())
                .setTimeZoneKey(TimeZoneKey.getTimeZoneKey("Pacific/Apia"))
                .build();

        validateComparisons(session, "timestamp(3)", "TIMESTAMP '2020-07-03 01:23:45.123'", "timestamp(3) with time zone", asList("TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'", "TIMESTAMP '2020-07-03 01:23:45 UTC'"));
        validateComparisons(session, "timestamp(6)", "TIMESTAMP '2020-07-03 01:23:45.123456'", "timestamp(6) with time zone", asList("TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'", "TIMESTAMP '2020-07-03 01:23:45 UTC'"));
        validateComparisons(session, "timestamp(9)", "TIMESTAMP '2020-07-03 01:23:45.123456789'", "timestamp(9) with time zone", asList("TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'", "TIMESTAMP '2020-07-03 01:23:45 UTC'"));
        validateComparisons(session, "timestamp(12)", "TIMESTAMP '2020-07-03 01:23:45.123456789123'", "timestamp(12) with time zone", asList("TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'", "TIMESTAMP '2020-07-03 01:23:45 UTC'"));

        validateBetweenPoints(session, "timestamp(3)", "TIMESTAMP '2020-07-03 01:23:45.123'", "timestamp(3) with time zone", asList("TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'", "TIMESTAMP '2020-07-03 01:23:45 UTC'"));
        validateBetweenPoints(session, "timestamp(6)", "TIMESTAMP '2020-07-03 01:23:45.123456'", "timestamp(6) with time zone", asList("TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'", "TIMESTAMP '2020-07-03 01:23:45 UTC'"));
        validateBetweenPoints(session, "timestamp(9)", "TIMESTAMP '2020-07-03 01:23:45.123456789'", "timestamp(9) with time zone", asList("TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'", "TIMESTAMP '2020-07-03 01:23:45 UTC'"));
        validateBetweenPoints(session, "timestamp(12)", "TIMESTAMP '2020-07-03 01:23:45.123456789123'", "timestamp(12) with time zone", asList("TIMESTAMP '2020-07-03 01:23:45 Europe/Warsaw'", "TIMESTAMP '2020-07-03 01:23:45 UTC'"));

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

        List<String> toLiterals = toLocalTimes.stream()
                .map(toLocalTime -> format("TIMESTAMP '2017-04-01 %s Z'", toLocalTime))
                .collect(toImmutableList());
        for (LocalTime fromLocalTime : fromLocalTimes) {
            for (int timestampPrecision : asList(0, 3, 6, 9, 12)) {
                validateComparisons(
                        session,
                        format("timestamp(%s)", timestampPrecision),
                        format("TIMESTAMP '2017-09-24 %s'", fromLocalTime),
                        format("timestamp(%s) with time zone", max(9, timestampPrecision)),
                        toLiterals);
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

        toLiterals = toLocalTimes.stream()
                .map(toLocalTime -> format("TIMESTAMP '2017-04-01 %s Z'", toLocalTime))
                .collect(toImmutableList());
        for (LocalTime fromLocalTime : fromLocalTimes) {
            for (int timestampPrecision : asList(0, 3, 6, 9, 12)) {
                validateComparisons(
                        session,
                        format("timestamp(%s)", timestampPrecision),
                        format("TIMESTAMP '2017-09-24 %s'", fromLocalTime),
                        format("timestamp(%s) with time zone", max(9, timestampPrecision)),
                        toLiterals);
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

        // rounds up to the compared value
        validateComparisons(session, "timestamp(9)", "TIMESTAMP '2020-07-03 01:23:45.123456500'", "timestamp(6) with time zone", List.of("TIMESTAMP '2020-07-03 01:23:45.123457 UTC'"));
        // rounds down to the compared value
        validateComparisons(session, "timestamp(9)", "TIMESTAMP '2020-07-03 01:23:45.123456499'", "timestamp(6) with time zone", List.of("TIMESTAMP '2020-07-03 01:23:45.123456 UTC'"));
        validateComparisons(session, "timestamp(12)", "TIMESTAMP '2020-07-03 01:23:45.999999999999'", "timestamp(3) with time zone", List.of("TIMESTAMP '2020-07-03 01:23:46.000 UTC'"));
        validateComparisons(session, "timestamp(6)", "TIMESTAMP '2020-07-03 01:23:45.500000'", "timestamp(0) with time zone", List.of("TIMESTAMP '2020-07-03 01:23:46 UTC'"));

        validateBetween(session, "timestamp(9)", "TIMESTAMP '2020-07-03 01:23:45.123456500'", "timestamp(6) with time zone", "TIMESTAMP '2020-07-03 01:23:45.123457 UTC'", "TIMESTAMP '2020-07-03 01:23:45.123457 UTC'");
        validateBetween(session, "timestamp(6)", "TIMESTAMP '2020-07-03 01:23:45.500000'", "timestamp(0) with time zone", "TIMESTAMP '2020-07-03 01:23:46 UTC'", "TIMESTAMP '2020-07-03 01:23:47 UTC'");
    }

    @Test
    public void testMap()
    {
        String from = "MAP(ARRAY['foo', 'bar'], ARRAY[1, 2])";
        String to = "MAP(ARRAY['foo', 'bar'], ARRAY[bigint '1', bigint '3'])";
        validateComparisons(assertions.getDefaultSession(), asList("=", "!=", "<>", "IS DISTINCT FROM", "IS NOT DISTINCT FROM"), "MAP(VARCHAR(3),INTEGER)", from, "MAP(VARCHAR(3),BIGINT)", List.of(to));
    }

    @Test
    public void testRow()
    {
        String from = "ROW(MAP(ARRAY['foo', 'bar'], ARRAY[1, 2]))";
        String to = "ROW(MAP(ARRAY['foo', 'bar'], ARRAY[bigint '1', bigint '3']))";
        validateComparisons(assertions.getDefaultSession(), asList("=", "!=", "<>", "IS DISTINCT FROM", "IS NOT DISTINCT FROM"), "ROW(MAP(VARCHAR(3),INTEGER))", from, "ROW(MAP(VARCHAR(3),BIGINT))", List.of(to));
    }

    @Test
    public void testCastTimestampToTimestampWithTimeZoneInOverlapWithoutPreimages()
    {
        Session warsaw = Session.builder(assertions.getDefaultSession())
                .setTimeZoneKey(TimeZoneKey.getTimeZoneKey("Europe/Warsaw"))
                .setSystemProperty(FUNCTION_PREIMAGES_ENABLED, "false")
                .build();
        Session newYork = Session.builder(warsaw)
                .setTimeZoneKey(TimeZoneKey.getTimeZoneKey("America/New_York"))
                .build();

        validateComparisons(warsaw, "timestamp(3)", "TIMESTAMP '2021-10-31 02:45:00'", "timestamp(3) with time zone", List.of("TIMESTAMP '2021-10-31 02:30:00 +01:00'"));
        validateComparisons(newYork, "timestamp(3)", "TIMESTAMP '2021-11-07 01:45:00'", "timestamp(3) with time zone", List.of("TIMESTAMP '2021-11-07 01:30:00 -05:00'"));
    }

    @Test
    public void testCastToTimeWithTimeZone()
    {
        // in a +05:00 session, TIME '01:00' casts to 20:00 UTC and TIME '06:00' to 01:00 UTC, so the cast does not preserve order
        Session session = Session.builder(assertions.getDefaultSession())
                .setTimeZoneKey(TimeZoneKey.getTimeZoneKey("+05:00"))
                .build();
        Session withoutPreimages = Session.builder(session)
                .setSystemProperty(FUNCTION_PREIMAGES_ENABLED, "false")
                .build();

        validateComparisons(withoutPreimages, "time(3)", "TIME '01:00:00.000'", "time(3) with time zone", ImmutableList.of("TIME '06:00:00.000 +05:00'", "TIME '01:00:00.000 +00:00'"));
        validateComparisons(withoutPreimages, "time(3)", "TIME '06:00:00.000'", "time(3) with time zone", ImmutableList.of("TIME '06:00:00.000 +05:00'", "TIME '01:00:00.000 +00:00'"));
        validateComparisons(session, "ROW(time(3))", "ROW(TIME '01:00:00.000')", "ROW(time(3) with time zone)", ImmutableList.of("ROW(TIME '06:00:00.000 +05:00')", "ROW(TIME '01:00:00.000 +00:00')"));
        validateComparisons(session, "ROW(time(3))", "ROW(TIME '06:00:00.000')", "ROW(time(3) with time zone)", ImmutableList.of("ROW(TIME '06:00:00.000 +05:00')", "ROW(TIME '01:00:00.000 +00:00')"));

        // TIME '23:59:59.999600' rounds to midnight at millisecond precision
        validateComparisons(withoutPreimages, "time(3) with time zone", "TIME '12:00:00.000 +00:00'", "time(6) with time zone", ImmutableList.of("TIME '23:59:59.999600 +00:00'"));
    }

    private void validateComparisons(String fromType, Object fromValue, String toType, List<?> toValues)
    {
        validateComparisons(assertions.getDefaultSession(), COMPARISON_OPERATORS, fromType, fromValue, toType, toValues);
    }

    private void validateComparisons(Session session, String fromType, Object fromValue, String toType, List<?> toValues)
    {
        validateComparisons(session, COMPARISON_OPERATORS, fromType, fromValue, toType, toValues);
    }

    private void validateComparisons(Session session, List<String> operators, String fromType, Object fromValue, String toType, List<?> toValues)
    {
        List<String> projections = new ArrayList<>(operators.size() * toValues.size());
        List<String> descriptions = new ArrayList<>(operators.size() * toValues.size());
        for (String operator : operators) {
            for (Object toValue : toValues) {
                projections.add(format(
                        "(CAST(v AS %s) %s CAST(%s AS %s)) " +
                                "IS NOT DISTINCT FROM " +
                                "(CAST(%s AS %s) %s CAST(%s AS %s))",
                        toType,
                        operator,
                        toValue,
                        toType,
                        fromValue,
                        toType,
                        operator,
                        toValue,
                        toType));
                descriptions.add(format("%s %s %s", fromValue, operator, toValue));
            }
        }

        String query = format(
                "SELECT %s FROM (VALUES CAST(ROW(%s) AS ROW(%s))) t(v)",
                String.join(", ", projections),
                fromValue,
                fromType);

        List<Object> fields = assertions.execute(session, query)
                .getMaterializedRows()
                .get(0)
                .getFields();

        assertThat(fields).hasSize(projections.size());
        for (int i = 0; i < fields.size(); i++) {
            assertThat((boolean) fields.get(i))
                    .as("Comparison %s (%s -> %s) disagreed between optimized and unoptimized in query: %s", descriptions.get(i), fromType, toType, query)
                    .isTrue();
        }
    }

    private void validateBetweenPoints(String fromType, Object fromValue, String toType, List<?> toValues)
    {
        validateBetweenPoints(assertions.getDefaultSession(), fromType, fromValue, toType, toValues);
    }

    private void validateBetweenPoints(Session session, String fromType, Object fromValue, String toType, List<?> toValues)
    {
        validateBetweenBatch(
                session,
                fromType,
                fromValue,
                toType,
                toValues.stream()
                        .map(value -> asList(value, value))
                        .collect(toImmutableList()));
    }

    private void validateBetween(Session session, String fromType, Object fromValue, String toType, Object minValue, Object maxValue)
    {
        validateBetweenBatch(session, fromType, fromValue, toType, List.of(asList(minValue, maxValue)));
    }

    private void validateBetweenBatch(Session session, String fromType, Object fromValue, String toType, List<List<?>> bounds)
    {
        String projections = bounds.stream()
                .map(bound -> format(
                        "(CAST(v AS %s) BETWEEN CAST(%s AS %s) AND CAST(%s AS %s)) " +
                                "IS NOT DISTINCT FROM " +
                                "(CAST(%s AS %s) BETWEEN CAST(%s AS %s) AND CAST(%s AS %s))",
                        toType,
                        bound.get(0),
                        toType,
                        bound.get(1),
                        toType,
                        fromValue,
                        toType,
                        bound.get(0),
                        toType,
                        bound.get(1),
                        toType))
                .collect(joining(", "));

        String query = format(
                "SELECT %s FROM (VALUES CAST(%s AS %s)) t(v)",
                projections,
                fromValue,
                fromType);

        List<Object> fields = assertions.execute(session, query)
                .getMaterializedRows()
                .get(0)
                .getFields();

        assertThat(fields).hasSize(bounds.size());
        for (int i = 0; i < fields.size(); i++) {
            assertThat((boolean) fields.get(i))
                    .as("BETWEEN %s disagreed between optimized and unoptimized for %s (%s) -> %s in query: %s", bounds.get(i), fromValue, fromType, toType, query)
                    .isTrue();
        }
    }

    /// Exercises the pool on its own and with a null appended, so that lists both with and without a null
    /// item are covered at every length, and then every pair drawn from the pool and a null. A pair is the
    /// shortest list that reaches the IN rewrite at all -- a single-item IN is desugared into a comparison --
    /// and pairs cover the lists where both items are kept, where one is dropped, and where both are.
    private void validateInLists(String fromType, Object fromValue, String toType, List<?> toValues)
    {
        List<Object> withNull = new ArrayList<>(toValues);
        withNull.add(null);

        List<List<?>> inLists = new ArrayList<>();
        inLists.add(toValues);
        inLists.add(withNull);
        for (Object first : withNull) {
            for (Object second : withNull) {
                inLists.add(asList(first, second));
            }
        }
        validateInBatch(assertions.getDefaultSession(), fromType, fromValue, toType, inLists);
    }

    private void validateIn(String fromType, Object fromValue, String toType, List<?> toValues)
    {
        validateInBatch(assertions.getDefaultSession(), fromType, fromValue, toType, List.of(toValues));
    }

    private void validateInBatch(Session session, String fromType, Object fromValue, String toType, List<List<?>> toValueLists)
    {
        // A list whose items cover a continuous range is collapsed into a BETWEEN before the cast in an IN is
        // unwrapped, so the pools above are kept sparse.
        String projections = toValueLists.stream()
                .map(toValues -> {
                    String list = toValues.stream()
                            .map(toValue -> format("CAST(%s AS %s)", toValue, toType))
                            .collect(joining(", "));
                    return format(
                            "(CAST(v AS %s) IN (%s)) IS NOT DISTINCT FROM (CAST(%s AS %s) IN (%s))",
                            toType,
                            list,
                            fromValue,
                            toType,
                            list);
                })
                .collect(joining(", "));

        String query = format(
                "SELECT %s FROM (VALUES CAST(ROW(%s) AS ROW(%s))) t(v)",
                projections,
                fromValue,
                fromType);

        List<Object> fields = assertions.execute(session, query)
                .getMaterializedRows()
                .get(0)
                .getFields();

        assertThat(fields).hasSize(toValueLists.size());
        for (int i = 0; i < fields.size(); i++) {
            assertThat((boolean) fields.get(i))
                    .as("IN list %s disagreed between optimized and unoptimized for %s (%s) -> %s in query: %s", toValueLists.get(i), fromValue, fromType, toType, query)
                    .isTrue();
        }
    }

    private void validateBetweenBounds(String fromType, Object fromValue, String toType)
    {
        // distinct, reversed, and single-null endpoints exercise independent endpoint rewriting and BETWEEN three-valued logic
        validateBetweenBatch(
                assertions.getDefaultSession(),
                fromType,
                fromValue,
                toType,
                List.of(
                        asList(0, 1),
                        asList(1, 0),
                        asList(null, 1),
                        asList(0, null)));
    }

    @Test
    public void testUnwrapTimestampToDate()
    {
        List<String> toLiterals = asList(
                null,
                "1981-06-21",
                "1981-06-22",
                "1981-06-23").stream()
                .map(to -> to == null ? "NULL" : format("DATE '%s'", to))
                .collect(toImmutableList());
        for (String from : asList(
                null,
                "1981-06-21 23:59:59.999",
                "1981-06-22 00:00:00.000",
                "1981-06-22 00:00:00.001",
                "1981-06-22 23:59:59.999",
                "1981-06-23 00:00:00.000",
                "1981-06-23 00:00:00.001")) {
            String fromLiteral = from == null ? "NULL" : format("TIMESTAMP '%s'", from);
            validateComparisons("timestamp(3)", fromLiteral, "date", toLiterals);
            validateWithDateFunction("timestamp(3)", fromLiteral, toLiterals);

            // Each item unwraps to a range rather than an equality, so the IN becomes a disjunction.
            validateInLists("timestamp(3)", fromLiteral, "date", asList("DATE '1981-06-20'", "DATE '1981-06-22'", "DATE '1981-06-24'"));

            // Longer than the rule expands into a disjunction, so the IN is left alone.
            validateIn("timestamp(3)", fromLiteral, "date", IntStream.rangeClosed(1, 11)
                    .mapToObj(day -> format("DATE '1981-06-%02d'", 2 * day - 1))
                    .collect(toImmutableList()));
        }
    }

    @Test
    public void testUnwrapTimestampToDateNearTimestampRangeLimitsWithoutPreimages()
    {
        Session session = Session.builder(assertions.getDefaultSession())
                .setSystemProperty(FUNCTION_PREIMAGES_ENABLED, "false")
                .build();
        List<String> dates = List.of("DATE '-300000-01-01'", "DATE '-290308-12-21'", "DATE '294247-01-10'", "DATE '300000-01-01'");
        List<List<?>> ranges = new ArrayList<>();
        List<List<?>> inLists = new ArrayList<>();
        for (String date : dates) {
            ranges.add(List.of(date, "DATE '2020-05-10'"));
            ranges.add(List.of("DATE '2020-05-10'", date));
            inLists.add(List.of("DATE '2020-05-10'", date));
        }

        for (int precision : List.of(0, 6, 9)) {
            String fromType = "timestamp(%s)".formatted(precision);
            for (String from : List.of(
                    "NULL",
                    "TIMESTAMP '-290308-12-21 19:59:06'",
                    "TIMESTAMP '2020-05-10 12:34:56'",
                    "TIMESTAMP '294247-01-09 23:59:59'",
                    "TIMESTAMP '294247-01-10 04:00:54'")) {
                validateComparisons(session, fromType, from, "date", dates);
                validateBetweenBatch(session, fromType, from, "date", ranges);
                validateInBatch(session, fromType, from, "date", inLists);
            }

            assertThat(assertions.query(session, "SELECT a FROM (VALUES CAST(TIMESTAMP '2020-05-10 12:34:56' AS %s), NULL) t(a) WHERE CAST(a AS date) < DATE '300000-01-01'".formatted(fromType)))
                    .matches("VALUES CAST(TIMESTAMP '2020-05-10 12:34:56' AS %s)".formatted(fromType));
        }
    }

    @Test
    public void testLiteralNotRoundTrippingNearRangeLimitsWithoutPreimages()
    {
        Session session = Session.builder(assertions.getDefaultSession())
                .setTimeZoneKey(TimeZoneKey.UTC_KEY)
                .setSystemProperty(FUNCTION_PREIMAGES_ENABLED, "false")
                .build();

        for (String from : List.of("NULL", "DATE '2020-05-10'")) {
            validateComparisons(session, "date", from, "timestamp(6)", List.of("TIMESTAMP '-290308-12-21 19:59:06'"));
            validateComparisons(session, "date", from, "timestamp(9)", List.of("TIMESTAMP '-290308-12-21 19:59:06'"));
            validateComparisons(session, "date", from, "timestamp(3) with time zone", List.of("TIMESTAMP '-69387-04-22 04:00:00 UTC'"));
        }
        for (String from : List.of("NULL", "TIMESTAMP '2020-05-10 12:34:56'")) {
            validateComparisons(session, "timestamp(3)", from, "timestamp(6) with time zone", List.of("TIMESTAMP '73326-09-11 20:14:45.247900 UTC'"));
        }
    }

    private void validateWithDateFunction(String fromType, Object fromValue, List<?> toValues)
    {
        List<String> projections = new ArrayList<>(COMPARISON_OPERATORS.size() * toValues.size());
        List<String> descriptions = new ArrayList<>(COMPARISON_OPERATORS.size() * toValues.size());
        for (String operator : COMPARISON_OPERATORS) {
            for (Object toValue : toValues) {
                projections.add(format(
                        "(date(v) %s CAST(%s AS date)) " +
                                "IS NOT DISTINCT FROM " +
                                "(CAST(%s AS date) %s CAST(%s AS date))",
                        operator,
                        toValue,
                        fromValue,
                        operator,
                        toValue));
                descriptions.add(format("%s %s %s", fromValue, operator, toValue));
            }
        }

        String query = format(
                "SELECT %s FROM (VALUES CAST(%s AS %s)) t(v)",
                String.join(", ", projections),
                fromValue,
                fromType);

        List<Object> fields = assertions.execute(assertions.getDefaultSession(), query)
                .getMaterializedRows()
                .get(0)
                .getFields();

        assertThat(fields).hasSize(projections.size());
        for (int i = 0; i < fields.size(); i++) {
            assertThat((boolean) fields.get(i))
                    .as("Date function comparison %s (%s -> date) disagreed in query: %s", descriptions.get(i), fromType, query)
                    .isTrue();
        }
    }

    private static List<String> toLiteral(String type, List<Number> values)
    {
        return values.stream()
                .map(value -> value == null ? "NULL" : type + "'" + value + "'")
                .collect(toImmutableList());
    }
}
