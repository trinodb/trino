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

import com.google.common.collect.ImmutableSortedMap;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.operator.scalar.VarbinaryFunctions;
import io.trino.spi.type.SqlDate;
import io.trino.spi.type.SqlDecimal;
import io.trino.spi.type.SqlTime;
import io.trino.spi.type.SqlTimestamp;
import io.trino.spi.type.SqlTimestampWithTimeZone;
import io.trino.spi.type.SqlVarbinary;
import io.trino.spi.variant.Header.PrimitiveType;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.ObjectFieldIdValue;
import io.trino.spi.variant.Variant;
import io.trino.sql.query.QueryAssertions;
import io.trino.testing.assertions.TrinoExceptionAssert;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.google.common.base.Verify.verify;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.StandardErrorCode.INVALID_CAST_ARGUMENT;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.variant.Header.PrimitiveType.TIMESTAMP_NTZ_MICROS;
import static io.trino.spi.variant.Header.PrimitiveType.TIMESTAMP_NTZ_NANOS;
import static io.trino.spi.variant.Header.PrimitiveType.TIMESTAMP_UTC_MICROS;
import static io.trino.spi.variant.Header.PrimitiveType.TIMESTAMP_UTC_NANOS;
import static io.trino.spi.variant.Variant.MAX_NESTING_DEPTH;
import static io.trino.spi.variant.VariantEncoder.encodeArray;
import static io.trino.spi.variant.VariantEncoder.encodeObject;
import static io.trino.spi.variant.VariantEncoder.encodedArraySize;
import static io.trino.spi.variant.VariantEncoder.encodedObjectSize;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.math.BigDecimal.ONE;
import static java.math.RoundingMode.HALF_UP;
import static java.time.ZoneOffset.UTC;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;
import static org.assertj.core.api.InstanceOfAssertFactories.list;
import static org.assertj.core.api.InstanceOfAssertFactories.map;
import static org.assertj.core.api.InstanceOfAssertFactories.type;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
class TestVariantOperators
{
    private QueryAssertions assertions;

    @BeforeAll
    void init()
    {
        assertions = new QueryAssertions();
    }

    @AfterAll
    void teardown()
    {
        assertions.close();
        assertions = null;
    }

    @Test
    void testCastWithBoolean()
    {
        for (boolean value : new boolean[] {true, false}) {
            assertCastToVariant("BOOLEAN '%s'".formatted(value), value);
            assertCastFromVariant(Variant.ofBoolean(value), "BOOLEAN", value);
            assertCastFromVariant(Variant.ofString(value ? "true" : "false"), "BOOLEAN", value);
        }

        assertCastFromVariant(Variant.ofByte((byte) 0), "BOOLEAN", false);
        assertCastFromVariant(Variant.ofByte((byte) 7), "BOOLEAN", true);

        assertCastFromVariant(Variant.ofShort((short) 0), "BOOLEAN", false);
        assertCastFromVariant(Variant.ofShort((short) -3), "BOOLEAN", true);

        assertCastFromVariant(Variant.ofInt(0), "BOOLEAN", false);
        assertCastFromVariant(Variant.ofInt(42), "BOOLEAN", true);

        assertCastFromVariant(Variant.ofLong(0L), "BOOLEAN", false);
        assertCastFromVariant(Variant.ofLong(Long.MIN_VALUE), "BOOLEAN", true);

        assertCastFromVariant(Variant.ofFloat(0.0f), "BOOLEAN", false);
        assertCastFromVariant(Variant.ofFloat(-0.1f), "BOOLEAN", true);

        assertCastFromVariant(Variant.ofDouble(0.0), "BOOLEAN", false);
        assertCastFromVariant(Variant.ofDouble(123.456), "BOOLEAN", true);

        assertCastFromVariant(Variant.ofDecimal(new BigDecimal("0.0000")), "BOOLEAN", false);
        assertCastFromVariant(Variant.ofDecimal(new BigDecimal("0.0001")), "BOOLEAN", true);

        assertCastFromVariant(Variant.NULL_VALUE, "BOOLEAN", null);
    }

    @Test
    void testCastWithTinyint()
    {
        for (byte value : new byte[] {0, 1, -1, 127, -128, 42, -42}) {
            assertCastToVariant("TINYINT '%d'".formatted(value), value);
            assertCastFromVariant(Variant.ofByte(value), "TINYINT", value);
            assertCastFromVariant(Variant.ofString(String.valueOf(value)), "TINYINT", value);
        }

        assertCastFromVariant(Variant.ofBoolean(true), "TINYINT", (byte) 1);
        assertCastFromVariant(Variant.ofBoolean(false), "TINYINT", (byte) 0);

        assertCastFromVariant(Variant.ofShort((short) 42), "TINYINT", (byte) 42);
        assertCastFromVariantThrows(Variant.ofShort((short) (Byte.MAX_VALUE + 1)), "TINYINT")
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessageContaining("Out of range for tinyint: " + (Byte.MAX_VALUE + 1));

        assertCastFromVariant(Variant.ofInt(42), "TINYINT", (byte) 42);
        assertCastFromVariantThrows(Variant.ofInt(Byte.MAX_VALUE + 1), "TINYINT")
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessageContaining("Out of range for tinyint: " + (Byte.MAX_VALUE + 1));

        assertCastFromVariant(Variant.ofLong(42L), "TINYINT", (byte) 42);
        assertCastFromVariantThrows(Variant.ofLong(Byte.MAX_VALUE + 1L), "TINYINT")
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessageContaining("Out of range for tinyint: " + (Byte.MAX_VALUE + 1L));

        assertCastFromVariant(Variant.ofDecimal(new BigDecimal("42")), "TINYINT", (byte) 42);
        assertCastFromVariantThrows(Variant.ofDecimal(new BigDecimal("42.5")), "TINYINT")
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessageContaining("Out of range for tinyint: 42.5");
        assertCastFromVariantThrows(Variant.ofDecimal(new BigDecimal(Byte.MAX_VALUE + 1L)), "TINYINT")
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessageContaining("Out of range for tinyint: " + (Byte.MAX_VALUE + 1L));

        assertCastFromVariant(Variant.ofFloat(42.0f), "TINYINT", (byte) 42);
        assertCastFromVariant(Variant.ofDouble(42.0d), "TINYINT", (byte) 42);

        assertCastFromVariant(Variant.NULL_VALUE, "TINYINT", null);
    }

    @Test
    void testCastWithSmallint()
    {
        for (short value : new short[] {0, 1, -1, Short.MAX_VALUE, Short.MIN_VALUE, 42, -42}) {
            assertCastToVariant("SMALLINT '%d'".formatted(value), value);
            assertCastFromVariant(Variant.ofShort(value), "SMALLINT", value);
            assertCastFromVariant(Variant.ofString(String.valueOf(value)), "SMALLINT", value);
        }

        assertCastFromVariant(Variant.ofBoolean(true), "SMALLINT", (short) 1);
        assertCastFromVariant(Variant.ofBoolean(false), "SMALLINT", (short) 0);

        assertCastFromVariant(Variant.ofByte((byte) 123), "SMALLINT", (short) 123);

        assertCastFromVariant(Variant.ofInt(12345), "SMALLINT", (short) 12345);
        assertCastFromVariantThrows(Variant.ofInt(Short.MAX_VALUE + 1), "SMALLINT")
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessageContaining("Out of range for smallint: " + (Short.MAX_VALUE + 1));

        assertCastFromVariant(Variant.ofLong(12345L), "SMALLINT", (short) 12345);
        assertCastFromVariantThrows(Variant.ofLong(Short.MAX_VALUE + 1), "SMALLINT")
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessageContaining("Out of range for smallint: " + (Short.MAX_VALUE + 1));

        assertCastFromVariant(Variant.ofDecimal(new BigDecimal("123")), "SMALLINT", (short) 123);
        assertCastFromVariantThrows(Variant.ofDecimal(new BigDecimal("123.5")), "SMALLINT")
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessageContaining("Out of range for smallint: 123.5");
        assertCastFromVariantThrows(Variant.ofDecimal(new BigDecimal(Short.MAX_VALUE + 1L)), "SMALLINT")
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessageContaining("Out of range for smallint: " + (Short.MAX_VALUE + 1L));

        assertCastFromVariant(Variant.ofFloat(123.9f), "SMALLINT", (short) 124);
        assertCastFromVariant(Variant.ofDouble(123.9d), "SMALLINT", (short) 124);

        assertCastFromVariant(Variant.NULL_VALUE, "SMALLINT", null);
    }

    @Test
    void testCastWithInteger()
    {
        for (int value : new int[] {0, 1, -1, Integer.MAX_VALUE, Integer.MIN_VALUE, 42, -42}) {
            assertCastToVariant("INTEGER '%d'".formatted(value), value);
            assertCastFromVariant(Variant.ofInt(value), "INTEGER", value);
            assertCastFromVariant(Variant.ofString(String.valueOf(value)), "INTEGER", value);
        }

        assertCastFromVariant(Variant.ofBoolean(true), "INTEGER", 1);
        assertCastFromVariant(Variant.ofBoolean(false), "INTEGER", 0);

        assertCastFromVariant(Variant.ofByte((byte) 123), "INTEGER", 123);
        assertCastFromVariant(Variant.ofShort((short) 12345), "INTEGER", 12345);

        assertCastFromVariant(Variant.ofLong(123456L), "INTEGER", 123456);
        assertCastFromVariantThrows(Variant.ofLong(Integer.MAX_VALUE + 1L), "INTEGER")
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessageContaining("Out of range for integer: " + (Integer.MAX_VALUE + 1L));

        assertCastFromVariant(Variant.ofDecimal(new BigDecimal("1234")), "INTEGER", 1234);
        assertCastFromVariantThrows(Variant.ofDecimal(new BigDecimal("1234.5")), "INTEGER")
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessageContaining("Out of range for integer: 1234.5");
        assertCastFromVariantThrows(Variant.ofDecimal(new BigDecimal(Integer.MAX_VALUE + 1L)), "INTEGER")
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessageContaining("Out of range for integer: " + (Integer.MAX_VALUE + 1L));

        assertCastFromVariant(Variant.ofFloat(1234.6f), "INTEGER", 1235);
        assertCastFromVariant(Variant.ofDouble(1234.6d), "INTEGER", 1235);

        assertCastFromVariant(Variant.NULL_VALUE, "INTEGER", null);
    }

    @Test
    void testCastWithBigint()
    {
        for (long value : new long[] {0L, 1L, -1L, Long.MAX_VALUE, Long.MIN_VALUE, 42L, -42L}) {
            assertCastToVariant("BIGINT '%d'".formatted(value), value);
            assertCastFromVariant(Variant.ofLong(value), "BIGINT", value);
            assertCastFromVariant(Variant.ofString(String.valueOf(value)), "BIGINT", value);
        }

        assertCastFromVariant(Variant.ofBoolean(true), "BIGINT", 1L);
        assertCastFromVariant(Variant.ofBoolean(false), "BIGINT", 0L);

        assertCastFromVariant(Variant.ofByte((byte) 0x12), "BIGINT", 0x12L);
        assertCastFromVariant(Variant.ofShort((short) 0x1234), "BIGINT", 0x1234L);
        assertCastFromVariant(Variant.ofInt(0x1234_5678), "BIGINT", 0x1234_5678L);

        assertCastFromVariant(Variant.ofFloat(1234.5678f), "BIGINT", 1235L);
        assertCastFromVariant(Variant.ofDouble(1234.5678d), "BIGINT", 1235L);
        assertCastFromVariant(Variant.ofDecimal(new BigDecimal("1234")), "BIGINT", 1234L);
        assertCastFromVariantThrows(Variant.ofDecimal(new BigDecimal("1234.5")), "BIGINT")
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessageContaining("Out of range for bigint: 1234.5");
        assertCastFromVariantThrows(Variant.ofDecimal(new BigDecimal(Long.MAX_VALUE).add(ONE)), "BIGINT")
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessageContaining("Out of range for bigint: " + new BigDecimal(Long.MAX_VALUE).add(ONE));

        assertCastFromVariant(Variant.NULL_VALUE, "BIGINT", null);
    }

    @Test
    void testCastWithReal()
    {
        for (float value : new float[] {0.0f, 1.0f, -1.0f, 1234.5f, -1234.5f}) {
            assertCastToVariant("REAL '%s'".formatted(value), value);
            assertCastFromVariant(Variant.ofFloat(value), "REAL", value);
        }

        assertCastFromVariant(Variant.ofBoolean(true), "REAL", 1.0f);
        assertCastFromVariant(Variant.ofBoolean(false), "REAL", 0.0f);

        assertCastFromVariant(Variant.ofByte((byte) 5), "REAL", 5.0f);
        assertCastFromVariant(Variant.ofShort((short) -7), "REAL", -7.0f);
        assertCastFromVariant(Variant.ofInt(123_456), "REAL", 123_456.0f);
        assertCastFromVariant(Variant.ofLong(1234L), "REAL", 1234.0f);

        assertCastFromVariant(Variant.ofDecimal(new BigDecimal("1234.5")), "REAL", 1234.5f);
        assertCastFromVariant(Variant.ofDouble(1.5d), "REAL", 1.5f);

        assertCastFromVariant(Variant.ofString("1.5"), "REAL", 1.5f);

        assertCastFromVariant(Variant.NULL_VALUE, "REAL", null);
    }

    @Test
    void testCastWithDouble()
    {
        for (double value : new double[] {0.0, 1.0, -1.0, 1234.5, -1234.5}) {
            assertCastToVariant("DOUBLE '%s'".formatted(value), value);
            assertCastFromVariant(Variant.ofDouble(value), "DOUBLE", value);
            assertCastFromVariant(Variant.ofString(String.valueOf(value)), "DOUBLE", value);
        }

        assertCastFromVariant(Variant.ofBoolean(true), "DOUBLE", 1.0);
        assertCastFromVariant(Variant.ofBoolean(false), "DOUBLE", 0.0);

        assertCastFromVariant(Variant.ofByte((byte) 5), "DOUBLE", 5.0);
        assertCastFromVariant(Variant.ofShort((short) -7), "DOUBLE", -7.0);
        assertCastFromVariant(Variant.ofInt(123_456), "DOUBLE", 123_456.0);
        assertCastFromVariant(Variant.ofLong(1234L), "DOUBLE", 1234.0);

        assertCastFromVariant(Variant.ofDecimal(new BigDecimal("1234.5")), "DOUBLE", 1234.5);
        assertCastFromVariant(Variant.ofFloat(1.5f), "DOUBLE", 1.5);

        assertCastFromVariant(Variant.NULL_VALUE, "DOUBLE", null);
    }

    @Test
    void testCastWithShortDecimal()
    {
        BigDecimal[] values = {
                new BigDecimal("0"),
                new BigDecimal("1.23"),
                new BigDecimal("-1.23"),
                new BigDecimal("12345678.90"),
                new BigDecimal("12345678.912345"),
        };

        for (BigDecimal value : values) {
            assertCastToVariant("DECIMAL '%s'".formatted(value), value);

            BigDecimal scaled = value.setScale(2, HALF_UP);
            assertCastFromVariant(Variant.ofDecimal(value), "DECIMAL(10,2)", new SqlDecimal(scaled.unscaledValue(), 10, 2));
        }

        assertCastFromVariant(Variant.ofBoolean(true), "DECIMAL(10,2)", new SqlDecimal(BigInteger.valueOf(100), 10, 2));
        assertCastFromVariant(Variant.ofBoolean(false), "DECIMAL(10,2)", new SqlDecimal(BigInteger.ZERO, 10, 2));

        assertCastFromVariant(Variant.ofByte((byte) 5), "DECIMAL(10,2)", new SqlDecimal(BigInteger.valueOf(500), 10, 2));
        assertCastFromVariant(Variant.ofShort((short) -7), "DECIMAL(10,2)", new SqlDecimal(BigInteger.valueOf(-700), 10, 2));
        assertCastFromVariant(Variant.ofInt(123_456), "DECIMAL(10,2)", new SqlDecimal(BigInteger.valueOf(12_345_600), 10, 2));
        assertCastFromVariant(Variant.ofLong(12_345_678L), "DECIMAL(10,2)", new SqlDecimal(BigInteger.valueOf(1_234_567_800L), 10, 2));

        assertCastFromVariant(Variant.ofFloat(1.5f), "DECIMAL(10,2)", new SqlDecimal(BigInteger.valueOf(150), 10, 2));
        assertCastFromVariant(Variant.ofDouble(1.5d), "DECIMAL(10,2)", new SqlDecimal(BigInteger.valueOf(150), 10, 2));

        assertCastFromVariant(Variant.ofString("1234.56"), "DECIMAL(10,2)", new SqlDecimal(BigInteger.valueOf(123_456), 10, 2));
        assertCastFromVariant(Variant.ofString("1234.5678"), "DECIMAL(10,2)", new SqlDecimal(BigInteger.valueOf(123_457), 10, 2));
        assertCastFromVariantThrows(Variant.ofString("hello"), "DECIMAL(10,2)")
                .hasErrorCode(INVALID_CAST_ARGUMENT)
                .hasMessage("Cannot cast input variant to DECIMAL(10,2)");

        assertCastFromVariant(Variant.NULL_VALUE, "DECIMAL(10,2)", null);
    }

    @Test
    void testCastWithLongDecimal()
    {
        int precision = 20;
        int scale = 4;

        BigDecimal[] values = {
                new BigDecimal("0"),
                new BigDecimal("1.2345"),
                new BigDecimal("-1.2345"),
                new BigDecimal("1234567890123.4567"),
                new BigDecimal("123456789012345.6789"),
        };

        for (BigDecimal value : values) {
            assertCastToVariant("DECIMAL '%s'".formatted(value), value);

            BigDecimal scaled = value.setScale(scale, HALF_UP);
            assertCastFromVariant(Variant.ofDecimal(value), "DECIMAL(20,4)", new SqlDecimal(scaled.unscaledValue(), precision, scale));
        }

        assertCastFromVariant(Variant.ofBoolean(true), "DECIMAL(20,4)", new SqlDecimal(BigInteger.valueOf(10_000), precision, scale));
        assertCastFromVariant(Variant.ofBoolean(false), "DECIMAL(20,4)", new SqlDecimal(BigInteger.ZERO, precision, scale));

        assertCastFromVariant(Variant.ofLong(1234L), "DECIMAL(20,4)", new SqlDecimal(BigInteger.valueOf(12_340_000L), precision, scale));

        assertCastFromVariant(Variant.ofString("1234.5678"), "DECIMAL(20,4)", new SqlDecimal(BigInteger.valueOf(12_345_678L), precision, scale));
        assertCastFromVariant(Variant.ofString("1234.56789"), "DECIMAL(20,4)", new SqlDecimal(BigInteger.valueOf(12_345_679L), precision, scale));
        assertCastFromVariantThrows(Variant.ofString("this is not a decimal value"), "DECIMAL(20,4)")
                .hasErrorCode(INVALID_CAST_ARGUMENT)
                .hasMessage("Cannot cast input variant to DECIMAL(20,4)");

        assertCastFromVariant(Variant.ofDouble(1.5d), "DECIMAL(20,4)", new SqlDecimal(BigInteger.valueOf(15_000), precision, scale));
        assertCastFromVariant(Variant.ofFloat(1.5f), "DECIMAL(20,4)", new SqlDecimal(BigInteger.valueOf(15_000), precision, scale));
        assertCastFromVariant(Variant.ofFloat(0.1f), "DECIMAL(20,15)", new SqlDecimal(BigInteger.valueOf(100_000_000_000_000L), 20, 15));

        assertCastFromVariant(Variant.NULL_VALUE, "DECIMAL(20,4)", null);
    }

    @Test
    void testCastStringWithExtremeExponentToDecimal()
    {
        for (int precision : new int[] {10, 38}) {
            String type = "DECIMAL(%s,2)".formatted(precision);
            for (String value : new String[] {"1e-2147483647", "-1e-2000000000", "0e2147483647", "0e-2000000000", "4e-3", "12345678901234567890123456789012345678901e-2147483647"}) {
                assertCastFromVariant(Variant.ofString(value), type, new SqlDecimal(BigInteger.ZERO, precision, 2));
            }
            assertCastFromVariant(Variant.ofString("5e-3"), type, new SqlDecimal(BigInteger.ONE, precision, 2));
            assertCastFromVariant(Variant.ofString("12345e-6"), type, new SqlDecimal(BigInteger.ONE, precision, 2));
            assertCastFromVariant(Variant.ofString("-5e-3"), type, new SqlDecimal(BigInteger.ONE.negate(), precision, 2));

            for (String value : new String[] {"1e2147483647", "-1e2147483647", "1e2000000000", "1e600000000"}) {
                assertCastFromVariantThrows(Variant.ofString(value), type)
                        .hasErrorCode(INVALID_CAST_ARGUMENT)
                        .hasMessage("Cannot cast input variant to " + type);
            }
        }

        assertCastFromVariant(Variant.ofString("1e37"), "DECIMAL(38,0)", new SqlDecimal(BigInteger.TEN.pow(37), 38, 0));
        assertCastFromVariant(Variant.ofString("0.00001e42"), "DECIMAL(38,0)", new SqlDecimal(BigInteger.TEN.pow(37), 38, 0));
        assertCastFromVariant(Variant.ofString("1234e34"), "DECIMAL(38,0)", new SqlDecimal(new BigInteger("1234" + "0".repeat(34)), 38, 0));
        for (String value : new String[] {"1e38", "0.0001e42", "1234e35"}) {
            assertCastFromVariantThrows(Variant.ofString(value), "DECIMAL(38,0)")
                    .hasErrorCode(INVALID_CAST_ARGUMENT)
                    .hasMessage("Cannot cast input variant to DECIMAL(38,0)");
        }
    }

    @Test
    void testCastWithVarchar()
    {
        for (String value : new String[] {"", "hello", "a somewhat longer string 123", "特殊字符", "emoji 😊", "x".repeat(1000)}) {
            assertCastToVariant("VARCHAR '%s'".formatted(value), value);
            assertCastFromVariant(Variant.ofString(value), "VARCHAR", value);
        }

        assertCastFromVariant(Variant.ofBoolean(true), "VARCHAR", "true");
        assertCastFromVariant(Variant.ofBoolean(false), "VARCHAR", "false");

        assertCastFromVariant(Variant.ofByte((byte) 5), "VARCHAR", "5");
        assertCastFromVariant(Variant.ofShort((short) -7), "VARCHAR", "-7");
        assertCastFromVariant(Variant.ofInt(123_456), "VARCHAR", "123456");
        assertCastFromVariant(Variant.ofLong(1234L), "VARCHAR", "1234");

        BigDecimal decimal = new BigDecimal("1234.50");
        assertCastFromVariant(Variant.ofDecimal(decimal), "VARCHAR", "1234.50");

        assertCastFromVariant(Variant.ofFloat(1.5f), "VARCHAR", "1.5E0");
        assertCastFromVariant(Variant.ofFloat(0.1f), "VARCHAR", "1.0E-1");
        assertCastFromVariant(Variant.ofDouble(1.5d), "VARCHAR", "1.5E0");

        LocalDate date = LocalDate.of(2024, 10, 24);
        assertCastFromVariant(Variant.ofDate(date), "VARCHAR", "2024-10-24");

        assertCastFromVariant(Variant.ofTimestampMicrosNtz(LocalDateTime.parse("2024-10-24T12:34:56.123456")), "VARCHAR", "2024-10-24 12:34:56.123456");

        assertCastFromVariant(Variant.ofTimestampMicrosUtc(Instant.parse("2024-10-24T12:34:56.123456Z")), "VARCHAR", "2024-10-24 12:34:56.123456 UTC");

        assertCastFromVariant(Variant.ofTimestampNanosNtz(LocalDateTime.parse("2024-10-24T12:34:56.123456789")), "VARCHAR", "2024-10-24 12:34:56.123456789");

        assertCastFromVariant(Variant.ofTimestampNanosUtc(Instant.parse("2024-10-24T12:34:56.123456789Z")), "VARCHAR", "2024-10-24 12:34:56.123456789 UTC");

        UUID uuid = UUID.fromString("123e4567-e89b-12d3-a456-426655440000");
        assertCastFromVariant(Variant.ofUuid(uuid), "VARCHAR", "123e4567-e89b-12d3-a456-426655440000");

        assertCastFromVariant(Variant.ofString("short"), "VARCHAR", "short");

        assertCastFromVariant(Variant.NULL_VALUE, "VARCHAR", null);

        // bounded varchar limits a field or map key to its length in code points
        assertThat(assertions.expression("CAST(a AS ROW(a VARCHAR(2), b VARCHAR(2)))")
                .binding("a", toVariantLiteral(Variant.ofObject(Map.of(utf8Slice("a"), Variant.ofString("äö"), utf8Slice("b"), Variant.ofInt(12))))))
                .asInstanceOf(list(Object.class))
                .containsExactly("äö", "12");
        assertCastFromVariantThrows(Variant.ofObject(Map.of(utf8Slice("a"), Variant.ofString("abc"))), "ROW(a VARCHAR(2))")
                .hasErrorCode(INVALID_CAST_ARGUMENT)
                .hasMessage("Cannot cast 'abc' to varchar(2)");
        assertCastFromVariantThrows(Variant.ofObject(Map.of(utf8Slice("a"), Variant.ofInt(123))), "ROW(a VARCHAR(2))")
                .hasErrorCode(INVALID_CAST_ARGUMENT)
                .hasMessage("Cannot cast '123' to varchar(2)");
        assertCastFromVariantThrows(Variant.ofObject(Map.of(utf8Slice("abc"), Variant.ofInt(1))), "MAP(VARCHAR(2), INTEGER)")
                .hasErrorCode(INVALID_CAST_ARGUMENT)
                .hasMessage("Cannot cast 'abc' to varchar(2)");
    }

    @Test
    void testCastWithVarbinary()
    {
        Slice data = Slices.wrappedBuffer(new byte[] {0x01, 0x02, 0x03});

        assertCastToVariant("CAST(X'010203' as VARBINARY)", data);

        assertCastFromVariant(Variant.ofBinary(data), "VARBINARY", new SqlVarbinary(data.getBytes()));

        assertCastFromVariant(Variant.NULL_VALUE, "VARBINARY", null);
    }

    @Test
    void testCastWithDate()
    {
        LocalDate date = LocalDate.of(2024, 10, 24);
        int days = (int) date.toEpochDay();

        assertCastToVariant("DATE '2024-10-24'", date);

        assertCastFromVariant(Variant.ofDate(date), "DATE", new SqlDate(days));

        long epochMicros = TimeUnit.DAYS.toMicros(days) + TimeUnit.HOURS.toMicros(10);
        assertCastFromVariant(Variant.ofTimestampMicrosNtz(epochMicros), "DATE", new SqlDate(days));
        assertCastFromVariant(Variant.ofTimestampMicrosUtc(epochMicros), "DATE", new SqlDate(days));

        long epochNanos = TimeUnit.DAYS.toNanos(days) + TimeUnit.HOURS.toNanos(10);
        assertCastFromVariant(Variant.ofTimestampNanosNtz(epochNanos), "DATE", new SqlDate(days));
        assertCastFromVariant(Variant.ofTimestampNanosUtc(epochNanos), "DATE", new SqlDate(days));

        assertCastFromVariant(Variant.ofString("2024-10-24"), "DATE", new SqlDate(days));

        assertCastFromVariant(Variant.NULL_VALUE, "DATE", null);
    }

    @Test
    void testCastWithTime()
    {
        LocalTime localTime = LocalTime.of(22, 23, 24);
        assertCastToVariant("TIME '22:23:24.123456'", localTime.withNano(123_456_000));
        assertCastToVariant("TIME '22:23:24.12345'", localTime.withNano(123_450_000));
        assertCastToVariant("TIME '22:23:24.1234'", localTime.withNano(123_400_000));
        assertCastToVariant("TIME '22:23:24.123'", localTime.withNano(123_000_000));
        assertCastToVariant("TIME '22:23:24.12'", localTime.withNano(120_000_000));
        assertCastToVariant("TIME '22:23:24.1'", localTime.withNano(100_000_000));
        assertCastToVariant("TIME '22:23:24'", localTime);

        long epochNanos = localTime.withNano(123_456_123).toNanoOfDay();
        long epochMicros = epochNanos / 1000;
        assertCastFromVariant(Variant.ofTimeMicrosNtz(epochMicros), "TIME(6)", SqlTime.newInstance(6, epochMicros * 1_000_000L));
        assertCastFromVariant(Variant.ofTimeMicrosNtz(epochMicros), "VARCHAR", "22:23:24.123456");

        assertThat(assertions.expression("cast(a as JSON)")
                .binding("a", toVariantLiteral(Variant.ofTimeMicrosNtz(epochMicros))))
                .isEqualTo("\"22:23:24.123456\"");

        assertCastFromVariant(Variant.ofTimeMicrosNtz(epochMicros), "TIME(3)", SqlTime.newInstance(3, (epochMicros / 1_000L) * 1_000_000_000L));

        assertCastFromVariant(Variant.ofString("22:23:24.123456"), "TIME(6)", SqlTime.newInstance(6, epochMicros * 1_000_000L));

        LocalDateTime localDateTime = LocalDateTime.parse("2024-10-24T22:23:24.123456123");
        assertCastFromVariant(Variant.ofTimestampMicrosNtz(localDateTime), "TIME(6)", SqlTime.newInstance(6, epochMicros * 1_000_000L));
        assertCastFromVariant(Variant.ofTimestampNanosNtz(localDateTime), "TIME(6)", SqlTime.newInstance(6, epochMicros * 1_000_000L));
        assertCastFromVariant(Variant.ofTimestampNanosNtz(localDateTime), "TIME(9)", SqlTime.newInstance(9, epochNanos * 1_000L));
        assertCastFromVariant(Variant.ofTimestampNanosNtz(localDateTime), "TIME(12)", SqlTime.newInstance(12, epochNanos * 1_000L));

        Instant instant = Instant.parse("2024-10-24T22:23:24.123456123Z");
        assertCastFromVariant(Variant.ofTimestampMicrosUtc(instant), "TIME(6)", SqlTime.newInstance(6, epochMicros * 1_000_000L));
        assertCastFromVariant(Variant.ofTimestampNanosUtc(instant), "TIME(6)", SqlTime.newInstance(6, epochMicros * 1_000_000L));
        assertCastFromVariant(Variant.ofTimestampNanosUtc(instant), "TIME(9)", SqlTime.newInstance(9, epochNanos * 1_000L));
        assertCastFromVariant(Variant.ofTimestampNanosUtc(instant), "TIME(12)", SqlTime.newInstance(12, epochNanos * 1_000L));

        LocalDateTime negativeLocalDateTimeMicros = LocalDateTime.parse("1969-12-31T23:59:59.999999");
        LocalDateTime negativeLocalDateTimeNanos = LocalDateTime.parse("1969-12-31T23:59:59.999999999");
        Instant negativeInstantMicros = Instant.parse("1969-12-31T23:59:59.999999Z");
        Instant negativeInstantNanos = Instant.parse("1969-12-31T23:59:59.999999999Z");
        assertCastFromVariant(Variant.ofTimestampMicrosNtz(negativeLocalDateTimeMicros), "TIME(6)", SqlTime.newInstance(6, 86_399_999_999_000_000L));
        assertCastFromVariant(Variant.ofTimestampMicrosUtc(negativeInstantMicros), "TIME(6)", SqlTime.newInstance(6, 86_399_999_999_000_000L));
        assertCastFromVariant(Variant.ofTimestampNanosNtz(negativeLocalDateTimeNanos), "TIME(9)", SqlTime.newInstance(9, 86_399_999_999_999_000L));
        assertCastFromVariant(Variant.ofTimestampNanosUtc(negativeInstantNanos), "TIME(9)", SqlTime.newInstance(9, 86_399_999_999_999_000L));

        assertCastFromVariant(Variant.NULL_VALUE, "TIME(3)", null);
        assertCastFromVariant(Variant.NULL_VALUE, "TIME(6)", null);
    }

    @Test
    void testCastWithTimestampShort()
    {
        LocalDateTime localDateTime = LocalDateTime.of(2024, 10, 24, 12, 34, 56);
        assertCastToVariant("TIMESTAMP '2024-10-24 12:34:56.123456'", localDateTime.withNano(123_456_000));
        assertCastToVariant("TIMESTAMP '2024-10-24 12:34:56.12345'", localDateTime.withNano(123_450_000));
        assertCastToVariant("TIMESTAMP '2024-10-24 12:34:56.1234'", localDateTime.withNano(123_400_000));
        assertCastToVariant("TIMESTAMP '2024-10-24 12:34:56.123'", localDateTime.withNano(123_000_000));
        assertCastToVariant("TIMESTAMP '2024-10-24 12:34:56.12'", localDateTime.withNano(120_000_000));
        assertCastToVariant("TIMESTAMP '2024-10-24 12:34:56.1'", localDateTime.withNano(100_000_000));
        assertCastToVariant("TIMESTAMP '2024-10-24 12:34:56'", localDateTime);

        long epochMicros = Instant.parse("2024-10-24T12:34:56.123Z").toEpochMilli() * 1000 + 456;

        assertCastFromVariant(Variant.ofTimestampMicrosNtz(epochMicros), "TIMESTAMP(6)", SqlTimestamp.newInstance(6, epochMicros, 0));
        assertCastFromVariant(Variant.ofTimestampMicrosUtc(epochMicros), "TIMESTAMP(6)", SqlTimestamp.newInstance(6, epochMicros, 0));

        assertCastFromVariant(Variant.ofTimestampMicrosNtz(epochMicros), "TIMESTAMP(2)", SqlTimestamp.newInstance(2, (epochMicros / 10_000) * 10_000, 0));
        assertCastFromVariant(Variant.ofTimestampMicrosUtc(epochMicros), "TIMESTAMP(2)", SqlTimestamp.newInstance(2, (epochMicros / 10_000) * 10_000, 0));

        long epochNanos = Instant.parse("2024-10-24T12:34:56.123Z").toEpochMilli() * 1_000_000 + 456_431;

        assertCastFromVariant(Variant.ofTimestampNanosNtz(epochNanos), "TIMESTAMP(6)", SqlTimestamp.newInstance(6, epochMicros, 0));
        assertCastFromVariant(Variant.ofTimestampNanosUtc(epochNanos), "TIMESTAMP(6)", SqlTimestamp.newInstance(6, epochMicros, 0));

        assertCastFromVariant(Variant.ofTimestampNanosNtz(epochNanos), "TIMESTAMP(2)", SqlTimestamp.newInstance(2, (epochNanos / 10_000_000) * 10_000, 0));
        assertCastFromVariant(Variant.ofTimestampNanosUtc(epochNanos), "TIMESTAMP(2)", SqlTimestamp.newInstance(2, (epochNanos / 10_000_000) * 10_000, 0));

        assertCastFromVariant(Variant.ofString("2024-10-24 12:34:56.123456"), "TIMESTAMP(6)", SqlTimestamp.newInstance(6, epochMicros, 0));

        LocalDate date = LocalDate.of(2024, 10, 24);
        assertCastFromVariant(Variant.ofDate(date), "TIMESTAMP(6)", SqlTimestamp.newInstance(6, TimeUnit.DAYS.toMicros(date.toEpochDay()), 0));

        assertCastFromVariant(Variant.NULL_VALUE, "TIMESTAMP(3)", null);
        assertCastFromVariant(Variant.NULL_VALUE, "TIMESTAMP(6)", null);
    }

    @Test
    void testCastWithTimestampLong()
    {
        LocalDateTime localDateTime = LocalDateTime.of(2024, 10, 24, 12, 34, 56);
        assertCastToVariant("TIMESTAMP '2024-10-24 12:34:56.123456789'", localDateTime.withNano(123_456_789));
        assertCastToVariant("TIMESTAMP '2024-10-24 12:34:56.12345678'", localDateTime.withNano(123_456_780));
        assertCastToVariant("TIMESTAMP '2024-10-24 12:34:56.1234567'", localDateTime.withNano(123_456_700));

        long epochSeconds = Instant.parse("2024-10-24T12:34:56.123Z").getEpochSecond();
        long nanosOfSecond = 123_456_789L;
        long nanos = epochSeconds * 1_000_000_000L + nanosOfSecond;

        assertCastFromVariant(Variant.ofTimestampNanosNtz(nanos), "TIMESTAMP(9)", SqlTimestamp.fromSeconds(9, epochSeconds, nanosOfSecond));
        assertCastFromVariant(Variant.ofTimestampNanosUtc(nanos), "TIMESTAMP(9)", SqlTimestamp.fromSeconds(9, epochSeconds, nanosOfSecond));

        long roundedNanosOfSecondP7 = ((nanosOfSecond + 50L) / 100L) * 100L;
        assertCastFromVariant(Variant.ofTimestampNanosNtz(nanos), "TIMESTAMP(7)", SqlTimestamp.fromSeconds(7, epochSeconds, roundedNanosOfSecondP7));
        assertCastFromVariant(Variant.ofTimestampNanosUtc(nanos), "TIMESTAMP(7)", SqlTimestamp.fromSeconds(7, epochSeconds, roundedNanosOfSecondP7));

        long microsOfSecond = 123_456L;
        long epochMicros = epochSeconds * 1_000_000L + microsOfSecond;

        assertCastFromVariant(Variant.ofTimestampMicrosNtz(epochMicros), "TIMESTAMP(9)", SqlTimestamp.fromSeconds(9, epochSeconds, microsOfSecond * 1_000L));
        assertCastFromVariant(Variant.ofTimestampMicrosUtc(epochMicros), "TIMESTAMP(9)", SqlTimestamp.fromSeconds(9, epochSeconds, microsOfSecond * 1_000L));

        assertCastFromVariant(Variant.ofString("2024-10-24 12:34:56.123456789"), "TIMESTAMP(9)", SqlTimestamp.fromSeconds(9, epochSeconds, nanosOfSecond));

        LocalDate date = LocalDate.of(2024, 10, 24);
        long dateMicros = TimeUnit.DAYS.toMicros(date.toEpochDay());
        assertCastFromVariant(Variant.ofDate(date), "TIMESTAMP(9)", SqlTimestamp.newInstance(9, dateMicros, 0));

        assertCastFromVariant(Variant.NULL_VALUE, "TIMESTAMP(9)", null);
        assertCastFromVariant(Variant.NULL_VALUE, "TIMESTAMP(12)", null);
    }

    @Test
    void testCastWithTimestampWithTimeZoneShort()
    {
        long epochSecond = Instant.parse("2024-10-24T12:34:56Z").getEpochSecond();
        assertCastToVariant("TIMESTAMP '2024-10-24 12:34:56.123Z'", Instant.ofEpochSecond(epochSecond, 123_000_000));
        assertCastToVariant("TIMESTAMP '2024-10-24 12:34:56.12Z'", Instant.ofEpochSecond(epochSecond, 120_000_000));
        assertCastToVariant("TIMESTAMP '2024-10-24 12:34:56.1Z'", Instant.ofEpochSecond(epochSecond, 100_000_000));
        assertCastToVariant("TIMESTAMP '2024-10-24 12:34:56Z'", Instant.ofEpochSecond(epochSecond, 0));

        Instant instant = Instant.parse("2024-10-24T12:34:56.789Z");
        long epochMicros = instant.toEpochMilli() * 1_000L;

        assertCastToVariant("TIMESTAMP '2024-10-24 12:34:56.789 UTC'", instant);

        assertCastFromVariant(Variant.ofTimestampMicrosUtc(epochMicros), "TIMESTAMP(3) WITH TIME ZONE", SqlTimestampWithTimeZone.fromInstant(3, instant, UTC));

        assertCastFromVariant(Variant.ofTimestampMicrosNtz(epochMicros), "TIMESTAMP(3) WITH TIME ZONE", SqlTimestampWithTimeZone.fromInstant(3, instant, UTC));

        assertCastFromVariant(Variant.ofTimestampMicrosUtc(epochMicros), "TIMESTAMP(4) WITH TIME ZONE", SqlTimestampWithTimeZone.fromInstant(4, instant, UTC));

        LocalDate date = LocalDate.of(2024, 10, 24);
        Instant dateInstant = date.atStartOfDay(UTC).toInstant();
        assertCastFromVariant(Variant.ofDate(date), "TIMESTAMP(3) WITH TIME ZONE", SqlTimestampWithTimeZone.fromInstant(3, dateInstant, UTC));

        assertCastFromVariant(Variant.ofString("2024-10-24 12:34:56.789 UTC"), "TIMESTAMP(3) WITH TIME ZONE", SqlTimestampWithTimeZone.fromInstant(3, instant, UTC));

        assertThat(assertions.expression("cast(a as VARIANT)")
                .binding("a", "TIMESTAMP '2024-10-24 12:34:56.789 UTC'"))
                .asInstanceOf(type(Variant.class))
                .extracting(Variant::getTimestampMicros)
                .isEqualTo(epochMicros);

        assertCastFromVariant(Variant.NULL_VALUE, "TIMESTAMP(3) WITH TIME ZONE", null);
    }

    @Test
    void testCastWithTimestampWithTimeZoneLong()
    {
        long epochSecond = Instant.parse("2024-10-24T12:34:56Z").getEpochSecond();
        assertCastToVariant("TIMESTAMP '2024-10-24 12:34:56.123456789Z'", Instant.ofEpochSecond(epochSecond, 123_456_789));
        assertCastToVariant("TIMESTAMP '2024-10-24 12:34:56.12345678Z'", Instant.ofEpochSecond(epochSecond, 123_456_780));
        assertCastToVariant("TIMESTAMP '2024-10-24 12:34:56.1234567Z'", Instant.ofEpochSecond(epochSecond, 123_456_700));
        assertCastToVariant("TIMESTAMP '2024-10-24 12:34:56.123456Z'", Instant.ofEpochSecond(epochSecond, 123_456_000));
        assertCastToVariant("TIMESTAMP '2024-10-24 12:34:56.12345Z'", Instant.ofEpochSecond(epochSecond, 123_450_000));
        assertCastToVariant("TIMESTAMP '2024-10-24 12:34:56.1234Z'", Instant.ofEpochSecond(epochSecond, 123_400_000));

        Instant instant = Instant.parse("2024-10-24T12:34:56.123456789Z");
        long epochNanos = instant.toEpochMilli() * 1_000_000L + 456_789L;

        assertCastFromVariant(Variant.ofTimestampNanosUtc(epochNanos), "TIMESTAMP(9) WITH TIME ZONE", SqlTimestampWithTimeZone.fromInstant(9, instant, UTC));

        assertCastFromVariant(Variant.ofTimestampNanosNtz(epochNanos), "TIMESTAMP(9) WITH TIME ZONE", SqlTimestampWithTimeZone.fromInstant(9, instant, UTC));

        assertCastFromVariant(Variant.ofTimestampNanosUtc(epochNanos), "TIMESTAMP(7) WITH TIME ZONE", SqlTimestampWithTimeZone.fromInstant(7, instant, UTC));

        LocalDate date = LocalDate.of(2024, 10, 24);
        Instant dateInstant = date.atStartOfDay(UTC).toInstant();
        assertCastFromVariant(Variant.ofDate(date), "TIMESTAMP(9) WITH TIME ZONE", SqlTimestampWithTimeZone.fromInstant(9, dateInstant, UTC));

        assertCastFromVariant(Variant.ofString("2024-10-24 12:34:56.123456789 UTC"), "TIMESTAMP(9) WITH TIME ZONE", SqlTimestampWithTimeZone.fromInstant(9, instant, UTC));

        assertThat(assertions.expression("cast(a as VARIANT)")
                .binding("a", "TIMESTAMP '2024-10-24 12:34:56.123456789 UTC'"))
                .asInstanceOf(type(Variant.class))
                .extracting(Variant::getTimestampNanos)
                .isEqualTo(epochNanos);

        assertCastFromVariant(Variant.NULL_VALUE, "TIMESTAMP(9) WITH TIME ZONE", null);
    }

    @Test
    void testCastWithTimestampAtOverflowBound()
    {
        assertCastFromVariant(Variant.ofTimestampNanosNtz(Long.MAX_VALUE), "TIMESTAMP(6)", SqlTimestamp.newInstance(6, 9223372036854776L, 0));
        assertCastFromVariant(Variant.ofTimestampNanosNtz(Long.MAX_VALUE), "TIMESTAMP(3)", SqlTimestamp.newInstance(3, 9223372036855000L, 0));
        assertCastFromVariant(Variant.ofTimestampNanosNtz(Long.MAX_VALUE), "TIMESTAMP(7)", SqlTimestamp.newInstance(7, 9223372036854775L, 800_000));
        assertCastFromVariant(Variant.ofTimestampNanosNtz(Long.MIN_VALUE), "TIMESTAMP(6)", SqlTimestamp.newInstance(6, -9223372036854776L, 0));
        assertCastFromVariant(Variant.ofTimestampNanosUtc(Long.MAX_VALUE), "TIMESTAMP(3) WITH TIME ZONE", SqlTimestampWithTimeZone.newInstance(3, 9223372036855L, 0, UTC_KEY));
        assertCastFromVariant(Variant.ofTimestampNanosUtc(Long.MAX_VALUE), "TIMESTAMP(7) WITH TIME ZONE", SqlTimestampWithTimeZone.newInstance(7, 9223372036854L, 775_800_000, UTC_KEY));
        assertCastFromVariant(Variant.ofTimestampNanosNtz(Long.MAX_VALUE), "TIMESTAMP(8)", SqlTimestamp.newInstance(8, 9223372036854775L, 810_000));
        assertCastFromVariant(Variant.ofTimestampNanosUtc(Long.MAX_VALUE), "TIMESTAMP(8) WITH TIME ZONE", SqlTimestampWithTimeZone.newInstance(8, 9223372036854L, 775_810_000, UTC_KEY));

        assertCastFromVariant(Variant.ofTimestampMicrosNtz(Long.MAX_VALUE), "TIMESTAMP(4)", SqlTimestamp.newInstance(4, 9223372036854775800L, 0));
        assertCastFromVariantThrows(Variant.ofTimestampMicrosNtz(Long.MAX_VALUE), "TIMESTAMP(5)")
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessage("Timestamp out of range");
    }

    @Test
    void testCastDateAtTimestampBound()
    {
        for (int precision : List.of(0, 3, 6, 7, 9, 12)) {
            String type = "TIMESTAMP(%s)".formatted(precision);

            for (String date : List.of("DATE '294247-01-10'", "DATE '-290308-12-22'")) {
                String expected = "CAST(%s AS %s)".formatted(date, type);
                assertThat(assertions.expression("CAST(CAST(%s AS VARIANT) AS %s)".formatted(date, type)))
                        .matches(expected);
                assertThat(assertions.expression("CAST(CAST(a AS VARIANT) AS %s)".formatted(type))
                        .binding("a", date))
                        .matches(expected);
            }

            assertCastDateToTimestampOutOfRange("DATE '294247-01-11'", 106751992, type);
            assertCastDateToTimestampOutOfRange("DATE '-290308-12-21'", -106751992, type);
        }
    }

    private void assertCastDateToTimestampOutOfRange(String date, long epochDay, String type)
    {
        String message = "Date cannot be represented as timestamp: " + epochDay;
        assertTrinoExceptionThrownBy(assertions.expression("CAST(a AS %s)".formatted(type))
                .binding("a", date)::evaluate)
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessage(message);

        assertTrinoExceptionThrownBy(assertions.expression("CAST(CAST(%s AS VARIANT) AS %s)".formatted(date, type))::evaluate)
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessage(message);

        for (String expression : List.of(
                "CAST(CAST(a AS VARIANT) AS %s)",
                "CAST(CAST(ARRAY[a] AS VARIANT) AS ARRAY(%s))",
                "CAST(CAST(MAP(ARRAY['k'], ARRAY[a]) AS VARIANT) AS MAP(VARCHAR, %s))",
                "CAST(CAST(CAST(ROW(a) AS ROW(x DATE)) AS VARIANT) AS ROW(x %s))")) {
            assertTrinoExceptionThrownBy(assertions.expression(expression.formatted(type))
                    .binding("a", date)::evaluate)
                    .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                    .hasMessage(message);
        }
    }

    @Test
    void testCastWithTimestampNanosBoundariesAndFallback()
    {
        // In-range values
        assertTimestampCastToVariant(
                "TIMESTAMP '2024-10-24 12:34:56.123456789'",
                TIMESTAMP_NTZ_NANOS,
                LocalDateTime.parse("2024-10-24T12:34:56.123456789"));
        assertTimestampCastToVariant(
                "TIMESTAMP '1969-12-31 23:59:59.999999999'",
                TIMESTAMP_NTZ_NANOS,
                LocalDateTime.parse("1969-12-31T23:59:59.999999999"));

        // Exact Long.MIN_VALUE and Long.MAX_VALUE nanos boundaries
        assertTimestampCastToVariant(
                "TIMESTAMP '1677-09-21 00:12:43.145224192'",
                TIMESTAMP_NTZ_NANOS,
                LocalDateTime.parse("1677-09-21T00:12:43.145224192"));
        assertTimestampCastToVariant(
                "TIMESTAMP '2262-04-11 23:47:16.854775807'",
                TIMESTAMP_NTZ_NANOS,
                LocalDateTime.parse("2262-04-11T23:47:16.854775807"));

        // Picosecond rounding (TIMESTAMP(12)), including carry and boundary crossings
        assertTimestampCastToVariant(
                "TIMESTAMP '2024-10-24 12:34:56.123456789499'",
                TIMESTAMP_NTZ_NANOS,
                LocalDateTime.parse("2024-10-24T12:34:56.123456789"));
        assertTimestampCastToVariant(
                "TIMESTAMP '2024-10-24 12:34:56.123456789500'",
                TIMESTAMP_NTZ_NANOS,
                LocalDateTime.parse("2024-10-24T12:34:56.123456790"));
        assertTimestampCastToVariant(
                "TIMESTAMP '2024-10-24 12:34:56.123999999500'",
                TIMESTAMP_NTZ_NANOS,
                LocalDateTime.parse("2024-10-24T12:34:56.124"));
        assertTimestampCastToVariant(
                "TIMESTAMP '1677-09-21 00:12:43.145224191500'",
                TIMESTAMP_NTZ_NANOS,
                LocalDateTime.parse("1677-09-21T00:12:43.145224192"));
        assertTimestampCastToVariant(
                "TIMESTAMP '2262-04-11 23:47:16.854775807500'",
                TIMESTAMP_NTZ_MICROS,
                LocalDateTime.parse("2262-04-11T23:47:16.854776"));

        // 1 ns beyond Long.MIN_VALUE / Long.MAX_VALUE nanos
        assertTimestampCastToVariant(
                "TIMESTAMP '1677-09-21 00:12:43.145224191'",
                TIMESTAMP_NTZ_MICROS,
                LocalDateTime.parse("1677-09-21T00:12:43.145224"));
        assertTimestampCastToVariant(
                "TIMESTAMP '2262-04-11 23:47:16.854775808'",
                TIMESTAMP_NTZ_MICROS,
                LocalDateTime.parse("2262-04-11T23:47:16.854776"));

        // Far-past and far-future sentinels (half-down, half-up, rollover, whole second)
        assertTimestampCastToVariant(
                "TIMESTAMP '1600-01-01 00:00:00.123456789'",
                TIMESTAMP_NTZ_MICROS,
                LocalDateTime.parse("1600-01-01T00:00:00.123457"));
        assertTimestampCastToVariant(
                "TIMESTAMP '9999-12-31 23:59:59.123456499'",
                TIMESTAMP_NTZ_MICROS,
                LocalDateTime.parse("9999-12-31T23:59:59.123456"));
        assertTimestampCastToVariant(
                "TIMESTAMP '9999-12-31 23:59:59.123456500'",
                TIMESTAMP_NTZ_MICROS,
                LocalDateTime.parse("9999-12-31T23:59:59.123457"));
        assertTimestampCastToVariant(
                "TIMESTAMP '9999-12-31 23:59:59.999999999'",
                TIMESTAMP_NTZ_MICROS,
                LocalDateTime.of(10_000, 1, 1, 0, 0));
        assertTimestampCastToVariant(
                "TIMESTAMP '9999-12-31 23:59:59.000000000'",
                TIMESTAMP_NTZ_MICROS,
                LocalDateTime.parse("9999-12-31T23:59:59"));

        // Fallback values render with 6 fractional digits as VARCHAR
        assertThat(assertions.expression("CAST(CAST(a AS VARIANT) AS VARCHAR)")
                .binding("a", "TIMESTAMP '9999-12-31 23:59:59.123456789'"))
                .isEqualTo("9999-12-31 23:59:59.123457");

        // Top of signed 64-bit microsecond range
        assertTimestampCastToVariant(
                "TIMESTAMP '294247-01-10 04:00:54.775807499'",
                TIMESTAMP_NTZ_MICROS,
                LocalDateTime.of(294_247, 1, 10, 4, 0, 54, 775_807_000));
        for (String literal : List.of(
                "TIMESTAMP '294247-01-10 04:00:54.775807500'",
                "TIMESTAMP '294247-01-10 04:00:54.775807999500'")) {
            assertTrinoExceptionThrownBy(() -> assertions.expression("CAST(a AS VARIANT)")
                    .binding("a", literal)
                    .evaluate())
                    .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                    .hasMessage("Timestamp out of range");
            assertTrinoExceptionThrownBy(() -> assertions.expression("CAST(a AS VARIANT)")
                    .binding("a", "ARRAY[%s]".formatted(literal))
                    .evaluate())
                    .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                    .hasMessage("Timestamp out of range");
        }
    }

    @Test
    void testCastWithTimestampWithTimeZoneNanosBoundariesAndFallback()
    {
        // In-range values
        assertTimestampCastToVariant(
                "TIMESTAMP '2024-10-24 12:34:56.123456789 UTC'",
                TIMESTAMP_UTC_NANOS,
                Instant.parse("2024-10-24T12:34:56.123456789Z"));
        assertTimestampCastToVariant(
                "TIMESTAMP '1969-12-31 23:59:59.999999999 UTC'",
                TIMESTAMP_UTC_NANOS,
                Instant.parse("1969-12-31T23:59:59.999999999Z"));

        // Exact Long.MIN_VALUE and Long.MAX_VALUE nanos boundaries
        assertTimestampCastToVariant(
                "TIMESTAMP '1677-09-21 00:12:43.145224192 UTC'",
                TIMESTAMP_UTC_NANOS,
                Instant.parse("1677-09-21T00:12:43.145224192Z"));
        assertTimestampCastToVariant(
                "TIMESTAMP '2262-04-11 23:47:16.854775807 UTC'",
                TIMESTAMP_UTC_NANOS,
                Instant.parse("2262-04-11T23:47:16.854775807Z"));

        // Picosecond rounding (TIMESTAMP(12) WITH TIME ZONE), including carry and boundary crossings
        assertTimestampCastToVariant(
                "TIMESTAMP '2024-10-24 12:34:56.123456789499 UTC'",
                TIMESTAMP_UTC_NANOS,
                Instant.parse("2024-10-24T12:34:56.123456789Z"));
        assertTimestampCastToVariant(
                "TIMESTAMP '2024-10-24 12:34:56.123456789500 UTC'",
                TIMESTAMP_UTC_NANOS,
                Instant.parse("2024-10-24T12:34:56.123456790Z"));
        assertTimestampCastToVariant(
                "TIMESTAMP '2024-10-24 12:34:56.123999999500 UTC'",
                TIMESTAMP_UTC_NANOS,
                Instant.parse("2024-10-24T12:34:56.124Z"));
        assertTimestampCastToVariant(
                "TIMESTAMP '1677-09-21 00:12:43.145224191500 UTC'",
                TIMESTAMP_UTC_NANOS,
                Instant.parse("1677-09-21T00:12:43.145224192Z"));
        assertTimestampCastToVariant(
                "TIMESTAMP '2262-04-11 23:47:16.854775807500 UTC'",
                TIMESTAMP_UTC_MICROS,
                Instant.parse("2262-04-11T23:47:16.854776Z"));

        // 1 ns beyond Long.MIN_VALUE / Long.MAX_VALUE nanos
        assertTimestampCastToVariant(
                "TIMESTAMP '1677-09-21 00:12:43.145224191 UTC'",
                TIMESTAMP_UTC_MICROS,
                Instant.parse("1677-09-21T00:12:43.145224Z"));
        assertTimestampCastToVariant(
                "TIMESTAMP '2262-04-11 23:47:16.854775808 UTC'",
                TIMESTAMP_UTC_MICROS,
                Instant.parse("2262-04-11T23:47:16.854776Z"));

        // Far-past and far-future sentinels (half-down, half-up, rollover, whole second, offset)
        assertTimestampCastToVariant(
                "TIMESTAMP '1600-01-01 00:00:00.123456789 UTC'",
                TIMESTAMP_UTC_MICROS,
                Instant.parse("1600-01-01T00:00:00.123457Z"));
        assertTimestampCastToVariant(
                "TIMESTAMP '9999-12-31 23:59:59.123456499 UTC'",
                TIMESTAMP_UTC_MICROS,
                Instant.parse("9999-12-31T23:59:59.123456Z"));
        assertTimestampCastToVariant(
                "TIMESTAMP '9999-12-31 23:59:59.123456500 UTC'",
                TIMESTAMP_UTC_MICROS,
                Instant.parse("9999-12-31T23:59:59.123457Z"));
        assertTimestampCastToVariant(
                "TIMESTAMP '9999-12-31 23:59:59.999999999 UTC'",
                TIMESTAMP_UTC_MICROS,
                Instant.parse("+10000-01-01T00:00:00Z"));
        assertTimestampCastToVariant(
                "TIMESTAMP '9999-12-31 23:59:59.000000000 UTC'",
                TIMESTAMP_UTC_MICROS,
                Instant.parse("9999-12-31T23:59:59Z"));
        assertTimestampCastToVariant(
                "TIMESTAMP '9999-12-31 23:59:59.123456789 +02:00'",
                TIMESTAMP_UTC_MICROS,
                Instant.parse("9999-12-31T21:59:59.123457Z"));

        // Fallback values render with 6 fractional digits as VARCHAR
        assertThat(assertions.expression("CAST(CAST(a AS VARIANT) AS VARCHAR)")
                .binding("a", "TIMESTAMP '9999-12-31 23:59:59.123456789 UTC'"))
                .isEqualTo("9999-12-31 23:59:59.123457 UTC");
    }

    @Test
    void testCastDateAtTimestampWithTimeZoneBound()
    {
        for (int precision : List.of(0, 3, 4, 6, 9, 12)) {
            String type = "TIMESTAMP(%s) WITH TIME ZONE".formatted(precision);

            assertCastThroughVariant("DATE '73326-09-11'", type, "TIMESTAMP '73326-09-11 00:00:00 UTC'");
            assertCastThroughVariant("DATE '-69387-04-23'", type, "TIMESTAMP '-69387-04-23 00:00:00 UTC'");

            assertCastThroughVariantFails("DATE '73326-09-12'", "DATE", type, "Date cannot be represented as timestamp with time zone: 26062498");
            assertCastThroughVariantFails("DATE '-69387-04-22'", "DATE", type, "Date cannot be represented as timestamp with time zone: -26062498");
        }
    }

    @Test
    void testCastTimestampAtTimestampWithTimeZoneBound()
    {
        for (int precision : List.of(0, 3, 4, 6, 9, 12)) {
            String type = "TIMESTAMP(%s) WITH TIME ZONE".formatted(precision);

            assertCastThroughVariant("TIMESTAMP '73326-09-11 20:14:45'", type, "TIMESTAMP '73326-09-11 20:14:45 UTC'");
            assertCastThroughVariant("TIMESTAMP '-69387-04-22 03:45:15'", type, "TIMESTAMP '-69387-04-22 03:45:15 UTC'");

            assertCastThroughVariantFails("TIMESTAMP '73326-09-11 20:14:46'", "TIMESTAMP(0)", type, "Out of range for timestamp with time zone: 2251799813686000");
            assertCastThroughVariantFails("TIMESTAMP '-69387-04-22 03:45:14'", "TIMESTAMP(0)", type, "Out of range for timestamp with time zone: -2251799813686000");
            assertCastThroughVariantFails("TIMESTAMP '200000-01-01 00:00:00'", "TIMESTAMP(0)", type, "Out of range for timestamp with time zone: 6249223180800000");
        }

        for (int precision : List.of(3, 4, 6, 9, 12)) {
            String type = "TIMESTAMP(%s) WITH TIME ZONE".formatted(precision);
            assertCastThroughVariant("TIMESTAMP '73326-09-11 20:14:45.247'", type, "TIMESTAMP '73326-09-11 20:14:45.247 UTC'");
            assertCastThroughVariant("TIMESTAMP '-69387-04-22 03:45:14.752'", type, "TIMESTAMP '-69387-04-22 03:45:14.752 UTC'");
        }

        for (int precision : List.of(6, 9, 12)) {
            assertCastThroughVariant("TIMESTAMP '73326-09-11 20:14:45.247999'", "TIMESTAMP(%s) WITH TIME ZONE".formatted(precision), "TIMESTAMP '73326-09-11 20:14:45.247999 UTC'");
        }

        assertCastThroughVariantFails("TIMESTAMP '73326-09-11 20:14:45.5'", "TIMESTAMP(1)", "TIMESTAMP(0) WITH TIME ZONE", "Out of range for timestamp with time zone: 2251799813686000");
        for (int precision : List.of(3, 4)) {
            assertCastThroughVariantFails("TIMESTAMP '73326-09-11 20:14:45.247999'", "TIMESTAMP(6)", "TIMESTAMP(%s) WITH TIME ZONE".formatted(precision), "Out of range for timestamp with time zone: 2251799813685248");
        }
    }

    @Test
    void testCastStringAtTimestampWithTimeZoneBound()
    {
        for (int precision : List.of(3, 4, 6, 9, 12)) {
            String type = "TIMESTAMP(%s) WITH TIME ZONE".formatted(precision);

            assertCastThroughVariant("VARCHAR '73326-09-11 20:14:45.247 UTC'", type, "TIMESTAMP '73326-09-11 20:14:45.247 UTC'");
            assertCastThroughVariant("VARCHAR '-69387-04-22 03:45:14.752'", type, "TIMESTAMP '-69387-04-22 03:45:14.752 UTC'");
        }

        for (int precision : List.of(0, 3, 4, 6, 9, 12)) {
            String type = "TIMESTAMP(%s) WITH TIME ZONE".formatted(precision);

            assertCastStringThroughVariantFails("73326-09-11 20:14:46 UTC", type);
            assertCastStringThroughVariantFails("-69387-04-22 03:45:14 UTC", type);
            assertCastStringThroughVariantFails("80000-01-01 00:00:00", type);
            assertCastStringThroughVariantFails("300000000-01-01 00:00:00", type);
            assertCastStringThroughVariantFails("99999999999-01-01", type);
            // the fraction is cut to 18 digits before it is parsed, so a fraction of any length rounds
            assertCastThroughVariant("VARCHAR '2020-01-01 00:00:00.%s'".formatted("1".repeat(50)), type, "TIMESTAMP '2020-01-01 00:00:00.111111111111 UTC'");
        }
    }

    @Test
    void testCastStringWithUnparsableNumberToTimestamp()
    {
        for (int precision : List.of(0, 3, 6, 9, 12)) {
            String type = "TIMESTAMP(%s)".formatted(precision);

            assertCastStringThroughVariantFails("99999999999-01-01", type);
            assertCastStringThroughVariantFails("-99999999999-01-01 00:00:00", type);
            // the fraction is cut to 18 digits before it is parsed, so a fraction of any length rounds
            assertCastThroughVariant("VARCHAR '2020-01-01 00:00:00.%s'".formatted("1".repeat(50)), type, "TIMESTAMP '2020-01-01 00:00:00.111111111111'");
        }
    }

    @Test
    void testCastStringWithSurroundingWhitespaceToTimestamp()
    {
        for (int precision : List.of(0, 3, 6, 9, 12)) {
            String type = "TIMESTAMP(%s)".formatted(precision);
            assertCastThroughVariant("VARCHAR ' 2020-01-02 03:04:05 '", type, "TIMESTAMP '2020-01-02 03:04:05'");
            assertCastThroughVariant("VARCHAR ' 2020-01-02 03:04:05 UTC '", type + " WITH TIME ZONE", "TIMESTAMP '2020-01-02 03:04:05 UTC'");
        }
    }

    private void assertCastThroughVariant(String value, String type, String expected)
    {
        String expectedValue = "CAST(%s AS %s)".formatted(expected, type);
        assertThat(assertions.expression("CAST(CAST(%s AS VARIANT) AS %s)".formatted(value, type)))
                .matches(expectedValue);
        assertThat(assertions.expression("CAST(CAST(a AS VARIANT) AS %s)".formatted(type))
                .binding("a", value))
                .matches(expectedValue);
    }

    private void assertCastStringThroughVariantFails(String value, String type)
    {
        String message = "Value cannot be cast to timestamp: " + value;
        assertTrinoExceptionThrownBy(assertions.expression("CAST(a AS %s)".formatted(type))
                .binding("a", "VARCHAR '%s'".formatted(value))::evaluate)
                .hasErrorCode(INVALID_CAST_ARGUMENT)
                .hasMessage(message);
        assertCastThroughVariantFails("VARCHAR '%s'".formatted(value), "VARCHAR", type, message);
    }

    private void assertCastThroughVariantFails(String value, String valueType, String type, String message)
    {
        assertTrinoExceptionThrownBy(assertions.expression("CAST(CAST(%s AS VARIANT) AS %s)".formatted(value, type))::evaluate)
                .hasErrorCode(INVALID_CAST_ARGUMENT)
                .hasMessage(message);

        for (String expression : List.of(
                "CAST(CAST(a AS VARIANT) AS %2$s)",
                "CAST(CAST(ARRAY[a] AS VARIANT) AS ARRAY(%2$s))",
                "CAST(CAST(MAP(ARRAY['k'], ARRAY[a]) AS VARIANT) AS MAP(VARCHAR, %2$s))",
                "CAST(CAST(CAST(ROW(a) AS ROW(x %1$s)) AS VARIANT) AS ROW(x %2$s))")) {
            assertTrinoExceptionThrownBy(assertions.expression(expression.formatted(valueType, type))
                    .binding("a", value)::evaluate)
                    .hasErrorCode(INVALID_CAST_ARGUMENT)
                    .hasMessage(message);
        }
    }

    @Test
    void testCastWithUuid()
    {
        UUID uuid = UUID.fromString("123e4567-e89b-12d3-a456-426655440000");

        assertCastToVariant("UUID '123e4567-e89b-12d3-a456-426655440000'", uuid);

        assertCastFromVariant(Variant.ofUuid(uuid), "UUID", uuid.toString());
        assertCastFromVariant(Variant.ofString(uuid.toString()), "UUID", uuid.toString());

        assertCastFromVariant(Variant.NULL_VALUE, "UUID", null);
    }

    @Test
    void testCastWithJson()
    {
        // STRING → JSON
        assertThat(assertions.expression("cast(a as JSON)")
                .binding("a", toVariantLiteral(Variant.ofString("hello"))))
                .isEqualTo("\"hello\"");
        assertThat(assertions.expression("cast(a as JSON)")
                .binding("a", toVariantLiteral(Variant.ofString("emoji 😊"))))
                .isEqualTo("\"emoji 😊\"");
        assertThat(assertions.expression("cast(a as JSON)")
                .binding("a", toVariantLiteral(Variant.ofString("中文字符"))))
                .isEqualTo("\"中文字符\"");

        // BOOLEAN → JSON
        assertThat(assertions.expression("cast(a as JSON)")
                .binding("a", toVariantLiteral(Variant.ofBoolean(true))))
                .isEqualTo("true");

        assertThat(assertions.expression("cast(a as JSON)")
                .binding("a", toVariantLiteral(Variant.ofBoolean(false))))
                .isEqualTo("false");

        // TINYINT → JSON
        assertThat(assertions.expression("cast(a as JSON)")
                .binding("a", toVariantLiteral(Variant.ofByte((byte) 5))))
                .isEqualTo("5");

        // SMALLINT → JSON
        assertThat(assertions.expression("cast(a as JSON)")
                .binding("a", toVariantLiteral(Variant.ofShort((short) -7))))
                .isEqualTo("-7");

        // INTEGER → JSON
        assertThat(assertions.expression("cast(a as JSON)")
                .binding("a", toVariantLiteral(Variant.ofInt(123_456))))
                .isEqualTo("123456");

        // BIGINT → JSON
        assertThat(assertions.expression("cast(a as JSON)")
                .binding("a", toVariantLiteral(Variant.ofLong(1234L))))
                .isEqualTo("1234");

        // DECIMAL → JSON
        BigDecimal decimal = new BigDecimal("1234.50");
        assertThat(assertions.expression("cast(a as JSON)")
                .binding("a", toVariantLiteral(Variant.ofDecimal(decimal))))
                .isEqualTo("1234.50");

        // REAL → JSON
        assertThat(assertions.expression("cast(a as JSON)")
                .binding("a", toVariantLiteral(Variant.ofFloat(1.5f))))
                .isEqualTo("1.5");

        // DOUBLE → JSON
        assertThat(assertions.expression("cast(a as JSON)")
                .binding("a", toVariantLiteral(Variant.ofDouble(1.5d))))
                .isEqualTo("1.5");

        // DATE → JSON (string)
        LocalDate date = LocalDate.of(2024, 10, 24);
        assertThat(assertions.expression("cast(a as JSON)")
                .binding("a", toVariantLiteral(Variant.ofDate(date))))
                .isEqualTo("\"2024-10-24\"");

        // TIMESTAMP_MICROS_NTZ → JSON (string)
        assertThat(assertions.expression("cast(a as JSON)")
                .binding("a", toVariantLiteral(
                        Variant.ofTimestampMicrosNtz(LocalDateTime.parse("2024-10-24T12:34:56.123456")))))
                .isEqualTo("\"2024-10-24 12:34:56.123456\"");

        // TIMESTAMP_MICROS_UTC → JSON (string with zone)
        assertThat(assertions.expression("cast(a as JSON)")
                .binding("a", toVariantLiteral(
                        Variant.ofTimestampMicrosUtc(Instant.parse("2024-10-24T12:34:56.123456Z")))))
                .isEqualTo("\"2024-10-24 12:34:56.123456 UTC\"");

        // TIMESTAMP_NANOS_NTZ → JSON (string)
        assertThat(assertions.expression("cast(a as JSON)")
                .binding("a", toVariantLiteral(
                        Variant.ofTimestampNanosNtz(LocalDateTime.parse("2024-10-24T12:34:56.123456789")))))
                .isEqualTo("\"2024-10-24 12:34:56.123456789\"");

        // TIMESTAMP_NANOS_UTC → JSON (string with zone)
        assertThat(assertions.expression("cast(a as JSON)")
                .binding("a", toVariantLiteral(
                        Variant.ofTimestampNanosUtc(Instant.parse("2024-10-24T12:34:56.123456789Z")))))
                .isEqualTo("\"2024-10-24 12:34:56.123456789 UTC\"");

        // UUID → JSON (string)
        UUID uuid = UUID.fromString("123e4567-e89b-12d3-a456-426655440000");
        assertThat(assertions.expression("cast(a as JSON)")
                .binding("a", toVariantLiteral(Variant.ofUuid(uuid))))
                .isEqualTo("\"123e4567-e89b-12d3-a456-426655440000\"");

        // BINARY → JSON (base64 string of "abc" → "YWJj")
        assertThat(assertions.expression("cast(a as JSON)")
                .binding("a", toVariantLiteral(Variant.ofBinary(utf8Slice("abc")))))
                .isEqualTo("\"YWJj\"");

        // ARRAY → JSON
        // Adjust to your actual array-construction helper if different
        Variant arrayVariant = Variant.ofArray(List.of(Variant.ofInt(1), Variant.ofString("two")));
        assertThat(assertions.expression("cast(a as JSON)")
                .binding("a", toVariantLiteral(arrayVariant)))
                .isEqualTo("[1,\"two\"]");

        // OBJECT → JSON
        // Adjust to your actual object-construction helper if different
        Variant objectVariant = Variant.ofObject(Map.of(
                utf8Slice("a"), Variant.ofInt(1),
                utf8Slice("b"), Variant.ofString("two")));
        assertThat(assertions.expression("cast(a as JSON)")
                .binding("a", toVariantLiteral(objectVariant)))
                .isEqualTo("{\"a\":1,\"b\":\"two\"}");

        // VARIANT primitive NULL → JSON 'null' (as a JSON value, not SQL NULL)
        assertThat(assertions.expression("cast(a as JSON)")
                .binding("a", toVariantLiteral(Variant.NULL_VALUE)))
                .isEqualTo("null");
    }

    @Test
    void testCastJsonPrimitivesToVariant()
    {
        assertThat(assertions.expression("CAST(a AS VARIANT)")
                .binding("a", "JSON 'null'"))
                .asInstanceOf(type(Variant.class))
                .extracting(Variant::isNull)
                .isEqualTo(true);

        assertCastToVariant("JSON 'true'", true);
        assertCastToVariant("JSON 'false'", false);

        assertCastToVariant("JSON '123'", 123);
        assertCastToVariant("JSON '1234567890123'", 1234567890123L);

        BigDecimal bigDecimal = new BigDecimal("12345678901234567890123456789012345678");
        assertCastToVariant("JSON '%s'".formatted(bigDecimal), bigDecimal);

        assertCastToVariant("JSON '1234.50'", 1234.5);

        assertCastToVariant("JSON '\"hello\"'", "hello");
        assertCastToVariant("JSON '\"emoji 😊\"'", "emoji 😊");

        assertCastToVariant("JSON '[]'", List.of());
        assertCastToVariant("JSON '[1, 2, 3]'", List.of(1, 2, 3));
        assertCastToVariant("JSON '{}'", Map.of());
        assertCastToVariant("JSON '{\"a\": 1, \"b\": \"two\"}'", Map.of("a", 1, "b", "two"));
    }

    @Test
    void testCastJsonIntegerWithMaxDecimalPrecisionToVariant()
    {
        BigDecimal maxDecimal = new BigDecimal("9".repeat(38));
        for (BigDecimal value : List.of(maxDecimal, maxDecimal.negate())) {
            assertCastToVariant("JSON '%s'".formatted(value), value);
            assertCastToVariant("JSON '[%s]'".formatted(value), List.of(value));
            assertCastToVariant("JSON '{\"a\": %s}'".formatted(value), Map.of("a", value));

            assertThat(assertions.expression("CAST(CAST(a AS VARIANT) AS DECIMAL(38, 0))")
                    .binding("a", "JSON '%s'".formatted(value)))
                    .isEqualTo(new SqlDecimal(value.unscaledValue(), 38, 0));
        }
    }

    @Test
    void testCastJsonIntegerExceedingDecimalPrecisionToVariant()
    {
        assertCastJsonIntegerToVariantFails(BigInteger.TEN.pow(38), 39);
        assertCastJsonIntegerToVariantFails(BigInteger.TWO.pow(127).subtract(BigInteger.ONE), 39);
        assertCastJsonIntegerToVariantFails(BigInteger.TWO.pow(127), 39);
        assertCastJsonIntegerToVariantFails(BigInteger.TEN.pow(39), 40);
        assertCastJsonIntegerToVariantFails(new BigInteger("1234567890".repeat(30)), 300);
    }

    private void assertCastJsonIntegerToVariantFails(BigInteger magnitude, int digits)
    {
        for (BigInteger value : List.of(magnitude, magnitude.negate())) {
            for (String json : List.of("%s", "[%s]", "{\"a\": %s}")) {
                assertTrinoExceptionThrownBy(() -> assertions.expression("CAST(a AS VARIANT)")
                        .binding("a", "JSON '%s'".formatted(json.formatted(value)))
                        .evaluate())
                        .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                        .hasMessage("JSON integer is out of range for VARIANT: %s digits, maximum is 38".formatted(digits));
            }
        }
    }

    @Test
    void testCastJsonArraysAndObjectsRoundTrip()
    {
        // Simple array
        assertThat(assertions.expression("CAST(CAST(a AS VARIANT) AS JSON)")
                .binding("a", "JSON '[1, 2, 3]'"))
                .isEqualTo("[1,2,3]");

        // Nested arrays and objects
        assertThat(assertions.expression("CAST(CAST(a AS VARIANT) AS JSON)")
                .binding("a", "JSON '{\"a\": [1, {\"b\": true}], \"c\": null}'"))
                .isEqualTo("{\"a\":[1,{\"b\":true}],\"c\":null}");

        // Empty array
        assertThat(assertions.expression("CAST(CAST(a AS VARIANT) AS JSON)")
                .binding("a", "JSON '[]'"))
                .isEqualTo("[]");

        // Empty object
        assertThat(assertions.expression("CAST(CAST(a AS VARIANT) AS JSON)")
                .binding("a", "JSON '{}'"))
                .isEqualTo("{}");
    }

    @Test
    void testCastNestingDepthLimit()
    {
        String deepest = "[".repeat(MAX_NESTING_DEPTH) + "1" + "]".repeat(MAX_NESTING_DEPTH);
        assertThat(assertions.expression("CAST(CAST(a AS VARIANT) AS JSON)")
                .binding("a", "JSON '%s'".formatted(deepest)))
                .isEqualTo(deepest);

        String deepestObject = "{\"a\":".repeat(MAX_NESTING_DEPTH - 2) + "[{},[],null,{\"b\":1}]" + "}".repeat(MAX_NESTING_DEPTH - 2);
        assertThat(assertions.expression("CAST(CAST(a AS VARIANT) AS JSON)")
                .binding("a", "JSON '%s'".formatted(deepestObject)))
                .isEqualTo(deepestObject);

        assertTrinoExceptionThrownBy(() -> assertions.expression("CAST(a AS VARIANT)")
                .binding("a", "JSON '[%s]'".formatted(deepest))
                .evaluate())
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("VARIANT nesting depth exceeds 1000");

        // An empty array or object can be the deepest value
        String deepestEmptyArray = "[".repeat(MAX_NESTING_DEPTH + 1) + "]".repeat(MAX_NESTING_DEPTH + 1);
        assertThat(assertions.expression("CAST(CAST(a AS VARIANT) AS JSON)")
                .binding("a", "JSON '%s'".formatted(deepestEmptyArray)))
                .isEqualTo(deepestEmptyArray);
        String deepestEmptyObject = "[".repeat(MAX_NESTING_DEPTH) + "{}" + "]".repeat(MAX_NESTING_DEPTH);
        assertThat(assertions.expression("CAST(CAST(a AS VARIANT) AS JSON)")
                .binding("a", "JSON '%s'".formatted(deepestEmptyObject)))
                .isEqualTo(deepestEmptyObject);
        assertTrinoExceptionThrownBy(() -> assertions.expression("CAST(a AS VARIANT)")
                .binding("a", "JSON '[%s]'".formatted(deepestEmptyArray))
                .evaluate())
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("VARIANT nesting depth exceeds 1000");

        // Casting a VARIANT to JSON applies the same limit
        assertThat(assertions.expression("CAST(a AS JSON)")
                .binding("a", toVariantLiteral(nestedEmptyArrays(MAX_NESTING_DEPTH))))
                .isEqualTo(deepestEmptyArray);
        assertTrinoExceptionThrownBy(() -> assertions.expression("CAST(a AS JSON)")
                .binding("a", toVariantLiteral(nestedEmptyArrays(MAX_NESTING_DEPTH + 1)))
                .evaluate())
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("VARIANT nesting depth exceeds 1000");

        // An array element or map value is nested in its container
        String shallower = "[".repeat(MAX_NESTING_DEPTH - 1) + "1" + "]".repeat(MAX_NESTING_DEPTH - 1);
        assertThat(assertions.expression("CAST(CAST(ARRAY[a] AS VARIANT) AS JSON)")
                .binding("a", "JSON '%s'".formatted(shallower)))
                .isEqualTo(deepest);
        assertTrinoExceptionThrownBy(() -> assertions.expression("CAST(ARRAY[a] AS VARIANT)")
                .binding("a", "JSON '%s'".formatted(deepest))
                .evaluate())
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("VARIANT nesting depth exceeds 1000");
        assertThat(assertions.expression("CAST(CAST(MAP(ARRAY['k'], ARRAY[a]) AS VARIANT) AS JSON)")
                .binding("a", "JSON '%s'".formatted(shallower)))
                .isEqualTo("{\"k\":%s}".formatted(shallower));
        assertTrinoExceptionThrownBy(() -> assertions.expression("CAST(MAP(ARRAY['k'], ARRAY[a]) AS VARIANT)")
                .binding("a", "JSON '%s'".formatted(deepest))
                .evaluate())
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("VARIANT nesting depth exceeds 1000");
        assertThat(assertions.expression("CAST(CAST(ARRAY[CAST(a AS VARIANT)] AS VARIANT) AS JSON)")
                .binding("a", "JSON '%s'".formatted(shallower)))
                .isEqualTo(deepest);
        assertTrinoExceptionThrownBy(() -> assertions.expression("CAST(ARRAY[CAST(a AS VARIANT)] AS VARIANT)")
                .binding("a", "JSON '%s'".formatted(deepest))
                .evaluate())
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("VARIANT nesting depth exceeds 1000");
    }

    @Test
    void testCastArrayWithNullNestedElementsToVariant()
    {
        // Array of arrays with a null element
        assertThat(assertions.expression("CAST(CAST(a AS VARIANT) AS JSON)")
                .binding("a", "ARRAY[ARRAY[1, 2], NULL, ARRAY[3]]"))
                .isEqualTo("[[1,2],null,[3]]");

        // Array of maps with a null element
        assertThat(assertions.expression("CAST(CAST(a AS VARIANT) AS JSON)")
                .binding("a", "ARRAY[MAP(ARRAY['a'], ARRAY[1]), NULL]"))
                .isEqualTo("[{\"a\":1},null]");

        // Array of rows with a null element
        assertThat(assertions.expression("CAST(CAST(a AS VARIANT) AS JSON)")
                .binding("a", "ARRAY[CAST(ROW(1, 'x') AS ROW(i INTEGER, s VARCHAR)), NULL]"))
                .isEqualTo("[{\"i\":1,\"s\":\"x\"},null]");
    }

    @Test
    void testCastMapWithNullNestedValuesToVariant()
    {
        // Map with a null array value
        assertThat(assertions.expression("CAST(CAST(a AS VARIANT) AS JSON)")
                .binding("a", "MAP(ARRAY['k1', 'k2'], ARRAY[ARRAY[1, 2], NULL])"))
                .isEqualTo("{\"k1\":[1,2],\"k2\":null}");

        // Map with a null map value
        assertThat(assertions.expression("CAST(CAST(a AS VARIANT) AS JSON)")
                .binding("a", "MAP(ARRAY['k1', 'k2'], ARRAY[MAP(ARRAY['x'], ARRAY[1]), NULL])"))
                .isEqualTo("{\"k1\":{\"x\":1},\"k2\":null}");
    }

    @Test
    void testCastArrayOfRealToVariant()
    {
        // ARRAY(REAL) — element type is primitive with java type long.
        // type.getObject(block, position) is the wrong API here: RealType inherits
        // the default which throws.
        assertThat(assertions.expression("CAST(CAST(a AS VARIANT) AS JSON)")
                .binding("a", "ARRAY[REAL '1.5', REAL '2.5', NULL]"))
                .isEqualTo("[1.5,2.5,null]");

        // Nested: ARRAY(ARRAY(REAL)) routes the outer through ArrayVariantWriter
        // with element type ARRAY(REAL); the inner array then routes through
        // PrimitiveArrayVariantWriter. Element nulls at the outer level matter.
        assertThat(assertions.expression("CAST(CAST(a AS VARIANT) AS JSON)")
                .binding("a", "ARRAY[ARRAY[REAL '1.5', REAL '2.5'], NULL, ARRAY[REAL '3.5']]"))
                .isEqualTo("[[1.5,2.5],null,[3.5]]");
    }

    @Test
    void testCastJsonToVariantMetadataAndFieldOrdering()
    {
        // Top-level array of objects with different field sets and order
        // This exercises:
        //  * global metadata over the whole JSON tree
        //  * object-field encoding sorted by UTF-8 name (via Slice sort)
        //  * correct field-id assignment per object
        String json =
                """
                [
                  {"b": 1, "a": 2},
                  {"c": 3, "a": 4}
                ]
                """;

        assertThat(assertions.expression("CAST(a AS VARIANT)")
                .binding("a", "JSON '%s'".formatted(json)))
                .asInstanceOf(type(Variant.class))
                .satisfies(variant -> {
                    assertThat(variant.metadata().isSorted()).isTrue();
                    // Root is an array
                    List<Variant> elements = variant.arrayElements().toList();
                    assertThat(elements).hasSize(2);

                    Metadata metadata = variant.metadata();

                    int idA = metadata.id(utf8Slice("a"));
                    int idB = metadata.id(utf8Slice("b"));
                    int idC = metadata.id(utf8Slice("c"));

                    // First object: {"b":1,"a":2}
                    Variant object1 = elements.getFirst();
                    // verify fields are written in sorted order by field name UTF-8 bytes
                    assertThat(object1.objectFields().toList())
                            .extracting(ObjectFieldIdValue::fieldId)
                            .containsExactly(idA, idB);

                    assertThat(object1.getObjectField(idA).orElseThrow().getInt()).isEqualTo(2);
                    assertThat(object1.getObjectField(idB).orElseThrow().getInt()).isEqualTo(1);

                    // Second object: {"c":3,"a":4}
                    Variant object2 = elements.get(1);
                    // verify fields are written in sorted order by field name UTF-8 bytes
                    assertThat(object2.objectFields().toList())
                            .extracting(ObjectFieldIdValue::fieldId)
                            .containsExactly(idA, idC);

                    assertThat(object2.getObjectField(idA).orElseThrow().getInt()).isEqualTo(4);
                    assertThat(object2.getObjectField(idC).orElseThrow().getInt()).isEqualTo(3);
                });
    }

    @Test
    void testCastJsonToVariantUtf8FieldOrdering()
    {
        // Use some non-ASCII field names to exercise the Slice/UTF-8 sort.
        // These are chosen just to make sure we're not assuming ASCII-only.
        String json =
                """
                {
                  "é": 1,
                  "e": 2,
                  "Ω": 3
                }
                """;

        assertThat(assertions.expression("CAST(a AS VARIANT)")
                .binding("a", "JSON '%s'".formatted(json)))
                .asInstanceOf(type(Variant.class))
                .satisfies(variant -> {
                    Metadata metadata = variant.metadata();
                    assertThat(metadata.isSorted()).isTrue();

                    // Binary UTF-8 ordering: "e" < "é" < "Ω"
                    assertThat(metadata.get(0)).isEqualTo(utf8Slice("e"));
                    assertThat(metadata.get(1)).isEqualTo(utf8Slice("é"));
                    assertThat(metadata.get(2)).isEqualTo(utf8Slice("Ω"));

                    // Object fields should reference those metadata entries
                    assertThat(variant.objectFields()
                            .map(ObjectFieldIdValue::fieldId)
                            .map(metadata::get)
                            .map(Slice::toStringUtf8)
                            .toList())
                            .containsExactly("e", "é", "Ω");
                });

        // Also round-trip JSON -> VARIANT -> JSON structurally
        assertThat(assertions.expression("CAST(CAST(a AS VARIANT) AS JSON)")
                .binding("a", "JSON '%s'".formatted(json.replace("'", "''"))))
                .isEqualTo("{\"e\":2,\"é\":1,\"Ω\":3}");
    }

    @Test
    void testVariantToArrayCast()
    {
        Variant arrayVariant = Variant.ofArray(Arrays.asList(
                Variant.ofBoolean(true),
                Variant.ofByte((byte) 10),
                Variant.ofShort((short) 20),
                Variant.ofInt(30),
                Variant.ofLong(40),
                Variant.ofFloat(50),
                Variant.ofDouble(60),
                Variant.ofString("70")));
        // VARIANT -> ARRAY<INTEGER>
        assertThat(assertions.expression("cast(a as ARRAY<INTEGER>)")
                .binding("a", toVariantLiteral(arrayVariant)))
                .asInstanceOf(list(Integer.class))
                .containsExactly(1, 10, 20, 30, 40, 50, 60, 70);

        // VARIANT -> ARRAY<TINYINT>
        assertThat(assertions.expression("cast(a as ARRAY<TINYINT>)")
                .binding("a", toVariantLiteral(arrayVariant)))
                .asInstanceOf(list(Byte.class))
                .containsExactly((byte) 1, (byte) 10, (byte) 20, (byte) 30, (byte) 40, (byte) 50, (byte) 60, (byte) 70);

        // VARIANT -> ARRAY<VARIANT>
        assertThat(assertions.expression("cast(a as ARRAY<VARIANT>)")
                .binding("a", toVariantLiteral(arrayVariant)))
                .asInstanceOf(list(Variant.class))
                .satisfies(list -> {
                    assertThat(list).hasSize(8);
                    assertThat((Variant) list.get(0)).extracting(Variant::getBoolean).isEqualTo(true);
                    assertThat((Variant) list.get(3)).extracting(Variant::getInt).isEqualTo(30);
                    assertThat((Variant) list.get(7)).extracting(variant -> variant.getString().toStringUtf8()).isEqualTo("70");
                });

        Variant jsonArrayVariant = Variant.ofArray(List.of(Variant.ofInt(1), Variant.ofString("two")));
        assertThat(assertions.expression("cast(cast(a as ARRAY<JSON>) as JSON)")
                .binding("a", toVariantLiteral(jsonArrayVariant)))
                .isEqualTo("[1,\"two\"]");

        Variant jsonArrayWithObjectAndNull = Variant.ofArray(List.of(
                Variant.ofObject(Map.of(utf8Slice("k"), Variant.ofInt(1))),
                Variant.NULL_VALUE));
        assertThat(assertions.expression("CAST(a AS ARRAY(JSON))")
                .binding("a", toVariantLiteral(jsonArrayWithObjectAndNull)))
                .asInstanceOf(list(String.class))
                .containsExactly("{\"k\":1}", null);

        // Off-spec Java-string-ordered small object remapped under a sorted dictionary
        assertThat(assertions.expression("CAST(CAST(ARRAY[decode_variant(X'0102000307EFBDB1F09F9880', X'0202010000020405610562')] AS VARIANT)[1][U&'\\FF71'] AS VARCHAR)"))
                .isEqualTo("b");
    }

    @Test
    void testVariantToRowCast()
    {
        assertCastFromVariant(Variant.NULL_VALUE, "ROW(a INTEGER)", null);
        assertCastFromVariant(Variant.NULL_VALUE, "MAP(VARCHAR, INTEGER)", null);

        // Field names match the lowercase form of the variant field name, and unknown fields are ignored
        Variant object = Variant.ofObject(Map.of(
                utf8Slice("Name"), Variant.ofString("alice"),
                utf8Slice("ÉTAT"), Variant.ofInt(7),
                utf8Slice("extra"), Variant.ofBoolean(true)));
        assertThat(assertions.expression("CAST(a AS ROW(name VARCHAR, \"état\" INTEGER, missing BIGINT))")
                .binding("a", toVariantLiteral(object)))
                .asInstanceOf(list(Object.class))
                .containsExactly("alice", 7, null);

        Variant array = Variant.ofArray(Arrays.asList(
                Variant.ofObject(Map.of(utf8Slice("KEY"), Variant.ofString("a"), utf8Slice("value"), Variant.ofString("x"))),
                Variant.ofObject(Map.of(utf8Slice("key"), Variant.ofString("b"))),
                Variant.NULL_VALUE));
        assertThat(assertions.expression("CAST(a AS ARRAY(ROW(key VARCHAR, value VARCHAR)))")
                .binding("a", toVariantLiteral(array)))
                .asInstanceOf(list(List.class))
                .containsExactly(
                        Arrays.asList("a", "x"),
                        Arrays.asList("b", null),
                        null);

        assertCastFromVariantThrows(Variant.ofObject(Map.of(utf8Slice("Name"), Variant.ofString("a"), utf8Slice("NAME"), Variant.ofString("b"))), "ROW(name VARCHAR)")
                .hasErrorCode(INVALID_CAST_ARGUMENT)
                .hasMessage("Duplicate field: name");
        assertCastFromVariantThrows(Variant.ofObject(Map.of(utf8Slice("état"), Variant.ofString("a"), utf8Slice("ÉTAT"), Variant.ofString("b"))), "ROW(\"état\" VARCHAR)")
                .hasErrorCode(INVALID_CAST_ARGUMENT)
                .hasMessage("Duplicate field: état");
        // The Kelvin sign lowercases to an ASCII k, so duplicates are detected across the ASCII and Unicode paths
        assertCastFromVariantThrows(Variant.ofObject(Map.of(utf8Slice("K"), Variant.ofString("a"), utf8Slice("\u212A"), Variant.ofString("b"))), "ROW(k VARCHAR)")
                .hasErrorCode(INVALID_CAST_ARGUMENT)
                .hasMessage("Duplicate field: k");

        // More than 255 fields need a 4-byte count and 2-byte field ids
        assertThat(assertions.expression("CAST(a AS ROW(a299 INTEGER))")
                .binding("a", toVariantLiteral(objectVariantWithManyFields(300, "a"))))
                .asInstanceOf(list(Object.class))
                .containsExactly(299);

        assertThat(assertions.expression("CAST(a AS ROW(a ARRAY(INTEGER)))")
                .binding("a", toVariantLiteral(Variant.ofObject(Map.of(utf8Slice("a"), Variant.ofArray(List.of(Variant.ofInt(1), Variant.ofInt(2))))))))
                .asInstanceOf(list(Object.class))
                .containsExactly(List.of(1, 2));

        // An empty array with 3-byte offsets is the last value, so its offset ends the data
        assertThat(assertions.expression("CAST(decode_variant(X'1101000161', X'02010000050B00000000') AS ROW(a ARRAY(INTEGER)))"))
                .asInstanceOf(list(Object.class))
                .containsExactly(List.of());

        // Long ASCII field names (> 8 bytes), shared 8-byte prefix collision, and non-ASCII byte after the first 8 bytes
        Variant longNames = Variant.ofObject(Map.of(
                utf8Slice("LongField9"), Variant.ofInt(9),
                utf8Slice("LongFieldX"), Variant.ofInt(99),
                utf8Slice("SixteenByteName!"), Variant.ofInt(16),
                utf8Slice("SeventeenByteName"), Variant.ofInt(17),
                utf8Slice("Prefix12É"), Variant.ofInt(20)));
        assertThat(assertions.expression("CAST(a AS ROW(longfield9 INTEGER, \"sixteenbytename!\" INTEGER, seventeenbytename INTEGER, \"prefix12é\" INTEGER))")
                .binding("a", toVariantLiteral(longNames)))
                .asInstanceOf(list(Object.class))
                .containsExactly(9, 16, 17, 20);

        // Cached field-id lookup across elements in ARRAY(ROW(...)) with known, unknown, missing, and long names
        Variant cachedArray = Variant.ofArray(List.of(
                Variant.ofObject(Map.of(
                        utf8Slice("LongField9"), Variant.ofInt(1),
                        utf8Slice("extra"), Variant.ofString("skip"),
                        utf8Slice("Name"), Variant.ofString("first"))),
                Variant.ofObject(Map.of(
                        utf8Slice("LongField9"), Variant.ofInt(2),
                        utf8Slice("extra"), Variant.ofString("skip2"))),
                Variant.ofObject(Map.of(
                        utf8Slice("Name"), Variant.ofString("a".repeat(80))))));
        assertThat(assertions.expression("CAST(a AS ARRAY(ROW(longfield9 INTEGER, name VARCHAR)))")
                .binding("a", toVariantLiteral(cachedArray)))
                .asInstanceOf(list(List.class))
                .containsExactly(
                        Arrays.asList(1, "first"),
                        Arrays.asList(2, null),
                        Arrays.asList(null, "a".repeat(80)));

        // Duplicate detection via cached field-id lookup in a later array element
        Variant duplicateInSecondElement = Variant.ofArray(List.of(
                Variant.ofObject(Map.of(utf8Slice("K"), Variant.ofString("ok"))),
                Variant.ofObject(Map.of(utf8Slice("K"), Variant.ofString("a"), utf8Slice("\u212A"), Variant.ofString("b")))));
        assertCastFromVariantThrows(duplicateInSecondElement, "ARRAY(ROW(k VARCHAR))")
                .hasErrorCode(INVALID_CAST_ARGUMENT)
                .hasMessage("Duplicate field: k");
    }

    @Test
    void testArrayToVariantCast()
    {
        List<Integer> intElements = Arrays.asList(1, 10, 20, 30, 40, 50, 60, 70);
        String intArrayLiteral = intElements.stream()
                .map(String::valueOf)
                .collect(Collectors.joining(", ", "ARRAY[", "]"));
        assertCastToVariant(intArrayLiteral, intElements);

        List<String> stringElements = Arrays.asList("one", "two", "three");
        String stringArrayLiteral = stringElements.stream()
                .map(value -> "'" + value + "'")
                .collect(Collectors.joining(", ", "ARRAY[", "]"));
        assertCastToVariant(stringArrayLiteral, stringElements);
    }

    @Test
    void testMapToVariantCast()
    {
        // Basic map cast (string keys, primitive values)
        // Variant preserves key case
        assertCastToVariant(
                "MAP(ARRAY['banAna', 'appLE', 'chERry'], ARRAY[2, 1, 3])",
                Map.of(
                        "appLE", 1,
                        "banAna", 2,
                        "chERry", 3));

        // Nested map values (generic map writer path)
        assertCastToVariant(
                "MAP(ARRAY['b', 'a'], ARRAY[MAP(ARRAY['y'], ARRAY[10]), MAP(ARRAY['x'], ARRAY[20])])",
                Map.of(
                        "a", Map.of("x", 20),
                        "b", Map.of("y", 10)));

        // Map values that are arrays (generic map writer path)
        assertCastToVariant(
                "MAP(ARRAY['b', 'a'], ARRAY[ARRAY[1, 2, 3], ARRAY[4, 5]])",
                Map.of(
                        "a", List.of(4, 5),
                        "b", List.of(1, 2, 3)));

        // Note, duplicate keys and null keys cannot be tested easily because Trino MAP constructor
        // itself enforces non-null unique keys. This could be done with a custom function,
        // but is not worth the effort.
    }

    @Test
    void testRowToVariantCast()
    {
        // Trino fields are always in upper-case and this is preserved in Variant
        assertCastToVariant(
                "ROW(1 AS a, 'two' AS b, TRUE AS c)",
                Map.of(
                        "A", 1,
                        "B", "two",
                        "C", true));

        assertCastToVariant(
                "ROW('two' AS b, 1 AS a, TRUE AS c)",
                Map.of(
                        "A", 1,
                        "B", "two",
                        "C", true));

        String oneOfEverythingRowLiteral =
                """
                ROW(
                  NULL AS a,
                  TRUE AS b,
                  123 AS c,
                  1234567890123 AS d,
                  1234.56 AS e,
                  REAL '1.5' AS f,
                  'hello' AS g,
                  DATE '2024-10-24' AS h,
                  TIMESTAMP '2024-10-24 12:34:56.123456' AS i,
                  UUID '123e4567-e89b-12d3-a456-426655440000' AS j,
                  ARRAY[1, 2, 3] AS k,
                  ROW('y' as x, 10 as z) AS l
                )
                """;
        Map<String, Object> expectedMap = new LinkedHashMap<>();
        expectedMap.put("A", null);
        expectedMap.put("B", true);
        expectedMap.put("C", 123);
        expectedMap.put("D", 1234567890123L);
        expectedMap.put("E", new BigDecimal("1234.56"));
        expectedMap.put("F", 1.5f);
        expectedMap.put("G", "hello");
        expectedMap.put("H", LocalDate.of(2024, 10, 24));
        expectedMap.put("I", LocalDateTime.of(2024, 10, 24, 12, 34, 56, 123456000));
        expectedMap.put("J", UUID.fromString("123e4567-e89b-12d3-a456-426655440000"));
        expectedMap.put("K", List.of(1, 2, 3));
        expectedMap.put("L", Map.of(
                "X", "y",
                "Z", 10));

        assertCastToVariant(oneOfEverythingRowLiteral, expectedMap);
    }

    @Test
    void testVariantLeafNoMetadataIsCopied()
    {
        Variant leaf = Variant.ofInt(123);

        assertThat(assertions.expression("cast(a as VARIANT)")
                .binding("a", "ARRAY[%s, %s]".formatted(
                        toVariantLiteral(leaf),
                        toVariantLiteral(leaf))))
                .asInstanceOf(type(Variant.class))
                .satisfies(variant -> {
                    assertThat(variant.metadata().dictionarySize()).isEqualTo(0);
                    assertThat(variant.arrayElements()
                            .map(Variant::getInt)
                            .toList())
                            .isEqualTo(List.of(123, 123));
                });
    }

    @Test
    void testVariantLeafSameSizeRemap()
    {
        Variant leaf1 = Variant.ofObject(Map.of(
                utf8Slice("b"), Variant.ofInt(1),
                utf8Slice("a"), Variant.ofString("x")));

        Variant leaf2 = Variant.ofObject(Map.of(
                utf8Slice("c"), Variant.ofInt(2)));

        assertThat(assertions.expression("cast(a as VARIANT)")
                .binding("a", "ARRAY[%s, %s]".formatted(
                        toVariantLiteral(leaf1),
                        toVariantLiteral(leaf2))))
                .asInstanceOf(type(Variant.class))
                .satisfies(variant -> {
                    assertThat(variant.metadata().dictionarySize()).isEqualTo(3);
                    assertThat(variant.metadata().isSorted()).isTrue();

                    assertThat(variant.arrayElements()
                            .map(Variant::toObject)
                            .toList())
                            .isEqualTo(List.of(
                                    Map.of("a", "x", "b", 1),
                                    Map.of("c", 2)));
                });
    }

    @Test
    void testVariantLeafResizeRemap()
    {
        Variant big = objectVariantWithManyFields(260, "a");

        Variant small = Variant.ofObject(Map.of(
                utf8Slice("z"), Variant.ofInt(7)));

        assertThat(assertions.expression("cast(a as VARIANT)")
                .binding("a", "ARRAY[%s, %s]".formatted(
                        toVariantLiteral(big),
                        toVariantLiteral(small))))
                .asInstanceOf(type(Variant.class))
                .satisfies(variant -> {
                    assertThat(variant.metadata().dictionarySize()).isGreaterThan(256);
                    assertThat(variant.metadata().isSorted()).isTrue();

                    List<Variant> elements = variant.arrayElements().toList();
                    assertThat(elements).hasSize(2);
                    assertThat(elements.get(1).toObject()).isEqualTo(Map.of("z", 7));
                });
    }

    @Test
    void testVariantLeafDeepRecursionRemap()
    {
        Variant leaf = Variant.ofObject(ImmutableSortedMap.of(
                utf8Slice("outer"),
                Variant.ofObject(Map.of(
                        utf8Slice("inner"), Variant.ofArray(List.of(
                                Variant.ofObject(Map.of(utf8Slice("x"), Variant.ofInt(10))),
                                Variant.ofObject(Map.of(utf8Slice("y"), Variant.ofInt(20)))))))));

        Variant big = objectVariantWithManyFields(300, "a");

        assertThat(assertions.expression("cast(a as VARIANT)")
                .binding("a", "ARRAY[%s, %s]".formatted(
                        toVariantLiteral(big),
                        toVariantLiteral(leaf))))
                .asInstanceOf(type(Variant.class))
                .satisfies(variant -> {
                    assertThat(variant.metadata().dictionarySize()).isGreaterThan(256);
                    assertThat(variant.metadata().isSorted()).isTrue();

                    List<Variant> elements = variant.arrayElements().toList();
                    assertThat(elements).hasSize(2);
                    assertThat(elements.get(1).toObject())
                            .isEqualTo(Map.of(
                                    "outer", Map.of(
                                            "inner", List.of(
                                                    Map.of("x", 10),
                                                    Map.of("y", 20)))));
                });
    }

    @Test
    void testVariantLeafArraySameSizeRemapCopiesArrayHeader()
    {
        // Big object contributes lots of metadata entries, but stays < 256 so field-id width stays 1 byte.
        Variant big = objectVariantWithManyFields(200, "a");

        // Leaf is an ARRAY whose elements are OBJECTs. Variant.ofArray() will normalize the leaf's
        // metadata before the outer cast sees it, but the outer cast still merges in big's names and
        // remaps the nested field ids while staying in SAME_SIZE territory (1-byte ids).
        Metadata leafMetadata = Metadata.of(List.of(utf8Slice("b"), utf8Slice("a")));
        Variant leafArray = Variant.ofArray(List.of(
                createObjectWithSortedFields(leafMetadata, List.of(
                        new ObjectField(0, Variant.ofInt(1)),
                        new ObjectField(1, Variant.ofString("x")))),
                createObjectWithSortedFields(leafMetadata, List.of(
                        new ObjectField(0, Variant.ofInt(2)),
                        new ObjectField(1, Variant.ofString("y"))))));

        assertThat(assertions.expression("cast(a as VARIANT)")
                .binding("a", "ARRAY[%s, %s]".formatted(
                        toVariantLiteral(big),
                        toVariantLiteral(leafArray))))
                .asInstanceOf(type(Variant.class))
                .satisfies(variant -> {
                    // Ensure we stayed in SAME_SIZE territory (unsigned byte ids)
                    assertThat(variant.metadata().dictionarySize()).isLessThanOrEqualTo(256);
                    assertThat(variant.metadata().isSorted()).isTrue();

                    List<Variant> elements = variant.arrayElements().toList();
                    assertThat(elements).hasSize(2);

                    // Second element is the leaf ARRAY; verify semantics survived remap.
                    assertThat(elements.get(1).toObject())
                            .isEqualTo(List.of(
                                    Map.of("a", "x", "b", 1),
                                    Map.of("a", "y", "b", 2)));
                });
    }

    private static Variant objectVariantWithManyFields(int fieldCount, String prefix)
    {
        List<Slice> names = new ArrayList<>(fieldCount);
        List<ObjectField> fields = new ArrayList<>(fieldCount);
        for (int i = 0; i < fieldCount; i++) {
            // fixed width keeps lexicographic ordering predictable
            Slice name = utf8Slice("%s%03d".formatted(prefix, i));
            names.add(name);
            fields.add(new ObjectField(i, Variant.ofInt(i)));
        }
        return createObjectWithSortedFields(Metadata.of(names), fields);
    }

    @Test
    void testArrayToVariantCastWithVariantElements()
    {
        Variant leaf1 = createObjectWithSortedFields(
                Metadata.of(List.of(utf8Slice("b"), utf8Slice("a"))),
                List.of(
                        new ObjectField(0, Variant.ofInt(1)),
                        new ObjectField(1, Variant.ofString("x"))));

        Variant leaf2 = createObjectWithSortedFields(
                Metadata.of(List.of(utf8Slice("c"), utf8Slice("a"))),
                List.of(
                        new ObjectField(0, Variant.ofInt(2)),
                        new ObjectField(1, Variant.ofInt(3))));

        assertCastToVariant(
                "ARRAY[%s, %s]".formatted(toVariantLiteral(leaf1), toVariantLiteral(leaf2)),
                List.of(
                        Map.of("a", "x", "b", 1),
                        Map.of("a", 3, "c", 2)));
    }

    @Test
    void testMapToVariantCastWithVariantValues()
    {
        Variant leaf1 = createObjectWithSortedFields(
                Metadata.of(List.of(utf8Slice("b"), utf8Slice("a"))),
                List.of(
                        new ObjectField(0, Variant.ofInt(1)),
                        new ObjectField(1, Variant.ofString("x"))));

        Variant leaf2 = createObjectWithSortedFields(
                Metadata.of(List.of(utf8Slice("c"), utf8Slice("a"))),
                List.of(
                        new ObjectField(0, Variant.ofInt(2)),
                        new ObjectField(1, Variant.ofInt(3))));

        assertCastToVariant(
                "MAP(ARRAY['k2', 'k1'], ARRAY[%s, %s])".formatted(toVariantLiteral(leaf2), toVariantLiteral(leaf1)),
                Map.of(
                        "k1", Map.of("a", "x", "b", 1),
                        "k2", Map.of("a", 3, "c", 2)));
    }

    @Test
    void testRowToVariantCastWithVariantFields()
    {
        Variant leaf1 = createObjectWithSortedFields(
                Metadata.of(List.of(utf8Slice("b"), utf8Slice("a"))),
                List.of(
                        new ObjectField(0, Variant.ofInt(1)),
                        new ObjectField(1, Variant.ofString("x"))));

        Variant leaf2 = createObjectWithSortedFields(
                Metadata.of(List.of(utf8Slice("c"), utf8Slice("a"))),
                List.of(
                        new ObjectField(0, Variant.ofInt(2)),
                        new ObjectField(1, Variant.ofInt(3))));

        assertCastToVariant(
                "ROW(%s AS v1, 10 AS x, %s AS v2)".formatted(toVariantLiteral(leaf1), toVariantLiteral(leaf2)),
                Map.of(
                        "V1", Map.of("a", "x", "b", 1),
                        "X", 10,
                        "V2", Map.of("a", 3, "c", 2)));
    }

    @Test
    void testArrayDereference()
    {
        Variant arrayVariant = Variant.fromObject(List.of(10, true, "😊"));

        assertThat(assertions.expression("a[1]")
                .binding("a", toVariantLiteral(arrayVariant)))
                .asInstanceOf(type(Variant.class))
                .extracting(Variant::getInt)
                .isEqualTo(10);
        assertThat(assertions.expression("a[3]")
                .binding("a", toVariantLiteral(arrayVariant)))
                .asInstanceOf(type(Variant.class))
                .extracting(variant -> variant.getString().toStringUtf8())
                .isEqualTo("😊");

        // out of bounds is an error
        assertTrinoExceptionThrownBy(() -> assertions.expression("a[0]")
                .binding("a", toVariantLiteral(arrayVariant))
                .evaluate())
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("VARIANT array indices start at 1");
        assertTrinoExceptionThrownBy(() -> assertions.expression("a[4]")
                .binding("a", toVariantLiteral(arrayVariant))
                .evaluate())
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("VARIANT array subscript must be less than or equal to array length: 4 > 3");
        assertTrinoExceptionThrownBy(() -> assertions.expression("a[-4]")
                .binding("a", toVariantLiteral(arrayVariant))
                .evaluate())
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("VARIANT array subscript is negative: -4");

        assertTrinoExceptionThrownBy(() -> assertions.expression("a[1]")
                .binding("a", toVariantLiteral(Variant.ofInt(1)))
                .evaluate())
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("VARIANT value is int32, not an array");
    }

    @Test
    void testObjectDereference()
    {
        Variant arrayVariant = createObjectWithSortedFields(
                Metadata.of(List.of(utf8Slice("apple"), utf8Slice("BANANA"), utf8Slice("c"))),
                List.of(
                        new ObjectField(1, Variant.ofInt(10)),
                        new ObjectField(2, Variant.ofBoolean(true)),
                        new ObjectField(0, Variant.ofString("😊"))));

        assertThat(assertions.expression("a['apple']")
                .binding("a", toVariantLiteral(arrayVariant)))
                .asInstanceOf(type(Variant.class))
                .extracting(variant -> variant.getString().toStringUtf8())
                .isEqualTo("😊");
        assertThat(assertions.expression("a['BANANA']")
                .binding("a", toVariantLiteral(arrayVariant)))
                .asInstanceOf(type(Variant.class))
                .extracting(Variant::getInt)
                .isEqualTo(10);
        assertThat(assertions.expression("a['c']")
                .binding("a", toVariantLiteral(arrayVariant)))
                .asInstanceOf(type(Variant.class))
                .extracting(Variant::getBoolean)
                .isEqualTo(true);

        // unknown key returns null
        assertThat(assertions.expression("a['unknown']")
                .binding("a", toVariantLiteral(arrayVariant)))
                .isNull();

        // keys are case sensitive
        assertThat(assertions.expression("a['Apple']")
                .binding("a", toVariantLiteral(arrayVariant)))
                .isNull();
        assertThat(assertions.expression("a['banana']")
                .binding("a", toVariantLiteral(arrayVariant)))
                .isNull();

        assertTrinoExceptionThrownBy(() -> assertions.expression("a['apple']")
                .binding("a", toVariantLiteral(Variant.ofInt(1)))
                .evaluate())
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("VARIANT value is int32, not an object");
    }

    // The elements of an array and the output of UNNEST are regions of a larger block.
    // Operators that keep values in flat memory must size each value at its position in the region.
    @Test
    void testFlatValuesFromBlockRegions()
    {
        assertThat(assertions.query(
                """
                SELECT count(DISTINCT v)
                FROM (VALUES
                        transform(sequence(1, 600), x -> CAST(CAST(x AS JSON) AS VARIANT)),
                        transform(sequence(601, 1200), x -> CAST(CAST(x AS JSON) AS VARIANT)),
                        transform(sequence(1201, 1800), x -> CAST(CAST(x AS JSON) AS VARIANT))) t(a)
                CROSS JOIN UNNEST(a) u(v)
                """))
                .matches("VALUES BIGINT '1800'");

        String arrays =
                """
                (VALUES
                    (1, CAST(ARRAY[1, 2] AS ARRAY(VARIANT))),
                    (2, CAST(ARRAY['three', 'four'] AS ARRAY(VARIANT))),
                    (3, CAST(ARRAY[1, 2] AS ARRAY(VARIANT)))) t(k, a)
                """;
        assertThat(assertions.query("SELECT DISTINCT a FROM " + arrays))
                .matches("VALUES CAST(ARRAY[1, 2] AS ARRAY(VARIANT)), CAST(ARRAY['three', 'four'] AS ARRAY(VARIANT))");
        assertThat(assertions.query("SELECT a, count(*) FROM " + arrays + " GROUP BY a"))
                .matches("VALUES (CAST(ARRAY[1, 2] AS ARRAY(VARIANT)), BIGINT '2'), (CAST(ARRAY['three', 'four'] AS ARRAY(VARIANT)), BIGINT '1')");
        assertThat(assertions.query("SELECT array_agg(a ORDER BY k) FROM " + arrays))
                .matches("VALUES ARRAY[CAST(ARRAY[1, 2] AS ARRAY(VARIANT)), CAST(ARRAY['three', 'four'] AS ARRAY(VARIANT)), CAST(ARRAY[1, 2] AS ARRAY(VARIANT))]");
        assertThat(assertions.query("SELECT histogram(a) FROM " + arrays))
                .matches("VALUES MAP(ARRAY[CAST(ARRAY[1, 2] AS ARRAY(VARIANT)), CAST(ARRAY['three', 'four'] AS ARRAY(VARIANT))], ARRAY[BIGINT '2', BIGINT '1'])");

        assertThat(assertions.query(
                """
                SELECT k, a IN (SELECT b FROM (VALUES
                        CAST(ARRAY[1, 2] AS ARRAY(VARIANT)),
                        CAST(ARRAY[2] AS ARRAY(VARIANT)),
                        CAST(ARRAY[3] AS ARRAY(VARIANT))) u(b))
                FROM (VALUES
                    (1, CAST(ARRAY[1] AS ARRAY(VARIANT))),
                    (2, CAST(ARRAY[2] AS ARRAY(VARIANT))),
                    (3, CAST(ARRAY[3] AS ARRAY(VARIANT))),
                    (4, CAST(ARRAY[1, 2] AS ARRAY(VARIANT)))) t(k, a)
                """))
                .matches("VALUES (1, false), (2, true), (3, true), (4, true)");

        // over VALUES, the planner evaluates array_histogram for each row on its own, so UNNEST keeps the arrays in one block
        assertThat(assertions.query(
                """
                SELECT array_histogram(a)
                FROM UNNEST(ARRAY[
                    CAST(ARRAY[1, 2, 1] AS ARRAY(VARIANT)),
                    CAST(ARRAY['three', 'three'] AS ARRAY(VARIANT))]) t(a)
                """))
                .matches(
                        """
                        VALUES
                            MAP(ARRAY[CAST(1 AS VARIANT), CAST(2 AS VARIANT)], ARRAY[BIGINT '2', BIGINT '1']),
                            MAP(ARRAY[CAST('three' AS VARIANT)], ARRAY[BIGINT '2'])
                        """);
    }

    private void assertTimestampCastToVariant(String sqlLiteral, PrimitiveType expectedType, Object expectedValue)
    {
        assertCastToVariant(sqlLiteral, expectedValue);

        assertThat(assertions.expression("CAST(a AS VARIANT)")
                .binding("a", sqlLiteral))
                .asInstanceOf(type(Variant.class))
                .extracting(Variant::primitiveType)
                .isEqualTo(expectedType);

        assertThat(assertions.expression("CAST(a AS VARIANT)")
                .binding("a", "ARRAY[%s]".formatted(sqlLiteral)))
                .asInstanceOf(type(Variant.class))
                .extracting(variant -> variant.getArrayElement(0).primitiveType())
                .isEqualTo(expectedType);
    }

    private void assertCastToVariant(String sqlLiteral, Object expected)
    {
        assertThat(assertions.expression("CAST(a as VARIANT)")
                .binding("a", sqlLiteral))
                .asInstanceOf(type(Variant.class))
                .extracting(Variant::toObject)
                .isEqualTo(expected);

        assertThat(assertions.expression("CAST(a AS VARIANT)")
                .binding("a", "ARRAY[%s, %s, %s]".formatted(sqlLiteral, sqlLiteral, sqlLiteral)))
                .asInstanceOf(type(Variant.class))
                .extracting(Variant::toObject)
                .isEqualTo(Arrays.asList(expected, expected, expected));

        assertThat(assertions.expression("CAST(a AS VARIANT)")
                .binding("a", "MAP(ARRAY['key1', 'key2', 'key3'], ARRAY[%s, %s, %s])".formatted(sqlLiteral, sqlLiteral, sqlLiteral)))
                .asInstanceOf(type(Variant.class))
                .extracting(Variant::toObject)
                .isEqualTo(Map.of(
                        "key1", expected,
                        "key2", expected,
                        "key3", expected));

        assertThat(assertions.expression("CAST(a AS VARIANT)")
                .binding("a", "ROW(%s AS col1, %s AS col2, %s AS col3)".formatted(sqlLiteral, sqlLiteral, sqlLiteral)))
                .asInstanceOf(type(Variant.class))
                .extracting(Variant::toObject)
                .isEqualTo(Map.of(
                        "COL1", expected,
                        "COL2", expected,
                        "COL3", expected));

        assertThat(assertions.expression("CAST(a as VARIANT) = CAST(b as VARIANT)")
                .binding("a", sqlLiteral)
                .binding("b", sqlLiteral))
                .isEqualTo(true);

        assertThat(assertions.expression("CAST(a as VARIANT) = CAST(b as VARIANT)")
                .binding("a", "ARRAY[%s, %s, %s]".formatted(sqlLiteral, sqlLiteral, sqlLiteral))
                .binding("b", "ARRAY[%s, %s, %s]".formatted(sqlLiteral, sqlLiteral, sqlLiteral)))
                .isEqualTo(true);

        assertThat(assertions.expression("CAST(a as VARIANT) = CAST(b as VARIANT)")
                .binding("a", "MAP(ARRAY['key1', 'key2', 'key3'], ARRAY[%s, %s, %s])".formatted(sqlLiteral, sqlLiteral, sqlLiteral))
                .binding("b", "MAP(ARRAY['key1', 'key2', 'key3'], ARRAY[%s, %s, %s])".formatted(sqlLiteral, sqlLiteral, sqlLiteral)))
                .isEqualTo(true);

        assertThat(assertions.expression("CAST(a as VARIANT) = CAST(b as VARIANT)")
                .binding("a", "ROW(%s AS col1, %s AS col2, %s AS col3)".formatted(sqlLiteral, sqlLiteral, sqlLiteral))
                .binding("b", "ROW(%s AS col1, %s AS col2, %s AS col3)".formatted(sqlLiteral, sqlLiteral, sqlLiteral)))
                .isEqualTo(true);
    }

    private void assertCastFromVariant(Variant variant, String type, Object value)
    {
        assertThat(assertions.expression("CAST(a as %s)".formatted(type))
                .binding("a", toVariantLiteral(variant)))
                .isEqualTo(value);

        assertThat(assertions.expression("CAST(a AS ARRAY<%s>)".formatted(type))
                .binding("a", toVariantLiteral(Variant.ofArray(Arrays.asList(variant, variant, variant)))))
                .asInstanceOf(list(Object.class))
                .containsExactly(value, value, value);

        assertThat(assertions.expression("CAST(a AS MAP<VARCHAR, %s>)".formatted(type))
                .binding(
                        "a",
                        toVariantLiteral(createObjectWithSortedFields(
                                Metadata.of(List.of(utf8Slice("key1"), utf8Slice("key2"), utf8Slice("key3"))),
                                List.of(
                                        new ObjectField(0, variant),
                                        new ObjectField(1, variant),
                                        new ObjectField(2, variant))))))
                .asInstanceOf(map(String.class, Object.class))
                .containsExactly(
                        entry("key1", value),
                        entry("key2", value),
                        entry("key3", value));

        assertThat(assertions.expression("CAST(a AS ROW(col1 %s, col2 %s, col3 %s))".formatted(type, type, type))
                .binding(
                        "a",
                        toVariantLiteral(createObjectWithSortedFields(
                                Metadata.of(List.of(utf8Slice("col1"), utf8Slice("col2"), utf8Slice("col3"))),
                                List.of(
                                        new ObjectField(0, variant),
                                        new ObjectField(1, variant),
                                        new ObjectField(2, variant))))))
                .asInstanceOf(list(Object.class))
                .containsExactly(value, value, value);
    }

    private TrinoExceptionAssert assertCastFromVariantThrows(Variant variant, String type)
    {
        return assertTrinoExceptionThrownBy(() -> assertions.expression("CAST(a as %s)".formatted(type))
                .binding("a", toVariantLiteral(variant))
                .evaluate());
    }

    private static String toVariantLiteral(Variant variant)
    {
        String hexMetadata = VarbinaryFunctions.toHex(variant.metadata().toSlice()).toStringUtf8();
        String hexValue = VarbinaryFunctions.toHex(variant.data()).toStringUtf8();
        return String.format("decode_variant(X'%s', X'%s')", hexMetadata, hexValue);
    }

    // An empty array nested in single-element arrays
    private static Variant nestedEmptyArrays(int depth)
    {
        Slice value = Variant.EMPTY_ARRAY.data();
        for (int i = 0; i < depth; i++) {
            Slice array = Slices.allocate(encodedArraySize(1, value.length()));
            encodeArray(List.of(value), array, 0);
            value = array;
        }
        return Variant.from(Metadata.EMPTY_METADATA, value);
    }

    private static Variant createObjectWithSortedFields(Metadata metadata, List<ObjectField> fields)
    {
        return Variant.from(metadata, encodeObjectWithSortedFields(fields));
    }

    // Builds a variant with the exact specified field order. Variants by spec are required to have fields sorted ordered by field name.
    // This method assumes that the caller has already sorted the fields by field name.
    // This method is necessary to build test variants without global sorting in the metadata dictionary, as all convenience methods
    // on Variant build a metadata dictionary with global sorting.
    private static Slice encodeObjectWithSortedFields(List<ObjectField> fields)
    {
        int expectedSize = encodedObjectSize(
                fields.stream()
                        .mapToInt(ObjectField::fieldId)
                        .max()
                        .orElse(0),
                fields.size(),
                fields.stream()
                        .mapToInt(field -> field.variantValue().length())
                        .sum());
        Slice output = Slices.allocate(expectedSize);

        int written = encodeObject(
                fields.size(),
                i -> fields.get(i).fieldId(),
                i -> fields.get(i).variantValue(),
                output,
                0);
        verify(written == expectedSize, "written size does not match expected size");
        return output;
    }

    private record ObjectField(int fieldId, Slice variantValue)
    {
        private ObjectField(int fieldId, Variant variant)
        {
            this(fieldId, variant.data());
            assertThat(variant.metadata()).isEqualTo(Metadata.EMPTY_METADATA);
        }
    }
}
