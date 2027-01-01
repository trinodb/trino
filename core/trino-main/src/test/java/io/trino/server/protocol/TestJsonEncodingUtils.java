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
package io.trino.server.protocol;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.ImmutableList;
import io.airlift.json.JsonMapperProvider;
import io.airlift.slice.Slices;
import io.trino.Session;
import io.trino.client.ClientCapabilities;
import io.trino.client.CloseableIterator;
import io.trino.client.Column;
import io.trino.client.EncodedVariant;
import io.trino.client.QueryDataDecoder;
import io.trino.client.Row;
import io.trino.client.spooling.DataAttributes;
import io.trino.client.spooling.encoding.JsonQueryDataDecoder;
import io.trino.json.JsonItems;
import io.trino.server.protocol.spooling.QueryDataEncoder;
import io.trino.server.protocol.spooling.ServerQueryDataJacksonModule;
import io.trino.server.protocol.spooling.encoding.JsonQueryDataEncoder;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.AbstractIntType;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.LongTimeWithTimeZone;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.SqlTime;
import io.trino.spi.type.SqlTimeWithTimeZone;
import io.trino.spi.type.SqlTimestamp;
import io.trino.spi.type.SqlTimestampWithTimeZone;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimeWithTimeZoneType;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.type.UuidType;
import io.trino.spi.variant.Variant;
import io.trino.type.LongInterval;
import org.junit.jupiter.api.Test;
import tools.jackson.core.JsonGenerator;
import tools.jackson.databind.json.JsonMapper;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.math.LongMath.pow;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createBlockOfReals;
import static io.trino.block.BlockAssertions.createBooleansBlock;
import static io.trino.block.BlockAssertions.createCharsBlock;
import static io.trino.block.BlockAssertions.createDoublesBlock;
import static io.trino.block.BlockAssertions.createIntsBlock;
import static io.trino.block.BlockAssertions.createSmallintsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.block.BlockAssertions.createTinyintsBlock;
import static io.trino.block.BlockAssertions.createTypedLongsBlock;
import static io.trino.server.protocol.JsonEncodingUtils.createTypeEncoder;
import static io.trino.server.protocol.ProtocolUtil.createColumn;
import static io.trino.server.protocol.TestJsonEncodingUtils.TypedColumn.typed;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateTimeEncoding.packTimeWithTimeZone;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.IntervalField.DAY;
import static io.trino.spi.type.IntervalField.SECOND;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_SECOND;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.UuidType.javaUuidToTrinoUuid;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.type.IntervalDayTimeType.createIntervalDayTimeType;
import static io.trino.type.IpAddressType.IPADDRESS;
import static io.trino.type.JsonType.JSON;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Collections.singletonList;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.toList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestJsonEncodingUtils
{
    private static final JsonMapper SERVER_MAPPER = new JsonMapperProvider()
            .withModules(Set.of(new ServerQueryDataJacksonModule()))
            .get();

    protected QueryDataEncoder createEncoder(Session session, List<OutputColumn> columns)
    {
        return new JsonQueryDataEncoder.Factory(SERVER_MAPPER).create(session, columns);
    }

    protected QueryDataDecoder createDecoder(List<Column> columns, boolean supportsVariantBinary)
    {
        return new JsonQueryDataDecoder.Factory().create(columns, DataAttributes.empty(), supportsVariantBinary);
    }

    protected void assertEncoded(byte[] encoded, String expectedJson)
    {
        assertThat(new String(encoded, UTF_8)).isEqualTo(expectedJson);
    }

    @Test
    public void testInvalidSpecializedValues()
            throws IOException
    {
        assertThat(JsonEncodingUtils.class.desiredAssertionStatus()).isTrue();
        assertInvalidSpecializedValue(DecimalType.createDecimalType(1, 0), 10L);
        assertInvalidSpecializedValue(DecimalType.createDecimalType(19, 0), Int128.valueOf("10000000000000000000"));
        assertInvalidSpecializedValue(TimeType.createTimeType(3), 1L);
        assertInvalidSpecializedValue(TimeType.createTimeType(12), -1L);
        assertInvalidSpecializedValue(TimeWithTimeZoneType.createTimeWithTimeZoneType(3), packTimeWithTimeZone(1, 0));
        assertInvalidSpecializedValue(TimeWithTimeZoneType.createTimeWithTimeZoneType(12), new LongTimeWithTimeZone(PICOSECONDS_PER_DAY, 0));
        assertInvalidSpecializedValue(TimestampType.createTimestampType(3), 1L);
        assertInvalidSpecializedValue(TimestampType.createTimestampType(9), new LongTimestamp(0, 1));
        assertInvalidSpecializedValue(TimestampWithTimeZoneType.createTimestampWithTimeZoneType(0), packDateTimeWithZone(1, TimeZoneKey.UTC_KEY));
        assertInvalidSpecializedValue(TimestampWithTimeZoneType.createTimestampWithTimeZoneType(6), LongTimestampWithTimeZone.fromEpochMillisAndFraction(0, 1, TimeZoneKey.UTC_KEY));
    }

    private static void assertInvalidSpecializedValue(Type type, Object value)
            throws IOException
    {
        BlockBuilder builder = type.createBlockBuilder(null, 1);
        writeNativeValue(type, builder, value);
        Block block = builder.build();
        for (boolean parametric : List.of(false, true)) {
            try (JsonGenerator generator = SERVER_MAPPER.createGenerator(new ByteArrayOutputStream())) {
                assertThatThrownBy(() -> createTypeEncoder(type, parametric, true, true, true).encode(generator, block, 0))
                        .isInstanceOf(IllegalArgumentException.class);
            }
        }
    }

    @Test
    public void testDecimalSerialization()
            throws IOException
    {
        for (int precision : new int[] {1, 18, 19, 38}) {
            for (int scale : new int[] {0, precision / 2, precision}) {
                DecimalType type = DecimalType.createDecimalType(precision, scale);
                String max = "9".repeat(precision);
                BlockBuilder builder = type.createBlockBuilder(null, 4);
                List<String> values = new ArrayList<>(List.of("0", "1", "-1", max, "-" + max));
                Random random = new Random(0);
                for (int i = 0; i < 50; i++) {
                    BigInteger value = new BigInteger(127, random).mod(BigInteger.TEN.pow(precision));
                    values.add(value.toString());
                    values.add(value.negate().toString());
                }
                for (String value : values) {
                    if (type.isShort()) {
                        type.writeLong(builder, Long.parseLong(value));
                    }
                    else {
                        type.writeObject(builder, Int128.valueOf(value));
                    }
                }
                builder.appendNull();
                assertSpecializedEncoding(type, builder.build());
            }
        }
    }

    @Test
    public void testDateSerialization()
            throws IOException
    {
        assertSpecializedEncoding(DATE, createTypedLongsBlock(DATE, null, -2147483648L, -719529L, -1L, 0L, 1L, 2932897L, 2147483647L));
    }

    @Test
    public void testTemporalSerialization()
            throws IOException
    {
        for (int precision = 0; precision <= 12; precision++) {
            long unit = pow(10, 12 - precision);
            TimeType timeType = TimeType.createTimeType(precision);
            TimeWithTimeZoneType timeWithTimeZoneType = TimeWithTimeZoneType.createTimeWithTimeZoneType(precision);
            TimestampType timestampType = TimestampType.createTimestampType(precision);
            TimestampWithTimeZoneType timestampWithTimeZoneType = TimestampWithTimeZoneType.createTimestampWithTimeZoneType(precision);
            BlockBuilder times = timeType.createBlockBuilder(null, 20);
            BlockBuilder timesWithTimeZone = timeWithTimeZoneType.createBlockBuilder(null, 100);
            BlockBuilder timestamps = timestampType.createBlockBuilder(null, 20);
            BlockBuilder timestampsWithTimeZone = timestampWithTimeZoneType.createBlockBuilder(null, 100);
            for (long picos : new long[] {0, 1, 499_999_999, 500_000_000, 999_999_999, 999_999_999_999L, PICOSECONDS_PER_DAY - 1}) {
                picos = (picos / unit) * unit;
                timeType.writeLong(times, picos);
                for (int offset : new int[] {-840, -345, 0, 345, 840}) {
                    if (timeWithTimeZoneType.isShort()) {
                        timeWithTimeZoneType.writeLong(timesWithTimeZone, packTimeWithTimeZone(picos / 1000, offset));
                    }
                    else {
                        timeWithTimeZoneType.writeObject(timesWithTimeZone, new LongTimeWithTimeZone(picos, offset));
                    }
                }
            }
            for (long seconds : new long[] {-377736739200L, -86401, -1, 0, 1, 1711846799, 253402300800L}) {
                for (long fraction : new long[] {0, 499_999_999, 500_000_000, PICOSECONDS_PER_SECOND - 1}) {
                    fraction = (fraction / unit) * unit;
                    long epochMicros = seconds * 1_000_000 + fraction / 1_000_000;
                    if (timestampType.isShort()) {
                        timestampType.writeLong(timestamps, epochMicros);
                    }
                    else {
                        timestampType.writeObject(timestamps, new LongTimestamp(epochMicros, (int) (fraction % 1_000_000)));
                    }
                    for (String zone : List.of("UTC", "Europe/Warsaw", "America/Los_Angeles", "+05:45")) {
                        TimeZoneKey zoneKey = TimeZoneKey.getTimeZoneKey(zone);
                        long epochMillis = seconds * 1000 + fraction / 1_000_000_000;
                        if (timestampWithTimeZoneType.isShort()) {
                            timestampWithTimeZoneType.writeLong(timestampsWithTimeZone, packDateTimeWithZone(epochMillis, zoneKey));
                        }
                        else {
                            timestampWithTimeZoneType.writeObject(timestampsWithTimeZone, LongTimestampWithTimeZone.fromEpochMillisAndFraction(epochMillis, (int) (fraction % 1_000_000_000), zoneKey));
                        }
                    }
                }
            }
            times.appendNull();
            timesWithTimeZone.appendNull();
            timestamps.appendNull();
            timestampsWithTimeZone.appendNull();
            assertSpecializedEncoding(timeType, times.build());
            assertSpecializedEncoding(timeWithTimeZoneType, timesWithTimeZone.build());
            assertSpecializedEncoding(timestampType, timestamps.build());
            assertSpecializedEncoding(timestampWithTimeZoneType, timestampsWithTimeZone.build());
        }
    }

    private void assertSpecializedEncoding(Type type, Block block)
            throws IOException
    {
        int dictionarySize = block.getPositionCount();
        int[] positions = new int[dictionarySize];
        for (int i = 0; i < positions.length; i++) {
            positions[i] = positions.length - i - 1;
        }
        // Repeated IDs (4x dictionary size + nonzero region offset) ensure the cached dictionary writer is exercised
        int regionOffset = 3;
        int cachedLength = dictionarySize * 4;
        int[] repeatedIds = new int[cachedLength + regionOffset];
        for (int i = 0; i < repeatedIds.length; i++) {
            repeatedIds[i] = (repeatedIds.length - i - 1) % dictionarySize;
        }
        Block cachedDictRegion = DictionaryBlock.create(repeatedIds.length, block, repeatedIds).getRegion(regionOffset, cachedLength);
        for (Block input : List.of(
                block,
                DictionaryBlock.create(positions.length, block, positions),
                cachedDictRegion,
                RunLengthEncodedBlock.create(block.getSingleValueBlock(0), 5),
                RunLengthEncodedBlock.create(block.getSingleValueBlock(block.getPositionCount() - 1), 5))) {
            for (boolean parametric : List.of(false, true)) {
                Session session = sessionWithoutCapability(ClientCapabilities.PARAMETRIC_DATETIME);
                if (parametric) {
                    session = sessionWithCapability(ClientCapabilities.PARAMETRIC_DATETIME);
                }
                List<List<Object>> expected = new ArrayList<>();
                for (int position = 0; position < input.getPositionCount(); position++) {
                    Object value = type.getObjectValue(input, position);
                    if (!parametric) {
                        value = switch (value) {
                            case SqlTime time -> time.roundTo(3);
                            case SqlTimeWithTimeZone time -> time.roundTo(3);
                            case SqlTimestamp timestamp -> timestamp.roundTo(3);
                            case SqlTimestampWithTimeZone timestamp -> timestamp.roundTo(3);
                            case null, default -> value;
                        };
                    }
                    expected.add(singletonList(value == null ? null : value.toString()));
                }
                ByteArrayOutputStream output = new ByteArrayOutputStream();
                QueryDataEncoder encoder = newEncoder(session, List.of(typed("value", type)));
                try {
                    encoder.encodeTo(output, List.of(new Page(input)));
                }
                finally {
                    encoder.close();
                }
                assertEncoded(output.toByteArray(), SERVER_MAPPER.writeValueAsString(expected));
                assertThat(parseJson(List.of(typed("value", type)), output.toByteArray()))
                        .describedAs("%s, parametric=%s, block=%s", type, parametric, input.getClass().getSimpleName())
                        .isEqualTo(expected);
            }
        }
    }

    @Test
    public void testInvalidJson()
            throws IOException
    {
        List<TypedColumn> columns = ImmutableList.of(typed("col0", BIGINT));

        assertInvalidJson(columns, "invalid", "Unrecognized token 'invalid'");
        assertInvalidJson(columns, "", "Expected start of an array, but got null");
        assertInvalidJson(columns, "[[]", "Unexpected token END_ARRAY");
        assertInvalidJson(columns, "[[", "Unexpected end-of-input");
        assertInvalidJson(columns, "[[5", "Unexpected end-of-input");
        assertInvalidJson(columns, "[[5]", "Unexpected end-of-input");
        assertInvalidJson(columns, "[[5],]", "Unexpected character (']' (code 93))");
        assertInvalidJson(columns, "[[5][]", "Unexpected character ('[' (code 91))");

        assertThat(parseJson(columns, "[[5]]")).isEqualTo(List.of(List.of(5L)));
    }

    @Test
    public void testBigintSerialization()
            throws IOException
    {
        List<TypedColumn> columns = ImmutableList.of(typed("col0", BIGINT));
        Page page = page(createTypedLongsBlock(BIGINT, 1L, 2L, 3L, 4L));

        assertThat(roundTrip(columns, page, "[[1],[2],[3],[4]]"))
                .isEqualTo(column(1L, 2L, 3L, 4L));
    }

    @Test
    public void testBigintArraySerialization()
            throws IOException
    {
        ArrayType arrayType = new ArrayType(BIGINT);
        List<TypedColumn> columns = ImmutableList.of(typed("col0", arrayType));
        ArrayBlockBuilder blockBuilder = arrayType.createBlockBuilder(null, 10);

        blockBuilder.buildEntry(builder -> {
            for (int i = 0; i < 10; i++) {
                BIGINT.writeLong(builder, i);
            }
        });

        Page page = page(blockBuilder.build());
        assertThat(roundTrip(columns, page, "[[[0,1,2,3,4,5,6,7,8,9]]]"))
                .isEqualTo(column(List.of(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L)));
    }

    @Test
    public void testIntervalDayTimeSerialization()
            throws IOException
    {
        Type type = createIntervalDayTimeType(DAY, SECOND, 9, 6);
        List<TypedColumn> columns = ImmutableList.of(typed("col0", type));
        BlockBuilder blockBuilder = type.createBlockBuilder(null, 1);
        type.writeLong(blockBuilder, 1_234_567L); // 1.234567 seconds

        // A client that advertises PARAMETRIC_INTERVAL receives every declared fractional digit
        roundTrip(columns, page(blockBuilder.build()), "[[\"0 00:00:01.234567\"]]");
    }

    @Test
    public void testIntervalDayTimeWithoutParametricIntervalSerialization()
            throws IOException
    {
        Type type = createIntervalDayTimeType(DAY, SECOND, 9, 6);
        List<TypedColumn> columns = ImmutableList.of(typed("col0", type));
        BlockBuilder blockBuilder = type.createBlockBuilder(null, 1);
        type.writeLong(blockBuilder, 1_234_567L); // 1.234567 seconds

        // Without the capability the value is rounded to the legacy three-digit millisecond form,
        // which a client from before parametric intervals parses as milliseconds
        roundTrip(
                sessionWithoutCapability(ClientCapabilities.PARAMETRIC_INTERVAL),
                columns,
                false,
                page(blockBuilder.build()),
                "[[\"0 00:00:01.235\"]]");
    }

    @Test
    public void testLongIntervalSerialization()
            throws IOException
    {
        Type type = createIntervalDayTimeType(DAY, SECOND, 9, 12);
        List<TypedColumn> columns = ImmutableList.of(typed("col0", type));
        BlockBuilder builder = type.createBlockBuilder(null, 2);
        type.writeObject(builder, new LongInterval(1_234_567L, 890_123));
        type.writeObject(builder, new LongInterval(-1_234_568L, 109_877));
        Page page = page(builder.build());
        roundTrip(columns, page, "[[\"0 00:00:01.234567890123\"],[\"-0 00:00:01.234567890123\"]]");
        roundTrip(sessionWithoutCapability(ClientCapabilities.PARAMETRIC_INTERVAL),
                columns,
                false,
                page,
                "[[\"0 00:00:01.235\"],[\"-0 00:00:01.235\"]]");

        ArrayType arrayType = new ArrayType(type);
        ArrayBlockBuilder array = arrayType.createBlockBuilder(null, 1);
        array.buildEntry(values -> type.writeObject(values, new LongInterval(1_234_567L, 890_123)));
        roundTrip(ImmutableList.of(typed("col0", arrayType)), page(array.build()), "[[[\"0 00:00:01.234567890123\"]]]");
    }

    @Test
    public void testIntegerSerialization()
            throws IOException
    {
        List<TypedColumn> columns = ImmutableList.of(typed("col0", INTEGER));
        Page page = page(createIntsBlock(1, 2, 3, 4));

        assertThat(roundTrip(columns, page, "[[1],[2],[3],[4]]"))
                .isEqualTo(column(1, 2, 3, 4));
    }

    @Test
    public void testIntegerArraySerialization()
            throws IOException
    {
        ArrayType arrayType = new ArrayType(INTEGER);
        List<TypedColumn> columns = ImmutableList.of(typed("col0", arrayType));
        ArrayBlockBuilder blockBuilder = arrayType.createBlockBuilder(null, 10);

        blockBuilder.buildEntry(builder -> {
            for (int i = 0; i < 10; i++) {
                INTEGER.writeLong(builder, i);
            }
        });

        Page page = page(blockBuilder.build());
        assertThat(roundTrip(columns, page, "[[[0,1,2,3,4,5,6,7,8,9]]]"))
                .isEqualTo(column(List.of(0, 1, 2, 3, 4, 5, 6, 7, 8, 9)));
    }

    @Test
    public void testTinyintSerialization()
            throws IOException
    {
        List<TypedColumn> columns = ImmutableList.of(typed("col0", TINYINT));
        Page page = page(createTinyintsBlock(1, 2, 3, 4));

        assertThat(roundTrip(columns, page, "[[1],[2],[3],[4]]"))
                .isEqualTo(column((byte) 1, (byte) 2, (byte) 3, (byte) 4));
    }

    @Test
    public void testTinyintArraySerialization()
            throws IOException
    {
        ArrayType arrayType = new ArrayType(TINYINT);
        List<TypedColumn> columns = ImmutableList.of(typed("col0", arrayType));
        ArrayBlockBuilder blockBuilder = arrayType.createBlockBuilder(null, 5);

        blockBuilder.buildEntry(builder -> {
            for (int i = 0; i < 5; i++) {
                TINYINT.writeLong(builder, i);
            }
            builder.appendNull();
        });

        Page page = page(blockBuilder.build());
        assertThat(roundTrip(columns, page, "[[[0,1,2,3,4,null]]]"))
                .isEqualTo(column(array((byte) 0, (byte) 1, (byte) 2, (byte) 3, (byte) 4, null)));
    }

    @Test
    public void testSmallintSerialization()
            throws IOException
    {
        List<TypedColumn> columns = ImmutableList.of(typed("col0", SMALLINT));
        Page page = page(createSmallintsBlock(1, 2, 3, 4));

        assertThat(roundTrip(columns, page, "[[1],[2],[3],[4]]"))
                .isEqualTo(column((short) 1, (short) 2, (short) 3, (short) 4));
    }

    @Test
    public void testSmallintArraySerialization()
            throws IOException
    {
        ArrayType arrayType = new ArrayType(SMALLINT);
        List<TypedColumn> columns = ImmutableList.of(typed("col0", arrayType));
        ArrayBlockBuilder blockBuilder = arrayType.createBlockBuilder(null, 5);

        blockBuilder.buildEntry(builder -> {
            for (int i = 0; i < 5; i++) {
                SMALLINT.writeLong(builder, i);
            }
            builder.appendNull();
        });

        Page page = page(blockBuilder.build());
        assertThat(roundTrip(columns, page, "[[[0,1,2,3,4,null]]]"))
                .isEqualTo(column(array((short) 0, (short) 1, (short) 2, (short) 3, (short) 4, null)));
    }

    @Test
    public void testDoubleSerialization()
            throws IOException
    {
        List<TypedColumn> columns = ImmutableList.of(typed("col0", DOUBLE));
        Page page = page(createDoublesBlock(1.0d, 2.11d, 3.11d, 4.13d, Double.NaN));

        assertThat(roundTrip(columns, page, "[[1.0],[2.11],[3.11],[4.13],[\"NaN\"]]"))
                .isEqualTo(column(1.0d, 2.11d, 3.11d, 4.13d, Double.NaN));
    }

    @Test
    public void testDoubleArraySerialization()
            throws IOException
    {
        ArrayType arrayType = new ArrayType(DOUBLE);
        List<TypedColumn> columns = ImmutableList.of(typed("col0", arrayType));
        ArrayBlockBuilder blockBuilder = arrayType.createBlockBuilder(null, 5);

        blockBuilder.buildEntry(builder -> {
            for (int i = 0; i < 5; i++) {
                DOUBLE.writeDouble(builder, i);
            }
            builder.appendNull();
        });

        Page page = page(blockBuilder.build());
        assertThat(roundTrip(columns, page, "[[[0.0,1.0,2.0,3.0,4.0,null]]]"))
                .isEqualTo(column(array(0.0d, 1.0d, 2.0d, 3.0d, 4.0d, null)));
    }

    @Test
    public void testRealSerialization()
            throws IOException
    {
        List<TypedColumn> columns = ImmutableList.of(typed("col0", REAL));
        Page page = page(createBlockOfReals(1.0f, 2.11f, 3.11f, 4.13f, Float.NaN));

        assertThat(roundTrip(columns, page, "[[1.0],[2.11],[3.11],[4.13],[\"NaN\"]]"))
                .isEqualTo(column(1.0f, 2.11f, 3.11f, 4.13f, Float.NaN));
    }

    @Test
    public void testRealArraySerialization()
            throws IOException
    {
        ArrayType arrayType = new ArrayType(REAL);
        List<TypedColumn> columns = ImmutableList.of(typed("col0", arrayType));
        ArrayBlockBuilder blockBuilder = arrayType.createBlockBuilder(null, 7);

        blockBuilder.buildEntry(builder -> {
            for (int i = 0; i < 5; i++) {
                REAL.writeFloat(builder, i);
            }
            builder.appendNull();
            REAL.writeFloat(builder, Float.NaN);
        });

        Page page = page(blockBuilder.build());
        assertThat(roundTrip(columns, page, "[[[0.0,1.0,2.0,3.0,4.0,null,\"NaN\"]]]").getFirst())
                .containsExactly(array(0.0f, 1.0f, 2.0f, 3.0f, 4.0f, null, Float.NaN));
    }

    @Test
    public void testVarcharSerialization()
            throws IOException
    {
        List<TypedColumn> columns = ImmutableList.of(typed("col0", VARCHAR));
        Page page = page(createStringsBlock("ala", "ma", "kota", "a", "kot", "ma", "ale", "", null));

        assertThat(roundTrip(columns, page, "[[\"ala\"],[\"ma\"],[\"kota\"],[\"a\"],[\"kot\"],[\"ma\"],[\"ale\"],[\"\"],[null]]"))
                .isEqualTo(column("ala", "ma", "kota", "a", "kot", "ma", "ale", "", null));
    }

    @Test
    public void testVarcharUtf8Serialization()
            throws IOException
    {
        List<TypedColumn> columns = ImmutableList.of(typed("col0", VARCHAR));
        Page page = page(createStringsBlock(
                "数据应用",
                "\"quoted\"",
                "zażółć gęślą jaźń",
                "\0\0\0",  // garbage in, garbage out
                "\r\t\n",
                "\uD83E\uDD83"));

        assertThat(roundTrip(columns, page, "[[\"数据应用\"],[\"\\\"quoted\\\"\"],[\"zażółć gęślą jaźń\"],[\"\\u0000\\u0000\\u0000\"],[\"\\r\\t\\n\"],[\"🦃\"]]"))
                .isEqualTo(column("数据应用", "\"quoted\"", "zażółć gęślą jaźń", "\0\0\0", "\r\t\n", "🦃"));
    }

    @Test
    public void testVarcharArraySerialization()
            throws IOException
    {
        ArrayType arrayType = new ArrayType(VARCHAR);
        List<TypedColumn> columns = ImmutableList.of(typed("col0", arrayType));
        ArrayBlockBuilder blockBuilder = arrayType.createBlockBuilder(null, 6);

        blockBuilder.buildEntry(builder -> {
            for (int i = 0; i < 5; i++) {
                VARCHAR.writeSlice(builder, utf8Slice("kot" + i));
            }
            builder.appendNull();
        });

        Page page = page(blockBuilder.build());
        assertThat(roundTrip(columns, page, "[[[\"kot0\",\"kot1\",\"kot2\",\"kot3\",\"kot4\",null]]]").getFirst())
                .containsExactly(array("kot0", "kot1", "kot2", "kot3", "kot4", null));
    }

    @Test
    public void testCharSerialization()
            throws IOException
    {
        CharType charType = CharType.createCharType(5);
        List<TypedColumn> columns = ImmutableList.of(typed("col0", charType));
        Page page = page(createCharsBlock(charType, List.of(
                "ala",
                "ma",
                "kota")));

        assertThat(roundTrip(columns, page, "[[\"ala  \"],[\"ma   \"],[\"kota \"]]"))
                .isEqualTo(column(
                        "ala  ",
                        "ma   ",
                        "kota "));
    }

    @Test
    public void testCharArraySerialization()
            throws IOException
    {
        CharType charType = CharType.createCharType(5);
        ArrayType arrayType = new ArrayType(charType);
        List<TypedColumn> columns = ImmutableList.of(typed("col0", arrayType));
        ArrayBlockBuilder blockBuilder = arrayType.createBlockBuilder(null, 6);

        blockBuilder.buildEntry(builder -> {
            for (int i = 0; i < 5; i++) {
                VARCHAR.writeSlice(builder, utf8Slice("kot" + i));
            }
            builder.appendNull();
        });

        Page page = page(blockBuilder.build());
        assertThat(roundTrip(columns, page, "[[[\"kot0 \",\"kot1 \",\"kot2 \",\"kot3 \",\"kot4 \",null]]]").getFirst())
                .containsExactly(array("kot0 ", "kot1 ", "kot2 ", "kot3 ", "kot4 ", null));
    }

    @Test
    public void testBooleanSerialization()
            throws IOException
    {
        List<TypedColumn> columns = ImmutableList.of(typed("col0", BOOLEAN));
        Page page = page(createBooleansBlock(true, true, true, false, false, true));

        assertThat(roundTrip(columns, page, "[[true],[true],[true],[false],[false],[true]]"))
                .isEqualTo(column(true, true, true, false, false, true));
    }

    @Test
    public void testBooleanArraySerialization()
            throws IOException
    {
        ArrayType arrayType = new ArrayType(BOOLEAN);
        List<TypedColumn> columns = ImmutableList.of(typed("col0", arrayType));
        ArrayBlockBuilder blockBuilder = arrayType.createBlockBuilder(null, 6);

        blockBuilder.buildEntry(builder -> {
            for (int i = 0; i < 5; i++) {
                BOOLEAN.writeBoolean(builder, i % 2 == 0);
            }
            builder.appendNull();
        });

        Page page = page(blockBuilder.build());
        assertThat(roundTrip(columns, page, "[[[true,false,true,false,true,null]]]").getFirst())
                .containsExactly(array(true, false, true, false, true, null));
    }

    @Test
    public void testVariantSerialization()
            throws IOException
    {
        List<TypedColumn> columns = ImmutableList.of(typed("col0", VARIANT));
        BlockBuilder blockBuilder = VARIANT.createBlockBuilder(null, 3);
        blockBuilder.appendNull();
        VARIANT.writeObject(blockBuilder, Variant.ofObject(Map.of(
                utf8Slice("a"), Variant.ofInt(1),
                utf8Slice("b"), Variant.ofArray(List.of(Variant.ofBoolean(true), Variant.NULL_VALUE)))));
        VARIANT.writeObject(blockBuilder, Variant.NULL_VALUE);
        Block block = blockBuilder.build();

        Page page = page(block);
        assertThat(roundTrip(
                sessionWithoutCapability(ClientCapabilities.VARIANT_BINARY),
                columns,
                true,
                false,
                page,
                "[[null],[{\"a\":1,\"b\":[true,null]}],[null]]"))
                .isEqualTo(column(null, "{\"a\":1,\"b\":[true,null]}", null));
    }

    @Test
    public void testVariantBinarySerialization()
            throws IOException
    {
        List<TypedColumn> columns = ImmutableList.of(typed("col0", VARIANT));
        BlockBuilder blockBuilder = VARIANT.createBlockBuilder(null, 3);
        blockBuilder.appendNull();
        Variant variant = Variant.ofObject(Map.of(
                utf8Slice("a"), Variant.ofInt(1),
                utf8Slice("b"), Variant.ofArray(List.of(Variant.ofBoolean(true), Variant.NULL_VALUE))));
        VARIANT.writeObject(blockBuilder, variant);
        VARIANT.writeObject(blockBuilder, Variant.NULL_VALUE);
        Block block = blockBuilder.build();

        Page page = page(block);
        List<List<Object>> rows = roundTrip(
                sessionWithCapability(ClientCapabilities.VARIANT_BINARY),
                columns,
                false,
                true,
                page,
                "[[null],[" + toBinaryEnvelopeJson(variant) + "],[" + toBinaryEnvelopeJson(Variant.NULL_VALUE) + "]]");
        assertThat(rows).hasSize(3);
        assertThat(rows.get(0)).containsExactly((Object) null);
        assertThat(rows.get(1)).hasSize(1);
        assertThat(rows.get(1).get(0)).isInstanceOf(EncodedVariant.class);
        assertEncodedVariant((EncodedVariant) rows.get(1).get(0), variant);
        assertThat(rows.get(2)).hasSize(1);
        assertThat(rows.get(2).get(0)).isInstanceOf(EncodedVariant.class);
        assertEncodedVariant((EncodedVariant) rows.get(2).get(0), Variant.NULL_VALUE);
    }

    @Test
    public void testVariantJsonFallbackSerialization()
            throws IOException
    {
        List<TypedColumn> columns = ImmutableList.of(typed("col0", VARIANT));
        BlockBuilder blockBuilder = VARIANT.createBlockBuilder(null, 3);
        blockBuilder.appendNull();
        VARIANT.writeObject(blockBuilder, Variant.ofObject(Map.of(
                utf8Slice("a"), Variant.ofInt(1),
                utf8Slice("b"), Variant.ofArray(List.of(Variant.ofBoolean(true), Variant.NULL_VALUE)))));
        VARIANT.writeObject(blockBuilder, Variant.NULL_VALUE);
        Block block = blockBuilder.build();

        Page page = page(block);
        assertThat(roundTrip(sessionWithoutVariantCapabilities(), columns, false, page, "[[null],[\"{\\\"a\\\":1,\\\"b\\\":[true,null]}\"],[\"null\"]]"))
                .isEqualTo(column(null, "{\"a\":1,\"b\":[true,null]}", "null"));
    }

    @Test
    public void testVariantBinarySerializationInRows()
            throws IOException
    {
        RowType rowType = RowType.from(ImmutableList.of(
                RowType.field("id", BIGINT),
                RowType.field("payload", VARIANT)));
        List<TypedColumn> columns = ImmutableList.of(typed("col0", rowType));
        RowBlockBuilder blockBuilder = rowType.createBlockBuilder(null, 1);

        Variant payload = Variant.ofObject(Map.of(
                utf8Slice("a"), Variant.ofInt(1),
                utf8Slice("nested"), Variant.ofArray(List.of(Variant.ofBoolean(true), Variant.NULL_VALUE))));
        blockBuilder.buildEntry(builders -> {
            BIGINT.writeLong(builders.get(0), 1);
            VARIANT.writeObject(builders.get(1), payload);
        });

        Page page = page(blockBuilder.build());
        List<List<Object>> rows = roundTrip(
                sessionWithCapability(ClientCapabilities.VARIANT_BINARY),
                columns,
                false,
                true,
                page,
                "[[[1," + toBinaryEnvelopeJson(payload) + "]]]");
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0)).hasSize(1);
        assertThat(rows.get(0).get(0)).isInstanceOf(Row.class);
        Row row = (Row) rows.get(0).get(0);
        assertThat(row.getFields()).hasSize(2);
        assertThat(row.getFields().get(0).getName()).contains("id");
        assertThat(row.getFields().get(0).getValue()).isEqualTo(1L);
        assertThat(row.getFields().get(1).getName()).contains("payload");
        assertThat(row.getFields().get(1).getValue()).isInstanceOf(EncodedVariant.class);
        assertEncodedVariant((EncodedVariant) row.getFields().get(1).getValue(), payload);
    }

    @Test
    public void testVariantBinarySerializationInArrays()
            throws IOException
    {
        ArrayType arrayType = new ArrayType(VARIANT);
        List<TypedColumn> columns = ImmutableList.of(typed("col0", arrayType));
        ArrayBlockBuilder blockBuilder = arrayType.createBlockBuilder(null, 1);

        Variant payload = Variant.ofObject(Map.of(
                utf8Slice("a"), Variant.ofInt(1),
                utf8Slice("nested"), Variant.ofArray(List.of(Variant.ofBoolean(true), Variant.NULL_VALUE))));
        blockBuilder.buildEntry(builder -> {
            VARIANT.writeObject(builder, payload);
            VARIANT.writeObject(builder, Variant.NULL_VALUE);
            builder.appendNull();
        });

        Page page = page(blockBuilder.build());
        List<List<Object>> rows = roundTrip(
                sessionWithCapability(ClientCapabilities.VARIANT_BINARY),
                columns,
                false,
                true,
                page,
                "[[[" + toBinaryEnvelopeJson(payload) + "," + toBinaryEnvelopeJson(Variant.NULL_VALUE) + ",null]]]");
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0)).hasSize(1);
        assertThat(rows.get(0).get(0)).isInstanceOf(List.class);
        List<?> values = (List<?>) rows.get(0).get(0);
        assertThat(values).hasSize(3);
        assertThat(values.get(0)).isInstanceOf(EncodedVariant.class);
        assertEncodedVariant((EncodedVariant) values.get(0), payload);
        assertThat(values.get(1)).isInstanceOf(EncodedVariant.class);
        assertEncodedVariant((EncodedVariant) values.get(1), Variant.NULL_VALUE);
        assertThat(values.get(2)).isNull();
    }

    @Test
    public void testVariantJsonFallbackSerializationInRows()
            throws IOException
    {
        RowType rowType = RowType.from(ImmutableList.of(
                RowType.field("id", BIGINT),
                RowType.field("payload", VARIANT)));
        List<TypedColumn> columns = ImmutableList.of(typed("col0", rowType));
        RowBlockBuilder blockBuilder = rowType.createBlockBuilder(null, 1);

        blockBuilder.buildEntry(builders -> {
            BIGINT.writeLong(builders.get(0), 1);
            VARIANT.writeObject(builders.get(1), Variant.ofObject(Map.of(
                    utf8Slice("a"), Variant.ofInt(1),
                    utf8Slice("nested"), Variant.ofArray(List.of(Variant.ofBoolean(true), Variant.NULL_VALUE)))));
        });

        Page page = page(blockBuilder.build());
        assertThat(roundTrip(sessionWithoutVariantCapabilities(), columns, false, page, "[[[1,\"{\\\"a\\\":1,\\\"nested\\\":[true,null]}\"]]]"))
                .containsExactly(List.of(Row.builderWithExpectedSize(2)
                        .addField("id", 1L)
                        .addField("payload", "{\"a\":1,\"nested\":[true,null]}")
                        .build()));
    }

    @Test
    public void testVariantJsonFallbackSerializationInMaps()
            throws IOException
    {
        MapType mapType = new MapType(VARCHAR, VARIANT, new TypeOperators());
        List<TypedColumn> columns = ImmutableList.of(typed("col0", mapType));
        MapBlockBuilder blockBuilder = mapType.createBlockBuilder(null, 3);

        blockBuilder.buildEntry((keyBuilder, valueBuilder) -> {
            VARCHAR.writeSlice(keyBuilder, utf8Slice("first"));
            VARIANT.writeObject(valueBuilder, Variant.ofObject(Map.of(
                    utf8Slice("a"), Variant.ofInt(1))));

            VARCHAR.writeSlice(keyBuilder, utf8Slice("second"));
            VARIANT.writeObject(valueBuilder, Variant.NULL_VALUE);

            VARCHAR.writeSlice(keyBuilder, utf8Slice("third"));
            valueBuilder.appendNull();
        });

        Page page = page(blockBuilder.build());
        assertThat(roundTrip(
                sessionWithoutVariantCapabilities(),
                columns,
                false,
                page,
                "[[{\"first\":\"{\\\"a\\\":1}\",\"second\":\"null\",\"third\":null}]]").getFirst())
                .containsExactly(map(
                        entry("first", "{\"a\":1}"),
                        entry("second", "null"),
                        entry("third", null)));
    }

    @Test
    public void testMapSerialization()
            throws IOException
    {
        MapType mapType = new MapType(REAL, DOUBLE, new TypeOperators());
        List<TypedColumn> columns = ImmutableList.of(typed("col0", mapType));
        MapBlockBuilder blockBuilder = mapType.createBlockBuilder(null, 6);

        blockBuilder.buildEntry((keyBuilder, valueBuilder) -> {
            REAL.writeFloat(keyBuilder, 0.0f);
            DOUBLE.writeDouble(valueBuilder, 0.0d);

            REAL.writeFloat(keyBuilder, 1.0f);
            DOUBLE.writeDouble(valueBuilder, 1.0d);

            REAL.writeFloat(keyBuilder, 2.0f);
            DOUBLE.writeDouble(valueBuilder, 2.0d);

            REAL.writeFloat(keyBuilder, 3.0f);
            DOUBLE.writeDouble(valueBuilder, 3.0d);

            REAL.writeFloat(keyBuilder, 4.0f);
            DOUBLE.writeDouble(valueBuilder, 4.0d);

            REAL.writeFloat(keyBuilder, 5.0f);
            valueBuilder.appendNull();
        });

        Page page = page(blockBuilder.build());
        assertThat(roundTrip(columns, page, "[[{\"0.0\":0.0,\"1.0\":1.0,\"2.0\":2.0,\"3.0\":3.0,\"4.0\":4.0,\"5.0\":null}]]").getFirst())
                .containsExactly(map(
                        entry(0.0f, 0.0d),
                        entry(1.0f, 1.0d),
                        entry(2.0f, 2.0d),
                        entry(3.0f, 3.0d),
                        entry(4.0f, 4.0d),
                        entry(5.0f, null)));
    }

    @Test
    public void testMapOfVarbinaryKeysSerialization()
            throws IOException
    {
        MapType mapType = new MapType(VARBINARY, DOUBLE, new TypeOperators());
        List<TypedColumn> columns = ImmutableList.of(typed("col0", mapType));
        MapBlockBuilder blockBuilder = mapType.createBlockBuilder(null, 6);

        blockBuilder.buildEntry((keyBuilder, valueBuilder) -> {
            VARBINARY.writeSlice(keyBuilder, utf8Slice("value"));
            DOUBLE.writeDouble(valueBuilder, 0.0d);

            VARBINARY.writeSlice(keyBuilder, utf8Slice("value2"));
            valueBuilder.appendNull();
        });

        Page page = page(blockBuilder.build());
        List<Object> values = roundTrip(columns, page, "[[{\"dmFsdWU=\":0.0,\"dmFsdWUy\":null}]]").getFirst();
        assertThat(values.getFirst()).isInstanceOf(Map.class);
        Map<Object, Object> valuesMap = (Map<Object, Object>) values.getFirst();

        assertThat(valuesMap.keySet().stream()
                .map(bytes -> new String((byte[]) bytes, UTF_8))
                .collect(toImmutableSet()))
                .containsExactlyInAnyOrder("value", "value2");
    }

    @Test
    public void testRowSerialization()
            throws IOException
    {
        RowType rowType = RowType.rowType(
                RowType.field("a", BIGINT),
                RowType.field("b", VARCHAR),
                RowType.field("c", BOOLEAN));

        List<TypedColumn> columns = ImmutableList.of(typed("col0", rowType));
        RowBlockBuilder blockBuilder = rowType.createBlockBuilder(null, 2);

        blockBuilder.buildEntry(builders -> {
            BIGINT.writeLong(builders.get(0), 1);
            VARCHAR.writeSlice(builders.get(1), utf8Slice("ala"));
            BOOLEAN.writeBoolean(builders.get(2), true);
        });

        blockBuilder.buildEntry(builders -> {
            builders.get(0).appendNull();
            builders.get(1).appendNull();
            builders.get(2).appendNull();
        });

        Page page = page(blockBuilder.build());
        assertThat(roundTrip(columns, page, "[[[1,\"ala\",true]],[[null,null,null]]]"))
                .containsExactly(
                        List.of(Row.builderWithExpectedSize(3)
                                .addField("a", 1L)
                                .addField("b", "ala")
                                .addField("c", true)
                                .build()),
                        List.of(Row.builderWithExpectedSize(3)
                                .addField("a", null)
                                .addField("b", null)
                                .addField("c", null)
                                .build()));
    }

    @Test
    public void testTypeObjectSerialization()
            throws IOException
    {
        CustomType customType = new CustomType();
        BlockBuilder blockBuilder = customType.createBlockBuilder(null, 2);
        customType.writeInt(blockBuilder, 42);
        blockBuilder.appendNull();
        Page page = page(blockBuilder.build());

        ByteArrayOutputStream output = new ByteArrayOutputStream();
        QueryDataEncoder encoder = new JsonQueryDataEncoder.Factory(SERVER_MAPPER)
                .create(TEST_SESSION, ImmutableList.of(new OutputColumn(0, "custom", customType)));

        encoder.encodeTo(output, List.of(page));
        assertThat(output.toString(UTF_8)).isEqualTo("[[{\"value\":42}],[null]]");
    }

    protected List<List<Object>> roundTrip(List<TypedColumn> columns, Page page, String expectedJson)
            throws IOException
    {
        QueryDataEncoder encoder = newEncoder(TEST_SESSION, columns);
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        encoder.encodeTo(output, List.of(page));

        assertEncoded(output.toByteArray(), expectedJson);

        return ImmutableList.copyOf(parseJson(columns, output.toByteArray()));
    }

    protected List<List<Object>> roundTrip(Session session, List<TypedColumn> columns, boolean supportsVariant, Page page, String expectedJson)
            throws IOException
    {
        return roundTrip(session, columns, supportsVariant, false, page, expectedJson);
    }

    protected List<List<Object>> roundTrip(Session session, List<TypedColumn> columns, boolean supportsVariant, boolean supportsVariantBinary, Page page, String expectedJson)
            throws IOException
    {
        QueryDataEncoder encoder = newEncoder(session, columns);
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        encoder.encodeTo(output, List.of(page));

        assertEncoded(output.toByteArray(), expectedJson);

        return ImmutableList.copyOf(parseJson(columns, supportsVariant, supportsVariantBinary, output.toByteArray()));
    }

    protected void assertInvalidJson(List<TypedColumn> columns, String json, String expectedError)
    {
        assertThatThrownBy(() -> parseJson(columns, json))
                .hasMessageContaining(expectedError);
    }

    protected List<List<Object>> parseJson(List<TypedColumn> columns, String json)
            throws IOException
    {
        return parseJson(columns, json.getBytes(UTF_8));
    }

    protected List<List<Object>> parseJson(List<TypedColumn> columns, byte[] json)
            throws IOException
    {
        QueryDataDecoder decoder = newDecoder(columns, true, false);
        try (CloseableIterator<List<Object>> iterator = decoder.decode(new ByteArrayInputStream(json), null)) {
            return ImmutableList.copyOf(iterator);
        }
    }

    protected List<List<Object>> parseJson(List<TypedColumn> columns, boolean supportsVariant, boolean supportsVariantBinary, byte[] json)
            throws IOException
    {
        QueryDataDecoder decoder = newDecoder(columns, supportsVariant, supportsVariantBinary);
        try (CloseableIterator<List<Object>> iterator = decoder.decode(new ByteArrayInputStream(json), null)) {
            return ImmutableList.copyOf(iterator);
        }
    }

    record TypedColumn(String name, Type type)
    {
        public TypedColumn
        {
            requireNonNull(name, "name is null");
            requireNonNull(type, "type is null");
        }

        public static TypedColumn typed(String name, Type type)
        {
            return new TypedColumn(name, type);
        }
    }

    protected final QueryDataEncoder newEncoder(Session session, List<TypedColumn> types)
    {
        ImmutableList.Builder<OutputColumn> columns = ImmutableList.builderWithExpectedSize(types.size());
        for (int i = 0; i < types.size(); i++) {
            TypedColumn typedColumn = types.get(i);
            columns.add(new OutputColumn(i, typedColumn.name(), typedColumn.type()));
        }
        return createEncoder(session, columns.build());
    }

    protected final QueryDataDecoder newDecoder(List<TypedColumn> types, boolean supportsVariant, boolean supportsVariantBinary)
    {
        ImmutableList.Builder<Column> columns = ImmutableList.builderWithExpectedSize(types.size());
        for (TypedColumn typedColumn : types) {
            columns.add(createColumn(typedColumn.name(), typedColumn.type(), true, true, supportsVariant, supportsVariantBinary, true));
        }
        return createDecoder(columns.build(), supportsVariantBinary);
    }

    private static Session sessionWithoutCapability(ClientCapabilities capability)
    {
        return Session.builder(TEST_SESSION)
                .setClientCapabilities(TEST_SESSION.getClientCapabilities().stream()
                        .filter(value -> !value.equals(capability.toString()))
                        .collect(toImmutableSet()))
                .build();
    }

    private static Session sessionWithoutVariantCapabilities()
    {
        return Session.builder(TEST_SESSION)
                .setClientCapabilities(TEST_SESSION.getClientCapabilities().stream()
                        .filter(value -> !value.equals(ClientCapabilities.VARIANT.toString()))
                        .filter(value -> !value.equals(ClientCapabilities.VARIANT_BINARY.toString()))
                        .collect(toImmutableSet()))
                .build();
    }

    private static Session sessionWithCapability(ClientCapabilities capability)
    {
        return Session.builder(TEST_SESSION)
                .setClientCapabilities(ImmutableList.<String>builder()
                        .addAll(TEST_SESSION.getClientCapabilities())
                        .add(capability.toString())
                        .build()
                        .stream()
                        .collect(toImmutableSet()))
                .build();
    }

    private static String toBinaryEnvelopeJson(Variant variant)
    {
        return "{\"metadata\":\"" + Base64.getEncoder().encodeToString(variant.metadata().toSlice().getBytes()) +
                "\",\"value\":\"" + Base64.getEncoder().encodeToString(variant.data().getBytes()) + "\"}";
    }

    private static void assertEncodedVariant(EncodedVariant actual, Variant expected)
    {
        assertThat(actual.getMetadataBytes()).isEqualTo(expected.metadata().toSlice().getBytes());
        assertThat(actual.getValueBytes()).isEqualTo(expected.data().getBytes());
    }

    private static Page page(Block... blocks)
    {
        return new Page(blocks);
    }

    private static <T> List<List<T>> column(T... values)
    {
        return Arrays.stream(values)
                // Allow nulls in values
                .map(value -> {
                    List<T> list = new ArrayList<>();
                    list.add(value);
                    return list;
                })
                .collect(toList());
    }

    private static <T> List<T> array(T... values)
    {
        return Arrays.asList(values);
    }

    private static <K, V> Map<K, V> map(Entry<K, V>... entries)
    {
        Map<K, V> values = new HashMap<>();
        for (Entry<K, V> entry : entries) {
            values.put(entry.key(), entry.value());
        }
        return values;
    }

    record Entry<K, V>(K key, V value)
    {
        // Allow nulls
    }

    private static final class CustomType
            extends AbstractIntType
    {
        private CustomType()
        {
            super(new TypeDescriptor("custom"));
        }

        @Override
        public Object getObjectValue(Block block, int position)
        {
            if (block.isNull(position)) {
                return null;
            }
            return new Custom(getInt(block, position));
        }
    }

    public record Custom(@JsonProperty("value") int value) {}

    static <K, V> Entry<K, V> entry(K key, V value)
    {
        return new Entry<>(key, value);
    }

    @Test
    public void testLegacyIntervalMapKeys()
            throws IOException
    {
        Type keyType = createIntervalDayTimeType(DAY, SECOND, 9, 12);
        MapType mapType = new MapType(keyType, BIGINT, new TypeOperators());
        MapBlockBuilder builder = mapType.createBlockBuilder(null, 1);
        builder.buildEntry((keys, values) -> {
            keyType.writeObject(keys, new LongInterval(1_500_000, 1));
            BIGINT.writeLong(values, 7);
        });
        List<TypedColumn> columns = ImmutableList.of(typed("col0", mapType));
        Page page = page(builder.build());
        roundTrip(columns, page, "[[{\"0 00:00:01.500000000001\":7}]]");
        roundTrip(sessionWithoutCapability(ClientCapabilities.PARAMETRIC_INTERVAL), columns, false, page, "[[{\"0 00:00:01.500\":7}]]");
    }

    @Test
    public void testLegacyIntervalStructuralMapKeys()
            throws IOException
    {
        Type intervalType = createIntervalDayTimeType(DAY, SECOND, 9, 12);
        for (Type keyType : List.of(new ArrayType(intervalType), RowType.anonymous(List.of(intervalType)))) {
            MapType mapType = new MapType(keyType, BIGINT, new TypeOperators());
            MapBlockBuilder builder = mapType.createBlockBuilder(null, 1);
            builder.buildEntry((keys, values) -> {
                writeStructuralIntervalKey(keys, intervalType, new LongInterval(1_500_000, 1));
                BIGINT.writeLong(values, 7);
            });
            List<TypedColumn> columns = List.of(typed("col0", mapType));
            assertEncoding(TEST_SESSION, columns, page(builder.build()), "[[{\"[0 00:00:01.500000000001]\":7}]]");
            assertEncoding(sessionWithoutCapability(ClientCapabilities.PARAMETRIC_INTERVAL), columns, page(builder.build()), "[[{\"[0 00:00:01.500]\":7}]]");

            MapBlockBuilder collisions = mapType.createBlockBuilder(null, 1);
            collisions.buildEntry((keys, values) -> {
                writeStructuralIntervalKey(keys, intervalType, new LongInterval(1_500_000, 1));
                BIGINT.writeLong(values, 1);
                writeStructuralIntervalKey(keys, intervalType, new LongInterval(1_500_000, 2));
                BIGINT.writeLong(values, 2);
            });
            QueryDataEncoder encoder = newEncoder(sessionWithoutCapability(ClientCapabilities.PARAMETRIC_INTERVAL), columns);
            assertThatThrownBy(() -> encoder.encodeTo(new ByteArrayOutputStream(), List.of(page(collisions.build()))))
                    .isInstanceOf(TrinoException.class)
                    .hasMessageContaining("Interval map keys collide at millisecond precision");
        }
    }

    private void assertEncoding(Session session, List<TypedColumn> columns, Page page, String expectedJson)
            throws IOException
    {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        newEncoder(session, columns).encodeTo(output, List.of(page));
        assertEncoded(output.toByteArray(), expectedJson);
    }

    private static void writeStructuralIntervalKey(BlockBuilder builder, Type intervalType, LongInterval value)
    {
        switch (builder) {
            case ArrayBlockBuilder array -> array.buildEntry(elements -> intervalType.writeObject(elements, value));
            case RowBlockBuilder row -> row.buildEntry(fields -> intervalType.writeObject(fields.getFirst(), value));
            default -> throw new IllegalArgumentException("Unexpected key builder: " + builder);
        }
    }

    @Test
    public void testLegacyIntervalMapValuedKeys()
            throws IOException
    {
        Type intervalType = createIntervalDayTimeType(DAY, SECOND, 9, 12);
        MapType keyType = new MapType(intervalType, new ArrayType(intervalType), new TypeOperators());
        MapType mapType = new MapType(keyType, BIGINT, new TypeOperators());
        List<TypedColumn> columns = List.of(typed("col0", mapType));
        MapBlockBuilder builder = mapType.createBlockBuilder(null, 1);
        builder.buildEntry((keys, values) -> {
            ((MapBlockBuilder) keys).buildEntry((innerKeys, innerValues) -> {
                intervalType.writeObject(innerKeys, new LongInterval(1_500_000, 1));
                ((ArrayBlockBuilder) innerValues).buildEntry(elements -> intervalType.writeObject(elements, new LongInterval(2_500_000, 1)));
            });
            BIGINT.writeLong(values, 7);
        });
        assertEncoding(TEST_SESSION, columns, page(builder.build()), "[[{\"{0 00:00:01.500000000001=[0 00:00:02.500000000001]}\":7}]]");
        assertEncoding(sessionWithoutCapability(ClientCapabilities.PARAMETRIC_INTERVAL), columns, page(builder.build()), "[[{\"{0 00:00:01.500=[0 00:00:02.500]}\":7}]]");

        MapBlockBuilder collisions = mapType.createBlockBuilder(null, 1);
        collisions.buildEntry((keys, values) -> {
            for (int picos : List.of(1, 2)) {
                ((MapBlockBuilder) keys).buildEntry((innerKeys, innerValues) -> {
                    intervalType.writeObject(innerKeys, new LongInterval(1_500_000, picos));
                    ((ArrayBlockBuilder) innerValues).buildEntry(elements -> intervalType.writeObject(elements, new LongInterval(2_500_000, picos)));
                });
                BIGINT.writeLong(values, picos);
            }
        });
        assertEncoding(TEST_SESSION, columns, page(collisions.build()), "[[{\"{0 00:00:01.500000000001=[0 00:00:02.500000000001]}\":1,\"{0 00:00:01.500000000002=[0 00:00:02.500000000002]}\":2}]]");
        QueryDataEncoder encoder = newEncoder(sessionWithoutCapability(ClientCapabilities.PARAMETRIC_INTERVAL), columns);
        assertThatThrownBy(() -> encoder.encodeTo(new ByteArrayOutputStream(), List.of(page(collisions.build()))))
                .isInstanceOf(TrinoException.class)
                .hasMessageContaining("Interval map keys collide at millisecond precision");
    }

    @Test
    public void testLegacyIntervalBoundarySerialization()
            throws IOException
    {
        Type type = createIntervalDayTimeType(DAY, SECOND, 9, 6);
        BlockBuilder builder = type.createBlockBuilder(null, 2);
        type.writeLong(builder, Long.MAX_VALUE);
        type.writeLong(builder, Long.MIN_VALUE);
        roundTrip(sessionWithoutCapability(ClientCapabilities.PARAMETRIC_INTERVAL),
                List.of(typed("col0", type)),
                false,
                page(builder.build()),
                "[[\"106751991 04:00:54.776\"],[\"-106751991 04:00:54.776\"]]");
    }

    @Test
    public void testLegacyIntervalMapKeyCollision()
            throws IOException
    {
        Type keyType = createIntervalDayTimeType(DAY, SECOND, 9, 12);
        MapType mapType = new MapType(keyType, BIGINT, new TypeOperators());
        MapBlockBuilder builder = mapType.createBlockBuilder(null, 1);
        builder.buildEntry((keys, values) -> {
            keyType.writeObject(keys, new LongInterval(1_500_000, 1));
            BIGINT.writeLong(values, 1);
            keyType.writeObject(keys, new LongInterval(1_500_000, 2));
            BIGINT.writeLong(values, 2);
        });
        QueryDataEncoder encoder = newEncoder(sessionWithoutCapability(ClientCapabilities.PARAMETRIC_INTERVAL), List.of(typed("col0", mapType)));
        Page page = page(builder.build());
        assertThatThrownBy(() -> encoder.encodeTo(new ByteArrayOutputStream(), List.of(page)))
                .isInstanceOf(TrinoException.class)
                .hasMessage("Interval map keys collide at millisecond precision; use a client supporting PARAMETRIC_INTERVAL");

        AtomicReference<TrinoException> failure = new AtomicReference<>();
        try (var generator = SERVER_MAPPER.createGenerator(new ByteArrayOutputStream())) {
            JsonEncodingUtils.writePagesToJsonGenerator(
                    failure::set,
                    generator,
                    JsonEncodingUtils.createTypeEncoders(sessionWithoutCapability(ClientCapabilities.PARAMETRIC_INTERVAL), List.of(mapType)),
                    new int[] {0},
                    List.of(page));
        }
        assertThat(failure.get()).hasMessage("Interval map keys collide at millisecond precision; use a client supporting PARAMETRIC_INTERVAL");
        assertThat(failure.get().getErrorCode()).isEqualTo(NOT_SUPPORTED.toErrorCode());
    }

    @Test
    public void testUuidSerialization()
            throws IOException
    {
        UUID nilUuid = new UUID(0L, 0L);
        UUID maxUuid = new UUID(-1L, -1L);
        UUID sample1 = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
        UUID sample2 = UUID.fromString("deadbeef-0123-4567-89ab-cdef01234567");

        BlockBuilder builder = UuidType.UUID.createBlockBuilder(null, 5);
        UuidType.UUID.writeSlice(builder, javaUuidToTrinoUuid(nilUuid));
        UuidType.UUID.writeSlice(builder, javaUuidToTrinoUuid(maxUuid));
        UuidType.UUID.writeSlice(builder, javaUuidToTrinoUuid(sample1));
        UuidType.UUID.writeSlice(builder, javaUuidToTrinoUuid(sample2));
        builder.appendNull();
        Block block = builder.build();

        assertSpecializedEncoding(UuidType.UUID, block);

        // Dictionary with positionCount >= 4 * dictionarySize (exercises cached dictionary writer)
        int[] ids = new int[] {0, 2, 4, 1, 3, 2, 0, 4, 3, 1, 0, 2, 4, 1, 3, 2, 0, 4, 3, 1};
        Block dictBlock = DictionaryBlock.create(ids.length, block, ids);
        String expectedHalf = "[\"" + nilUuid + "\"],[\"" + sample1 + "\"],[null],[\"" + maxUuid + "\"],[\"" + sample2 + "\"],[\"" + sample1 + "\"],[\"" + nilUuid + "\"],[null],[\"" + sample2 + "\"],[\"" + maxUuid + "\"]";
        assertEncoding(
                TEST_SESSION,
                List.of(typed("col0", UuidType.UUID)),
                page(dictBlock),
                "[" + expectedHalf + "," + expectedHalf + "]");
    }

    @Test
    public void testVarbinarySerializationSizesAndCaching()
            throws IOException
    {
        Random random = new Random(1337);
        int[] lengths = {0, 1, 2, 3, 4, 5, 31, 32, 33, 128, 3072, 3073, 8192};
        BlockBuilder builder = VARBINARY.createBlockBuilder(null, lengths.length + 1);
        List<byte[]> expectedBytes = new ArrayList<>();
        StringBuilder expectedJson = new StringBuilder("[");
        for (int len : lengths) {
            byte[] data = new byte[len];
            random.nextBytes(data);
            expectedBytes.add(data);
            VARBINARY.writeSlice(builder, Slices.wrappedBuffer(data));
            expectedJson.append("[\"").append(Base64.getEncoder().encodeToString(data)).append("\"],");
        }
        builder.appendNull();
        expectedBytes.add(null);
        expectedJson.append("[null]]");

        Block block = builder.build();
        List<TypedColumn> columns = List.of(typed("col0", VARBINARY));
        List<List<Object>> rows = roundTrip(columns, page(block), expectedJson.toString());
        assertThat(rows).hasSize(expectedBytes.size());
        for (int i = 0; i < expectedBytes.size(); i++) {
            assertThat(rows.get(i).getFirst()).isEqualTo(expectedBytes.get(i));
        }

        // Dictionary with repeated IDs (>= 4x dictionary size) + nonzero region offset exercises cached dictionary writer
        int dictSize = block.getPositionCount();
        int regionOffset = 2;
        int regionLength = dictSize * 4;
        int[] ids = new int[regionLength + regionOffset];
        for (int i = 0; i < ids.length; i++) {
            ids[i] = (i * 5 + 1) % dictSize;
        }
        Block dictRegion = DictionaryBlock.create(ids.length, block, ids).getRegion(regionOffset, regionLength);
        ByteArrayOutputStream dictOut = new ByteArrayOutputStream();
        newEncoder(TEST_SESSION, columns).encodeTo(dictOut, List.of(page(dictRegion)));
        List<List<Object>> dictRows = parseJson(columns, dictOut.toByteArray());
        assertThat(dictRows).hasSize(regionLength);
        for (int i = 0; i < regionLength; i++) {
            assertThat(dictRows.get(i).getFirst()).isEqualTo(expectedBytes.get(ids[i + regionOffset]));
        }
    }

    @Test
    public void testDictionaryCacheDoesNotLeakAcrossPages()
            throws IOException
    {
        BlockBuilder dict1 = VARCHAR.createBlockBuilder(null, 2);
        VARCHAR.writeSlice(dict1, utf8Slice("page1-a"));
        VARCHAR.writeSlice(dict1, utf8Slice("page1-b"));

        BlockBuilder dict2 = VARCHAR.createBlockBuilder(null, 2);
        VARCHAR.writeSlice(dict2, utf8Slice("page2-x"));
        VARCHAR.writeSlice(dict2, utf8Slice("page2-y"));

        int[] ids = {0, 1, 0, 1, 0, 1, 0, 1};
        Page page1 = page(DictionaryBlock.create(ids.length, dict1.build(), ids));
        Page page2 = page(DictionaryBlock.create(ids.length, dict2.build(), ids));

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        newEncoder(TEST_SESSION, List.of(typed("col0", VARCHAR))).encodeTo(out, List.of(page1, page2));
        assertEncoded(
                out.toByteArray(),
                "[[\"page1-a\"],[\"page1-b\"],[\"page1-a\"],[\"page1-b\"],[\"page1-a\"],[\"page1-b\"],[\"page1-a\"],[\"page1-b\"],"
                        + "[\"page2-x\"],[\"page2-y\"],[\"page2-x\"],[\"page2-y\"],[\"page2-x\"],[\"page2-y\"],[\"page2-x\"],[\"page2-y\"]]");
    }

    @Test
    public void testJsonRawAndTypedSerialization()
            throws IOException
    {
        BlockBuilder builder = JSON.createBlockBuilder(null, 6);
        JSON.writeSlice(builder, utf8Slice("{\"a\":1,\"b\":\"hello\"}"));
        JSON.writeObject(builder, JsonItems.fromText(utf8Slice("{\"typed\":true,\"arr\":[1,2,3],\"dec\":12.30}")));
        JSON.writeSlice(builder, utf8Slice("null"));
        JSON.writeSlice(builder, utf8Slice("\"quoted\\\"text\""));
        builder.appendNull();
        Block block = builder.build();

        List<TypedColumn> columns = List.of(typed("col0", JSON));
        String expected = "[[\"{\\\"a\\\":1,\\\"b\\\":\\\"hello\\\"}\"],[\"{\\\"typed\\\":true,\\\"arr\\\":[1,2,3],\\\"dec\\\":12.30}\"],[\"null\"],[\"\\\"quoted\\\\\\\"text\\\"\"],[null]]";
        assertEncoding(TEST_SESSION, columns, page(block), expected);

        // Region + Dictionary + RLE on JsonBlock
        Block region = block.getRegion(1, 3);
        assertEncoding(
                TEST_SESSION,
                columns,
                page(region),
                "[[\"{\\\"typed\\\":true,\\\"arr\\\":[1,2,3],\\\"dec\\\":12.30}\"],[\"null\"],[\"\\\"quoted\\\\\\\"text\\\"\"]]");

        Block rle = RunLengthEncodedBlock.create(block.getSingleValueBlock(1), 4);
        assertEncoding(
                TEST_SESSION,
                columns,
                page(rle),
                "[[\"{\\\"typed\\\":true,\\\"arr\\\":[1,2,3],\\\"dec\\\":12.30}\"],[\"{\\\"typed\\\":true,\\\"arr\\\":[1,2,3],\\\"dec\\\":12.30}\"],[\"{\\\"typed\\\":true,\\\"arr\\\":[1,2,3],\\\"dec\\\":12.30}\"],[\"{\\\"typed\\\":true,\\\"arr\\\":[1,2,3],\\\"dec\\\":12.30}\"]]");
    }

    @Test
    public void testIpAddressSerialization()
            throws IOException
    {
        BlockBuilder builder = IPADDRESS.createBlockBuilder(null, 3);
        // IPv4-mapped IPv6 address for 192.168.1.1
        byte[] ipv4 = new byte[] {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, (byte) 0xFF, (byte) 0xFF, (byte) 192, (byte) 168, 1, 1};
        byte[] ipv6 = new byte[] {0x20, 0x01, 0x0D, (byte) 0xB8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1};
        IPADDRESS.writeSlice(builder, Slices.wrappedBuffer(ipv4));
        IPADDRESS.writeSlice(builder, Slices.wrappedBuffer(ipv6));
        builder.appendNull();

        assertEncoding(
                TEST_SESSION,
                List.of(typed("col0", IPADDRESS)),
                page(builder.build()),
                "[[\"192.168.1.1\"],[\"2001:db8::1\"],[null]]");
    }

    @Test
    public void testCharUtf8PaddingSerialization()
            throws IOException
    {
        CharType charType = CharType.createCharType(6);
        List<TypedColumn> columns = List.of(typed("col0", charType));
        Page page = page(createCharsBlock(charType, List.of("żółć", "🦃a", "123456", "")));
        assertThat(roundTrip(columns, page, "[[\"żółć  \"],[\"🦃a    \"],[\"123456\"],[\"      \"]]"))
                .isEqualTo(column("żółć  ", "🦃a    ", "123456", "      "));
    }

    @Test
    public void testSpecializedMapKeysAndRegions()
            throws IOException
    {
        // VARCHAR keys (including empty, UTF-8, escaped quotes)
        MapType varcharMapType = new MapType(VARCHAR, BIGINT, new TypeOperators());
        MapBlockBuilder varcharMapBuilder = varcharMapType.createBlockBuilder(null, 3);
        varcharMapBuilder.buildEntry((k, v) -> {
            VARCHAR.writeSlice(k, utf8Slice(""));
            BIGINT.writeLong(v, 1);
            VARCHAR.writeSlice(k, utf8Slice("a\"b"));
            v.appendNull();
            VARCHAR.writeSlice(k, utf8Slice("żółć"));
            BIGINT.writeLong(v, 3);
        });
        varcharMapBuilder.appendNull();
        varcharMapBuilder.buildEntry((k, v) -> {
            VARCHAR.writeSlice(k, utf8Slice("only"));
            BIGINT.writeLong(v, 99);
        });
        Block varcharMapBlock = varcharMapBuilder.build();
        assertEncoding(
                TEST_SESSION,
                List.of(typed("col0", varcharMapType)),
                page(varcharMapBlock),
                "[[{\"\":1,\"a\\\"b\":null,\"żółć\":3}],[null],[{\"only\":99}]]");
        assertEncoding(
                TEST_SESSION,
                List.of(typed("col0", varcharMapType)),
                page(varcharMapBlock.getRegion(1, 2)),
                "[[null],[{\"only\":99}]]");

        // BIGINT keys
        MapType bigintMapType = new MapType(BIGINT, VARCHAR, new TypeOperators());
        MapBlockBuilder bigintMapBuilder = bigintMapType.createBlockBuilder(null, 1);
        bigintMapBuilder.buildEntry((k, v) -> {
            BIGINT.writeLong(k, Long.MIN_VALUE);
            VARCHAR.writeSlice(v, utf8Slice("min"));
            BIGINT.writeLong(k, 42L);
            VARCHAR.writeSlice(v, utf8Slice("ans"));
        });
        assertEncoding(
                TEST_SESSION,
                List.of(typed("col0", bigintMapType)),
                page(bigintMapBuilder.build()),
                "[[{\"-9223372036854775808\":\"min\",\"42\":\"ans\"}]]");

        // INTEGER keys
        MapType intMapType = new MapType(INTEGER, BOOLEAN, new TypeOperators());
        MapBlockBuilder intMapBuilder = intMapType.createBlockBuilder(null, 1);
        intMapBuilder.buildEntry((k, v) -> {
            INTEGER.writeInt(k, -7);
            BOOLEAN.writeBoolean(v, false);
            INTEGER.writeInt(k, 100);
            BOOLEAN.writeBoolean(v, true);
        });
        assertEncoding(
                TEST_SESSION,
                List.of(typed("col0", intMapType)),
                page(intMapBuilder.build()),
                "[[{\"-7\":false,\"100\":true}]]");
    }

    @Test
    public void testDateExtremeAndFiveDigitYears()
            throws IOException
    {
        Block block = createTypedLongsBlock(
                DATE,
                LocalDate.of(-99999, 1, 1).toEpochDay(),
                LocalDate.of(-10000, 12, 31).toEpochDay(),
                LocalDate.of(-1, 12, 31).toEpochDay(),
                LocalDate.of(0, 1, 1).toEpochDay(),
                LocalDate.of(9999, 12, 31).toEpochDay(),
                LocalDate.of(10000, 1, 1).toEpochDay(),
                LocalDate.of(99999, 12, 31).toEpochDay());
        assertSpecializedEncoding(DATE, block);
    }

    @Test
    public void testTimestampWithTimeZoneDstTransitionBoundaries()
            throws IOException
    {
        TimestampWithTimeZoneType type = TimestampWithTimeZoneType.createTimestampWithTimeZoneType(3);
        TimeZoneKey warsaw = TimeZoneKey.getTimeZoneKey("Europe/Warsaw");
        TimeZoneKey losAngeles = TimeZoneKey.getTimeZoneKey("America/Los_Angeles");
        // Europe/Warsaw 2024 spring-forward: 2024-03-31T01:00:00Z (1711846800)
        // Europe/Warsaw 2024 fall-back: 2024-10-27T01:00:00Z (1729990800)
        long springSec = 1_711_846_800L;
        long fallSec = 1_729_990_800L;
        long[] epochsMs = {
                (springSec - 1) * 1000L,
                springSec * 1000L,
                (springSec + 1) * 1000L,
                (springSec - 1) * 1000L, // jump backward across transition!
                (fallSec - 1) * 1000L,
                fallSec * 1000L,
                (fallSec + 1) * 1000L,
                (fallSec - 1) * 1000L, // jump backward across fall-back transition!
        };

        // Zone loop outermost so repeated timestamps exercise the cached DST transition window
        BlockBuilder builder = type.createBlockBuilder(null, epochsMs.length * 2);
        for (TimeZoneKey zone : List.of(warsaw, losAngeles)) {
            for (long ms : epochsMs) {
                type.writeLong(builder, packDateTimeWithZone(ms, zone));
            }
        }
        assertSpecializedEncoding(type, builder.build());
    }

    @Test
    public void testDoubleAndRealSpecialValues()
            throws IOException
    {
        List<TypedColumn> doubleCols = List.of(typed("col0", DOUBLE));
        Page doublePage = page(createDoublesBlock(0.0d, -0.0d, Double.MAX_VALUE, Double.MIN_VALUE, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, Double.NaN));
        assertThat(roundTrip(doubleCols, doublePage, "[[0.0],[-0.0],[1.7976931348623157E308],[5.0E-324],[\"Infinity\"],[\"-Infinity\"],[\"NaN\"]]"))
                .isEqualTo(column(0.0d, -0.0d, Double.MAX_VALUE, Double.MIN_VALUE, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, Double.NaN));

        List<TypedColumn> realCols = List.of(typed("col0", REAL));
        Page realPage = page(createBlockOfReals(0.0f, -0.0f, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY, Float.NaN));
        assertThat(roundTrip(realCols, realPage, "[[0.0],[-0.0],[\"Infinity\"],[\"-Infinity\"],[\"NaN\"]]"))
                .isEqualTo(column(0.0f, -0.0f, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY, Float.NaN));
    }
}
