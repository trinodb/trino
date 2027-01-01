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

import com.google.common.base.VerifyException;
import com.google.common.collect.ImmutableList;
import io.trino.Session;
import io.trino.client.Column;
import io.trino.client.QueryDataDecoder;
import io.trino.client.Row;
import io.trino.client.spooling.DataAttributes;
import io.trino.client.spooling.encoding.ColumnarQueryDataDecoder;
import io.trino.client.spooling.encoding.JsonQueryDataDecoder;
import io.trino.server.protocol.spooling.QueryDataEncoder;
import io.trino.server.protocol.spooling.encoding.ColumnarQueryDataEncoder;
import io.trino.server.protocol.spooling.encoding.JsonQueryDataEncoder;
import io.trino.spi.Page;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RowBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.LongTimeWithTimeZone;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimeWithTimeZoneType;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createRandomBlockForType;
import static io.trino.block.BlockAssertions.createRandomDictionaryBlock;
import static io.trino.block.BlockAssertions.createRandomRleBlock;
import static io.trino.server.protocol.ProtocolUtil.createColumn;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateTimeEncoding.packTimeWithTimeZone;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.RowType.field;
import static io.trino.spi.type.RowType.rowType;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeType.createTimeType;
import static io.trino.spi.type.TimeWithTimeZoneType.createTimeWithTimeZoneType;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.TimestampWithTimeZoneType.createTimestampWithTimeZoneType;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.IpAddressType.IPADDRESS;
import static java.lang.Math.floorMod;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Runs the tests of the JSON encoding with the columnar encoding, which has to return the same objects.
public class TestColumnarEncoding
        extends TestJsonEncodingUtils
{
    private static final int POSITIONS = 1000;

    @Override
    protected QueryDataEncoder createEncoder(Session session, List<OutputColumn> columns)
    {
        return new ColumnarQueryDataEncoder.Factory(new JsonMapper()).create(session, columns);
    }

    @Override
    protected QueryDataDecoder createDecoder(List<Column> columns, boolean supportsVariantBinary)
    {
        return new ColumnarQueryDataDecoder.Factory().create(columns, DataAttributes.empty(), supportsVariantBinary);
    }

    @Override
    protected void assertEncoded(byte[] encoded, String expectedJson) {}

    @Test
    @Override
    public void testInvalidJson()
            throws IOException
    {
        List<OutputColumn> columns = List.of(new OutputColumn(0, "column", VARCHAR));
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        createEncoder(TEST_SESSION, columns).encodeTo(output, List.of(new Page(createRandomBlockForType(VARCHAR, 10, 0))));
        byte[] encoded = output.toByteArray();

        for (int length = 1; length < encoded.length; length++) {
            byte[] truncated = new byte[length];
            System.arraycopy(encoded, 0, truncated, 0, length);
            assertThatThrownBy(() -> decode(createDecoder(clientColumns(columns), true), truncated))
                    .as("length %s", length)
                    .isInstanceOf(VerifyException.class);
        }
    }

    /// Blocks reach the encoder as regions, dictionaries and repeated values, and nested in each other.
    @Test
    public void testSameValuesAsJson()
            throws IOException
    {
        List<Type> types = ImmutableList.<Type>builder()
                .add(BOOLEAN, TINYINT, SMALLINT, INTEGER, BIGINT, REAL, DOUBLE, DATE, VARCHAR, VARBINARY, UUID, IPADDRESS)
                .add(createCharType(7))
                .add(createDecimalType(1, 0), createDecimalType(18, 2), createDecimalType(18, 18), createDecimalType(38, 0), createDecimalType(38, 5), createDecimalType(38, 38))
                .add(createTimestampType(0), createTimestampType(3), createTimestampType(6), createTimestampType(7), createTimestampType(12))
                .add(createTimestampWithTimeZoneType(0), createTimestampWithTimeZoneType(3), createTimestampWithTimeZoneType(6), createTimestampWithTimeZoneType(12))
                .add(createTimeType(0), createTimeType(6), createTimeType(12))
                .add(createTimeWithTimeZoneType(3), createTimeWithTimeZoneType(12))
                .build();
        for (Type type : types) {
            for (float nullRate : List.of(0f, 0.3f, 1f)) {
                Block values = createRandomBlock(type, nullRate);
                assertSameAsJson(type, values);

                int[] offsets = new int[POSITIONS / 4 + 1];
                for (int i = 1; i < offsets.length; i++) {
                    offsets[i] = offsets[i - 1] + i % 8;
                }
                Block elements = createRandomDictionaryBlock(values, offsets[offsets.length - 1]);
                ArrayType arrayType = new ArrayType(type);
                assertSameAsJson(arrayType, ArrayBlock.fromElementBlock(offsets.length - 1, Optional.empty(), offsets, elements));

                RowType rowType = rowType(field("first", type), field("second", BIGINT));
                assertSameAsJson(rowType, RowBlock.fromFieldBlocks(POSITIONS, new Block[] {createRandomDictionaryBlock(values, POSITIONS), createRandomBlock(BIGINT, nullRate)}));
            }
        }
        for (Type keyType : List.of(BOOLEAN, INTEGER, BIGINT, DOUBLE, VARCHAR, VARBINARY, UUID, IPADDRESS, createCharType(3), createDecimalType(38, 5), createTimestampType(12))) {
            MapType mapType = new MapType(keyType, new ArrayType(VARCHAR), new TypeOperators());
            assertSameAsJson(mapType, createRandomBlockForType(mapType, POSITIONS, 0.2f));
        }
    }

    private static Block createRandomBlock(Type type, float nullRate)
    {
        switch (type) {
            case TimeType _, TimeWithTimeZoneType _, TimestampWithTimeZoneType _ -> {}
            case Type _ when type == DATE -> {}
            case Type _ -> {
                return createRandomBlockForType(type, POSITIONS, nullRate);
            }
        }
        Random random = new Random(42);
        List<TimeZoneKey> zones = List.of(TimeZoneKey.UTC_KEY, TimeZoneKey.getTimeZoneKey("America/Los_Angeles"), TimeZoneKey.getTimeZoneKey("+05:45"), TimeZoneKey.getTimeZoneKey("Asia/Kathmandu"));
        BlockBuilder builder = type.createBlockBuilder(null, POSITIONS);
        for (int i = 0; i < POSITIONS; i++) {
            if (random.nextFloat() < nullRate) {
                builder.appendNull();
                continue;
            }
            long picosOfDay = random.nextLong(PICOSECONDS_PER_DAY);
            // mostly this century, and some years with fewer or more than four digits
            long epochMillis = random.nextLong(2_000_000_000_000L);
            if (i % 10 == 0) {
                epochMillis = random.nextLong(-70_000_000_000_000L, 300_000_000_000_000L);
            }
            TimeZoneKey zone = zones.get(random.nextInt(zones.size()));
            Object value = switch (type) {
                case TimeType timeType -> truncate(picosOfDay, 12 - timeType.getPrecision());
                case TimeWithTimeZoneType timeType when timeType.isShort() -> packTimeWithTimeZone(truncate(picosOfDay / 1000, 9 - timeType.getPrecision()), 345);
                case TimeWithTimeZoneType _ -> new LongTimeWithTimeZone(picosOfDay, -480);
                case TimestampWithTimeZoneType timestampType when timestampType.isShort() -> packDateTimeWithZone(truncate(epochMillis, 3 - timestampType.getPrecision()), zone);
                case TimestampWithTimeZoneType timestampType -> LongTimestampWithTimeZone.fromEpochMillisAndFraction(
                        epochMillis,
                        (int) truncate(random.nextInt(PICOSECONDS_PER_MILLISECOND), 12 - timestampType.getPrecision()),
                        zone);
                case Type _ -> epochMillis / 86_400_000;
            };
            writeNativeValue(type, builder, value);
        }
        return builder.build();
    }

    private static long truncate(long value, int digits)
    {
        long unit = 1;
        for (int i = 0; i < digits; i++) {
            unit *= 10;
        }
        return value - floorMod(value, unit);
    }

    private static void assertSameAsJson(Type type, Block values)
            throws IOException
    {
        List<Block> blocks = List.of(
                values,
                values.getRegion(3, 130),
                values.getRegion(5, 0),
                createRandomDictionaryBlock(values, 100),
                createRandomDictionaryBlock(values, 3 * POSITIONS),
                createRandomDictionaryBlock(values, 3 * POSITIONS).getRegion(70, 1500),
                createRandomRleBlock(values, 300));
        List<Page> pages = blocks.stream().map(Page::new).collect(toImmutableList());

        List<OutputColumn> columns = List.of(new OutputColumn(0, "column", type));
        List<Column> clientColumns = clientColumns(columns);
        List<Object> expected = decode(
                new JsonQueryDataDecoder.Factory().create(clientColumns, DataAttributes.empty(), true),
                encode(new JsonQueryDataEncoder.Factory(new JsonMapper()).create(TEST_SESSION, columns), pages));
        List<Object> actual = decode(
                new ColumnarQueryDataDecoder.Factory().create(clientColumns, DataAttributes.empty(), true),
                encode(new ColumnarQueryDataEncoder.Factory(new JsonMapper()).create(TEST_SESSION, columns), pages));
        assertThat(actual).as(type.getDisplayName()).isEqualTo(expected);
    }

    private static byte[] encode(QueryDataEncoder encoder, List<Page> pages)
            throws IOException
    {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        encoder.encodeTo(output, pages);
        return output.toByteArray();
    }

    private static List<Object> decode(QueryDataDecoder decoder, byte[] encoded)
            throws IOException
    {
        return ImmutableList.copyOf(decoder.decode(new ByteArrayInputStream(encoded), DataAttributes.empty())).stream()
                .map(TestColumnarEncoding::comparable)
                .collect(toImmutableList());
    }

    private static List<Column> clientColumns(List<OutputColumn> columns)
    {
        return columns.stream()
                .map(column -> createColumn(column.columnName(), column.type(), true, true, true, true, true))
                .collect(toImmutableList());
    }

    /// Replaces byte arrays, which have no equality of their own.
    private static Object comparable(Object value)
    {
        return switch (value) {
            case null -> "null";
            case byte[] bytes -> "bytes " + Base64.getEncoder().encodeToString(bytes);
            case Row row -> row.getFields().stream().map(field -> field.getName() + " " + comparable(field.getValue())).collect(toImmutableList());
            case List<?> list -> list.stream().map(TestColumnarEncoding::comparable).collect(toImmutableList());
            case Map<?, ?> map -> {
                Map<Object, Object> result = new HashMap<>();
                map.forEach((key, element) -> result.put(comparable(key), comparable(element)));
                yield result;
            }
            case Object _ -> value.getClass().getSimpleName() + " " + value;
        };
    }
}
