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
package io.trino.server.protocol.arrow;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.trino.json.Json;
import io.trino.json.JsonItems;
import io.trino.server.protocol.arrow.ArrowVectorEncoder.BooleanEncoder;
import io.trino.server.protocol.arrow.ArrowVectorEncoder.ByteEncoder;
import io.trino.server.protocol.arrow.ArrowVectorEncoder.BytesEncoder;
import io.trino.server.protocol.arrow.ArrowVectorEncoder.ConvertedBytesEncoder;
import io.trino.server.protocol.arrow.ArrowVectorEncoder.InstantEncoder;
import io.trino.server.protocol.arrow.ArrowVectorEncoder.IntEncoder;
import io.trino.server.protocol.arrow.ArrowVectorEncoder.ListEncoder;
import io.trino.server.protocol.arrow.ArrowVectorEncoder.LongDecimalEncoder;
import io.trino.server.protocol.arrow.ArrowVectorEncoder.LongEncoder;
import io.trino.server.protocol.arrow.ArrowVectorEncoder.MapEncoder;
import io.trino.server.protocol.arrow.ArrowVectorEncoder.NullEncoder;
import io.trino.server.protocol.arrow.ArrowVectorEncoder.ShortDecimalEncoder;
import io.trino.server.protocol.arrow.ArrowVectorEncoder.ShortEncoder;
import io.trino.server.protocol.arrow.ArrowVectorEncoder.StructEncoder;
import io.trino.server.protocol.arrow.ArrowVectorEncoder.TimeEncoder;
import io.trino.server.protocol.arrow.ArrowVectorEncoder.TimestampEncoder;
import io.trino.server.protocol.arrow.ArrowVectorEncoder.TimestampWithOffsetEncoder;
import io.trino.server.protocol.arrow.ArrowVectorEncoder.UuidEncoder;
import io.trino.server.protocol.arrow.ArrowVectorEncoder.VariantEncoder;
import io.trino.server.protocol.arrow.FlatBufferWriter.Table;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RealType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.SqlNumber;
import io.trino.spi.type.SqlTime;
import io.trino.spi.type.SqlTimeWithTimeZone;
import io.trino.spi.type.SqlTimestamp;
import io.trino.spi.type.SqlTimestampWithTimeZone;
import io.trino.spi.type.SqlVarbinary;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.UuidType;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import io.trino.spi.type.VariantType;
import io.trino.type.JsonType;
import io.trino.type.SqlIntervalDayTime;
import io.trino.type.SqlIntervalYearMonth;
import io.trino.type.UnknownType;
import io.trino.util.variant.VariantUtil;
import tools.jackson.databind.json.JsonMapper;

import java.util.Base64;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.server.protocol.arrow.ArrowTimeUnit.MICROSECOND;
import static io.trino.server.protocol.arrow.ArrowTimeUnit.NANOSECOND;
import static io.trino.server.protocol.arrow.ArrowTimeUnit.forPrecision;
import static io.trino.server.protocol.arrow.WellKnownBinary.toWellKnownBinary;
import static io.trino.spi.type.Chars.padSpaces;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.type.VariantType.VARIANT;
import static java.util.Objects.requireNonNull;

/// Chooses the Arrow type for each type.
///
/// Types without an Arrow type of their own are one of the
/// [canonical extension types](https://arrow.apache.org/docs/format/CanonicalExtensions.html), or `geoarrow.wkb`. All
/// others are the text of the value as `arrow.opaque`.
///
/// By default, temporal values are in the types that most clients can use, even if digits after the nanoseconds or the
/// time zone are lost. With strict types they are not lost, or the query fails.
final class ArrowTypeMapping
{
    private static final int MAX_PRECISION = 9;

    private final JsonMapper mapper;
    private final boolean strict;
    private final boolean variantAsJson;

    public ArrowTypeMapping(JsonMapper mapper, boolean strict, boolean variantAsJson)
    {
        this.mapper = requireNonNull(mapper, "mapper is null");
        this.strict = strict;
        this.variantAsJson = variantAsJson;
    }

    public ArrowType map(Type type)
    {
        return switch (type) {
            case UnknownType _ -> ArrowType.nullType(new NullEncoder());
            case BooleanType _ -> ArrowType.bool(new BooleanEncoder());
            case TinyintType _ -> ArrowType.signedInteger(8, new ByteEncoder());
            case SmallintType _ -> ArrowType.signedInteger(16, new ShortEncoder());
            case IntegerType _ -> ArrowType.signedInteger(32, new IntEncoder());
            case BigintType _ -> ArrowType.signedInteger(64, new LongEncoder());
            case RealType _ -> ArrowType.float32(new IntEncoder());
            case DoubleType _ -> ArrowType.float64(new LongEncoder());
            case DecimalType decimalType -> ArrowType.decimal128(decimalType.getPrecision(), decimalType.getScale(), decimalType.isShort() ? new ShortDecimalEncoder() : new LongDecimalEncoder());
            case DateType _ -> ArrowType.date32(new IntEncoder());
            case TimeType timeType when isSupported(timeType.getPrecision()) -> mapTime(timeType);
            case TimestampType timestampType when isSupported(timestampType.getPrecision()) -> mapTimestamp(timestampType);
            case TimestampWithTimeZoneType timestampType when isSupported(timestampType.getPrecision()) -> mapTimestampWithTimeZone(timestampType);
            case VarcharType _ -> ArrowType.utf8(new BytesEncoder(true));
            case CharType charType -> ArrowType.utf8(new ConvertedBytesEncoder((block, position) -> padSpaces(getSlice(block, position), charType.getLength())));
            case VarbinaryType _ -> ArrowType.binary(new BytesEncoder(true));
            case UuidType _ -> ArrowType.fixedSizeBinary(16, new UuidEncoder()).extension("arrow.uuid", "");
            case JsonType _ -> json((block, position) -> JsonItems.toText((Json) JsonType.JSON.getObject(block, position)));
            case VariantType _ -> mapVariant();
            case ArrayType arrayType -> mapArray(arrayType);
            case MapType mapType -> mapMap(mapType);
            case RowType rowType -> mapRow(rowType);
            // The types of the geospatial plugin
            case Type _ when type.getBaseName().equals("Geometry") -> mapGeometry("{}");
            case Type _ when type.getBaseName().equals("SphericalGeography") -> mapGeometry("{\"crs\":\"OGC:CRS84\",\"crs_type\":\"authority_code\",\"edges\":\"spherical\"}");
            case Type _ -> mapOpaque(type);
        };
    }

    private boolean isSupported(int precision)
    {
        return !strict || precision <= MAX_PRECISION;
    }

    private static ArrowType mapTime(TimeType type)
    {
        if (type.getPrecision() <= 6) {
            return ArrowType.time64(MICROSECOND, new TimeEncoder(PICOSECONDS_PER_MICROSECOND));
        }
        return ArrowType.time64(NANOSECOND, new TimeEncoder(PICOSECONDS_PER_NANOSECOND));
    }

    private static ArrowType mapTimestamp(TimestampType type)
    {
        ArrowTimeUnit unit = forPrecision(type.getPrecision());
        // values already are microseconds
        if (unit == MICROSECOND) {
            return ArrowType.timestamp(unit, new LongEncoder());
        }
        return ArrowType.timestamp(unit, new TimestampEncoder(type.isShort(), unit));
    }

    private ArrowType mapTimestampWithTimeZone(TimestampWithTimeZoneType type)
    {
        ArrowTimeUnit unit = forPrecision(type.getPrecision());
        if (strict) {
            InstantEncoder instantEncoder = new InstantEncoder(type.isShort(), unit);
            TimestampWithOffsetEncoder encoder = new TimestampWithOffsetEncoder(type.isShort(), instantEncoder);
            return ArrowType.struct(
                            ImmutableList.of(
                                    ArrowType.utcTimestamp(unit, instantEncoder).field("timestamp", false),
                                    ArrowType.signedInteger(16, encoder).field("offset_minutes", false)),
                            encoder)
                    .extension("arrow.timestamp_with_offset", "");
        }
        if (unit != NANOSECOND) {
            unit = MICROSECOND;
        }
        return ArrowType.utcTimestamp(unit, new InstantEncoder(type.isShort(), unit));
    }

    private static ArrowType json(ConvertedBytesEncoder.Conversion conversion)
    {
        return ArrowType.utf8(new ConvertedBytesEncoder(conversion)).extension("arrow.json", "");
    }

    private ArrowType mapVariant()
    {
        if (variantAsJson) {
            return json((block, position) -> VariantUtil.asJson(VARIANT.getObject(block, position)));
        }
        ArrowType binary = ArrowType.binary(new BytesEncoder(false));
        return ArrowType.struct(ImmutableList.of(binary.field("metadata", false), binary.field("value", false)), new VariantEncoder())
                .extension("arrow.parquet.variant", "");
    }

    private ArrowType mapArray(ArrayType type)
    {
        ArrowType element = map(type.getElementType());
        return ArrowType.list(element.field("item", true), new ListEncoder(element.encoder()));
    }

    private ArrowType mapMap(MapType type)
    {
        ArrowType key = map(type.getKeyType());
        ArrowType value = map(type.getValueType());
        MapEncoder encoder = new MapEncoder(key.encoder(), value.encoder());
        ArrowType entries = ArrowType.struct(ImmutableList.of(key.field("key", false), value.field("value", true)), encoder);
        return ArrowType.map(entries.field("entries", false), encoder);
    }

    private ArrowType mapRow(RowType type)
    {
        ImmutableList.Builder<Table> fields = ImmutableList.builder();
        ImmutableList.Builder<ArrowVectorEncoder> encoders = ImmutableList.builder();
        for (int i = 0; i < type.getFields().size(); i++) {
            RowType.Field field = type.getFields().get(i);
            ArrowType fieldType = map(field.getType());
            fields.add(fieldType.field(field.getName().orElse("field" + i), true));
            encoders.add(fieldType.encoder());
        }
        return ArrowType.struct(fields.build(), new StructEncoder(encoders.build()));
    }

    private ArrowType mapGeometry(String metadata)
    {
        return ArrowType.binary(new ConvertedBytesEncoder((block, position) -> toWellKnownBinary(getSlice(block, position), strict)))
                .extension("geoarrow.wkb", metadata);
    }

    private ArrowType mapOpaque(Type type)
    {
        String metadata = mapper.writeValueAsString(ImmutableMap.of("type_name", type.getDisplayName(), "vendor_name", "trino"));
        return ArrowType.utf8(new ConvertedBytesEncoder((block, position) -> utf8Slice(toText(type.getObjectValue(block, position)))))
                .extension("arrow.opaque", metadata);
    }

    /// Returns the text in the JSON protocol.
    private String toText(Object value)
    {
        return switch (value) {
            case String text -> text;
            case SqlVarbinary bytes -> Base64.getEncoder().encodeToString(bytes.getBytes());
            case SqlNumber _, SqlIntervalDayTime _, SqlIntervalYearMonth _, SqlTime _, SqlTimeWithTimeZone _, SqlTimestamp _, SqlTimestampWithTimeZone _ -> value.toString();
            case Object _ -> mapper.writeValueAsString(value);
        };
    }

    private static Slice getSlice(ValueBlock block, int position)
    {
        return ((VariableWidthBlock) block).getSlice(position);
    }
}
