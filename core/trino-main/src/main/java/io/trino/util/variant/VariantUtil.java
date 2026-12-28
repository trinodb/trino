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
package io.trino.util.variant;

import com.google.common.collect.ImmutableMap;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceOutput;
import io.airlift.slice.Slices;
import io.trino.operator.scalar.time.TimeOperators;
import io.trino.operator.scalar.timestamp.DateToTimestampCast;
import io.trino.operator.scalar.timestamp.TimestampToTimestampWithTimeZoneCast;
import io.trino.operator.scalar.timestamp.VarcharToTimestampCast;
import io.trino.operator.scalar.timestamptz.DateToTimestampWithTimeZoneCast;
import io.trino.operator.scalar.timestamptz.VarcharToTimestampWithTimeZoneCast;
import io.trino.spi.TrinoException;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.VariableWidthBlockBuilder;
import io.trino.spi.block.VariantBlockBuilder;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RealType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.RowType.Field;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.UuidType;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import io.trino.spi.type.VariantType;
import io.trino.spi.variant.Header;
import io.trino.spi.variant.Header.PrimitiveType;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.Variant;
import io.trino.spi.variant.VariantDecoder;
import io.trino.spi.variant.VariantDecoder.ArrayLayout;
import io.trino.spi.variant.VariantDecoder.ObjectHeader;
import io.trino.type.BigintOperators;
import io.trino.type.BooleanOperators;
import io.trino.type.DateOperators;
import io.trino.type.DecimalCasts;
import io.trino.type.DoubleOperators;
import io.trino.type.IntegerOperators;
import io.trino.type.JsonType;
import io.trino.type.RealOperators;
import io.trino.type.SmallintOperators;
import io.trino.type.TinyintOperators;
import io.trino.type.UnknownType;
import io.trino.type.UuidOperators;
import io.trino.type.VarcharOperators;
import tools.jackson.core.JsonGenerator;
import tools.jackson.core.StreamWriteConstraints;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SliceUtf8.countCodePoints;
import static io.airlift.slice.SliceUtf8.trim;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.base.util.JsonUtils.jsonFactoryBuilder;
import static io.trino.spi.StandardErrorCode.INVALID_CAST_ARGUMENT;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.LongTimestampWithTimeZone.fromEpochMillisAndFraction;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeType.MAX_PRECISION;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.type.Timestamps.round;
import static io.trino.spi.type.Timestamps.roundDiv;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.UNBOUNDED_LENGTH;
import static io.trino.spi.variant.Header.BasicType.PRIMITIVE;
import static io.trino.spi.variant.Header.PrimitiveType.BINARY;
import static io.trino.spi.variant.Header.primitiveHeader;
import static io.trino.spi.variant.Metadata.EMPTY_METADATA;
import static io.trino.spi.variant.Metadata.EMPTY_METADATA_SLICE;
import static io.trino.spi.variant.Variant.MAX_NESTING_DEPTH;
import static io.trino.spi.variant.VariantEncoder.ENCODED_TIMESTAMP_SIZE;
import static io.trino.type.BooleanOperators.castToVarchar;
import static io.trino.type.DateTimes.formatTimestamp;
import static io.trino.type.DateTimes.formatTimestampWithTimeZone;
import static io.trino.type.DateTimes.rescale;
import static io.trino.type.DateTimes.scaleFactor;
import static io.trino.type.JsonType.JSON;
import static io.trino.util.JsonUtil.createJsonGenerator;
import static io.trino.util.JsonUtil.truncateIfNecessaryForErrorMessage;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.Math.floorDiv;
import static java.lang.Math.floorMod;
import static java.lang.String.format;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.time.ZoneOffset.UTC;
import static tools.jackson.core.TokenStreamFactory.Feature.CANONICALIZE_PROPERTY_NAMES;
import static tools.jackson.core.json.JsonWriteFeature.COMBINE_UNICODE_SURROGATES_IN_UTF8;
import static tools.jackson.core.json.JsonWriteFeature.ESCAPE_NON_ASCII;

public final class VariantUtil
{
    private static final byte NULL_HEADER = primitiveHeader(PrimitiveType.NULL);
    private static final byte BOOLEAN_TRUE_HEADER = primitiveHeader(PrimitiveType.BOOLEAN_TRUE);
    private static final byte BOOLEAN_FALSE_HEADER = primitiveHeader(PrimitiveType.BOOLEAN_FALSE);
    private static final byte INT8_HEADER = primitiveHeader(PrimitiveType.INT8);
    private static final byte INT16_HEADER = primitiveHeader(PrimitiveType.INT16);
    private static final byte INT32_HEADER = primitiveHeader(PrimitiveType.INT32);
    private static final byte INT64_HEADER = primitiveHeader(PrimitiveType.INT64);
    private static final byte FLOAT_HEADER = primitiveHeader(PrimitiveType.FLOAT);
    private static final byte DOUBLE_HEADER = primitiveHeader(PrimitiveType.DOUBLE);
    private static final byte DATE_HEADER = primitiveHeader(PrimitiveType.DATE);
    private static final byte STRING_HEADER = primitiveHeader(PrimitiveType.STRING);

    private static final int MAX_CACHED_DICTIONARY_SIZE = 4096;

    private static final JsonMapper JSON_MAPPER = new JsonMapper(jsonFactoryBuilder()
            .disable(CANONICALIZE_PROPERTY_NAMES)
            // Deliberately overrides jsonFactoryBuilder(), which disables this feature:
            // prevents characters outside BMP (e.g., emoji) from being escaped as surrogate pairs
            .enable(COMBINE_UNICODE_SURROGATES_IN_UTF8)
            .disable(ESCAPE_NON_ASCII)
            // Jackson counts open containers, so an array or object at the deepest allowed level is one past the limit
            .streamWriteConstraints(StreamWriteConstraints.builder()
                    .maxNestingDepth(MAX_NESTING_DEPTH + 1)
                    .build())
            .build());

    private VariantUtil() {}

    public static boolean canCastToVariant(Type type)
    {
        if (type instanceof UnknownType ||
                type instanceof BooleanType ||
                type instanceof TinyintType ||
                type instanceof SmallintType ||
                type instanceof IntegerType ||
                type instanceof BigintType ||
                type instanceof RealType ||
                type instanceof DoubleType ||
                type instanceof DecimalType ||
                type instanceof VarcharType ||
                type instanceof VarbinaryType ||
                type instanceof VariantType ||
                type instanceof TimestampType ||
                type instanceof TimestampWithTimeZoneType ||
                type instanceof DateType ||
                type instanceof TimeType ||
                type instanceof UuidType ||
                type instanceof JsonType) {
            return true;
        }
        if (type instanceof ArrayType arrayType) {
            return canCastToVariant(arrayType.getElementType());
        }
        if (type instanceof MapType mapType) {
            return mapType.getKeyType() instanceof VarcharType &&
                    canCastToVariant(mapType.getValueType());
        }
        if (type instanceof RowType rowType) {
            return rowType.getFieldTypes().stream().allMatch(VariantUtil::canCastToVariant);
        }
        return false;
    }

    public static boolean canCastFromVariant(Type type)
    {
        if (type instanceof UnknownType ||
                type instanceof BooleanType ||
                type instanceof TinyintType ||
                type instanceof SmallintType ||
                type instanceof IntegerType ||
                type instanceof BigintType ||
                type instanceof RealType ||
                type instanceof DoubleType ||
                type instanceof DecimalType ||
                type instanceof VarcharType ||
                type instanceof VarbinaryType ||
                type instanceof VariantType ||
                type instanceof TimestampType ||
                type instanceof TimestampWithTimeZoneType ||
                type instanceof DateType ||
                type instanceof TimeType ||
                type instanceof UuidType ||
                type instanceof JsonType) {
            return true;
        }
        if (type instanceof ArrayType arrayType) {
            return canCastFromVariant(arrayType.getElementType());
        }
        if (type instanceof MapType mapType) {
            return mapType.getKeyType() instanceof VarcharType && canCastFromVariant(mapType.getValueType());
        }
        if (type instanceof RowType rowType) {
            return rowType.getFieldTypes().stream().allMatch(VariantUtil::canCastFromVariant);
        }
        return false;
    }

    // utility functions for cast to VARIANT
    public static Variant fromLongTimestamp(LongTimestamp timestamp)
    {
        Slice data = Slices.allocate(ENCODED_TIMESTAMP_SIZE);
        PrimitiveVariantEncoder.encodeLongTimestamp(timestamp, data, 0);
        return Variant.from(EMPTY_METADATA, data);
    }

    public static Variant fromLongTimestampWithTimeZone(int precision, LongTimestampWithTimeZone timestamp)
    {
        Slice data = Slices.allocate(ENCODED_TIMESTAMP_SIZE);
        PrimitiveVariantEncoder.encodeLongTimestampWithTimeZone(precision, timestamp, data, 0);
        return Variant.from(EMPTY_METADATA, data);
    }

    // Utility functions for cast from VARIANT.
    // The (Slice data, int offset) overloads below assume the caller has already validated
    // that the encoded value at offset fits within its row bounds (e.g. via VariantDecoder.valueSize).
    public static Slice asVarchar(Variant variant)
    {
        return asVarchar(variant.data(), 0);
    }

    public static Slice asVarchar(Slice data, int offset)
    {
        byte header = data.getByte(offset);
        Header.BasicType basicType = Header.getBasicType(header);
        return switch (basicType) {
            case PRIMITIVE -> {
                PrimitiveType primitiveType = Header.getPrimitiveType(header);
                yield switch (primitiveType) {
                    case NULL -> null;
                    case STRING -> VariantDecoder.getString(data, offset);
                    case BOOLEAN_TRUE -> castToVarchar(UNBOUNDED_LENGTH, true);
                    case BOOLEAN_FALSE -> castToVarchar(UNBOUNDED_LENGTH, false);
                    case INT8 -> utf8Slice(String.valueOf(VariantDecoder.getByte(data, offset)));
                    case INT16 -> utf8Slice(String.valueOf(VariantDecoder.getShort(data, offset)));
                    case INT32 -> utf8Slice(String.valueOf(VariantDecoder.getInt(data, offset)));
                    case INT64 -> utf8Slice(String.valueOf(VariantDecoder.getLong(data, offset)));
                    case DECIMAL4, DECIMAL8, DECIMAL16 -> utf8Slice(VariantDecoder.getDecimal(data, offset).toString());
                    case FLOAT -> RealOperators.castToVarchar(UNBOUNDED_LENGTH, floatToRawIntBits(VariantDecoder.getFloat(data, offset)));
                    case DOUBLE -> DoubleOperators.castToVarchar(UNBOUNDED_LENGTH, VariantDecoder.getDouble(data, offset));
                    case DATE -> DateOperators.castToVarchar(UNBOUNDED_LENGTH, VariantDecoder.getDate(data, offset));
                    case TIME_NTZ_MICROS -> TimeOperators.castToVarchar(UNBOUNDED_LENGTH, 6, VariantDecoder.getTimeMicros(data, offset) * PICOSECONDS_PER_MICROSECOND);
                    case TIMESTAMP_UTC_MICROS -> {
                        long micros = VariantDecoder.getTimestampMicros(data, offset);
                        long epochMillis = floorDiv(micros, MICROSECONDS_PER_MILLISECOND);
                        int picosOfMilli = floorMod(micros, MICROSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_MICROSECOND;
                        yield utf8Slice(formatTimestampWithTimeZone(6, epochMillis, picosOfMilli, UTC_KEY.getZoneId()));
                    }
                    case TIMESTAMP_NTZ_MICROS -> utf8Slice(formatTimestamp(6, VariantDecoder.getTimestampMicros(data, offset), 0, UTC));
                    case TIMESTAMP_UTC_NANOS -> {
                        long nanos = VariantDecoder.getTimestampNanos(data, offset);
                        long epochMillis = floorDiv(nanos, NANOSECONDS_PER_MILLISECOND);
                        int picosOfMilli = floorMod(nanos, NANOSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_NANOSECOND;
                        yield utf8Slice(formatTimestampWithTimeZone(9, epochMillis, picosOfMilli, UTC_KEY.getZoneId()));
                    }
                    case TIMESTAMP_NTZ_NANOS -> {
                        long nanos = VariantDecoder.getTimestampNanos(data, offset);
                        long epochMicros = floorDiv(nanos, NANOSECONDS_PER_MICROSECOND);
                        int picosOfMicros = floorMod(nanos, NANOSECONDS_PER_MICROSECOND) * PICOSECONDS_PER_NANOSECOND;
                        yield utf8Slice(formatTimestamp(9, epochMicros, picosOfMicros, UTC));
                    }
                    case UUID -> utf8Slice(VariantDecoder.getUuid(data, offset).toString());
                    case BINARY -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to VARCHAR: " + primitiveType);
                };
            }
            case SHORT_STRING -> VariantDecoder.getString(data, offset);
            case OBJECT, ARRAY -> throw new VariantCastException("Unsupported VARIANT type for cast to VARCHAR: " + basicType);
        };
    }

    public static Boolean asBoolean(Variant variant)
    {
        return asBoolean(variant.data(), 0);
    }

    public static Boolean asBoolean(Slice data, int offset)
    {
        byte header = data.getByte(offset);
        Header.BasicType basicType = Header.getBasicType(header);
        return switch (basicType) {
            case PRIMITIVE -> {
                PrimitiveType primitiveType = Header.getPrimitiveType(header);
                yield switch (primitiveType) {
                    case NULL -> null;
                    case BOOLEAN_TRUE -> true;
                    case BOOLEAN_FALSE -> false;
                    case STRING -> VarcharOperators.castToBoolean(VariantDecoder.getString(data, offset));
                    case INT8 -> TinyintOperators.castToBoolean(VariantDecoder.getByte(data, offset));
                    case INT16 -> SmallintOperators.castToBoolean(VariantDecoder.getShort(data, offset));
                    case INT32 -> IntegerOperators.castToBoolean(VariantDecoder.getInt(data, offset));
                    case INT64 -> BigintOperators.castToBoolean(VariantDecoder.getLong(data, offset));
                    case DECIMAL4, DECIMAL8, DECIMAL16 -> VariantDecoder.getDecimal(data, offset).compareTo(BigDecimal.ZERO) != 0;
                    case FLOAT -> DoubleOperators.castToBoolean(VariantDecoder.getFloat(data, offset));
                    case DOUBLE -> DoubleOperators.castToBoolean(VariantDecoder.getDouble(data, offset));
                    case BINARY, DATE, TIME_NTZ_MICROS,
                         TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS, TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS,
                         UUID -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to BOOLEAN: " + primitiveType);
                };
            }
            case SHORT_STRING -> VarcharOperators.castToBoolean(VariantDecoder.getString(data, offset));
            case OBJECT, ARRAY -> throw new VariantCastException("Unsupported VARIANT type for cast to BOOLEAN: " + basicType);
        };
    }

    public static Long asTinyint(Variant variant)
    {
        return asTinyint(variant.data(), 0);
    }

    public static Long asTinyint(Slice data, int offset)
    {
        byte header = data.getByte(offset);
        Header.BasicType basicType = Header.getBasicType(header);
        return switch (basicType) {
            case PRIMITIVE -> {
                PrimitiveType primitiveType = Header.getPrimitiveType(header);
                yield switch (primitiveType) {
                    case NULL -> null;
                    case BOOLEAN_TRUE -> BooleanOperators.castToTinyint(true);
                    case BOOLEAN_FALSE -> BooleanOperators.castToTinyint(false);
                    case STRING -> VarcharOperators.castToTinyint(VariantDecoder.getString(data, offset));
                    case INT8 -> (long) VariantDecoder.getByte(data, offset);
                    case INT16 -> SmallintOperators.castToTinyint(VariantDecoder.getShort(data, offset));
                    case INT32 -> IntegerOperators.castToTinyint(VariantDecoder.getInt(data, offset));
                    case INT64 -> BigintOperators.castToTinyint(VariantDecoder.getLong(data, offset));
                    case DECIMAL4, DECIMAL8, DECIMAL16 -> {
                        BigDecimal decimalValue = VariantDecoder.getDecimal(data, offset);
                        try {
                            yield (long) decimalValue.byteValueExact();
                        }
                        catch (ArithmeticException e) {
                            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Out of range for tinyint: " + decimalValue, e);
                        }
                    }
                    case FLOAT -> DoubleOperators.castToTinyint(VariantDecoder.getFloat(data, offset));
                    case DOUBLE -> DoubleOperators.castToTinyint(VariantDecoder.getDouble(data, offset));
                    case BINARY, DATE, TIME_NTZ_MICROS,
                         TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS, TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS,
                         UUID -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to TINYINT: " + primitiveType);
                };
            }
            case SHORT_STRING -> VarcharOperators.castToTinyint(VariantDecoder.getString(data, offset));
            case OBJECT, ARRAY -> throw new VariantCastException("Unsupported VARIANT type for cast to TINYINT: " + basicType);
        };
    }

    public static Long asSmallint(Variant variant)
    {
        return asSmallint(variant.data(), 0);
    }

    public static Long asSmallint(Slice data, int offset)
    {
        byte header = data.getByte(offset);
        Header.BasicType basicType = Header.getBasicType(header);
        return switch (basicType) {
            case PRIMITIVE -> {
                PrimitiveType primitiveType = Header.getPrimitiveType(header);
                yield switch (primitiveType) {
                    case NULL -> null;
                    case BOOLEAN_TRUE -> BooleanOperators.castToSmallint(true);
                    case BOOLEAN_FALSE -> BooleanOperators.castToSmallint(false);
                    case STRING -> VarcharOperators.castToSmallint(VariantDecoder.getString(data, offset));
                    case INT8 -> (long) VariantDecoder.getByte(data, offset);
                    case INT16 -> (long) VariantDecoder.getShort(data, offset);
                    case INT32 -> IntegerOperators.castToSmallint(VariantDecoder.getInt(data, offset));
                    case INT64 -> BigintOperators.castToSmallint(VariantDecoder.getLong(data, offset));
                    case DECIMAL4, DECIMAL8, DECIMAL16 -> {
                        BigDecimal decimalValue = VariantDecoder.getDecimal(data, offset);
                        try {
                            yield (long) decimalValue.shortValueExact();
                        }
                        catch (ArithmeticException e) {
                            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Out of range for smallint: " + decimalValue, e);
                        }
                    }
                    case FLOAT -> DoubleOperators.castToSmallint(VariantDecoder.getFloat(data, offset));
                    case DOUBLE -> DoubleOperators.castToSmallint(VariantDecoder.getDouble(data, offset));
                    case BINARY, DATE, TIME_NTZ_MICROS,
                         TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS, TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS,
                         UUID -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to SMALLINT: " + primitiveType);
                };
            }
            case SHORT_STRING -> VarcharOperators.castToSmallint(VariantDecoder.getString(data, offset));
            case OBJECT, ARRAY -> throw new VariantCastException("Unsupported VARIANT type for cast to SMALLINT: " + basicType);
        };
    }

    public static Long asInteger(Variant variant)
    {
        return asInteger(variant.data(), 0);
    }

    public static Long asInteger(Slice data, int offset)
    {
        byte header = data.getByte(offset);
        Header.BasicType basicType = Header.getBasicType(header);
        return switch (basicType) {
            case PRIMITIVE -> {
                PrimitiveType primitiveType = Header.getPrimitiveType(header);
                yield switch (primitiveType) {
                    case NULL -> null;
                    case BOOLEAN_TRUE -> BooleanOperators.castToInteger(true);
                    case BOOLEAN_FALSE -> BooleanOperators.castToInteger(false);
                    case STRING -> VarcharOperators.castToInteger(VariantDecoder.getString(data, offset));
                    case INT8 -> (long) VariantDecoder.getByte(data, offset);
                    case INT16 -> (long) VariantDecoder.getShort(data, offset);
                    case INT32 -> (long) VariantDecoder.getInt(data, offset);
                    case INT64 -> BigintOperators.castToInteger(VariantDecoder.getLong(data, offset));
                    case DECIMAL4, DECIMAL8, DECIMAL16 -> {
                        BigDecimal decimalValue = VariantDecoder.getDecimal(data, offset);
                        try {
                            yield (long) decimalValue.intValueExact();
                        }
                        catch (ArithmeticException e) {
                            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Out of range for integer: " + decimalValue, e);
                        }
                    }
                    case FLOAT -> DoubleOperators.castToInteger(VariantDecoder.getFloat(data, offset));
                    case DOUBLE -> DoubleOperators.castToInteger(VariantDecoder.getDouble(data, offset));
                    case BINARY, DATE, TIME_NTZ_MICROS,
                         TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS, TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS,
                         UUID -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to INTEGER: " + primitiveType);
                };
            }
            case SHORT_STRING -> VarcharOperators.castToInteger(VariantDecoder.getString(data, offset));
            case OBJECT, ARRAY -> throw new VariantCastException("Unsupported VARIANT type for cast to INTEGER: " + basicType);
        };
    }

    public static Long asBigint(Variant variant)
    {
        return asBigint(variant.data(), 0);
    }

    public static Long asBigint(Slice data, int offset)
    {
        byte header = data.getByte(offset);
        Header.BasicType basicType = Header.getBasicType(header);
        return switch (basicType) {
            case PRIMITIVE -> {
                PrimitiveType primitiveType = Header.getPrimitiveType(header);
                yield switch (primitiveType) {
                    case NULL -> null;
                    case BOOLEAN_TRUE -> BooleanOperators.castToBigint(true);
                    case BOOLEAN_FALSE -> BooleanOperators.castToBigint(false);
                    case STRING -> VarcharOperators.castToBigint(VariantDecoder.getString(data, offset));
                    case INT8 -> (long) VariantDecoder.getByte(data, offset);
                    case INT16 -> (long) VariantDecoder.getShort(data, offset);
                    case INT32 -> (long) VariantDecoder.getInt(data, offset);
                    case INT64 -> VariantDecoder.getLong(data, offset);
                    case DECIMAL4, DECIMAL8, DECIMAL16 -> {
                        BigDecimal decimalValue = VariantDecoder.getDecimal(data, offset);
                        try {
                            yield decimalValue.longValueExact();
                        }
                        catch (ArithmeticException e) {
                            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Out of range for bigint: " + decimalValue, e);
                        }
                    }
                    case FLOAT -> DoubleOperators.castToBigint(VariantDecoder.getFloat(data, offset));
                    case DOUBLE -> DoubleOperators.castToBigint(VariantDecoder.getDouble(data, offset));
                    case BINARY, DATE, TIME_NTZ_MICROS,
                         TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS, TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS,
                         UUID -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to BIGINT: " + primitiveType);
                };
            }
            case SHORT_STRING -> VarcharOperators.castToBigint(VariantDecoder.getString(data, offset));
            case OBJECT, ARRAY -> throw new VariantCastException("Unsupported VARIANT type for cast to BIGINT: " + basicType);
        };
    }

    public static Long asReal(Variant variant)
    {
        return asReal(variant.data(), 0);
    }

    public static Long asReal(Slice data, int offset)
    {
        byte header = data.getByte(offset);
        Header.BasicType basicType = Header.getBasicType(header);
        return switch (basicType) {
            case PRIMITIVE -> {
                PrimitiveType primitiveType = Header.getPrimitiveType(header);
                yield switch (primitiveType) {
                    case NULL -> null;
                    case BOOLEAN_TRUE -> BooleanOperators.castToReal(true);
                    case BOOLEAN_FALSE -> BooleanOperators.castToReal(false);
                    case STRING -> VarcharOperators.castToReal(VariantDecoder.getString(data, offset));
                    case INT8 -> TinyintOperators.castToReal(VariantDecoder.getByte(data, offset));
                    case INT16 -> SmallintOperators.castToReal(VariantDecoder.getShort(data, offset));
                    case INT32 -> IntegerOperators.castToReal(VariantDecoder.getInt(data, offset));
                    case INT64 -> BigintOperators.castToReal(VariantDecoder.getLong(data, offset));
                    case DECIMAL4, DECIMAL8, DECIMAL16 -> (long) floatToRawIntBits(VariantDecoder.getDecimal(data, offset).floatValue());
                    case FLOAT -> (long) floatToRawIntBits(VariantDecoder.getFloat(data, offset));
                    case DOUBLE -> DoubleOperators.castToReal(VariantDecoder.getDouble(data, offset));
                    case BINARY, DATE, TIME_NTZ_MICROS,
                         TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS, TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS,
                         UUID -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to REAL: " + primitiveType);
                };
            }
            case SHORT_STRING -> VarcharOperators.castToReal(VariantDecoder.getString(data, offset));
            case OBJECT, ARRAY -> throw new VariantCastException("Unsupported VARIANT type for cast to REAL: " + basicType);
        };
    }

    public static Double asDouble(Variant variant)
    {
        return asDouble(variant.data(), 0);
    }

    public static Double asDouble(Slice data, int offset)
    {
        byte header = data.getByte(offset);
        Header.BasicType basicType = Header.getBasicType(header);
        return switch (basicType) {
            case PRIMITIVE -> {
                PrimitiveType primitiveType = Header.getPrimitiveType(header);
                yield switch (primitiveType) {
                    case NULL -> null;
                    case BOOLEAN_TRUE -> BooleanOperators.castToDouble(true);
                    case BOOLEAN_FALSE -> BooleanOperators.castToDouble(false);
                    case STRING -> VarcharOperators.castToDouble(VariantDecoder.getString(data, offset));
                    case INT8 -> TinyintOperators.castToDouble(VariantDecoder.getByte(data, offset));
                    case INT16 -> SmallintOperators.castToDouble(VariantDecoder.getShort(data, offset));
                    case INT32 -> IntegerOperators.castToDouble(VariantDecoder.getInt(data, offset));
                    case INT64 -> BigintOperators.castToDouble(VariantDecoder.getLong(data, offset));
                    case DECIMAL4, DECIMAL8, DECIMAL16 -> VariantDecoder.getDecimal(data, offset).doubleValue();
                    case FLOAT -> (double) VariantDecoder.getFloat(data, offset);
                    case DOUBLE -> VariantDecoder.getDouble(data, offset);
                    case BINARY, DATE, TIME_NTZ_MICROS,
                         TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS, TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS,
                         UUID -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to DOUBLE: " + primitiveType);
                };
            }
            case SHORT_STRING -> VarcharOperators.castToDouble(VariantDecoder.getString(data, offset));
            case OBJECT, ARRAY -> throw new VariantCastException("Unsupported VARIANT type for cast to DOUBLE: " + basicType);
        };
    }

    public static Long asShortDecimal(Variant variant, int precision, int scale)
    {
        return asShortDecimal(variant.data(), 0, precision, scale);
    }

    private static Long asShortDecimal(Slice data, int offset, int precision, int scale)
    {
        BigDecimal bigDecimal = asJavaDecimal(data, offset, precision, scale);
        if (bigDecimal == null) {
            return null;
        }
        return bigDecimal.unscaledValue().longValue();
    }

    public static Int128 asLongDecimal(Variant variant, int precision, int scale)
    {
        return asLongDecimal(variant.data(), 0, precision, scale);
    }

    private static Int128 asLongDecimal(Slice data, int offset, int precision, int scale)
    {
        BigDecimal bigDecimal = asJavaDecimal(data, offset, precision, scale);
        if (bigDecimal == null) {
            return null;
        }
        return Int128.valueOf(bigDecimal.unscaledValue());
    }

    private static BigDecimal asJavaDecimal(Slice data, int offset, int precision, int scale)
    {
        byte header = data.getByte(offset);
        Header.BasicType basicType = Header.getBasicType(header);
        BigDecimal bigDecimal;
        try {
            bigDecimal = switch (basicType) {
                case PRIMITIVE -> {
                    PrimitiveType primitiveType = Header.getPrimitiveType(header);
                    yield switch (primitiveType) {
                        case NULL -> null;
                        case BOOLEAN_TRUE -> BigDecimal.ONE;
                        case BOOLEAN_FALSE -> BigDecimal.ZERO;
                        case STRING -> new BigDecimal(VariantDecoder.getStringUtf8(data, offset));
                        case INT8 -> BigDecimal.valueOf(VariantDecoder.getByte(data, offset));
                        case INT16 -> BigDecimal.valueOf(VariantDecoder.getShort(data, offset));
                        case INT32 -> BigDecimal.valueOf(VariantDecoder.getInt(data, offset));
                        case INT64 -> BigDecimal.valueOf(VariantDecoder.getLong(data, offset));
                        case DECIMAL4, DECIMAL8, DECIMAL16 -> VariantDecoder.getDecimal(data, offset);
                        case FLOAT -> new BigDecimal(Float.toString(VariantDecoder.getFloat(data, offset)));
                        case DOUBLE -> BigDecimal.valueOf(VariantDecoder.getDouble(data, offset));
                        case BINARY, DATE, TIME_NTZ_MICROS,
                             TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS, TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS,
                             UUID -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to DECIMAL(%s,%s): %s".formatted(precision, scale, primitiveType));
                    };
                }
                case SHORT_STRING -> new BigDecimal(VariantDecoder.getStringUtf8(data, offset));
                case OBJECT, ARRAY -> throw new VariantCastException("Unsupported VARIANT type for cast to DECIMAL(%s,%s): %s".formatted(precision, scale, basicType));
            };
        }
        catch (NumberFormatException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, "Cannot cast input variant to DECIMAL(" + precision + "," + scale + ")", e);
        }
        if (bigDecimal == null) {
            return null;
        }
        try {
            bigDecimal = DecimalCasts.roundToScale(bigDecimal, scale);
        }
        catch (ArithmeticException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, "Cannot cast input variant to DECIMAL(" + precision + "," + scale + ")", e);
        }
        if (bigDecimal.precision() > precision) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, "Cannot cast input variant to DECIMAL(" + precision + "," + scale + ")");
        }
        return bigDecimal;
    }

    public static Long asDate(Variant variant)
    {
        return asDate(variant.data(), 0);
    }

    public static Long asDate(Slice data, int offset)
    {
        byte header = data.getByte(offset);
        Header.BasicType basicType = Header.getBasicType(header);
        return switch (basicType) {
            case PRIMITIVE -> {
                PrimitiveType primitiveType = Header.getPrimitiveType(header);
                yield switch (primitiveType) {
                    case NULL -> null;
                    case DATE -> (long) VariantDecoder.getDate(data, offset);
                    case TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS -> {
                        long micros = VariantDecoder.getTimestampMicros(data, offset);
                        long epochSeconds = floorDiv(micros, MICROSECONDS_PER_SECOND);
                        int nanoAdjustment = floorMod(micros, MICROSECONDS_PER_SECOND) * NANOSECONDS_PER_MICROSECOND;
                        yield Instant.ofEpochSecond(epochSeconds, nanoAdjustment)
                                .atZone(UTC)
                                .toLocalDate()
                                .toEpochDay();
                    }
                    case TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS -> {
                        long nanos = VariantDecoder.getTimestampNanos(data, offset);
                        long epochSeconds = floorDiv(nanos, NANOSECONDS_PER_SECOND);
                        long nanoAdjustment = floorMod(nanos, NANOSECONDS_PER_SECOND);
                        yield Instant.ofEpochSecond(epochSeconds, nanoAdjustment)
                                .atZone(UTC)
                                .toLocalDate()
                                .toEpochDay();
                    }
                    case STRING -> DateOperators.castFromVarchar(VariantDecoder.getString(data, offset));
                    case BOOLEAN_TRUE, BOOLEAN_FALSE,
                         INT8, INT16, INT32, INT64, DECIMAL4, DECIMAL8, DECIMAL16, FLOAT, DOUBLE,
                         BINARY, TIME_NTZ_MICROS, UUID -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to DATE: " + primitiveType);
                };
            }
            case SHORT_STRING -> DateOperators.castFromVarchar(VariantDecoder.getString(data, offset));
            case OBJECT, ARRAY -> throw new VariantCastException("Unsupported VARIANT type for cast to DATE: " + basicType);
        };
    }

    public static Long asTime(Variant variant, int precision)
    {
        return asTime(variant.data(), 0, precision);
    }

    public static Long asTime(Slice data, int offset, int precision)
    {
        byte header = data.getByte(offset);
        Header.BasicType basicType = Header.getBasicType(header);
        return switch (basicType) {
            case PRIMITIVE -> {
                PrimitiveType primitiveType = Header.getPrimitiveType(header);
                yield switch (primitiveType) {
                    case NULL -> null;
                    case TIME_NTZ_MICROS -> {
                        long timePicos = VariantDecoder.getTimeMicros(data, offset) * PICOSECONDS_PER_MICROSECOND;
                        // round can round up to a value equal to 24h, so we need to compute modulo 24h
                        yield round(timePicos, MAX_PRECISION - precision) % PICOSECONDS_PER_DAY;
                    }
                    case TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS -> {
                        long micros = floorMod(VariantDecoder.getTimestampMicros(data, offset), MICROSECONDS_PER_DAY);
                        long timePicos = micros * PICOSECONDS_PER_MICROSECOND;
                        // round can round up to a value equal to 24h, so we need to compute modulo 24h
                        yield round(timePicos, MAX_PRECISION - precision) % PICOSECONDS_PER_DAY;
                    }
                    case TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS -> {
                        long nanos = floorMod(VariantDecoder.getTimestampNanos(data, offset), NANOSECONDS_PER_DAY);
                        long timePicos = nanos * PICOSECONDS_PER_NANOSECOND;
                        // round can round up to a value equal to 24h, so we need to compute modulo 24h
                        yield round(timePicos, MAX_PRECISION - precision) % PICOSECONDS_PER_DAY;
                    }
                    case STRING -> TimeOperators.castFromVarchar(precision, VariantDecoder.getString(data, offset));
                    case BOOLEAN_TRUE, BOOLEAN_FALSE,
                         INT8, INT16, INT32, INT64, DECIMAL4, DECIMAL8, DECIMAL16, FLOAT, DOUBLE,
                         BINARY, DATE, UUID -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to TIME: " + primitiveType);
                };
            }
            case SHORT_STRING -> TimeOperators.castFromVarchar(precision, VariantDecoder.getString(data, offset));
            case OBJECT, ARRAY -> throw new VariantCastException("Unsupported VARIANT type for cast to TIME: " + basicType);
        };
    }

    public static Long asShortTimestamp(Variant variant, int precision)
    {
        return asShortTimestamp(variant.data(), 0, precision);
    }

    public static Long asShortTimestamp(Slice data, int offset, int precision)
    {
        if (precision < 0 || precision > TimestampType.MAX_SHORT_PRECISION) {
            throw new IllegalArgumentException("precision must be between 0 and " + TimestampType.MAX_SHORT_PRECISION);
        }

        byte header = data.getByte(offset);
        Header.BasicType basicType = Header.getBasicType(header);
        return switch (basicType) {
            case PRIMITIVE -> {
                PrimitiveType primitiveType = Header.getPrimitiveType(header);
                yield switch (primitiveType) {
                    case NULL -> null;
                    case DATE -> DateToTimestampCast.castToShort(VariantDecoder.getDate(data, offset));
                    case TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS -> {
                        long micros = VariantDecoder.getTimestampMicros(data, offset);
                        if (precision == 6) {
                            yield micros;
                        }
                        try {
                            yield round(micros, 6 - precision);
                        }
                        catch (ArithmeticException e) {
                            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Timestamp out of range", e);
                        }
                    }
                    case TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS -> {
                        long nanos = VariantDecoder.getTimestampNanos(data, offset);
                        // round is always required since the max precision is 6 (microseconds)
                        yield rescale(roundDiv(nanos, scaleFactor(precision, 9)), precision, 6);
                    }
                    case STRING -> VarcharToTimestampCast.castToShort(precision, VariantDecoder.getString(data, offset));
                    case BOOLEAN_TRUE, BOOLEAN_FALSE,
                         INT8, INT16, INT32, INT64, DECIMAL4, DECIMAL8, DECIMAL16, FLOAT, DOUBLE,
                         BINARY, TIME_NTZ_MICROS, UUID -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to TIMESTAMP(%d): %s".formatted(precision, primitiveType));
                };
            }
            case SHORT_STRING -> VarcharToTimestampCast.castToShort(precision, VariantDecoder.getString(data, offset));
            case OBJECT, ARRAY -> throw new VariantCastException("Unsupported VARIANT type for cast to TIMESTAMP(%d): %s".formatted(precision, basicType));
        };
    }

    public static LongTimestamp asLongTimestamp(Variant variant, int precision)
    {
        return asLongTimestamp(variant.data(), 0, precision);
    }

    public static LongTimestamp asLongTimestamp(Slice data, int offset, int precision)
    {
        if (precision <= TimestampType.MAX_SHORT_PRECISION || precision > TimestampType.MAX_PRECISION) {
            throw new IllegalArgumentException("precision must be between %d and %d".formatted(TimestampType.MAX_SHORT_PRECISION, TimestampType.MAX_PRECISION));
        }

        byte header = data.getByte(offset);
        Header.BasicType basicType = Header.getBasicType(header);
        return switch (basicType) {
            case PRIMITIVE -> {
                PrimitiveType primitiveType = Header.getPrimitiveType(header);
                yield switch (primitiveType) {
                    case NULL -> null;
                    case DATE -> DateToTimestampCast.castToLong(VariantDecoder.getDate(data, offset));
                    case TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS -> new LongTimestamp(VariantDecoder.getTimestampMicros(data, offset), 0);
                    case TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS -> {
                        long nanos = VariantDecoder.getTimestampNanos(data, offset);
                        long micros = floorDiv(nanos, NANOSECONDS_PER_MICROSECOND);
                        int nanosOfMicro = floorMod(nanos, NANOSECONDS_PER_MICROSECOND);
                        if (precision < 9) {
                            nanosOfMicro = (int) round(nanosOfMicro, 9 - precision);
                            if (nanosOfMicro == NANOSECONDS_PER_MICROSECOND) {
                                micros++;
                                nanosOfMicro = 0;
                            }
                        }
                        yield new LongTimestamp(micros, nanosOfMicro * PICOSECONDS_PER_NANOSECOND);
                    }
                    case STRING -> VarcharToTimestampCast.castToLong(precision, VariantDecoder.getString(data, offset));
                    case BOOLEAN_TRUE, BOOLEAN_FALSE,
                         INT8, INT16, INT32, INT64, DECIMAL4, DECIMAL8, DECIMAL16, FLOAT, DOUBLE,
                         BINARY, TIME_NTZ_MICROS, UUID -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to TIMESTAMP(%d): %s".formatted(precision, primitiveType));
                };
            }
            case SHORT_STRING -> VarcharToTimestampCast.castToLong(precision, VariantDecoder.getString(data, offset));
            case OBJECT, ARRAY -> throw new VariantCastException("Unsupported VARIANT type for cast to TIMESTAMP(%d): %s".formatted(precision, basicType));
        };
    }

    public static Long asShortTimestampWithTimeZone(Variant variant, int precision)
    {
        return asShortTimestampWithTimeZone(variant.data(), 0, precision);
    }

    public static Long asShortTimestampWithTimeZone(Slice data, int offset, int precision)
    {
        if (precision < 0 || precision > TimestampWithTimeZoneType.MAX_SHORT_PRECISION) {
            throw new IllegalArgumentException("precision must be between 0 and " + TimestampWithTimeZoneType.MAX_SHORT_PRECISION);
        }

        byte header = data.getByte(offset);
        Header.BasicType basicType = Header.getBasicType(header);
        return switch (basicType) {
            case PRIMITIVE -> {
                PrimitiveType primitiveType = Header.getPrimitiveType(header);
                yield switch (primitiveType) {
                    case NULL -> null;
                    case DATE -> DateToTimestampWithTimeZoneCast.castToShort(UTC_KEY, VariantDecoder.getDate(data, offset));
                    // round is always required as the max precision is 3 (milliseconds), and both micros and nanos have higher precision
                    case TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS -> TimestampToTimestampWithTimeZoneCast.shortToShort(precision, UTC_KEY, VariantDecoder.getTimestampMicros(data, offset));
                    case TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS -> {
                        long nanos = VariantDecoder.getTimestampNanos(data, offset);
                        yield packDateTimeWithZone(rescale(roundDiv(nanos, scaleFactor(precision, 9)), precision, 3), UTC_KEY);
                    }
                    case STRING -> parseShortTimestampWithTimeZone(VariantDecoder.getString(data, offset), precision);
                    case BOOLEAN_TRUE, BOOLEAN_FALSE,
                         INT8, INT16, INT32, INT64, DECIMAL4, DECIMAL8, DECIMAL16, FLOAT, DOUBLE,
                         BINARY, TIME_NTZ_MICROS,
                         UUID -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to TIMESTAMP(%d) WITH TIME ZONE: %s".formatted(precision, primitiveType));
                };
            }
            case SHORT_STRING -> parseShortTimestampWithTimeZone(VariantDecoder.getString(data, offset), precision);
            case OBJECT, ARRAY -> throw new VariantCastException("Unsupported VARIANT type for cast to TIMESTAMP(%d) WITH TIME ZONE: %s".formatted(precision, basicType));
        };
    }

    private static long parseShortTimestampWithTimeZone(Slice value, int precision)
    {
        try {
            return VarcharToTimestampWithTimeZoneCast.toShort(precision, trim(value), timezone -> timezone == null ? UTC : ZoneId.of(timezone));
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, "Value cannot be cast to timestamp: " + value.toStringUtf8(), e);
        }
    }

    public static LongTimestampWithTimeZone asLongTimestampWithTimeZone(Variant variant, int precision)
    {
        return asLongTimestampWithTimeZone(variant.data(), 0, precision);
    }

    public static LongTimestampWithTimeZone asLongTimestampWithTimeZone(Slice data, int offset, int precision)
    {
        if (precision <= TimestampWithTimeZoneType.MAX_SHORT_PRECISION || precision > TimestampWithTimeZoneType.MAX_PRECISION) {
            throw new IllegalArgumentException("precision must be between %d and %d".formatted(TimestampWithTimeZoneType.MAX_SHORT_PRECISION, TimestampWithTimeZoneType.MAX_PRECISION));
        }

        byte header = data.getByte(offset);
        Header.BasicType basicType = Header.getBasicType(header);
        return switch (basicType) {
            case PRIMITIVE -> {
                PrimitiveType primitiveType = Header.getPrimitiveType(header);
                yield switch (primitiveType) {
                    case NULL -> null;
                    case DATE -> DateToTimestampWithTimeZoneCast.castToLong(UTC_KEY, VariantDecoder.getDate(data, offset));
                    case TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS -> TimestampToTimestampWithTimeZoneCast.shortToLong(6, precision, UTC_KEY, VariantDecoder.getTimestampMicros(data, offset));
                    case TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS -> {
                        long nanos = VariantDecoder.getTimestampNanos(data, offset);
                        long millis = floorDiv(nanos, NANOSECONDS_PER_MILLISECOND);
                        int nanosOfMilli = floorMod(nanos, NANOSECONDS_PER_MILLISECOND);
                        if (precision < 9) {
                            nanosOfMilli = (int) round(nanosOfMilli, 9 - precision);
                            if (nanosOfMilli == NANOSECONDS_PER_MILLISECOND) {
                                millis++;
                                nanosOfMilli = 0;
                            }
                        }
                        yield fromEpochMillisAndFraction(millis, nanosOfMilli * PICOSECONDS_PER_NANOSECOND, UTC_KEY);
                    }
                    case STRING -> parseLongTimestampWithTimeZone(VariantDecoder.getString(data, offset), precision);
                    case BOOLEAN_TRUE, BOOLEAN_FALSE,
                         INT8, INT16, INT32, INT64, DECIMAL4, DECIMAL8, DECIMAL16, FLOAT, DOUBLE,
                         BINARY, TIME_NTZ_MICROS,
                         UUID -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to TIMESTAMP(%d) WITH TIME ZONE: %s".formatted(precision, primitiveType));
                };
            }
            case SHORT_STRING -> parseLongTimestampWithTimeZone(VariantDecoder.getString(data, offset), precision);
            case OBJECT, ARRAY -> throw new VariantCastException("Unsupported VARIANT type for cast to TIMESTAMP(%d) WITH TIME ZONE: %s".formatted(precision, basicType));
        };
    }

    private static LongTimestampWithTimeZone parseLongTimestampWithTimeZone(Slice value, int precision)
    {
        try {
            return VarcharToTimestampWithTimeZoneCast.toLong(precision, trim(value), timezone -> timezone == null ? UTC : ZoneId.of(timezone));
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, "Value cannot be cast to timestamp: " + value.toStringUtf8(), e);
        }
    }

    public static Slice asUuid(Variant variant)
    {
        return asUuid(variant.data(), 0);
    }

    public static Slice asUuid(Slice data, int offset)
    {
        byte header = data.getByte(offset);
        Header.BasicType basicType = Header.getBasicType(header);
        return switch (basicType) {
            case PRIMITIVE -> {
                PrimitiveType primitiveType = Header.getPrimitiveType(header);
                yield switch (primitiveType) {
                    case NULL -> null;
                    case UUID -> VariantDecoder.getUuidSlice(data, offset);
                    case STRING -> UuidOperators.castFromVarcharToUuid(VariantDecoder.getString(data, offset));
                    case BOOLEAN_TRUE, BOOLEAN_FALSE,
                         INT8, INT16, INT32, INT64, DECIMAL4, DECIMAL8, DECIMAL16, FLOAT, DOUBLE,
                         BINARY, DATE, TIME_NTZ_MICROS,
                         TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS, TIMESTAMP_UTC_NANOS,
                         TIMESTAMP_NTZ_NANOS -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to UUID: " + primitiveType);
                };
            }
            case SHORT_STRING -> UuidOperators.castFromVarcharToUuid(VariantDecoder.getString(data, offset));
            case OBJECT, ARRAY -> throw new VariantCastException("Unsupported VARIANT type for cast to UUID: " + basicType);
        };
    }

    public static Slice asVarbinary(Variant variant)
    {
        return asVarbinary(variant.data(), 0);
    }

    public static Slice asVarbinary(Slice data, int offset)
    {
        byte header = data.getByte(offset);
        Header.BasicType basicType = Header.getBasicType(header);
        PrimitiveType primitiveType = basicType == PRIMITIVE ? Header.getPrimitiveType(header) : null;
        if (primitiveType == PrimitiveType.NULL) {
            return null;
        }
        if (primitiveType != BINARY) {
            throw new VariantCastException("Unsupported VARIANT type for cast to VARBINARY: " + basicType + "/" + primitiveType);
        }
        return VariantDecoder.getBinary(data, offset);
    }

    // Appends the value at offset; append(Variant) delegates at offset 0.
    public interface BlockBuilderAppender
    {
        default void append(Variant variant, BlockBuilder blockBuilder)
        {
            append(variant.metadata(), variant.data(), 0, blockBuilder);
        }

        void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder);

        static BlockBuilderAppender createBlockBuilderAppender(Type type)
        {
            if (type instanceof BooleanType) {
                return new BooleanBlockBuilderAppender();
            }
            if (type instanceof TinyintType) {
                return new TinyintBlockBuilderAppender();
            }
            if (type instanceof SmallintType) {
                return new SmallintBlockBuilderAppender();
            }
            if (type instanceof IntegerType) {
                return new IntegerBlockBuilderAppender();
            }
            if (type instanceof BigintType) {
                return new BigintBlockBuilderAppender();
            }
            if (type instanceof RealType) {
                return new RealBlockBuilderAppender();
            }
            if (type instanceof DoubleType) {
                return new DoubleBlockBuilderAppender();
            }
            if (type instanceof DecimalType decimalType) {
                if (decimalType.isShort()) {
                    return new ShortDecimalBlockBuilderAppender(decimalType);
                }

                return new LongDecimalBlockBuilderAppender(decimalType);
            }
            if (type instanceof VarcharType varcharType) {
                if (varcharType.isUnbounded()) {
                    return new VarcharBlockBuilderAppender(type);
                }
                return new BoundedVarcharBlockBuilderAppender(varcharType);
            }
            if (type instanceof VarbinaryType) {
                return new VarbinaryBlockBuilderAppender(type);
            }
            if (type instanceof DateType) {
                return new DateBlockBuilderAppender();
            }
            if (type instanceof TimeType timeType) {
                return new TimeBlockBuilderAppender(timeType);
            }
            if (type instanceof TimestampType timestampType) {
                if (timestampType.isShort()) {
                    return new ShortTimestampBlockBuilderAppender(timestampType);
                }
                return new LongTimestampBlockBuilderAppender(timestampType);
            }
            if (type instanceof TimestampWithTimeZoneType timestampWithTimeZoneType) {
                if (timestampWithTimeZoneType.isShort()) {
                    return new ShortTimestampWithTimeZoneBlockBuilderAppender(timestampWithTimeZoneType);
                }
                return new LongTimestampWithTimeZoneBlockBuilderAppender(timestampWithTimeZoneType);
            }
            if (type instanceof UuidType) {
                return new UuidBlockBuilderAppender();
            }
            if (type instanceof VariantType) {
                return new VariantBlockBuilderAppender();
            }
            if (type instanceof JsonType) {
                return new JsonBlockBuilderAppender();
            }
            if (type instanceof ArrayType arrayType) {
                return new ArrayBlockBuilderAppender(createBlockBuilderAppender(arrayType.getElementType()));
            }
            if (type instanceof MapType mapType) {
                checkArgument(
                        mapType.getKeyType() instanceof VarcharType,
                        "Only maps with VARCHAR keys are supported for cast from VARIANT, but got: %s",
                        mapType);
                VarcharType keyType = (VarcharType) mapType.getKeyType();
                MapBlockBuilderAppender mapAppender = new MapBlockBuilderAppender(createBlockBuilderAppender(mapType.getValueType()));
                if (keyType.isUnbounded()) {
                    return mapAppender;
                }
                return new BoundedKeyMapBlockBuilderAppender(mapAppender, keyType);
            }
            if (type instanceof RowType rowType) {
                List<Field> rowFields = rowType.getFields();
                BlockBuilderAppender[] fieldAppenders = new BlockBuilderAppender[rowFields.size()];
                for (int i = 0; i < fieldAppenders.length; i++) {
                    fieldAppenders[i] = createBlockBuilderAppender(rowFields.get(i).getType());
                }
                byte[][] fieldNames = getFieldNames(rowFields);
                return new RowBlockBuilderAppender(fieldAppenders, getFieldNameToIndex(rowFields), fieldNames, buildFieldSlots(fieldNames));
            }

            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("Unsupported type: %s", type));
        }
    }

    public static void appendArrayElements(Metadata metadata, ArrayLayout array, BlockBuilderAppender elementAppender, BlockBuilder elementBuilder)
    {
        int count = array.count();
        Slice data = array.data();
        if (count > 1 && elementAppender instanceof RowBlockBuilderAppender rowAppender) {
            int dictionarySize = metadata.dictionarySize();
            if (dictionarySize > 0 && dictionarySize <= MAX_CACHED_DICTIONARY_SIZE) {
                int[] fieldIdToRowField = new int[dictionarySize];
                RowBlockBuilder rowBlockBuilder = (RowBlockBuilder) elementBuilder;
                for (int i = 0; i < count; i++) {
                    rowAppender.append(metadata, data, array.elementOffset(i), rowBlockBuilder, fieldIdToRowField);
                }
                return;
            }
        }
        for (int i = 0; i < count; i++) {
            elementAppender.append(metadata, data, array.elementOffset(i), elementBuilder);
        }
    }

    private static class BooleanBlockBuilderAppender
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            byte header = data.getByte(offset);
            if (header == BOOLEAN_TRUE_HEADER) {
                BOOLEAN.writeBoolean(blockBuilder, true);
                return;
            }
            if (header == BOOLEAN_FALSE_HEADER) {
                BOOLEAN.writeBoolean(blockBuilder, false);
                return;
            }
            Boolean result = asBoolean(data, offset);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                BOOLEAN.writeBoolean(blockBuilder, result);
            }
        }
    }

    private static class TinyintBlockBuilderAppender
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            byte header = data.getByte(offset);
            if (header == INT8_HEADER) {
                TINYINT.writeLong(blockBuilder, VariantDecoder.getByte(data, offset));
                return;
            }
            Long result = asTinyint(data, offset);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                TINYINT.writeLong(blockBuilder, result);
            }
        }
    }

    private static class SmallintBlockBuilderAppender
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            byte header = data.getByte(offset);
            if (header == INT16_HEADER) {
                SMALLINT.writeLong(blockBuilder, VariantDecoder.getShort(data, offset));
                return;
            }
            if (header == INT8_HEADER) {
                SMALLINT.writeLong(blockBuilder, VariantDecoder.getByte(data, offset));
                return;
            }
            Long result = asSmallint(data, offset);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                SMALLINT.writeLong(blockBuilder, result);
            }
        }
    }

    private static class IntegerBlockBuilderAppender
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            byte header = data.getByte(offset);
            if (header == INT32_HEADER) {
                INTEGER.writeLong(blockBuilder, VariantDecoder.getInt(data, offset));
                return;
            }
            if (header == INT8_HEADER) {
                INTEGER.writeLong(blockBuilder, VariantDecoder.getByte(data, offset));
                return;
            }
            if (header == INT16_HEADER) {
                INTEGER.writeLong(blockBuilder, VariantDecoder.getShort(data, offset));
                return;
            }
            Long result = asInteger(data, offset);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                INTEGER.writeLong(blockBuilder, result);
            }
        }
    }

    private static class BigintBlockBuilderAppender
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            byte header = data.getByte(offset);
            if (header == INT64_HEADER) {
                BIGINT.writeLong(blockBuilder, VariantDecoder.getLong(data, offset));
                return;
            }
            if (header == INT32_HEADER) {
                BIGINT.writeLong(blockBuilder, VariantDecoder.getInt(data, offset));
                return;
            }
            if (header == INT16_HEADER) {
                BIGINT.writeLong(blockBuilder, VariantDecoder.getShort(data, offset));
                return;
            }
            if (header == INT8_HEADER) {
                BIGINT.writeLong(blockBuilder, VariantDecoder.getByte(data, offset));
                return;
            }
            Long result = asBigint(data, offset);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                BIGINT.writeLong(blockBuilder, result);
            }
        }
    }

    private static class RealBlockBuilderAppender
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            byte header = data.getByte(offset);
            if (header == FLOAT_HEADER) {
                REAL.writeLong(blockBuilder, floatToRawIntBits(VariantDecoder.getFloat(data, offset)));
                return;
            }
            Long result = asReal(data, offset);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                REAL.writeLong(blockBuilder, result);
            }
        }
    }

    private static class DoubleBlockBuilderAppender
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            byte header = data.getByte(offset);
            if (header == DOUBLE_HEADER) {
                DOUBLE.writeDouble(blockBuilder, VariantDecoder.getDouble(data, offset));
                return;
            }
            if (header == FLOAT_HEADER) {
                DOUBLE.writeDouble(blockBuilder, VariantDecoder.getFloat(data, offset));
                return;
            }
            Double result = asDouble(data, offset);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                DOUBLE.writeDouble(blockBuilder, result);
            }
        }
    }

    private record ShortDecimalBlockBuilderAppender(DecimalType type)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            Long result = asShortDecimal(data, offset, type.getPrecision(), type.getScale());
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                type.writeLong(blockBuilder, result);
            }
        }
    }

    private record LongDecimalBlockBuilderAppender(DecimalType type)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            Int128 result = asLongDecimal(data, offset, type.getPrecision(), type.getScale());
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                type.writeObject(blockBuilder, result);
            }
        }
    }

    private record VarcharBlockBuilderAppender(Type type)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            byte header = data.getByte(offset);
            if (Header.getBasicType(header) == Header.BasicType.SHORT_STRING || header == STRING_HEADER) {
                type.writeSlice(blockBuilder, data, VariantDecoder.getStringOffset(data, offset), VariantDecoder.getStringLength(data, offset));
                return;
            }
            Slice result = asVarchar(data, offset);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                type.writeSlice(blockBuilder, result);
            }
        }
    }

    /// [VarcharBlockBuilderAppender] for a bounded varchar, rejecting a value longer than the bound.
    private record BoundedVarcharBlockBuilderAppender(VarcharType type)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            byte header = data.getByte(offset);
            if (Header.getBasicType(header) == Header.BasicType.SHORT_STRING || header == STRING_HEADER) {
                int stringOffset = VariantDecoder.getStringOffset(data, offset);
                int stringLength = VariantDecoder.getStringLength(data, offset);
                checkVarcharLength(data, stringOffset, stringLength, type);
                type.writeSlice(blockBuilder, data, stringOffset, stringLength);
                return;
            }
            Slice result = asVarchar(data, offset);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                checkVarcharLength(result, 0, result.length(), type);
                type.writeSlice(blockBuilder, result);
            }
        }
    }

    private static void checkVarcharLength(Slice data, int offset, int length, VarcharType type)
    {
        int boundedLength = type.getBoundedLength();
        // a UTF-8 string has at least one byte per code point
        if (length > boundedLength && countCodePoints(data, offset, length) > boundedLength) {
            throw new VariantCastException(format("Cannot cast '%s' to %s", truncateIfNecessaryForErrorMessage(data.slice(offset, length)), type));
        }
    }

    private record VarbinaryBlockBuilderAppender(Type type)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            Slice result = asVarbinary(data, offset);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                VARBINARY.writeSlice(blockBuilder, result);
            }
        }
    }

    private record DateBlockBuilderAppender()
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            byte header = data.getByte(offset);
            if (header == DATE_HEADER) {
                DATE.writeLong(blockBuilder, VariantDecoder.getDate(data, offset));
                return;
            }
            Long result = asDate(data, offset);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                DATE.writeLong(blockBuilder, result);
            }
        }
    }

    private record TimeBlockBuilderAppender(TimeType type)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            Long result = asTime(data, offset, type.getPrecision());
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                type.writeLong(blockBuilder, result);
            }
        }
    }

    private record ShortTimestampBlockBuilderAppender(TimestampType type)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            Long result = asShortTimestamp(data, offset, type.getPrecision());
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                type.writeLong(blockBuilder, result);
            }
        }
    }

    private record LongTimestampBlockBuilderAppender(TimestampType type)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            LongTimestamp result = asLongTimestamp(data, offset, type.getPrecision());
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                type.writeObject(blockBuilder, result);
            }
        }
    }

    private record ShortTimestampWithTimeZoneBlockBuilderAppender(TimestampWithTimeZoneType type)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            Long result = asShortTimestampWithTimeZone(data, offset, type.getPrecision());
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                type.writeLong(blockBuilder, result);
            }
        }
    }

    private record LongTimestampWithTimeZoneBlockBuilderAppender(TimestampWithTimeZoneType type)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            LongTimestampWithTimeZone result = asLongTimestampWithTimeZone(data, offset, type.getPrecision());
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                type.writeObject(blockBuilder, result);
            }
        }
    }

    private record UuidBlockBuilderAppender()
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            Slice result = asUuid(data, offset);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                UUID.writeSlice(blockBuilder, result);
            }
        }
    }

    private record VariantBlockBuilderAppender()
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            byte header = data.getByte(offset);
            Slice metadataSlice = Header.getBasicType(header).isContainer() ? metadata.toSlice() : EMPTY_METADATA_SLICE;
            Slice valueSlice = offset == 0 ? data : data.slice(offset, VariantDecoder.valueSize(data, offset));
            ((VariantBlockBuilder) blockBuilder).writeEntry(metadataSlice, valueSlice);
        }
    }

    private record JsonBlockBuilderAppender()
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            if (data.getByte(offset) == NULL_HEADER) {
                blockBuilder.appendNull();
                return;
            }
            JSON.writeSlice(blockBuilder, asJson(metadata, data, offset));
        }
    }

    private record ArrayBlockBuilderAppender(BlockBuilderAppender elementAppender)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            byte header = data.getByte(offset);
            if (header == NULL_HEADER) {
                blockBuilder.appendNull();
                return;
            }

            if (Header.getBasicType(header) != Header.BasicType.ARRAY) {
                throw new VariantCastException("Expected a variant array, but got " + Header.getBasicType(header));
            }
            ((ArrayBlockBuilder) blockBuilder).buildEntry(elementBuilder -> appendArrayElements(metadata, VariantDecoder.decodeArray(data, offset), elementAppender, elementBuilder));
        }
    }

    private record MapBlockBuilderAppender(BlockBuilderAppender valueAppender)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            byte header = data.getByte(offset);
            if (header == NULL_HEADER) {
                blockBuilder.appendNull();
                return;
            }

            if (Header.getBasicType(header) != Header.BasicType.OBJECT) {
                throw new VariantCastException(format("Expected a variant object, but got %s", Header.getBasicType(header)));
            }

            ObjectHeader object = VariantDecoder.decodeObjectHeader(data, offset);
            Slice metadataSlice = metadata.toSlice();
            MapBlockBuilder mapBlockBuilder = (MapBlockBuilder) blockBuilder;
            mapBlockBuilder.buildEntry((keyBuilder, valueBuilder) -> {
                VariableWidthBlockBuilder variableWidthKeyBuilder = (VariableWidthBlockBuilder) keyBuilder;
                int count = object.count();
                for (int i = 0; i < count; i++) {
                    int fieldId = object.fieldId(i);
                    // TODO: a malformed field id still fails here with IndexOutOfBoundsException
                    int nameStart = metadata.getFieldNameOffset(fieldId);
                    variableWidthKeyBuilder.writeEntry(metadataSlice, nameStart, metadata.getFieldNameEndOffset(fieldId) - nameStart);
                    valueAppender.append(metadata, data, object.valueOffset(i), valueBuilder);
                }
            });
        }
    }

    /// [MapBlockBuilderAppender] for bounded varchar keys, rejecting a key longer than the bound.
    private record BoundedKeyMapBlockBuilderAppender(MapBlockBuilderAppender mapAppender, VarcharType keyType)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            if (Header.getBasicType(data.getByte(offset)) == Header.BasicType.OBJECT) {
                ObjectHeader object = VariantDecoder.decodeObjectHeader(data, offset);
                Slice metadataSlice = metadata.toSlice();
                int count = object.count();
                for (int i = 0; i < count; i++) {
                    int fieldId = object.fieldId(i);
                    int nameStart = metadata.getFieldNameOffset(fieldId);
                    checkVarcharLength(metadataSlice, nameStart, metadata.getFieldNameEndOffset(fieldId) - nameStart, keyType);
                }
            }
            mapAppender.append(metadata, data, offset, blockBuilder);
        }
    }

    private record RowBlockBuilderAppender(
            BlockBuilderAppender[] fieldAppenders,
            Optional<Map<String, Integer>> fieldNameToIndex,
            byte[][] fieldNames,
            long[] fieldSlots)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            append(metadata, data, offset, (RowBlockBuilder) blockBuilder, null);
        }

        void append(Metadata metadata, Slice data, int offset, RowBlockBuilder rowBlockBuilder, int[] fieldIdToRowField)
        {
            byte header = data.getByte(offset);
            if (header == NULL_HEADER) {
                rowBlockBuilder.appendNull();
                return;
            }

            if (Header.getBasicType(header) != Header.BasicType.OBJECT) {
                throw new VariantCastException("Expected an object, but got " + Header.getBasicType(header));
            }

            rowBlockBuilder.buildEntry(fieldBuilders -> parseVariantToSingleRowBlock(metadata, data, offset, fieldBuilders, this, fieldIdToRowField));
        }
    }

    private static Optional<Map<String, Integer>> getFieldNameToIndex(List<Field> rowFields)
    {
        if (rowFields.getFirst().getName().isEmpty()) {
            return Optional.empty();
        }

        ImmutableMap.Builder<String, Integer> fieldNameToIndex = ImmutableMap.builderWithExpectedSize(rowFields.size());
        for (int i = 0; i < rowFields.size(); i++) {
            fieldNameToIndex.put(rowFields.get(i).getName().orElseThrow(), i);
        }
        return Optional.of(fieldNameToIndex.buildOrThrow());
    }

    private static byte[][] getFieldNames(List<Field> rowFields)
    {
        return rowFields.stream()
                .map(field -> field.getName().map(name -> name.getBytes(UTF_8)).orElse(new byte[0]))
                .toArray(byte[][]::new);
    }

    /// Builds an open-addressing table packing `(hash << 32) | (fieldIndex + 1)` for lowercase ASCII row field names.
    private static long[] buildFieldSlots(byte[][] fieldNames)
    {
        long[] slots = new long[Integer.highestOneBit(Math.max(fieldNames.length, 1) * 4 - 1) << 1];
        int mask = slots.length - 1;
        for (int fieldIndex = 0; fieldIndex < fieldNames.length; fieldIndex++) {
            byte[] name = fieldNames[fieldIndex];
            if (!isLowerCaseAscii(name)) {
                continue;
            }
            int hash = hashAsciiBytes(name);
            int slot = hash & mask;
            while (slots[slot] != 0) {
                slot = (slot + 1) & mask;
            }
            slots[slot] = (((long) hash) << 32) | (fieldIndex + 1L);
        }
        return slots;
    }

    private static boolean isLowerCaseAscii(byte[] name)
    {
        for (byte value : name) {
            if (value < 0 || (value >= 'A' && value <= 'Z')) {
                return false;
            }
        }
        return true;
    }

    private static int hashAsciiBytes(byte[] name)
    {
        int hash = 0;
        for (byte value : name) {
            hash = 31 * hash + value;
        }
        return mixHash(hash);
    }

    private static int mixHash(int hash)
    {
        hash ^= hash >>> 16;
        hash *= 0x85EBCA6B;
        hash ^= hash >>> 13;
        return hash;
    }

    private static void parseVariantToSingleRowBlock(
            Metadata metadata,
            Slice data,
            int offset,
            List<BlockBuilder> fieldBuilders,
            RowBlockBuilderAppender appender,
            int[] fieldIdToRowField)
    {
        if (appender.fieldNameToIndex().isEmpty()) {
            throw new VariantCastException("Cannot cast VARIANT object to anonymous row type. Row fields must have names.");
        }
        BlockBuilderAppender[] fieldAppenders = appender.fieldAppenders();
        // RowBlockBuilder keeps every field builder at the row position count, so a field
        // builder past this position was written by an earlier field of this object
        int rowPosition = fieldBuilders.getFirst().getPositionCount();

        ObjectHeader object = VariantDecoder.decodeObjectHeader(data, offset);
        Slice metadataSlice = metadata.toSlice();
        int count = object.count();
        int writtenFields = 0;
        for (int i = 0; i < count; i++) {
            int fieldId = object.fieldId(i);
            int fieldIndex = resolveFieldIndex(metadata, metadataSlice, fieldId, appender, fieldIdToRowField);
            if (fieldIndex < 0) {
                continue;
            }
            BlockBuilder fieldBuilder = fieldBuilders.get(fieldIndex);
            if (fieldBuilder.getPositionCount() > rowPosition) {
                throw new VariantCastException("Duplicate field: " + metadata.get(fieldId).toStringUtf8().toLowerCase(Locale.ENGLISH));
            }
            fieldAppenders[fieldIndex].append(metadata, data, object.valueOffset(i), fieldBuilder);
            writtenFields++;
        }

        if (writtenFields < fieldAppenders.length) {
            for (int i = 0; i < fieldAppenders.length; i++) {
                BlockBuilder fieldBuilder = fieldBuilders.get(i);
                if (fieldBuilder.getPositionCount() == rowPosition) {
                    fieldBuilder.appendNull();
                }
            }
        }
    }

    private static int resolveFieldIndex(Metadata metadata, Slice metadataSlice, int fieldId, RowBlockBuilderAppender appender, int[] fieldIdToRowField)
    {
        // TODO: a malformed field id still fails here with IndexOutOfBoundsException
        if (fieldIdToRowField != null) {
            int cached = fieldIdToRowField[fieldId];
            if (cached != 0) {
                return cached - 1;
            }
        }
        int nameStart = metadata.getFieldNameOffset(fieldId);
        int fieldIndex = findFieldIndex(metadataSlice, nameStart, metadata.getFieldNameEndOffset(fieldId) - nameStart, appender);
        if (fieldIdToRowField != null) {
            fieldIdToRowField[fieldId] = fieldIndex < 0 ? -1 : fieldIndex + 1;
        }
        return fieldIndex;
    }

    /// Returns the index of the row field matching the lowercase form of a variant field name, or -1.
    private static int findFieldIndex(Slice slice, int offset, int length, RowBlockBuilderAppender appender)
    {
        // Hash the lowercased ASCII bytes while checking that the name is ASCII
        int hash = 0;
        for (int i = 0; i < length; i++) {
            byte value = slice.getByte(offset + i);
            if (value < 0) {
                // Non-ASCII names need full Unicode lowercasing, which can even produce ASCII (the Kelvin sign lowercases to k)
                Integer fieldIndex = appender.fieldNameToIndex().orElseThrow().get(slice.toString(offset, length, UTF_8).toLowerCase(Locale.ENGLISH));
                return fieldIndex == null ? -1 : fieldIndex;
            }
            if (value >= 'A' && value <= 'Z') {
                value = (byte) (value + ('a' - 'A'));
            }
            hash = 31 * hash + value;
        }
        hash = mixHash(hash);

        long[] slots = appender.fieldSlots();
        int mask = slots.length - 1;
        long entry;
        for (int slot = hash & mask; (entry = slots[slot]) != 0; slot = (slot + 1) & mask) {
            if ((int) (entry >>> 32) == hash) {
                int fieldIndex = (int) entry - 1;
                if (equalsLowerCaseAscii(slice, offset, length, appender.fieldNames()[fieldIndex])) {
                    return fieldIndex;
                }
            }
        }
        return -1;
    }

    private static boolean equalsLowerCaseAscii(Slice asciiName, int offset, int length, byte[] rowFieldName)
    {
        if (length != rowFieldName.length) {
            return false;
        }
        for (int i = 0; i < rowFieldName.length; i++) {
            byte value = asciiName.getByte(offset + i);
            if (value >= 'A' && value <= 'Z') {
                value = (byte) (value + ('a' - 'A'));
            }
            if (value != rowFieldName[i]) {
                return false;
            }
        }
        return true;
    }

    public static Slice asJson(Variant variant)
    {
        return asJson(variant.metadata(), variant.data(), 0);
    }

    public static Slice asJson(Metadata metadata, Slice data, int offset)
    {
        try (SliceOutput output = new DynamicSliceOutput(40); JsonGenerator jsonGenerator = createJsonGenerator(JSON_MAPPER, output)) {
            toJsonValue(jsonGenerator, metadata, data, offset);
            jsonGenerator.flush();
            return output.slice();
        }
        catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private static void toJsonValue(JsonGenerator generator, Metadata metadata, Slice data, int offset)
    {
        byte header = data.getByte(offset);
        if (!Header.getBasicType(header).isContainer()) {
            writeScalarJsonValue(generator, data, offset, header);
            return;
        }

        // Render containers iteratively, so rendering depth is bounded only by the nesting limit
        Slice metadataSlice = metadata.toSlice();
        ArrayDeque<OpenJsonContainer> openContainers = new ArrayDeque<>();
        int valueOffset = offset;
        while (true) {
            // The open containers are the containers enclosing this value
            if (openContainers.size() > MAX_NESTING_DEPTH) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "VARIANT nesting depth exceeds " + MAX_NESTING_DEPTH);
            }
            header = data.getByte(valueOffset);
            switch (Header.getBasicType(header)) {
                case ARRAY -> {
                    generator.writeStartArray();
                    openContainers.push(new OpenJsonContainer(VariantDecoder.decodeArray(data, valueOffset), null));
                }
                case OBJECT -> {
                    generator.writeStartObject();
                    openContainers.push(new OpenJsonContainer(null, VariantDecoder.decodeObjectHeader(data, valueOffset)));
                }
                default -> writeScalarJsonValue(generator, data, valueOffset, header);
            }

            // Move to the next value, closing every container that has no values left
            while (true) {
                OpenJsonContainer container = openContainers.peek();
                if (container == null) {
                    return;
                }
                if (container.next < container.count) {
                    int index = container.next++;
                    if (container.object == null) {
                        valueOffset = container.array.elementOffset(index);
                    }
                    else {
                        int fieldId = container.object.fieldId(index);
                        // TODO: a malformed field id or name range is not reported as IllegalArgumentException here
                        int nameStart = metadata.getFieldNameOffset(fieldId);
                        int nameLength = metadata.getFieldNameEndOffset(fieldId) - nameStart;
                        generator.writeName(metadataSlice.toString(nameStart, nameLength, UTF_8));
                        valueOffset = container.object.valueOffset(index);
                    }
                    break;
                }
                if (container.object == null) {
                    generator.writeEndArray();
                }
                else {
                    generator.writeEndObject();
                }
                openContainers.pop();
            }
        }
    }

    private static void writeScalarJsonValue(JsonGenerator generator, Slice data, int offset, byte header)
    {
        switch (Header.getBasicType(header)) {
            case PRIMITIVE -> {
                switch (Header.getPrimitiveType(header)) {
                    case NULL -> generator.writeNull();
                    case BINARY -> {
                        Slice binary = VariantDecoder.getBinary(data, offset);
                        generator.writeBinary(binary.byteArray(), binary.byteArrayOffset(), binary.length());
                    }
                    case STRING -> generator.writeString(VariantDecoder.getStringUtf8(data, offset));
                    case BOOLEAN_TRUE -> generator.writeBoolean(true);
                    case BOOLEAN_FALSE -> generator.writeBoolean(false);
                    case INT8 -> generator.writeNumber(VariantDecoder.getByte(data, offset));
                    case INT16 -> generator.writeNumber(VariantDecoder.getShort(data, offset));
                    case INT32 -> generator.writeNumber(VariantDecoder.getInt(data, offset));
                    case INT64 -> generator.writeNumber(VariantDecoder.getLong(data, offset));
                    case DECIMAL4, DECIMAL8, DECIMAL16 -> generator.writeNumber(VariantDecoder.getDecimal(data, offset));
                    case FLOAT -> generator.writeNumber(VariantDecoder.getFloat(data, offset));
                    case DOUBLE -> generator.writeNumber(VariantDecoder.getDouble(data, offset));
                    case DATE -> generator.writeString(DateOperators.castToVarchar(UNBOUNDED_LENGTH, VariantDecoder.getDate(data, offset)).toStringUtf8());
                    case TIME_NTZ_MICROS -> generator.writeString(TimeOperators.castToVarchar(UNBOUNDED_LENGTH, 6, VariantDecoder.getTimeMicros(data, offset) * PICOSECONDS_PER_MICROSECOND).toStringUtf8());
                    case TIMESTAMP_UTC_MICROS -> {
                        long micros = VariantDecoder.getTimestampMicros(data, offset);
                        long epochMillis = floorDiv(micros, MICROSECONDS_PER_MILLISECOND);
                        int picosOfMilli = floorMod(micros, MICROSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_MICROSECOND;
                        generator.writeString(formatTimestampWithTimeZone(6, epochMillis, picosOfMilli, UTC_KEY.getZoneId()));
                    }
                    case TIMESTAMP_NTZ_MICROS -> generator.writeString(formatTimestamp(6, VariantDecoder.getTimestampMicros(data, offset), 0, UTC));
                    case TIMESTAMP_UTC_NANOS -> {
                        long nanos = VariantDecoder.getTimestampNanos(data, offset);
                        long epochMillis = floorDiv(nanos, NANOSECONDS_PER_MILLISECOND);
                        int picosOfMilli = floorMod(nanos, NANOSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_NANOSECOND;
                        generator.writeString(formatTimestampWithTimeZone(9, epochMillis, picosOfMilli, UTC_KEY.getZoneId()));
                    }
                    case TIMESTAMP_NTZ_NANOS -> {
                        long nanos = VariantDecoder.getTimestampNanos(data, offset);
                        long epochMicros = floorDiv(nanos, NANOSECONDS_PER_MICROSECOND);
                        int picosOfMicros = floorMod(nanos, NANOSECONDS_PER_MICROSECOND) * PICOSECONDS_PER_NANOSECOND;
                        generator.writeString(formatTimestamp(9, epochMicros, picosOfMicros, UTC));
                    }
                    case UUID -> generator.writeString(VariantDecoder.getUuid(data, offset).toString());
                }
            }
            case SHORT_STRING -> generator.writeString(VariantDecoder.getStringUtf8(data, offset));
            case ARRAY, OBJECT -> throw new IllegalStateException("Not a scalar value: " + Header.getBasicType(header));
        }
    }

    // Exactly one of array and object is set
    private static final class OpenJsonContainer
    {
        private final ArrayLayout array;
        private final ObjectHeader object;
        private final int count;
        private int next;

        private OpenJsonContainer(ArrayLayout array, ObjectHeader object)
        {
            this.array = array;
            this.object = object;
            this.count = array != null ? array.count() : object.count();
        }
    }
}
