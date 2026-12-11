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
import io.trino.operator.scalar.timestamp.VarcharToTimestampCast;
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
import io.trino.type.DoubleOperators;
import io.trino.type.IntegerOperators;
import io.trino.type.JsonType;
import io.trino.type.SmallintOperators;
import io.trino.type.TinyintOperators;
import io.trino.type.UnknownType;
import io.trino.type.UuidOperators;
import io.trino.type.VarcharOperators;
import tools.jackson.core.JsonGenerator;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.ZoneId;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static com.google.common.base.Preconditions.checkArgument;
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
import static io.trino.spi.variant.VariantEncoder.ENCODED_TIMESTAMP_SIZE;
import static io.trino.type.BooleanOperators.castToVarchar;
import static io.trino.type.DateTimes.formatTimestamp;
import static io.trino.type.DateTimes.formatTimestampWithTimeZone;
import static io.trino.type.DateTimes.rescale;
import static io.trino.type.DateTimes.scaleFactor;
import static io.trino.type.JsonType.JSON;
import static io.trino.util.JsonUtil.createJsonGenerator;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.Math.floorDiv;
import static java.lang.Math.floorMod;
import static java.lang.String.format;
import static java.math.RoundingMode.HALF_UP;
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
    private static final byte STRING_HEADER = primitiveHeader(PrimitiveType.STRING);

    private static final int MAX_CACHED_DICTIONARY_SIZE = 4096;

    private static final JsonMapper JSON_MAPPER = new JsonMapper(jsonFactoryBuilder()
            .disable(CANONICALIZE_PROPERTY_NAMES)
            // Deliberately overrides jsonFactoryBuilder(), which disables this feature:
            // prevents characters outside BMP (e.g., emoji) from being escaped as surrogate pairs
            .enable(COMBINE_UNICODE_SURROGATES_IN_UTF8)
            .disable(ESCAPE_NON_ASCII)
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

    // utility classes and functions for cast from VARIANT
    public static Slice asVarchar(Variant variant)
    {
        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case STRING -> variant.getString();
                case BOOLEAN_TRUE -> castToVarchar(UNBOUNDED_LENGTH, true);
                case BOOLEAN_FALSE -> castToVarchar(UNBOUNDED_LENGTH, false);
                case INT8 -> utf8Slice(String.valueOf(variant.getByte()));
                case INT16 -> utf8Slice(String.valueOf(variant.getShort()));
                case INT32 -> utf8Slice(String.valueOf(variant.getInt()));
                case INT64 -> utf8Slice(String.valueOf(variant.getLong()));
                case DECIMAL4, DECIMAL8, DECIMAL16 -> utf8Slice(variant.getDecimal().toString());
                case FLOAT -> DoubleOperators.castToVarchar(UNBOUNDED_LENGTH, variant.getFloat());
                case DOUBLE -> DoubleOperators.castToVarchar(UNBOUNDED_LENGTH, variant.getDouble());
                case DATE -> DateOperators.castToVarchar(UNBOUNDED_LENGTH, variant.getDate());
                case TIME_NTZ_MICROS -> TimeOperators.castToVarchar(UNBOUNDED_LENGTH, 6, variant.getTimeMicros() * PICOSECONDS_PER_MICROSECOND);
                case TIMESTAMP_UTC_MICROS -> {
                    long micros = variant.getTimestampMicros();
                    long epochMillis = floorDiv(micros, MICROSECONDS_PER_MILLISECOND);
                    int picosOfMilli = floorMod(micros, MICROSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_MICROSECOND;
                    yield utf8Slice(formatTimestampWithTimeZone(6, epochMillis, picosOfMilli, UTC_KEY.getZoneId()));
                }
                case TIMESTAMP_NTZ_MICROS -> utf8Slice(formatTimestamp(6, variant.getTimestampMicros(), 0, UTC));
                case TIMESTAMP_UTC_NANOS -> {
                    long nanos = variant.getTimestampNanos();
                    long epochMillis = floorDiv(nanos, NANOSECONDS_PER_MILLISECOND);
                    int picosOfMilli = floorMod(nanos, NANOSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_NANOSECOND;
                    yield utf8Slice(formatTimestampWithTimeZone(9, epochMillis, picosOfMilli, UTC_KEY.getZoneId()));
                }
                case TIMESTAMP_NTZ_NANOS -> {
                    long nanos = variant.getTimestampNanos();
                    long epochMicros = floorDiv(nanos, NANOSECONDS_PER_MICROSECOND);
                    int picosOfMicros = floorMod(nanos, NANOSECONDS_PER_MICROSECOND) * PICOSECONDS_PER_NANOSECOND;
                    yield utf8Slice(formatTimestamp(9, epochMicros, picosOfMicros, UTC));
                }
                case UUID -> utf8Slice(variant.getUuid().toString());
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to VARCHAR: " + variant.primitiveType());
            };
            case SHORT_STRING -> variant.getString();
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to VARCHAR: " + variant.basicType());
        };
    }

    public static Boolean asBoolean(Variant variant)
    {
        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case BOOLEAN_TRUE -> true;
                case BOOLEAN_FALSE -> false;
                case STRING -> VarcharOperators.castToBoolean(variant.getString());
                case INT8 -> TinyintOperators.castToBoolean(variant.getByte());
                case INT16 -> SmallintOperators.castToBoolean(variant.getShort());
                case INT32 -> IntegerOperators.castToBoolean(variant.getInt());
                case INT64 -> BigintOperators.castToBoolean(variant.getLong());
                case DECIMAL4, DECIMAL8, DECIMAL16 -> variant.getDecimal().compareTo(BigDecimal.ZERO) != 0;
                case FLOAT -> DoubleOperators.castToBoolean(variant.getFloat());
                case DOUBLE -> DoubleOperators.castToBoolean(variant.getDouble());
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to BOOLEAN: " + variant.primitiveType());
            };
            case SHORT_STRING -> VarcharOperators.castToBoolean(variant.getString());
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to BOOLEAN: " + variant.basicType());
        };
    }

    public static Long asTinyint(Variant variant)
    {
        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case BOOLEAN_TRUE -> BooleanOperators.castToTinyint(true);
                case BOOLEAN_FALSE -> BooleanOperators.castToTinyint(false);
                case STRING -> VarcharOperators.castToTinyint(variant.getString());
                case INT8 -> (long) variant.getByte();
                case INT16 -> SmallintOperators.castToTinyint(variant.getShort());
                case INT32 -> IntegerOperators.castToTinyint(variant.getInt());
                case INT64 -> BigintOperators.castToTinyint(variant.getLong());
                case DECIMAL4, DECIMAL8, DECIMAL16 -> {
                    BigDecimal decimalValue = variant.getDecimal();
                    try {
                        yield (long) decimalValue.byteValueExact();
                    }
                    catch (ArithmeticException e) {
                        throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Out of range for tinyint: " + decimalValue, e);
                    }
                }
                case FLOAT -> DoubleOperators.castToTinyint(variant.getFloat());
                case DOUBLE -> DoubleOperators.castToTinyint(variant.getDouble());
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to TINYINT: " + variant.primitiveType());
            };
            case SHORT_STRING -> VarcharOperators.castToTinyint(variant.getString());
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to TINYINT: " + variant.basicType());
        };
    }

    public static Long asSmallint(Variant variant)
    {
        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case BOOLEAN_TRUE -> BooleanOperators.castToSmallint(true);
                case BOOLEAN_FALSE -> BooleanOperators.castToSmallint(false);
                case STRING -> VarcharOperators.castToSmallint(variant.getString());
                case INT8 -> (long) variant.getByte();
                case INT16 -> (long) variant.getShort();
                case INT32 -> IntegerOperators.castToSmallint(variant.getInt());
                case INT64 -> BigintOperators.castToSmallint(variant.getLong());
                case DECIMAL4, DECIMAL8, DECIMAL16 -> {
                    BigDecimal decimalValue = variant.getDecimal();
                    try {
                        yield (long) decimalValue.shortValueExact();
                    }
                    catch (ArithmeticException e) {
                        throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Out of range for smallint: " + decimalValue, e);
                    }
                }
                case FLOAT -> DoubleOperators.castToSmallint(variant.getFloat());
                case DOUBLE -> DoubleOperators.castToSmallint(variant.getDouble());
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to SMALLINT: " + variant.primitiveType());
            };
            case SHORT_STRING -> VarcharOperators.castToSmallint(variant.getString());
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to SMALLINT: " + variant.basicType());
        };
    }

    public static Long asInteger(Variant variant)
    {
        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case BOOLEAN_TRUE -> BooleanOperators.castToInteger(true);
                case BOOLEAN_FALSE -> BooleanOperators.castToInteger(false);
                case STRING -> VarcharOperators.castToInteger(variant.getString());
                case INT8 -> (long) variant.getByte();
                case INT16 -> (long) variant.getShort();
                case INT32 -> (long) variant.getInt();
                case INT64 -> BigintOperators.castToInteger(variant.getLong());
                case DECIMAL4, DECIMAL8, DECIMAL16 -> {
                    BigDecimal decimalValue = variant.getDecimal();
                    try {
                        yield (long) decimalValue.intValueExact();
                    }
                    catch (ArithmeticException e) {
                        throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Out of range for integer: " + decimalValue, e);
                    }
                }
                case FLOAT -> DoubleOperators.castToInteger(variant.getFloat());
                case DOUBLE -> DoubleOperators.castToInteger(variant.getDouble());
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to INTEGER: " + variant.primitiveType());
            };
            case SHORT_STRING -> VarcharOperators.castToInteger(variant.getString());
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to INTEGER: " + variant.basicType());
        };
    }

    public static Long asBigint(Variant variant)
    {
        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case BOOLEAN_TRUE -> BooleanOperators.castToBigint(true);
                case BOOLEAN_FALSE -> BooleanOperators.castToBigint(false);
                case STRING -> VarcharOperators.castToBigint(variant.getString());
                case INT8 -> (long) variant.getByte();
                case INT16 -> (long) variant.getShort();
                case INT32 -> (long) variant.getInt();
                case INT64 -> variant.getLong();
                case DECIMAL4, DECIMAL8, DECIMAL16 -> {
                    BigDecimal decimalValue = variant.getDecimal();
                    try {
                        yield decimalValue.longValueExact();
                    }
                    catch (ArithmeticException e) {
                        throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Out of range for bigint: " + decimalValue, e);
                    }
                }
                case FLOAT -> DoubleOperators.castToBigint(variant.getFloat());
                case DOUBLE -> DoubleOperators.castToBigint(variant.getDouble());
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to BIGINT: " + variant.primitiveType());
            };
            case SHORT_STRING -> VarcharOperators.castToBigint(variant.getString());
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to BIGINT: " + variant.basicType());
        };
    }

    public static Long asReal(Variant variant)
    {
        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case BOOLEAN_TRUE -> BooleanOperators.castToReal(true);
                case BOOLEAN_FALSE -> BooleanOperators.castToReal(false);
                case STRING -> VarcharOperators.castToReal(variant.getString());
                case INT8 -> TinyintOperators.castToReal(variant.getByte());
                case INT16 -> SmallintOperators.castToReal(variant.getShort());
                case INT32 -> IntegerOperators.castToReal(variant.getInt());
                case INT64 -> BigintOperators.castToReal(variant.getLong());
                case DECIMAL4, DECIMAL8, DECIMAL16 -> (long) floatToRawIntBits(variant.getDecimal().floatValue());
                case FLOAT -> (long) floatToRawIntBits(variant.getFloat());
                case DOUBLE -> DoubleOperators.castToReal(variant.getDouble());
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to REAL: " + variant.primitiveType());
            };
            case SHORT_STRING -> VarcharOperators.castToReal(variant.getString());
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to REAL: " + variant.basicType());
        };
    }

    public static Double asDouble(Variant variant)
    {
        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case BOOLEAN_TRUE -> BooleanOperators.castToDouble(true);
                case BOOLEAN_FALSE -> BooleanOperators.castToDouble(false);
                case STRING -> VarcharOperators.castToDouble(variant.getString());
                case INT8 -> TinyintOperators.castToDouble(variant.getByte());
                case INT16 -> SmallintOperators.castToDouble(variant.getShort());
                case INT32 -> IntegerOperators.castToDouble(variant.getInt());
                case INT64 -> BigintOperators.castToDouble(variant.getLong());
                case DECIMAL4, DECIMAL8, DECIMAL16 -> variant.getDecimal().doubleValue();
                case FLOAT -> (double) variant.getFloat();
                case DOUBLE -> variant.getDouble();
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to DOUBLE: " + variant.primitiveType());
            };
            case SHORT_STRING -> VarcharOperators.castToDouble(variant.getString());
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to DOUBLE: " + variant.basicType());
        };
    }

    public static Long asShortDecimal(Variant variant, int precision, int scale)
    {
        BigDecimal bigDecimal = asJavaDecimal(variant, precision, scale);
        if (bigDecimal == null) {
            return null;
        }
        return bigDecimal.unscaledValue().longValue();
    }

    public static Int128 asLongDecimal(Variant variant, int precision, int scale)
    {
        BigDecimal bigDecimal = asJavaDecimal(variant, precision, scale);
        if (bigDecimal == null) {
            return null;
        }
        return Int128.valueOf(bigDecimal.unscaledValue());
    }

    private static BigDecimal asJavaDecimal(Variant variant, int precision, int scale)
    {
        BigDecimal bigDecimal;
        try {
            bigDecimal = switch (variant.basicType()) {
                case PRIMITIVE -> switch (variant.primitiveType()) {
                    case NULL -> null;
                    case BOOLEAN_TRUE -> BigDecimal.ONE;
                    case BOOLEAN_FALSE -> BigDecimal.ZERO;
                    case STRING -> new BigDecimal(variant.getString().toStringUtf8());
                    case INT8 -> BigDecimal.valueOf(variant.getByte());
                    case INT16 -> BigDecimal.valueOf(variant.getShort());
                    case INT32 -> BigDecimal.valueOf(variant.getInt());
                    case INT64 -> BigDecimal.valueOf(variant.getLong());
                    case DECIMAL4, DECIMAL8, DECIMAL16 -> variant.getDecimal();
                    case FLOAT -> BigDecimal.valueOf(variant.getFloat());
                    case DOUBLE -> BigDecimal.valueOf(variant.getDouble());
                    default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to DECIMAL(%s,%s): %s".formatted(precision, scale, variant.primitiveType()));
                };
                case SHORT_STRING -> new BigDecimal(variant.getString().toStringUtf8());
                default -> throw new VariantCastException("Unsupported VARIANT type for cast to DECIMAL(%s,%s): %s".formatted(precision, scale, variant.basicType()));
            };
        }
        catch (NumberFormatException e) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, "Cannot cast input variant to DECIMAL(" + precision + "," + scale + ")", e);
        }
        if (bigDecimal == null) {
            return null;
        }
        bigDecimal = bigDecimal.setScale(scale, HALF_UP);
        if (bigDecimal.precision() > precision) {
            throw new TrinoException(INVALID_CAST_ARGUMENT, "Cannot cast input variant to DECIMAL(" + precision + "," + scale + ")");
        }
        return bigDecimal;
    }

    public static Long asDate(Variant variant)
    {
        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case DATE -> (long) variant.getDate();
                case TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS -> {
                    long micros = variant.getTimestampMicros();
                    long epochSeconds = floorDiv(micros, MICROSECONDS_PER_SECOND);
                    int nanoAdjustment = floorMod(micros, MICROSECONDS_PER_SECOND) * NANOSECONDS_PER_MICROSECOND;
                    yield Instant.ofEpochSecond(epochSeconds, nanoAdjustment)
                            .atZone(UTC)
                            .toLocalDate()
                            .toEpochDay();
                }
                case TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS -> {
                    long nanos = variant.getTimestampNanos();
                    long epochSeconds = floorDiv(nanos, NANOSECONDS_PER_SECOND);
                    long nanoAdjustment = floorMod(nanos, NANOSECONDS_PER_SECOND);
                    yield Instant.ofEpochSecond(epochSeconds, nanoAdjustment)
                            .atZone(UTC)
                            .toLocalDate()
                            .toEpochDay();
                }
                case STRING -> DateOperators.castFromVarchar(variant.getString());
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to DATE: " + variant.primitiveType());
            };
            case SHORT_STRING -> DateOperators.castFromVarchar(variant.getString());
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to DATE: " + variant.basicType());
        };
    }

    public static Long asTime(Variant variant, int precision)
    {
        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case TIME_NTZ_MICROS -> {
                    long timePicos = variant.getTimeMicros() * PICOSECONDS_PER_MICROSECOND;
                    // round can round up to a value equal to 24h, so we need to compute module 24h
                    yield round(timePicos, MAX_PRECISION - precision) % PICOSECONDS_PER_DAY;
                }
                case TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS -> {
                    long micros = floorMod(variant.getTimestampMicros(), MICROSECONDS_PER_DAY);
                    long timePicos = micros * PICOSECONDS_PER_MICROSECOND;
                    // round can round up to a value equal to 24h, so we need to compute module 24h
                    yield round(timePicos, MAX_PRECISION - precision) % PICOSECONDS_PER_DAY;
                }
                case TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS -> {
                    long nanos = floorMod(variant.getTimestampNanos(), NANOSECONDS_PER_DAY);
                    long timePicos = nanos * PICOSECONDS_PER_NANOSECOND;
                    // round can round up to a value equal to 24h, so we need to compute module 24h
                    yield round(timePicos, MAX_PRECISION - precision) % PICOSECONDS_PER_DAY;
                }
                case STRING -> TimeOperators.castFromVarchar(precision, variant.getString());
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to TIME: " + variant.primitiveType());
            };
            case SHORT_STRING -> TimeOperators.castFromVarchar(precision, variant.getString());
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to TIME: " + variant.basicType());
        };
    }

    public static Long asShortTimestamp(Variant variant, int precision)
    {
        if (precision < 0 || precision > TimestampType.MAX_SHORT_PRECISION) {
            throw new IllegalArgumentException("precision must be between 0 and " + TimestampType.MAX_SHORT_PRECISION);
        }

        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case DATE -> TimeUnit.DAYS.toMicros(variant.getDate());
                case TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS -> {
                    long micros = variant.getTimestampMicros();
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
                    long nanos = variant.getTimestampNanos();
                    // round is always required since the max precision is 6 (microseconds)
                    yield rescale(roundDiv(nanos, scaleFactor(precision, 9)), precision, 6);
                }
                case STRING -> VarcharToTimestampCast.castToShortTimestamp(precision, variant.getString().toStringUtf8());
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to TIMESTAMP(%d): %s".formatted(precision, variant.primitiveType()));
            };
            case SHORT_STRING -> VarcharToTimestampCast.castToShortTimestamp(precision, variant.getString().toStringUtf8());
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to TIMESTAMP(%d): %s".formatted(precision, variant.basicType()));
        };
    }

    public static LongTimestamp asLongTimestamp(Variant variant, int precision)
    {
        if (precision <= TimestampType.MAX_SHORT_PRECISION || precision > TimestampType.MAX_PRECISION) {
            throw new IllegalArgumentException("precision must be between %d and %d".formatted(TimestampType.MAX_SHORT_PRECISION, TimestampType.MAX_PRECISION));
        }

        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case DATE -> new LongTimestamp(TimeUnit.DAYS.toMicros(variant.getDate()), 0);
                case TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS -> new LongTimestamp(variant.getTimestampMicros(), 0);
                case TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS -> {
                    long nanos = variant.getTimestampNanos();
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
                case STRING -> VarcharToTimestampCast.castToLongTimestamp(precision, variant.getString().toStringUtf8());
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to TIMESTAMP(%d): %s".formatted(precision, variant.primitiveType()));
            };
            case SHORT_STRING -> VarcharToTimestampCast.castToLongTimestamp(precision, variant.getString().toStringUtf8());
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to TIMESTAMP(%d): %s".formatted(precision, variant.basicType()));
        };
    }

    public static Long asShortTimestampWithTimeZone(Variant variant, int precision)
    {
        if (precision < 0 || precision > TimestampWithTimeZoneType.MAX_SHORT_PRECISION) {
            throw new IllegalArgumentException("precision must be between 0 and " + TimestampWithTimeZoneType.MAX_SHORT_PRECISION);
        }

        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case DATE -> packDateTimeWithZone(TimeUnit.DAYS.toMillis(variant.getDate()), UTC_KEY);
                // round is always required as the max precision is 3 (milliseconds), and both micros and nanos have higher precision
                case TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS -> packDateTimeWithZone(rescale(roundDiv(variant.getTimestampMicros(), scaleFactor(precision, 6)), precision, 3), UTC_KEY);
                case TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS -> packDateTimeWithZone(rescale(roundDiv(variant.getTimestampNanos(), scaleFactor(precision, 9)), precision, 3), UTC_KEY);
                case STRING -> asShortTimestampWithTimeZone(variant.getString(), precision);
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to TIMESTAMP(%d) WITH TIME ZONE: %s".formatted(precision, variant.primitiveType()));
            };
            case SHORT_STRING -> asShortTimestampWithTimeZone(variant.getString(), precision);
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to TIMESTAMP(%d) WITH TIME ZONE: %s".formatted(precision, variant.basicType()));
        };
    }

    private static long asShortTimestampWithTimeZone(Slice varchar, int precision)
    {
        return VarcharToTimestampWithTimeZoneCast.toShort(precision, varchar.toStringUtf8(), timezone -> timezone == null ? UTC : ZoneId.of(timezone));
    }

    public static LongTimestampWithTimeZone asLongTimestampWithTimeZone(Variant variant, int precision)
    {
        if (precision <= TimestampWithTimeZoneType.MAX_SHORT_PRECISION || precision > TimestampWithTimeZoneType.MAX_PRECISION) {
            throw new IllegalArgumentException("precision must be between %d and %d".formatted(TimestampWithTimeZoneType.MAX_SHORT_PRECISION, TimestampWithTimeZoneType.MAX_PRECISION));
        }

        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case DATE -> fromEpochMillisAndFraction(TimeUnit.DAYS.toMillis(variant.getDate()), 0, UTC_KEY);
                case TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS -> {
                    long micros = variant.getTimestampMicros();
                    long millis = floorDiv(micros, MICROSECONDS_PER_MILLISECOND);
                    int microsOfMilli = floorMod(micros, MICROSECONDS_PER_MILLISECOND);
                    if (precision < 6) {
                        microsOfMilli = (int) round(microsOfMilli, 6 - precision);
                        if (microsOfMilli == MICROSECONDS_PER_MILLISECOND) {
                            millis++;
                            microsOfMilli = 0;
                        }
                    }
                    yield fromEpochMillisAndFraction(millis, microsOfMilli * PICOSECONDS_PER_MICROSECOND, UTC_KEY);
                }
                case TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS -> {
                    long nanos = variant.getTimestampNanos();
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
                case STRING -> asLongTimestampWithTimeZone(variant.getString(), precision);
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to TIMESTAMP(%d) WITH TIME ZONE: %s".formatted(precision, variant.primitiveType()));
            };
            case SHORT_STRING -> asLongTimestampWithTimeZone(variant.getString(), precision);
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to TIMESTAMP(%d) WITH TIME ZONE: %s".formatted(precision, variant.basicType()));
        };
    }

    private static LongTimestampWithTimeZone asLongTimestampWithTimeZone(Slice varchar, int precision)
    {
        return VarcharToTimestampWithTimeZoneCast.toLong(precision, varchar.toStringUtf8(), timezone -> timezone == null ? UTC : ZoneId.of(timezone));
    }

    public static Slice asUuid(Variant variant)
    {
        return switch (variant.basicType()) {
            case PRIMITIVE -> switch (variant.primitiveType()) {
                case NULL -> null;
                case UUID -> variant.getUuidSlice();
                case STRING -> UuidOperators.castFromVarcharToUuid(variant.getString());
                default -> throw new VariantCastException("Unsupported VARIANT primitive type for cast to UUID: " + variant.primitiveType());
            };
            case SHORT_STRING -> UuidOperators.castFromVarcharToUuid(variant.getString());
            default -> throw new VariantCastException("Unsupported VARIANT type for cast to UUID: " + variant.basicType());
        };
    }

    public static Slice asVarbinary(Variant variant)
    {
        if (variant.isNull()) {
            return null;
        }
        if (variant.basicType() != PRIMITIVE || variant.primitiveType() != BINARY) {
            throw new VariantCastException("Unsupported VARIANT type for cast to VARBINARY: " + variant.basicType() + "/" + variant.primitiveType());
        }
        return variant.getBinary();
    }

    // given a VARIANT parser, write to the BlockBuilder
    public interface BlockBuilderAppender
    {
        void append(Variant variant, BlockBuilder blockBuilder);

        default void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            if (data.getByte(offset) == NULL_HEADER) {
                blockBuilder.appendNull();
                return;
            }
            append(variantAt(metadata, data, offset), blockBuilder);
        }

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
            if (type instanceof VarcharType) {
                return new VarcharBlockBuilderAppender(type);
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
                return new MapBlockBuilderAppender(createBlockBuilderAppender(mapType.getValueType()));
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

    private static Variant variantAt(Metadata metadata, Slice data, int offset)
    {
        if (offset == 0) {
            return Variant.from(metadata, data);
        }
        return Variant.from(metadata, data.slice(offset, VariantDecoder.valueSize(data, offset)));
    }

    private static class BooleanBlockBuilderAppender
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Boolean result = asBoolean(variant);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                BOOLEAN.writeBoolean(blockBuilder, result);
            }
        }

        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            byte header = data.getByte(offset);
            if (header == BOOLEAN_TRUE_HEADER) {
                BOOLEAN.writeBoolean(blockBuilder, true);
            }
            else if (header == BOOLEAN_FALSE_HEADER) {
                BOOLEAN.writeBoolean(blockBuilder, false);
            }
            else {
                BlockBuilderAppender.super.append(metadata, data, offset, blockBuilder);
            }
        }
    }

    private static class TinyintBlockBuilderAppender
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Long result = asTinyint(variant);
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
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Long result = asSmallint(variant);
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
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Long result = asInteger(variant);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                INTEGER.writeLong(blockBuilder, result);
            }
        }

        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            byte header = data.getByte(offset);
            if (header == INT32_HEADER) {
                INTEGER.writeLong(blockBuilder, data.getInt(offset + 1));
            }
            else if (header == INT8_HEADER) {
                INTEGER.writeLong(blockBuilder, data.getByte(offset + 1));
            }
            else if (header == INT16_HEADER) {
                INTEGER.writeLong(blockBuilder, data.getShort(offset + 1));
            }
            else {
                BlockBuilderAppender.super.append(metadata, data, offset, blockBuilder);
            }
        }
    }

    private static class BigintBlockBuilderAppender
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Long result = asBigint(variant);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                BIGINT.writeLong(blockBuilder, result);
            }
        }

        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            byte header = data.getByte(offset);
            if (header == INT64_HEADER) {
                BIGINT.writeLong(blockBuilder, data.getLong(offset + 1));
            }
            else if (header == INT32_HEADER) {
                BIGINT.writeLong(blockBuilder, data.getInt(offset + 1));
            }
            else if (header == INT16_HEADER) {
                BIGINT.writeLong(blockBuilder, data.getShort(offset + 1));
            }
            else if (header == INT8_HEADER) {
                BIGINT.writeLong(blockBuilder, data.getByte(offset + 1));
            }
            else {
                BlockBuilderAppender.super.append(metadata, data, offset, blockBuilder);
            }
        }
    }

    private static class RealBlockBuilderAppender
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Long result = asReal(variant);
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
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Double result = asDouble(variant);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                DOUBLE.writeDouble(blockBuilder, result);
            }
        }

        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            byte header = data.getByte(offset);
            if (header == DOUBLE_HEADER) {
                DOUBLE.writeDouble(blockBuilder, data.getDouble(offset + 1));
            }
            else if (header == FLOAT_HEADER) {
                DOUBLE.writeDouble(blockBuilder, data.getFloat(offset + 1));
            }
            else {
                BlockBuilderAppender.super.append(metadata, data, offset, blockBuilder);
            }
        }
    }

    private record ShortDecimalBlockBuilderAppender(DecimalType type)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Long result = asShortDecimal(variant, type.getPrecision(), type.getScale());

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
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Int128 result = asLongDecimal(variant, type.getPrecision(), type.getScale());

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
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Slice result = asVarchar(variant);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                type.writeSlice(blockBuilder, result);
            }
        }

        @Override
        public void append(Metadata metadata, Slice data, int offset, BlockBuilder blockBuilder)
        {
            byte header = data.getByte(offset);
            if (Header.getBasicType(header) == Header.BasicType.SHORT_STRING) {
                type.writeSlice(blockBuilder, data, offset + 1, Header.shortStringLength(header));
            }
            else if (header == STRING_HEADER) {
                type.writeSlice(blockBuilder, data, offset + 5, data.getInt(offset + 1));
            }
            else {
                BlockBuilderAppender.super.append(metadata, data, offset, blockBuilder);
            }
        }
    }

    private record VarbinaryBlockBuilderAppender(Type type)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Slice result = asVarbinary(variant);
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
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Long result = asDate(variant);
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
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Long result = asTime(variant, type.getPrecision());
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
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Long result = asShortTimestamp(variant, type.getPrecision());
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
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            LongTimestamp result = asLongTimestamp(variant, type.getPrecision());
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
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Long result = asShortTimestampWithTimeZone(variant, type.getPrecision());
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
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            LongTimestampWithTimeZone result = asLongTimestampWithTimeZone(variant, type.getPrecision());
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
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Slice result = asUuid(variant);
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
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            ((VariantBlockBuilder) blockBuilder).writeEntry(variant);
        }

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
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            Slice result = asJson(variant);
            if (result == null) {
                blockBuilder.appendNull();
            }
            else {
                JSON.writeSlice(blockBuilder, result);
            }
        }
    }

    private record ArrayBlockBuilderAppender(BlockBuilderAppender elementAppender)
            implements BlockBuilderAppender
    {
        @Override
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            append(variant.metadata(), variant.data(), 0, blockBuilder);
        }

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
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            append(variant.metadata(), variant.data(), 0, blockBuilder);
        }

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
                    int nameStart = metadata.getFieldNameOffset(fieldId);
                    variableWidthKeyBuilder.writeEntry(metadataSlice, nameStart, metadata.getFieldNameEndOffset(fieldId) - nameStart);
                    valueAppender.append(metadata, data, object.valueOffset(i), valueBuilder);
                }
            });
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
        public void append(Variant variant, BlockBuilder blockBuilder)
        {
            append(variant.metadata(), variant.data(), 0, (RowBlockBuilder) blockBuilder, null);
        }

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
        try (SliceOutput output = new DynamicSliceOutput(40); JsonGenerator jsonGenerator = createJsonGenerator(JSON_MAPPER, output)) {
            toJsonValue(jsonGenerator, variant);
            jsonGenerator.flush();
            return output.slice();
        }
        catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private static void toJsonValue(JsonGenerator generator, Variant variant)
            throws IOException
    {
        switch (variant.basicType()) {
            case PRIMITIVE -> {
                switch (variant.primitiveType()) {
                    case NULL -> generator.writeNull();
                    case BINARY -> {
                        Slice binary = variant.getBinary();
                        generator.writeBinary(binary.byteArray(), binary.byteArrayOffset(), binary.length());
                    }
                    case STRING -> generator.writeString(variant.getString().toStringUtf8());
                    case BOOLEAN_TRUE -> generator.writeBoolean(true);
                    case BOOLEAN_FALSE -> generator.writeBoolean(false);
                    case INT8 -> generator.writeNumber(variant.getByte());
                    case INT16 -> generator.writeNumber(variant.getShort());
                    case INT32 -> generator.writeNumber(variant.getInt());
                    case INT64 -> generator.writeNumber(variant.getLong());
                    case DECIMAL4, DECIMAL8, DECIMAL16 -> generator.writeNumber(variant.getDecimal());
                    case FLOAT -> generator.writeNumber(variant.getFloat());
                    case DOUBLE -> generator.writeNumber(variant.getDouble());
                    case DATE -> generator.writeString(DateOperators.castToVarchar(UNBOUNDED_LENGTH, variant.getDate()).toStringUtf8());
                    case TIME_NTZ_MICROS -> generator.writeString(TimeOperators.castToVarchar(UNBOUNDED_LENGTH, 6, variant.getTimeMicros() * PICOSECONDS_PER_MICROSECOND).toStringUtf8());
                    case TIMESTAMP_UTC_MICROS -> {
                        long micros = variant.getTimestampMicros();
                        long epochMillis = floorDiv(micros, MICROSECONDS_PER_MILLISECOND);
                        int picosOfMilli = floorMod(micros, MICROSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_MICROSECOND;
                        generator.writeString(formatTimestampWithTimeZone(6, epochMillis, picosOfMilli, UTC_KEY.getZoneId()));
                    }
                    case TIMESTAMP_NTZ_MICROS -> generator.writeString(formatTimestamp(6, variant.getTimestampMicros(), 0, UTC));
                    case TIMESTAMP_UTC_NANOS -> {
                        long nanos = variant.getTimestampNanos();
                        long epochMillis = floorDiv(nanos, NANOSECONDS_PER_MILLISECOND);

                        int picosOfMilli = floorMod(nanos, NANOSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_NANOSECOND;
                        generator.writeString(formatTimestampWithTimeZone(9, epochMillis, picosOfMilli, UTC_KEY.getZoneId()));
                    }
                    case TIMESTAMP_NTZ_NANOS -> {
                        long nanos = variant.getTimestampNanos();
                        long epochMicros = floorDiv(nanos, NANOSECONDS_PER_MICROSECOND);

                        int picosOfMicros = floorMod(nanos, NANOSECONDS_PER_MICROSECOND) * PICOSECONDS_PER_NANOSECOND;
                        generator.writeString(formatTimestamp(9, epochMicros, picosOfMicros, UTC));
                    }
                    case UUID -> generator.writeString(variant.getUuid().toString());
                }
            }
            case SHORT_STRING -> generator.writeString(variant.getString().toStringUtf8());
            case ARRAY -> {
                generator.writeStartArray();
                variant.arrayElements().forEach(element -> {
                    try {
                        toJsonValue(generator, element);
                    }
                    catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                });
                generator.writeEndArray();
            }
            case OBJECT -> {
                Metadata metadata = variant.metadata();
                generator.writeStartObject();
                variant.objectFields().forEach(fieldIdValue -> {
                    try {
                        String fieldName = metadata.get(fieldIdValue.fieldId()).toStringUtf8();
                        generator.writeName(fieldName);
                        toJsonValue(generator, fieldIdValue.value());
                    }
                    catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                });
                generator.writeEndObject();
            }
        }
    }
}
