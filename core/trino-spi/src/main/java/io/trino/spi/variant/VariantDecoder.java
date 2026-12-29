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
package io.trino.spi.variant;

import io.airlift.slice.Slice;
import io.trino.spi.variant.Header.BasicType;
import io.trino.spi.variant.Header.PrimitiveType;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.UUID;

import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_SECOND;
import static io.trino.spi.variant.Header.BasicType.ARRAY;
import static io.trino.spi.variant.Header.BasicType.OBJECT;
import static io.trino.spi.variant.Header.BasicType.PRIMITIVE;
import static io.trino.spi.variant.Header.BasicType.SHORT_STRING;
import static io.trino.spi.variant.Header.PrimitiveType.BINARY;
import static io.trino.spi.variant.Header.PrimitiveType.BOOLEAN_FALSE;
import static io.trino.spi.variant.Header.PrimitiveType.BOOLEAN_TRUE;
import static io.trino.spi.variant.Header.PrimitiveType.DATE;
import static io.trino.spi.variant.Header.PrimitiveType.DECIMAL16;
import static io.trino.spi.variant.Header.PrimitiveType.DECIMAL4;
import static io.trino.spi.variant.Header.PrimitiveType.DECIMAL8;
import static io.trino.spi.variant.Header.PrimitiveType.DOUBLE;
import static io.trino.spi.variant.Header.PrimitiveType.FLOAT;
import static io.trino.spi.variant.Header.PrimitiveType.INT16;
import static io.trino.spi.variant.Header.PrimitiveType.INT32;
import static io.trino.spi.variant.Header.PrimitiveType.INT64;
import static io.trino.spi.variant.Header.PrimitiveType.INT8;
import static io.trino.spi.variant.Header.PrimitiveType.NULL;
import static io.trino.spi.variant.Header.PrimitiveType.STRING;
import static io.trino.spi.variant.Header.PrimitiveType.TIMESTAMP_NTZ_MICROS;
import static io.trino.spi.variant.Header.PrimitiveType.TIMESTAMP_NTZ_NANOS;
import static io.trino.spi.variant.Header.PrimitiveType.TIMESTAMP_UTC_MICROS;
import static io.trino.spi.variant.Header.PrimitiveType.TIMESTAMP_UTC_NANOS;
import static io.trino.spi.variant.Header.PrimitiveType.TIME_NTZ_MICROS;
import static io.trino.spi.variant.Header.arrayFieldOffsetSize;
import static io.trino.spi.variant.Header.arrayIsLarge;
import static io.trino.spi.variant.Header.getBasicType;
import static io.trino.spi.variant.Header.getPrimitiveType;
import static io.trino.spi.variant.Header.objectFieldIdSize;
import static io.trino.spi.variant.Header.objectFieldOffsetSize;
import static io.trino.spi.variant.Header.objectIsLarge;
import static io.trino.spi.variant.Header.shortStringLength;
import static io.trino.spi.variant.VariantEncoder.ENCODED_BOOLEAN_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_BYTE_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DATE_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DECIMAL16_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DECIMAL4_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DECIMAL8_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DOUBLE_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_FLOAT_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_INT_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_LONG_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_NULL_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_SHORT_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_TIMESTAMP_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_TIME_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_UUID_SIZE;
import static io.trino.spi.variant.VariantUtils.checkArgument;
import static io.trino.spi.variant.VariantUtils.checkEncodedRange;
import static io.trino.spi.variant.VariantUtils.checkState;
import static io.trino.spi.variant.VariantUtils.findFieldIndex;
import static io.trino.spi.variant.VariantUtils.readOffset;
import static java.lang.Math.floorDiv;
import static java.lang.Math.floorMod;
import static java.lang.Math.multiplyExact;
import static java.lang.Math.toIntExact;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.checkIndex;

public final class VariantDecoder
{
    private VariantDecoder() {}

    public static int valueSize(Slice data, int offset)
    {
        return valueSize(data, offset, data.length() - offset);
    }

    /// Returns the encoded byte length of the variant value at {@code offset}, validating that the
    /// value's header and payload fit within {@code length} bytes.
    ///
    /// @throws IllegalArgumentException if the encoded value is malformed or extends past {@code offset + length}
    public static int valueSize(Slice data, int offset, int length)
    {
        checkFromIndexSize(offset, length, data.length());
        checkEncodedRange(0, 1, length);
        int endOffset = offset + length;
        byte header = data.getByte(offset);
        int size = switch (Header.getBasicType(header)) {
            case PRIMITIVE -> switch (getPrimitiveType(header)) {
                case NULL -> ENCODED_NULL_SIZE;
                case BOOLEAN_TRUE, BOOLEAN_FALSE -> ENCODED_BOOLEAN_SIZE;
                case INT8, INT16, INT32, INT64, FLOAT, DOUBLE, DECIMAL4, DECIMAL8, DECIMAL16 -> numericEncodedSize(getPrimitiveType(header));
                case DATE -> ENCODED_DATE_SIZE;
                case TIMESTAMP_UTC_MICROS, TIMESTAMP_NTZ_MICROS, TIMESTAMP_UTC_NANOS, TIMESTAMP_NTZ_NANOS -> ENCODED_TIMESTAMP_SIZE;
                case BINARY, STRING -> 5 + readLengthPrefixedPayloadLength(data, offset, endOffset);
                case TIME_NTZ_MICROS -> ENCODED_TIME_SIZE;
                case UUID -> ENCODED_UUID_SIZE;
            };
            case SHORT_STRING -> 1 + shortStringLength(header);
            case ARRAY -> arraySize(data, offset, endOffset, header);
            case OBJECT -> objectSize(data, offset, endOffset, header);
        };
        checkEncodedRange(0, size, length);
        return size;
    }

    static int numericEncodedSize(PrimitiveType primitiveType)
    {
        return switch (primitiveType) {
            case INT8 -> ENCODED_BYTE_SIZE;
            case INT16 -> ENCODED_SHORT_SIZE;
            case INT32 -> ENCODED_INT_SIZE;
            case INT64 -> ENCODED_LONG_SIZE;
            case FLOAT -> ENCODED_FLOAT_SIZE;
            case DOUBLE -> ENCODED_DOUBLE_SIZE;
            case DECIMAL4 -> ENCODED_DECIMAL4_SIZE;
            case DECIMAL8 -> ENCODED_DECIMAL8_SIZE;
            case DECIMAL16 -> ENCODED_DECIMAL16_SIZE;
            default -> throw new VerifyException("Unexpected numeric type: " + primitiveType);
        };
    }

    static int readLengthPrefixedPayloadLength(Slice data, int offset, int endOffset)
    {
        checkEncodedRange(offset, 5, endOffset);
        int payloadLength = data.getInt(offset + 1);
        checkEncodedRange(offset + 5, payloadLength, endOffset);
        return payloadLength;
    }

    static int stringDataOffset(int offset, byte header)
    {
        return getBasicType(header) == SHORT_STRING ? offset + 1 : offset + 5;
    }

    static int readStringLength(Slice data, int offset, int endOffset, byte header)
    {
        if (getBasicType(header) == SHORT_STRING) {
            int length = shortStringLength(header);
            checkEncodedRange(offset + 1, length, endOffset);
            return length;
        }
        return readLengthPrefixedPayloadLength(data, offset, endOffset);
    }

    static int checkContainerCount(Slice data, int offset, int endOffset, boolean large, String kind)
    {
        int headerPrefix = 1 + (large ? 4 : 1);
        checkEncodedRange(offset, headerPrefix, endOffset);
        int count = large ? data.getInt(offset + 1) : (data.getByte(offset + 1) & 0xFF);
        if (count < 0) {
            throw new IllegalArgumentException("Corrupt " + kind + " count: " + count);
        }
        return count;
    }

    static int checkArrayValuesStart(Slice data, int offset, int endOffset, int headerPrefix, int count, int offsetSize)
    {
        int valuesStart = checkArrayHeader(offset, endOffset, headerPrefix, count, offsetSize);
        checkContainerTotalValuesSize(data, offset + headerPrefix, valuesStart, endOffset, count, offsetSize);
        return valuesStart;
    }

    static int checkObjectValuesStart(Slice data, int offset, int endOffset, int headerPrefix, int count, int idSize, int offsetSize)
    {
        int valuesStart = checkObjectHeader(offset, endOffset, headerPrefix, count, idSize, offsetSize);
        checkContainerTotalValuesSize(data, offset + headerPrefix + count * idSize, valuesStart, endOffset, count, offsetSize);
        return valuesStart;
    }

    private static int checkArrayHeader(int offset, int endOffset, int headerPrefix, int count, int offsetSize)
    {
        long valuesStartLong = (long) offset + headerPrefix + (count + 1L) * offsetSize;
        if (valuesStartLong > endOffset) {
            throw new IllegalArgumentException("Array header end %d exceeds value end %d".formatted(valuesStartLong, endOffset));
        }
        return (int) valuesStartLong;
    }

    private static int checkObjectHeader(int offset, int endOffset, int headerPrefix, int count, int idSize, int offsetSize)
    {
        long offsetsStartLong = (long) offset + headerPrefix + (long) count * idSize;
        long valuesStartLong = offsetsStartLong + (count + 1L) * offsetSize;
        if (valuesStartLong > endOffset) {
            throw new IllegalArgumentException("Object header end %d exceeds value end %d".formatted(valuesStartLong, endOffset));
        }
        return (int) valuesStartLong;
    }

    private static int checkContainerTotalValuesSize(Slice data, int offsetsStart, int valuesStart, int endOffset, int count, int offsetSize)
    {
        int totalValuesSize = readOffset(data, offsetsStart + count * offsetSize, offsetSize);
        checkEncodedRange(valuesStart, totalValuesSize, endOffset);
        return totalValuesSize;
    }

    static int checkElementOffset(int valuesStart, int relativeOffset, int endOffset, String kind)
    {
        if (relativeOffset < 0) {
            throw new IllegalArgumentException("Corrupt " + kind + " offset: " + relativeOffset);
        }
        long elementStart = (long) valuesStart + relativeOffset;
        if (elementStart >= endOffset) {
            throw new IllegalArgumentException("Corrupt %s offset %d is not before value end %d".formatted(kind, elementStart, endOffset));
        }
        return (int) elementStart;
    }

    private static int arraySize(Slice data, int offset, int endOffset, byte header)
    {
        boolean large = arrayIsLarge(header);
        int offsetSize = arrayFieldOffsetSize(header);
        int headerPrefix = 1 + (large ? 4 : 1);
        int count = checkContainerCount(data, offset, endOffset, large, "array");
        int valuesStart = checkArrayHeader(offset, endOffset, headerPrefix, count, offsetSize);
        int totalValuesSize = checkContainerTotalValuesSize(data, offset + headerPrefix, valuesStart, endOffset, count, offsetSize);
        return (valuesStart - offset) + totalValuesSize;
    }

    private static int objectSize(Slice data, int offset, int endOffset, byte header)
    {
        boolean large = objectIsLarge(header);
        int offsetSize = objectFieldOffsetSize(header);
        int idSize = objectFieldIdSize(header);
        int headerPrefix = 1 + (large ? 4 : 1);
        int count = checkContainerCount(data, offset, endOffset, large, "object field");
        int valuesStart = checkObjectHeader(offset, endOffset, headerPrefix, count, idSize, offsetSize);
        int totalValuesSize = checkContainerTotalValuesSize(data, offset + headerPrefix + count * idSize, valuesStart, endOffset, count, offsetSize);
        return (valuesStart - offset) + totalValuesSize;
    }

    public static boolean isNull(Slice data, int offset)
    {
        return primitiveTypeOrNull(data.getByte(offset)) == NULL;
    }

    public static boolean getBoolean(Slice data, int offset)
    {
        byte header = data.getByte(offset);
        PrimitiveType primitiveType = primitiveTypeOrNull(header);
        if (primitiveType == BOOLEAN_TRUE) {
            return true;
        }
        if (primitiveType == BOOLEAN_FALSE) {
            return false;
        }
        throw new IllegalStateException("Expected primitive BOOLEAN but got " + typeName(header));
    }

    public static byte getByte(Slice data, int offset)
    {
        verifyPrimitiveType(data, offset, INT8);
        return data.getByte(offset + 1);
    }

    public static short getShort(Slice data, int offset)
    {
        verifyPrimitiveType(data, offset, INT16);
        return data.getShort(offset + 1);
    }

    public static int getInt(Slice data, int offset)
    {
        verifyPrimitiveType(data, offset, INT32);
        return data.getInt(offset + 1);
    }

    public static long getLong(Slice data, int offset)
    {
        verifyPrimitiveType(data, offset, INT64);
        return data.getLong(offset + 1);
    }

    public static BigDecimal getDecimal(Slice data, int offset)
    {
        byte header = data.getByte(offset);
        PrimitiveType primitiveType = primitiveTypeOrNull(header);
        checkState(primitiveType == DECIMAL4 || primitiveType == DECIMAL8 || primitiveType == DECIMAL16,
                () -> "Expected DECIMAL primitive but got %s".formatted(typeName(header)));

        int scale = data.getByte(offset + 1);
        checkArgument(scale >= 0 && scale <= 38, () -> "Corrupt DECIMAL scale: %s".formatted(scale));

        return switch (primitiveType) {
            case DECIMAL4 -> BigDecimal.valueOf(data.getInt(offset + 2), scale);
            case DECIMAL8 -> BigDecimal.valueOf(data.getLong(offset + 2), scale);
            case DECIMAL16 -> {
                // 16-byte little-endian two's complement -> BigInteger (big-endian)
                byte[] bigEndian = new byte[16];
                for (int i = 0; i < 16; i++) {
                    bigEndian[15 - i] = data.getByte(offset + 2 + i);
                }
                BigInteger unscaled = new BigInteger(bigEndian);
                yield new BigDecimal(unscaled, scale);
            }
            default -> throw new VerifyException("Expected DECIMAL primitive but got " + typeName(header));
        };
    }

    public static float getFloat(Slice data, int offset)
    {
        verifyPrimitiveType(data, offset, FLOAT);
        return data.getFloat(offset + 1);
    }

    public static double getDouble(Slice data, int offset)
    {
        verifyPrimitiveType(data, offset, DOUBLE);
        return data.getDouble(offset + 1);
    }

    public static int getDate(Slice data, int offset)
    {
        verifyPrimitiveType(data, offset, DATE);
        return data.getInt(offset + 1);
    }

    public static LocalDate getLocalDate(Slice data, int offset)
    {
        return LocalDate.ofEpochDay(getDate(data, offset));
    }

    public static long getTimeMicros(Slice data, int offset)
    {
        verifyPrimitiveType(data, offset, TIME_NTZ_MICROS);
        return data.getLong(offset + 1);
    }

    public static LocalTime getLocalTime(Slice data, int offset)
    {
        long microsOfDay = getTimeMicros(data, offset);
        long nanoOfDay = multiplyExact(microsOfDay, NANOSECONDS_PER_MICROSECOND);
        return LocalTime.ofNanoOfDay(nanoOfDay);
    }

    public static long getTimestampMicros(Slice data, int offset)
    {
        byte header = data.getByte(offset);
        PrimitiveType primitiveType = primitiveTypeOrNull(header);
        checkState(primitiveType == TIMESTAMP_UTC_MICROS || primitiveType == TIMESTAMP_NTZ_MICROS,
                () -> "Expected primitive TIMESTAMP in microseconds but got %s".formatted(typeName(header)));
        return data.getLong(offset + 1);
    }

    public static long getTimestampNanos(Slice data, int offset)
    {
        byte header = data.getByte(offset);
        PrimitiveType primitiveType = primitiveTypeOrNull(header);
        checkState(primitiveType == TIMESTAMP_UTC_NANOS || primitiveType == TIMESTAMP_NTZ_NANOS,
                () -> "Expected primitive TIMESTAMP in nanoseconds but got %s".formatted(typeName(header)));
        return data.getLong(offset + 1);
    }

    public static Instant getInstant(Slice data, int offset)
    {
        byte header = data.getByte(offset);
        PrimitiveType primitiveType = primitiveTypeOrNull(header);
        long seconds;
        int nanoOfSecond;
        if (primitiveType == TIMESTAMP_UTC_MICROS) {
            long micros = data.getLong(offset + 1);
            seconds = floorDiv(micros, MICROSECONDS_PER_SECOND);
            nanoOfSecond = floorMod(micros, MICROSECONDS_PER_SECOND) * NANOSECONDS_PER_MICROSECOND;
        }
        else if (primitiveType == TIMESTAMP_UTC_NANOS) {
            long nanos = data.getLong(offset + 1);
            seconds = floorDiv(nanos, NANOSECONDS_PER_SECOND);
            nanoOfSecond = toIntExact(floorMod(nanos, NANOSECONDS_PER_SECOND));
        }
        else {
            throw new IllegalStateException("Expected UTC TIMESTAMP but got " + typeName(header));
        }
        return Instant.ofEpochSecond(seconds, nanoOfSecond);
    }

    public static LocalDateTime getLocalDateTime(Slice data, int offset)
    {
        byte header = data.getByte(offset);
        PrimitiveType primitiveType = primitiveTypeOrNull(header);
        long seconds;
        int nanoOfSecond;
        if (primitiveType == TIMESTAMP_NTZ_MICROS) {
            long micros = data.getLong(offset + 1);
            seconds = floorDiv(micros, MICROSECONDS_PER_SECOND);
            nanoOfSecond = floorMod(micros, MICROSECONDS_PER_SECOND) * NANOSECONDS_PER_MICROSECOND;
        }
        else if (primitiveType == TIMESTAMP_NTZ_NANOS) {
            long nanos = data.getLong(offset + 1);
            seconds = floorDiv(nanos, NANOSECONDS_PER_SECOND);
            nanoOfSecond = toIntExact(floorMod(nanos, NANOSECONDS_PER_SECOND));
        }
        else {
            throw new IllegalStateException("Expected NTZ TIMESTAMP but got " + typeName(header));
        }
        return LocalDateTime.ofEpochSecond(seconds, nanoOfSecond, ZoneOffset.UTC);
    }

    public static Slice getBinary(Slice data, int offset)
    {
        verifyPrimitiveType(data, offset, BINARY);
        int length = data.getInt(offset + 1);
        return data.slice(offset + 5, length);
    }

    /// Returns the starting byte offset in {@code data} of the UTF-8 string bytes for the string value at {@code offset}.
    ///
    /// @throws IllegalStateException if the value at {@code offset} is not a string
    /// @throws IllegalArgumentException if the encoded string header does not fit in {@code data}
    public static int getStringOffset(Slice data, int offset)
    {
        byte header = data.getByte(offset);
        if (getBasicType(header) == SHORT_STRING) {
            return offset + 1;
        }

        verifyPrimitiveType(header, STRING);
        checkEncodedRange(offset, 5, data.length());
        return offset + 5;
    }

    /// Returns the UTF-8 byte length of the string value at {@code offset}, validating that the string bytes fit in {@code data}.
    ///
    /// @throws IllegalStateException if the value at {@code offset} is not a string
    /// @throws IllegalArgumentException if the encoded string bytes do not fit in {@code data}
    public static int getStringLength(Slice data, int offset)
    {
        byte header = data.getByte(offset);
        if (getBasicType(header) == SHORT_STRING) {
            int length = shortStringLength(header);
            checkEncodedRange(offset + 1, length, data.length());
            return length;
        }

        verifyPrimitiveType(header, STRING);
        checkEncodedRange(offset, 5, data.length());
        int length = data.getInt(offset + 1);
        checkEncodedRange(offset + 5, length, data.length());
        return length;
    }

    public static Slice getString(Slice data, int offset)
    {
        return data.slice(getStringOffset(data, offset), getStringLength(data, offset));
    }

    public static String getStringUtf8(Slice data, int offset)
    {
        return data.toString(getStringOffset(data, offset), getStringLength(data, offset), UTF_8);
    }

    /// Returns true if the value at {@code offset} is a string equal to {@code expected}.
    public static boolean stringEquals(Slice data, int offset, Slice expected)
    {
        byte header = data.getByte(offset);
        BasicType basicType = getBasicType(header);
        if (basicType == SHORT_STRING) {
            int length = shortStringLength(header);
            return data.equals(offset + 1, length, expected, 0, expected.length());
        }
        if (basicType == PRIMITIVE && getPrimitiveType(header) == STRING) {
            int length = data.getInt(offset + 1);
            return data.equals(offset + 5, length, expected, 0, expected.length());
        }
        return false;
    }

    public static Slice getUuidSlice(Slice data, int offset)
    {
        verifyPrimitiveType(data, offset, PrimitiveType.UUID);
        return data.slice(offset + 1, 16);
    }

    public static UUID getUuid(Slice data, int offset)
    {
        verifyPrimitiveType(data, offset, PrimitiveType.UUID);
        // UUID is 16-byte big-endian
        long mostSigBits = Long.reverseBytes(data.getLong(offset + 1));
        long leastSigBits = Long.reverseBytes(data.getLong(offset + 9));
        return new UUID(mostSigBits, leastSigBits);
    }

    public static int getArrayLength(Slice data, int offset)
    {
        byte header = data.getByte(offset);
        checkState(getBasicType(header) == ARRAY, () -> "Expected ARRAY but got " + getBasicType(header));
        return checkContainerCount(data, offset, data.length(), arrayIsLarge(header), "array");
    }

    /// Returns the absolute starting byte offset in {@code data} of the array element at {@code index}.
    ///
    /// @throws IndexOutOfBoundsException if {@code index} is out of range
    /// @throws IllegalArgumentException if the encoded array is malformed or truncated
    public static int getArrayElementOffset(Slice data, int offset, int index)
    {
        return decodeArray(data, offset).elementOffset(index);
    }

    static Slice getArrayElementSlice(Slice data, int offset, int index)
    {
        ArrayLayout layout = decodeArray(data, offset);
        checkIndex(index, layout.count());
        int start = layout.elementStart(index);
        int end = layout.elementEnd(index);
        if (end <= start) {
            throw new IllegalArgumentException("Corrupt array element end offset %d is not after element offset %d".formatted(end, start));
        }
        return data.slice(start, end - start);
    }

    public static int getObjectFieldCount(Slice data, int offset)
    {
        byte header = data.getByte(offset);
        checkState(getBasicType(header) == OBJECT, () -> "Expected OBJECT but got " + getBasicType(header));
        return checkContainerCount(data, offset, data.length(), objectIsLarge(header), "object field");
    }

    /// Returns the starting byte offset in {@code data} of the object field with {@code fieldId}, or -1 if absent.
    ///
    /// @throws IllegalArgumentException if {@code fieldId} is out of range for {@code metadata},
    ///         or if the encoded object is malformed or truncated
    public static int getObjectFieldOffset(Metadata metadata, Slice data, int offset, int fieldId)
    {
        byte header = data.getByte(offset);
        checkState(getBasicType(header) == OBJECT, () -> "Expected OBJECT but got " + getBasicType(header));
        checkArgument(fieldId >= 0 && fieldId < metadata.dictionarySize(), () -> "Invalid fieldId %d, valid range is [0, %d)".formatted(fieldId, metadata.dictionarySize()));
        return getObjectFieldOffset(metadata, data, offset, header, fieldId, null);
    }

    /// Returns the starting byte offset in {@code data} of the object field named {@code fieldName}, or -1 if absent.
    ///
    /// @throws IllegalArgumentException if the encoded object is malformed or truncated
    public static int getObjectFieldOffset(Metadata metadata, Slice data, int offset, Slice fieldName)
    {
        byte header = data.getByte(offset);
        checkState(getBasicType(header) == OBJECT, () -> "Expected OBJECT but got " + getBasicType(header));
        return getObjectFieldOffset(metadata, data, offset, header, -1, fieldName);
    }

    private static int getObjectFieldOffset(Metadata metadata, Slice data, int offset, byte header, int fieldId, Slice fieldName)
    {
        ObjectHeader object = decodeObjectHeader(data, offset, header);
        if (object.count() == 0) {
            return -1;
        }
        int fieldIndex = fieldId >= 0
                ? findFieldIndex(fieldId, metadata, data, object.count(), object.idsStart(), object.idSize())
                : findFieldIndex(fieldName, metadata, data, object.count(), object.idsStart(), object.idSize());
        if (fieldIndex < 0) {
            return -1;
        }
        return object.valueOffset(fieldIndex);
    }

    private static PrimitiveType primitiveTypeOrNull(byte header)
    {
        return getBasicType(header) == PRIMITIVE ? getPrimitiveType(header) : null;
    }

    private static Object typeName(byte header)
    {
        BasicType basicType = getBasicType(header);
        return basicType == PRIMITIVE ? getPrimitiveType(header) : basicType;
    }

    private static void verifyPrimitiveType(byte header, PrimitiveType expected)
    {
        checkState(primitiveTypeOrNull(header) == expected, () -> "Expected primitive %s but got %s".formatted(expected, typeName(header)));
    }

    private static void verifyPrimitiveType(Slice data, int offset, PrimitiveType expected)
    {
        verifyPrimitiveType(data.getByte(offset), expected);
    }

    /// Decodes the header of the object at {@code offset}, validating that it fits within {@code data}.
    ///
    /// @throws IllegalArgumentException if the encoded object header is malformed or truncated
    public static ObjectHeader decodeObjectHeader(Slice data, int offset)
    {
        byte header = data.getByte(offset);
        checkState(getBasicType(header) == OBJECT, () -> "Expected OBJECT but got " + getBasicType(header));
        return decodeObjectHeader(data, offset, header);
    }

    private static ObjectHeader decodeObjectHeader(Slice data, int offset, byte header)
    {
        boolean large = objectIsLarge(header);
        int idSize = objectFieldIdSize(header);
        int offsetSize = objectFieldOffsetSize(header);
        int endOffset = data.length();
        int headerPrefix = 1 + (large ? 4 : 1);
        int count = checkContainerCount(data, offset, endOffset, large, "object field");
        int valuesStart = checkObjectValuesStart(data, offset, endOffset, headerPrefix, count, idSize, offsetSize);
        int idsStart = offset + headerPrefix;
        int offsetsStart = idsStart + count * idSize;
        return new ObjectHeader(data, count, idSize, offsetSize, idsStart, offsetsStart, valuesStart);
    }

    /// Decodes the layout of the array at {@code offset}, validating that its header fits within {@code data}.
    ///
    /// @throws IllegalArgumentException if the encoded array header is malformed or truncated
    public static ArrayLayout decodeArray(Slice data, int offset)
    {
        byte header = data.getByte(offset);
        checkState(getBasicType(header) == ARRAY, () -> "Expected ARRAY but got " + getBasicType(header));
        return ArrayLayout.decode(data, offset, header);
    }

    public record ObjectHeader(
            Slice data,
            int count,
            int idSize,
            int offsetSize,
            int idsStart,
            int offsetsStart,
            int valuesStart)
    {
        public int fieldId(int position)
        {
            checkIndex(position, count);
            return readOffset(data, idsStart + position * idSize, idSize);
        }

        /// Returns the absolute starting byte offset in {@code data} of the field value at {@code position}.
        ///
        /// @throws IndexOutOfBoundsException if {@code position} is out of range
        /// @throws IllegalArgumentException if the encoded field offset is malformed
        public int valueOffset(int position)
        {
            checkIndex(position, count);
            int relativeOffset = readOffset(data, offsetsStart + position * offsetSize, offsetSize);
            return checkElementOffset(valuesStart, relativeOffset, valuesStart + totalValuesSize(), "object field");
        }

        private int totalValuesSize()
        {
            return readOffset(data, offsetsStart + count * offsetSize, offsetSize);
        }
    }

    /// Decodes the layout of the value at {@code offset}; containers are validated against {@code data}.
    ///
    /// @throws IllegalArgumentException if the encoded array or object header is malformed or truncated
    public static VariantLayout decode(Slice data, int offset)
    {
        byte header = data.getByte(offset);
        return switch (Header.getBasicType(header)) {
            case PRIMITIVE, SHORT_STRING -> PrimitiveLayout.PRIMITIVE;
            case ARRAY -> ArrayLayout.decode(data, offset, header);
            case OBJECT -> ObjectLayout.decode(data, offset, header);
        };
    }

    public sealed interface VariantLayout
            permits ArrayLayout,
                    ObjectLayout,
                    PrimitiveLayout {}

    public enum PrimitiveLayout
            implements VariantLayout
    {
        PRIMITIVE
    }

    public record ArrayLayout(
            Slice data,
            int offset,
            int count,
            int offsetSize,
            int offsetsStart,
            int valuesStart)
            implements VariantLayout
    {
        static ArrayLayout decode(Slice data, int offset, byte header)
        {
            boolean large = arrayIsLarge(header);
            int offsetSize = arrayFieldOffsetSize(header);

            int endOffset = data.length();
            int headerPrefix = 1 + (large ? 4 : 1);
            int count = checkContainerCount(data, offset, endOffset, large, "array");
            int valuesStart = checkArrayValuesStart(data, offset, endOffset, headerPrefix, count, offsetSize);
            int offsetsStart = offset + headerPrefix;

            return new ArrayLayout(data, offset, count, offsetSize, offsetsStart, valuesStart);
        }

        int headerSize()
        {
            return valuesStart - offset;
        }

        public int elementOffset(int index)
        {
            checkIndex(index, count);
            return elementStart(index);
        }

        public int elementEndOffset(int index)
        {
            checkIndex(index, count);
            return elementEnd(index);
        }

        int elementStart(int index)
        {
            int relativeOffset = readOffset(data, offsetsStart + index * offsetSize, offsetSize);
            return checkElementOffset(valuesStart, relativeOffset, valuesStart + totalValuesSize(), "array element");
        }

        int elementEnd(int index)
        {
            int relativeOffset = readOffset(data, offsetsStart + (index + 1) * offsetSize, offsetSize);
            checkArgument(relativeOffset >= 0, () -> "Corrupt array element end offset: " + relativeOffset);
            long end = (long) valuesStart + relativeOffset;
            int valuesEnd = valuesStart + totalValuesSize();
            if (end > valuesEnd) {
                throw new IllegalArgumentException("Corrupt array element end offset %d exceeds value end %d".formatted(end, valuesEnd));
            }
            return (int) end;
        }

        private int totalValuesSize()
        {
            return readOffset(data, offsetsStart + count * offsetSize, offsetSize);
        }
    }

    public record ObjectLayout(
            Slice data,
            int count,
            int idSize,
            int offsetSize,
            int idsStart,
            int offsetsStart,
            int valuesStart,
            int[] valueOffsets,
            int[] valueLengths)
            implements VariantLayout
    {
        static ObjectLayout decode(Slice data, int offset, byte header)
        {
            ObjectHeader object = decodeObjectHeader(data, offset, header);
            int count = object.count();
            int idSize = object.idSize();
            int offsetSize = object.offsetSize();
            int idsStart = object.idsStart();
            int offsetsStart = object.offsetsStart();
            int valuesStart = object.valuesStart();
            if (count == 0) {
                return new ObjectLayout(data, count, idSize, offsetSize, idsStart, offsetsStart, valuesStart, new int[0], new int[0]);
            }

            int totalValuesSize = object.totalValuesSize();
            int[] valueOffsets = new int[count];
            int[] valueLengths = new int[count];
            for (int index = 0; index < count; index++) {
                valueOffsets[index] = readOffset(data, offsetsStart + index * offsetSize, offsetSize);
                checkElementOffset(valuesStart, valueOffsets[index], valuesStart + totalValuesSize, "object field");
            }

            // Object encodings store field IDs in name order and store value start offsets,
            // but they do not store value lengths or guarantee that the physical value order
            // matches the field-ID order. To derive lengths for object traversal, readers must
            // find the next larger offset for each field. That makes object decoding
            // unavoidably more expensive than simple adjacent subtraction.
            long[] sortedOffsetIndexPairs = new long[count];
            for (int index = 0; index < count; index++) {
                sortedOffsetIndexPairs[index] = (((long) valueOffsets[index]) << Integer.SIZE) | index;
            }
            Arrays.sort(sortedOffsetIndexPairs);

            for (int index = count - 1, nextOffset = totalValuesSize; index >= 0; index--) {
                long pair = sortedOffsetIndexPairs[index];
                int start = (int) (pair >>> Integer.SIZE);
                int originalIndex = (int) pair;
                if (start == nextOffset) {
                    throw new IllegalArgumentException("Corrupt object field offset %d is shared by more than one field".formatted(start));
                }
                valueLengths[originalIndex] = nextOffset - start;
                nextOffset = start;
            }

            return new ObjectLayout(data, count, idSize, offsetSize, idsStart, offsetsStart, valuesStart, valueOffsets, valueLengths);
        }

        int fieldId(int index)
        {
            return readOffset(data, idsStart + index * idSize, idSize);
        }

        int valueStart(int index)
        {
            return valuesStart + valueOffsets[index];
        }

        int valueEnd(int index)
        {
            return valuesStart + valueOffsets[index] + valueLengths[index];
        }
    }
}
