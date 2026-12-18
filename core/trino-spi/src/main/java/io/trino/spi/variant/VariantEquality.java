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
import io.trino.spi.type.Int128;
import io.trino.spi.type.Int128Math;
import io.trino.spi.variant.Header.PrimitiveType;

import java.lang.runtime.ExactConversionsSupport;

import static io.trino.spi.type.Decimals.longTenToNth;
import static io.trino.spi.variant.Header.PrimitiveType.INT16;
import static io.trino.spi.variant.Header.PrimitiveType.INT32;
import static io.trino.spi.variant.Header.PrimitiveType.INT64;
import static io.trino.spi.variant.Header.PrimitiveType.INT8;
import static io.trino.spi.variant.Header.arrayFieldOffsetSize;
import static io.trino.spi.variant.Header.arrayIsLarge;
import static io.trino.spi.variant.Header.getBasicType;
import static io.trino.spi.variant.Header.getPrimitiveType;
import static io.trino.spi.variant.Header.objectFieldIdSize;
import static io.trino.spi.variant.Header.objectFieldOffsetSize;
import static io.trino.spi.variant.Header.objectIsLarge;
import static io.trino.spi.variant.Header.shortStringLength;
import static io.trino.spi.variant.VariantEncoder.ENCODED_BYTE_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DATE_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DECIMAL16_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DECIMAL4_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DECIMAL8_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DOUBLE_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_FLOAT_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_INT_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_LONG_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_SHORT_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_TIMESTAMP_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_TIME_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_UUID_SIZE;
import static io.trino.spi.variant.VariantUtils.checkState;
import static io.trino.spi.variant.VariantUtils.readOffset;
import static java.util.Objects.checkFromIndexSize;

final class VariantEquality
{
    private VariantEquality() {}

    public static boolean equals(
            Metadata leftMetadata,
            Slice leftSlice,
            int leftOffset,
            Metadata rightMetadata,
            Slice rightSlice,
            int rightOffset)
    {
        return equals(leftMetadata, leftSlice, leftOffset, leftSlice.length() - leftOffset, rightMetadata, rightSlice, rightOffset, rightSlice.length() - rightOffset);
    }

    public static boolean equals(
            Metadata leftMetadata,
            Slice leftSlice,
            int leftOffset,
            int leftLength,
            Metadata rightMetadata,
            Slice rightSlice,
            int rightOffset,
            int rightLength)
    {
        checkFromIndexSize(leftOffset, leftLength, leftSlice.length());
        checkFromIndexSize(rightOffset, rightLength, rightSlice.length());
        return equalsRange(leftMetadata, leftSlice, leftOffset, leftOffset + leftLength, rightMetadata, rightSlice, rightOffset, rightOffset + rightLength);
    }

    private static boolean equalsRange(
            Metadata leftMetadata,
            Slice leftSlice,
            int leftOffset,
            int leftEndOffset,
            Metadata rightMetadata,
            Slice rightSlice,
            int rightOffset,
            int rightEndOffset)
    {
        checkFromIndexSize(leftOffset, 1, leftEndOffset);
        checkFromIndexSize(rightOffset, 1, rightEndOffset);

        byte leftHeader = leftSlice.getByte(leftOffset);
        byte rightHeader = rightSlice.getByte(rightOffset);

        ValueClass leftValueClass = ValueClass.classify(leftHeader);
        ValueClass rightValueClass = ValueClass.classify(rightHeader);

        if (leftValueClass != rightValueClass) {
            return false;
        }

        return switch (leftValueClass) {
            case NULL -> true;
            case BOOLEAN -> leftHeader == rightHeader;
            case NUMERIC -> equalsNumeric(leftHeader, leftSlice, leftOffset, leftEndOffset, rightHeader, rightSlice, rightOffset, rightEndOffset);
            case DATE -> {
                checkFromIndexSize(leftOffset, ENCODED_DATE_SIZE, leftEndOffset);
                checkFromIndexSize(rightOffset, ENCODED_DATE_SIZE, rightEndOffset);
                yield leftSlice.getInt(leftOffset + 1) == rightSlice.getInt(rightOffset + 1);
            }
            case TIME_NTZ -> {
                checkFromIndexSize(leftOffset, ENCODED_TIME_SIZE, leftEndOffset);
                checkFromIndexSize(rightOffset, ENCODED_TIME_SIZE, rightEndOffset);
                yield leftSlice.getLong(leftOffset + 1) == rightSlice.getLong(rightOffset + 1);
            }
            case TIMESTAMP_UTC, TIMESTAMP_NTZ -> {
                checkFromIndexSize(leftOffset, ENCODED_TIMESTAMP_SIZE, leftEndOffset);
                checkFromIndexSize(rightOffset, ENCODED_TIMESTAMP_SIZE, rightEndOffset);
                yield equalsTimestamp(leftHeader, leftSlice, leftOffset, rightHeader, rightSlice, rightOffset);
            }
            case BINARY -> {
                checkFromIndexSize(leftOffset, 5, leftEndOffset);
                checkFromIndexSize(rightOffset, 5, rightEndOffset);
                int leftLength = leftSlice.getInt(leftOffset + 1);
                int rightLength = rightSlice.getInt(rightOffset + 1);
                checkFromIndexSize(leftOffset + 5, leftLength, leftEndOffset);
                checkFromIndexSize(rightOffset + 5, rightLength, rightEndOffset);
                yield leftSlice.equals(leftOffset + 5, leftLength, rightSlice, rightOffset + 5, rightLength);
            }
            case STRING -> equalsStringLike(leftHeader, leftSlice, leftOffset, leftEndOffset, rightHeader, rightSlice, rightOffset, rightEndOffset);
            case UUID -> {
                checkFromIndexSize(leftOffset, ENCODED_UUID_SIZE, leftEndOffset);
                checkFromIndexSize(rightOffset, ENCODED_UUID_SIZE, rightEndOffset);
                yield leftSlice.equals(leftOffset + 1, 16, rightSlice, rightOffset + 1, 16);
            }
            case OBJECT -> equalsObject(leftMetadata, leftSlice, leftOffset, leftEndOffset, rightMetadata, rightSlice, rightOffset, rightEndOffset);
            case ARRAY -> equalsArray(leftMetadata, leftSlice, leftOffset, leftEndOffset, rightMetadata, rightSlice, rightOffset, rightEndOffset);
        };
    }

    private static boolean equalsNumeric(
            byte leftHeader,
            Slice leftSlice,
            int leftOffset,
            int leftEndOffset,
            byte rightHeader,
            Slice rightSlice,
            int rightOffset,
            int rightEndOffset)
    {
        PrimitiveType leftType = getPrimitiveType(leftHeader);
        PrimitiveType rightType = getPrimitiveType(rightHeader);
        checkFromIndexSize(leftOffset, numericEncodedSize(leftType), leftEndOffset);
        checkFromIndexSize(rightOffset, numericEncodedSize(rightType), rightEndOffset);

        if (VariantUtils.isExactNumeric(leftType) && VariantUtils.isExactNumeric(rightType)) {
            return equalsExactNumeric(leftHeader, leftSlice, leftOffset, rightHeader, rightSlice, rightOffset);
        }

        if (VariantUtils.isFloatingNumeric(leftType) && VariantUtils.isFloatingNumeric(rightType)) {
            return equalsFloatingNumeric(leftType, leftSlice, leftOffset, rightType, rightSlice, rightOffset);
        }

        if (VariantUtils.isExactNumeric(leftType)) {
            return equalsExactAndFloatingNumeric(leftType, leftSlice, leftOffset, rightType, rightSlice, rightOffset);
        }
        return equalsExactAndFloatingNumeric(rightType, rightSlice, rightOffset, leftType, leftSlice, leftOffset);
    }

    private static int numericEncodedSize(PrimitiveType primitiveType)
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
            default -> throw new IllegalStateException("Unexpected numeric type: " + primitiveType);
        };
    }

    private static boolean equalsExactNumeric(
            byte leftHeader,
            Slice leftSlice,
            int leftOffset,
            byte rightHeader,
            Slice rightSlice,
            int rightOffset)
    {
        PrimitiveType leftType = getPrimitiveType(leftHeader);
        PrimitiveType rightType = getPrimitiveType(rightHeader);

        if ((leftType == INT8 || leftType == INT16 || leftType == INT32 || leftType == INT64) &&
                (rightType == INT8 || rightType == INT16 || rightType == INT32 || rightType == INT64)) {
            long leftValue = switch (leftType) {
                case INT8 -> leftSlice.getByte(leftOffset + 1);
                case INT16 -> leftSlice.getShort(leftOffset + 1);
                case INT32 -> leftSlice.getInt(leftOffset + 1);
                case INT64 -> leftSlice.getLong(leftOffset + 1);
                default -> throw new VerifyException("Unexpected integer type: " + leftType);
            };
            long rightValue = switch (rightType) {
                case INT8 -> rightSlice.getByte(rightOffset + 1);
                case INT16 -> rightSlice.getShort(rightOffset + 1);
                case INT32 -> rightSlice.getInt(rightOffset + 1);
                case INT64 -> rightSlice.getLong(rightOffset + 1);
                default -> throw new VerifyException("Unexpected integer type: " + rightType);
            };
            return leftValue == rightValue;
        }
        return VariantUtils.decodeExactNumericCanonical(leftType, leftSlice, leftOffset)
                .equals(VariantUtils.decodeExactNumericCanonical(rightType, rightSlice, rightOffset));
    }

    @SuppressWarnings("FloatingPointEquality")
    private static boolean equalsFloatingNumeric(
            PrimitiveType leftType,
            Slice leftSlice,
            int leftOffset,
            PrimitiveType rightType,
            Slice rightSlice,
            int rightOffset)
    {
        double leftValue = VariantUtils.floatingAsDouble(leftType, leftSlice, leftOffset);
        double rightValue = VariantUtils.floatingAsDouble(rightType, rightSlice, rightOffset);

        if (Double.isNaN(leftValue) || Double.isNaN(rightValue)) {
            return false;
        }

        return leftValue == rightValue;
    }

    private static boolean equalsExactAndFloatingNumeric(
            PrimitiveType exactType,
            Slice exactSlice,
            int exactOffset,
            PrimitiveType floatingType,
            Slice floatingSlice,
            int floatingOffset)
    {
        double floatingValue = VariantUtils.floatingAsDouble(floatingType, floatingSlice, floatingOffset);
        if (!Double.isFinite(floatingValue)) {
            return false;
        }

        if (floatingValue == 0.0 || ExactConversionsSupport.isDoubleToLongExact(floatingValue)) {
            return equalsExactNumericWithLong(exactType, exactSlice, exactOffset, (long) floatingValue);
        }

        VariantUtils.Decimal128Canonical floatingDecimal = VariantUtils.tryToDecimal128Exact(floatingValue);
        if (floatingDecimal == null) {
            return false;
        }

        VariantUtils.Decimal128Canonical exactDecimal = VariantUtils.decodeExactNumericCanonical(exactType, exactSlice, exactOffset);
        return exactDecimal.equals(floatingDecimal);
    }

    private static boolean equalsExactNumericWithLong(PrimitiveType exactType, Slice exactSlice, int exactOffset, long value)
    {
        return switch (exactType) {
            case INT8 -> exactSlice.getByte(exactOffset + 1) == value;
            case INT16 -> exactSlice.getShort(exactOffset + 1) == value;
            case INT32 -> exactSlice.getInt(exactOffset + 1) == value;
            case INT64 -> exactSlice.getLong(exactOffset + 1) == value;
            case DECIMAL4 -> decimalEqualsLong(exactSlice.getInt(exactOffset + 2), exactSlice.getByte(exactOffset + 1) & 0xFF, value);
            case DECIMAL8 -> decimalEqualsLong(exactSlice.getLong(exactOffset + 2), exactSlice.getByte(exactOffset + 1) & 0xFF, value);
            case DECIMAL16 -> decimalEqualsLong(
                    Int128.valueOf(exactSlice.getLong(exactOffset + 10), exactSlice.getLong(exactOffset + 2)),
                    exactSlice.getByte(exactOffset + 1) & 0xFF,
                    value);
            default -> throw new VerifyException("Unexpected exact numeric type: " + exactType);
        };
    }

    private static boolean decimalEqualsLong(long unscaled, int scale, long value)
    {
        if (scale == 0) {
            return unscaled == value;
        }
        if (unscaled == 0 || value == 0) {
            return unscaled == 0 && value == 0;
        }
        if ((unscaled < 0) != (value < 0)) {
            return false;
        }
        if (scale > 18) {
            return false;
        }
        try {
            return unscaled == Math.multiplyExact(value, longTenToNth(scale));
        }
        catch (ArithmeticException ignored) {
            return false;
        }
    }

    private static boolean decimalEqualsLong(Int128 unscaled, int scale, long value)
    {
        if (scale == 0) {
            return unscaled.getHigh() == (value >> 63) && unscaled.getLow() == value;
        }
        if (unscaled.isZero() || value == 0) {
            return unscaled.isZero() && value == 0;
        }
        if (unscaled.isNegative() != (value < 0)) {
            return false;
        }

        if (scale <= 18) {
            try {
                long scaled = Math.multiplyExact(value, longTenToNth(scale));
                return unscaled.getHigh() == (scaled >> 63) && unscaled.getLow() == scaled;
            }
            catch (ArithmeticException ignored) {
                return false;
            }
        }

        Int128 powerOfTen = Int128Math.powerOfTen(scale);
        long[] scaledValue = new long[2];
        try {
            Int128Math.multiply(value >> 63, value, powerOfTen.getHigh(), powerOfTen.getLow(), scaledValue, 0);
        }
        catch (ArithmeticException ignored) {
            return false;
        }
        return unscaled.getHigh() == scaledValue[0] && unscaled.getLow() == scaledValue[1];
    }

    private static boolean equalsTimestamp(
            byte leftHeader,
            Slice leftSlice,
            int leftOffset,
            byte rightHeader,
            Slice rightSlice,
            int rightOffset)
    {
        long leftValue = leftSlice.getLong(leftOffset + 1);
        long rightValue = rightSlice.getLong(rightOffset + 1);

        if (leftHeader == rightHeader) {
            return leftValue == rightValue;
        }

        PrimitiveType leftType = getPrimitiveType(leftHeader);
        if (leftType == PrimitiveType.TIMESTAMP_UTC_MICROS || leftType == PrimitiveType.TIMESTAMP_NTZ_MICROS) {
            return rightValue % 1_000L == 0 && leftValue == (rightValue / 1_000L);
        }
        return leftValue % 1_000L == 0 && (leftValue / 1_000L) == rightValue;
    }

    private static boolean equalsStringLike(
            byte leftHeader,
            Slice leftSlice,
            int leftOffset,
            int leftEndOffset,
            byte rightHeader,
            Slice rightSlice,
            int rightOffset,
            int rightEndOffset)
    {
        int leftDataOffset;
        int leftLength;
        if (getBasicType(leftHeader) == Header.BasicType.SHORT_STRING) {
            leftDataOffset = leftOffset + 1;
            leftLength = shortStringLength(leftHeader);
        }
        else {
            checkFromIndexSize(leftOffset, 5, leftEndOffset);
            leftDataOffset = leftOffset + 5;
            leftLength = leftSlice.getInt(leftOffset + 1);
        }
        checkFromIndexSize(leftDataOffset, leftLength, leftEndOffset);

        int rightDataOffset;
        int rightLength;
        if (getBasicType(rightHeader) == Header.BasicType.SHORT_STRING) {
            rightDataOffset = rightOffset + 1;
            rightLength = shortStringLength(rightHeader);
        }
        else {
            checkFromIndexSize(rightOffset, 5, rightEndOffset);
            rightDataOffset = rightOffset + 5;
            rightLength = rightSlice.getInt(rightOffset + 1);
        }
        checkFromIndexSize(rightDataOffset, rightLength, rightEndOffset);

        return leftSlice.equals(leftDataOffset, leftLength, rightSlice, rightDataOffset, rightLength);
    }

    private static boolean equalsObject(
            Metadata leftMetadata,
            Slice leftSlice,
            int leftOffset,
            int leftEndOffset,
            Metadata rightMetadata,
            Slice rightSlice,
            int rightOffset,
            int rightEndOffset)
    {
        byte leftHeader = leftSlice.getByte(leftOffset);
        byte rightHeader = rightSlice.getByte(rightOffset);

        boolean leftLarge = objectIsLarge(leftHeader);
        boolean rightLarge = objectIsLarge(rightHeader);
        int leftHeaderPrefix = 1 + (leftLarge ? 4 : 1);
        int rightHeaderPrefix = 1 + (rightLarge ? 4 : 1);
        checkFromIndexSize(leftOffset, leftHeaderPrefix, leftEndOffset);
        checkFromIndexSize(rightOffset, rightHeaderPrefix, rightEndOffset);

        int leftCount = leftLarge ? leftSlice.getInt(leftOffset + 1) : (leftSlice.getByte(leftOffset + 1) & 0xFF);
        int rightCount = rightLarge ? rightSlice.getInt(rightOffset + 1) : (rightSlice.getByte(rightOffset + 1) & 0xFF);
        checkState(leftCount >= 0, () -> "Corrupt object field count: " + leftCount);
        checkState(rightCount >= 0, () -> "Corrupt object field count: " + rightCount);
        if (leftCount != rightCount) {
            return false;
        }

        int leftIdSize = objectFieldIdSize(leftHeader);
        int leftFieldOffsetSize = objectFieldOffsetSize(leftHeader);
        int rightIdSize = objectFieldIdSize(rightHeader);
        int rightFieldOffsetSize = objectFieldOffsetSize(rightHeader);

        long leftIdsStartLong = (long) leftOffset + leftHeaderPrefix;
        long rightIdsStartLong = (long) rightOffset + rightHeaderPrefix;
        long leftOffsetsStartLong = leftIdsStartLong + (long) leftCount * leftIdSize;
        long rightOffsetsStartLong = rightIdsStartLong + (long) rightCount * rightIdSize;
        long leftValuesStartLong = leftOffsetsStartLong + (long) (leftCount + 1) * leftFieldOffsetSize;
        long rightValuesStartLong = rightOffsetsStartLong + (long) (rightCount + 1) * rightFieldOffsetSize;
        if (leftValuesStartLong > leftEndOffset || rightValuesStartLong > rightEndOffset) {
            throw new IndexOutOfBoundsException("Object header exceeds value length");
        }
        int leftIdsStart = (int) leftIdsStartLong;
        int rightIdsStart = (int) rightIdsStartLong;
        int leftOffsetsStart = (int) leftOffsetsStartLong;
        int rightOffsetsStart = (int) rightOffsetsStartLong;
        int leftValuesStart = (int) leftValuesStartLong;
        int rightValuesStart = (int) rightValuesStartLong;
        checkFromIndexSize(leftValuesStart, readOffset(leftSlice, leftOffsetsStart + leftCount * leftFieldOffsetSize, leftFieldOffsetSize), leftEndOffset);
        checkFromIndexSize(rightValuesStart, readOffset(rightSlice, rightOffsetsStart + rightCount * rightFieldOffsetSize, rightFieldOffsetSize), rightEndOffset);

        // Only compare field IDs directly when the shared dictionary is sorted,
        // because an unsorted dictionary may contain duplicate field names under distinct IDs.
        if (leftMetadata == rightMetadata && leftMetadata.isSorted()) {
            for (int index = 0; index < leftCount; index++) {
                int leftFieldId = readOffset(leftSlice, leftIdsStart + index * leftIdSize, leftIdSize);
                int rightFieldId = readOffset(rightSlice, rightIdsStart + index * rightIdSize, rightIdSize);
                if (leftFieldId != rightFieldId) {
                    return false;
                }
            }
        }
        else {
            for (int index = 0; index < leftCount; index++) {
                int leftFieldId = readOffset(leftSlice, leftIdsStart + index * leftIdSize, leftIdSize);
                int rightFieldId = readOffset(rightSlice, rightIdsStart + index * rightIdSize, rightIdSize);

                Slice leftKey = leftMetadata.get(leftFieldId);
                Slice rightKey = rightMetadata.get(rightFieldId);
                if (!leftKey.equals(rightKey)) {
                    return false;
                }
            }
        }

        for (int index = 0; index < leftCount; index++) {
            int leftRelativeOffset = readOffset(leftSlice, leftOffsetsStart + index * leftFieldOffsetSize, leftFieldOffsetSize);
            int rightRelativeOffset = readOffset(rightSlice, rightOffsetsStart + index * rightFieldOffsetSize, rightFieldOffsetSize);
            int leftValueStart = leftValuesStart + leftRelativeOffset;
            int rightValueStart = rightValuesStart + rightRelativeOffset;
            if (leftRelativeOffset < 0 || leftValueStart > leftEndOffset || rightRelativeOffset < 0 || rightValueStart > rightEndOffset) {
                throw new IndexOutOfBoundsException("Object field offset exceeds value length");
            }

            if (!equalsRange(leftMetadata, leftSlice, leftValueStart, leftEndOffset, rightMetadata, rightSlice, rightValueStart, rightEndOffset)) {
                return false;
            }
        }

        return true;
    }

    private static boolean equalsArray(
            Metadata leftMetadata,
            Slice leftSlice,
            int leftOffset,
            int leftEndOffset,
            Metadata rightMetadata,
            Slice rightSlice,
            int rightOffset,
            int rightEndOffset)
    {
        byte leftHeader = leftSlice.getByte(leftOffset);
        byte rightHeader = rightSlice.getByte(rightOffset);

        boolean leftLarge = arrayIsLarge(leftHeader);
        boolean rightLarge = arrayIsLarge(rightHeader);
        int leftHeaderPrefix = 1 + (leftLarge ? 4 : 1);
        int rightHeaderPrefix = 1 + (rightLarge ? 4 : 1);
        checkFromIndexSize(leftOffset, leftHeaderPrefix, leftEndOffset);
        checkFromIndexSize(rightOffset, rightHeaderPrefix, rightEndOffset);

        int leftCount = leftLarge ? leftSlice.getInt(leftOffset + 1) : (leftSlice.getByte(leftOffset + 1) & 0xFF);
        int rightCount = rightLarge ? rightSlice.getInt(rightOffset + 1) : (rightSlice.getByte(rightOffset + 1) & 0xFF);
        checkState(leftCount >= 0, () -> "Corrupt array count: " + leftCount);
        checkState(rightCount >= 0, () -> "Corrupt array count: " + rightCount);
        if (leftCount != rightCount) {
            return false;
        }

        int leftOffsetSize = arrayFieldOffsetSize(leftHeader);
        int rightOffsetSize = arrayFieldOffsetSize(rightHeader);
        long leftOffsetsStartLong = (long) leftOffset + leftHeaderPrefix;
        long rightOffsetsStartLong = (long) rightOffset + rightHeaderPrefix;
        long leftValuesStartLong = leftOffsetsStartLong + (long) (leftCount + 1) * leftOffsetSize;
        long rightValuesStartLong = rightOffsetsStartLong + (long) (rightCount + 1) * rightOffsetSize;
        if (leftValuesStartLong > leftEndOffset || rightValuesStartLong > rightEndOffset) {
            throw new IndexOutOfBoundsException("Array header exceeds value length");
        }
        int leftOffsetsStart = (int) leftOffsetsStartLong;
        int rightOffsetsStart = (int) rightOffsetsStartLong;
        int leftValuesStart = (int) leftValuesStartLong;
        int rightValuesStart = (int) rightValuesStartLong;
        checkFromIndexSize(leftValuesStart, readOffset(leftSlice, leftOffsetsStart + leftCount * leftOffsetSize, leftOffsetSize), leftEndOffset);
        checkFromIndexSize(rightValuesStart, readOffset(rightSlice, rightOffsetsStart + rightCount * rightOffsetSize, rightOffsetSize), rightEndOffset);

        for (int index = 0; index < leftCount; index++) {
            int leftRelativeOffset = readOffset(leftSlice, leftOffsetsStart + index * leftOffsetSize, leftOffsetSize);
            int rightRelativeOffset = readOffset(rightSlice, rightOffsetsStart + index * rightOffsetSize, rightOffsetSize);
            int leftElementStart = leftValuesStart + leftRelativeOffset;
            int rightElementStart = rightValuesStart + rightRelativeOffset;
            if (leftRelativeOffset < 0 || leftElementStart > leftEndOffset || rightRelativeOffset < 0 || rightElementStart > rightEndOffset) {
                throw new IndexOutOfBoundsException("Array element offset exceeds value length");
            }

            if (!equalsRange(leftMetadata, leftSlice, leftElementStart, leftEndOffset, rightMetadata, rightSlice, rightElementStart, rightEndOffset)) {
                return false;
            }
        }
        return true;
    }

    private enum ValueClass
    {
        NULL,
        BOOLEAN,
        NUMERIC,
        DATE,
        TIME_NTZ,
        TIMESTAMP_UTC,
        TIMESTAMP_NTZ,
        BINARY,
        STRING,
        UUID,
        OBJECT,
        ARRAY;

        private static ValueClass classify(byte header)
        {
            return switch (getBasicType(header)) {
                case PRIMITIVE -> switch (getPrimitiveType(header)) {
                    case NULL -> NULL;
                    case BOOLEAN_TRUE, BOOLEAN_FALSE -> BOOLEAN;
                    case INT8, INT16, INT32, INT64, DECIMAL4, DECIMAL8, DECIMAL16, FLOAT, DOUBLE -> NUMERIC;
                    case DATE -> DATE;
                    case TIME_NTZ_MICROS -> TIME_NTZ;
                    case TIMESTAMP_UTC_MICROS, TIMESTAMP_UTC_NANOS -> TIMESTAMP_UTC;
                    case TIMESTAMP_NTZ_MICROS, TIMESTAMP_NTZ_NANOS -> TIMESTAMP_NTZ;
                    case BINARY -> BINARY;
                    case STRING -> STRING;
                    case UUID -> UUID;
                };
                case SHORT_STRING -> STRING;
                case OBJECT -> OBJECT;
                case ARRAY -> ARRAY;
            };
        }
    }
}
