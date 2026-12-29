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
import static io.trino.spi.variant.VariantDecoder.checkArrayValuesStart;
import static io.trino.spi.variant.VariantDecoder.checkContainerCount;
import static io.trino.spi.variant.VariantDecoder.checkElementOffset;
import static io.trino.spi.variant.VariantDecoder.checkObjectValuesStart;
import static io.trino.spi.variant.VariantDecoder.numericEncodedSize;
import static io.trino.spi.variant.VariantDecoder.readLengthPrefixedPayloadLength;
import static io.trino.spi.variant.VariantDecoder.readStringLength;
import static io.trino.spi.variant.VariantDecoder.stringDataOffset;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DATE_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_TIMESTAMP_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_TIME_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_UUID_SIZE;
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
        return equalsRange(leftMetadata, leftSlice, leftOffset, leftOffset + leftLength, rightMetadata, rightSlice, rightOffset, rightOffset + rightLength, false);
    }

    public static boolean identical(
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
        return equalsRange(leftMetadata, leftSlice, leftOffset, leftOffset + leftLength, rightMetadata, rightSlice, rightOffset, rightOffset + rightLength, true);
    }

    private static boolean equalsRange(
            Metadata leftMetadata,
            Slice leftSlice,
            int leftOffset,
            int leftEndOffset,
            Metadata rightMetadata,
            Slice rightSlice,
            int rightOffset,
            int rightEndOffset,
            boolean nanIdentical)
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
            case NUMERIC -> equalsNumeric(leftHeader, leftSlice, leftOffset, leftEndOffset, rightHeader, rightSlice, rightOffset, rightEndOffset, nanIdentical);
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
                int leftLength = readLengthPrefixedPayloadLength(leftSlice, leftOffset, leftEndOffset);
                int rightLength = readLengthPrefixedPayloadLength(rightSlice, rightOffset, rightEndOffset);
                yield leftSlice.equals(leftOffset + 5, leftLength, rightSlice, rightOffset + 5, rightLength);
            }
            case STRING -> equalsStringLike(leftHeader, leftSlice, leftOffset, leftEndOffset, rightHeader, rightSlice, rightOffset, rightEndOffset);
            case UUID -> {
                checkFromIndexSize(leftOffset, ENCODED_UUID_SIZE, leftEndOffset);
                checkFromIndexSize(rightOffset, ENCODED_UUID_SIZE, rightEndOffset);
                yield leftSlice.equals(leftOffset + 1, 16, rightSlice, rightOffset + 1, 16);
            }
            case OBJECT -> equalsObject(leftMetadata, leftSlice, leftOffset, leftEndOffset, rightMetadata, rightSlice, rightOffset, rightEndOffset, nanIdentical);
            case ARRAY -> equalsArray(leftMetadata, leftSlice, leftOffset, leftEndOffset, rightMetadata, rightSlice, rightOffset, rightEndOffset, nanIdentical);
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
            int rightEndOffset,
            boolean nanIdentical)
    {
        PrimitiveType leftType = getPrimitiveType(leftHeader);
        PrimitiveType rightType = getPrimitiveType(rightHeader);
        checkFromIndexSize(leftOffset, numericEncodedSize(leftType), leftEndOffset);
        checkFromIndexSize(rightOffset, numericEncodedSize(rightType), rightEndOffset);

        if (VariantUtils.isExactNumeric(leftType) && VariantUtils.isExactNumeric(rightType)) {
            return equalsExactNumeric(leftHeader, leftSlice, leftOffset, rightHeader, rightSlice, rightOffset);
        }

        if (VariantUtils.isFloatingNumeric(leftType) && VariantUtils.isFloatingNumeric(rightType)) {
            return equalsFloatingNumeric(leftType, leftSlice, leftOffset, rightType, rightSlice, rightOffset, nanIdentical);
        }

        if (VariantUtils.isExactNumeric(leftType)) {
            return equalsExactAndFloatingNumeric(leftType, leftSlice, leftOffset, rightType, rightSlice, rightOffset);
        }
        return equalsExactAndFloatingNumeric(rightType, rightSlice, rightOffset, leftType, leftSlice, leftOffset);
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
            int rightOffset,
            boolean nanIdentical)
    {
        double leftValue = VariantUtils.floatingAsDouble(leftType, leftSlice, leftOffset);
        double rightValue = VariantUtils.floatingAsDouble(rightType, rightSlice, rightOffset);

        if (Double.isNaN(leftValue) || Double.isNaN(rightValue)) {
            return nanIdentical && Double.isNaN(leftValue) && Double.isNaN(rightValue);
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
        int leftDataOffset = stringDataOffset(leftOffset, leftHeader);
        int leftLength = readStringLength(leftSlice, leftOffset, leftEndOffset, leftHeader);

        int rightDataOffset = stringDataOffset(rightOffset, rightHeader);
        int rightLength = readStringLength(rightSlice, rightOffset, rightEndOffset, rightHeader);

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
            int rightEndOffset,
            boolean nanIdentical)
    {
        byte leftHeader = leftSlice.getByte(leftOffset);
        byte rightHeader = rightSlice.getByte(rightOffset);

        boolean leftLarge = objectIsLarge(leftHeader);
        boolean rightLarge = objectIsLarge(rightHeader);
        int leftHeaderPrefix = 1 + (leftLarge ? 4 : 1);
        int rightHeaderPrefix = 1 + (rightLarge ? 4 : 1);

        int leftCount = checkContainerCount(leftSlice, leftOffset, leftEndOffset, leftLarge, "object field");
        int rightCount = checkContainerCount(rightSlice, rightOffset, rightEndOffset, rightLarge, "object field");
        if (leftCount != rightCount) {
            return false;
        }

        int leftIdSize = objectFieldIdSize(leftHeader);
        int leftFieldOffsetSize = objectFieldOffsetSize(leftHeader);
        int rightIdSize = objectFieldIdSize(rightHeader);
        int rightFieldOffsetSize = objectFieldOffsetSize(rightHeader);

        int leftValuesStart = checkObjectValuesStart(leftSlice, leftOffset, leftEndOffset, leftHeaderPrefix, leftCount, leftIdSize, leftFieldOffsetSize);
        int rightValuesStart = checkObjectValuesStart(rightSlice, rightOffset, rightEndOffset, rightHeaderPrefix, rightCount, rightIdSize, rightFieldOffsetSize);
        int leftIdsStart = leftOffset + leftHeaderPrefix;
        int rightIdsStart = rightOffset + rightHeaderPrefix;
        int leftOffsetsStart = leftIdsStart + leftCount * leftIdSize;
        int rightOffsetsStart = rightIdsStart + rightCount * rightIdSize;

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
            int leftValueStart = checkElementOffset(leftValuesStart, leftRelativeOffset, leftEndOffset, "object field");
            int rightValueStart = checkElementOffset(rightValuesStart, rightRelativeOffset, rightEndOffset, "object field");

            if (!equalsRange(leftMetadata, leftSlice, leftValueStart, leftEndOffset, rightMetadata, rightSlice, rightValueStart, rightEndOffset, nanIdentical)) {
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
            int rightEndOffset,
            boolean nanIdentical)
    {
        byte leftHeader = leftSlice.getByte(leftOffset);
        byte rightHeader = rightSlice.getByte(rightOffset);

        boolean leftLarge = arrayIsLarge(leftHeader);
        boolean rightLarge = arrayIsLarge(rightHeader);
        int leftHeaderPrefix = 1 + (leftLarge ? 4 : 1);
        int rightHeaderPrefix = 1 + (rightLarge ? 4 : 1);

        int leftCount = checkContainerCount(leftSlice, leftOffset, leftEndOffset, leftLarge, "array");
        int rightCount = checkContainerCount(rightSlice, rightOffset, rightEndOffset, rightLarge, "array");
        if (leftCount != rightCount) {
            return false;
        }

        int leftOffsetSize = arrayFieldOffsetSize(leftHeader);
        int rightOffsetSize = arrayFieldOffsetSize(rightHeader);
        int leftValuesStart = checkArrayValuesStart(leftSlice, leftOffset, leftEndOffset, leftHeaderPrefix, leftCount, leftOffsetSize);
        int rightValuesStart = checkArrayValuesStart(rightSlice, rightOffset, rightEndOffset, rightHeaderPrefix, rightCount, rightOffsetSize);
        int leftOffsetsStart = leftOffset + leftHeaderPrefix;
        int rightOffsetsStart = rightOffset + rightHeaderPrefix;

        for (int index = 0; index < leftCount; index++) {
            int leftRelativeOffset = readOffset(leftSlice, leftOffsetsStart + index * leftOffsetSize, leftOffsetSize);
            int rightRelativeOffset = readOffset(rightSlice, rightOffsetsStart + index * rightOffsetSize, rightOffsetSize);
            int leftElementStart = checkElementOffset(leftValuesStart, leftRelativeOffset, leftEndOffset, "array element");
            int rightElementStart = checkElementOffset(rightValuesStart, rightRelativeOffset, rightEndOffset, "array element");

            if (!equalsRange(leftMetadata, leftSlice, leftElementStart, leftEndOffset, rightMetadata, rightSlice, rightElementStart, rightEndOffset, nanIdentical)) {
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
