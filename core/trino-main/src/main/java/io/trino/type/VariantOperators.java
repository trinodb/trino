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

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.json.Json;
import io.trino.spi.TrinoException;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantShreddingSchema.ArraySchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.function.BlockIndex;
import io.trino.spi.function.BlockPosition;
import io.trino.spi.function.LiteralParameter;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.ScalarOperator;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.variant.Header;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.Variant;
import io.trino.spi.variant.VariantDecoder;
import io.trino.util.variant.VariantUtil;
import io.trino.util.variant.VariantWriter;

import java.util.function.Consumer;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.function.OperatorType.CAST;
import static io.trino.spi.function.OperatorType.SUBSCRIPT;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.variant.Metadata.EMPTY_METADATA;
import static java.lang.Float.intBitsToFloat;
import static java.lang.Math.multiplyExact;
import static java.lang.Math.toIntExact;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.checkFromIndexSize;

public final class VariantOperators
{
    private VariantOperators() {}

    @ScalarOperator(SUBSCRIPT)
    @SqlType(StandardTypes.VARIANT)
    public static Variant dereference(@SqlType(StandardTypes.VARIANT) Variant value, @SqlType(StandardTypes.BIGINT) long index)
    {
        if (value.basicType() != Header.BasicType.ARRAY) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "VARIANT value is %s, not an array".formatted(variantTypeName(value)));
        }
        checkArrayIndex(index, value.getArrayLength());
        return value.getArrayElement(toIntExact(index) - 1);
    }

    @ScalarOperator(SUBSCRIPT)
    @SqlType(StandardTypes.VARIANT)
    public static Variant dereference(
            @BlockPosition @SqlType(value = StandardTypes.VARIANT, nativeContainerType = Variant.class) VariantBlock block,
            @BlockIndex int position,
            @SqlType(StandardTypes.BIGINT) long index)
    {
        if (block.isShredded()) {
            return dereferenceShredded(block, position, index);
        }
        Slice valueSlice = block.getRawValueSlice();
        int offset = block.getValueOffset(position);
        int length = block.getValueLength(position);
        checkFromIndexSize(0, 1, length);
        byte header = valueSlice.getByte(offset);
        if (Header.getBasicType(header) != Header.BasicType.ARRAY) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "VARIANT value is %s, not an array".formatted(variantTypeName(header)));
        }
        int headerPrefix = 1 + (Header.arrayIsLarge(header) ? 4 : 1);
        checkFromIndexSize(0, headerPrefix, length);
        checkArrayIndex(index, VariantDecoder.getArrayLength(valueSlice, offset));
        // Validate the array header and total values size stay within this row
        VariantDecoder.valueSize(valueSlice, offset, length);
        VariantDecoder.ArrayLayout layout = VariantDecoder.decodeArray(valueSlice, offset);
        int elementIndex = toIntExact(index) - 1;
        int elementStart = layout.elementOffset(elementIndex);
        int elementEnd = layout.elementEndOffset(elementIndex);
        int valueEnd = offset + length;
        if (elementStart >= valueEnd) {
            throw new IndexOutOfBoundsException("Array element offset %d out of value range [%d, %d)".formatted(elementStart, layout.valuesStart(), valueEnd));
        }
        if (elementEnd < elementStart || elementEnd > valueEnd) {
            throw new IndexOutOfBoundsException("Array element end offset %d out of value range [%d, %d]".formatted(elementEnd, elementStart, valueEnd));
        }
        // Bound the element slice by its slot (next element offset), matching Variant.getArrayElement
        int slotLength = elementEnd - elementStart;
        Metadata elementMetadata = slotLength > 0 && Header.getBasicType(valueSlice.getByte(elementStart)).isContainer()
                ? block.getMetadata(position)
                : EMPTY_METADATA;
        return Variant.from(elementMetadata, valueSlice.slice(elementStart, slotLength));
    }

    private static Variant dereferenceShredded(VariantBlock block, int position, long index)
    {
        if (block.getShreddingSchema() instanceof ArraySchema && block.hasShreddedValue(position)) {
            checkArrayIndex(index, block.getShreddedArrayLength(position));
            return block.getShreddedArrayElement(position, toIntExact(index) - 1);
        }
        Variant value = block.getVariant(position);
        if (value.basicType() == Header.BasicType.ARRAY) {
            checkArrayIndex(index, value.getArrayLength());
            checkComplete(value);
        }
        return dereference(value, index);
    }

    private static void checkArrayIndex(long index, int arrayLength)
    {
        if (index == 0) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "VARIANT array indices start at 1");
        }
        if (index < 0) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "VARIANT array subscript is negative: " + index);
        }
        if (index > arrayLength) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "VARIANT array subscript must be less than or equal to array length: %d > %d".formatted(index, arrayLength));
        }
    }

    @SqlNullable
    @ScalarOperator(SUBSCRIPT)
    @SqlType(StandardTypes.VARIANT)
    public static Variant dereference(@SqlType(StandardTypes.VARIANT) Variant value, @SqlType(StandardTypes.VARCHAR) Slice fieldName)
    {
        if (value.basicType() != Header.BasicType.OBJECT) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "VARIANT value is %s, not an object".formatted(variantTypeName(value)));
        }
        return value.getObjectField(fieldName).orElse(null);
    }

    @SqlNullable
    @ScalarOperator(SUBSCRIPT)
    @SqlType(StandardTypes.VARIANT)
    public static Variant dereference(
            @BlockPosition @SqlType(value = StandardTypes.VARIANT, nativeContainerType = Variant.class) VariantBlock block,
            @BlockIndex int position,
            @SqlType(StandardTypes.VARCHAR) Slice fieldName)
    {
        if (block.isShredded()) {
            return dereferenceShredded(block, position, fieldName);
        }
        Slice valueSlice = block.getRawValueSlice();
        int offset = block.getValueOffset(position);
        int length = block.getValueLength(position);
        checkFromIndexSize(0, 1, length);
        byte header = valueSlice.getByte(offset);
        if (Header.getBasicType(header) != Header.BasicType.OBJECT) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "VARIANT value is %s, not an object".formatted(variantTypeName(header)));
        }
        int headerPrefix = 1 + (Header.objectIsLarge(header) ? 4 : 1);
        checkFromIndexSize(0, headerPrefix, length);
        if (VariantDecoder.getObjectFieldCount(valueSlice, offset) == 0) {
            return null;
        }
        // Validate the object header and total values size stay within this row
        VariantDecoder.valueSize(valueSlice, offset, length);
        Metadata metadata = block.getMetadata(position);
        int fieldStart = VariantDecoder.getObjectFieldOffset(metadata, valueSlice, offset, fieldName);
        if (fieldStart < 0) {
            return null;
        }
        int valueEnd = offset + length;
        if (fieldStart < offset || fieldStart >= valueEnd) {
            throw new IndexOutOfBoundsException("Object field offset %d out of value range [%d, %d)".formatted(fieldStart, offset, valueEnd));
        }
        int fieldSize = VariantDecoder.valueSize(valueSlice, fieldStart, valueEnd - fieldStart);
        return Variant.from(metadata, valueSlice.slice(fieldStart, fieldSize));
    }

    private static Variant dereferenceShredded(VariantBlock block, int position, Slice fieldName)
    {
        if (block.getShreddingSchema() instanceof ObjectSchema && block.hasShreddedValue(position)) {
            return block.getShreddedObjectField(position, fieldName).orElse(null);
        }
        Variant value = block.getVariant(position);
        if (value.basicType() == Header.BasicType.OBJECT && value.getObjectFieldCount() > 0) {
            checkComplete(value);
        }
        return dereference(value, fieldName);
    }

    /// Verifies that a row of a shredded block fits in its bytes, as the raw read of an unshredded block does
    private static void checkComplete(Variant value)
    {
        VariantDecoder.valueSize(value.data(), 0, value.data().length());
    }

    private static String variantTypeName(Variant value)
    {
        return variantTypeName(value.data().getByte(0));
    }

    private static String variantTypeName(byte header)
    {
        Header.BasicType basicType = Header.getBasicType(header);
        return switch (basicType) {
            case PRIMITIVE -> Header.getPrimitiveType(header).name().toLowerCase(ENGLISH);
            case SHORT_STRING -> "string";
            case OBJECT, ARRAY -> basicType.name().toLowerCase(ENGLISH);
        };
    }

    @FunctionalInterface
    private interface SliceCast
    {
        Object cast(Slice data, int offset);
    }

    @FunctionalInterface
    private interface PrecisionSliceCast
    {
        Object cast(Slice data, int offset, int precision);
    }

    /**
     * Validates that the variant value at {@code position} fits within this row before calling an
     * unchecked {@link VariantUtil} cast overload. On a malformed value whose header type is not
     * supported by the target cast, probes the header alone so the user gets the same
     * {@code INVALID_CAST_ARGUMENT} error as the plain {@link Variant} overload.
     */
    private static int checkedValueOffset(VariantBlock block, int position, SliceCast headerProbe)
    {
        Slice valueSlice = block.getRawValueSlice();
        int offset = block.getValueOffset(position);
        int length = block.getValueLength(position);
        try {
            // Bounds-only check; result is intentionally unused
            VariantDecoder.valueSize(valueSlice, offset, length);
        }
        catch (IndexOutOfBoundsException | IllegalStateException e) {
            probeHeaderOrRethrow(valueSlice, offset, length, e, header -> headerProbe.cast(header, 0));
        }
        return offset;
    }

    private static int checkedValueOffset(VariantBlock block, int position, int precision, PrecisionSliceCast headerProbe)
    {
        Slice valueSlice = block.getRawValueSlice();
        int offset = block.getValueOffset(position);
        int length = block.getValueLength(position);
        try {
            // Bounds-only check; result is intentionally unused
            VariantDecoder.valueSize(valueSlice, offset, length);
        }
        catch (IndexOutOfBoundsException | IllegalStateException e) {
            probeHeaderOrRethrow(valueSlice, offset, length, e, header -> headerProbe.cast(header, 0, precision));
        }
        return offset;
    }

    private static void probeHeaderOrRethrow(
            Slice valueSlice,
            int offset,
            int length,
            RuntimeException failure,
            Consumer<Slice> headerProbe)
    {
        if (length >= 1) {
            try {
                headerProbe.accept(Slices.wrappedBuffer(valueSlice.getByte(offset)));
            }
            catch (IndexOutOfBoundsException | IllegalStateException ignored) {
                // Header type is supported by the cast; rethrow the original bounds failure
            }
        }
        throw failure;
    }

    @SqlNullable
    @ScalarOperator(CAST)
    @SqlType(StandardTypes.BOOLEAN)
    public static Boolean castToBoolean(@SqlType(StandardTypes.VARIANT) Variant value)
    {
        return VariantUtil.asBoolean(value);
    }

    @SqlNullable
    @ScalarOperator(CAST)
    @SqlType(StandardTypes.BOOLEAN)
    public static Boolean castToBoolean(
            @BlockPosition @SqlType(value = StandardTypes.VARIANT, nativeContainerType = Variant.class) VariantBlock block,
            @BlockIndex int position)
    {
        if (block.isShredded()) {
            return castToBoolean(block.getVariant(position));
        }
        return VariantUtil.asBoolean(block.getRawValueSlice(), checkedValueOffset(block, position, VariantUtil::asBoolean));
    }

    @ScalarOperator(CAST)
    @SqlType(StandardTypes.VARIANT)
    public static Variant castFromBoolean(@SqlType(StandardTypes.BOOLEAN) boolean value)
    {
        return Variant.ofBoolean(value);
    }

    @SqlNullable
    @ScalarOperator(CAST)
    @SqlType(StandardTypes.TINYINT)
    public static Long castToTinyint(@SqlType(StandardTypes.VARIANT) Variant value)
    {
        return VariantUtil.asTinyint(value);
    }

    @SqlNullable
    @ScalarOperator(CAST)
    @SqlType(StandardTypes.TINYINT)
    public static Long castToTinyint(
            @BlockPosition @SqlType(value = StandardTypes.VARIANT, nativeContainerType = Variant.class) VariantBlock block,
            @BlockIndex int position)
    {
        if (block.isShredded()) {
            return castToTinyint(block.getVariant(position));
        }
        return VariantUtil.asTinyint(block.getRawValueSlice(), checkedValueOffset(block, position, VariantUtil::asTinyint));
    }

    @ScalarOperator(CAST)
    @SqlType(StandardTypes.VARIANT)
    public static Variant castFromTinyint(@SqlType(StandardTypes.TINYINT) long value)
    {
        return Variant.ofByte((byte) value);
    }

    @SqlNullable
    @ScalarOperator(CAST)
    @SqlType(StandardTypes.SMALLINT)
    public static Long castToSmallint(@SqlType(StandardTypes.VARIANT) Variant value)
    {
        return VariantUtil.asSmallint(value);
    }

    @SqlNullable
    @ScalarOperator(CAST)
    @SqlType(StandardTypes.SMALLINT)
    public static Long castToSmallint(
            @BlockPosition @SqlType(value = StandardTypes.VARIANT, nativeContainerType = Variant.class) VariantBlock block,
            @BlockIndex int position)
    {
        if (block.isShredded()) {
            return castToSmallint(block.getVariant(position));
        }
        return VariantUtil.asSmallint(block.getRawValueSlice(), checkedValueOffset(block, position, VariantUtil::asSmallint));
    }

    @ScalarOperator(CAST)
    @SqlType(StandardTypes.VARIANT)
    public static Variant castFromSmallint(@SqlType(StandardTypes.SMALLINT) long value)
    {
        return Variant.ofShort((short) value);
    }

    @SqlNullable
    @ScalarOperator(CAST)
    @SqlType(StandardTypes.INTEGER)
    public static Long castToInteger(@SqlType(StandardTypes.VARIANT) Variant value)
    {
        return VariantUtil.asInteger(value);
    }

    @SqlNullable
    @ScalarOperator(CAST)
    @SqlType(StandardTypes.INTEGER)
    public static Long castToInteger(
            @BlockPosition @SqlType(value = StandardTypes.VARIANT, nativeContainerType = Variant.class) VariantBlock block,
            @BlockIndex int position)
    {
        if (block.isShredded()) {
            return castToInteger(block.getVariant(position));
        }
        return VariantUtil.asInteger(block.getRawValueSlice(), checkedValueOffset(block, position, VariantUtil::asInteger));
    }

    @ScalarOperator(CAST)
    @SqlType(StandardTypes.VARIANT)
    public static Variant castFromInteger(@SqlType(StandardTypes.INTEGER) long value)
    {
        return Variant.ofInt((int) value);
    }

    @SqlNullable
    @ScalarOperator(CAST)
    @SqlType(StandardTypes.BIGINT)
    public static Long castToBigint(@SqlType(StandardTypes.VARIANT) Variant value)
    {
        return VariantUtil.asBigint(value);
    }

    @SqlNullable
    @ScalarOperator(CAST)
    @SqlType(StandardTypes.BIGINT)
    public static Long castToBigint(
            @BlockPosition @SqlType(value = StandardTypes.VARIANT, nativeContainerType = Variant.class) VariantBlock block,
            @BlockIndex int position)
    {
        if (block.isShredded()) {
            return castToBigint(block.getVariant(position));
        }
        return VariantUtil.asBigint(block.getRawValueSlice(), checkedValueOffset(block, position, VariantUtil::asBigint));
    }

    @ScalarOperator(CAST)
    @SqlType(StandardTypes.VARIANT)
    public static Variant castFromBigint(@SqlType(StandardTypes.BIGINT) long value)
    {
        return Variant.ofLong(value);
    }

    @SqlNullable
    @ScalarOperator(CAST)
    @SqlType(StandardTypes.REAL)
    public static Long castToReal(@SqlType(StandardTypes.VARIANT) Variant value)
    {
        return VariantUtil.asReal(value);
    }

    @SqlNullable
    @ScalarOperator(CAST)
    @SqlType(StandardTypes.REAL)
    public static Long castToReal(
            @BlockPosition @SqlType(value = StandardTypes.VARIANT, nativeContainerType = Variant.class) VariantBlock block,
            @BlockIndex int position)
    {
        if (block.isShredded()) {
            return castToReal(block.getVariant(position));
        }
        return VariantUtil.asReal(block.getRawValueSlice(), checkedValueOffset(block, position, VariantUtil::asReal));
    }

    @ScalarOperator(CAST)
    @SqlType(StandardTypes.VARIANT)
    public static Variant castFromReal(@SqlType(StandardTypes.REAL) long value)
    {
        float floatValue = intBitsToFloat((int) value);
        return Variant.ofFloat(floatValue);
    }

    @SqlNullable
    @ScalarOperator(CAST)
    @SqlType(StandardTypes.DOUBLE)
    public static Double castToDouble(@SqlType(StandardTypes.VARIANT) Variant value)
    {
        return VariantUtil.asDouble(value);
    }

    @SqlNullable
    @ScalarOperator(CAST)
    @SqlType(StandardTypes.DOUBLE)
    public static Double castToDouble(
            @BlockPosition @SqlType(value = StandardTypes.VARIANT, nativeContainerType = Variant.class) VariantBlock block,
            @BlockIndex int position)
    {
        if (block.isShredded()) {
            return castToDouble(block.getVariant(position));
        }
        return VariantUtil.asDouble(block.getRawValueSlice(), checkedValueOffset(block, position, VariantUtil::asDouble));
    }

    @ScalarOperator(CAST)
    @SqlType(StandardTypes.VARIANT)
    public static Variant castFromDouble(@SqlType(StandardTypes.DOUBLE) double value)
    {
        return Variant.ofDouble(value);
    }

    @SqlNullable
    @ScalarOperator(CAST)
    @SqlType(StandardTypes.VARCHAR)
    public static Slice castToVarchar(@SqlType(StandardTypes.VARIANT) Variant value)
    {
        return VariantUtil.asVarchar(value);
    }

    @SqlNullable
    @ScalarOperator(CAST)
    @SqlType(StandardTypes.VARCHAR)
    public static Slice castToVarchar(
            @BlockPosition @SqlType(value = StandardTypes.VARIANT, nativeContainerType = Variant.class) VariantBlock block,
            @BlockIndex int position)
    {
        if (block.isShredded()) {
            return castToVarchar(block.getVariant(position));
        }
        return VariantUtil.asVarchar(block.getRawValueSlice(), checkedValueOffset(block, position, VariantUtil::asVarchar));
    }

    @ScalarOperator(CAST)
    @LiteralParameters("x")
    @SqlType(StandardTypes.VARIANT)
    public static Variant castFromVarchar(@SqlType("varchar(x)") Slice value)
    {
        return Variant.ofString(value);
    }

    @SqlNullable
    @ScalarOperator(CAST)
    @SqlType(StandardTypes.VARBINARY)
    public static Slice castToVarbinary(@SqlType(StandardTypes.VARIANT) Variant value)
    {
        return VariantUtil.asVarbinary(value);
    }

    @SqlNullable
    @ScalarOperator(CAST)
    @SqlType(StandardTypes.VARBINARY)
    public static Slice castToVarbinary(
            @BlockPosition @SqlType(value = StandardTypes.VARIANT, nativeContainerType = Variant.class) VariantBlock block,
            @BlockIndex int position)
    {
        if (block.isShredded()) {
            return castToVarbinary(block.getVariant(position));
        }
        return VariantUtil.asVarbinary(block.getRawValueSlice(), checkedValueOffset(block, position, VariantUtil::asVarbinary));
    }

    @ScalarOperator(CAST)
    @SqlType(StandardTypes.VARIANT)
    public static Variant castFromVarbinary(@SqlType(StandardTypes.VARBINARY) Slice value)
    {
        return Variant.ofBinary(value);
    }

    @SqlNullable
    @ScalarOperator(CAST)
    @SqlType(StandardTypes.DATE)
    public static Long castToDate(@SqlType(StandardTypes.VARIANT) Variant value)
    {
        return VariantUtil.asDate(value);
    }

    @SqlNullable
    @ScalarOperator(CAST)
    @SqlType(StandardTypes.DATE)
    public static Long castToDate(
            @BlockPosition @SqlType(value = StandardTypes.VARIANT, nativeContainerType = Variant.class) VariantBlock block,
            @BlockIndex int position)
    {
        if (block.isShredded()) {
            return castToDate(block.getVariant(position));
        }
        return VariantUtil.asDate(block.getRawValueSlice(), checkedValueOffset(block, position, VariantUtil::asDate));
    }

    @ScalarOperator(CAST)
    @SqlType(StandardTypes.VARIANT)
    public static Variant castFromDate(@SqlType(StandardTypes.DATE) long value)
    {
        return Variant.ofDate(toIntExact(value));
    }

    @SqlNullable
    @ScalarOperator(CAST)
    @SqlType(StandardTypes.UUID)
    public static Slice castToUuid(@SqlType(StandardTypes.VARIANT) Variant value)
    {
        return VariantUtil.asUuid(value);
    }

    @SqlNullable
    @ScalarOperator(CAST)
    @SqlType(StandardTypes.UUID)
    public static Slice castToUuid(
            @BlockPosition @SqlType(value = StandardTypes.VARIANT, nativeContainerType = Variant.class) VariantBlock block,
            @BlockIndex int position)
    {
        if (block.isShredded()) {
            return castToUuid(block.getVariant(position));
        }
        return VariantUtil.asUuid(block.getRawValueSlice(), checkedValueOffset(block, position, VariantUtil::asUuid));
    }

    @ScalarOperator(CAST)
    @SqlType(StandardTypes.VARIANT)
    public static Variant castFromUuid(@SqlType(StandardTypes.UUID) Slice value)
    {
        return Variant.ofUuid(value);
    }

    @SqlNullable
    @ScalarOperator(CAST)
    @SqlType(StandardTypes.JSON)
    public static Json castToJson(@SqlType(StandardTypes.VARIANT) Variant value)
    {
        // asJson renders the variant to canonical JSON text, so wrap it as raw text rather than
        // decoding it as the typed-item encoding.
        return Json.unchecked(VariantUtil.asJson(value));
    }

    @SqlNullable
    @ScalarOperator(CAST)
    @SqlType(StandardTypes.JSON)
    public static Json castToJson(
            @BlockPosition @SqlType(value = StandardTypes.VARIANT, nativeContainerType = Variant.class) VariantBlock block,
            @BlockIndex int position)
    {
        if (block.isShredded()) {
            Variant value = block.getVariant(position);
            checkComplete(value);
            return castToJson(value);
        }
        Slice valueSlice = block.getRawValueSlice();
        int offset = block.getValueOffset(position);
        int length = block.getValueLength(position);
        // Validate top-level value fits in this row before decoding
        VariantDecoder.valueSize(valueSlice, offset, length);
        if (Header.getBasicType(valueSlice.getByte(offset)).isContainer()) {
            // Slice containers to the row boundary so recursive child decoding cannot read into sibling rows
            return Json.unchecked(VariantUtil.asJson(block.getMetadata(position), valueSlice.slice(offset, length), 0));
        }
        // Primitives are already fully bounded by valueSize above and do not recurse
        return Json.unchecked(VariantUtil.asJson(EMPTY_METADATA, valueSlice, offset));
    }

    private static final VariantWriter JSON_VARIANT_WRITER = VariantWriter.create(JsonType.JSON);

    @ScalarOperator(CAST)
    @SqlType(StandardTypes.VARIANT)
    public static Variant castFromJson(@SqlType(StandardTypes.JSON) Json value)
    {
        return JSON_VARIANT_WRITER.write(value);
    }

    @ScalarOperator(CAST)
    public static final class VariantToTimeCast
    {
        private VariantToTimeCast() {}

        @LiteralParameters("p")
        @SqlNullable
        @SqlType("time(p)")
        public static Long castToTime(@LiteralParameter("p") int precision, @SqlType(StandardTypes.VARIANT) Variant value)
        {
            return VariantUtil.asTime(value, precision);
        }

        @LiteralParameters("p")
        @SqlNullable
        @SqlType("time(p)")
        public static Long castToTime(
                @LiteralParameter("p") int precision,
                @BlockPosition @SqlType(value = StandardTypes.VARIANT, nativeContainerType = Variant.class) VariantBlock block,
                @BlockIndex int position)
        {
            if (block.isShredded()) {
                return castToTime(precision, block.getVariant(position));
            }
            return VariantUtil.asTime(block.getRawValueSlice(), checkedValueOffset(block, position, precision, VariantUtil::asTime), precision);
        }
    }

    @ScalarOperator(CAST)
    public static final class VariantFromTimeCast
    {
        private VariantFromTimeCast() {}

        @LiteralParameters("p")
        @SqlType(StandardTypes.VARIANT)
        public static Variant castFromTime(@LiteralParameter("p") long precision, @SqlType("time(p)") long epochPicos)
        {
            return Variant.ofTimeMicrosNtz(epochPicos / 1_000_000L);
        }
    }

    @ScalarOperator(CAST)
    public static final class VariantToTimestampCast
    {
        private VariantToTimestampCast() {}

        @LiteralParameters("p")
        @SqlNullable
        @SqlType("timestamp(p)")
        public static Long castToShortTimestamp(@LiteralParameter("p") int precision, @SqlType(StandardTypes.VARIANT) Variant value)
        {
            return VariantUtil.asShortTimestamp(value, precision);
        }

        @LiteralParameters("p")
        @SqlNullable
        @SqlType("timestamp(p)")
        public static Long castToShortTimestamp(
                @LiteralParameter("p") int precision,
                @BlockPosition @SqlType(value = StandardTypes.VARIANT, nativeContainerType = Variant.class) VariantBlock block,
                @BlockIndex int position)
        {
            if (block.isShredded()) {
                return castToShortTimestamp(precision, block.getVariant(position));
            }
            return VariantUtil.asShortTimestamp(block.getRawValueSlice(), checkedValueOffset(block, position, precision, VariantUtil::asShortTimestamp), precision);
        }

        @LiteralParameters("p")
        @SqlNullable
        @SqlType("timestamp(p)")
        public static LongTimestamp castToLongTimestamp(@LiteralParameter("p") int precision, @SqlType(StandardTypes.VARIANT) Variant value)
        {
            return VariantUtil.asLongTimestamp(value, precision);
        }

        @LiteralParameters("p")
        @SqlNullable
        @SqlType("timestamp(p)")
        public static LongTimestamp castToLongTimestamp(
                @LiteralParameter("p") int precision,
                @BlockPosition @SqlType(value = StandardTypes.VARIANT, nativeContainerType = Variant.class) VariantBlock block,
                @BlockIndex int position)
        {
            if (block.isShredded()) {
                return castToLongTimestamp(precision, block.getVariant(position));
            }
            return VariantUtil.asLongTimestamp(block.getRawValueSlice(), checkedValueOffset(block, position, precision, VariantUtil::asLongTimestamp), precision);
        }
    }

    @ScalarOperator(CAST)
    public static final class VariantFromTimestampCast
    {
        private VariantFromTimestampCast() {}

        @LiteralParameters("p")
        @SqlType(StandardTypes.VARIANT)
        public static Variant castFromTimestamp(@LiteralParameter("p") long precision, @SqlType("timestamp(p)") long epochMicros)
        {
            return Variant.ofTimestampMicrosNtz(epochMicros);
        }

        @LiteralParameters("p")
        @SqlType(StandardTypes.VARIANT)
        public static Variant castFromTimestamp(@LiteralParameter("p") long precision, @SqlType("timestamp(p)") LongTimestamp timestamp)
        {
            return VariantUtil.fromLongTimestamp(timestamp);
        }
    }

    @ScalarOperator(CAST)
    public static final class VariantToTimestampWithTimeZoneCasts
    {
        private VariantToTimestampWithTimeZoneCasts() {}

        @LiteralParameters("p")
        @SqlNullable
        @SqlType("timestamp(p) with time zone")
        public static Long castToShortTimestampWithTimeZone(@LiteralParameter("p") int precision, @SqlType(StandardTypes.VARIANT) Variant variant)
        {
            return VariantUtil.asShortTimestampWithTimeZone(variant, precision);
        }

        @LiteralParameters("p")
        @SqlNullable
        @SqlType("timestamp(p) with time zone")
        public static Long castToShortTimestampWithTimeZone(
                @LiteralParameter("p") int precision,
                @BlockPosition @SqlType(value = StandardTypes.VARIANT, nativeContainerType = Variant.class) VariantBlock block,
                @BlockIndex int position)
        {
            if (block.isShredded()) {
                return castToShortTimestampWithTimeZone(precision, block.getVariant(position));
            }
            return VariantUtil.asShortTimestampWithTimeZone(block.getRawValueSlice(), checkedValueOffset(block, position, precision, VariantUtil::asShortTimestampWithTimeZone), precision);
        }

        @LiteralParameters("p")
        @SqlNullable
        @SqlType("timestamp(p) with time zone")
        public static LongTimestampWithTimeZone castToLongTimestampWithTimeZone(@LiteralParameter("p") int precision, @SqlType(StandardTypes.VARIANT) Variant variant)
        {
            return VariantUtil.asLongTimestampWithTimeZone(variant, precision);
        }

        @LiteralParameters("p")
        @SqlNullable
        @SqlType("timestamp(p) with time zone")
        public static LongTimestampWithTimeZone castToLongTimestampWithTimeZone(
                @LiteralParameter("p") int precision,
                @BlockPosition @SqlType(value = StandardTypes.VARIANT, nativeContainerType = Variant.class) VariantBlock block,
                @BlockIndex int position)
        {
            if (block.isShredded()) {
                return castToLongTimestampWithTimeZone(precision, block.getVariant(position));
            }
            return VariantUtil.asLongTimestampWithTimeZone(block.getRawValueSlice(), checkedValueOffset(block, position, precision, VariantUtil::asLongTimestampWithTimeZone), precision);
        }
    }

    @ScalarOperator(CAST)
    public static final class VariantFromTimestampWithTimeZoneCasts
    {
        private VariantFromTimestampWithTimeZoneCasts() {}

        @LiteralParameters("p")
        @SqlType(StandardTypes.VARIANT)
        public static Variant castFromTimestampWithTimeZone(@LiteralParameter("p") long precision, @SqlType("timestamp(p) with time zone") long packedEpochMillis)
        {
            long epochMillis = unpackMillisUtc(packedEpochMillis);
            return Variant.ofTimestampMicrosUtc(multiplyExact(epochMillis, 1_000L));
        }

        @LiteralParameters("p")
        @SqlType(StandardTypes.VARIANT)
        public static Variant castFromTimestampWithTimeZone(@LiteralParameter("p") int precision, @SqlType("timestamp(p) with time zone") LongTimestampWithTimeZone timestamp)
        {
            return VariantUtil.fromLongTimestampWithTimeZone(precision, timestamp);
        }
    }
}
