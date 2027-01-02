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

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.TrinoException;
import io.trino.spi.variant.Header.PrimitiveType;
import org.apache.iceberg.variants.PhysicalType;
import org.apache.iceberg.variants.ValueArray;
import org.apache.iceberg.variants.VariantArray;
import org.apache.iceberg.variants.VariantMetadata;
import org.apache.iceberg.variants.VariantObject;
import org.apache.iceberg.variants.VariantValue;
import org.apache.iceberg.variants.Variants;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.ToIntFunction;
import java.util.stream.IntStream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.variant.Header.arrayFieldOffsetSize;
import static io.trino.spi.variant.Header.arrayHeader;
import static io.trino.spi.variant.Header.arrayIsLarge;
import static io.trino.spi.variant.Header.metadataHeader;
import static io.trino.spi.variant.Header.objectFieldIdSize;
import static io.trino.spi.variant.Header.objectFieldOffsetSize;
import static io.trino.spi.variant.Header.objectHeader;
import static io.trino.spi.variant.Header.objectIsLarge;
import static io.trino.spi.variant.Header.primitiveHeader;
import static io.trino.spi.variant.Header.shortStringHeader;
import static io.trino.spi.variant.Metadata.EMPTY_METADATA;
import static io.trino.spi.variant.Variant.MAX_NESTING_DEPTH;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DECIMAL16_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DECIMAL4_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DECIMAL8_SIZE;
import static io.trino.spi.variant.VariantEncoder.encodeArrayHeading;
import static io.trino.spi.variant.VariantEncoder.encodeDecimal16;
import static io.trino.spi.variant.VariantEncoder.encodeDecimal4;
import static io.trino.spi.variant.VariantEncoder.encodeDecimal8;
import static io.trino.spi.variant.VariantEncoder.encodeObject;
import static io.trino.spi.variant.VariantEncoder.encodeObjectHeading;
import static io.trino.spi.variant.VariantEncoder.encodedArraySize;
import static io.trino.spi.variant.VariantEncoder.encodedObjectSize;
import static io.trino.spi.variant.VariantUtils.checkArgument;
import static io.trino.spi.variant.VariantUtils.getOffsetSize;
import static io.trino.spi.variant.VariantUtils.verify;
import static io.trino.spi.variant.VariantUtils.writeOffset;
import static java.lang.Math.toIntExact;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestVariant
{
    private static final VariantMetadata ICEBERG_EMPTY_METADATA = Variants.metadata(EMPTY_METADATA.toSlice().toByteBuffer().order(ByteOrder.LITTLE_ENDIAN));

    @Test
    void testNullVariant()
    {
        assertPrimitiveEncoding(
                1,
                null,
                _ -> Variant.NULL_VALUE,
                variant -> {
                    assertThat(variant.isNull()).isTrue();
                    return null;
                },
                (_, variant, offset) -> VariantEncoder.encodeNull(variant, offset),
                serializeIcebergVariant(Variants.ofNull()));
    }

    @Test
    void testBoolean()
    {
        assertPrimitiveEncoding(
                1,
                true,
                Variant::ofBoolean,
                Variant::getBoolean,
                VariantEncoder::encodeBoolean,
                serializeIcebergVariant(Variants.of(true)));
        assertPrimitiveEncoding(
                1,
                false,
                Variant::ofBoolean,
                Variant::getBoolean,
                VariantEncoder::encodeBoolean,
                serializeIcebergVariant(Variants.of(false)));

        assertThat(Variant.ofBoolean(true)).isNotEqualTo(Variant.ofBoolean(false));
        assertThat(Variant.ofBoolean(true).longHashCode()).isNotEqualTo(Variant.ofBoolean(false).longHashCode());
    }

    @Test
    void testByte()
    {
        for (byte value : new byte[] {Byte.MIN_VALUE, -42, -1, 0, 42, 1, Byte.MAX_VALUE}) {
            assertPrimitiveEncoding(
                    2,
                    value,
                    Variant::ofByte,
                    Variant::getByte,
                    VariantEncoder::encodeByte,
                    serializeIcebergVariant(Variants.of(value)));

            assertEqualAndSameHash(Variant.ofByte(value), Variant.ofByte(value));
            assertEqualAndSameHash(Variant.ofByte(value), Variant.ofShort(value));
            assertEqualAndSameHash(Variant.ofByte(value), Variant.ofInt(value));
            assertEqualAndSameHash(Variant.ofByte(value), Variant.ofLong(value));
            assertEqualAndSameHash(Variant.ofByte(value), BigDecimal.valueOf(value));
        }
        assertThat(Variant.ofByte((byte) 0x12)).isNotEqualTo(Variant.ofByte((byte) 0x34));
        assertThat(Variant.ofByte((byte) 0x12).longHashCode()).isNotEqualTo(Variant.ofByte((byte) 0x34).longHashCode());
    }

    @Test
    void testShort()
    {
        for (short value : new short[] {Short.MIN_VALUE, Byte.MIN_VALUE, -42, -1, 0, 42, 1, Byte.MAX_VALUE, Short.MAX_VALUE}) {
            assertPrimitiveEncoding(
                    3,
                    value,
                    Variant::ofShort,
                    Variant::getShort,
                    VariantEncoder::encodeShort,
                    serializeIcebergVariant(Variants.of(value)));

            if ((byte) value == value) {
                assertEqualAndSameHash(Variant.ofShort(value), Variant.ofByte((byte) value));
            }
            else {
                assertNotEqualAndDifferentHash(Variant.ofShort(value), Variant.ofByte((byte) value));
            }
            assertEqualAndSameHash(Variant.ofShort(value), Variant.ofShort(value));
            assertEqualAndSameHash(Variant.ofShort(value), Variant.ofInt(value));
            assertEqualAndSameHash(Variant.ofShort(value), Variant.ofLong(value));
            assertEqualAndSameHash(Variant.ofShort(value), BigDecimal.valueOf(value));
        }

        assertThat(Variant.ofShort((short) 0x1234)).isNotEqualTo(Variant.ofShort((short) 0x5678));
        assertThat(Variant.ofShort((short) 0x1234).longHashCode()).isNotEqualTo(Variant.ofShort((short) 0x5678).longHashCode());
    }

    @Test
    void testInt()
    {
        for (int value : new int[] {Integer.MIN_VALUE, Short.MIN_VALUE, Byte.MIN_VALUE, -42, -1, 0, 42, 1, Byte.MAX_VALUE, Short.MAX_VALUE, Integer.MAX_VALUE}) {
            assertPrimitiveEncoding(
                    5,
                    value,
                    Variant::ofInt,
                    Variant::getInt,
                    VariantEncoder::encodeInt,
                    serializeIcebergVariant(Variants.of(value)));

            if ((byte) value == value) {
                assertEqualAndSameHash(Variant.ofInt(value), Variant.ofByte((byte) value));
            }
            else {
                assertNotEqualAndDifferentHash(Variant.ofInt(value), Variant.ofByte((byte) value));
            }
            if ((short) value == value) {
                assertEqualAndSameHash(Variant.ofInt(value), Variant.ofShort((short) value));
            }
            else {
                assertNotEqualAndDifferentHash(Variant.ofInt(value), Variant.ofShort((short) value));
            }
            assertEqualAndSameHash(Variant.ofInt(value), Variant.ofInt(value));
            assertEqualAndSameHash(Variant.ofInt(value), Variant.ofLong(value));
            assertEqualAndSameHash(Variant.ofInt(value), BigDecimal.valueOf(value));
        }

        assertThat(Variant.ofInt(0x12345678)).isNotEqualTo(Variant.ofInt(0x9ABCDEF0));
        assertThat(Variant.ofInt(0x12345678).longHashCode()).isNotEqualTo(Variant.ofInt(0x9ABCDEF0).longHashCode());
    }

    @Test
    void testLong()
    {
        assertPrimitiveEncoding(
                9,
                0x11223344_55667788L,
                Variant::ofLong,
                Variant::getLong,
                VariantEncoder::encodeLong,
                serializeIcebergVariant(Variants.of(0x11223344_55667788L)));

        for (long value : new long[] {
                Long.MIN_VALUE,
                Integer.MIN_VALUE,
                Short.MIN_VALUE,
                Byte.MIN_VALUE,
                42L,
                -1L,
                0L,
                -42L,
                1L,
                Byte.MAX_VALUE,
                Short.MAX_VALUE,
                Integer.MAX_VALUE,
                Long.MAX_VALUE,
        }) {
            assertPrimitiveEncoding(
                    9,
                    value,
                    Variant::ofLong,
                    Variant::getLong,
                    VariantEncoder::encodeLong,
                    serializeIcebergVariant(Variants.of(value)));

            if ((byte) value == value) {
                assertEqualAndSameHash(Variant.ofLong(value), Variant.ofByte((byte) value));
            }
            else {
                assertNotEqualAndDifferentHash(Variant.ofLong(value), Variant.ofByte((byte) value));
            }
            if ((short) value == value) {
                assertEqualAndSameHash(Variant.ofLong(value), Variant.ofShort((short) value));
            }
            else {
                assertNotEqualAndDifferentHash(Variant.ofLong(value), Variant.ofShort((short) value));
            }
            if ((int) value == value) {
                assertEqualAndSameHash(Variant.ofLong(value), Variant.ofInt((int) value));
            }
            else {
                assertNotEqualAndDifferentHash(Variant.ofLong(value), Variant.ofInt((int) value));
            }
            assertEqualAndSameHash(Variant.ofLong(value), Variant.ofLong(value));
            assertEqualAndSameHash(Variant.ofLong(value), BigDecimal.valueOf(value));
        }

        assertThat(Variant.ofLong(0x12345678_9ABCDEF0L)).isNotEqualTo(Variant.ofLong(42));
        assertThat(Variant.ofLong(0x12345678_9ABCDEF0L).longHashCode()).isNotEqualTo(Variant.ofLong(42).longHashCode());
    }

    @Test
    void testFieldRemapperResizesNestedObjectWhenGlobalFieldIdWidthStaysWide()
    {
        List<Slice> fieldNames = new ArrayList<>();
        List<Slice> arrayElements = new ArrayList<>();
        for (int fieldId = 0; fieldId < 256; fieldId++) {
            fieldNames.add(utf8Slice("m%03d".formatted(fieldId)));
            arrayElements.add(encodeObjectWithSortedFields(List.of(new ObjectField(fieldId, Variant.ofInt(fieldId)))));
        }
        fieldNames.add(utf8Slice("a0"));
        fieldNames.add(utf8Slice("a1"));
        arrayElements.add(encodeObjectWithSortedFields(List.of(
                new ObjectField(256, Variant.ofInt(10_000)),
                new ObjectField(257, Variant.ofInt(20_000)))));

        Metadata metadata = Metadata.of(fieldNames);
        Slice arrayData = Slices.allocate(encodedArraySize(arrayElements.size(), arrayElements.stream().mapToInt(Slice::length).sum()));
        assertThat(VariantEncoder.encodeArray(arrayElements, arrayData, 0)).isEqualTo(arrayData.length());

        Variant variant = Variant.from(metadata, arrayData);
        Metadata.Builder metadataBuilder = Metadata.builder();
        VariantFieldRemapper remapper = VariantFieldRemapper.create(variant, metadataBuilder);
        Metadata.Builder.SortedMetadata sortedMetadata = metadataBuilder.buildSorted();
        remapper.finalize(sortedMetadata.sortedFieldIdMapping());

        Slice remappedData = Slices.allocate(remapper.size());
        assertThat(remapper.write(remappedData, 0)).isEqualTo(remappedData.length());

        Variant remapped = Variant.from(sortedMetadata.metadata(), remappedData);
        assertThat(remapped.getArrayLength()).isEqualTo(arrayElements.size());

        Variant specialObject = remapped.getArrayElement(arrayElements.size() - 1);
        assertThat(specialObject.getObjectField(utf8Slice("a0"))).hasValueSatisfying(value -> assertThat(value.getInt()).isEqualTo(10_000));
        assertThat(specialObject.getObjectField(utf8Slice("a1"))).hasValueSatisfying(value -> assertThat(value.getInt()).isEqualTo(20_000));
    }

    @Test
    void testToObjectNestingDepthLimit()
    {
        Slice nullValue = Variant.NULL_VALUE.data();
        assertThat(Variant.from(EMPTY_METADATA, nestedArrays(nullValue, MAX_NESTING_DEPTH)).toObject()).isInstanceOf(List.class);
        assertNestingDepthExceeded(() -> Variant.from(EMPTY_METADATA, nestedArrays(nullValue, MAX_NESTING_DEPTH + 1)).toObject());

        Metadata metadata = Metadata.of(List.of(utf8Slice("a")));
        assertThat(Variant.from(metadata, nestedObjects(nullValue, MAX_NESTING_DEPTH)).toObject()).isInstanceOf(Map.class);
        assertNestingDepthExceeded(() -> Variant.from(metadata, nestedObjects(nullValue, MAX_NESTING_DEPTH + 1)).toObject());
    }

    @Test
    void testFieldRemapperNestingDepthLimit()
    {
        Slice nullValue = Variant.NULL_VALUE.data();

        // The limit applies whether the dictionary is empty, holds a name the value does not use,
        // or holds only names found before the deepest value
        Metadata metadata = Metadata.of(List.of(utf8Slice("a")));
        Slice object = encodeObjectWithSortedFields(List.of(new ObjectField(0, Variant.ofInt(1))));
        List<Variant> deepest = List.of(
                Variant.from(EMPTY_METADATA, nestedArrays(nullValue, MAX_NESTING_DEPTH)),
                Variant.from(metadata, nestedArrays(nullValue, MAX_NESTING_DEPTH)),
                Variant.from(metadata, arrayOf(object, nestedArrays(nullValue, MAX_NESTING_DEPTH - 1))));
        for (Variant variant : deepest) {
            assertThat(remapFields(variant).toObject()).isEqualTo(variant.toObject());
        }
        List<Variant> tooDeep = List.of(
                Variant.from(EMPTY_METADATA, nestedArrays(nullValue, MAX_NESTING_DEPTH + 1)),
                Variant.from(metadata, nestedArrays(nullValue, MAX_NESTING_DEPTH + 1)),
                Variant.from(metadata, arrayOf(object, nestedArrays(nullValue, MAX_NESTING_DEPTH))));
        for (Variant variant : tooDeep) {
            assertNestingDepthExceeded(() -> VariantFieldRemapper.create(variant, Metadata.builder()));
        }

        // Composing a value counts the containers it is placed in, including for a value that appears again deeper
        Variant deepestElement = Variant.from(EMPTY_METADATA, nestedArrays(nullValue, MAX_NESTING_DEPTH - 1));
        assertThat(Variant.ofArray(List.of(deepestElement)).toObject()).isEqualTo(List.of(deepestElement.toObject()));
        Variant tooDeepElement = Variant.from(EMPTY_METADATA, nestedArrays(nullValue, MAX_NESTING_DEPTH));
        assertNestingDepthExceeded(() -> Variant.ofArray(List.of(tooDeepElement)));
        assertNestingDepthExceeded(() -> Variant.ofObject(Map.of(utf8Slice("a"), tooDeepElement)));
        assertNestingDepthExceeded(() -> Variant.fromObject(List.of(deepestElement, List.of(deepestElement))));

        // Array elements can share one encoded value
        Variant sharedElements = Variant.from(EMPTY_METADATA, sharedElementArrays(Variant.ofString("a".repeat(5000)).data(), 64));
        assertThat(VariantFieldRemapper.create(sharedElements, Metadata.builder()).size()).isEqualTo(sharedElements.data().length());

        // Arrays whose headers overlap: each starts inside the offset list of the one before, and every offset list ends at the same byte
        int arrays = 1000;
        int arraysStart = 5 + (arrays + 1) * 4;
        int offsetsEnd = arraysStart + arrays * 6 + 1;
        ByteBuffer overlapping = ByteBuffer.allocate(offsetsEnd + 256).order(ByteOrder.LITTLE_ENDIAN);
        overlapping.put(arrayHeader(4, true)).putInt(arrays);
        for (int i = 0; i < arrays; i++) {
            overlapping.putInt(i * 6);
        }
        overlapping.putInt(overlapping.capacity() - arraysStart);
        for (int i = 0; i < arrays; i++) {
            overlapping.put(arrayHeader(1, true)).putInt(offsetsEnd - arraysStart - i * 6 - 5).put((byte) 0);
        }
        overlapping.put(offsetsEnd, (byte) 0xFF);
        assertThatThrownBy(() -> VariantFieldRemapper.create(Variant.from(EMPTY_METADATA, wrappedBuffer(overlapping.array())), Metadata.builder()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Corrupt variant: containers overlap");
    }

    private static void assertNestingDepthExceeded(ThrowingCallable callable)
    {
        assertThatThrownBy(callable)
                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(INVALID_FUNCTION_ARGUMENT.toErrorCode()))
                .hasMessage("VARIANT nesting depth exceeds 1000");
    }

    private static Slice nestedArrays(Slice element, int depth)
    {
        Slice value = element;
        for (int i = 0; i < depth; i++) {
            value = arrayOf(value);
        }
        return value;
    }

    // Two-element arrays whose elements both start at the same value
    private static Slice sharedElementArrays(Slice element, int depth)
    {
        Slice value = element;
        for (int i = 0; i < depth; i++) {
            Slice array = Slices.allocate(14 + value.length());
            array.setByte(0, arrayHeader(4, false));
            array.setByte(1, 2);
            array.setInt(2, 0);
            array.setInt(6, 0);
            array.setInt(10, value.length());
            array.setBytes(14, value);
            value = array;
        }
        return value;
    }

    // Single-field objects whose field id is 0
    private static Slice nestedObjects(Slice element, int depth)
    {
        Slice value = element;
        for (int i = 0; i < depth; i++) {
            value = encodeObjectWithSortedFields(List.of(new ObjectField(0, value)));
        }
        return value;
    }

    private static Slice arrayOf(Slice... elements)
    {
        List<Slice> elementList = List.of(elements);
        Slice array = Slices.allocate(encodedArraySize(elementList.size(), elementList.stream().mapToInt(Slice::length).sum()));
        VariantEncoder.encodeArray(elementList, array, 0);
        return array;
    }

    private static Variant remapFields(Variant variant)
    {
        Metadata.Builder metadataBuilder = Metadata.builder();
        VariantFieldRemapper remapper = VariantFieldRemapper.create(variant, metadataBuilder);
        Metadata.Builder.SortedMetadata sortedMetadata = metadataBuilder.buildSorted();
        remapper.finalize(sortedMetadata.sortedFieldIdMapping());
        Slice data = Slices.allocate(remapper.size());
        remapper.write(data, 0);
        return Variant.from(sortedMetadata.metadata(), data);
    }

    @Test
    void testDecimal()
    {
        for (String string : List.of("0", "1", "-1", "123456789", "123456700", "-123456789", "-123456700")) {
            BigInteger unscaled = new BigInteger(string);
            for (int scale = 0; scale <= 9; scale++) {
                BigDecimal decimal4 = new BigDecimal(unscaled, scale);
                assertPrimitiveEncoding(
                        6,
                        decimal4,
                        Variant::ofDecimal,
                        Variant::getDecimal,
                        (BigDecimal value, Slice variant, int offset) -> encodeDecimal4(value.unscaledValue().intValueExact(), value.scale(), variant, offset),
                        serializeIcebergVariant(Variants.of(decimal4)));
                assertEqualAndSameHash(Variant.ofDecimal(decimal4), decimal4);
                BigDecimal stripTrailingZeros = decimal4.stripTrailingZeros();
                if (stripTrailingZeros.scale() < 0) {
                    stripTrailingZeros = stripTrailingZeros.setScale(0, RoundingMode.UNNECESSARY);
                }
                if (decimal4.scale() != stripTrailingZeros.scale()) {
                    assertEqualAndSameHash(Variant.ofDecimal(decimal4), stripTrailingZeros);
                }
            }
        }

        for (String string : List.of("1234567890", "123456789012345678", "123456789012345600", "-1234567890", "-123456789012345678", "-123456789012345600")) {
            BigInteger unscaled = new BigInteger(string);
            for (int scale = 0; scale <= 18; scale++) {
                BigDecimal decimal8 = new BigDecimal(unscaled, scale);
                assertPrimitiveEncoding(
                        10,
                        decimal8,
                        Variant::ofDecimal,
                        Variant::getDecimal,
                        (BigDecimal decimal, Slice slice, int offset) -> encodeDecimal8(decimal.unscaledValue().longValueExact(), decimal.scale(), slice, offset),
                        serializeIcebergVariant(Variants.of(decimal8)));
                assertEqualAndSameHash(Variant.ofDecimal(decimal8), decimal8);
                BigDecimal stripTrailingZeros = decimal8.stripTrailingZeros();
                if (stripTrailingZeros.scale() < 0) {
                    stripTrailingZeros = stripTrailingZeros.setScale(0, RoundingMode.UNNECESSARY);
                }
                if (decimal8.scale() != stripTrailingZeros.scale()) {
                    assertEqualAndSameHash(Variant.ofDecimal(decimal8), stripTrailingZeros);
                }
            }
        }

        for (String string : List.of(
                "1234567890123456789",
                "12345678901234567890123456789012345678",
                "12345678901234567890123456789012345600",
                "-1234567890123456789",
                "-12345678901234567890123456789012345678",
                "-12345678901234567890123456789012345600",
                "18446744073709551616",
                "9223372036854775808",
                "-9223372036854775809")) {
            BigInteger unscaled = new BigInteger(string);
            for (int scale = 0; scale <= 38; scale++) {
                BigDecimal decimal16 = new BigDecimal(unscaled, scale);
                assertPrimitiveEncoding(
                        18,
                        decimal16,
                        Variant::ofDecimal,
                        Variant::getDecimal,
                        (BigDecimal decimal, Slice slice, int offset) -> encodeDecimal16(decimal16.unscaledValue(), decimal.scale(), slice, offset),
                        serializeIcebergVariant(Variants.of(decimal16)));
                assertEqualAndSameHash(Variant.ofDecimal(decimal16), decimal16);
                BigDecimal stripTrailingZeros = decimal16.stripTrailingZeros();
                if (stripTrailingZeros.scale() < 0) {
                    stripTrailingZeros = stripTrailingZeros.setScale(0, RoundingMode.UNNECESSARY);
                }
                if (decimal16.scale() != stripTrailingZeros.scale()) {
                    assertEqualAndSameHash(Variant.ofDecimal(decimal16), stripTrailingZeros);
                }
            }
        }

        assertNotEqualAndDifferentHash(Variant.ofDecimal(new BigDecimal("1")), new BigDecimal("1e-18"));
        assertNotEqualAndDifferentHash(Variant.ofDecimal(new BigDecimal("1")), new BigDecimal("2e-19"));

        assertEqualAndSameHash(Variant.ofDecimal(new BigDecimal("1")), new BigDecimal("1.00"));
        assertEqualAndSameHash(Variant.ofDecimal(new BigDecimal("0")), new BigDecimal("0.00"));

        assertNotEqualAndDifferentHash(Variant.ofDecimal(new BigDecimal("123.45")), new BigDecimal("678.9"));
        assertNotEqualAndDifferentHash(Variant.ofDecimal(new BigDecimal("123.45")), new BigDecimal("678.90"));
        assertNotEqualAndDifferentHash(Variant.ofDecimal(new BigDecimal("123.45")), new BigDecimal("678.900"));

        assertThat(Variant.ofDecimal(new BigDecimal("1e-19"))).isNotEqualTo(Variant.ofDecimal(new BigDecimal("0")));

        // negative scale
        assertThat(Variant.ofDecimal(new BigDecimal("1E+3")).getDecimal()).isEqualTo(new BigDecimal("1000"));
        assertThat(Variant.ofDecimal(new BigDecimal("-12E+20")).getDecimal()).isEqualTo(new BigDecimal("-1200000000000000000000"));
        assertThat(Variant.fromObject(new BigDecimal("1E+3")).getDecimal()).isEqualTo(new BigDecimal("1000"));
        assertEqualAndSameHash(Variant.ofDecimal(new BigDecimal("1E+3")), new BigDecimal("1000"));
        assertThat(Variant.ofDecimal(new BigDecimal("1E+37")).getDecimal()).isEqualTo(new BigDecimal("1E+37").setScale(0));
        assertThatThrownBy(() -> Variant.ofDecimal(new BigDecimal("1E+38")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testFloat()
    {
        for (float value : new float[] {0.0f, -0.0f, 1.0f, -1.0f, 3.14f, -3.14f, Float.MAX_VALUE, Float.MIN_VALUE, Float.MIN_NORMAL, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY}) {
            assertPrimitiveEncoding(
                    5,
                    value,
                    Variant::ofFloat,
                    Variant::getFloat,
                    VariantEncoder::encodeFloat,
                    serializeIcebergVariant(Variants.of(value)));
        }

        assertEqualAndSameHash(Variant.ofFloat(0.0f), Variant.ofFloat(-0.0f));

        assertNotEqualAndDifferentHash(Variant.ofFloat(1.2345f), Variant.ofFloat(6.7890f));

        assertThat(Variant.ofFloat(Float.NaN)).isNotEqualTo(Variant.ofFloat(Float.NaN));
        assertThat(Variant.ofFloat(Float.NaN).longHashCode()).isEqualTo(Variant.ofFloat(Float.NaN).longHashCode());
    }

    @Test
    void testDouble()
    {
        for (double value : new double[] {0.0, -0.0, 1.0, -1.0, Math.PI, -Math.PI, Double.MAX_VALUE, Double.MIN_VALUE, Double.MIN_NORMAL, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY}) {
            assertPrimitiveEncoding(
                    9,
                    value,
                    Variant::ofDouble,
                    Variant::getDouble,
                    VariantEncoder::encodeDouble,
                    serializeIcebergVariant(Variants.of(value)));
        }

        assertEqualAndSameHash(Variant.ofDouble(0.0), Variant.ofDouble(-0.0));

        assertNotEqualAndDifferentHash(Variant.ofDouble(1.2345), Variant.ofDouble(6.7890));

        assertThat(Variant.ofDouble(Double.NaN)).isNotEqualTo(Variant.ofDouble(Double.NaN));
        assertThat(Variant.ofDouble(Double.NaN).longHashCode()).isEqualTo(Variant.ofDouble(Double.NaN).longHashCode());
    }

    @Test
    void testDate()
    {
        for (int date : List.of(0, 1, -1, 36525, -36525, 20000, -20000, Integer.MAX_VALUE, Integer.MIN_VALUE)) {
            assertPrimitiveEncoding(
                    5,
                    toIntExact(date),
                    Variant::ofDate,
                    Variant::getDate,
                    VariantEncoder::encodeDate,
                    serializeIcebergVariant(Variants.ofDate(date)));
            assertPrimitiveEncoding(
                    5,
                    LocalDate.ofEpochDay(date),
                    Variant::ofDate,
                    Variant::getLocalDate,
                    VariantEncoder::encodeDate,
                    serializeIcebergVariant(Variants.ofDate(date)));
        }

        assertThat(Variant.ofDate(1000)).isNotEqualTo(Variant.ofDate(2000));
        assertThat(Variant.ofDate(1000).longHashCode()).isNotEqualTo(Variant.ofDate(2000).longHashCode());
    }

    @Test
    void testTimeMicros()
    {
        for (long micros : List.of(0L, 1L, 86399999999L)) {
            assertPrimitiveEncoding(
                    9,
                    micros,
                    Variant::ofTimeMicrosNtz,
                    Variant::getTimeMicros,
                    VariantEncoder::encodeTimeMicrosNtz,
                    serializeIcebergVariant(Variants.ofTime(micros)));
            assertPrimitiveEncoding(
                    9,
                    LocalTime.ofNanoOfDay(micros * 1_000L),
                    Variant::ofTimeMicrosNtz,
                    Variant::getLocalTime,
                    VariantEncoder::encodeTimeMicrosNtz,
                    serializeIcebergVariant(Variants.ofTime(micros)));
        }

        assertNotEqualAndDifferentHash(Variant.ofTimeMicrosNtz(86399999999L), Variant.ofTimeMicrosNtz(42L));
    }

    @Test
    void testTimestampMicros()
    {
        for (long micros : List.of(0L, 1L, -1L, 1625079045123456L, -1625079045123456L, Long.MAX_VALUE, Long.MIN_VALUE)) {
            long seconds = Math.floorDiv(micros, 1_000_000);
            int nanoOfSecond = toIntExact(Math.floorMod(micros, 1_000_000) * 1_000L);

            assertPrimitiveEncoding(
                    9,
                    micros,
                    Variant::ofTimestampMicrosUtc,
                    Variant::getTimestampMicros,
                    VariantEncoder::encodeTimestampMicrosUtc,
                    serializeIcebergVariant(Variants.ofTimestamptz(micros)));
            assertPrimitiveEncoding(
                    9,
                    Instant.ofEpochSecond(seconds, nanoOfSecond),
                    Variant::ofTimestampMicrosUtc,
                    Variant::getInstant,
                    VariantEncoder::encodeTimestampMicrosUtc,
                    serializeIcebergVariant(Variants.ofTimestamptz(micros)));

            assertPrimitiveEncoding(
                    9,
                    micros,
                    Variant::ofTimestampMicrosNtz,
                    Variant::getTimestampMicros,
                    VariantEncoder::encodeTimestampMicrosNtz,
                    serializeIcebergVariant(Variants.ofTimestampntz(micros)));
            assertPrimitiveEncoding(
                    9,
                    LocalDateTime.ofEpochSecond(seconds, nanoOfSecond, ZoneOffset.UTC),
                    Variant::ofTimestampMicrosNtz,
                    Variant::getLocalDateTime,
                    VariantEncoder::encodeTimestampMicrosNtz,
                    serializeIcebergVariant(Variants.ofTimestampntz(micros)));
        }

        assertThat(Variant.ofTimestampMicrosUtc(1625079045123456L)).isNotEqualTo(Variant.ofTimestampMicrosUtc(1625079045123457L));
        assertThat(Variant.ofTimestampMicrosUtc(1625079045123456L).longHashCode()).isNotEqualTo(Variant.ofTimestampMicrosUtc(1625079045123457L).longHashCode());

        assertThat(Variant.ofTimestampMicrosNtz(1625079045123456L)).isNotEqualTo(Variant.ofTimestampMicrosNtz(1625079045123457L));
        assertThat(Variant.ofTimestampMicrosNtz(1625079045123456L).longHashCode()).isNotEqualTo(Variant.ofTimestampMicrosNtz(1625079045123457L).longHashCode());

        assertThatThrownBy(() -> Variant.ofTimestampMicrosUtc(Instant.MAX))
                .isInstanceOf(ArithmeticException.class);
        assertThatThrownBy(() -> Variant.ofTimestampMicrosUtc(Instant.MIN))
                .isInstanceOf(ArithmeticException.class);
        assertThatThrownBy(() -> Variant.ofTimestampMicrosNtz(LocalDateTime.MAX))
                .isInstanceOf(ArithmeticException.class);
        assertThatThrownBy(() -> Variant.ofTimestampMicrosNtz(LocalDateTime.MIN))
                .isInstanceOf(ArithmeticException.class);
    }

    @Test
    void testTimestampNanosUtc()
    {
        for (long nanos : List.of(0L, 1L, -1L, 1625079045123456L, -1625079045123456L, Long.MAX_VALUE, Long.MIN_VALUE)) {
            long seconds = Math.floorDiv(nanos, 1_000_000_000L);
            int nanoOfSecond = (int) Math.floorMod(nanos, 1_000_000_000L);

            assertPrimitiveEncoding(
                    9,
                    nanos,
                    Variant::ofTimestampNanosUtc,
                    Variant::getTimestampNanos,
                    VariantEncoder::encodeTimestampNanosUtc,
                    serializeIcebergVariant(Variants.ofTimestamptzNanos(nanos)));
            assertPrimitiveEncoding(
                    9,
                    Instant.ofEpochSecond(seconds, nanoOfSecond),
                    Variant::ofTimestampNanosUtc,
                    Variant::getInstant,
                    VariantEncoder::encodeTimestampNanosUtc,
                    serializeIcebergVariant(Variants.ofTimestamptzNanos(nanos)));

            assertPrimitiveEncoding(
                    9,
                    nanos,
                    Variant::ofTimestampNanosNtz,
                    Variant::getTimestampNanos,
                    VariantEncoder::encodeTimestampNanosNtz,
                    serializeIcebergVariant(Variants.ofTimestampntzNanos(nanos)));
            assertPrimitiveEncoding(
                    9,
                    LocalDateTime.ofEpochSecond(seconds, nanoOfSecond, ZoneOffset.UTC),
                    Variant::ofTimestampNanosNtz,
                    Variant::getLocalDateTime,
                    VariantEncoder::encodeTimestampNanosNtz,
                    serializeIcebergVariant(Variants.ofTimestampntzNanos(nanos)));
        }

        assertThat(Variant.ofTimestampNanosUtc(1625079045123456789L)).isNotEqualTo(Variant.ofTimestampNanosUtc(1625079045123456790L));
        assertThat(Variant.ofTimestampNanosUtc(1625079045123456789L).longHashCode()).isNotEqualTo(Variant.ofTimestampNanosUtc(1625079045123456790L).longHashCode());

        assertThat(Variant.ofTimestampNanosNtz(1625079045123456789L)).isNotEqualTo(Variant.ofTimestampNanosNtz(1625079045123456790L));
        assertThat(Variant.ofTimestampNanosNtz(1625079045123456789L).longHashCode()).isNotEqualTo(Variant.ofTimestampNanosNtz(1625079045123456790L).longHashCode());

        assertThatThrownBy(() -> Variant.ofTimestampNanosUtc(Instant.MAX))
                .isInstanceOf(ArithmeticException.class);
        assertThatThrownBy(() -> Variant.ofTimestampNanosUtc(Instant.MIN))
                .isInstanceOf(ArithmeticException.class);
        assertThatThrownBy(() -> Variant.ofTimestampNanosUtc(Instant.parse("9999-12-31T23:59:59Z")))
                .isInstanceOf(ArithmeticException.class);
        assertThatThrownBy(() -> Variant.ofTimestampNanosNtz(LocalDateTime.MAX))
                .isInstanceOf(ArithmeticException.class);
        assertThatThrownBy(() -> Variant.ofTimestampNanosNtz(LocalDateTime.MIN))
                .isInstanceOf(ArithmeticException.class);
        assertThatThrownBy(() -> Variant.ofTimestampNanosNtz(LocalDateTime.parse("9999-12-31T23:59:59")))
                .isInstanceOf(ArithmeticException.class);
    }

    @Test
    void testBinary()
    {
        assertPrimitiveEncoding(
                5,
                Slices.EMPTY_SLICE,
                Variant::ofBinary,
                Variant::getBinary,
                VariantEncoder::encodeBinary,
                serializeIcebergVariant(Variants.of(ByteBuffer.allocate(0))));

        byte[] binaryData = new byte[] {0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09};
        Slice binarySlice = wrappedBuffer(binaryData);

        assertPrimitiveEncoding(
                5 + binaryData.length,
                binarySlice,
                Variant::ofBinary,
                Variant::getBinary,
                VariantEncoder::encodeBinary,
                serializeIcebergVariant(Variants.of(ByteBuffer.wrap(binaryData))));

        assertThat(Variant.ofBinary(wrappedBuffer(new byte[] {0x01, 0x02}))).isNotEqualTo(Variant.ofBinary(wrappedBuffer(new byte[] {0x03, 0x04})));
        assertThat(Variant.ofBinary(wrappedBuffer(new byte[] {0x01, 0x02})).longHashCode()).isNotEqualTo(Variant.ofBinary(wrappedBuffer(new byte[] {0x03, 0x04})).longHashCode());
    }

    @Test
    void testString()
    {
        for (String text : List.of("", "Hello, Iceberg Variants!", "Hello, Iceberg Variants!".repeat(100))) {
            Slice textSlice = utf8Slice(text);
            int expectedSize = text.length() <= 63 ? 1 + textSlice.length() : 5 + textSlice.length();
            assertPrimitiveEncoding(
                    expectedSize,
                    textSlice,
                    Variant::ofString,
                    Variant::getString,
                    VariantEncoder::encodeString,
                    serializeIcebergVariant(Variants.of(text)));
        }

        assertThat(Variant.ofString("Variant A")).isNotEqualTo(Variant.ofString("Variant B"));
        assertThat(Variant.ofString("Variant A").longHashCode()).isNotEqualTo(Variant.ofString("Variant B").longHashCode());
    }

    @Test
    void testUuid()
    {
        String uuidString = "123e4567-e89b-12d3-a456-426614174000";
        UUID uuid = UUID.fromString(uuidString);
        assertPrimitiveEncoding(
                17,
                uuid,
                Variant::ofUuid,
                Variant::getUuid,
                VariantEncoder::encodeUuid,
                serializeIcebergVariant(Variants.ofUUID(uuidString)));

        Slice uuidSlice = Slices.allocate(16);
        uuidSlice.setLong(0, Long.reverseBytes(uuid.getMostSignificantBits()));
        uuidSlice.setLong(8, Long.reverseBytes(uuid.getLeastSignificantBits()));
        assertPrimitiveEncoding(
                17,
                uuidSlice,
                Variant::ofUuid,
                Variant::getUuidSlice,
                VariantEncoder::encodeUuid,
                serializeIcebergVariant(Variants.ofUUID(uuidString)));

        assertThat(Variant.ofUuid(UUID.fromString("123e4567-e89b-12d3-a456-426614174000")))
                .isNotEqualTo(Variant.ofUuid(UUID.fromString("223e4567-e89b-12d3-a456-426614174000")));
    }

    private static <T> void assertPrimitiveEncoding(int dataSize, T value, VariantFactory<T> factory, ValueGetter<T> getter, Encoder<T> encoder, Slice expectedEncoding)
    {
        Variant variant = factory.create(value);
        assertThat(getter.get(variant)).isEqualTo(value);
        // ensure variant equals itself
        assertEqualAndSameHash(variant, variant);

        Slice buffer = Slices.allocate(dataSize);
        assertThat(encoder.encode(value, buffer, 0)).isEqualTo(dataSize);
        assertThat(Variant.from(EMPTY_METADATA, buffer)).isEqualTo(variant);
        assertThat(buffer).isEqualTo(expectedEncoding);

        buffer = Slices.allocate(dataSize + 10);
        assertThat(encoder.encode(value, buffer, 5)).isEqualTo(dataSize);
        assertThat(Variant.from(EMPTY_METADATA, buffer.slice(5, dataSize))).isEqualTo(variant);
        assertThat(buffer.slice(5, dataSize)).isEqualTo(expectedEncoding);
        assertThat(buffer.slice(0, 5)).isEqualTo(Slices.allocate(5));
        assertThat(buffer.slice(5 + dataSize, 5)).isEqualTo(Slices.allocate(5));

        Variant copy = Variant.from(EMPTY_METADATA, buffer.slice(5, dataSize));
        assertEqualAndSameHash(copy, variant);
    }

    @Test
    void testArrayOneOfEach()
    {
        List<Variant> elements = new ArrayList<>();
        ValueArray array = Variants.array();

        elements.add(Variant.ofByte((byte) 0x12));
        array.add(Variants.of((byte) 0x12));
        elements.add(Variant.ofShort((short) 0x3456));
        array.add(Variants.of((short) 0x3456));
        elements.add(Variant.ofInt(0x789ABCDE));
        array.add(Variants.of(0x789ABCDE));
        elements.add(Variant.ofLong(0x1122334455667788L));
        array.add(Variants.of(0x1122334455667788L));
        elements.add(Variant.ofFloat(3.14f));
        array.add(Variants.of(3.14f));
        elements.add(Variant.ofDouble(Math.E));
        array.add(Variants.of(Math.E));
        elements.add(Variant.ofDate(LocalDate.of(2021, 5, 18)));
        array.add(Variants.ofDate(18765));
        elements.add(Variant.ofTimeMicrosNtz(86399999999L));
        array.add(Variants.ofTime(86399999999L));
        elements.add(Variant.ofTimestampMicrosUtc(Instant.ofEpochSecond(1625079045, 123456000)));
        array.add(Variants.ofTimestamptz(1625079045123456L));
        elements.add(Variant.ofTimestampNanosUtc(Instant.ofEpochSecond(1625079045, 123456789)));
        array.add(Variants.ofTimestamptzNanos(1625079045123456789L));
        elements.add(Variant.ofBinary(wrappedBuffer(new byte[] {0x0A, 0x0B, 0x0C})));
        array.add(Variants.of(ByteBuffer.wrap(new byte[] {0x0A, 0x0B, 0x0C})));
        elements.add(Variant.ofString("Iceberg Variants"));
        array.add(Variants.of("Iceberg Variants"));
        elements.add(Variant.ofUuid(UUID.fromString("123e4567-e89b-12d3-a456-426614174000")));
        array.add(Variants.ofUUID("123e4567-e89b-12d3-a456-426614174000"));

        assertArrayEncoding(elements, serializeIcebergVariant(array));
    }

    @Test
    void testArrayOffsetSizes()
    {
        int expectedOffsetSize = 1;
        // it is not possible to run the larger tests in CI due to memory constraints
        for (int size : List.of(0xFF / 9, 0xFFFF / 9 /*, 0xFFFFFF / 9, (0xFFFFFF / 9) + 1*/)) {
            List<Variant> elements = new ArrayList<>(size);
            ValueArray array = Variants.array();
            int totalSize = 0;
            for (int i = 0; i < size; i++) {
                elements.add(Variant.ofLong(i));
                array.add(Variants.of((long) i));
                totalSize += 9;
            }
            assertThat(VariantUtils.getOffsetSize(totalSize)).isEqualTo(expectedOffsetSize);

            assertArrayEncoding(elements, serializeIcebergVariant(array));

            expectedOffsetSize++;
        }
    }

    @Test
    void testReadOffsetSliceInputUnsignedByte()
    {
        assertThat(VariantUtils.readOffset(wrappedBuffer((byte) 0x7F).getInput(), 1)).isEqualTo(0x7F);
        assertThat(VariantUtils.readOffset(wrappedBuffer((byte) 0x80).getInput(), 1)).isEqualTo(0x80);
        assertThat(VariantUtils.readOffset(wrappedBuffer((byte) 0xFF).getInput(), 1)).isEqualTo(0xFF);

        assertThat(VariantUtils.readOffset(wrappedBuffer((byte) 0xFF, (byte) 0x7F).getInput(), 2)).isEqualTo(0x7FFF);
        assertThat(VariantUtils.readOffset(wrappedBuffer((byte) 0x00, (byte) 0x80).getInput(), 2)).isEqualTo(0x8000);
        assertThat(VariantUtils.readOffset(wrappedBuffer((byte) 0xFF, (byte) 0xFF).getInput(), 2)).isEqualTo(0xFFFF);

        assertThat(VariantUtils.readOffset(wrappedBuffer((byte) 0xFF, (byte) 0xFF, (byte) 0x7F).getInput(), 3)).isEqualTo(0x7FFFFF);
        assertThat(VariantUtils.readOffset(wrappedBuffer((byte) 0x00, (byte) 0x00, (byte) 0x80).getInput(), 3)).isEqualTo(0x800000);
        assertThat(VariantUtils.readOffset(wrappedBuffer((byte) 0xFF, (byte) 0xFF, (byte) 0xFF).getInput(), 3)).isEqualTo(0xFFFFFF);
    }

    private static void assertArrayEncoding(List<Variant> elements, Slice expectedEncoding)
    {
        Slice buffer = Slices.allocate(encodedArraySize(elements.size(), elements.stream().mapToInt(element -> element.data().length()).sum()));
        assertThat(VariantEncoder.encodeArray(elements.stream().map(Variant::data).toList(), buffer, 0)).isEqualTo(expectedEncoding.length());

        Variant variant = Variant.from(EMPTY_METADATA, buffer);
        assertThat(Variant.ofArray(elements)).isEqualTo(variant);
        assertThat(Variant.ofArray(elements).data()).isEqualTo(buffer);
        assertThat(Variant.fromObject(elements).toObject()).isEqualTo(variant.toObject());

        assertThat(variant.getArrayLength()).isEqualTo(elements.size());
        assertThat(variant.arrayElements().toList()).isEqualTo(elements);
        assertThat(IntStream.range(0, elements.size()).mapToObj(variant::getArrayElement).toList())
                .isEqualTo(elements);
        assertThat(buffer).isEqualTo(expectedEncoding);

        buffer = Slices.allocate(buffer.length() + 10);
        assertThat(VariantEncoder.encodeArray(elements.stream().map(Variant::data).toList(), buffer, 5)).isEqualTo(expectedEncoding.length());
        Variant bufferCopy = Variant.from(EMPTY_METADATA, buffer.slice(5, expectedEncoding.length()));
        assertThat(Variant.ofArray(elements)).isEqualTo(bufferCopy);
        assertThat(bufferCopy.getArrayLength()).isEqualTo(elements.size());
        assertThat(bufferCopy.arrayElements().toList()).isEqualTo(elements);
        assertThat(buffer.slice(5, expectedEncoding.length())).isEqualTo(expectedEncoding);

        assertEqualAndSameHash(bufferCopy, variant);

        List<Object> expectedJavaObjects = elements.stream()
                .map(Variant::toObject)
                .toList();
        assertThat(variant.toObject()).isEqualTo(expectedJavaObjects);
        assertThat(Variant.fromObject(expectedJavaObjects).toObject()).isEqualTo(expectedJavaObjects);

        Variant fromObjectCopy = Variant.fromObject(elements);
        assertThat(fromObjectCopy.toObject()).isEqualTo(expectedJavaObjects);
        assertEqualAndSameHash(fromObjectCopy, variant);

        assertThat(Variant.fromObject(List.of(expectedJavaObjects))).isNotEqualTo(variant);
        assertThat(Variant.fromObject(List.of(expectedJavaObjects)).longHashCode()).isNotEqualTo(variant.longHashCode());
    }

    @Test
    void testObjectOneOfEach()
    {
        List<Slice> fieldNames = new ArrayList<>();
        List<ObjectField> fields = new ArrayList<>();
        List<VariantValue> icebergValues = new ArrayList<>();

        int fieldId = 0;
        fieldNames.add(utf8Slice("byteField"));
        fields.add(new ObjectField(fieldId, Variant.ofByte((byte) 0x12)));
        icebergValues.add(Variants.of((byte) 0x12));
        fieldId++;

        fieldNames.add(utf8Slice("shortField"));
        fields.add(new ObjectField(fieldId, Variant.ofShort((short) 0x3456)));
        icebergValues.add(Variants.of((short) 0x3456));
        fieldId++;

        fieldNames.add(utf8Slice("intField"));
        fields.add(new ObjectField(fieldId, Variant.ofInt(0x789ABCDE)));
        icebergValues.add(Variants.of(0x789ABCDE));
        fieldId++;

        fieldNames.add(utf8Slice("longField"));
        fields.add(new ObjectField(fieldId, Variant.ofLong(0x1122334455667788L)));
        icebergValues.add(Variants.of(0x1122334455667788L));
        fieldId++;

        fieldNames.add(utf8Slice("floatField"));
        fields.add(new ObjectField(fieldId, Variant.ofFloat(3.14f)));
        icebergValues.add(Variants.of(3.14f));
        fieldId++;

        fieldNames.add(utf8Slice("doubleField"));
        fields.add(new ObjectField(fieldId, Variant.ofDouble(Math.E)));
        icebergValues.add(Variants.of(Math.E));
        fieldId++;

        fieldNames.add(utf8Slice("dateField"));
        fields.add(new ObjectField(fieldId, Variant.ofDate(LocalDate.of(2021, 5, 18))));
        icebergValues.add(Variants.ofDate(18765));
        fieldId++;

        fieldNames.add(utf8Slice("timeMicrosField"));
        fields.add(new ObjectField(fieldId, Variant.ofTimeMicrosNtz(86399999999L)));
        icebergValues.add(Variants.ofTime(86399999999L));
        fieldId++;

        fieldNames.add(utf8Slice("timestampMicrosUtcField"));
        fields.add(new ObjectField(fieldId, Variant.ofTimestampMicrosUtc(Instant.ofEpochSecond(1625079045, 123456000))));
        icebergValues.add(Variants.ofTimestamptz(1625079045123456L));
        fieldId++;

        fieldNames.add(utf8Slice("timestampNanosUtcField"));
        fields.add(new ObjectField(fieldId, Variant.ofTimestampNanosUtc(Instant.ofEpochSecond(1625079045, 123456789))));
        icebergValues.add(Variants.ofTimestamptzNanos(1625079045123456789L));
        fieldId++;

        fieldNames.add(utf8Slice("binaryField"));
        fields.add(new ObjectField(fieldId, Variant.ofBinary(wrappedBuffer(new byte[] {0x0A, 0x0B, 0x0C}))));
        icebergValues.add(Variants.of(ByteBuffer.wrap(new byte[] {0x0A, 0x0B, 0x0C})));
        fieldId++;
        fieldNames.add(utf8Slice("stringField"));
        fields.add(new ObjectField(fieldId, Variant.ofString("Iceberg Variants")));
        icebergValues.add(Variants.of("Iceberg Variants"));
        fieldId++;
        fieldNames.add(utf8Slice("uuidField"));
        fields.add(new ObjectField(fieldId, Variant.ofUuid(UUID.fromString("123e4567-e89b-12d3-a456-426614174000"))));
        icebergValues.add(Variants.ofUUID("123e4567-e89b-12d3-a456-426614174000"));

        TestingMetadata testingMetadata = TestingMetadata.of(fieldNames);
        assertObjectEncoding(testingMetadata.metadata(), fields, testingMetadata.icebergMetadata(), icebergValues);
    }

    @Test
    void testObjectFieldIdSizes()
    {
        assertObjectFieldIdSize(1, 0xFF);
        assertObjectFieldIdSize(2, 0x123);
        assertObjectFieldIdSize(3, 0x12345);
        // The field size here is large enough to ensure we have
        // 4 distinct bytes in the encoding (0x00_01_23_45).
        assertObjectFieldIdSize(4, 0x12345);
    }

    @Test
    void testObjectOffsetSizes()
    {
        assertObjectOffsetSize(1, 1);
        assertObjectOffsetSize(2, 0x123);
        assertObjectOffsetSize(3, 0x12345);
        // The payload size here is large enough to ensure we have
        // 4 distinct bytes in the encoding (0x00_01_23_45).
        assertObjectOffsetSize(4, 0x12345);
    }

    @Test
    void testArrayOffsetSizesWithExplicitLayouts()
    {
        assertArrayOffsetSize(1, 1);
        assertArrayOffsetSize(2, 0x123);
        assertArrayOffsetSize(3, 0x12345);
        // The payload size here is large enough to ensure we have
        // 4 distinct bytes in the encoding (0x00_01_23_45).
        assertArrayOffsetSize(4, 0x12345);
    }

    @Test
    void testObjectLargeFlagWithExplicitLayout()
    {
        String fieldName = "field";
        TestingMetadata testingMetadata = TestingMetadata.of(List.of(utf8Slice(fieldName)));
        Slice data = encodeObjectWithLayout(true, 1, 1, List.of(new ObjectField(0, Variant.ofInt(123))));

        assertThat(objectIsLarge(data.getByte(0))).isTrue();
        assertThat(Variant.from(testingMetadata.metadata(), data).getObjectField(utf8Slice(fieldName)))
                .hasValueSatisfying(value -> assertThat(value.getInt()).isEqualTo(123));

        VariantObject icebergObject = VariantValue.from(testingMetadata.icebergMetadata(), data.toByteBuffer().order(ByteOrder.LITTLE_ENDIAN)).asObject();
        assertThat(icebergObject.numFields()).isEqualTo(1);
        assertThat(icebergObject.get(fieldName)).isEqualTo(Variants.of(123));
    }

    @Test
    void testArrayLargeFlagWithExplicitLayout()
    {
        Slice data = encodeArrayWithLayout(true, 1, List.of(Variant.ofInt(123)));

        assertThat(arrayIsLarge(data.getByte(0))).isTrue();
        Variant variant = Variant.from(EMPTY_METADATA, data);
        assertThat(variant.getArrayLength()).isEqualTo(1);
        assertThat(variant.getArrayElement(0).getInt()).isEqualTo(123);

        VariantArray icebergArray = VariantValue.from(ICEBERG_EMPTY_METADATA, data.toByteBuffer().order(ByteOrder.LITTLE_ENDIAN)).asArray();
        assertThat(icebergArray.numElements()).isEqualTo(1);
        assertThat(icebergArray.get(0)).isEqualTo(Variants.of(123));
    }

    private static void assertObjectFieldIdSize(int fieldIdSize, int fieldId)
    {
        String fieldName = "field";
        TestingMetadata testingMetadata = sparseMetadataWithFieldId(fieldId, fieldName);
        Slice data = encodeObjectWithLayout(false, fieldIdSize, 1, List.of(new ObjectField(fieldId, Variant.ofInt(123))));

        assertThat(objectFieldIdSize(data.getByte(0))).isEqualTo(fieldIdSize);
        assertThat(objectFieldOffsetSize(data.getByte(0))).isEqualTo(1);

        Variant variant = Variant.from(testingMetadata.metadata(), data);
        assertThat(variant.getObjectField(fieldId))
                .hasValueSatisfying(value -> assertThat(value.getInt()).isEqualTo(123));
        assertThat(variant.getObjectField(utf8Slice(fieldName)))
                .hasValueSatisfying(value -> assertThat(value.getInt()).isEqualTo(123));

        VariantObject icebergObject = VariantValue.from(testingMetadata.icebergMetadata(), data.toByteBuffer().order(ByteOrder.LITTLE_ENDIAN)).asObject();
        assertThat(icebergObject.numFields()).isEqualTo(1);
        assertThat(ImmutableList.copyOf(icebergObject.fieldNames())).isEqualTo(List.of(fieldName));
        assertThat(icebergObject.get(fieldName)).isEqualTo(Variants.of(123));
    }

    private static void assertObjectOffsetSize(int offsetSize, int payloadSize)
    {
        TestingMetadata testingMetadata = TestingMetadata.of(List.of(utf8Slice("large"), utf8Slice("tail")));
        Variant large = Variant.ofBinary(Slices.allocate(payloadSize));
        Slice data = encodeObjectWithLayout(false, 1, offsetSize, List.of(
                new ObjectField(0, large),
                new ObjectField(1, Variant.ofInt(7))));

        assertThat(objectFieldIdSize(data.getByte(0))).isEqualTo(1);
        assertThat(objectFieldOffsetSize(data.getByte(0))).isEqualTo(offsetSize);

        Variant variant = Variant.from(testingMetadata.metadata(), data);
        assertThat(variant.getObjectField(utf8Slice("large")))
                .hasValueSatisfying(value -> assertThat(value.getBinary().length()).isEqualTo(payloadSize));
        assertThat(variant.getObjectField(utf8Slice("tail")))
                .hasValueSatisfying(value -> assertThat(value.getInt()).isEqualTo(7));

        VariantObject icebergObject = VariantValue.from(testingMetadata.icebergMetadata(), data.toByteBuffer().order(ByteOrder.LITTLE_ENDIAN)).asObject();
        assertThat(icebergObject.numFields()).isEqualTo(2);
        assertThat(ImmutableList.copyOf(icebergObject.fieldNames())).isEqualTo(List.of("large", "tail"));
        VariantValue icebergLarge = icebergObject.get("large");
        assertThat(icebergLarge.type()).isEqualTo(PhysicalType.BINARY);
        assertThat(((ByteBuffer) icebergLarge.asPrimitive().get()).remaining()).isEqualTo(payloadSize);
        assertThat(icebergObject.get("tail")).isEqualTo(Variants.of(7));
    }

    private static void assertArrayOffsetSize(int offsetSize, int payloadSize)
    {
        Variant large = Variant.ofBinary(Slices.allocate(payloadSize));
        Slice data = encodeArrayWithLayout(false, offsetSize, List.of(large, Variant.ofInt(7)));

        assertThat(arrayFieldOffsetSize(data.getByte(0))).isEqualTo(offsetSize);
        assertThat(arrayIsLarge(data.getByte(0))).isFalse();

        Variant variant = Variant.from(EMPTY_METADATA, data);
        assertThat(variant.getArrayLength()).isEqualTo(2);
        assertThat(variant.getArrayElement(0).getBinary().length()).isEqualTo(payloadSize);
        assertThat(variant.getArrayElement(1).getInt()).isEqualTo(7);

        VariantArray icebergArray = VariantValue.from(ICEBERG_EMPTY_METADATA, data.toByteBuffer().order(ByteOrder.LITTLE_ENDIAN)).asArray();
        assertThat(icebergArray.numElements()).isEqualTo(2);
        VariantValue icebergLarge = icebergArray.get(0);
        assertThat(icebergLarge.type()).isEqualTo(PhysicalType.BINARY);
        assertThat(((ByteBuffer) icebergLarge.asPrimitive().get()).remaining()).isEqualTo(payloadSize);
        assertThat(icebergArray.get(1)).isEqualTo(Variants.of(7));
    }

    private static void assertObjectEncoding(Metadata metadata, List<ObjectField> fields, VariantMetadata variantMetadata, List<VariantValue> icebergValues)
    {
        // sort the fields by field name to determine expected order
        List<ObjectField> sortedFields = fields.stream()
                .sorted(Comparator.comparing(objectFieldIdValue -> metadata.get(objectFieldIdValue.fieldId())))
                .toList();

        // Iceberg code does not have a method to encode a variant object; it only supports deserialization.
        Slice buffer = encodeObjectWithSortedFields(sortedFields);

        List<String> sortedFieldNames = sortedFields.stream()
                .map(ObjectField::fieldId)
                .map(metadata::get)
                .map(Slice::toStringUtf8)
                .toList();

        Variant variant = Variant.from(metadata, buffer);
        assertThat(variant.getObjectFieldCount()).isEqualTo(sortedFields.size());
        assertThat(variant.objectFieldNames().map(Slice::toStringUtf8).toList()).isEqualTo(sortedFieldNames);
        assertThat(variant.objectValues().map(Variant::data).toList()).isEqualTo(sortedFields.stream().map(ObjectField::variantValue).toList());
        assertThat(variant.objectFields().map(field -> new ObjectField(field.fieldId(), field.value().data())).toList()).isEqualTo(sortedFields);

        // verify variant equals itself
        assertEqualAndSameHash(variant, variant);

        Map<String, Object> expectedJavaObject = new HashMap<>();
        for (ObjectField field : sortedFields) {
            expectedJavaObject.put(metadata.get(field.fieldId()).toStringUtf8(), Variant.from(metadata, field.variantValue()).toObject());
        }
        assertThat(variant.toObject()).isEqualTo(expectedJavaObject);
        assertThat(Variant.fromObject(expectedJavaObject).toObject()).isEqualTo(expectedJavaObject);

        Map<Slice, Variant> variantFields = new HashMap<>();
        for (ObjectField field : sortedFields) {
            variantFields.put(metadata.get(field.fieldId()), Variant.from(metadata, field.variantValue()));
        }
        Variant ofObjectCopy = Variant.ofObject(variantFields);
        assertThat(ofObjectCopy.toObject()).isEqualTo(expectedJavaObject);
        assertEqualAndSameHash(ofObjectCopy, variant);

        Variant fromObjectCopy = Variant.fromObject(variantFields);
        assertThat(fromObjectCopy.toObject()).isEqualTo(expectedJavaObject);
        assertEqualAndSameHash(fromObjectCopy, variant);

        if (sortedFields.size() < 500) {
            for (ObjectField field : sortedFields) {
                assertFieldLookup(field, variant, metadata);
            }
        }
        else {
            ThreadLocalRandom.current().ints(500, 0, sortedFields.size())
                    .mapToObj(sortedFields::get)
                    .forEach(field -> assertFieldLookup(field, variant, metadata));
        }

        VariantObject icebergObject = (VariantObject) VariantValue.from(variantMetadata, buffer.toByteBuffer().order(ByteOrder.LITTLE_ENDIAN));
        assertThat(icebergObject.numFields()).isEqualTo(sortedFields.size());
        assertThat(ImmutableList.copyOf(icebergObject.fieldNames())).isEqualTo(sortedFieldNames);
        if (sortedFields.size() < 500) {
            for (int i = 0; i < sortedFields.size(); i++) {
                assertThat(icebergObject.get(variantMetadata.get(i))).isEqualTo(icebergValues.get(i));
            }
        }
        else {
            ThreadLocalRandom.current().ints(500, 0, sortedFields.size())
                    .forEach(i -> assertThat(icebergObject.get(variantMetadata.get(i))).isEqualTo(icebergValues.get(i)));
        }

        Slice offsetBuffer = Slices.allocate(buffer.length() + 10);
        assertThat(encodeObject(
                sortedFields.size(),
                i -> sortedFields.get(i).fieldId(),
                i -> sortedFields.get(i).variantValue(),
                offsetBuffer,
                5))
                .isEqualTo(buffer.length());
        assertThat(offsetBuffer.slice(5, buffer.length())).isEqualTo(buffer);
        assertThat(offsetBuffer.slice(0, 5)).isEqualTo(Slices.allocate(5));
        assertThat(offsetBuffer.slice(5 + buffer.length(), 5)).isEqualTo(Slices.allocate(5));

        assertThat(Variant.fromObject(Map.of("all", variant))).isNotEqualTo(variant);
        assertThat(Variant.fromObject(Map.of("all", variant)).longHashCode()).isNotEqualTo(variant.longHashCode());
    }

    private static void assertFieldLookup(ObjectField field, Variant deserializedObjectVariant, Metadata metadata)
    {
        assertThat(deserializedObjectVariant.getObjectField(field.fieldId()).map(Variant::data)).contains(field.variantValue());
        assertThat(metadata.get(field.fieldId()).toStringUtf8()).isEqualTo(metadata.get(field.fieldId()).toStringUtf8());
        Slice fieldName = metadata.get(field.fieldId());
        assertThat(metadata.id(fieldName)).isEqualTo(field.fieldId());
        assertThat(deserializedObjectVariant.getObjectField(fieldName).map(Variant::data)).contains(field.variantValue());
    }

    private record TestingMetadata(Metadata metadata, VariantMetadata icebergMetadata)
    {
        private static TestingMetadata of(List<Slice> fieldNames)
        {
            Metadata metadata = Metadata.of(fieldNames);
            // this saves some memory, but iceberg does eventually inflate accessed field names to strings
            VariantMetadata icebergMetadata = Variants.metadata(metadata.toSlice().toByteBuffer().order(ByteOrder.LITTLE_ENDIAN));
            TestingMetadata result = new TestingMetadata(metadata, icebergMetadata);
            return result;
        }
    }

    // Builds metadata with a large dictionary size so high field IDs are valid without allocating
    // millions of field names. This is not legal metadata because skipped IDs have zero-length
    // field names, but both readers can decode the one populated field used by these tests.
    private static TestingMetadata sparseMetadataWithFieldId(int fieldId, String fieldName)
    {
        checkArgument(fieldId >= 0, "field id is negative");
        Slice fieldNameSlice = utf8Slice(fieldName);
        checkArgument(fieldNameSlice.length() > 0, "empty field names are not allowed");

        int dictionarySize = fieldId + 1;
        int dictionaryLength = fieldNameSlice.length();

        int offsetSize = Math.max(getOffsetSize(dictionarySize), getOffsetSize(dictionaryLength));
        int dictionaryStart = toIntExact(1L + offsetSize + (long) (dictionarySize + 1) * offsetSize);
        Slice metadata = Slices.allocate(dictionaryStart + dictionaryLength);

        int position = 0;
        metadata.setByte(position, metadataHeader(false, offsetSize));
        position++;
        writeOffset(metadata, position, dictionarySize, offsetSize);
        position += offsetSize;

        int dictionaryOffset = 0;
        for (int id = 0; id < dictionarySize; id++) {
            writeOffset(metadata, position, dictionaryOffset, offsetSize);
            position += offsetSize;

            if (id == fieldId) {
                metadata.setBytes(dictionaryStart + dictionaryOffset, fieldNameSlice);
                dictionaryOffset += fieldNameSlice.length();
            }
        }
        writeOffset(metadata, position, dictionaryOffset, offsetSize);

        Metadata trinoMetadata = Metadata.from(metadata);
        VariantMetadata icebergMetadata = Variants.metadata(metadata.toByteBuffer().order(ByteOrder.LITTLE_ENDIAN));
        return new TestingMetadata(trinoMetadata, icebergMetadata);
    }

    private static Slice encodeObjectWithLayout(boolean isLarge, int fieldIdSize, int offsetSize, List<ObjectField> fields)
    {
        checkArgument(isLarge || fields.size() <= 0xFF, "small object layout cannot encode more than 255 fields");

        int totalLength = fields.stream()
                .mapToInt(field -> field.variantValue().length())
                .sum();
        checkArgument(totalLength <= maxValueForSize(offsetSize), "object values do not fit in offset size");
        for (ObjectField field : fields) {
            checkArgument(field.fieldId() <= maxValueForSize(fieldIdSize), "field id does not fit in field id size");
        }

        Slice data = Slices.allocate(encodedObjectSize(fields.size(), totalLength, isLarge, fieldIdSize, offsetSize));
        int position = encodeObjectHeading(
                fields.size(),
                index -> fields.get(index).fieldId(),
                index -> fields.get(index).variantValue().length(),
                data,
                0,
                isLarge,
                fieldIdSize,
                offsetSize,
                totalLength);

        for (ObjectField field : fields) {
            data.setBytes(position, field.variantValue());
            position += field.variantValue().length();
        }

        verify(position == data.length(), "written size does not match expected size");
        return data;
    }

    private static Slice encodeArrayWithLayout(boolean isLarge, int offsetSize, List<Variant> elements)
    {
        checkArgument(isLarge || elements.size() <= 0xFF, "small array layout cannot encode more than 255 elements");

        int totalLength = elements.stream()
                .map(Variant::data)
                .mapToInt(Slice::length)
                .sum();
        checkArgument(totalLength <= maxValueForSize(offsetSize), "array values do not fit in offset size");

        Slice data = Slices.allocate(encodedArraySize(elements.size(), totalLength, isLarge, offsetSize));
        int position = encodeArrayHeading(
                elements.size(),
                index -> elements.get(index).data().length(),
                data,
                0,
                isLarge,
                offsetSize,
                totalLength);

        for (Variant element : elements) {
            data.setBytes(position, element.data());
            position += element.data().length();
        }

        verify(position == data.length(), "written size does not match expected size");
        return data;
    }

    private static int maxValueForSize(int size)
    {
        return switch (size) {
            case 1 -> 0xFF;
            case 2 -> 0xFFFF;
            case 3 -> 0xFFFFFF;
            case 4 -> Integer.MAX_VALUE;
            default -> throw new IllegalArgumentException("Unsupported offset size: " + size);
        };
    }

    private interface VariantFactory<T>
    {
        Variant create(T value);
    }

    private interface ValueGetter<T>
    {
        T get(Variant value);
    }

    private interface Encoder<T>
    {
        int encode(T value, Slice buffer, int offset);
    }

    private static Slice serializeIcebergVariant(VariantValue metadata)
    {
        int size = metadata.sizeInBytes();
        byte[] array = new byte[size];
        ByteBuffer valueBuf = ByteBuffer.wrap(array).order(ByteOrder.LITTLE_ENDIAN);
        metadata.writeTo(valueBuf, 0);
        return wrappedBuffer(array);
    }

    @Test
    void testFromObjectPrimitiveRoundTrip()
    {
        assertThat(Variant.fromObject(null)).isEqualTo(Variant.NULL_VALUE);

        assertThat(Variant.fromObject(true).toObject()).isEqualTo(true);
        assertThat(Variant.fromObject((byte) 12).toObject()).isEqualTo((byte) 12);
        assertThat(Variant.fromObject((short) 123).toObject()).isEqualTo((short) 123);
        assertThat(Variant.fromObject(123).toObject()).isEqualTo(123);
        assertThat(Variant.fromObject(123L).toObject()).isEqualTo(123L);
        assertThat(Variant.fromObject(1.5f).toObject()).isEqualTo(1.5f);
        assertThat(Variant.fromObject(1.5d).toObject()).isEqualTo(1.5d);

        BigDecimal decimal = new BigDecimal("1234.5678");
        assertThat(Variant.fromObject(decimal).toObject()).isEqualTo(decimal);

        LocalDate date = LocalDate.of(2024, 10, 24);
        assertThat(Variant.fromObject(date).toObject()).isEqualTo(date);

        Instant instant = Instant.parse("2024-10-24T12:34:56.123456789Z");
        assertThat(Variant.fromObject(instant).toObject()).isEqualTo(instant);

        LocalDateTime dateTime = LocalDateTime.parse("2024-10-24T12:34:56.123456789");
        assertThat(Variant.fromObject(dateTime).toObject()).isEqualTo(dateTime);

        UUID uuid = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
        assertThat(Variant.fromObject(uuid).toObject()).isEqualTo(uuid);

        Slice binary = wrappedBuffer(new byte[] {0x01, 0x02, 0x03});
        assertThat(Variant.fromObject(binary).toObject()).isEqualTo(binary);
        assertThat(Variant.fromObject(binary.getBytes()).toObject()).isEqualTo(binary);
    }

    @Test
    void testFromObjectTimestampNanosOverflow()
    {
        // Exact Long.MIN_VALUE and Long.MAX_VALUE nanos boundaries
        Instant minInstant = Instant.parse("1677-09-21T00:12:43.145224192Z");
        Variant minInstantVariant = Variant.fromObject(minInstant);
        assertThat(minInstantVariant.primitiveType()).isEqualTo(Header.PrimitiveType.TIMESTAMP_UTC_NANOS);
        assertThat(minInstantVariant.getTimestampNanos()).isEqualTo(Long.MIN_VALUE);
        assertThat(minInstantVariant.toObject()).isEqualTo(minInstant);

        Instant maxInstant = Instant.parse("2262-04-11T23:47:16.854775807Z");
        Variant maxInstantVariant = Variant.fromObject(maxInstant);
        assertThat(maxInstantVariant.primitiveType()).isEqualTo(Header.PrimitiveType.TIMESTAMP_UTC_NANOS);
        assertThat(maxInstantVariant.getTimestampNanos()).isEqualTo(Long.MAX_VALUE);
        assertThat(maxInstantVariant.toObject()).isEqualTo(maxInstant);

        LocalDateTime minDateTime = LocalDateTime.parse("1677-09-21T00:12:43.145224192");
        Variant minDateTimeVariant = Variant.fromObject(minDateTime);
        assertThat(minDateTimeVariant.primitiveType()).isEqualTo(Header.PrimitiveType.TIMESTAMP_NTZ_NANOS);
        assertThat(minDateTimeVariant.getTimestampNanos()).isEqualTo(Long.MIN_VALUE);
        assertThat(minDateTimeVariant.toObject()).isEqualTo(minDateTime);

        LocalDateTime maxDateTime = LocalDateTime.parse("2262-04-11T23:47:16.854775807");
        Variant maxDateTimeVariant = Variant.fromObject(maxDateTime);
        assertThat(maxDateTimeVariant.primitiveType()).isEqualTo(Header.PrimitiveType.TIMESTAMP_NTZ_NANOS);
        assertThat(maxDateTimeVariant.getTimestampNanos()).isEqualTo(Long.MAX_VALUE);
        assertThat(maxDateTimeVariant.toObject()).isEqualTo(maxDateTime);

        // 1 ns beyond Long.MIN_VALUE / Long.MAX_VALUE nanos
        Variant belowMinInstant = Variant.fromObject(Instant.parse("1677-09-21T00:12:43.145224191Z"));
        assertThat(belowMinInstant.primitiveType()).isEqualTo(Header.PrimitiveType.TIMESTAMP_UTC_MICROS);
        assertThat(belowMinInstant.toObject()).isEqualTo(Instant.parse("1677-09-21T00:12:43.145224Z"));

        Variant aboveMaxInstant = Variant.fromObject(Instant.parse("2262-04-11T23:47:16.854775808Z"));
        assertThat(aboveMaxInstant.primitiveType()).isEqualTo(Header.PrimitiveType.TIMESTAMP_UTC_MICROS);
        assertThat(aboveMaxInstant.toObject()).isEqualTo(Instant.parse("2262-04-11T23:47:16.854776Z"));

        Variant belowMinDateTime = Variant.fromObject(LocalDateTime.parse("1677-09-21T00:12:43.145224191"));
        assertThat(belowMinDateTime.primitiveType()).isEqualTo(Header.PrimitiveType.TIMESTAMP_NTZ_MICROS);
        assertThat(belowMinDateTime.toObject()).isEqualTo(LocalDateTime.parse("1677-09-21T00:12:43.145224"));

        Variant aboveMaxDateTime = Variant.fromObject(LocalDateTime.parse("2262-04-11T23:47:16.854775808"));
        assertThat(aboveMaxDateTime.primitiveType()).isEqualTo(Header.PrimitiveType.TIMESTAMP_NTZ_MICROS);
        assertThat(aboveMaxDateTime.toObject()).isEqualTo(LocalDateTime.parse("2262-04-11T23:47:16.854776"));

        // Far-future sentinels (including toObject -> fromObject round-trip and rollover)
        Variant year9999Ntz = Variant.ofTimestampMicrosNtz(LocalDateTime.parse("9999-12-31T23:59:59"));
        assertThat(Variant.fromObject(year9999Ntz.toObject())).isEqualTo(year9999Ntz);

        Variant year9999Utc = Variant.ofTimestampMicrosUtc(Instant.parse("9999-12-31T23:59:59Z"));
        assertThat(Variant.fromObject(year9999Utc.toObject())).isEqualTo(year9999Utc);

        Variant roundedNtz = Variant.fromObject(LocalDateTime.parse("9999-12-31T23:59:59.123456789"));
        assertThat(roundedNtz.primitiveType()).isEqualTo(Header.PrimitiveType.TIMESTAMP_NTZ_MICROS);
        assertThat(roundedNtz.toObject()).isEqualTo(LocalDateTime.parse("9999-12-31T23:59:59.123457"));

        Variant rolloverNtz = Variant.fromObject(LocalDateTime.parse("9999-12-31T23:59:59.999999999"));
        assertThat(rolloverNtz.primitiveType()).isEqualTo(Header.PrimitiveType.TIMESTAMP_NTZ_MICROS);
        assertThat(rolloverNtz.toObject()).isEqualTo(LocalDateTime.of(10_000, 1, 1, 0, 0));

        Variant rolloverUtc = Variant.fromObject(Instant.parse("9999-12-31T23:59:59.999999999Z"));
        assertThat(rolloverUtc.primitiveType()).isEqualTo(Header.PrimitiveType.TIMESTAMP_UTC_MICROS);
        assertThat(rolloverUtc.toObject()).isEqualTo(Instant.parse("+10000-01-01T00:00:00Z"));

        // Beyond signed 64-bit microseconds
        assertThatThrownBy(() -> Variant.fromObject(Instant.MAX))
                .isInstanceOf(ArithmeticException.class);
        assertThatThrownBy(() -> Variant.fromObject(Instant.MIN))
                .isInstanceOf(ArithmeticException.class);
        assertThatThrownBy(() -> Variant.fromObject(LocalDateTime.MAX))
                .isInstanceOf(ArithmeticException.class);
        assertThatThrownBy(() -> Variant.fromObject(LocalDateTime.MIN))
                .isInstanceOf(ArithmeticException.class);
    }

    @Test
    void testOfArrayAndFromObjectArray()
    {
        List<Variant> elements = List.of(Variant.ofInt(1), Variant.ofString("two"), Variant.NULL_VALUE, Variant.ofBoolean(true));

        Variant array = Variant.ofArray(elements);
        assertThat(array.getArrayLength()).isEqualTo(elements.size());
        assertThat(array.arrayElements().toList()).isEqualTo(elements);

        assertThat(Variant.fromObject(elements).toObject()).isEqualTo(array.toObject());
    }

    @Test
    void testOfObjectAndFromObjectObject()
    {
        Map<Slice, Variant> fields = new HashMap<>();
        fields.put(utf8Slice("b"), Variant.ofInt(2));
        fields.put(utf8Slice("a"), Variant.ofInt(1));
        fields.put(utf8Slice("c"), Variant.ofString("three"));

        Variant object = Variant.ofObject(fields);

        assertThat(object.getObjectFieldCount()).isEqualTo(3);
        assertThat(object.objectFieldNames().map(Slice::toStringUtf8).toList()).isEqualTo(List.of("a", "b", "c"));
        assertThat(object.toObject()).isEqualTo(Map.of("a", 1, "b", 2, "c", "three"));

        Metadata metadata = object.metadata();
        Slice metadataSlice = metadata.toSlice();
        VariantDecoder.ObjectHeader objectHeader = VariantDecoder.decodeObjectHeader(object.data(), 0);
        assertThat(objectHeader.count()).isEqualTo(3);
        List<Slice> expectedNames = List.of(utf8Slice("a"), utf8Slice("b"), utf8Slice("c"));
        List<Variant> expectedValues = List.of(Variant.ofInt(1), Variant.ofInt(2), Variant.ofString("three"));
        for (int i = 0; i < objectHeader.count(); i++) {
            int fieldId = objectHeader.fieldId(i);
            int nameStart = metadata.getFieldNameOffset(fieldId);
            int nameEnd = metadata.getFieldNameEndOffset(fieldId);
            assertThat(metadataSlice.slice(nameStart, nameEnd - nameStart)).isEqualTo(expectedNames.get(i));
            int valueOffset = objectHeader.valueOffset(i);
            assertThat(Variant.from(metadata, object.data().slice(valueOffset, VariantDecoder.valueSize(object.data(), valueOffset))))
                    .isEqualTo(expectedValues.get(i));
        }
        assertThatThrownBy(() -> objectHeader.fieldId(3)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> objectHeader.valueOffset(-1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> metadata.getFieldNameOffset(3)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> metadata.getFieldNameEndOffset(-1)).isInstanceOf(IndexOutOfBoundsException.class);

        Variant array = Variant.ofArray(List.of(Variant.ofInt(10), object));
        VariantDecoder.ArrayLayout arrayLayout = VariantDecoder.decodeArray(array.data(), 0);
        assertThat(arrayLayout.count()).isEqualTo(2);
        VariantDecoder.ObjectHeader nestedObjectHeader = VariantDecoder.decodeObjectHeader(array.data(), arrayLayout.elementOffset(1));
        assertThat(nestedObjectHeader.count()).isEqualTo(3);
        assertThatThrownBy(() -> arrayLayout.elementOffset(2)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> VariantDecoder.decodeObjectHeader(array.data(), 0)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> VariantDecoder.decodeArray(object.data(), 0)).isInstanceOf(IllegalStateException.class);

        Map<String, Object> javaObject = Map.of("b", 2, "a", 1, "c", "three");
        assertThat(Variant.fromObject(javaObject).toObject()).isEqualTo(object.toObject());
    }

    @Test
    void testDecodeRejectsTruncatedContainers()
    {
        // A 4-byte count far beyond the data, a count of 0 without its final offset, and a total values size past the data
        Metadata metadata = Metadata.of(List.of(utf8Slice("a")));
        byte nullValue = primitiveHeader(PrimitiveType.NULL);
        List<Slice> objects = List.of(
                wrappedBuffer(objectHeader(1, 1, true), (byte) 0, (byte) 0, (byte) 0, (byte) 1),
                wrappedBuffer(objectHeader(1, 1, false), (byte) 0),
                wrappedBuffer(objectHeader(1, 1, false), (byte) 1, (byte) 0, (byte) 0, (byte) 5, nullValue));
        for (Slice object : objects) {
            assertThatThrownBy(() -> VariantDecoder.decode(object, 0)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> VariantDecoder.decodeObjectHeader(object, 0)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> VariantDecoder.getObjectFieldOffset(metadata, object, 0, utf8Slice("a"))).isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> VariantDecoder.decode(objects.getFirst(), 0)).hasMessageStartingWith("Object header end ");
        assertThatThrownBy(() -> VariantDecoder.getObjectFieldOffset(metadata, objects.getFirst(), 0, 0)).hasMessageStartingWith("Object header end ");
        assertThatThrownBy(() -> VariantDecoder.getObjectFieldOffset(metadata, objects.getFirst(), 0, utf8Slice("a"))).hasMessageStartingWith("Object header end ");

        List<Slice> arrays = List.of(
                wrappedBuffer(arrayHeader(1, true), (byte) 0, (byte) 0, (byte) 0, (byte) 1),
                wrappedBuffer(arrayHeader(1, false), (byte) 0),
                wrappedBuffer(arrayHeader(1, false), (byte) 1, (byte) 0, (byte) 5, nullValue));
        for (Slice array : arrays) {
            assertThatThrownBy(() -> VariantDecoder.decode(array, 0)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> VariantDecoder.decodeArray(array, 0)).isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> VariantDecoder.getArrayElementOffset(arrays.getFirst(), 0, 0)).hasMessageStartingWith("Array header end ");
    }

    @Test
    void testDecodeRejectsOffsetsOutsideValue()
    {
        Metadata metadata = Metadata.of(List.of(utf8Slice("a")));
        assertThat(VariantDecoder.getObjectFieldOffset(metadata, singleNullObject(0), 0, 0)).isEqualTo(11);
        assertThat(VariantDecoder.getArrayElementOffset(singleNullArray(0), 0, 0)).isEqualTo(10);
        assertThat(VariantDecoder.decodeArray(singleNullArray(0), 0).elementEndOffset(0)).isEqualTo(11);

        for (int fieldOffset : new int[] {-1, 1, 2, Integer.MAX_VALUE}) {
            Slice object = singleNullObject(fieldOffset);
            Slice array = singleNullArray(fieldOffset);
            assertThatThrownBy(() -> VariantDecoder.decode(object, 0))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageStartingWith("Corrupt object field offset");
            assertThatThrownBy(() -> VariantDecoder.getObjectFieldOffset(metadata, object, 0, 0))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageStartingWith("Corrupt object field offset");
            assertThatThrownBy(() -> VariantDecoder.getObjectFieldOffset(metadata, object, 0, utf8Slice("a")))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageStartingWith("Corrupt object field offset");
            assertThatThrownBy(() -> VariantDecoder.getArrayElementOffset(array, 0, 0))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageStartingWith("Corrupt array element offset");
        }

        // The first of two elements ends past the end of the value, inside the trailing bytes
        Slice array = Slices.allocate(16);
        array.setByte(0, arrayHeader(1, false));
        array.setByte(1, 2);
        array.setByte(2, 0);
        array.setByte(3, 9);
        array.setByte(4, 1);
        array.setByte(5, primitiveHeader(PrimitiveType.NULL));
        assertThatThrownBy(() -> VariantDecoder.decodeArray(array, 0).elementEndOffset(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Corrupt array element end offset 14 exceeds value end 6");
    }

    @Test
    void testDecodeRejectsSharedObjectFieldOffsets()
    {
        // Two fields whose values both start at offset 0
        byte nullValue = primitiveHeader(PrimitiveType.NULL);
        Slice object = wrappedBuffer(objectHeader(1, 1, false), (byte) 2, (byte) 0, (byte) 1, (byte) 0, (byte) 0, (byte) 2, nullValue, nullValue);
        assertThatThrownBy(() -> VariantDecoder.decode(object, 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Corrupt object field offset 0 is shared by more than one field");
    }

    // Object with one field (id 0) holding a NULL value, followed by two trailing bytes,
    // so the end of the value (12) is before the end of the data (14)
    private static Slice singleNullObject(int fieldOffset)
    {
        Slice object = Slices.allocate(14);
        object.setByte(0, objectHeader(1, 4, false));
        object.setByte(1, 1);
        object.setByte(2, 0);
        object.setInt(3, fieldOffset);
        object.setInt(7, 1);
        object.setByte(11, primitiveHeader(PrimitiveType.NULL));
        return object;
    }

    // Array with one NULL element, followed by two trailing bytes,
    // so the end of the value (11) is before the end of the data (13)
    private static Slice singleNullArray(int elementOffset)
    {
        Slice array = Slices.allocate(13);
        array.setByte(0, arrayHeader(4, false));
        array.setByte(1, 1);
        array.setInt(2, elementOffset);
        array.setInt(6, 1);
        array.setByte(10, primitiveHeader(PrimitiveType.NULL));
        return array;
    }

    @Test
    void testOffsetBasedScalarReaders()
    {
        LocalDate date = LocalDate.of(2025, 3, 14);
        LocalTime time = LocalTime.of(12, 34, 56, 789_000_000);
        Instant instantMicros = Instant.parse("2025-03-14T12:34:56.123456Z");
        Instant instantNanos = Instant.parse("2025-03-14T12:34:56.123456789Z");
        LocalDateTime dateTimeMicros = LocalDateTime.of(2025, 3, 14, 12, 34, 56, 123_456_000);
        LocalDateTime dateTimeNanos = LocalDateTime.of(2025, 3, 14, 12, 34, 56, 123_456_789);
        BigDecimal decimal4 = new BigDecimal("123.45");
        BigDecimal decimal8 = new BigDecimal("123456789012.345");
        BigDecimal decimal16 = new BigDecimal("123456789012345678901234567890.123456");
        Slice binary = wrappedBuffer((byte) 1, (byte) 2, (byte) 3, (byte) 4);
        String shortString = "hello";
        String longString = "x".repeat(100);
        UUID uuid = UUID.fromString("01234567-89ab-cdef-fedc-ba9876543210");
        Slice expectedUuidSlice = wrappedBuffer(
                (byte) 0x01,
                (byte) 0x23,
                (byte) 0x45,
                (byte) 0x67,
                (byte) 0x89,
                (byte) 0xAB,
                (byte) 0xCD,
                (byte) 0xEF,
                (byte) 0xFE,
                (byte) 0xDC,
                (byte) 0xBA,
                (byte) 0x98,
                (byte) 0x76,
                (byte) 0x54,
                (byte) 0x32,
                (byte) 0x10);

        Map<Slice, Variant> fields = new HashMap<>();
        fields.put(utf8Slice("nullValue"), Variant.NULL_VALUE);
        fields.put(utf8Slice("boolTrue"), Variant.ofBoolean(true));
        fields.put(utf8Slice("boolFalse"), Variant.ofBoolean(false));
        fields.put(utf8Slice("byteValue"), Variant.ofByte((byte) -7));
        fields.put(utf8Slice("shortValue"), Variant.ofShort((short) 1234));
        fields.put(utf8Slice("intValue"), Variant.ofInt(-987654));
        fields.put(utf8Slice("longValue"), Variant.ofLong(123456789012345L));
        fields.put(utf8Slice("floatValue"), Variant.ofFloat(3.5f));
        fields.put(utf8Slice("doubleValue"), Variant.ofDouble(-12.75));
        fields.put(utf8Slice("decimal4"), Variant.ofDecimal(decimal4));
        fields.put(utf8Slice("decimal8"), Variant.ofDecimal(decimal8));
        fields.put(utf8Slice("decimal16"), Variant.ofDecimal(decimal16));
        fields.put(utf8Slice("dateValue"), Variant.ofDate(date));
        fields.put(utf8Slice("timeValue"), Variant.ofTimeMicrosNtz(time));
        fields.put(utf8Slice("timestampUtcMicros"), Variant.ofTimestampMicrosUtc(instantMicros));
        fields.put(utf8Slice("timestampUtcNanos"), Variant.ofTimestampNanosUtc(instantNanos));
        fields.put(utf8Slice("timestampNtzMicros"), Variant.ofTimestampMicrosNtz(dateTimeMicros));
        fields.put(utf8Slice("timestampNtzNanos"), Variant.ofTimestampNanosNtz(dateTimeNanos));
        fields.put(utf8Slice("binaryValue"), Variant.ofBinary(binary));
        fields.put(utf8Slice("shortString"), Variant.ofString(shortString));
        fields.put(utf8Slice("longString"), Variant.ofString(longString));
        fields.put(utf8Slice("uuidValue"), Variant.ofUuid(uuid));

        Variant object = Variant.ofObject(fields);
        Metadata metadata = object.metadata();
        Slice data = object.data();
        ToIntFunction<String> fieldOffset = name -> VariantDecoder.getObjectFieldOffset(metadata, data, 0, utf8Slice(name));

        int nullOffset = fieldOffset.applyAsInt("nullValue");
        assertThat(nullOffset).isPositive();
        assertThat(VariantDecoder.isNull(data, nullOffset)).isTrue();
        assertThat(VariantDecoder.isNull(Variant.EMPTY_ARRAY.data(), 0)).isFalse();
        assertThat(VariantDecoder.stringEquals(data, nullOffset, utf8Slice(""))).isFalse();

        int trueOffset = fieldOffset.applyAsInt("boolTrue");
        int falseOffset = fieldOffset.applyAsInt("boolFalse");
        assertThat(VariantDecoder.isNull(data, trueOffset)).isFalse();
        assertThat(VariantDecoder.getBoolean(data, trueOffset)).isTrue();
        assertThat(VariantDecoder.getBoolean(data, falseOffset)).isFalse();

        assertThat(VariantDecoder.getByte(data, fieldOffset.applyAsInt("byteValue"))).isEqualTo((byte) -7);
        assertThat(VariantDecoder.getShort(data, fieldOffset.applyAsInt("shortValue"))).isEqualTo((short) 1234);
        int intOffset = fieldOffset.applyAsInt("intValue");
        assertThat(VariantDecoder.getInt(data, intOffset)).isEqualTo(-987654);
        assertThat(VariantDecoder.getLong(data, fieldOffset.applyAsInt("longValue"))).isEqualTo(123456789012345L);
        assertThat(VariantDecoder.getFloat(data, fieldOffset.applyAsInt("floatValue"))).isEqualTo(3.5f);
        assertThat(VariantDecoder.getDouble(data, fieldOffset.applyAsInt("doubleValue"))).isEqualTo(-12.75);
        assertThat(VariantDecoder.getDecimal(data, fieldOffset.applyAsInt("decimal4"))).isEqualTo(decimal4);
        assertThat(VariantDecoder.getDecimal(data, fieldOffset.applyAsInt("decimal8"))).isEqualTo(decimal8);
        assertThat(VariantDecoder.getDecimal(data, fieldOffset.applyAsInt("decimal16"))).isEqualTo(decimal16);

        int dateOffset = fieldOffset.applyAsInt("dateValue");
        assertThat(VariantDecoder.getDate(data, dateOffset)).isEqualTo(toIntExact(date.toEpochDay()));
        assertThat(VariantDecoder.getLocalDate(data, dateOffset)).isEqualTo(date);

        int timeOffset = fieldOffset.applyAsInt("timeValue");
        assertThat(VariantDecoder.getTimeMicros(data, timeOffset)).isEqualTo(time.toNanoOfDay() / 1_000L);
        assertThat(VariantDecoder.getLocalTime(data, timeOffset)).isEqualTo(time);

        int timestampUtcMicrosOffset = fieldOffset.applyAsInt("timestampUtcMicros");
        assertThat(VariantDecoder.getTimestampMicros(data, timestampUtcMicrosOffset)).isEqualTo(instantMicros.getEpochSecond() * 1_000_000L + instantMicros.getNano() / 1_000L);
        assertThat(VariantDecoder.getInstant(data, timestampUtcMicrosOffset)).isEqualTo(instantMicros);

        int timestampUtcNanosOffset = fieldOffset.applyAsInt("timestampUtcNanos");
        assertThat(VariantDecoder.getTimestampNanos(data, timestampUtcNanosOffset)).isEqualTo(instantNanos.getEpochSecond() * 1_000_000_000L + instantNanos.getNano());
        assertThat(VariantDecoder.getInstant(data, timestampUtcNanosOffset)).isEqualTo(instantNanos);

        int timestampNtzMicrosOffset = fieldOffset.applyAsInt("timestampNtzMicros");
        Instant ntzMicrosUtc = dateTimeMicros.toInstant(ZoneOffset.UTC);
        assertThat(VariantDecoder.getTimestampMicros(data, timestampNtzMicrosOffset)).isEqualTo(ntzMicrosUtc.getEpochSecond() * 1_000_000L + ntzMicrosUtc.getNano() / 1_000L);
        assertThat(VariantDecoder.getLocalDateTime(data, timestampNtzMicrosOffset)).isEqualTo(dateTimeMicros);

        int timestampNtzNanosOffset = fieldOffset.applyAsInt("timestampNtzNanos");
        Instant ntzNanosUtc = dateTimeNanos.toInstant(ZoneOffset.UTC);
        assertThat(VariantDecoder.getTimestampNanos(data, timestampNtzNanosOffset)).isEqualTo(ntzNanosUtc.getEpochSecond() * 1_000_000_000L + ntzNanosUtc.getNano());
        assertThat(VariantDecoder.getLocalDateTime(data, timestampNtzNanosOffset)).isEqualTo(dateTimeNanos);

        assertThat(VariantDecoder.getBinary(data, fieldOffset.applyAsInt("binaryValue"))).isEqualTo(binary);

        int shortStringOffset = fieldOffset.applyAsInt("shortString");
        assertThat(VariantDecoder.getString(data, shortStringOffset)).isEqualTo(utf8Slice(shortString));
        assertThat(VariantDecoder.getStringUtf8(data, shortStringOffset)).isEqualTo(shortString);
        assertThat(VariantDecoder.stringEquals(data, shortStringOffset, utf8Slice(shortString))).isTrue();
        assertThat(VariantDecoder.stringEquals(data, shortStringOffset, utf8Slice("other"))).isFalse();
        assertThat(VariantDecoder.stringEquals(data, shortStringOffset, utf8Slice("hello world"))).isFalse();

        int longStringOffset = fieldOffset.applyAsInt("longString");
        assertThat(VariantDecoder.getString(data, longStringOffset)).isEqualTo(utf8Slice(longString));
        assertThat(VariantDecoder.getStringUtf8(data, longStringOffset)).isEqualTo(longString);
        assertThat(VariantDecoder.stringEquals(data, longStringOffset, utf8Slice(longString))).isTrue();
        assertThat(VariantDecoder.stringEquals(data, longStringOffset, utf8Slice("x".repeat(99) + "y"))).isFalse();
        assertThat(VariantDecoder.stringEquals(data, longStringOffset, utf8Slice("x".repeat(99)))).isFalse();

        int uuidOffset = fieldOffset.applyAsInt("uuidValue");
        assertThat(VariantDecoder.getUuid(data, uuidOffset)).isEqualTo(uuid);
        assertThat(VariantDecoder.getUuidSlice(data, uuidOffset)).isEqualTo(expectedUuidSlice);

        assertThat(VariantDecoder.stringEquals(data, intOffset, utf8Slice("-987654"))).isFalse();
        assertThat(VariantDecoder.stringEquals(data, 0, utf8Slice("object"))).isFalse();
        assertThatThrownBy(() -> VariantDecoder.getBoolean(data, intOffset)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> VariantDecoder.getBoolean(data, 0)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> VariantDecoder.getInt(data, shortStringOffset)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> VariantDecoder.getString(data, intOffset)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> VariantDecoder.getDecimal(data, intOffset)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> VariantDecoder.getInstant(data, timestampNtzMicrosOffset)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> VariantDecoder.getLocalDateTime(data, timestampUtcMicrosOffset)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void testOffsetBasedStringRangeReaders()
    {
        String emptyString = "";
        String shortString = "hello";
        String shortUtf8String = "zażółć 🚀";
        String maxShortString = "a".repeat(Header.SHORT_STRING_MAX_LENGTH);
        String minLongString = "b".repeat(Header.SHORT_STRING_MAX_LENGTH + 1);
        String longString = "x".repeat(100);
        String longUtf8String = "zażółć🚀".repeat(10);

        Map<Slice, Variant> fields = new HashMap<>();
        fields.put(utf8Slice("emptyString"), Variant.ofString(emptyString));
        fields.put(utf8Slice("shortString"), Variant.ofString(shortString));
        fields.put(utf8Slice("shortUtf8String"), Variant.ofString(shortUtf8String));
        fields.put(utf8Slice("maxShortString"), Variant.ofString(maxShortString));
        fields.put(utf8Slice("minLongString"), Variant.ofString(minLongString));
        fields.put(utf8Slice("longString"), Variant.ofString(longString));
        fields.put(utf8Slice("longUtf8String"), Variant.ofString(longUtf8String));
        fields.put(utf8Slice("intValue"), Variant.ofInt(42));

        Variant object = Variant.ofObject(fields);
        Metadata metadata = object.metadata();
        Slice data = object.data();
        ToIntFunction<String> fieldOffset = name -> VariantDecoder.getObjectFieldOffset(metadata, data, 0, utf8Slice(name));

        assertOffsetString(data, fieldOffset.applyAsInt("emptyString"), emptyString, 1);
        assertOffsetString(data, fieldOffset.applyAsInt("shortString"), shortString, 1);
        assertOffsetString(data, fieldOffset.applyAsInt("shortUtf8String"), shortUtf8String, 1);
        assertOffsetString(data, fieldOffset.applyAsInt("maxShortString"), maxShortString, 1);
        assertOffsetString(data, fieldOffset.applyAsInt("minLongString"), minLongString, 5);
        assertOffsetString(data, fieldOffset.applyAsInt("longString"), longString, 5);
        assertOffsetString(data, fieldOffset.applyAsInt("longUtf8String"), longUtf8String, 5);

        // Explicitly encoded 0-byte long string (PrimitiveType.STRING with length 0)
        Slice emptyLongString = wrappedBuffer(primitiveHeader(Header.PrimitiveType.STRING), (byte) 0, (byte) 0, (byte) 0, (byte) 0);
        assertOffsetString(emptyLongString, 0, "", 5);

        // Standalone 0-byte short string at end of slice
        assertOffsetString(Variant.ofString("").data(), 0, "", 1);

        // Non-string values throw IllegalStateException
        int intOffset = fieldOffset.applyAsInt("intValue");
        assertThatThrownBy(() -> VariantDecoder.getStringOffset(data, intOffset)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> VariantDecoder.getStringLength(data, intOffset)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> VariantDecoder.getStringOffset(data, 0)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> VariantDecoder.getStringLength(data, 0)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> VariantDecoder.getStringOffset(Variant.EMPTY_ARRAY.data(), 0)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> VariantDecoder.getStringLength(Variant.EMPTY_ARRAY.data(), 0)).isInstanceOf(IllegalStateException.class);

        // Truncated short string: header declares 5 bytes, only 2 payload bytes present
        Slice truncatedShort = wrappedBuffer(shortStringHeader(5), (byte) 'a', (byte) 'b');
        assertThatThrownBy(() -> VariantDecoder.getStringLength(truncatedShort, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VariantDecoder.getString(truncatedShort, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VariantDecoder.getStringUtf8(truncatedShort, 0)).isInstanceOf(IllegalArgumentException.class);

        // Truncated long string header (< 5 bytes)
        Slice truncatedLongHeader = wrappedBuffer(primitiveHeader(Header.PrimitiveType.STRING), (byte) 1, (byte) 0);
        assertThatThrownBy(() -> VariantDecoder.getStringOffset(truncatedLongHeader, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VariantDecoder.getStringLength(truncatedLongHeader, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VariantDecoder.getString(truncatedLongHeader, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VariantDecoder.getStringUtf8(truncatedLongHeader, 0)).isInstanceOf(IllegalArgumentException.class);

        // Long string with negative length (-1)
        Slice negativeLongLength = wrappedBuffer(
                primitiveHeader(Header.PrimitiveType.STRING),
                (byte) 0xFF,
                (byte) 0xFF,
                (byte) 0xFF,
                (byte) 0xFF);
        assertThatThrownBy(() -> VariantDecoder.getStringLength(negativeLongLength, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VariantDecoder.getString(negativeLongLength, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VariantDecoder.getStringUtf8(negativeLongLength, 0)).isInstanceOf(IllegalArgumentException.class);

        // Long string with length exceeding slice size
        Slice truncatedLongPayload = wrappedBuffer(
                primitiveHeader(Header.PrimitiveType.STRING),
                (byte) 10,
                (byte) 0,
                (byte) 0,
                (byte) 0,
                (byte) 'a',
                (byte) 'b');
        assertThatThrownBy(() -> VariantDecoder.getStringLength(truncatedLongPayload, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VariantDecoder.getString(truncatedLongPayload, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VariantDecoder.getStringUtf8(truncatedLongPayload, 0)).isInstanceOf(IllegalArgumentException.class);
    }

    private static void assertOffsetString(Slice data, int offset, String expected, int expectedHeaderSize)
    {
        Slice expectedSlice = utf8Slice(expected);
        int stringOffset = VariantDecoder.getStringOffset(data, offset);
        int stringLength = VariantDecoder.getStringLength(data, offset);
        assertThat(stringOffset).isEqualTo(offset + expectedHeaderSize);
        assertThat(stringLength).isEqualTo(expectedSlice.length());
        assertThat(data.slice(stringOffset, stringLength)).isEqualTo(expectedSlice);
        assertThat(VariantDecoder.getString(data, offset)).isEqualTo(expectedSlice);
        assertThat(VariantDecoder.getStringUtf8(data, offset)).isEqualTo(expected);
        assertThat(VariantDecoder.stringEquals(data, offset, expectedSlice)).isTrue();
    }

    @Test
    void testOffsetBasedObjectFieldLookup()
    {
        // Empty object
        assertThat(VariantDecoder.getObjectFieldCount(Variant.EMPTY_OBJECT.data(), 0)).isEqualTo(0);
        assertThat(VariantDecoder.getObjectFieldOffset(Variant.EMPTY_OBJECT.metadata(), Variant.EMPTY_OBJECT.data(), 0, utf8Slice("a"))).isEqualTo(-1);

        // Large sorted object (> 255 fields, 2-byte field IDs, binary search) nested inside an outer object
        Map<Slice, Variant> largeFields = new HashMap<>();
        for (int i = 0; i < 300; i++) {
            largeFields.put(utf8Slice("f%03d".formatted(i)), Variant.ofInt(i));
        }
        Variant nested = Variant.ofObject(Map.of(
                utf8Slice("empty"), Variant.EMPTY_OBJECT,
                utf8Slice("large"), Variant.ofObject(largeFields),
                utf8Slice("small"), Variant.ofObject(Map.of(
                        utf8Slice("f000"), Variant.ofInt(10),
                        utf8Slice("f299"), Variant.ofInt(20)))));
        Metadata metadata = nested.metadata();
        Slice data = nested.data();
        assertThat(metadata.isSorted()).isTrue();

        int emptyOffset = VariantDecoder.getObjectFieldOffset(metadata, data, 0, utf8Slice("empty"));
        assertThat(VariantDecoder.getObjectFieldCount(data, emptyOffset)).isEqualTo(0);
        assertThat(VariantDecoder.getObjectFieldOffset(metadata, data, emptyOffset, utf8Slice("f000"))).isEqualTo(-1);
        assertThat(VariantDecoder.getObjectFieldOffset(metadata, data, emptyOffset, metadata.id(utf8Slice("f000")))).isEqualTo(-1);

        int smallOffset = VariantDecoder.getObjectFieldOffset(metadata, data, 0, utf8Slice("small"));
        assertThat(VariantDecoder.getObjectFieldCount(data, smallOffset)).isEqualTo(2);
        assertThat(VariantDecoder.getInt(data, VariantDecoder.getObjectFieldOffset(metadata, data, smallOffset, utf8Slice("f000")))).isEqualTo(10);
        assertThat(VariantDecoder.getInt(data, VariantDecoder.getObjectFieldOffset(metadata, data, smallOffset, utf8Slice("f299")))).isEqualTo(20);
        // Key exists in metadata dictionary, but is absent from the small object (exercises early exit in sorted linear scan)
        assertThat(VariantDecoder.getObjectFieldOffset(metadata, data, smallOffset, utf8Slice("f100"))).isEqualTo(-1);
        assertThat(VariantDecoder.getObjectFieldOffset(metadata, data, smallOffset, metadata.id(utf8Slice("f100")))).isEqualTo(-1);
        assertThat(VariantDecoder.getObjectFieldOffset(metadata, data, smallOffset, utf8Slice("missing"))).isEqualTo(-1);

        int largeOffset = VariantDecoder.getObjectFieldOffset(metadata, data, 0, utf8Slice("large"));
        assertThat(VariantDecoder.getObjectFieldCount(data, largeOffset)).isEqualTo(300);
        for (int index : new int[] {0, 1, 64, 150, 255, 256, 299}) {
            Slice key = utf8Slice("f%03d".formatted(index));
            int byName = VariantDecoder.getObjectFieldOffset(metadata, data, largeOffset, key);
            int byId = VariantDecoder.getObjectFieldOffset(metadata, data, largeOffset, metadata.id(key));
            assertThat(byName).isEqualTo(byId).isPositive();
            assertThat(VariantDecoder.getInt(data, byName)).isEqualTo(index);
        }
        assertThat(VariantDecoder.getObjectFieldOffset(metadata, data, largeOffset, utf8Slice("missing"))).isEqualTo(-1);
        assertThat(VariantDecoder.getObjectFieldOffset(metadata, data, largeOffset, metadata.id(utf8Slice("small")))).isEqualTo(-1);

        // Unsorted metadata (both <= 64 fields linear path and > 64 fields binary search path)
        for (int count : new int[] {5, 100}) {
            List<Slice> unsortedNames = new ArrayList<>(count + 1);
            for (int i = count - 1; i >= 0; i--) {
                unsortedNames.add(utf8Slice("k%03d".formatted(i)));
            }
            unsortedNames.add(utf8Slice("onlyInDictionary"));
            Metadata unsortedMetadata = Metadata.of(unsortedNames);
            assertThat(unsortedMetadata.isSorted()).isFalse();

            // Object field entries must still be sorted by field name, so field IDs run from count - 1 down to 0
            List<ObjectField> objectFields = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                int fieldId = count - 1 - i;
                objectFields.add(new ObjectField(fieldId, Variant.ofInt(i)));
            }
            Slice unsortedObjectData = encodeObjectWithSortedFields(objectFields);
            assertThat(VariantDecoder.getObjectFieldCount(unsortedObjectData, 0)).isEqualTo(count);
            for (int i : new int[] {0, count / 2, count - 1}) {
                Slice key = utf8Slice("k%03d".formatted(i));
                int fieldId = count - 1 - i;
                int byName = VariantDecoder.getObjectFieldOffset(unsortedMetadata, unsortedObjectData, 0, key);
                int byId = VariantDecoder.getObjectFieldOffset(unsortedMetadata, unsortedObjectData, 0, fieldId);
                assertThat(byName).isEqualTo(byId).isPositive();
                assertThat(VariantDecoder.getInt(unsortedObjectData, byName)).isEqualTo(i);
            }
            assertThat(VariantDecoder.getObjectFieldOffset(unsortedMetadata, unsortedObjectData, 0, utf8Slice("absent"))).isEqualTo(-1);
            assertThat(VariantDecoder.getObjectFieldOffset(unsortedMetadata, unsortedObjectData, 0, count)).isEqualTo(-1);
        }

        // Small object under a 60-name sorted dictionary (exercises linear name compare under a shared document dictionary)
        List<Slice> sixtyNames = IntStream.range(0, 60).mapToObj(i -> utf8Slice("d%02d".formatted(i))).toList();
        Metadata sixtyNameMetadata = Metadata.of(sixtyNames);
        assertThat(sixtyNameMetadata.isSorted()).isTrue();
        Slice smallSharedDictObject = encodeObjectWithSortedFields(List.of(
                new ObjectField(5, Variant.ofInt(50)),
                new ObjectField(25, Variant.ofInt(250)),
                new ObjectField(55, Variant.ofInt(550))));
        assertThat(VariantDecoder.getInt(smallSharedDictObject, VariantDecoder.getObjectFieldOffset(sixtyNameMetadata, smallSharedDictObject, 0, utf8Slice("d05")))).isEqualTo(50);
        assertThat(VariantDecoder.getInt(smallSharedDictObject, VariantDecoder.getObjectFieldOffset(sixtyNameMetadata, smallSharedDictObject, 0, utf8Slice("d25")))).isEqualTo(250);
        assertThat(VariantDecoder.getInt(smallSharedDictObject, VariantDecoder.getObjectFieldOffset(sixtyNameMetadata, smallSharedDictObject, 0, utf8Slice("d55")))).isEqualTo(550);
        assertThat(VariantDecoder.getObjectFieldOffset(sixtyNameMetadata, smallSharedDictObject, 0, utf8Slice("d30"))).isEqualTo(-1);
        assertThat(VariantDecoder.getObjectFieldOffset(sixtyNameMetadata, smallSharedDictObject, 0, utf8Slice("missing"))).isEqualTo(-1);

        // Off-spec small object with Java string order (U+1F600 emoji before U+FF71, opposite of UTF-8 byte order)
        // wrapped in an array so Variant remaps metadata into sorted UTF-8 order while preserving object entry order
        Variant offSpecObject = Variant.from(
                Metadata.from(wrappedBuffer(
                        (byte) 0x01,
                        (byte) 0x02,
                        (byte) 0x00,
                        (byte) 0x03,
                        (byte) 0x07,
                        (byte) 0xEF,
                        (byte) 0xBD,
                        (byte) 0xB1,
                        (byte) 0xF0,
                        (byte) 0x9F,
                        (byte) 0x98,
                        (byte) 0x80)),
                wrappedBuffer(
                        (byte) 0x02,
                        (byte) 0x02,
                        (byte) 0x01,
                        (byte) 0x00,
                        (byte) 0x00,
                        (byte) 0x02,
                        (byte) 0x04,
                        (byte) 0x05,
                        (byte) 0x61,
                        (byte) 0x05,
                        (byte) 0x62));
        Variant wrappedOffSpec = Variant.ofArray(List.of(offSpecObject));
        assertThat(wrappedOffSpec.metadata().isSorted()).isTrue();
        int offSpecElementOffset = VariantDecoder.getArrayElementOffset(wrappedOffSpec.data(), 0, 0);
        int halfWidthFieldOffset = VariantDecoder.getObjectFieldOffset(wrappedOffSpec.metadata(), wrappedOffSpec.data(), offSpecElementOffset, utf8Slice("\uFF71"));
        assertThat(halfWidthFieldOffset).isPositive();
        assertThat(VariantDecoder.getStringUtf8(wrappedOffSpec.data(), halfWidthFieldOffset)).isEqualTo("b");
        int emojiFieldOffset = VariantDecoder.getObjectFieldOffset(wrappedOffSpec.metadata(), wrappedOffSpec.data(), offSpecElementOffset, utf8Slice("\uD83D\uDE00"));
        assertThat(emojiFieldOffset).isPositive();
        assertThat(VariantDecoder.getStringUtf8(wrappedOffSpec.data(), emojiFieldOffset)).isEqualTo("a");

        assertThatThrownBy(() -> VariantDecoder.getObjectFieldOffset(metadata, data, 0, -1)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VariantDecoder.getObjectFieldOffset(metadata, data, 0, metadata.dictionarySize())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VariantDecoder.getObjectFieldCount(Variant.EMPTY_ARRAY.data(), 0)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> VariantDecoder.getObjectFieldOffset(metadata, Variant.EMPTY_ARRAY.data(), 0, utf8Slice("a"))).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> VariantDecoder.getObjectFieldOffset(metadata, Variant.EMPTY_ARRAY.data(), 0, 0)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void testOffsetBasedArrayReads()
    {
        assertThat(VariantDecoder.getArrayLength(Variant.EMPTY_ARRAY.data(), 0)).isEqualTo(0);
        assertThatThrownBy(() -> VariantDecoder.getArrayElementOffset(Variant.EMPTY_ARRAY.data(), 0, 0)).isInstanceOf(IndexOutOfBoundsException.class);

        List<Variant> largeElements = IntStream.range(0, 300).mapToObj(Variant::ofInt).toList();
        Variant container = Variant.ofObject(Map.of(
                utf8Slice("small"), Variant.ofArray(List.of(Variant.ofString("first"), Variant.ofInt(42))),
                utf8Slice("large"), Variant.ofArray(largeElements)));
        Metadata metadata = container.metadata();
        Slice data = container.data();

        int smallArrayOffset = VariantDecoder.getObjectFieldOffset(metadata, data, 0, utf8Slice("small"));
        assertThat(VariantDecoder.getArrayLength(data, smallArrayOffset)).isEqualTo(2);
        assertThat(VariantDecoder.getStringUtf8(data, VariantDecoder.getArrayElementOffset(data, smallArrayOffset, 0))).isEqualTo("first");
        assertThat(VariantDecoder.getInt(data, VariantDecoder.getArrayElementOffset(data, smallArrayOffset, 1))).isEqualTo(42);
        assertThatThrownBy(() -> VariantDecoder.getArrayElementOffset(data, smallArrayOffset, -1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> VariantDecoder.getArrayElementOffset(data, smallArrayOffset, 2)).isInstanceOf(IndexOutOfBoundsException.class);

        int largeArrayOffset = VariantDecoder.getObjectFieldOffset(metadata, data, 0, utf8Slice("large"));
        assertThat(VariantDecoder.getArrayLength(data, largeArrayOffset)).isEqualTo(300);
        for (int index : new int[] {0, 1, 255, 256, 299}) {
            assertThat(VariantDecoder.getInt(data, VariantDecoder.getArrayElementOffset(data, largeArrayOffset, index))).isEqualTo(index);
        }
        assertThatThrownBy(() -> VariantDecoder.getArrayElementOffset(data, largeArrayOffset, 300)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> VariantDecoder.getArrayLength(data, 0)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> VariantDecoder.getArrayElementOffset(data, 0, 0)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void testObjectVariantEncodingWithOutOfOrderValueRegion()
    {
        Variant variant = objectVariantWithValueOrder(
                List.of("flag", "id", "vc"),
                List.of(Variant.ofBoolean(true), Variant.ofByte((byte) 42), Variant.ofString("x")),
                List.of(1, 2, 0));

        Slice metadataSlice = variant.metadata().toSlice();
        Slice valueSlice = variant.data();

        VariantMetadata icebergMetadata = VariantMetadata.from(metadataSlice.toByteBuffer().order(ByteOrder.LITTLE_ENDIAN));
        VariantObject icebergObject = (VariantObject) VariantValue.from(icebergMetadata, valueSlice.toByteBuffer().order(ByteOrder.LITTLE_ENDIAN));
        assertThat(ImmutableList.copyOf(icebergObject.fieldNames())).isEqualTo(List.of("flag", "id", "vc"));

        assertThat(variant.getObjectFieldCount()).isEqualTo(3);
        assertThat(variant.objectFieldNames().map(Slice::toStringUtf8).toList()).isEqualTo(List.of("flag", "id", "vc"));
        assertThat(variant.objectValues().map(Variant::toObject).toList()).isEqualTo(List.of(true, (byte) 42, "x"));
        assertThat(variant.getObjectField(utf8Slice("flag"))).hasValueSatisfying(value -> assertThat(value.getBoolean()).isTrue());
        assertThat(variant.getObjectField(utf8Slice("id"))).hasValueSatisfying(value -> assertThat(value.getByte()).isEqualTo((byte) 42));
        assertThat(variant.getObjectField(utf8Slice("vc"))).hasValueSatisfying(value -> assertThat(value.getStringUtf8()).isEqualTo("x"));
        assertThat(variant.objectFields()
                .map(field -> Map.entry(variant.metadata().get(field.fieldId()).toStringUtf8(), field.value().toObject()))
                .toList())
                .isEqualTo(List.of(Map.entry("flag", true), Map.entry("id", (byte) 42), Map.entry("vc", "x")));
        assertThat(variant.toObject()).isEqualTo(Map.of("flag", true, "id", (byte) 42, "vc", "x"));
        assertEqualAndSameHash(variant, Variant.fromObject(Map.of("flag", true, "id", 42, "vc", "x")));
    }

    @Test
    void testObjectVariantEncodingWithOutOfOrderValueRegionAndFieldRemapper()
    {
        Variant variant = objectVariantWithValueOrder(
                List.of("flag", "id", "vc"),
                List.of(Variant.ofBoolean(true), Variant.ofByte((byte) 42), Variant.ofString("x")),
                List.of(1, 2, 0));

        // Run the variant through the remapper. This verifies the remapper code can process variants with
        // fields not written in canonical order.
        Metadata.Builder metadataBuilder = Metadata.builder();
        VariantFieldRemapper remapper = VariantFieldRemapper.create(variant, metadataBuilder);
        Metadata.Builder.SortedMetadata sortedMetadata = metadataBuilder.buildSorted();
        remapper.finalize(sortedMetadata.sortedFieldIdMapping());

        Slice remappedData = Slices.allocate(remapper.size());
        assertThat(remapper.write(remappedData, 0)).isEqualTo(remappedData.length());

        Variant remapped = Variant.from(sortedMetadata.metadata(), remappedData);
        assertThat(remapped.toObject()).isEqualTo(Map.of("flag", true, "id", (byte) 42, "vc", "x"));
        assertEqualAndSameHash(remapped, variant);
    }

    @Test
    void testFromObjectMapKeyValidation()
    {
        Map<Object, Object> nonStringKey = new HashMap<>();
        nonStringKey.put(123, 1);
        assertThatThrownBy(() -> Variant.fromObject(nonStringKey))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Map key must be a String");

        Map<Object, Object> nullKey = new HashMap<>();
        nullKey.put(null, 1);
        assertThatThrownBy(() -> Variant.fromObject(nullKey))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Map key is null");
    }

    @Test
    void testEqualsShortStringAndLongStringAreEquivalent()
    {
        Slice utf8 = utf8Slice("abc");

        // Short-string encoding (VariantEncoder will pick short string)
        Slice shortEncoded = Slices.allocate(1 + utf8.length());
        assertThat(VariantEncoder.encodeString(utf8, shortEncoded, 0)).isEqualTo(1 + utf8.length());
        Variant shortVariant = Variant.from(EMPTY_METADATA, shortEncoded);

        // Long-string encoding forced: [header][int length][bytes]
        Slice longEncoded = Slices.allocate(1 + Integer.BYTES + utf8.length());
        longEncoded.setByte(0, Header.primitiveHeader(Header.PrimitiveType.STRING));
        longEncoded.setInt(1, utf8.length());
        longEncoded.setBytes(1 + Integer.BYTES, utf8);
        Variant longVariant = Variant.from(EMPTY_METADATA, longEncoded);

        assertEqualAndSameHash(shortVariant, longVariant);
    }

    @Test
    void testEqualsIntAndDecimalAreEquivalent()
    {
        Variant intVariant = Variant.ofByte((byte) 1);

        // decimal16 scale=2, unscaled=100
        Slice decimalEncoded = Slices.allocate(ENCODED_DECIMAL16_SIZE);
        encodeDecimal16(0, 100, 2, decimalEncoded, 0);
        Variant decimalVariant = Variant.from(EMPTY_METADATA, decimalEncoded);

        assertEqualAndSameHash(intVariant, decimalVariant);
    }

    @Test
    void testEqualsTimestampUtcMicrosAndNanosAreEquivalentWhenExactlyRepresentable()
    {
        long micros = 1_700_000_000_000_000L;
        long nanos = micros * 1_000L;

        Variant microsVariant = Variant.ofTimestampMicrosUtc(micros);
        Variant nanosVariant = Variant.ofTimestampNanosUtc(nanos);

        assertEqualAndSameHash(microsVariant, nanosVariant);
    }

    @Test
    void testEqualsTimestampUtcMicrosAndNanosNotEquivalentWhenNanosHasSubMicroRemainder()
    {
        long micros = 1_700_000_000_000_000L;
        long nanos = micros * 1_000L + 1; // not representable in micros

        Variant microsVariant = Variant.ofTimestampMicrosUtc(micros);
        Variant nanosVariant = Variant.ofTimestampNanosUtc(nanos);

        assertThat(microsVariant).isNotEqualTo(nanosVariant);
    }

    @Test
    void testFloatAndDoubleAreEquivalentWhenNumericallyEqual()
    {
        assertEqualAndSameHash(Variant.ofFloat(1.0f), Variant.ofDouble(1.0));
        assertEqualAndSameHash(Variant.ofFloat(-0.0f), Variant.ofDouble(0.0));
        assertEqualAndSameHash(Variant.ofFloat(Float.MIN_VALUE), Variant.ofDouble((double) Float.MIN_VALUE));
    }

    @Test
    void testEqualsNumericExactAndFloatingWhenExactlyRepresentable()
    {
        for (long value : List.of(-1L, 0L, 1L, 42L, 1L << 40, 1L << 53)) {
            assertEqualAndSameHash(Variant.ofDouble((double) value), Variant.ofLong(value));
        }
        for (int value : List.of(-1, 0, 1, 42, 1 << 20)) {
            assertEqualAndSameHash(Variant.ofFloat((float) value), Variant.ofInt(value));
        }

        for (String decimalString : List.of("0.5", "0.25", "0.125", "1.5", "-1.25", "10.75")) {
            BigDecimal decimal = new BigDecimal(decimalString);
            assertEqualAndSameHash(Variant.ofDouble(decimal.doubleValue()), decimal);
        }
        assertEqualAndSameHash(Variant.ofFloat(0.5f), new BigDecimal("0.5"));

        BigInteger largeExactInteger = BigInteger.ONE.shiftLeft(70);
        assertEqualAndSameHash(
                Variant.ofDouble(Math.scalb(1.0, 70)),
                Variant.ofDecimal(new BigDecimal(largeExactInteger, 0)));
    }

    @Test
    void testEqualsNumericExactAndFloatingWhenNotExactlyRepresentable()
    {
        for (String decimalString : List.of("0.1", "0.2", "0.3", "0.7", "1.1")) {
            BigDecimal decimal = new BigDecimal(decimalString);
            assertNotEqualAndDifferentHash(Variant.ofDouble(decimal.doubleValue()), decimal);
            assertNotEqualAndDifferentHash(Variant.ofFloat(decimal.floatValue()), decimal);
        }

        assertThat(Variant.ofDouble(Double.MIN_VALUE)).isNotEqualTo(Variant.ofDecimal(BigDecimal.ZERO));
        assertThat(Variant.ofFloat(Float.MIN_VALUE)).isNotEqualTo(Variant.ofDecimal(BigDecimal.ZERO));
    }

    @Test
    void testEqualsNumericInfinityAndNaNAcrossFloatingTypes()
    {
        assertEqualAndSameHash(Variant.ofFloat(Float.POSITIVE_INFINITY), Variant.ofDouble(Double.POSITIVE_INFINITY));
        assertEqualAndSameHash(Variant.ofFloat(Float.NEGATIVE_INFINITY), Variant.ofDouble(Double.NEGATIVE_INFINITY));

        assertThat(Variant.ofDouble(Double.POSITIVE_INFINITY)).isNotEqualTo(Variant.ofLong(Long.MAX_VALUE));
        assertThat(Variant.ofDouble(Double.NEGATIVE_INFINITY)).isNotEqualTo(Variant.ofLong(Long.MIN_VALUE));

        assertThat(Variant.ofFloat(Float.NaN)).isNotEqualTo(Variant.ofDouble(Double.NaN));
    }

    @Test
    void testEqualsNumericDecimal16LargeScaleExactLongViaDouble()
    {
        Slice encoded = Slices.allocate(ENCODED_DECIMAL16_SIZE);
        encodeDecimal16(BigInteger.TEN.pow(19), 19, encoded, 0);
        Variant decimal = Variant.from(EMPTY_METADATA, encoded);

        assertEqualAndSameHash(decimal, Variant.ofDouble(1.0));
        assertEqualAndSameHash(decimal, Variant.ofDouble(1.0f));
    }

    @Test
    void testEqualsNumericDecimal16LargeScaleLongMultiplyOverflowViaDouble()
    {
        Slice encoded = Slices.allocate(ENCODED_DECIMAL16_SIZE);
        encodeDecimal16(BigInteger.ONE, 38, encoded, 0);
        Variant decimal = Variant.from(EMPTY_METADATA, encoded);

        // In decimal-vs-floating comparison this goes through the exact-long route for 2.0,
        // and value * 10^38 overflows Int128 during the DECIMAL16 exact-multiple check.
        assertThat(decimal).isNotEqualTo(Variant.ofDouble(2.0));
        assertThat(decimal).isNotEqualTo(Variant.ofDouble(-2.0));
    }

    @Test
    void testEqualsNumericLargeMagnitudeDoubleCannotConvertToDecimal128Exact()
    {
        assertThat(Variant.ofLong(0)).isNotEqualTo(Variant.ofDouble(1e38));
        assertThat(Variant.ofLong(0)).isNotEqualTo(Variant.ofDouble(-1e38));
    }

    @Test
    void testEqualsNumericDoubleDecimalConversionOverflowFallsBackToNotEqual()
    {
        double value = Math.scalb((double) ((1L << 53) - 1), -38);
        assertThat(Variant.ofLong(0)).isNotEqualTo(Variant.ofDouble(value));
        assertThat(Variant.ofLong(0)).isNotEqualTo(Variant.ofDouble(-value));
    }

    @Test
    void testEqualsNumericZeroDecimal16HighScaleCanonicalizesWithIntegerZero()
    {
        Slice encoded = Slices.allocate(ENCODED_DECIMAL16_SIZE);
        encodeDecimal16(BigInteger.ZERO, 38, encoded, 0);
        Variant decimalZero = Variant.from(EMPTY_METADATA, encoded);

        assertEqualAndSameHash(decimalZero, Variant.ofLong(0));
        assertEqualAndSameHash(decimalZero, Variant.ofDouble(0.0));
        assertEqualAndSameHash(decimalZero, Variant.ofDouble(-0.0));
    }

    @Test
    void testDoubleNaNPayloadsHashEqualButAreNotEqual()
    {
        Variant nan1 = Variant.ofDouble(Double.longBitsToDouble(0x7FF8_0000_0000_0001L));
        Variant nan2 = Variant.ofDouble(Double.longBitsToDouble(0x7FF8_0000_0000_0002L));

        assertThat(nan1).isNotEqualTo(nan2);
        assertThat(nan1.longHashCode()).isEqualTo(nan2.longHashCode());
    }

    @Test
    void testEqualsObjectWhenMetadataDictionariesDiffer()
    {
        Variant left = Variant.from(
                Metadata.of(List.of(utf8Slice("a"), utf8Slice("b"))),
                encodeObjectWithSortedFields(List.of(
                        new ObjectField(0, Variant.ofInt(123)),
                        new ObjectField(1, Variant.ofString("hello")))));
        Variant right = Variant.from(
                Metadata.of(List.of(utf8Slice("b"), utf8Slice("a"))),
                encodeObjectWithSortedFields(List.of(
                        new ObjectField(1, Variant.ofInt(123)),
                        new ObjectField(0, Variant.ofString("hello")))));

        // ensure we got different metadata dictionaries
        assertThat(left.metadata().get(0)).isNotEqualTo(right.metadata().get(0));
        assertThat(left.metadata().get(1)).isNotEqualTo(right.metadata().get(1));

        assertEqualAndSameHash(left, right);
    }

    private static void assertEqualAndSameHash(Variant leftValue, Variant rightValue)
    {
        assertThat(leftValue).isEqualTo(rightValue);
        assertThat(leftValue.longHashCode()).isEqualTo(rightValue.longHashCode());
        // some implementations have separate left and right side handling, so check both directions
        assertThat(rightValue).isEqualTo(leftValue);
        assertThat(rightValue.longHashCode()).isEqualTo(leftValue.longHashCode());

        Variant leftArray = Variant.ofArray(List.of(leftValue));
        Variant rightArray = Variant.ofArray(List.of(rightValue));
        assertThat(leftArray).isEqualTo(rightArray);
        assertThat(leftArray.longHashCode()).isEqualTo(rightArray.longHashCode());
        assertThat(rightArray).isEqualTo(leftArray);
        assertThat(rightArray.longHashCode()).isEqualTo(leftArray.longHashCode());

        Variant leftObject = Variant.ofObject(Map.of(utf8Slice("field"), leftValue));
        Variant rightObject = Variant.ofObject(Map.of(utf8Slice("field"), rightValue));
        assertThat(leftObject).isEqualTo(rightObject);
        assertThat(leftObject.longHashCode()).isEqualTo(rightObject.longHashCode());
        assertThat(rightObject).isEqualTo(leftObject);
        assertThat(rightObject.longHashCode()).isEqualTo(leftObject.longHashCode());
    }

    private static void assertEqualAndSameHash(Variant leftValue, BigDecimal bigDecimal)
    {
        for (Variant rightValue : allDecimalEncodings(bigDecimal)) {
            assertEqualAndSameHash(leftValue, rightValue);
        }
    }

    private static void assertNotEqualAndDifferentHash(Variant leftValue, Variant rightValue)
    {
        assertThat(leftValue).isNotEqualTo(rightValue);
        assertThat(leftValue.longHashCode()).isNotEqualTo(rightValue.longHashCode());
        // some implementations have separate left and right side handling, so check both directions
        assertThat(rightValue).isNotEqualTo(leftValue);
        assertThat(rightValue.longHashCode()).isNotEqualTo(leftValue.longHashCode());
    }

    private static void assertNotEqualAndDifferentHash(Variant leftValue, BigDecimal bigDecimal)
    {
        for (Variant rightValue : allDecimalEncodings(bigDecimal)) {
            assertNotEqualAndDifferentHash(leftValue, rightValue);
        }
    }

    private static List<Variant> allDecimalEncodings(BigDecimal bigDecimal)
    {
        List<Variant> variants = new ArrayList<>();
        BigInteger unscaled = bigDecimal.unscaledValue();
        int scale = bigDecimal.scale();
        if (unscaled.bitLength() < 32) {
            Slice data = Slices.allocate(ENCODED_DECIMAL4_SIZE);
            encodeDecimal4(unscaled.intValue(), scale, data, 0);
            variants.add(Variant.from(EMPTY_METADATA, data));
        }
        if (unscaled.bitLength() < 64) {
            Slice data = Slices.allocate(ENCODED_DECIMAL8_SIZE);
            encodeDecimal8(unscaled.longValue(), scale, data, 0);
            variants.add(Variant.from(EMPTY_METADATA, data));
        }
        if (unscaled.bitLength() > 128) {
            throw new IllegalArgumentException("Decimal precision out of range: " + unscaled.bitLength());
        }
        Slice data = Slices.allocate(ENCODED_DECIMAL16_SIZE);
        encodeDecimal16(unscaled, scale, data, 0);
        variants.add(Variant.from(EMPTY_METADATA, data));
        return variants;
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

    private static Variant objectVariantWithValueOrder(List<String> fieldNames, List<Variant> fieldValues, List<Integer> physicalOrder)
    {
        assertThat(fieldNames).hasSameSizeAs(fieldValues);
        assertThat(physicalOrder).hasSize(fieldValues.size());

        int fieldCount = fieldValues.size();
        int[] seen = new int[fieldCount];
        int[] valueOffsets = new int[fieldCount];
        int totalLength = 0;
        for (int logicalIndex : physicalOrder) {
            checkArgument(logicalIndex >= 0 && logicalIndex < fieldCount, () -> "Invalid field index: " + logicalIndex);
            checkArgument(++seen[logicalIndex] == 1, () -> "Duplicate field index: " + logicalIndex);
            valueOffsets[logicalIndex] = totalLength;
            totalLength += fieldValues.get(logicalIndex).data().length();
        }
        for (int logicalIndex = 0; logicalIndex < fieldCount; logicalIndex++) {
            checkArgument(seen[logicalIndex] == 1, "Missing field index: " + logicalIndex);
        }

        Metadata metadata = Metadata.of(fieldNames.stream().map(Slices::utf8Slice).toList());
        int fieldIdSize = getOffsetSize(fieldCount - 1);
        int offsetSize = getOffsetSize(totalLength);
        boolean large = fieldCount > 255;

        int headerSize = encodedObjectSize(fieldCount - 1, fieldCount, totalLength) - totalLength;
        Slice data = Slices.allocate(headerSize + totalLength);

        int position = 0;
        data.setByte(position, Header.objectHeader(fieldIdSize, offsetSize, large));
        position++;
        if (large) {
            data.setInt(position, fieldCount);
            position += Integer.BYTES;
        }
        else {
            data.setByte(position, (byte) fieldCount);
            position++;
        }

        for (int fieldId = 0; fieldId < fieldCount; fieldId++) {
            writeOffset(data, position, fieldId, fieldIdSize);
            position += fieldIdSize;
        }
        for (int fieldId = 0; fieldId < fieldCount; fieldId++) {
            writeOffset(data, position, valueOffsets[fieldId], offsetSize);
            position += offsetSize;
        }
        writeOffset(data, position, totalLength, offsetSize);

        int writePosition = headerSize;
        for (int logicalIndex : physicalOrder) {
            Slice fieldValue = fieldValues.get(logicalIndex).data();
            data.setBytes(writePosition, fieldValue);
            writePosition += fieldValue.length();
        }

        return Variant.from(metadata, data);
    }

    @Test
    void testTruncatedAndMalformedBounds()
    {
        Metadata singleFieldMetadata = Metadata.of(List.of(utf8Slice("a")));
        Variant validInt = Variant.ofInt(1);
        Variant validString = Variant.ofString("abcdef");
        Variant validBinary = Variant.ofBinary(wrappedBuffer((byte) 1, (byte) 2, (byte) 3));
        Variant validArray = Variant.ofArray(List.of(Variant.ofInt(1)));
        Variant validObject = Variant.ofObject(Map.of(utf8Slice("a"), Variant.ofInt(1)));
        Variant validDate = Variant.ofDate(LocalDate.of(2024, 1, 1));
        Variant validTime = Variant.ofTimeMicrosNtz(12345L);
        Variant validTimestamp = Variant.ofTimestampMicrosUtc(Instant.EPOCH);
        Variant validUuid = Variant.ofUuid(new UUID(1, 2));

        // Each case encodes a malformed value in the first N bytes, followed by trailing page bytes
        // from a valid sibling row so unchecked reads would silently cross the row boundary.

        record MalformedCase(
                String name,
                Metadata metadata,
                Slice malformedBytes,
                Variant matchingValid,
                boolean testValueSize,
                boolean testSelfEqualityOnly) {}

        // Large array with count = Integer.MAX_VALUE and 2-byte offsets padded to 32,772 bytes:
        // without (count + 1L), (int) (count + 1) * 2 overflows so the old check returned 32,772 instead of throwing.

        Slice largeArrayOverflowCount = Slices.allocate(32_772);
        largeArrayOverflowCount.setByte(0, Header.arrayHeader(2, true));
        largeArrayOverflowCount.setInt(1, Integer.MAX_VALUE);

        // Large object with count = Integer.MAX_VALUE and 2-byte IDs/offsets padded to 65,538 bytes:
        // without (count + 1L), (int) (count + 1) * 2 overflows so the old check returned 65,538 instead of throwing.
        Slice largeObjectOverflowCount = Slices.allocate(65_538);
        largeObjectOverflowCount.setByte(0, Header.objectHeader(2, 2, true));
        largeObjectOverflowCount.setInt(1, Integer.MAX_VALUE);

        // Large array with negative count
        Slice largeArrayNegativeCount = Slices.allocate(16);
        largeArrayNegativeCount.setByte(0, Header.arrayHeader(1, true));
        largeArrayNegativeCount.setInt(1, -1);

        // Large object with negative count
        Slice largeObjectNegativeCount = Slices.allocate(16);
        largeObjectNegativeCount.setByte(0, Header.objectHeader(1, 1, true));
        largeObjectNegativeCount.setInt(1, -1);

        // Array with 4-byte negative element offset (0x80000000)
        Slice arrayNegativeElementOffset = Slices.allocate(1 + 1 + 2 * 4 + 2);
        arrayNegativeElementOffset.setByte(0, Header.arrayHeader(4, false));
        arrayNegativeElementOffset.setByte(1, 1);
        arrayNegativeElementOffset.setInt(2, Integer.MIN_VALUE);
        arrayNegativeElementOffset.setInt(6, 2);
        arrayNegativeElementOffset.setByte(10, Header.primitiveHeader(PrimitiveType.INT8));
        arrayNegativeElementOffset.setByte(11, 1);

        // Object with 4-byte negative field offset (0x80000000)
        Slice objectNegativeFieldOffset = Slices.allocate(1 + 1 + 1 + 2 * 4 + 2);
        objectNegativeFieldOffset.setByte(0, Header.objectHeader(1, 4, false));
        objectNegativeFieldOffset.setByte(1, 1);
        objectNegativeFieldOffset.setByte(2, 0);
        objectNegativeFieldOffset.setInt(3, Integer.MIN_VALUE);
        objectNegativeFieldOffset.setInt(7, 2);
        objectNegativeFieldOffset.setByte(11, Header.primitiveHeader(PrimitiveType.INT8));
        objectNegativeFieldOffset.setByte(12, 1);

        // Array with element offset exceeding end
        Slice arrayOutOfBoundsElementOffset = wrappedBuffer(
                Header.arrayHeader(1, false),
                (byte) 1,
                (byte) 50,
                (byte) 2,
                Header.primitiveHeader(PrimitiveType.INT8),
                (byte) 1);

        // Object with field offset exceeding end
        Slice objectOutOfBoundsFieldOffset = wrappedBuffer(
                Header.objectHeader(1, 1, false),
                (byte) 1,
                (byte) 0,
                (byte) 50,
                (byte) 2,
                Header.primitiveHeader(PrimitiveType.INT8),
                (byte) 1);

        // Dictionary with one entry whose name range [0, 1) has no bytes
        Metadata nameOutsideDictionaryMetadata = Metadata.from(wrappedBuffer(Header.metadataHeader(false, 1), (byte) 1, (byte) 0, (byte) 1));
        Slice nameOutsideDictionaryObject = wrappedBuffer(Header.objectHeader(1, 1, false), (byte) 1, (byte) 0, (byte) 0, (byte) 1, Header.primitiveHeader(PrimitiveType.NULL));

        // Primitive type id 21 is one past UUID, the highest defined id
        List<MalformedCase> cases = List.of(
                new MalformedCase("empty", EMPTY_METADATA, Slices.EMPTY_SLICE, validInt, true, false),
                new MalformedCase("unknown primitive type id", EMPTY_METADATA, wrappedBuffer((byte) (21 << 2), (byte) 1), validInt, true, false),
                new MalformedCase("truncated int32", EMPTY_METADATA, wrappedBuffer(Header.primitiveHeader(PrimitiveType.INT32), (byte) 1), validInt, true, false),
                new MalformedCase("truncated int64", EMPTY_METADATA, wrappedBuffer(Header.primitiveHeader(PrimitiveType.INT64), (byte) 1, (byte) 2), validInt, true, false),
                new MalformedCase("truncated double", EMPTY_METADATA, wrappedBuffer(Header.primitiveHeader(PrimitiveType.DOUBLE), (byte) 1), validInt, true, false),
                new MalformedCase("truncated date", EMPTY_METADATA, wrappedBuffer(Header.primitiveHeader(PrimitiveType.DATE), (byte) 1), validDate, true, false),
                new MalformedCase("truncated time", EMPTY_METADATA, wrappedBuffer(Header.primitiveHeader(PrimitiveType.TIME_NTZ_MICROS), (byte) 1), validTime, true, false),
                new MalformedCase("truncated timestamp", EMPTY_METADATA, wrappedBuffer(Header.primitiveHeader(PrimitiveType.TIMESTAMP_UTC_MICROS), (byte) 1), validTimestamp, true, false),
                new MalformedCase("truncated uuid", EMPTY_METADATA, wrappedBuffer(Header.primitiveHeader(PrimitiveType.UUID), (byte) 1), validUuid, true, false),
                new MalformedCase("truncated short string", EMPTY_METADATA, wrappedBuffer(Header.shortStringHeader(6), (byte) 'a', (byte) 'b'), validString, true, false),
                new MalformedCase("truncated long string header", EMPTY_METADATA, wrappedBuffer(Header.primitiveHeader(PrimitiveType.STRING), (byte) 1), validString, true, false),
                new MalformedCase("truncated long string payload", EMPTY_METADATA, wrappedBuffer(Header.primitiveHeader(PrimitiveType.STRING), (byte) 10, (byte) 0, (byte) 0, (byte) 0, (byte) 'a'), validString, true, false),
                new MalformedCase("truncated binary payload", EMPTY_METADATA, wrappedBuffer(Header.primitiveHeader(PrimitiveType.BINARY), (byte) 10, (byte) 0, (byte) 0, (byte) 0, (byte) 1), validBinary, true, false),
                new MalformedCase("truncated array header", EMPTY_METADATA, wrappedBuffer(Header.arrayHeader(1, false)), validArray, true, false),
                new MalformedCase("truncated array offsets", EMPTY_METADATA, wrappedBuffer(Header.arrayHeader(1, false), (byte) 1, (byte) 0), validArray, true, false),
                new MalformedCase("truncated array total size", EMPTY_METADATA, wrappedBuffer(Header.arrayHeader(1, false), (byte) 1, (byte) 0, (byte) 10, (byte) 1), validArray, true, false),
                new MalformedCase("overflow array count", EMPTY_METADATA, largeArrayOverflowCount, validArray, true, true),
                new MalformedCase("negative array count", EMPTY_METADATA, largeArrayNegativeCount, validArray, true, false),
                new MalformedCase("negative array element offset", EMPTY_METADATA, arrayNegativeElementOffset, validArray, false, false),
                new MalformedCase("out-of-bounds array element offset", EMPTY_METADATA, arrayOutOfBoundsElementOffset, validArray, false, false),
                new MalformedCase("truncated object header", singleFieldMetadata, wrappedBuffer(Header.objectHeader(1, 1, false)), validObject, true, false),
                new MalformedCase("truncated object offsets", singleFieldMetadata, wrappedBuffer(Header.objectHeader(1, 1, false), (byte) 1, (byte) 0), validObject, true, false),
                new MalformedCase("truncated object total size", singleFieldMetadata, wrappedBuffer(Header.objectHeader(1, 1, false), (byte) 1, (byte) 0, (byte) 0, (byte) 10, (byte) 1), validObject, true, false),
                new MalformedCase("overflow object count", singleFieldMetadata, largeObjectOverflowCount, validObject, true, true),
                new MalformedCase("negative object count", singleFieldMetadata, largeObjectNegativeCount, validObject, true, false),
                new MalformedCase("negative object field offset", singleFieldMetadata, objectNegativeFieldOffset, validObject, false, false),
                new MalformedCase("out-of-bounds object field offset", singleFieldMetadata, objectOutOfBoundsFieldOffset, validObject, false, false),
                new MalformedCase("dangling field id", singleFieldMetadata, wrappedBuffer(Header.objectHeader(1, 1, false), (byte) 1, (byte) 1, (byte) 0, (byte) 1, Header.primitiveHeader(PrimitiveType.NULL)), validObject, false, false),
                new MalformedCase("field name outside dictionary", nameOutsideDictionaryMetadata, nameOutsideDictionaryObject, validObject, false, false));

        Slice padding = Slices.allocate(64);
        for (MalformedCase testCase : cases) {
            int rowOffset = 3;
            int rowLength = testCase.malformedBytes().length();
            Slice pageSlice = Slices.allocate(rowOffset + rowLength + padding.length());
            pageSlice.setBytes(rowOffset, testCase.malformedBytes());
            pageSlice.setBytes(rowOffset + rowLength, padding);

            if (testCase.testValueSize()) {
                assertThatThrownBy(() -> VariantDecoder.valueSize(pageSlice, rowOffset, rowLength))
                        .as("valueSize: %s", testCase.name())
                        .isInstanceOf(IllegalArgumentException.class);
            }

            assertThatThrownBy(() -> VariantUtils.hashCode(testCase.metadata(), pageSlice, rowOffset, rowLength))
                    .as("hashCode: %s", testCase.name())
                    .isInstanceOf(IllegalArgumentException.class);

            if (testCase.testSelfEqualityOnly()) {
                assertThatThrownBy(() -> VariantUtils.equals(
                        testCase.metadata(),
                        pageSlice,
                        rowOffset,
                        rowLength,
                        testCase.metadata(),
                        pageSlice,
                        rowOffset,
                        rowLength))
                        .as("equals(malformed, malformed): %s", testCase.name())
                        .isInstanceOf(IllegalArgumentException.class);
            }
            else {
                Variant valid = testCase.matchingValid();
                assertThatThrownBy(() -> VariantUtils.equals(
                        testCase.metadata(),
                        pageSlice,
                        rowOffset,
                        rowLength,
                        valid.metadata(),
                        valid.data(),
                        0,
                        valid.data().length()))
                        .as("equals(malformed, valid): %s", testCase.name())
                        .isInstanceOf(IllegalArgumentException.class);

                assertThatThrownBy(() -> VariantUtils.equals(
                        valid.metadata(),
                        valid.data(),
                        0,
                        valid.data().length(),
                        testCase.metadata(),
                        pageSlice,
                        rowOffset,
                        rowLength))
                        .as("equals(valid, malformed): %s", testCase.name())
                        .isInstanceOf(IllegalArgumentException.class);
            }
        }

        // Field lookup by name must also reject a field name outside the dictionary
        assertThatThrownBy(() -> Variant.from(nameOutsideDictionaryMetadata, nameOutsideDictionaryObject).getObjectField(utf8Slice("a")))
                .isInstanceOf(IllegalArgumentException.class);

        // Field lookup in an object over 64 fields searches the sorted dictionary by name, which must reject
        // a dictionary whose name bytes are cut off, even when the bytes after it hold the missing names
        Map<Slice, Variant> largeFields = new HashMap<>();
        for (int i = 0; i < 65; i++) {
            largeFields.put(utf8Slice("f%03d".formatted(i)), Variant.ofInt(i));
        }
        Variant largeObject = Variant.ofObject(largeFields);
        Slice largeMetadata = largeObject.metadata().toSlice();
        int largeDictionaryStart = largeMetadata.length() - largeFields.keySet().stream().mapToInt(Slice::length).sum();
        Slice largeMetadataPage = Slices.allocate(largeMetadata.length() + padding.length());
        largeMetadataPage.setBytes(0, largeMetadata);
        Metadata namesCutOffMetadata = Metadata.from(largeMetadataPage.slice(0, largeDictionaryStart));
        assertThat(namesCutOffMetadata.isSorted()).isTrue();
        assertThatThrownBy(() -> Variant.from(namesCutOffMetadata, largeObject.data()).getObjectField(utf8Slice("f010")))
                .isInstanceOf(IllegalArgumentException.class);

        // getArrayElementOffset must also reject a negative 4-byte offset
        assertThatThrownBy(() -> VariantDecoder.getArrayElementOffset(arrayNegativeElementOffset, 0, 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Corrupt array element offset");
    }

    private record ObjectField(int fieldId, Slice variantValue)
    {
        private ObjectField(int fieldId, Variant variant)
        {
            this(fieldId, variant.data());
            assertThat(variant.metadata()).isEqualTo(EMPTY_METADATA);
        }
    }
}
