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

import static io.trino.spi.variant.Header.BasicType.PRIMITIVE;
import static io.trino.spi.variant.Header.BasicType.SHORT_STRING;
import static io.trino.spi.variant.VariantUtils.checkArgument;

public final class Header
{
    public static final int SHORT_STRING_MAX_LENGTH = 63;
    public static final byte VERSION = 0x01;

    private Header() {}

    public static BasicType getBasicType(byte header)
    {
        return BasicType.fromHeader(header);
    }

    public static PrimitiveType getPrimitiveType(byte header)
    {
        return PrimitiveType.fromHeader(header);
    }

    public static int shortStringLength(byte header)
    {
        // Bits 2-7 represent the length of the short string
        return (header & 0b1111_1100) >>> 2;
    }

    /// The number of bytes used to encode the field offsets.
    /// The value is between 1 and 4.
    @SuppressWarnings("JavaExistingMethodCanBeUsed")
    public static int objectFieldOffsetSize(byte header)
    {
        // Bits 2-3 represent the size of the object field offsets
        int sizeBits = (header & 0b0000_1100) >>> 2;
        return sizeBits + 1;
    }

    /// The number of bytes used to encode the field ids
    /// The value is between 1 and 4.
    public static int objectFieldIdSize(byte header)
    {
        // Bits 4-5 represent the size of the object field IDs
        int sizeBits = (header & 0b0011_0000) >>> 4;
        return sizeBits + 1;
    }

    // If true, 4 bytes are used to encode the field count; otherwise, 1 byte is used.
    public static boolean objectIsLarge(byte header)
    {
        // Bit 6 represents whether the object is large
        return (header & 0b0100_0000) != 0;
    }

    /// The number of bytes used to encode the array field offsets.
    public static int arrayFieldOffsetSize(byte header)
    {
        // Bits 2-3 represent the size of the array field offsets
        int sizeBits = (header & 0b0000_1100) >>> 2;
        return sizeBits + 1;
    }

    /// If true, 4 bytes are used to encode the element count; otherwise, 1 byte is used.
    public static boolean arrayIsLarge(byte header)
    {
        // Bit 4 represents whether the array is large
        return (header & 0b0001_0000) != 0;
    }

    public static byte primitiveHeader(PrimitiveType primitiveType)
    {
        return (byte) (PRIMITIVE.id | primitiveType.id << 2);
    }

    public static byte shortStringHeader(int length)
    {
        checkArgument(length >= 0 && length <= SHORT_STRING_MAX_LENGTH, () -> "Short string length must be between 0 and %s: %s".formatted(SHORT_STRING_MAX_LENGTH, length));
        return (byte) (SHORT_STRING.id | (length << 2));
    }

    public static byte objectHeader(int fieldIdSize, int fieldOffsetSize, boolean isLarge)
    {
        // Bits 0-1 represent the basic type
        int header = BasicType.OBJECT.id;
        // Bits 2-3 represent the size of the field offsets
        checkArgument(fieldOffsetSize >= 1 && fieldOffsetSize <= 4, () -> "fieldOffsetSize must be between 1 and 4: %s".formatted(fieldOffsetSize));
        header |= (fieldOffsetSize - 1) << 2;
        // Bits 4-5 represent the size of the field IDs
        checkArgument(fieldIdSize >= 1 && fieldIdSize <= 4, () -> "fieldIdSize must be between 1 and 4: %s".formatted(fieldIdSize));
        header |= (fieldIdSize - 1) << 4;
        // Bit 6 represents whether the object is large
        if (isLarge) {
            header |= 0b0100_0000;
        }
        return (byte) header;
    }

    public static byte arrayHeader(int fieldOffsetSize, boolean isLarge)
    {
        // Bits 0-1 represent the basic type
        int header = BasicType.ARRAY.id;
        // Bits 2-3 represent the size of the field offsets
        checkArgument(fieldOffsetSize >= 1 && fieldOffsetSize <= 4, () -> "fieldOffsetSize must be between 1 and 4: %s".formatted(fieldOffsetSize));
        header |= (fieldOffsetSize - 1) << 2;
        // Bit 4 represents whether the array is large
        if (isLarge) {
            header |= 0b0001_0000;
        }
        return (byte) header;
    }

    public static int metadataVersion(byte header)
    {
        // Bits 0-3: version
        return header & 0b0000_1111;
    }

    public static boolean metadataIsSorted(byte header)
    {
        // Bit 4: sorted
        return (header & 0b0001_0000) != 0;
    }

    public static int metadataOffsetSize(byte header)
    {
        // Bits 6-7: offset size
        int sizeBits = (header & 0b1100_0000) >>> 6;
        return sizeBits + 1;
    }

    public static byte metadataHeader(boolean sorted, int offsetSize)
    {
        // Bits 0-3: version
        int header = VERSION;
        // Bit 4: sorted
        if (sorted) {
            header |= 0b0001_0000;
        }
        // Bit 6-7: offset size
        checkArgument(offsetSize >= 1 && offsetSize <= 4, () -> "offsetSize must be between 1 and 4: %s".formatted(offsetSize));
        header |= (offsetSize - 1) << 6;
        return (byte) header;
    }

    public enum BasicType
    {
        PRIMITIVE(0),
        SHORT_STRING(1),
        OBJECT(2),
        ARRAY(3);

        private static final BasicType[] BY_ID = new BasicType[4];

        static {
            for (BasicType value : values()) {
                BY_ID[value.id] = value;
            }
        }

        private final int id;

        BasicType(int id)
        {
            this.id = id;
        }

        public boolean isContainer()
        {
            return this == OBJECT || this == ARRAY;
        }

        private static BasicType fromHeader(byte header)
        {
            // Bits 0-1 represent the basic type
            return BY_ID[header & 0b0000_0011];
        }
    }

    public enum PrimitiveType
    {
        NULL(0),
        BOOLEAN_TRUE(1),
        BOOLEAN_FALSE(2),
        INT8(3),
        INT16(4),
        INT32(5),
        INT64(6),
        DOUBLE(7),
        DECIMAL4(8),
        DECIMAL8(9),
        DECIMAL16(10),
        DATE(11),
        TIMESTAMP_UTC_MICROS(12),
        TIMESTAMP_NTZ_MICROS(13),
        FLOAT(14),
        BINARY(15),
        STRING(16),
        TIME_NTZ_MICROS(17),
        TIMESTAMP_UTC_NANOS(18),
        TIMESTAMP_NTZ_NANOS(19),
        UUID(20);

        private static final PrimitiveType[] BY_ID = new PrimitiveType[21];

        static {
            for (PrimitiveType value : values()) {
                BY_ID[value.id] = value;
            }
        }

        private final int id;

        PrimitiveType(int id)
        {
            this.id = id;
        }

        private static PrimitiveType fromHeader(byte header)
        {
            // Bits 2-7 represent the primitive type
            int id = (header & 0b1111_1100) >>> 2;
            if (id >= BY_ID.length) {
                throw unknownPrimitiveTypeId(id);
            }
            return BY_ID[id];
        }

        private static IllegalArgumentException unknownPrimitiveTypeId(int id)
        {
            return new IllegalArgumentException("Corrupt variant primitive type id: " + id);
        }
    }
}
