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
package io.trino.spi.type;

import io.airlift.slice.Slice;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.BlockBuilderStatus;
import io.trino.spi.block.PageBuilderStatus;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantBlockBuilder;
import io.trino.spi.function.BlockIndex;
import io.trino.spi.function.BlockPosition;
import io.trino.spi.function.FlatFixed;
import io.trino.spi.function.FlatFixedOffset;
import io.trino.spi.function.FlatVariableOffset;
import io.trino.spi.function.FlatVariableWidth;
import io.trino.spi.function.ScalarOperator;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.variant.Header;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.Variant;
import io.trino.spi.variant.VariantUtils;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;

import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.spi.function.OperatorType.EQUAL;
import static io.trino.spi.function.OperatorType.IDENTICAL;
import static io.trino.spi.function.OperatorType.READ_VALUE;
import static io.trino.spi.function.OperatorType.XX_HASH_64;
import static io.trino.spi.type.TypeOperatorDeclaration.extractOperatorDeclaration;
import static io.trino.spi.variant.Metadata.EMPTY_METADATA;
import static io.trino.spi.variant.Metadata.EMPTY_METADATA_SLICE;
import static java.lang.Math.abs;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.lang.invoke.MethodHandles.lookup;
import static java.util.Objects.checkFromIndexSize;

public final class VariantType
        extends AbstractType
        implements VariableWidthType
{
    public static final String NAME = "variant";
    public static final VariantType VARIANT = new VariantType();

    private static final VarHandle INT_HANDLE = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);

    private static final int EXPECTED_BYTES_PER_ENTRY = 32;
    private static final TypeOperatorDeclaration DEFAULT_READ_OPERATORS = extractOperatorDeclaration(VariantType.class, lookup(), Variant.class);

    private VariantType()
    {
        super(new TypeDescriptor(StandardTypes.VARIANT), Variant.class, VariantBlock.class);
    }

    @Override
    public VariantBlockBuilder createBlockBuilder(BlockBuilderStatus blockBuilderStatus, int expectedEntries, int expectedBytesPerEntry)
    {
        int maxBlockSizeInBytes;
        if (blockBuilderStatus == null) {
            maxBlockSizeInBytes = PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
        }
        else {
            maxBlockSizeInBytes = blockBuilderStatus.getMaxPageSizeInBytes();
        }

        // it is guaranteed Math.min will not overflow; safe to cast
        int expectedBytes = (int) min((long) expectedEntries * expectedBytesPerEntry, maxBlockSizeInBytes);
        return new VariantBlockBuilder(
                blockBuilderStatus,
                expectedBytesPerEntry == 0 ? expectedEntries : min(expectedEntries, maxBlockSizeInBytes / expectedBytesPerEntry),
                expectedBytes);
    }

    @Override
    public VariantBlockBuilder createBlockBuilder(BlockBuilderStatus blockBuilderStatus, int expectedEntries)
    {
        return createBlockBuilder(blockBuilderStatus, expectedEntries, EXPECTED_BYTES_PER_ENTRY);
    }

    @Override
    public boolean isComparable()
    {
        return true;
    }

    @Override
    public TypeOperatorDeclaration getTypeOperatorDeclaration(TypeOperators typeOperators)
    {
        return DEFAULT_READ_OPERATORS;
    }

    @Override
    public Variant getObject(Block block, int position)
    {
        VariantBlock valueBlock = (VariantBlock) block.getUnderlyingValueBlock();
        int valuePosition = block.getUnderlyingValuePosition(position);
        return valueBlock.getVariant(valuePosition);
    }

    @Override
    public void writeObject(BlockBuilder blockBuilder, Object value)
    {
        ((VariantBlockBuilder) blockBuilder).writeEntry((Variant) value);
    }

    @Override
    public Variant getObjectValue(Block block, int position)
    {
        if (block.isNull(position)) {
            return null;
        }
        VariantBlock valueBlock = (VariantBlock) block.getUnderlyingValueBlock();
        int valuePosition = block.getUnderlyingValuePosition(position);
        return valueBlock.getVariant(valuePosition);
    }

    // There are two layouts, one for primitive values and one for nested value that may need metadata.
    //  fixed:
    //      total variable length (4 bytes) high bit indicates presence of metadata
    //  variable:
    //      metadata length (4 bytes) (if present)
    //      metadata bytes (metadata length bytes) (if present)
    //      value bytes (total length - metadata length bytes)

    @Override
    public int getFlatFixedSize()
    {
        return Integer.BYTES;
    }

    @Override
    public boolean isFlatVariableWidth()
    {
        return true;
    }

    @Override
    public int getFlatVariableWidthSize(Block block, int position)
    {
        VariantBlock variantBlock = (VariantBlock) block.getUnderlyingValueBlock();
        int valuePosition = block.getUnderlyingValuePosition(position);
        if (variantBlock.isShredded()) {
            return variantBlock.isNull(valuePosition) ? 0 : getFlatVariableWidthSize(variantBlock.getVariant(valuePosition));
        }
        int valueLength = variantBlock.getValueLength(valuePosition);
        if (valueLength == 0) {
            return 0;
        }
        Slice valueSlice = variantBlock.getRawValueSlice();
        int valueOffset = variantBlock.getValueOffset(valuePosition);
        if (Header.getBasicType(valueSlice.getByte(valueOffset)).isContainer()) {
            return toIntExact((long) Integer.BYTES + variantBlock.getMetadataLength(valuePosition) + valueLength);
        }
        return valueLength;
    }

    private static int getFlatVariableWidthSize(Variant value)
    {
        if (value.basicType().isContainer()) {
            return toIntExact((long) Integer.BYTES + value.metadata().toSlice().length() + value.data().length());
        }
        return value.data().length();
    }

    @Override
    public int getFlatVariableWidthLength(byte[] fixedSizeSlice, int fixedSizeOffset)
    {
        return abs((int) INT_HANDLE.get(fixedSizeSlice, fixedSizeOffset));
    }

    @ScalarOperator(READ_VALUE)
    private static Variant readFlatToStack(
            @FlatFixed byte[] fixedSizeSlice,
            @FlatFixedOffset int fixedSizeOffset,
            @FlatVariableWidth byte[] variableSizeSlice,
            @FlatVariableOffset int variableSizeOffset)
    {
        int fixedValue = (int) INT_HANDLE.get(fixedSizeSlice, fixedSizeOffset);
        if (fixedValue > 0) {
            return Variant.from(EMPTY_METADATA, wrappedBuffer(variableSizeSlice, variableSizeOffset, fixedValue));
        }

        int metadataLength = (int) INT_HANDLE.get(variableSizeSlice, variableSizeOffset);
        Slice metadataSlice = wrappedBuffer(variableSizeSlice, variableSizeOffset + Integer.BYTES, metadataLength);
        Metadata metadata = Metadata.from(metadataSlice);

        Slice valueSlice = wrappedBuffer(
                variableSizeSlice,
                variableSizeOffset + Integer.BYTES + metadataLength,
                abs(fixedValue) - Integer.BYTES - metadataLength);

        return Variant.from(metadata, valueSlice);
    }

    @ScalarOperator(READ_VALUE)
    private static void readFlatToBlock(
            @FlatFixed byte[] fixedSizeSlice,
            @FlatFixedOffset int fixedSizeOffset,
            @FlatVariableWidth byte[] variableSizeSlice,
            @FlatVariableOffset int variableSizeOffset,
            BlockBuilder blockBuilder)
    {
        int fixedValue = (int) INT_HANDLE.get(fixedSizeSlice, fixedSizeOffset);
        if (fixedValue > 0) {
            ((VariantBlockBuilder) blockBuilder).writeEntry(
                    EMPTY_METADATA_SLICE,
                    wrappedBuffer(variableSizeSlice, variableSizeOffset, fixedValue));
            return;
        }

        int metadataLength = (int) INT_HANDLE.get(variableSizeSlice, variableSizeOffset);
        Slice metadataSlice = wrappedBuffer(variableSizeSlice, variableSizeOffset + Integer.BYTES, metadataLength);

        Slice valueSlice = wrappedBuffer(
                variableSizeSlice,
                variableSizeOffset + Integer.BYTES + metadataLength,
                abs(fixedValue) - Integer.BYTES - metadataLength);

        ((VariantBlockBuilder) blockBuilder).writeEntry(metadataSlice, valueSlice);
    }

    @ScalarOperator(READ_VALUE)
    private static void writeFlatFromStack(
            Variant value,
            @FlatFixed byte[] fixedSizeSlice,
            @FlatFixedOffset int fixedSizeOffset,
            @FlatVariableWidth byte[] variableSizeSlice,
            @FlatVariableOffset int variableSizeOffset)
    {
        Slice data = value.data();
        if (!value.basicType().isContainer()) {
            writeFlatPrimitive(data, 0, data.length(), fixedSizeSlice, fixedSizeOffset, variableSizeSlice, variableSizeOffset);
            return;
        }
        Slice metadataSlice = value.metadata().toSlice();
        writeFlatContainer(
                metadataSlice,
                0,
                metadataSlice.length(),
                data,
                0,
                data.length(),
                fixedSizeSlice,
                fixedSizeOffset,
                variableSizeSlice,
                variableSizeOffset);
    }

    @ScalarOperator(READ_VALUE)
    private static void writeFlatFromBlock(
            @BlockPosition VariantBlock block,
            @BlockIndex int position,
            @FlatFixed byte[] fixedSizeSlice,
            @FlatFixedOffset int fixedSizeOffset,
            @FlatVariableWidth byte[] variableSizeSlice,
            @FlatVariableOffset int variableSizeOffset)
    {
        if (block.isShredded()) {
            writeFlatFromStack(block.getVariant(position), fixedSizeSlice, fixedSizeOffset, variableSizeSlice, variableSizeOffset);
            return;
        }
        Slice valueSlice = block.getRawValueSlice();
        int valueOffset = block.getValueOffset(position);
        int valueLength = block.getValueLength(position);
        checkFromIndexSize(0, 1, valueLength);
        if (!Header.getBasicType(valueSlice.getByte(valueOffset)).isContainer()) {
            writeFlatPrimitive(valueSlice, valueOffset, valueLength, fixedSizeSlice, fixedSizeOffset, variableSizeSlice, variableSizeOffset);
            return;
        }
        writeFlatContainer(
                block.getRawMetadataSlice(),
                block.getMetadataOffset(position),
                block.getMetadataLength(position),
                valueSlice,
                valueOffset,
                valueLength,
                fixedSizeSlice,
                fixedSizeOffset,
                variableSizeSlice,
                variableSizeOffset);
    }

    private static void writeFlatPrimitive(
            Slice valueSlice,
            int valueOffset,
            int valueLength,
            byte[] fixedSizeSlice,
            int fixedSizeOffset,
            byte[] variableSizeSlice,
            int variableSizeOffset)
    {
        INT_HANDLE.set(fixedSizeSlice, fixedSizeOffset, valueLength);
        valueSlice.getBytes(valueOffset, variableSizeSlice, variableSizeOffset, valueLength);
    }

    private static void writeFlatContainer(
            Slice metadataSlice,
            int metadataOffset,
            int metadataLength,
            Slice valueSlice,
            int valueOffset,
            int valueLength,
            byte[] fixedSizeSlice,
            int fixedSizeOffset,
            byte[] variableSizeSlice,
            int variableSizeOffset)
    {
        // fixed part is negative total length
        INT_HANDLE.set(fixedSizeSlice, fixedSizeOffset, -(Integer.BYTES + metadataLength + valueLength));

        // variable part is: metadata length, metadata, data
        INT_HANDLE.set(variableSizeSlice, variableSizeOffset, metadataLength);
        metadataSlice.getBytes(metadataOffset, variableSizeSlice, variableSizeOffset + Integer.BYTES, metadataLength);
        valueSlice.getBytes(valueOffset, variableSizeSlice, variableSizeOffset + Integer.BYTES + metadataLength, valueLength);
    }

    @ScalarOperator(EQUAL)
    private static boolean equalOperator(Variant left, Variant right)
    {
        return VariantUtils.equals(left.metadata(), left.data(), 0, left.data().length(), right.metadata(), right.data(), 0, right.data().length());
    }

    @ScalarOperator(EQUAL)
    private static boolean equalOperator(
            @BlockPosition VariantBlock leftBlock,
            @BlockIndex int leftPosition,
            @BlockPosition VariantBlock rightBlock,
            @BlockIndex int rightPosition)
    {
        if (leftBlock.isShredded() || rightBlock.isShredded()) {
            return equalOperator(leftBlock.getVariant(leftPosition), rightBlock.getVariant(rightPosition));
        }
        Slice leftSlice = leftBlock.getRawValueSlice();
        int leftOffset = leftBlock.getValueOffset(leftPosition);
        int leftLength = leftBlock.getValueLength(leftPosition);
        Slice rightSlice = rightBlock.getRawValueSlice();
        int rightOffset = rightBlock.getValueOffset(rightPosition);
        int rightLength = rightBlock.getValueLength(rightPosition);

        Metadata leftMetadata = EMPTY_METADATA;
        Metadata rightMetadata = EMPTY_METADATA;
        if (areMatchingContainers(leftSlice, leftOffset, leftLength, rightSlice, rightOffset, rightLength)) {
            leftMetadata = leftBlock.getMetadata(leftPosition);
            rightMetadata = rightBlock.getMetadata(rightPosition);
        }
        return VariantUtils.equals(leftMetadata, leftSlice, leftOffset, leftLength, rightMetadata, rightSlice, rightOffset, rightLength);
    }

    @ScalarOperator(EQUAL)
    private static boolean equalOperator(@BlockPosition VariantBlock leftBlock, @BlockIndex int leftPosition, Variant right)
    {
        if (leftBlock.isShredded()) {
            return equalOperator(leftBlock.getVariant(leftPosition), right);
        }
        Slice leftSlice = leftBlock.getRawValueSlice();
        int leftOffset = leftBlock.getValueOffset(leftPosition);
        int leftLength = leftBlock.getValueLength(leftPosition);
        Slice rightSlice = right.data();
        int rightLength = rightSlice.length();

        Metadata leftMetadata = areMatchingContainers(leftSlice, leftOffset, leftLength, rightSlice, 0, rightLength)
                ? leftBlock.getMetadata(leftPosition)
                : EMPTY_METADATA;
        return VariantUtils.equals(leftMetadata, leftSlice, leftOffset, leftLength, right.metadata(), rightSlice, 0, rightLength);
    }

    private static boolean areMatchingContainers(Slice leftSlice, int leftOffset, int leftLength, Slice rightSlice, int rightOffset, int rightLength)
    {
        if (leftLength == 0 || rightLength == 0) {
            return false;
        }
        Header.BasicType leftType = Header.getBasicType(leftSlice.getByte(leftOffset));
        return leftType.isContainer() && leftType == Header.getBasicType(rightSlice.getByte(rightOffset));
    }

    @ScalarOperator(EQUAL)
    private static boolean equalOperator(Variant left, @BlockPosition VariantBlock rightBlock, @BlockIndex int rightPosition)
    {
        return equalOperator(rightBlock, rightPosition, left);
    }

    @ScalarOperator(IDENTICAL)
    private static boolean identicalOperator(@SqlNullable Variant left, @SqlNullable Variant right)
    {
        if (left == null || right == null) {
            return left == right;
        }
        return VariantUtils.identical(left.metadata(), left.data(), 0, left.data().length(), right.metadata(), right.data(), 0, right.data().length());
    }

    @ScalarOperator(IDENTICAL)
    private static boolean identicalOperator(
            @SqlNullable @BlockPosition VariantBlock leftBlock,
            @BlockIndex int leftPosition,
            @SqlNullable @BlockPosition VariantBlock rightBlock,
            @BlockIndex int rightPosition)
    {
        boolean leftIsNull = leftBlock.isNull(leftPosition);
        boolean rightIsNull = rightBlock.isNull(rightPosition);
        if (leftIsNull || rightIsNull) {
            return leftIsNull == rightIsNull;
        }

        Slice leftSlice = leftBlock.getRawValueSlice();
        int leftOffset = leftBlock.getValueOffset(leftPosition);
        int leftLength = leftBlock.getValueLength(leftPosition);
        Slice rightSlice = rightBlock.getRawValueSlice();
        int rightOffset = rightBlock.getValueOffset(rightPosition);
        int rightLength = rightBlock.getValueLength(rightPosition);

        Metadata leftMetadata = EMPTY_METADATA;
        Metadata rightMetadata = EMPTY_METADATA;
        if (areMatchingContainers(leftSlice, leftOffset, leftLength, rightSlice, rightOffset, rightLength)) {
            leftMetadata = leftBlock.getMetadata(leftPosition);
            rightMetadata = rightBlock.getMetadata(rightPosition);
        }
        return VariantUtils.identical(leftMetadata, leftSlice, leftOffset, leftLength, rightMetadata, rightSlice, rightOffset, rightLength);
    }

    @ScalarOperator(IDENTICAL)
    private static boolean identicalOperator(@SqlNullable @BlockPosition VariantBlock leftBlock, @BlockIndex int leftPosition, @SqlNullable Variant right)
    {
        boolean leftIsNull = leftBlock.isNull(leftPosition);
        boolean rightIsNull = right == null;
        if (leftIsNull || rightIsNull) {
            return leftIsNull == rightIsNull;
        }

        Slice leftSlice = leftBlock.getRawValueSlice();
        int leftOffset = leftBlock.getValueOffset(leftPosition);
        int leftLength = leftBlock.getValueLength(leftPosition);
        Slice rightSlice = right.data();
        int rightLength = rightSlice.length();

        Metadata leftMetadata = areMatchingContainers(leftSlice, leftOffset, leftLength, rightSlice, 0, rightLength)
                ? leftBlock.getMetadata(leftPosition)
                : EMPTY_METADATA;
        return VariantUtils.identical(leftMetadata, leftSlice, leftOffset, leftLength, right.metadata(), rightSlice, 0, rightLength);
    }

    @ScalarOperator(IDENTICAL)
    private static boolean identicalOperator(@SqlNullable Variant left, @SqlNullable @BlockPosition VariantBlock rightBlock, @BlockIndex int rightPosition)
    {
        return identicalOperator(rightBlock, rightPosition, left);
    }

    @ScalarOperator(XX_HASH_64)
    private static long xxHash64Operator(Variant value)
    {
        return value.longHashCode();
    }

    @ScalarOperator(XX_HASH_64)
    private static long xxHash64Operator(@BlockPosition VariantBlock block, @BlockIndex int position)
    {
        if (block.isShredded()) {
            return block.getVariant(position).longHashCode();
        }
        return VariantUtils.hashCode(
                block.getMetadata(position),
                block.getRawValueSlice(),
                block.getValueOffset(position),
                block.getValueLength(position));
    }
}
