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

package io.trino.spi.block;

import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.util.List;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.spi.block.Bitmap.clear;
import static io.trino.spi.block.Bitmap.clearBits;
import static io.trino.spi.block.Bitmap.compactBitmap;
import static io.trino.spi.block.Bitmap.copyBits;
import static io.trino.spi.block.Bitmap.hasSetBit;
import static io.trino.spi.block.Bitmap.hasUnsetBit;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.block.Bitmap.setBits;
import static io.trino.spi.block.BlockUtil.buildBlockRegion;
import static io.trino.spi.block.BlockUtil.checkValidRegion;
import static io.trino.spi.block.RowBlock.createRowBlockInternal;
import static java.lang.Math.multiplyExact;
import static java.lang.String.format;
import static java.util.Objects.checkIndex;
import static java.util.Objects.requireNonNull;

public class RowBlockBuilder
        implements BlockBuilder
{
    private static final int INSTANCE_SIZE = instanceSize(RowBlockBuilder.class);
    private static final int SIZE_IN_BYTES_PER_POSITION = Integer.BYTES + Byte.BYTES;

    @Nullable
    private final BlockBuilderStatus blockBuilderStatus;

    private int positionCount;
    private int positionCapacity;
    @Nullable
    private long[] valueIsValid;
    private final BlockBuilder[] fieldBlockBuilders;
    @Nullable
    private List<BlockBuilder> fieldBlockBuildersList;

    private boolean currentEntryOpened;
    private boolean hasNullRow;
    private boolean hasNonNullRow;

    public RowBlockBuilder(List<Type> fieldTypes, BlockBuilderStatus blockBuilderStatus, int expectedEntries)
    {
        this(blockBuilderStatus,
                createFieldBlockBuilders(fieldTypes, blockBuilderStatus, expectedEntries),
                expectedEntries,
                null);
    }

    private RowBlockBuilder(@Nullable BlockBuilderStatus blockBuilderStatus, BlockBuilder[] fieldBlockBuilders, int positionCapacity, @Nullable long[] valueIsValid)
    {
        this.blockBuilderStatus = blockBuilderStatus;
        this.positionCount = 0;
        this.positionCapacity = positionCapacity;
        this.valueIsValid = valueIsValid;
        this.fieldBlockBuilders = requireNonNull(fieldBlockBuilders, "fieldBlockBuilders is null");
    }

    private static BlockBuilder[] createFieldBlockBuilders(List<Type> fieldTypes, BlockBuilderStatus blockBuilderStatus, int expectedEntries)
    {
        // Stream API should not be used since constructor can be called in performance sensitive sections
        BlockBuilder[] fieldBlockBuilders = new BlockBuilder[fieldTypes.size()];
        for (int i = 0; i < fieldTypes.size(); i++) {
            fieldBlockBuilders[i] = fieldTypes.get(i).createBlockBuilder(blockBuilderStatus, expectedEntries);
        }
        return fieldBlockBuilders;
    }

    @Override
    public int getPositionCount()
    {
        return positionCount;
    }

    @Override
    public long getSizeInBytes()
    {
        long sizeInBytes = SIZE_IN_BYTES_PER_POSITION * (long) positionCount;
        for (BlockBuilder fieldBlockBuilder : fieldBlockBuilders) {
            sizeInBytes += fieldBlockBuilder.getSizeInBytes();
        }
        return sizeInBytes;
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        long size = INSTANCE_SIZE + sizeOf(valueIsValid);
        for (BlockBuilder fieldBlockBuilder : fieldBlockBuilders) {
            size += fieldBlockBuilder.getRetainedSizeInBytes();
        }
        if (blockBuilderStatus != null) {
            size += BlockBuilderStatus.INSTANCE_SIZE;
        }
        return size;
    }

    public <E extends Throwable> void buildEntry(RowValueBuilder<E> builder)
            throws E
    {
        if (currentEntryOpened) {
            throw new IllegalStateException("Expected current entry to be closed but was opened");
        }

        if (fieldBlockBuildersList == null) {
            fieldBlockBuildersList = List.of(fieldBlockBuilders);
        }
        currentEntryOpened = true;
        builder.build(fieldBlockBuildersList);
        entryAdded(false);
        currentEntryOpened = false;
    }

    public RowEntryBuilder buildEntry()
    {
        return new RowEntryBuilderImplementation();
    }

    private class RowEntryBuilderImplementation
            implements RowEntryBuilder
    {
        private boolean entryBuilt;

        public RowEntryBuilderImplementation()
        {
            if (currentEntryOpened) {
                throw new IllegalStateException("Expected current entry to be closed but was opened");
            }
            currentEntryOpened = true;
        }

        @Override
        public BlockBuilder getFieldBuilder(int fieldId)
        {
            if (entryBuilt || !currentEntryOpened) {
                throw new IllegalStateException("Entry has already been built");
            }
            return fieldBlockBuilders[fieldId];
        }

        @Override
        public void build()
        {
            if (entryBuilt || !currentEntryOpened) {
                throw new IllegalStateException("Entry has already been built");
            }
            entryBuilt = true;
            entryAdded(false);
            currentEntryOpened = false;
        }
    }

    @Override
    public void append(ValueBlock block, int position)
    {
        if (currentEntryOpened) {
            throw new IllegalStateException("Current entry must be closed before a null can be written");
        }

        RowBlock rowBlock = (RowBlock) block;
        if (block.isNull(position)) {
            appendNull();
            return;
        }

        Block[] rawFieldBlocks = rowBlock.getRawFieldBlocks();
        int startOffset = rowBlock.getOffsetBase();

        for (int fieldId = 0; fieldId < fieldBlockBuilders.length; fieldId++) {
            appendToField(rawFieldBlocks[fieldId], startOffset + position, fieldBlockBuilders[fieldId]);
        }
        entryAdded(false);
    }

    private static void appendToField(Block fieldBlock, int position, BlockBuilder fieldBlockBuilder)
    {
        if (fieldBlock instanceof RunLengthEncodedBlock rleBlock) {
            fieldBlockBuilder.append(rleBlock.getValue(), 0);
        }
        else if (fieldBlock instanceof DictionaryBlock dictionaryBlock) {
            fieldBlockBuilder.append(dictionaryBlock.getDictionary(), dictionaryBlock.getId(position));
        }
        else if (fieldBlock instanceof ValueBlock valueBlock) {
            fieldBlockBuilder.append(valueBlock, position);
        }
        else {
            throw new IllegalArgumentException("Unsupported block type " + fieldBlock.getClass().getSimpleName());
        }
    }

    @Override
    public void appendRange(ValueBlock block, int offset, int length)
    {
        if (currentEntryOpened) {
            throw new IllegalStateException("Current entry must be closed before a null can be written");
        }
        if (length == 0) {
            return;
        }

        RowBlock rowBlock = (RowBlock) block;
        ensureCapacity(positionCount + length);

        Block[] rawFieldBlocks = rowBlock.getRawFieldBlocks();
        int startOffset = rowBlock.getOffsetBase();

        for (int fieldId = 0; fieldId < fieldBlockBuilders.length; fieldId++) {
            appendRangeToField(rawFieldBlocks[fieldId], startOffset + offset, length, fieldBlockBuilders[fieldId]);
        }

        long[] rawValueIsValid = rowBlock.getRawValueIsValid();
        if (rawValueIsValid == null || !hasUnsetBit(rawValueIsValid, startOffset + offset, length)) {
            if (valueIsValid != null) {
                setBits(valueIsValid, 0, positionCount, length);
            }
            hasNonNullRow = true;
        }
        else {
            initializeValidityForFirstNull();
            copyBits(rawValueIsValid, startOffset + offset, valueIsValid, positionCount, length);
            hasNullRow = true;
            hasNonNullRow |= hasSetBit(rawValueIsValid, startOffset + offset, length);
        }
        positionCount += length;

        if (blockBuilderStatus != null) {
            blockBuilderStatus.addBytes(multiplyExact(length, SIZE_IN_BYTES_PER_POSITION));
        }
    }

    private static void appendRangeToField(Block fieldBlock, int offset, int length, BlockBuilder fieldBlockBuilder)
    {
        if (fieldBlock instanceof RunLengthEncodedBlock rleBlock) {
            fieldBlockBuilder.appendRepeated(rleBlock.getValue(), 0, length);
        }
        else if (fieldBlock instanceof DictionaryBlock dictionaryBlock) {
            int[] rawIds = dictionaryBlock.getRawIds();
            int rawIdsOffset = dictionaryBlock.getRawIdsOffset();
            fieldBlockBuilder.appendPositions(dictionaryBlock.getDictionary(), rawIds, rawIdsOffset + offset, length);
        }
        else if (fieldBlock instanceof ValueBlock valueBlock) {
            fieldBlockBuilder.appendRange(valueBlock, offset, length);
        }
        else {
            throw new IllegalArgumentException("Unsupported block type " + fieldBlock.getClass().getSimpleName());
        }
    }

    @Override
    public void appendRepeated(ValueBlock block, int position, int count)
    {
        if (currentEntryOpened) {
            throw new IllegalStateException("Current entry must be closed before a null can be written");
        }
        if (count == 0) {
            return;
        }

        RowBlock rowBlock = (RowBlock) block;
        ensureCapacity(positionCount + count);

        Block[] rawFieldBlocks = rowBlock.getRawFieldBlocks();
        int startOffset = rowBlock.getOffsetBase();

        for (int fieldId = 0; fieldId < fieldBlockBuilders.length; fieldId++) {
            appendRepeatedToField(rawFieldBlocks[fieldId], startOffset + position, count, fieldBlockBuilders[fieldId]);
        }

        if (rowBlock.isNull(position)) {
            initializeValidityForFirstNull();
            clearBits(valueIsValid, 0, positionCount, count);
            hasNullRow = true;
        }
        else {
            if (valueIsValid != null) {
                setBits(valueIsValid, 0, positionCount, count);
            }
            hasNonNullRow = true;
        }

        positionCount += count;

        if (blockBuilderStatus != null) {
            blockBuilderStatus.addBytes(multiplyExact(count, SIZE_IN_BYTES_PER_POSITION));
        }
    }

    private static void appendRepeatedToField(Block fieldBlock, int position, int count, BlockBuilder fieldBlockBuilder)
    {
        if (fieldBlock instanceof RunLengthEncodedBlock rleBlock) {
            fieldBlockBuilder.appendRepeated(rleBlock.getValue(), 0, count);
        }
        else if (fieldBlock instanceof DictionaryBlock dictionaryBlock) {
            fieldBlockBuilder.appendRepeated(dictionaryBlock.getDictionary(), dictionaryBlock.getId(position), count);
        }
        else if (fieldBlock instanceof ValueBlock valueBlock) {
            fieldBlockBuilder.appendRepeated(valueBlock, position, count);
        }
        else {
            throw new IllegalArgumentException("Unsupported block type " + fieldBlock.getClass().getSimpleName());
        }
    }

    @Override
    public void appendPositions(ValueBlock block, int[] positions, int offset, int length)
    {
        if (currentEntryOpened) {
            throw new IllegalStateException("Current entry must be closed before a null can be written");
        }
        if (length == 0) {
            return;
        }

        RowBlock rowBlock = (RowBlock) block;
        ensureCapacity(positionCount + length);

        Block[] rawFieldBlocks = rowBlock.getRawFieldBlocks();
        int startOffset = rowBlock.getOffsetBase();

        if (startOffset == 0) {
            for (int fieldId = 0; fieldId < fieldBlockBuilders.length; fieldId++) {
                appendPositionsToField(rawFieldBlocks[fieldId], positions, offset, length, fieldBlockBuilders[fieldId]);
            }
        }
        else {
            int[] adjustedPositions = new int[length];
            for (int i = offset; i < offset + length; i++) {
                adjustedPositions[i - offset] = startOffset + positions[i];
            }

            for (int fieldId = 0; fieldId < fieldBlockBuilders.length; fieldId++) {
                appendPositionsToField(rawFieldBlocks[fieldId], adjustedPositions, 0, length, fieldBlockBuilders[fieldId]);
            }
        }

        long[] rawValueIsValid = rowBlock.getRawValueIsValid();
        if (rawValueIsValid == null || !hasUnsetBit(rawValueIsValid, startOffset, positions, offset, length)) {
            if (valueIsValid != null) {
                setBits(valueIsValid, 0, positionCount, length);
            }
            hasNonNullRow = true;
        }
        else {
            initializeValidityForFirstNull();
            copyBits(rawValueIsValid, startOffset, positions, offset, valueIsValid, positionCount, length);
            hasNullRow = true;
            hasNonNullRow |= hasSetBit(rawValueIsValid, startOffset, positions, offset, length);
        }
        positionCount += length;

        if (blockBuilderStatus != null) {
            blockBuilderStatus.addBytes(multiplyExact(length, SIZE_IN_BYTES_PER_POSITION));
        }
    }

    private static void appendPositionsToField(Block fieldBlock, int[] positions, int offset, int length, BlockBuilder fieldBlockBuilder)
    {
        if (fieldBlock instanceof RunLengthEncodedBlock rleBlock) {
            fieldBlockBuilder.appendRepeated(rleBlock.getValue(), 0, length);
        }
        else if (fieldBlock instanceof DictionaryBlock dictionaryBlock) {
            int[] newPositions = new int[length];
            for (int i = 0; i < newPositions.length; i++) {
                newPositions[i] = dictionaryBlock.getId(positions[offset + i]);
            }
            fieldBlockBuilder.appendPositions(dictionaryBlock.getDictionary(), newPositions, 0, length);
        }
        else if (fieldBlock instanceof ValueBlock valueBlock) {
            fieldBlockBuilder.appendPositions(valueBlock, positions, offset, length);
        }
        else {
            throw new IllegalArgumentException("Unsupported block type " + fieldBlock.getClass().getSimpleName());
        }
    }

    @Override
    public BlockBuilder appendNull()
    {
        if (currentEntryOpened) {
            throw new IllegalStateException("Current entry must be closed before a null can be written");
        }

        for (BlockBuilder fieldBlockBuilder : fieldBlockBuilders) {
            fieldBlockBuilder.appendNull();
        }

        entryAdded(true);
        return this;
    }

    @Override
    public void resetTo(int position)
    {
        checkIndex(position, positionCount + 1);
        currentEntryOpened = false;
        positionCount = position;
        for (BlockBuilder fieldBlockBuilder : fieldBlockBuilders) {
            fieldBlockBuilder.resetTo(position);
        }
    }

    private void entryAdded(boolean isNull)
    {
        ensureCapacity(positionCount + 1);

        if (isNull) {
            initializeValidityForFirstNull();
            clear(valueIsValid, 0, positionCount);
        }
        else if (valueIsValid != null) {
            set(valueIsValid, 0, positionCount);
        }
        hasNullRow |= isNull;
        hasNonNullRow |= !isNull;
        positionCount++;

        for (int i = 0; i < fieldBlockBuilders.length; i++) {
            if (fieldBlockBuilders[i].getPositionCount() != positionCount) {
                throw new IllegalStateException(format("field %s has unexpected position count. Expected: %s, actual: %s", i, positionCount, fieldBlockBuilders[i].getPositionCount()));
            }
        }

        if (blockBuilderStatus != null) {
            blockBuilderStatus.addBytes(SIZE_IN_BYTES_PER_POSITION);
        }
    }

    @Override
    public Block build()
    {
        return buildRegion(0, positionCount);
    }

    @Override
    public RowBlock buildValueBlock()
    {
        if (currentEntryOpened) {
            throw new IllegalStateException("Current entry must be closed before the block can be built");
        }

        Block[] fieldBlocks = new Block[fieldBlockBuilders.length];
        for (int i = 0; i < fieldBlockBuilders.length; i++) {
            fieldBlocks[i] = fieldBlockBuilders[i].build();
        }
        return createRowBlockInternal(0, positionCount, hasNullRow ? valueIsValid : null, fieldBlocks);
    }

    Block buildRegion(int startPosition, int length)
    {
        if (currentEntryOpened) {
            throw new IllegalStateException("Current entry must be closed before the block can be built");
        }
        checkValidRegion(positionCount, startPosition, length);
        if (!hasNonNullRow) {
            return nullRle(length);
        }
        if (startPosition == 0 && length == positionCount) {
            return buildValueBlock();
        }

        Block[] fieldBlocks = new Block[fieldBlockBuilders.length];
        for (int i = 0; i < fieldBlockBuilders.length; i++) {
            fieldBlocks[i] = buildBlockRegion(fieldBlockBuilders[i], startPosition, length);
        }
        long[] regionValueIsValid = compactBitmap(valueIsValid, startPosition, length);
        return createRowBlockInternal(0, length, regionValueIsValid, fieldBlocks);
    }

    private void ensureCapacity(int capacity)
    {
        if (positionCapacity >= capacity) {
            return;
        }

        int newSize = BlockUtil.calculateNewArraySize(positionCapacity, capacity);
        positionCapacity = newSize;
        if (valueIsValid != null) {
            valueIsValid = Bitmap.ensureCapacity(valueIsValid, newSize);
        }
    }

    private boolean initializeValidityForFirstNull()
    {
        if (valueIsValid != null) {
            return false;
        }
        valueIsValid = Bitmap.allocateWords(positionCapacity, false);
        setBits(valueIsValid, 0, 0, positionCount);
        return true;
    }

    @Override
    public String toString()
    {
        return format("RowBlockBuilder{numFields=%d, positionCount=%d", fieldBlockBuilders.length, getPositionCount());
    }

    @Override
    public BlockBuilder newBlockBuilderLike(BlockBuilderStatus blockBuilderStatus)
    {
        BlockBuilder[] newBlockBuilders = new BlockBuilder[fieldBlockBuilders.length];
        for (int i = 0; i < fieldBlockBuilders.length; i++) {
            newBlockBuilders[i] = fieldBlockBuilders[i].newBlockBuilderLike(blockBuilderStatus);
        }
        return new RowBlockBuilder(blockBuilderStatus, newBlockBuilders, BlockUtil.calculateBlockResetSize(positionCount), null);
    }

    @Override
    public BlockBuilder newBlockBuilderLike(int expectedEntries, BlockBuilderStatus blockBuilderStatus)
    {
        BlockBuilder[] newBlockBuilders = new BlockBuilder[fieldBlockBuilders.length];
        for (int i = 0; i < fieldBlockBuilders.length; i++) {
            newBlockBuilders[i] = fieldBlockBuilders[i].newBlockBuilderLike(expectedEntries, blockBuilderStatus);
        }
        return new RowBlockBuilder(blockBuilderStatus, newBlockBuilders, expectedEntries, null);
    }

    private Block nullRle(int length)
    {
        Block[] fieldBlocks = new Block[fieldBlockBuilders.length];
        for (int i = 0; i < fieldBlockBuilders.length; i++) {
            fieldBlocks[i] = fieldBlockBuilders[i].newBlockBuilderLike(1, null).appendNull().build();
        }

        RowBlock nullRowBlock = createRowBlockInternal(0, 1, new long[] {0}, fieldBlocks);
        return RunLengthEncodedBlock.create(nullRowBlock, length);
    }
}
