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

import io.trino.spi.block.MapHashTables.HashBuildMode;
import io.trino.spi.type.MapType;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.Optional;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.spi.block.Bitmap.clear;
import static io.trino.spi.block.Bitmap.compactBitmap;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.block.Bitmap.setBits;
import static io.trino.spi.block.BlockUtil.buildBlockRegion;
import static io.trino.spi.block.BlockUtil.calculateNewArraySize;
import static io.trino.spi.block.BlockUtil.checkValidRegion;
import static io.trino.spi.block.BlockUtil.compactOffsets;
import static io.trino.spi.block.MapBlock.createMapBlockInternal;
import static io.trino.spi.block.MapHashTables.HASH_MULTIPLIER;
import static java.lang.String.format;
import static java.util.Objects.checkIndex;
import static java.util.Objects.requireNonNull;

public class MapBlockBuilder
        implements BlockBuilder
{
    private static final int INSTANCE_SIZE = instanceSize(MapBlockBuilder.class);

    private final MapType mapType;

    @Nullable
    private final BlockBuilderStatus blockBuilderStatus;

    private int positionCount;
    private int[] offsets;
    @Nullable
    private long[] valueIsValid;
    private boolean hasNullValue;
    private boolean hasNonNullValue;
    private final BlockBuilder keyBlockBuilder;
    private final BlockBuilder valueBlockBuilder;

    private boolean currentEntryOpened;
    private HashBuildMode hashBuildMode = HashBuildMode.DUPLICATE_NOT_CHECKED;

    public MapBlockBuilder(MapType mapType, BlockBuilderStatus blockBuilderStatus, int expectedEntries)
    {
        this(mapType,
                blockBuilderStatus,
                mapType.getKeyType().createBlockBuilder(blockBuilderStatus, expectedEntries),
                mapType.getValueType().createBlockBuilder(blockBuilderStatus, expectedEntries),
                new int[expectedEntries + 1],
                null);
    }

    private MapBlockBuilder(
            MapType mapType,
            @Nullable BlockBuilderStatus blockBuilderStatus,
            BlockBuilder keyBlockBuilder,
            BlockBuilder valueBlockBuilder,
            int[] offsets,
            @Nullable long[] valueIsValid)
    {
        this.mapType = requireNonNull(mapType, "mapType is null");

        this.blockBuilderStatus = blockBuilderStatus;

        this.positionCount = 0;
        this.offsets = requireNonNull(offsets, "offsets is null");
        this.valueIsValid = valueIsValid;
        this.keyBlockBuilder = requireNonNull(keyBlockBuilder, "keyBlockBuilder is null");
        this.valueBlockBuilder = requireNonNull(valueBlockBuilder, "valueBlockBuilder is null");
    }

    public MapBlockBuilder strict()
    {
        this.hashBuildMode = HashBuildMode.STRICT_EQUALS;
        return this;
    }

    public MapBlockBuilder strictNotDistinctFrom()
    {
        this.hashBuildMode = HashBuildMode.STRICT_NOT_DISTINCT_FROM;
        return this;
    }

    @Override
    public int getPositionCount()
    {
        return positionCount;
    }

    @Override
    public long getSizeInBytes()
    {
        return keyBlockBuilder.getSizeInBytes() + valueBlockBuilder.getSizeInBytes() +
                (Integer.BYTES + Byte.BYTES) * (long) positionCount +
                Integer.BYTES * HASH_MULTIPLIER * (long) keyBlockBuilder.getPositionCount();
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        long size = INSTANCE_SIZE
                + keyBlockBuilder.getRetainedSizeInBytes()
                + valueBlockBuilder.getRetainedSizeInBytes()
                + sizeOf(offsets)
                + sizeOf(valueIsValid);
        if (blockBuilderStatus != null) {
            size += BlockBuilderStatus.INSTANCE_SIZE;
        }
        return size;
    }

    public <E extends Throwable> void buildEntry(MapValueBuilder<E> builder)
            throws E
    {
        if (currentEntryOpened) {
            throw new IllegalStateException("Expected current entry to be closed but was opened");
        }

        currentEntryOpened = true;
        builder.build(keyBlockBuilder, valueBlockBuilder);
        entryAdded(false);
        currentEntryOpened = false;
    }

    @Override
    public void append(ValueBlock block, int position)
    {
        if (currentEntryOpened) {
            throw new IllegalStateException("Current entry must be closed before a null can be written");
        }

        MapBlock mapBlock = (MapBlock) block;
        if (block.isNull(position)) {
            entryAdded(true);
            return;
        }

        int offsetBase = mapBlock.getOffsetBase();
        int[] offsets = mapBlock.getRawOffsets();
        int startOffset = offsets[offsetBase + position];
        int length = offsets[offsetBase + position + 1] - startOffset;

        keyBlockBuilder.appendBlockRange(mapBlock.getRawKeyBlock(), startOffset, length);
        valueBlockBuilder.appendBlockRange(mapBlock.getRawValueBlock(), startOffset, length);
        entryAdded(false);
    }

    @Override
    public void appendRange(ValueBlock block, int offset, int length)
    {
        if (currentEntryOpened) {
            throw new IllegalStateException("Current entry must be closed before a null can be written");
        }

        // this could be optimized to append all array elements using a single append range call
        for (int i = 0; i < length; i++) {
            append(block, offset + i);
        }
    }

    @Override
    public void appendRepeated(ValueBlock block, int position, int count)
    {
        if (currentEntryOpened) {
            throw new IllegalStateException("Current entry must be closed before a null can be written");
        }
        for (int i = 0; i < count; i++) {
            append(block, position);
        }
    }

    @Override
    public void appendPositions(ValueBlock block, int[] positions, int offset, int length)
    {
        if (currentEntryOpened) {
            throw new IllegalStateException("Current entry must be closed before a null can be written");
        }
        for (int i = 0; i < length; i++) {
            append(block, positions[offset + i]);
        }
    }

    @Override
    public BlockBuilder appendNull()
    {
        if (currentEntryOpened) {
            throw new IllegalStateException("Current entry must be closed before a null can be written");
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
        keyBlockBuilder.resetTo(offsets[positionCount]);
        valueBlockBuilder.resetTo(offsets[positionCount]);
    }

    private void entryAdded(boolean isNull)
    {
        if (keyBlockBuilder.getPositionCount() != valueBlockBuilder.getPositionCount()) {
            throw new IllegalStateException(format("keyBlock and valueBlock has different size: %s %s", keyBlockBuilder.getPositionCount(), valueBlockBuilder.getPositionCount()));
        }
        if (offsets.length <= positionCount + 1) {
            int newSize = calculateNewArraySize(offsets.length);
            if (valueIsValid != null) {
                valueIsValid = Bitmap.ensureCapacity(valueIsValid, newSize);
            }
            offsets = Arrays.copyOf(offsets, newSize + 1);
        }
        offsets[positionCount + 1] = keyBlockBuilder.getPositionCount();
        if (isNull) {
            initializeValidityForFirstNull();
            clear(valueIsValid, 0, positionCount);
        }
        else if (valueIsValid != null) {
            set(valueIsValid, 0, positionCount);
        }
        hasNullValue |= isNull;
        hasNonNullValue |= !isNull;
        positionCount++;

        if (blockBuilderStatus != null) {
            blockBuilderStatus.addBytes(Integer.BYTES + Byte.BYTES);
            blockBuilderStatus.addBytes((offsets[positionCount] - offsets[positionCount - 1]) * HASH_MULTIPLIER * Integer.BYTES);
        }
    }

    @Override
    public Block build()
    {
        return buildRegion(0, positionCount);
    }

    @Override
    public MapBlock buildValueBlock()
    {
        if (currentEntryOpened) {
            throw new IllegalStateException("Current entry must be closed before the block can be built");
        }

        Block keyBlock = keyBlockBuilder.build();
        Block valueBlock = valueBlockBuilder.build();
        return buildMapBlock(positionCount, hasNullValue ? valueIsValid : null, offsets, keyBlock, valueBlock);
    }

    Block buildRegion(int startPosition, int length)
    {
        if (currentEntryOpened) {
            throw new IllegalStateException("Current entry must be closed before the block can be built");
        }
        checkValidRegion(positionCount, startPosition, length);
        if (length > 1 && !hasNonNullValue) {
            return nullRle(length);
        }
        if (startPosition == 0 && length == positionCount) {
            return buildValueBlock();
        }

        int entriesStart = offsets[startPosition];
        int entriesEnd = offsets[startPosition + length];
        int entryCount = entriesEnd - entriesStart;

        Block keyBlock = buildBlockRegion(keyBlockBuilder, entriesStart, entryCount);
        Block valueBlock = buildBlockRegion(valueBlockBuilder, entriesStart, entryCount);
        int[] regionOffsets = compactOffsets(offsets, startPosition, length);
        long[] regionValueIsValid = compactBitmap(valueIsValid, startPosition, length);
        return buildMapBlock(length, regionValueIsValid, regionOffsets, keyBlock, valueBlock);
    }

    private MapBlock buildMapBlock(int length, @Nullable long[] valueIsValid, int[] offsets, Block keyBlock, Block valueBlock)
    {
        MapHashTables hashTables = MapHashTables.create(hashBuildMode, mapType, length, keyBlock, offsets, valueIsValid);
        return createMapBlockInternal(
                mapType,
                0,
                length,
                Optional.ofNullable(valueIsValid),
                offsets,
                keyBlock,
                valueBlock,
                hashTables);
    }

    @Override
    public String toString()
    {
        return "MapBlockBuilder{" +
                "positionCount=" + getPositionCount() +
                '}';
    }

    @Override
    public BlockBuilder newBlockBuilderLike(int expectedEntries, BlockBuilderStatus blockBuilderStatus)
    {
        return new MapBlockBuilder(
                mapType,
                blockBuilderStatus,
                keyBlockBuilder.newBlockBuilderLike(blockBuilderStatus),
                valueBlockBuilder.newBlockBuilderLike(blockBuilderStatus),
                new int[expectedEntries + 1],
                null);
    }

    private boolean initializeValidityForFirstNull()
    {
        if (valueIsValid != null) {
            return false;
        }
        valueIsValid = Bitmap.allocateWords(offsets.length - 1, false);
        setBits(valueIsValid, 0, 0, positionCount);
        return true;
    }

    private Block nullRle(int length)
    {
        Block emptyKeyBlock = mapType.getKeyType().createBlockBuilder(null, 0).build();
        Block emptyValueBlock = mapType.getValueType().createBlockBuilder(null, 0).build();
        int[] emptyOffsets = {0, 0};
        long[] valueIsValid = {0};
        return RunLengthEncodedBlock.create(
                createMapBlockInternal(
                        mapType,
                        0,
                        1,
                        Optional.of(valueIsValid),
                        emptyOffsets,
                        emptyKeyBlock,
                        emptyValueBlock,
                        MapHashTables.create(hashBuildMode, mapType, 0, emptyKeyBlock, emptyOffsets, valueIsValid)),
                length);
    }
}
