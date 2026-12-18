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

import io.airlift.slice.Slice;
import io.trino.spi.variant.Header;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.Variant;
import jakarta.annotation.Nullable;

import java.util.Optional;
import java.util.function.ObjLongConsumer;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.spi.block.Bitmap.checkBitRange;
import static io.trino.spi.block.Bitmap.compactBitmap;
import static io.trino.spi.block.Bitmap.copyBitmapAndAppendUnset;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.block.BlockUtil.checkArrayRange;
import static io.trino.spi.block.BlockUtil.checkValidPosition;
import static io.trino.spi.block.BlockUtil.checkValidRegion;
import static io.trino.spi.variant.Metadata.EMPTY_METADATA;
import static java.util.Objects.requireNonNull;

public final class VariantBlock
        implements ValueBlock
{
    private static final int INSTANCE_SIZE = instanceSize(VariantBlock.class);

    private final int startOffset;
    private final int positionCount;
    @Nullable
    private final long[] valueIsValid;
    /**
     * Metadata and value blocks have the same position count as this variant block. The field value of a null variant must be null.
     */
    private final Block metadata;
    private final Block values;

    private volatile long sizeInBytes = -1;
    private volatile long retainedSizeInBytes = -1;
    @Nullable
    private volatile VariantMetadataCache metadataCache;

    /**
     * Creates a variant block directly from metadata and value blocks.
     */
    public static VariantBlock create(int positionCount, Block metadata, Block values, Optional<long[]> valueIsValidOptional)
    {
        // verify that field values for null variants are null
        if (valueIsValidOptional.isPresent()) {
            long[] valueIsValid = valueIsValidOptional.get();
            checkBitRange(valueIsValid, 0, positionCount);
            verifyPositionsAreNull(metadata, valueIsValid, positionCount, "Metadata");
            verifyPositionsAreNull(values, valueIsValid, positionCount, "Values");
        }

        return createInternal(0, positionCount, valueIsValidOptional.orElse(null), metadata, values);
    }

    private static void verifyPositionsAreNull(Block block, long[] valueIsValid, int positionCount, String name)
    {
        for (int position = 0; position < positionCount; position++) {
            if (!Bitmap.isSet(valueIsValid, 0, position) && !block.isNull(position)) {
                throw new IllegalArgumentException("%s for null variant must be null: position %d".formatted(name, position));
            }
        }
    }

    static VariantBlock createInternal(int startOffset, int positionCount, @Nullable long[] valueIsValid, Block metadata, Block values)
    {
        return new VariantBlock(startOffset, positionCount, valueIsValid, metadata, values, null);
    }

    private VariantBlock(
            int startOffset,
            int positionCount,
            @Nullable long[] valueIsValid,
            Block metadata,
            Block values,
            @Nullable VariantMetadataCache metadataCache)
    {
        if (startOffset < 0) {
            throw new IllegalArgumentException("startOffset is negative");
        }

        if (positionCount < 0) {
            throw new IllegalArgumentException("positionCount is negative");
        }

        checkBitRange(valueIsValid, startOffset, positionCount);

        requireNonNull(metadata, "metadata is null");
        requireNonNull(values, "values is null");
        if (metadata.getPositionCount() != values.getPositionCount()) {
            throw new IllegalArgumentException("metadata and values blocks must have the same position count");
        }
        if (metadata.getPositionCount() - startOffset < positionCount) {
            throw new IllegalArgumentException("fieldBlock length is less than positionCount");
        }

        this.startOffset = startOffset;
        this.positionCount = positionCount;
        this.valueIsValid = positionCount == 0 ? null : valueIsValid;
        this.metadata = metadata;
        this.values = values;
        this.metadataCache = metadataCache;
    }

    public Block getMetadata()
    {
        if ((startOffset == 0) && (metadata.getPositionCount() == positionCount)) {
            return metadata;
        }
        return metadata.getRegion(startOffset, positionCount);
    }

    public Block getValues()
    {
        if ((startOffset == 0) && (values.getPositionCount() == positionCount)) {
            return values;
        }
        return values.getRegion(startOffset, positionCount);
    }

    /// Returns the basic type of the variant value at the specified raw position.
    ///
    /// Unlike [#getVariant(int)] and [#isNull(int)], the position indexes [#getRawValues()], not this block.
    /// To look up a position of this block, add [#getRawOffset()] to it.
    public Header.BasicType getBasicType(int rawPosition)
    {
        VariableWidthBlock variableWidthBlock = (VariableWidthBlock) values.getUnderlyingValueBlock();
        int valuePosition = values.getUnderlyingValuePosition(rawPosition);

        Slice rawSlice = variableWidthBlock.getRawSlice();
        int rawSliceOffset = variableWidthBlock.getRawSliceOffset(valuePosition);
        return Header.getBasicType(rawSlice.getByte(rawSliceOffset));
    }

    /// Returns the raw backing [Slice] for variant value bytes.
    ///
    /// Use [#getValueOffset(int)] and [#getValueLength(int)] to locate a specific block position within this slice.
    public Slice getValueSlice()
    {
        return ((VariableWidthBlock) values.getUnderlyingValueBlock()).getRawSlice();
    }

    /// Returns the byte offset in [#getValueSlice()] of the variant value at {@code position}.
    public int getValueOffset(int position)
    {
        checkValidPosition(position, positionCount);
        VariableWidthBlock valueBlock = (VariableWidthBlock) values.getUnderlyingValueBlock();
        return valueBlock.getRawSliceOffset(values.getUnderlyingValuePosition(startOffset + position));
    }

    /// Returns the byte length in [#getValueSlice()] of the variant value at {@code position}.
    public int getValueLength(int position)
    {
        checkValidPosition(position, positionCount);
        VariableWidthBlock valueBlock = (VariableWidthBlock) values.getUnderlyingValueBlock();
        return valueBlock.getSliceLength(values.getUnderlyingValuePosition(startOffset + position));
    }

    /// Returns the raw backing [Slice] for variant metadata bytes.
    ///
    /// Use [#getMetadataOffset(int)] and [#getMetadataLength(int)] to locate a specific block position within this slice.
    public Slice getMetadataSlice()
    {
        return ((VariableWidthBlock) metadata.getUnderlyingValueBlock()).getRawSlice();
    }

    /// Returns the byte offset in [#getMetadataSlice()] of the variant metadata at {@code position}.
    public int getMetadataOffset(int position)
    {
        checkValidPosition(position, positionCount);
        VariableWidthBlock metadataBlock = (VariableWidthBlock) metadata.getUnderlyingValueBlock();
        return metadataBlock.getRawSliceOffset(metadata.getUnderlyingValuePosition(startOffset + position));
    }

    /// Returns the byte length in [#getMetadataSlice()] of the variant metadata at {@code position}.
    public int getMetadataLength(int position)
    {
        checkValidPosition(position, positionCount);
        VariableWidthBlock metadataBlock = (VariableWidthBlock) metadata.getUnderlyingValueBlock();
        return metadataBlock.getSliceLength(metadata.getUnderlyingValuePosition(startOffset + position));
    }

    /// Returns the parsed [Metadata] for the non-null variant at {@code position}, using a cached instance when available.
    ///
    /// Returns [Metadata#EMPTY_METADATA] for non-container values without parsing the metadata column.
    public Metadata getMetadata(int position)
    {
        checkValidPosition(position, positionCount);
        int rawPosition = startOffset + position;
        VariableWidthBlock valueBlock = (VariableWidthBlock) values.getUnderlyingValueBlock();
        int valuePosition = values.getUnderlyingValuePosition(rawPosition);
        if (valueBlock.getSliceLength(valuePosition) == 0) {
            return EMPTY_METADATA;
        }
        if (!Header.getBasicType(valueBlock.getRawSlice().getByte(valueBlock.getRawSliceOffset(valuePosition))).isContainer()) {
            return EMPTY_METADATA;
        }
        return getRawMetadataValue(rawPosition);
    }

    private Metadata getRawMetadataValue(int rawPosition)
    {
        VariantMetadataCache cache = this.metadataCache;
        if (cache == null) {
            cache = new VariantMetadataCache(metadata);
            this.metadataCache = cache;
        }
        return cache.getMetadata(rawPosition);
    }

    public int getRawOffset()
    {
        return startOffset;
    }

    public Block getRawMetadata()
    {
        return metadata;
    }

    public Block getRawValues()
    {
        return values;
    }

    public int getOffsetBase()
    {
        return startOffset;
    }

    @Override
    public boolean mayHaveNull()
    {
        return valueIsValid != null;
    }

    @Override
    public boolean hasNull()
    {
        return Bitmap.hasUnsetBit(valueIsValid, startOffset, positionCount);
    }

    /// Returns raw validity bitmap words using the [Bitmap] encoding, or null if all positions are valid.
    ///
    /// The returned array is raw block storage. Use [getValidityBitmap()] unless the caller already has the matching
    /// raw bit offset.
    @Nullable
    public long[] getRawValueIsValid()
    {
        return valueIsValid;
    }

    @Override
    public int getPositionCount()
    {
        return positionCount;
    }

    @Override
    public long getSizeInBytes()
    {
        if (sizeInBytes >= 0) {
            return sizeInBytes;
        }

        long sizeInBytes = getRegionSizeInBytes(0, positionCount);
        this.sizeInBytes = sizeInBytes;
        return sizeInBytes;
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        long retainedSizeInBytes = this.retainedSizeInBytes;
        if (retainedSizeInBytes < 0) {
            retainedSizeInBytes = INSTANCE_SIZE + sizeOf(valueIsValid);
            retainedSizeInBytes += metadata.getRetainedSizeInBytes();
            retainedSizeInBytes += values.getRetainedSizeInBytes();
            this.retainedSizeInBytes = retainedSizeInBytes;
        }
        VariantMetadataCache cache = this.metadataCache;
        if (cache != null) {
            retainedSizeInBytes += cache.getRetainedSizeInBytes();
        }
        return retainedSizeInBytes;
    }

    @Override
    public void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
    {
        consumer.accept(metadata, metadata.getRetainedSizeInBytes());
        consumer.accept(values, values.getRetainedSizeInBytes());
        if (valueIsValid != null) {
            consumer.accept(valueIsValid, sizeOf(valueIsValid));
        }
        VariantMetadataCache cache = this.metadataCache;
        long ownSize = INSTANCE_SIZE + (cache != null ? cache.getRetainedSizeInBytes() : 0);
        consumer.accept(this, ownSize);
    }

    @Override
    public String toString()
    {
        return "VariantBlock{startOffset=%d, positionCount=%d}".formatted(startOffset, positionCount);
    }

    @Override
    public VariantBlock copyWithAppendedNull()
    {
        long[] newValueIsValid = compactBitmap(copyBitmapAndAppendUnset(valueIsValid, startOffset, positionCount), startOffset, positionCount + 1);
        Block newMetadata = getMetadata().copyWithAppendedNull();
        Block newValues = getValues().copyWithAppendedNull();
        return new VariantBlock(0, positionCount + 1, newValueIsValid, newMetadata, newValues, null);
    }

    @Override
    public VariantBlock copyPositions(int[] positions, int offset, int length)
    {
        checkArrayRange(positions, offset, length);

        Block newMetadata = copyBlockPositions(positions, offset, length, metadata, startOffset, positionCount);
        Block newValues = copyBlockPositions(positions, offset, length, values, startOffset, positionCount);

        long[] newValueIsValid = null;
        if (valueIsValid != null) {
            newValueIsValid = new long[Bitmap.wordsForBits(length)];
            for (int i = 0; i < length; i++) {
                if (Bitmap.isSet(valueIsValid, startOffset, positions[offset + i])) {
                    set(newValueIsValid, 0, i);
                }
            }
            if (!Bitmap.hasUnsetBit(newValueIsValid, 0, length)) {
                newValueIsValid = null;
            }
        }

        return new VariantBlock(0, length, newValueIsValid, newMetadata, newValues, null);
    }

    private static Block copyBlockPositions(int[] positions, int offset, int length, Block block, int blockOffset, int blockLength)
    {
        // If the variant block has a non-zero starting offset, we have to create a temporary block starting
        // from the correct offset before copying positions
        if (blockOffset != 0) {
            block = block.getRegion(blockOffset, blockLength);
        }
        return block.copyPositions(positions, offset, length);
    }

    @Override
    public VariantBlock getRegion(int positionOffset, int length)
    {
        checkValidRegion(positionCount, positionOffset, length);

        return new VariantBlock(startOffset + positionOffset, length, valueIsValid, metadata, values, metadataCache);
    }

    @Override
    public long getRegionSizeInBytes(int position, int length)
    {
        checkValidRegion(positionCount, position, length);

        long regionSizeInBytes = Byte.BYTES * (long) length;
        regionSizeInBytes += metadata.getRegionSizeInBytes(startOffset + position, length);
        regionSizeInBytes += values.getRegionSizeInBytes(startOffset + position, length);
        return regionSizeInBytes;
    }

    @Override
    public VariantBlock copyRegion(int positionOffset, int length)
    {
        checkValidRegion(positionCount, positionOffset, length);

        Block newMetadata = metadata.copyRegion(startOffset + positionOffset, length);
        Block newValues = values.copyRegion(startOffset + positionOffset, length);

        long[] newValueIsValid = compactBitmap(valueIsValid, startOffset + positionOffset, length);
        if (startOffset == 0 && newValueIsValid == valueIsValid && metadata == newMetadata && values == newValues) {
            return this;
        }
        return new VariantBlock(0, length, newValueIsValid, newMetadata, newValues, null);
    }

    public Variant getVariant(int position)
    {
        checkValidPosition(position, positionCount);
        if (isNull(position)) {
            throw new IllegalStateException("Position is null");
        }
        int rawPosition = startOffset + position;
        VariableWidthBlock valueBlock = (VariableWidthBlock) values.getUnderlyingValueBlock();
        int valuePosition = values.getUnderlyingValuePosition(rawPosition);
        Slice valueRawSlice = valueBlock.getRawSlice();
        int valueOffset = valueBlock.getRawSliceOffset(valuePosition);
        int valueLength = valueBlock.getSliceLength(valuePosition);

        Metadata parsedMetadata = valueLength > 0 && Header.getBasicType(valueRawSlice.getByte(valueOffset)).isContainer()
                ? getRawMetadataValue(rawPosition)
                : EMPTY_METADATA;
        return Variant.from(parsedMetadata, valueRawSlice.slice(valueOffset, valueLength));
    }

    @Override
    public VariantBlock getSingleValueBlock(int position)
    {
        checkValidPosition(position, positionCount);

        Block newMetadata = metadata.getSingleValueBlock(startOffset + position);
        Block newValues = values.getSingleValueBlock(startOffset + position);
        long[] newValueIsValid = isNull(position) ? new long[] {0} : null;
        return new VariantBlock(0, 1, newValueIsValid, newMetadata, newValues, null);
    }

    @Override
    public long getEstimatedDataSizeForStats(int position)
    {
        checkValidPosition(position, positionCount);

        if (isNull(position)) {
            return 0;
        }

        return metadata.getEstimatedDataSizeForStats(startOffset + position) +
                values.getEstimatedDataSizeForStats(startOffset + position);
    }

    @Override
    public boolean isNull(int position)
    {
        if (!mayHaveNull()) {
            return false;
        }
        checkValidPosition(position, positionCount);
        return !Bitmap.isSet(valueIsValid, startOffset, position);
    }

    public record VariantNestedBlocks(Block metadataBlock, Block valueBlock)
    {
        public VariantNestedBlocks
        {
            requireNonNull(metadataBlock, "metadataBlock is null");
            requireNonNull(valueBlock, "valueBlock is null");
        }
    }

    /**
     * Returns the nested variant fields from the specified block. The block maybe a RunLengthEncodedBlock, or
     * DictionaryBlock, but the underlying block must be a VariantBlock. The returned nested blocks will be the same
     * length as the specified block, which means they are not null suppressed.
     */
    // this code was copied from RowBlock
    public static VariantNestedBlocks getNestedFields(Block block)
    {
        if (block instanceof RunLengthEncodedBlock runLengthEncodedBlock) {
            VariantBlock variantBlock = (VariantBlock) runLengthEncodedBlock.getValue();
            return new VariantNestedBlocks(
                    RunLengthEncodedBlock.create(variantBlock.getMetadata(), runLengthEncodedBlock.getPositionCount()),
                    RunLengthEncodedBlock.create(variantBlock.getValues(), runLengthEncodedBlock.getPositionCount()));
        }
        if (block instanceof DictionaryBlock dictionaryBlock) {
            VariantBlock variantBlock = (VariantBlock) dictionaryBlock.getDictionary();
            return new VariantNestedBlocks(
                    dictionaryBlock.createProjection(variantBlock.getMetadata()),
                    dictionaryBlock.createProjection(variantBlock.getValues()));
        }
        if (block instanceof VariantBlock variantBlock) {
            return new VariantNestedBlocks(variantBlock.getMetadata(), variantBlock.getValues());
        }
        throw new IllegalArgumentException("Unexpected block type: " + block.getClass().getSimpleName());
    }

    /**
     * Returns the nested variant fields from the specified block with null variants suppressed. The block maybe a RunLengthEncodedBlock, or
     * DictionaryBlock, but the underlying block must be a VariantBlock. The returned nested blocks will not be the same
     * length as the specified block if it contains null variants.
     */
    // this code was copied from RowBlock
    public static VariantNestedBlocks getNullSuppressedNestedFields(Block block)
    {
        if (!block.mayHaveNull()) {
            return getNestedFields(block);
        }

        return switch (block) {
            case RunLengthEncodedBlock runLengthEncodedBlock -> {
                VariantBlock variantBlock = (VariantBlock) runLengthEncodedBlock.getValue();
                if (!variantBlock.isNull(0)) {
                    throw new IllegalStateException("Expected run length encoded block value to be null");
                }
                // all values are null, so return a zero-length block of the correct type
                yield new VariantNestedBlocks(
                        variantBlock.getMetadata().getRegion(0, 0),
                        variantBlock.getValues().getRegion(0, 0));
            }
            case DictionaryBlock dictionaryBlock -> {
                int[] newIds = new int[dictionaryBlock.getPositionCount()];
                int idCount = 0;
                for (int position = 0; position < newIds.length; position++) {
                    if (!dictionaryBlock.isNull(position)) {
                        newIds[idCount] = dictionaryBlock.getId(position);
                        idCount++;
                    }
                }
                int nonNullPositionCount = idCount;
                VariantBlock variantBlock = (VariantBlock) dictionaryBlock.getDictionary();
                yield new VariantNestedBlocks(
                        DictionaryBlock.create(nonNullPositionCount, variantBlock.getMetadata(), newIds),
                        DictionaryBlock.create(nonNullPositionCount, variantBlock.getValues(), newIds));
            }
            case VariantBlock variantBlock -> {
                int[] nonNullPositions = new int[variantBlock.getPositionCount()];
                int idCount = 0;
                for (int position = 0; position < nonNullPositions.length; position++) {
                    if (!variantBlock.isNull(position)) {
                        nonNullPositions[idCount] = position;
                        idCount++;
                    }
                }
                int nonNullPositionCount = idCount;
                yield new VariantNestedBlocks(
                        DictionaryBlock.create(nonNullPositionCount, variantBlock.getMetadata(), nonNullPositions),
                        DictionaryBlock.create(nonNullPositionCount, variantBlock.getValues(), nonNullPositions));
            }
            default -> throw new IllegalArgumentException("Unexpected block type: " + block.getClass().getSimpleName());
        };
    }

    @Override
    public VariantBlock getUnderlyingValueBlock()
    {
        return this;
    }

    @Override
    public Optional<Bitmap> getValidityBitmap()
    {
        if (valueIsValid == null) {
            return Optional.empty();
        }
        return Optional.of(new Bitmap(valueIsValid, startOffset, positionCount));
    }
}
