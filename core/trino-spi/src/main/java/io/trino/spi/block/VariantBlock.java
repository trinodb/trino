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
import static io.trino.spi.block.Bitmap.copyBitmapPositions;
import static io.trino.spi.block.BlockUtil.checkArrayRange;
import static io.trino.spi.block.BlockUtil.checkValidPosition;
import static io.trino.spi.block.BlockUtil.checkValidRegion;
import static io.trino.spi.variant.Metadata.EMPTY_METADATA;
import static io.trino.spi.variant.Metadata.EMPTY_METADATA_SLICE;
import static java.util.Objects.requireNonNull;

public final class VariantBlock
        implements ValueBlock
{
    private static final int INSTANCE_SIZE = instanceSize(VariantBlock.class);
    private static final Block EMPTY_METADATA_BLOCK = new VariableWidthBlock(1, EMPTY_METADATA_SLICE, new int[] {0, EMPTY_METADATA_SLICE.length()}, Optional.empty());

    /**
     * A region shares the columns of the block it was cut from, so position {@code p} of this block is at {@code startOffset + p} in
     * valueIsValid, metadata, values, shreddedRoot and metadataCache.
     *
     * <p>The accessors of a shredded block never expose this offset. The validity, columns and unshredded copy they return all come
     * from {@link #withoutOffset()} and start at the first position of this block, which matches {@link #getRawOffset()} being zero.
     */
    private final int startOffset;
    private final int positionCount;
    @Nullable
    private final long[] valueIsValid;
    /**
     * The value of a null variant must be null. The metadata of a null variant is never read, and may be non-null because a
     * metadata column can be shared by all rows.
     */
    private final Block metadata;
    /**
     * Null when this block is shredded. The values are then held by the shredded root.
     */
    @Nullable
    private final Block values;
    @Nullable
    private final VariantShreddingSchema shreddingSchema;
    @Nullable
    private final ShreddedVariantNode shreddedRoot;

    private final VariantMetadataCache metadataCache;

    /**
     * Equal block for a shredded region, whose columns only have the positions of this block. It is created when one of the
     * accessors for the columns is first used.
     */
    @Nullable
    private volatile VariantBlock withoutOffset;

    /**
     * Unshredded copy of a shredded block, created when one of the accessors for the binary form is first used. A region with an
     * offset does not have its own copy, but uses the one of {@link #withoutOffset}.
     */
    @Nullable
    private volatile VariantBlock unshredded;

    private volatile long sizeInBytes = -1;
    private volatile long retainedSizeInBytes = -1;

    /**
     * Creates a variant block directly from metadata and value blocks.
     */
    public static VariantBlock create(int positionCount, Block metadata, Block values, Optional<long[]> valueIsValidOptional)
    {
        // verify that values for null variants are null
        if (valueIsValidOptional.isPresent()) {
            long[] valueIsValid = valueIsValidOptional.get();
            checkBitRange(valueIsValid, 0, positionCount);
            for (int position = 0; position < positionCount; position++) {
                if (!Bitmap.isSet(valueIsValid, 0, position) && !values.isNull(position)) {
                    throw new IllegalArgumentException("Values for null variant must be null: position %d".formatted(position));
                }
            }
        }

        return createInternal(0, positionCount, valueIsValidOptional.orElse(null), metadata, values);
    }

    /// Creates a variant block from the columns of a Parquet shredded variant.
    ///
    /// The metadata is the column stored with the values. It is ignored where the variant is null.
    ///
    /// @throws IllegalArgumentException if the columns do not match the schema or break the shredding specification
    public static VariantBlock createShredded(
            int positionCount,
            Block metadata,
            VariantShreddingSchema shreddingSchema,
            ShreddedVariantNode shreddedRoot,
            Optional<long[]> valueIsValidOptional)
    {
        if (shreddingSchema instanceof VariantShreddingSchema.UntypedSchema) {
            throw new IllegalArgumentException("The root of a shredded variant must have typed values");
        }
        VariantBlock block = createShreddedInternal(positionCount, valueIsValidOptional.orElse(null), metadata, shreddingSchema, shreddedRoot);
        if (!(metadata.getUnderlyingValueBlock() instanceof VariableWidthBlock)) {
            throw new IllegalArgumentException("Metadata has block type %s, but expected VariableWidthBlock".formatted(metadata.getUnderlyingValueBlock().getClass().getSimpleName()));
        }
        if (metadata.mayHaveNull()) {
            for (int position = 0; position < positionCount; position++) {
                if (metadata.isNull(position) && !block.isNull(position)) {
                    throw new IllegalArgumentException("Metadata for non-null variant must not be null: position %d".formatted(position));
                }
            }
        }
        shreddedRoot.validate(shreddingSchema, block.valueIsValid);
        return block;
    }

    static VariantBlock createInternal(int startOffset, int positionCount, @Nullable long[] valueIsValid, Block metadata, Block values)
    {
        return new VariantBlock(startOffset, positionCount, valueIsValid, metadata, values, null);
    }

    /// Creates a shredded block without checking the null positions, or that the nodes match the schema.
    static VariantBlock createShreddedInternal(
            int positionCount,
            @Nullable long[] valueIsValid,
            Block metadata,
            VariantShreddingSchema shreddingSchema,
            ShreddedVariantNode shreddedRoot)
    {
        if (positionCount < 0) {
            throw new IllegalArgumentException("positionCount is negative");
        }
        requireNonNull(metadata, "metadata is null");
        requireNonNull(shreddedRoot, "shreddedRoot is null");
        if (metadata.getPositionCount() != positionCount || shreddedRoot.getPositionCount() != positionCount) {
            throw new IllegalArgumentException("metadata and shredded root must have the same position count as the block");
        }
        return new VariantBlock(0, positionCount, valueIsValid, metadata, shreddingSchema, shreddedRoot, null);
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
        this.shreddingSchema = null;
        this.shreddedRoot = null;
        this.metadataCache = metadataCache != null ? metadataCache : new VariantMetadataCache(metadata);
    }

    private VariantBlock(
            int startOffset,
            int positionCount,
            @Nullable long[] valueIsValid,
            Block metadata,
            VariantShreddingSchema shreddingSchema,
            ShreddedVariantNode shreddedRoot,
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
        requireNonNull(shreddingSchema, "shreddingSchema is null");
        requireNonNull(shreddedRoot, "shreddedRoot is null");
        if (metadata.getPositionCount() != shreddedRoot.getPositionCount()) {
            throw new IllegalArgumentException("metadata and shredded root must have the same position count");
        }
        if (metadata.getPositionCount() - startOffset < positionCount) {
            throw new IllegalArgumentException("metadata position count is less than startOffset + positionCount");
        }

        this.startOffset = startOffset;
        this.positionCount = positionCount;
        this.valueIsValid = positionCount == 0 ? null : valueIsValid;
        this.metadata = metadata;
        this.values = null;
        this.shreddingSchema = shreddingSchema;
        this.shreddedRoot = shreddedRoot;
        this.metadataCache = metadataCache != null ? metadataCache : new VariantMetadataCache(metadata);
    }

    /// Returns whether the values are held in the typed columns of [#getShreddedRoot()].
    ///
    /// All other methods work on a shredded block. However, the methods that expose the binary metadata and values
    /// convert the whole block to binary form the first time one of them is used, so code that handles shredded blocks
    /// should use [#getVariant(int)] or read the typed columns instead.
    public boolean isShredded()
    {
        return shreddedRoot != null;
    }

    /// Returns the schema of [#getShreddedRoot()], or null if this block is not shredded.
    @Nullable
    public VariantShreddingSchema getShreddingSchema()
    {
        return shreddingSchema;
    }

    /// Returns the typed columns of this block, or null if this block is not shredded. The columns have the positions of this block.
    @Nullable
    public ShreddedVariantNode getShreddedRoot()
    {
        return isShredded() ? withoutOffset().shreddedRoot : null;
    }

    /// Returns the metadata that the untyped values of [#getShreddedRoot()] refer to, or null if this block is not shredded.
    ///
    /// This can differ from [#getMetadata()], which adds field names that are missing from the stored metadata.
    @Nullable
    public Block getShreddedMetadata()
    {
        return isShredded() ? withoutOffset().metadata : null;
    }

    /// Returns whether the position holds a value in the typed columns. This is false if the block is not shredded or the
    /// position is null.
    public boolean hasShreddedValue(int position)
    {
        checkValidPosition(position, positionCount);
        return isShredded() && !isNull(position) && shreddedRoot.hasTypedValue(startOffset + position);
    }

    /// Returns a field of the shredded object at the position, or empty if the object does not have the field. Only the
    /// requested field is converted to binary form.
    ///
    /// @throws IllegalStateException if the position is null
    /// @throws IllegalArgumentException if the position does not hold a shredded object
    public Optional<Variant> getShreddedObjectField(int position, Slice fieldName)
    {
        requireNonNull(fieldName, "fieldName is null");
        checkValidPosition(position, positionCount);
        if (isNull(position)) {
            throw new IllegalStateException("Position is null");
        }
        if (!(shreddedRoot instanceof ShreddedVariantNode.ObjectNode objectNode) || !objectNode.hasTypedValue(startOffset + position)) {
            throw new IllegalArgumentException("Position %d is not a shredded object".formatted(position));
        }
        return ShreddedVariantReconstructor.reconstructField(metadataCache, (VariantShreddingSchema.ObjectSchema) shreddingSchema, objectNode, startOffset + position, fieldName);
    }

    /// Returns the number of elements of the shredded array at the position.
    ///
    /// @throws IllegalStateException if the position is null
    /// @throws IllegalArgumentException if the position does not hold a shredded array
    public int getShreddedArrayLength(int position)
    {
        int[] offsets = getShreddedArrayNode(position).getRawOffsets();
        return offsets[startOffset + position + 1] - offsets[startOffset + position];
    }

    /// Returns an element of the shredded array at the position. Only the requested element is converted to binary form.
    ///
    /// @param index the index of the element, starting at zero
    /// @throws IllegalStateException if the position is null
    /// @throws IllegalArgumentException if the position does not hold a shredded array
    /// @throws IndexOutOfBoundsException if the array does not have the element
    public Variant getShreddedArrayElement(int position, int index)
    {
        ShreddedVariantNode.ArrayNode arrayNode = getShreddedArrayNode(position);
        return ShreddedVariantReconstructor.reconstructElement(metadataCache, (VariantShreddingSchema.ArraySchema) shreddingSchema, arrayNode, startOffset + position, index);
    }

    private ShreddedVariantNode.ArrayNode getShreddedArrayNode(int position)
    {
        checkValidPosition(position, positionCount);
        if (isNull(position)) {
            throw new IllegalStateException("Position is null");
        }
        if (!(shreddedRoot instanceof ShreddedVariantNode.ArrayNode arrayNode) || !arrayNode.hasTypedValue(startOffset + position)) {
            throw new IllegalArgumentException("Position %d is not a shredded array".formatted(position));
        }
        return arrayNode;
    }

    /// Returns a field of the shredded objects as a block that shares the columns of this block.
    ///
    /// The result is null where this block is null, where the object does not have the field, and where this block does not
    /// hold a shredded object. A field that is Variant null is not null in the result. A field without typed values gives an
    /// unshredded block.
    ///
    /// Callers must evaluate the rows without a shredded object another way, because their value is Variant null or is only
    /// stored in binary form. These are the rows that are not null, and for which [ShreddedVariantNode.ObjectNode#hasTypedValue]
    /// is false. There are none when [ShreddedVariantNode.ObjectNode#getRawObjectIsPresent()] is null. To read a field of a
    /// field, test this at each level.
    ///
    /// The untyped values are not checked, so a truncated value only fails when it is read from the result.
    ///
    /// @param fieldIndex the index of the field in [VariantShreddingSchema.ObjectSchema#fields()]
    /// @throws IllegalStateException if this block is not shredded into objects
    public VariantBlock getShreddedObjectFieldBlock(int fieldIndex)
    {
        if (!(shreddedRoot instanceof ShreddedVariantNode.ObjectNode objectNode)) {
            throw new IllegalStateException("Block is not shredded into objects");
        }
        VariantBlock withoutOffset = withoutOffset();
        if (withoutOffset != this) {
            return withoutOffset.getShreddedObjectFieldBlock(fieldIndex);
        }
        VariantShreddingSchema fieldSchema = ((VariantShreddingSchema.ObjectSchema) shreddingSchema).fields().get(fieldIndex).schema();
        ShreddedVariantNode fieldNode = objectNode.getFieldNode(fieldIndex);
        long[] objectIsPresent = objectNode.getRawObjectIsPresent();
        long[] fieldIsPresent = fieldNode.getValueIsPresent(objectIsPresent == null ? valueIsValid : objectIsPresent);
        Block fieldMetadata = metadata;
        VariantMetadataCache fieldMetadataCache = metadataCache;
        if (!fieldNode.mayHoldContainers()) {
            // The metadata has the names of all fields of the variant, which would count towards the size of this field
            fieldMetadata = RunLengthEncodedBlock.create(EMPTY_METADATA_BLOCK, positionCount);
            fieldMetadataCache = null;
        }
        if (fieldNode instanceof ShreddedVariantNode.UntypedNode) {
            return new VariantBlock(0, positionCount, fieldIsPresent, fieldMetadata, fieldNode.getUntypedValues(), fieldMetadataCache);
        }
        return new VariantBlock(0, positionCount, fieldIsPresent, fieldMetadata, fieldSchema, fieldNode, fieldMetadataCache);
    }

    /// Returns this shredded block, or for a region of the columns, an equal block whose columns have exactly the positions
    /// of this block. The columns stay encoded, and are views of the original columns.
    private VariantBlock withoutOffset()
    {
        if (startOffset == 0 && shreddedRoot.getPositionCount() == positionCount) {
            return this;
        }
        VariantBlock withoutOffset = this.withoutOffset;
        if (withoutOffset != null) {
            return withoutOffset;
        }
        // Callers combine the results of several accessors, so all of them must see the same block
        synchronized (this) {
            if (this.withoutOffset == null) {
                this.withoutOffset = createShreddedInternal(
                        positionCount,
                        compactBitmap(valueIsValid, startOffset, positionCount),
                        metadata.getRegion(startOffset, positionCount),
                        shreddingSchema,
                        shreddedRoot.getRegion(startOffset, positionCount));
            }
            return this.withoutOffset;
        }
    }

    private VariantBlock unshredded()
    {
        VariantBlock withoutOffset = withoutOffset();
        if (withoutOffset != this) {
            return withoutOffset.unshredded();
        }
        VariantBlock unshredded = this.unshredded;
        if (unshredded != null) {
            return unshredded;
        }
        // Callers combine the results of several accessors, so all of them must see the same copy
        synchronized (this) {
            if (this.unshredded == null) {
                this.unshredded = ShreddedVariantReconstructor.reconstructAll(positionCount, valueIsValid, metadata, metadataCache, shreddingSchema, shreddedRoot);
            }
            return this.unshredded;
        }
    }

    public Block getMetadata()
    {
        if (isShredded()) {
            return unshredded().getMetadata();
        }
        if ((startOffset == 0) && (metadata.getPositionCount() == positionCount)) {
            return metadata;
        }
        return metadata.getRegion(startOffset, positionCount);
    }

    public Block getValues()
    {
        if (isShredded()) {
            return unshredded().getValues();
        }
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
        if (isShredded()) {
            return unshredded().getBasicType(rawPosition);
        }
        VariableWidthBlock variableWidthBlock = (VariableWidthBlock) values.getUnderlyingValueBlock();
        int valuePosition = values.getUnderlyingValuePosition(rawPosition);

        Slice rawSlice = variableWidthBlock.getRawSlice();
        int rawSliceOffset = variableWidthBlock.getRawSliceOffset(valuePosition);
        return Header.getBasicType(rawSlice.getByte(rawSliceOffset));
    }

    /// Returns the raw backing [Slice] for variant value bytes.
    ///
    /// Use [#getValueOffset(int)] and [#getValueLength(int)] to locate a specific block position within this slice.
    public Slice getRawValueSlice()
    {
        if (isShredded()) {
            return unshredded().getRawValueSlice();
        }
        return ((VariableWidthBlock) values.getUnderlyingValueBlock()).getRawSlice();
    }

    /// Returns the byte offset in [#getRawValueSlice()] of the variant value at {@code position}.
    public int getValueOffset(int position)
    {
        if (isShredded()) {
            return unshredded().getValueOffset(position);
        }
        checkValidPosition(position, positionCount);
        VariableWidthBlock valueBlock = (VariableWidthBlock) values.getUnderlyingValueBlock();
        return valueBlock.getRawSliceOffset(values.getUnderlyingValuePosition(startOffset + position));
    }

    /// Returns the byte length in [#getRawValueSlice()] of the variant value at {@code position}.
    public int getValueLength(int position)
    {
        if (isShredded()) {
            return unshredded().getValueLength(position);
        }
        checkValidPosition(position, positionCount);
        VariableWidthBlock valueBlock = (VariableWidthBlock) values.getUnderlyingValueBlock();
        return valueBlock.getSliceLength(values.getUnderlyingValuePosition(startOffset + position));
    }

    /// Returns the raw backing [Slice] for variant metadata bytes.
    ///
    /// Use [#getMetadataOffset(int)] and [#getMetadataLength(int)] to locate a specific block position within this slice.
    public Slice getRawMetadataSlice()
    {
        if (isShredded()) {
            return unshredded().getRawMetadataSlice();
        }
        return ((VariableWidthBlock) metadata.getUnderlyingValueBlock()).getRawSlice();
    }

    /// Returns the byte offset in [#getRawMetadataSlice()] of the variant metadata at {@code position}.
    public int getMetadataOffset(int position)
    {
        if (isShredded()) {
            return unshredded().getMetadataOffset(position);
        }
        checkValidPosition(position, positionCount);
        VariableWidthBlock metadataBlock = (VariableWidthBlock) metadata.getUnderlyingValueBlock();
        return metadataBlock.getRawSliceOffset(metadata.getUnderlyingValuePosition(startOffset + position));
    }

    /// Returns the byte length in [#getRawMetadataSlice()] of the variant metadata at {@code position}.
    public int getMetadataLength(int position)
    {
        if (isShredded()) {
            return unshredded().getMetadataLength(position);
        }
        checkValidPosition(position, positionCount);
        VariableWidthBlock metadataBlock = (VariableWidthBlock) metadata.getUnderlyingValueBlock();
        return metadataBlock.getSliceLength(metadata.getUnderlyingValuePosition(startOffset + position));
    }

    /// Returns the parsed [Metadata] for the non-null variant at {@code position}, using a cached instance when available.
    ///
    /// Returns [Metadata#EMPTY_METADATA] for non-container values without parsing the metadata column.
    public Metadata getMetadata(int position)
    {
        if (isShredded()) {
            return unshredded().getMetadata(position);
        }
        checkValidPosition(position, positionCount);
        int rawPosition = startOffset + position;
        VariableWidthBlock valueBlock = (VariableWidthBlock) values.getUnderlyingValueBlock();
        int valuePosition = values.getUnderlyingValuePosition(rawPosition);
        return getCachedMetadata(rawPosition, valueBlock.getRawSlice(), valueBlock.getRawSliceOffset(valuePosition), valueBlock.getSliceLength(valuePosition));
    }

    private Metadata getCachedMetadata(int rawPosition, Slice valueRawSlice, int valueOffset, int valueLength)
    {
        if (valueLength == 0 || !Header.getBasicType(valueRawSlice.getByte(valueOffset)).isContainer()) {
            return EMPTY_METADATA;
        }
        return metadataCache.getMetadata(rawPosition);
    }

    /// Returns the offset of the first position of this block in [#getRawMetadata()], [#getRawValues()] and
    /// [#getRawValueIsValid()]. It is always zero for a shredded block.
    public int getRawOffset()
    {
        return isShredded() ? 0 : startOffset;
    }

    public Block getRawMetadata()
    {
        if (isShredded()) {
            return unshredded().getRawMetadata();
        }
        return metadata;
    }

    public Block getRawValues()
    {
        if (isShredded()) {
            return unshredded().getRawValues();
        }
        return values;
    }

    public int getOffsetBase()
    {
        return getRawOffset();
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
        return isShredded() ? withoutOffset().valueIsValid : valueIsValid;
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
            if (isShredded()) {
                retainedSizeInBytes += shreddedRoot.getRetainedSizeInBytes();
            }
            else {
                retainedSizeInBytes += values.getRetainedSizeInBytes();
            }
            retainedSizeInBytes += metadataCache.getRetainedSizeInBytes();
            this.retainedSizeInBytes = retainedSizeInBytes;
        }
        return retainedSizeInBytes + withoutOffsetRetainedSizeInBytes() + unshreddedRetainedSizeInBytes();
    }

    /// Returns the size of the block without an offset, without the columns it shares with this block. This can be slightly too
    /// large, because a bitmap or an offset array that both blocks use is counted twice.
    private long withoutOffsetRetainedSizeInBytes()
    {
        VariantBlock withoutOffset = this.withoutOffset;
        if (withoutOffset == null) {
            return 0;
        }
        long[] size = {withoutOffset.unshreddedRetainedSizeInBytes()};
        withoutOffset.retainedBytesForEachPart((part, partSize) -> {
            if (part != withoutOffset && part instanceof Block column) {
                // The columns are views, so only their instances are new
                column.retainedBytesForEachPart((columnPart, columnPartSize) -> size[0] += columnPart == column ? columnPartSize : 0);
            }
            else {
                size[0] += partSize;
            }
        });
        return size[0];
    }

    /// Returns the size of the unshredded copy, without the parts it shares with this block.
    private long unshreddedRetainedSizeInBytes()
    {
        VariantBlock unshredded = this.unshredded;
        if (unshredded == null) {
            return 0;
        }
        long size = unshredded.getRetainedSizeInBytes() - sizeOf(valueIsValid);
        if (unshredded.metadata == metadata) {
            size -= metadata.getRetainedSizeInBytes();
        }
        return size;
    }

    /// The regions of a block report the same columns, nodes, bitmaps, offsets and metadata cache, each with the same size, so a
    /// consumer that counts every part once counts the data of a block once for all of its regions.
    ///
    /// The sizes add up to [#getRetainedSizeInBytes()], except for the copies that a shredded block creates when they are first
    /// needed. These are only part of the retained size, because a consumer may be tracking this block when they appear, and
    /// would later remove a size that it never added.
    @Override
    public void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
    {
        consumer.accept(metadata, metadata.getRetainedSizeInBytes());
        if (isShredded()) {
            shreddedRoot.retainedBytesForEachPart(consumer);
        }
        else {
            consumer.accept(values, values.getRetainedSizeInBytes());
        }
        if (valueIsValid != null) {
            consumer.accept(valueIsValid, sizeOf(valueIsValid));
        }
        consumer.accept(metadataCache, metadataCache.getRetainedSizeInBytes());
        consumer.accept(this, INSTANCE_SIZE);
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
        if (isShredded()) {
            Block metadata = this.metadata;
            ShreddedVariantNode shreddedRoot = this.shreddedRoot;
            if (startOffset != 0 || shreddedRoot.getPositionCount() != positionCount) {
                metadata = metadata.getRegion(startOffset, positionCount);
                shreddedRoot = shreddedRoot.getRegion(startOffset, positionCount);
            }
            return createShreddedInternal(positionCount + 1, newValueIsValid, metadata.copyWithAppendedNull(), shreddingSchema, shreddedRoot.copyWithAppendedNull());
        }
        Block newMetadata = getMetadata().copyWithAppendedNull();
        Block newValues = getValues().copyWithAppendedNull();
        return new VariantBlock(0, positionCount + 1, newValueIsValid, newMetadata, newValues, null);
    }

    @Override
    public VariantBlock copyPositions(int[] positions, int offset, int length)
    {
        checkArrayRange(positions, offset, length);
        if (isShredded()) {
            // The columns can have more positions than this block, so copying them does not verify the positions
            for (int i = 0; i < length; i++) {
                checkValidPosition(positions[offset + i], positionCount);
            }
            long[] newValueIsValid = copyBitmapPositions(valueIsValid, startOffset, positions, offset, length);
            if (startOffset != 0) {
                int[] columnPositions = new int[length];
                for (int i = 0; i < length; i++) {
                    columnPositions[i] = startOffset + positions[offset + i];
                }
                positions = columnPositions;
                offset = 0;
            }
            return createShreddedInternal(
                    length,
                    newValueIsValid,
                    metadata.copyPositions(positions, offset, length),
                    shreddingSchema,
                    shreddedRoot.copyPositions(positions, offset, length));
        }

        Block newMetadata = copyBlockPositions(positions, offset, length, metadata, startOffset, positionCount);
        Block newValues = copyBlockPositions(positions, offset, length, values, startOffset, positionCount);

        long[] newValueIsValid = copyBitmapPositions(valueIsValid, startOffset, positions, offset, length);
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
        if (isShredded()) {
            if (length == positionCount) {
                return this;
            }
            return new VariantBlock(startOffset + positionOffset, length, valueIsValid, metadata, shreddingSchema, shreddedRoot, metadataCache);
        }

        return new VariantBlock(startOffset + positionOffset, length, valueIsValid, metadata, values, metadataCache);
    }

    @Override
    public long getRegionSizeInBytes(int position, int length)
    {
        checkValidRegion(positionCount, position, length);

        long regionSizeInBytes = Byte.BYTES * (long) length;
        regionSizeInBytes += metadata.getRegionSizeInBytes(startOffset + position, length);
        if (isShredded()) {
            return regionSizeInBytes + shreddedRoot.getRegionSizeInBytes(startOffset + position, length);
        }
        regionSizeInBytes += values.getRegionSizeInBytes(startOffset + position, length);
        return regionSizeInBytes;
    }

    @Override
    public VariantBlock copyRegion(int positionOffset, int length)
    {
        checkValidRegion(positionCount, positionOffset, length);
        if (isShredded()) {
            Block newMetadata = metadata.copyRegion(startOffset + positionOffset, length);
            ShreddedVariantNode newShreddedRoot = shreddedRoot.copyRegion(startOffset + positionOffset, length);
            long[] newValueIsValid = compactBitmap(valueIsValid, startOffset + positionOffset, length);
            if (startOffset == 0 && length == positionCount && newValueIsValid == valueIsValid && newMetadata == metadata && newShreddedRoot == shreddedRoot) {
                return this;
            }
            return createShreddedInternal(length, newValueIsValid, newMetadata, shreddingSchema, newShreddedRoot.copyObjectNodes());
        }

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
        if (isShredded()) {
            return ShreddedVariantReconstructor.reconstruct(metadataCache, shreddingSchema, shreddedRoot, startOffset + position);
        }
        int rawPosition = startOffset + position;
        VariableWidthBlock valueBlock = (VariableWidthBlock) values.getUnderlyingValueBlock();
        int valuePosition = values.getUnderlyingValuePosition(rawPosition);
        Slice valueRawSlice = valueBlock.getRawSlice();
        int valueOffset = valueBlock.getRawSliceOffset(valuePosition);
        int valueLength = valueBlock.getSliceLength(valuePosition);
        // A row is returned unchecked, so reject an empty one before its header is read
        if (valueLength == 0) {
            throw new IllegalArgumentException("Empty variant value");
        }

        Metadata parsedMetadata = getCachedMetadata(rawPosition, valueRawSlice, valueOffset, valueLength);
        return Variant.from(parsedMetadata, valueRawSlice.slice(valueOffset, valueLength));
    }

    @Override
    public VariantBlock getSingleValueBlock(int position)
    {
        checkValidPosition(position, positionCount);
        if (isShredded()) {
            return copyRegion(position, 1);
        }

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

        if (isShredded()) {
            return metadata.getEstimatedDataSizeForStats(startOffset + position) + shreddedRoot.getEstimatedDataSizeForStats(startOffset + position);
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
