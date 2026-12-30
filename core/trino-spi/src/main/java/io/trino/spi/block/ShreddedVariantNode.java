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
import io.trino.spi.block.VariantShreddingSchema.ArraySchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.block.VariantShreddingSchema.UntypedSchema;
import io.trino.spi.variant.Header;
import io.trino.spi.variant.Metadata;
import jakarta.annotation.Nullable;

import java.util.Optional;
import java.util.function.ObjLongConsumer;
import java.util.function.UnaryOperator;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.trino.spi.block.Bitmap.checkBitRange;
import static io.trino.spi.block.Bitmap.compactBitmap;
import static io.trino.spi.block.Bitmap.copyBitmapAndAppendUnset;
import static io.trino.spi.block.Bitmap.copyBitmapPositions;
import static io.trino.spi.block.Bitmap.getBits;
import static io.trino.spi.block.Bitmap.lowBitsMask;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.spi.block.BlockUtil.arraySame;
import static io.trino.spi.block.BlockUtil.checkValidPosition;
import static io.trino.spi.block.BlockUtil.compactOffsets;
import static io.trino.spi.block.BlockUtil.copyOffsetsAndAppendNull;
import static io.trino.spi.block.VariantMetadataCache.METADATA_ENTRY_SIZE;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.variant.Header.BasicType.OBJECT;
import static java.util.Objects.requireNonNull;

/// The columns that hold the values described by one [VariantShreddingSchema] of a shredded [VariantBlock].
///
/// Each position holds a typed value, an untyped value in binary Variant form, or neither. Neither means that an
/// object field is missing, and means Variant null at the root and for array elements. Only an object may have both,
/// in which case the untyped value is a residual object with the fields that do not have their own column.
///
/// When the untyped values are null, no position has one, so a batch that is fully typed can be recognized without
/// looking at its positions. The reverse does not hold, because regions and copies keep the block even if none of their
/// positions has an untyped value.
///
/// Every column has the position count of the node, except that the element node of an array has one position for each
/// element. Everything below a position without a typed value is missing.
public abstract sealed class ShreddedVariantNode
{
    private final int positionCount;
    @Nullable
    private final Block untypedValues;

    private ShreddedVariantNode(int positionCount, @Nullable Block untypedValues)
    {
        if (positionCount < 0) {
            throw new IllegalArgumentException("positionCount is negative");
        }
        if (untypedValues != null) {
            checkPositionCount("untypedValues", untypedValues.getPositionCount(), positionCount);
        }
        this.positionCount = positionCount;
        this.untypedValues = untypedValues;
    }

    public final int getPositionCount()
    {
        return positionCount;
    }

    /// Returns the values stored in binary Variant form as a `VARBINARY` block. Null means that no position has an untyped
    /// value, but a block may also hold only nulls.
    @Nullable
    public final Block getUntypedValues()
    {
        return untypedValues;
    }

    /// Returns whether the position holds a value in the typed columns.
    ///
    /// The result is only meaningful when the parent has a typed value at the position, or for the root, when the
    /// variant is not SQL null.
    public abstract boolean hasTypedValue(int position);

    /// Returns whether the position holds a typed or an untyped value.
    final boolean hasValue(int position)
    {
        return hasTypedValue(position) || (untypedValues != null && !untypedValues.isNull(position));
    }

    @Nullable
    final Slice getUntypedValue(int position)
    {
        if (untypedValues == null || untypedValues.isNull(position)) {
            return null;
        }
        return VARBINARY.getSlice(untypedValues, position);
    }

    /// Returns the positions that hold a typed or an untyped value, using the [Bitmap] encoding, or null if all of them do.
    ///
    /// @param parentHasValue the positions where the parent has a typed value, or null if it has one at every position
    @Nullable
    final long[] getValueIsPresent(@Nullable long[] parentHasValue)
    {
        long[] typedValueIsPresent;
        switch (this) {
            case UntypedNode _ -> {
                return getNonNullPositions(untypedValues);
            }
            case PrimitiveNode primitiveNode -> typedValueIsPresent = getNonNullPositions(primitiveNode.typedValues);
            case ObjectNode objectNode -> typedValueIsPresent = compactBitmap(objectNode.objectIsPresent == null ? parentHasValue : objectNode.objectIsPresent, 0, positionCount);
            case ArrayNode arrayNode -> typedValueIsPresent = compactBitmap(arrayNode.arrayIsPresent == null ? parentHasValue : arrayNode.arrayIsPresent, 0, positionCount);
        }
        if (typedValueIsPresent == null || untypedValues == null) {
            return typedValueIsPresent;
        }
        long[] untypedValueIsPresent = getNonNullPositions(untypedValues);
        if (untypedValueIsPresent == null) {
            return null;
        }
        long[] valueIsPresent = new long[wordsForBits(positionCount)];
        for (int i = 0; i < valueIsPresent.length; i++) {
            valueIsPresent[i] = typedValueIsPresent[i] | untypedValueIsPresent[i];
        }
        return compactBitmap(valueIsPresent, 0, positionCount);
    }

    /// Returns the positions that are not null, using the [Bitmap] encoding, or null if all of them are. The result may be the
    /// validity bitmap of the block, so it must not be changed.
    @Nullable
    private static long[] getNonNullPositions(Block block)
    {
        if (!block.mayHaveNull()) {
            return null;
        }
        int positionCount = block.getPositionCount();
        if (block instanceof ValueBlock valueBlock) {
            return valueBlock.getValidityBitmap()
                    .map(validity -> compactBitmap(validity.getRawWords(), validity.getRawBitOffset(), positionCount))
                    .orElse(null);
        }
        long[] valueIsValid = new long[wordsForBits(positionCount)];
        if (block instanceof RunLengthEncodedBlock) {
            // The value is null
            return valueIsValid;
        }
        for (int position = 0; position < positionCount; position++) {
            if (!block.isNull(position)) {
                Bitmap.set(valueIsValid, 0, position);
            }
        }
        return compactBitmap(valueIsValid, 0, positionCount);
    }

    /// Returns whether some value may be an object or an array, which are the only values that use the metadata.
    final boolean mayHoldContainers()
    {
        return switch (this) {
            case UntypedNode _, PrimitiveNode _ -> untypedValues != null && holdsContainer(untypedValues);
            case ObjectNode _, ArrayNode _ -> true;
        };
    }

    private static boolean holdsContainer(Block untypedValues)
    {
        VariableWidthBlock values = (VariableWidthBlock) untypedValues.getUnderlyingValueBlock();
        if (values.getPositionCount() < untypedValues.getPositionCount()) {
            // An unused dictionary entry can only keep metadata that is not needed
            untypedValues = values;
        }
        for (int position = 0; position < untypedValues.getPositionCount(); position++) {
            int valuePosition = untypedValues.getUnderlyingValuePosition(position);
            if (!values.isNull(valuePosition) &&
                    values.getSliceLength(valuePosition) > 0 &&
                    Header.getBasicType(values.getRawSlice().getByte(values.getRawSliceOffset(valuePosition))).isContainer()) {
                return true;
            }
        }
        return false;
    }

    abstract ShreddedVariantNode getRegion(int offset, int length);

    abstract ShreddedVariantNode copyRegion(int offset, int length);

    abstract ShreddedVariantNode copyPositions(int[] positions, int offset, int length);

    abstract ShreddedVariantNode copyWithAppendedNull();

    /// Returns a node with the same columns whose object nodes are new. An object node remembers the metadata it was last read
    /// with, so a block with a copied metadata column must not share it with the original block.
    abstract ShreddedVariantNode copyObjectNodes();

    long getRegionSizeInBytes(int offset, int length)
    {
        return untypedValues == null ? 0 : untypedValues.getRegionSizeInBytes(offset, length);
    }

    long getEstimatedDataSizeForStats(int position)
    {
        return untypedValues == null ? 0 : untypedValues.getEstimatedDataSizeForStats(position);
    }

    final long getRetainedSizeInBytes()
    {
        long[] size = {0};
        retainedBytesForEachPart((_, partSize) -> size[0] += partSize);
        return size[0];
    }

    /// Reports the columns, bitmaps and offsets of this node and everything below it, following the rules of
    /// [Block#retainedBytesForEachPart(ObjLongConsumer)]. Each node is a part of its own, because regions share the nodes.
    void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
    {
        if (untypedValues != null) {
            consumer.accept(untypedValues, untypedValues.getRetainedSizeInBytes());
        }
    }

    /// Verifies that this node has the shape of the schema, and that every position follows the rules in the class description.
    abstract void validate(VariantShreddingSchema schema, @Nullable long[] parentHasValue);

    final void validateUntypedValues(VariantShreddingSchema schema, @Nullable long[] parentHasValue)
    {
        if (untypedValues == null) {
            return;
        }
        if (!schema.hasUntypedValue()) {
            throw new IllegalArgumentException("Untyped values are not allowed by schema " + schema);
        }
        if (!(untypedValues.getUnderlyingValueBlock() instanceof VariableWidthBlock)) {
            throw new IllegalArgumentException("Untyped values have block type %s, but expected VariableWidthBlock".formatted(untypedValues.getUnderlyingValueBlock().getClass().getSimpleName()));
        }
        for (int position = 0; position < positionCount; position++) {
            if (untypedValues.isNull(position)) {
                continue;
            }
            if (!isSet(parentHasValue, position)) {
                throw new IllegalArgumentException("Untyped value must be null when the parent has no value: position %s".formatted(position));
            }
            if (hasTypedValue(position) && !(this instanceof ObjectNode && isUntypedObject(position))) {
                throw new IllegalArgumentException("Only an object may have both a typed value and an untyped object: position %s".formatted(position));
            }
        }
    }

    private boolean isUntypedObject(int position)
    {
        Slice untypedValue = getUntypedValue(position);
        return untypedValue != null && untypedValue.length() > 0 && Header.getBasicType(untypedValue.getByte(0)) == OBJECT;
    }

    private static boolean isSet(@Nullable long[] bitmap, int position)
    {
        return bitmap == null || Bitmap.isSet(bitmap, 0, position);
    }

    private static void checkPositionCount(String name, int actual, int expected)
    {
        if (actual != expected) {
            throw new IllegalArgumentException("%s has %s positions, but expected %s".formatted(name, actual, expected));
        }
    }

    private static <T extends VariantShreddingSchema> T checkSchema(VariantShreddingSchema schema, Class<T> expected)
    {
        if (!expected.isInstance(schema)) {
            throw new IllegalArgumentException("Expected %s, but schema is %s".formatted(expected.getSimpleName(), schema));
        }
        return expected.cast(schema);
    }

    @Nullable
    private static Block getBlockRegion(@Nullable Block block, int offset, int length)
    {
        return block == null ? null : block.getRegion(offset, length);
    }

    @Nullable
    private static Block copyBlockRegion(@Nullable Block block, int offset, int length)
    {
        return block == null ? null : block.copyRegion(offset, length);
    }

    @Nullable
    private static Block copyBlockPositions(@Nullable Block block, int[] positions, int offset, int length)
    {
        return block == null ? null : block.copyPositions(positions, offset, length);
    }

    @Nullable
    private static Block copyBlockWithAppendedNull(@Nullable Block block)
    {
        return block == null ? null : block.copyWithAppendedNull();
    }

    /// Null means that every position whose parent has a value is set, which remains true after appending a null to the parent.
    @Nullable
    private static long[] appendUnset(@Nullable long[] bitmap, int positionCount)
    {
        return bitmap == null ? null : copyBitmapAndAppendUnset(bitmap, 0, positionCount);
    }

    /// Holds values that are only stored in binary form.
    public static final class UntypedNode
            extends ShreddedVariantNode
    {
        private static final int INSTANCE_SIZE = instanceSize(UntypedNode.class);

        public UntypedNode(Block untypedValues)
        {
            super(requireNonNull(untypedValues, "untypedValues is null").getPositionCount(), untypedValues);
        }

        @Override
        public boolean hasTypedValue(int position)
        {
            return false;
        }

        @Override
        UntypedNode getRegion(int offset, int length)
        {
            return new UntypedNode(getUntypedValues().getRegion(offset, length));
        }

        @Override
        UntypedNode copyRegion(int offset, int length)
        {
            Block newUntypedValues = getUntypedValues().copyRegion(offset, length);
            if (newUntypedValues == getUntypedValues()) {
                return this;
            }
            return new UntypedNode(newUntypedValues);
        }

        @Override
        UntypedNode copyPositions(int[] positions, int offset, int length)
        {
            return new UntypedNode(getUntypedValues().copyPositions(positions, offset, length));
        }

        @Override
        UntypedNode copyWithAppendedNull()
        {
            return new UntypedNode(getUntypedValues().copyWithAppendedNull());
        }

        @Override
        UntypedNode copyObjectNodes()
        {
            return this;
        }

        @Override
        void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
        {
            super.retainedBytesForEachPart(consumer);
            consumer.accept(this, INSTANCE_SIZE);
        }

        @Override
        void validate(VariantShreddingSchema schema, @Nullable long[] parentHasValue)
        {
            checkSchema(schema, UntypedSchema.class);
            validateUntypedValues(schema, parentHasValue);
        }
    }

    /// Holds values of one primitive type in a block of that type. A null in the block means there is no typed value.
    public static final class PrimitiveNode
            extends ShreddedVariantNode
    {
        private static final int INSTANCE_SIZE = instanceSize(PrimitiveNode.class);

        private final Block typedValues;

        public PrimitiveNode(Optional<Block> untypedValues, Block typedValues)
        {
            this(untypedValues.orElse(null), typedValues);
        }

        PrimitiveNode(@Nullable Block untypedValues, Block typedValues)
        {
            super(requireNonNull(typedValues, "typedValues is null").getPositionCount(), untypedValues);
            this.typedValues = typedValues;
        }

        /// Returns the block this node was created with, which may be a dictionary or run length encoded block.
        public Block getTypedValues()
        {
            return typedValues;
        }

        @Override
        public boolean hasTypedValue(int position)
        {
            return !typedValues.isNull(position);
        }

        @Override
        PrimitiveNode getRegion(int offset, int length)
        {
            return new PrimitiveNode(getBlockRegion(getUntypedValues(), offset, length), typedValues.getRegion(offset, length));
        }

        @Override
        PrimitiveNode copyRegion(int offset, int length)
        {
            Block newUntypedValues = copyBlockRegion(getUntypedValues(), offset, length);
            Block newTypedValues = typedValues.copyRegion(offset, length);
            if (newUntypedValues == getUntypedValues() && newTypedValues == typedValues) {
                return this;
            }
            return new PrimitiveNode(newUntypedValues, newTypedValues);
        }

        @Override
        PrimitiveNode copyPositions(int[] positions, int offset, int length)
        {
            return new PrimitiveNode(copyBlockPositions(getUntypedValues(), positions, offset, length), typedValues.copyPositions(positions, offset, length));
        }

        @Override
        PrimitiveNode copyWithAppendedNull()
        {
            return new PrimitiveNode(copyBlockWithAppendedNull(getUntypedValues()), typedValues.copyWithAppendedNull());
        }

        @Override
        PrimitiveNode copyObjectNodes()
        {
            return this;
        }

        @Override
        long getRegionSizeInBytes(int offset, int length)
        {
            return super.getRegionSizeInBytes(offset, length) + typedValues.getRegionSizeInBytes(offset, length);
        }

        @Override
        long getEstimatedDataSizeForStats(int position)
        {
            return super.getEstimatedDataSizeForStats(position) + typedValues.getEstimatedDataSizeForStats(position);
        }

        @Override
        void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
        {
            super.retainedBytesForEachPart(consumer);
            consumer.accept(typedValues, typedValues.getRetainedSizeInBytes());
            consumer.accept(this, INSTANCE_SIZE);
        }

        @Override
        void validate(VariantShreddingSchema schema, @Nullable long[] parentHasValue)
        {
            Class<? extends ValueBlock> expectedBlockType = checkSchema(schema, PrimitiveSchema.class).typedValueType().getValueBlockType();
            if (!expectedBlockType.isInstance(typedValues.getUnderlyingValueBlock())) {
                throw new IllegalArgumentException("Typed values have block type %s, but expected %s".formatted(typedValues.getUnderlyingValueBlock().getClass().getSimpleName(), expectedBlockType.getSimpleName()));
            }
            validateUntypedValues(schema, parentHasValue);
            if (parentHasValue == null) {
                return;
            }
            for (int offset = 0; offset < getPositionCount(); offset += Long.SIZE) {
                int count = Math.min(Long.SIZE, getPositionCount() - offset);
                long missing = ~getBits(parentHasValue, 0, offset, count) & lowBitsMask(count);
                while (missing != 0) {
                    int position = offset + Long.numberOfTrailingZeros(missing);
                    if (!typedValues.isNull(position)) {
                        throw new IllegalArgumentException("Typed value must be null when the parent has no value: position %s".formatted(position));
                    }
                    missing &= missing - 1;
                }
            }
        }
    }

    /// Holds one node per field of an object schema, in the order of [ObjectSchema#fields()].
    public static final class ObjectNode
            extends ShreddedVariantNode
    {
        private static final int INSTANCE_SIZE = instanceSize(ObjectNode.class);

        @Nullable
        private final long[] objectIsPresent;
        private final ShreddedVariantNode[] fieldNodes;
        /// Several threads can use this without synchronization, because the fields of the object are final, and an id that more
        /// than one thread writes to its array is the same.
        ///
        /// This keeps the metadata of the last row that was read. Its bytes belong to the metadata column of the block, because a
        /// block with a copied metadata column has its own object nodes, see [#copyObjectNodes()].
        @Nullable
        private FieldIds fieldIds;

        /// @param objectIsPresent the positions with a shredded object, using the [Bitmap] encoding, or empty if every
        ///         position whose parent has a value is a shredded object. This tells an empty object from a missing one.
        public ObjectNode(int positionCount, Optional<Block> untypedValues, Optional<long[]> objectIsPresent, ShreddedVariantNode[] fieldNodes)
        {
            this(positionCount, untypedValues.orElse(null), objectIsPresent.orElse(null), fieldNodes);
        }

        ObjectNode(int positionCount, @Nullable Block untypedValues, @Nullable long[] objectIsPresent, ShreddedVariantNode[] fieldNodes)
        {
            super(positionCount, untypedValues);
            checkBitRange(objectIsPresent, 0, positionCount);
            requireNonNull(fieldNodes, "fieldNodes is null");
            for (ShreddedVariantNode fieldNode : fieldNodes) {
                requireNonNull(fieldNode, "fieldNode is null");
                checkPositionCount("Field node", fieldNode.getPositionCount(), positionCount);
            }
            this.objectIsPresent = objectIsPresent;
            this.fieldNodes = fieldNodes;
        }

        /// Returns the positions with a shredded object, using the [Bitmap] encoding, or null if every position whose
        /// parent has a value is one.
        ///
        /// The returned array is raw storage, and may be longer than needed for the position count.
        @Nullable
        public long[] getRawObjectIsPresent()
        {
            return objectIsPresent;
        }

        public int getFieldCount()
        {
            return fieldNodes.length;
        }

        public ShreddedVariantNode getFieldNode(int fieldIndex)
        {
            return fieldNodes[fieldIndex];
        }

        /// Returns the ids of the fields in the metadata. They are only remembered from the second object with the same metadata on,
        /// because every row can have its own.
        FieldIds getFieldIds(ObjectSchema schema, Metadata metadata)
        {
            FieldIds fieldIds = this.fieldIds;
            // The same node can be used for several fields, which have their own schemas
            if (fieldIds == null || fieldIds.metadata != metadata || fieldIds.schema != schema) {
                fieldIds = new FieldIds(schema, metadata, null);
                this.fieldIds = fieldIds;
            }
            else if (fieldIds.idsPlusOne == null) {
                fieldIds = new FieldIds(schema, metadata, new int[fieldNodes.length]);
                this.fieldIds = fieldIds;
            }
            return fieldIds;
        }

        @Override
        public boolean hasTypedValue(int position)
        {
            if (objectIsPresent == null) {
                return true;
            }
            checkValidPosition(position, getPositionCount());
            return isSet(objectIsPresent, position);
        }

        private ShreddedVariantNode[] mapFields(UnaryOperator<ShreddedVariantNode> operation)
        {
            ShreddedVariantNode[] newFieldNodes = new ShreddedVariantNode[fieldNodes.length];
            for (int i = 0; i < fieldNodes.length; i++) {
                newFieldNodes[i] = operation.apply(fieldNodes[i]);
            }
            return newFieldNodes;
        }

        @Override
        ObjectNode getRegion(int offset, int length)
        {
            return new ObjectNode(length, getBlockRegion(getUntypedValues(), offset, length), compactBitmap(objectIsPresent, offset, length), mapFields(field -> field.getRegion(offset, length)));
        }

        @Override
        ObjectNode copyRegion(int offset, int length)
        {
            Block newUntypedValues = copyBlockRegion(getUntypedValues(), offset, length);
            long[] newObjectIsPresent = compactBitmap(objectIsPresent, offset, length);
            ShreddedVariantNode[] newFieldNodes = mapFields(field -> field.copyRegion(offset, length));
            if (length == getPositionCount() && newUntypedValues == getUntypedValues() && newObjectIsPresent == objectIsPresent && arraySame(newFieldNodes, fieldNodes)) {
                return this;
            }
            return new ObjectNode(length, newUntypedValues, newObjectIsPresent, newFieldNodes);
        }

        @Override
        ObjectNode copyPositions(int[] positions, int offset, int length)
        {
            return new ObjectNode(
                    length,
                    copyBlockPositions(getUntypedValues(), positions, offset, length),
                    copyBitmapPositions(objectIsPresent, 0, positions, offset, length),
                    mapFields(field -> field.copyPositions(positions, offset, length)));
        }

        @Override
        ObjectNode copyWithAppendedNull()
        {
            return new ObjectNode(getPositionCount() + 1, copyBlockWithAppendedNull(getUntypedValues()), appendUnset(objectIsPresent, getPositionCount()), mapFields(ShreddedVariantNode::copyWithAppendedNull));
        }

        @Override
        ObjectNode copyObjectNodes()
        {
            return new ObjectNode(getPositionCount(), getUntypedValues(), objectIsPresent, mapFields(ShreddedVariantNode::copyObjectNodes));
        }

        @Override
        long getRegionSizeInBytes(int offset, int length)
        {
            long size = super.getRegionSizeInBytes(offset, length) + Byte.BYTES * (long) length;
            for (ShreddedVariantNode fieldNode : fieldNodes) {
                size += fieldNode.getRegionSizeInBytes(offset, length);
            }
            return size;
        }

        @Override
        long getEstimatedDataSizeForStats(int position)
        {
            long size = super.getEstimatedDataSizeForStats(position);
            for (ShreddedVariantNode fieldNode : fieldNodes) {
                size += fieldNode.getEstimatedDataSizeForStats(position);
            }
            return size;
        }

        @Override
        void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
        {
            super.retainedBytesForEachPart(consumer);
            if (objectIsPresent != null) {
                consumer.accept(objectIsPresent, sizeOf(objectIsPresent));
            }
            consumer.accept(fieldNodes, sizeOf(fieldNodes));
            for (ShreddedVariantNode fieldNode : fieldNodes) {
                fieldNode.retainedBytesForEachPart(consumer);
            }
            // The remembered ids are always included, because a size must not change after it was added to a total
            consumer.accept(this, INSTANCE_SIZE + FieldIds.INSTANCE_SIZE + sizeOfIntArray(fieldNodes.length) + METADATA_ENTRY_SIZE);
        }

        @Override
        void validate(VariantShreddingSchema schema, @Nullable long[] parentHasValue)
        {
            ObjectSchema objectSchema = checkSchema(schema, ObjectSchema.class);
            if (fieldNodes.length != objectSchema.fields().size()) {
                throw new IllegalArgumentException("Expected %s field nodes, but found %s".formatted(objectSchema.fields().size(), fieldNodes.length));
            }
            validateUntypedValues(schema, parentHasValue);

            if (objectIsPresent != null && parentHasValue != null) {
                for (int offset = 0; offset < getPositionCount(); offset += Long.SIZE) {
                    int count = Math.min(Long.SIZE, getPositionCount() - offset);
                    long invalid = getBits(objectIsPresent, 0, offset, count) & ~getBits(parentHasValue, 0, offset, count);
                    if (invalid != 0) {
                        throw new IllegalArgumentException("Object must be missing when the parent has no value: position %s".formatted(offset + Long.numberOfTrailingZeros(invalid)));
                    }
                }
            }
            long[] fieldParentHasValue = objectIsPresent == null ? parentHasValue : objectIsPresent;
            for (int i = 0; i < fieldNodes.length; i++) {
                fieldNodes[i].validate(objectSchema.fields().get(i).schema(), fieldParentHasValue);
            }
        }

        /// Finds the ids that the names of the fields of an object schema have in one metadata, and may remember them.
        static final class FieldIds
        {
            private static final int INSTANCE_SIZE = instanceSize(FieldIds.class);

            private final ObjectSchema schema;
            private final Metadata metadata;
            /// The id of each field plus one, or zero if it was not found yet. Null if the ids are not remembered.
            @Nullable
            private final int[] idsPlusOne;

            private FieldIds(ObjectSchema schema, Metadata metadata, @Nullable int[] idsPlusOne)
            {
                this.schema = requireNonNull(schema, "schema is null");
                this.metadata = requireNonNull(metadata, "metadata is null");
                this.idsPlusOne = idsPlusOne;
            }

            /// Returns the id of a field, or -1 if its name is not in the metadata.
            int get(int fieldIndex)
            {
                if (idsPlusOne == null) {
                    return metadata.id(schema.fields().get(fieldIndex).name());
                }
                int id = idsPlusOne[fieldIndex] - 1;
                if (id < 0) {
                    id = metadata.id(schema.fields().get(fieldIndex).name());
                    // A missing name is searched again each time on purpose, because valid metadata has all names
                    if (id >= 0) {
                        idsPlusOne[fieldIndex] = id + 1;
                    }
                }
                return id;
            }
        }
    }

    /// Holds the elements of all arrays contiguously. The elements of the array at a position are in the range
    /// `[offsets[position], offsets[position + 1])` of the element node.
    public static final class ArrayNode
            extends ShreddedVariantNode
    {
        private static final int INSTANCE_SIZE = instanceSize(ArrayNode.class);

        @Nullable
        private final long[] arrayIsPresent;
        private final int[] offsets;
        private final ShreddedVariantNode elementNode;

        /// @param arrayIsPresent the positions with a shredded array, using the [Bitmap] encoding, or empty if every
        ///         position whose parent has a value is a shredded array. This tells an empty array from a missing one.
        public ArrayNode(int positionCount, Optional<Block> untypedValues, Optional<long[]> arrayIsPresent, int[] offsets, ShreddedVariantNode elementNode)
        {
            this(positionCount, untypedValues.orElse(null), arrayIsPresent.orElse(null), offsets, elementNode);
        }

        ArrayNode(int positionCount, @Nullable Block untypedValues, @Nullable long[] arrayIsPresent, int[] offsets, ShreddedVariantNode elementNode)
        {
            super(positionCount, untypedValues);
            checkBitRange(arrayIsPresent, 0, positionCount);
            requireNonNull(offsets, "offsets is null");
            requireNonNull(elementNode, "elementNode is null");
            if (offsets.length < positionCount + 1) {
                throw new IllegalArgumentException("offsets length is less than positionCount + 1");
            }
            if (offsets[0] != 0) {
                throw new IllegalArgumentException("offsets must start at zero");
            }
            checkPositionCount("Element node", elementNode.getPositionCount(), offsets[positionCount]);
            this.arrayIsPresent = arrayIsPresent;
            this.offsets = offsets;
            this.elementNode = elementNode;
        }

        /// Returns the positions with a shredded array, using the [Bitmap] encoding, or null if every position whose
        /// parent has a value is one.
        ///
        /// The returned array is raw storage, and may be longer than needed for the position count.
        @Nullable
        public long[] getRawArrayIsPresent()
        {
            return arrayIsPresent;
        }

        /// Returns the offsets of the arrays in the element node, starting at zero.
        ///
        /// The returned array is raw storage, and may be longer than the position count plus one.
        public int[] getRawOffsets()
        {
            return offsets;
        }

        public ShreddedVariantNode getElementNode()
        {
            return elementNode;
        }

        @Override
        public boolean hasTypedValue(int position)
        {
            if (arrayIsPresent == null) {
                return true;
            }
            checkValidPosition(position, getPositionCount());
            return isSet(arrayIsPresent, position);
        }

        @Override
        ArrayNode getRegion(int offset, int length)
        {
            return new ArrayNode(
                    length,
                    getBlockRegion(getUntypedValues(), offset, length),
                    compactBitmap(arrayIsPresent, offset, length),
                    compactOffsets(offsets, offset, length),
                    elementNode.getRegion(offsets[offset], offsets[offset + length] - offsets[offset]));
        }

        @Override
        ArrayNode copyRegion(int offset, int length)
        {
            Block newUntypedValues = copyBlockRegion(getUntypedValues(), offset, length);
            long[] newArrayIsPresent = compactBitmap(arrayIsPresent, offset, length);
            int[] newOffsets = compactOffsets(offsets, offset, length);
            ShreddedVariantNode newElementNode = elementNode.copyRegion(offsets[offset], offsets[offset + length] - offsets[offset]);
            if (newUntypedValues == getUntypedValues() && newArrayIsPresent == arrayIsPresent && newOffsets == offsets && newElementNode == elementNode) {
                return this;
            }
            return new ArrayNode(length, newUntypedValues, newArrayIsPresent, newOffsets, newElementNode);
        }

        @Override
        ArrayNode copyPositions(int[] positions, int offset, int length)
        {
            int[] newOffsets = new int[length + 1];
            IntArrayList elementPositions = new IntArrayList();
            for (int i = 0; i < length; i++) {
                int position = positions[offset + i];
                for (int elementPosition = offsets[position]; elementPosition < offsets[position + 1]; elementPosition++) {
                    elementPositions.add(elementPosition);
                }
                newOffsets[i + 1] = elementPositions.size();
            }
            return new ArrayNode(
                    length,
                    copyBlockPositions(getUntypedValues(), positions, offset, length),
                    copyBitmapPositions(arrayIsPresent, 0, positions, offset, length),
                    newOffsets,
                    elementNode.copyPositions(elementPositions.elements(), 0, elementPositions.size()));
        }

        @Override
        ArrayNode copyWithAppendedNull()
        {
            return new ArrayNode(
                    getPositionCount() + 1,
                    copyBlockWithAppendedNull(getUntypedValues()),
                    appendUnset(arrayIsPresent, getPositionCount()),
                    copyOffsetsAndAppendNull(offsets, 0, getPositionCount()),
                    elementNode.copyObjectNodes());
        }

        @Override
        ArrayNode copyObjectNodes()
        {
            ShreddedVariantNode newElementNode = elementNode.copyObjectNodes();
            if (newElementNode == elementNode) {
                return this;
            }
            return new ArrayNode(getPositionCount(), getUntypedValues(), arrayIsPresent, offsets, newElementNode);
        }

        @Override
        long getRegionSizeInBytes(int offset, int length)
        {
            return super.getRegionSizeInBytes(offset, length) +
                    (Integer.BYTES + Byte.BYTES) * (long) length +
                    elementNode.getRegionSizeInBytes(offsets[offset], offsets[offset + length] - offsets[offset]);
        }

        @Override
        long getEstimatedDataSizeForStats(int position)
        {
            long size = super.getEstimatedDataSizeForStats(position);
            for (int elementPosition = offsets[position]; elementPosition < offsets[position + 1]; elementPosition++) {
                size += elementNode.getEstimatedDataSizeForStats(elementPosition);
            }
            return size;
        }

        @Override
        void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
        {
            super.retainedBytesForEachPart(consumer);
            if (arrayIsPresent != null) {
                consumer.accept(arrayIsPresent, sizeOf(arrayIsPresent));
            }
            consumer.accept(offsets, sizeOf(offsets));
            elementNode.retainedBytesForEachPart(consumer);
            consumer.accept(this, INSTANCE_SIZE);
        }

        @Override
        void validate(VariantShreddingSchema schema, @Nullable long[] parentHasValue)
        {
            ArraySchema arraySchema = checkSchema(schema, ArraySchema.class);
            validateUntypedValues(schema, parentHasValue);
            for (int position = 0; position < getPositionCount(); position++) {
                // Corrupt offsets can be so far apart that their difference overflows
                if (offsets[position + 1] < offsets[position]) {
                    throw new IllegalArgumentException("Offsets are not ascending: position %s".formatted(position));
                }
                boolean parentPresent = isSet(parentHasValue, position);
                if (!parentPresent && arrayIsPresent != null && isSet(arrayIsPresent, position)) {
                    throw new IllegalArgumentException("Array must be missing when the parent has no value: position %s".formatted(position));
                }
                if (offsets[position + 1] != offsets[position] && !(parentPresent && isSet(arrayIsPresent, position))) {
                    throw new IllegalArgumentException("A missing array must have no elements: position %s".formatted(position));
                }
            }
            elementNode.validate(arraySchema.elementSchema(), null);
        }
    }
}
