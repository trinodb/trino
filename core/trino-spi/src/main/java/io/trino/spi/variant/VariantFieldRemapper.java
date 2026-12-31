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
import io.trino.spi.variant.Header.BasicType;

import java.util.Arrays;
import java.util.function.IntUnaryOperator;

import static io.trino.spi.variant.Variant.MAX_NESTING_DEPTH;
import static io.trino.spi.variant.VariantDecoder.decode;
import static io.trino.spi.variant.VariantUtils.getOffsetSize;
import static io.trino.spi.variant.VariantUtils.verify;
import static java.lang.Math.max;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;

/// Remaps field IDs in a Variant for a new metadata dictionary.
/// Remapping is necessary when merging Variants with different metadata dictionaries into
/// a single Variant (e.g., array or object) which requires a unified metadata dictionary.
/// Remapping is a complex operation because field IDs are encoded depending on the maximum field ID
/// and object sizes are encoded depending on the total size of the object. Thus, when
/// multiple Variants are merged, the field IDs and object sizes may change, and the entire Variant
/// must be rewritten with the new encodings.
///
/// Remapping is done in two phases:
/// 1. Initial creation of the remapper with provisional field IDs assigned to the fields
///    using the `Metadata.Builder` to track which fields are used.
/// 2. Finalization of the remapper where provisional field IDs are updated to final field IDs
///    after the globally sorted metadata dictionary is created. After finalization, the
///    final size of the remapped Variant can be fetched with the `size()` method.
/// 3. Writing the remapped Variant to an output slice with the `write()` method.
public final class VariantFieldRemapper
{
    // A non-empty array or object header takes at least this many bytes before its first value
    private static final int MIN_CONTAINER_HEADER_SIZE = 4;

    private enum RemapMode
    {
        NONE,
        IDENTITY,
        SAME_SIZE,
        RESIZE,
    }

    private final int[] fieldIdMapping;
    private final int originalFieldIdEncodedWidth;

    private final Slice variant;

    private RemapMode remapMode;
    private int size = -1;

    private Int2IntOpenHashMap containerSizeCache;

    public static VariantFieldRemapper create(Variant variant, Metadata.Builder metadataBuilder)
    {
        return create(variant, metadataBuilder, 0);
    }

    /// Creates a remapper for a value that will be enclosed in `depth` arrays and objects.
    ///
    /// @throws io.trino.spi.TrinoException if the value, counted from that depth, is nested in more than
    ///         [Variant#MAX_NESTING_DEPTH] arrays and objects
    public static VariantFieldRemapper create(Variant variant, Metadata.Builder metadataBuilder, int depth)
    {
        requireNonNull(variant, "variant is null");
        requireNonNull(metadataBuilder, "metadataBuilder is null");
        checkNestingDepth(variant.data(), 0, depth);

        // Fast path: no fields, so there is nothing to merge/remap.
        if (variant.metadata().dictionarySize() == 0) {
            return new VariantFieldRemapper(variant.data());
        }
        return new Builder(variant, metadataBuilder).build();
    }

    /// Rejects a value nested in more than [Variant#MAX_NESTING_DEPTH] arrays and objects, where `depth`
    /// is the number of containers enclosing the value at `offset`. Only container headers are read.
    static void checkNestingDepth(Slice data, int offset, int depth)
    {
        VariantUtils.checkNestingDepth(depth);
        // Each level of nesting starts at least MIN_CONTAINER_HEADER_SIZE bytes after the container
        // enclosing it, so the bytes after this value bound how deeply it can nest
        if (depth + (data.length() - 1 - offset) / MIN_CONTAINER_HEADER_SIZE <= MAX_NESTING_DEPTH) {
            return;
        }
        // Every value starts with its own header byte, so a walk that visits more values than there are
        // bytes in the value has reached shared children
        if (checkNestingDepth(data, offset, depth, data.length() - offset) < 0) {
            new NestingHeights(data, offset).height(offset, depth);
        }
    }

    /// Walks the value at `offset` like [#checkNestingDepth(Slice,int,int)], visiting at most `budget` values.
    ///
    /// @return the budget left after the walk, or a negative number if the walk stopped because the budget ran out
    private static int checkNestingDepth(Slice data, int offset, int depth, int budget)
    {
        VariantUtils.checkNestingDepth(depth);
        budget--;
        BasicType basicType = Header.getBasicType(data.getByte(offset));
        if (budget < 0 || !basicType.isContainer()) {
            return budget;
        }
        if (basicType == BasicType.ARRAY) {
            VariantDecoder.ArrayLayout array = VariantDecoder.decodeArray(data, offset);
            for (int index = 0; index < array.count() && budget >= 0; index++) {
                budget = checkNestingDepth(data, array.elementStart(index), depth + 1, budget);
            }
        }
        else {
            VariantDecoder.ObjectHeader object = VariantDecoder.decodeObjectHeader(data, offset);
            for (int index = 0; index < object.count() && budget >= 0; index++) {
                budget = checkNestingDepth(data, object.valueOffset(index), depth + 1, budget);
            }
        }
        return budget;
    }

    private VariantFieldRemapper(Slice variant)
    {
        this.variant = requireNonNull(variant, "variant is null");

        this.fieldIdMapping = new int[0];
        this.originalFieldIdEncodedWidth = -1;
        this.remapMode = RemapMode.NONE;
        this.size = variant.length();
    }

    private VariantFieldRemapper(Slice variant, int[] fieldIdMapping, int originalFieldIdEncodedWidth)
    {
        this.fieldIdMapping = requireNonNull(fieldIdMapping, "fieldIdMapping is null");
        this.originalFieldIdEncodedWidth = originalFieldIdEncodedWidth;
        this.variant = requireNonNull(variant, "variant is null");
    }

    /// Finalizes the field remapping value by updating the provisional field IDs to final field IDs.
    /// The system creates a globally sorted metadata dictionary after all values have been planned,
    /// which may change the field IDs assigned during initial setup.
    /// This method must be called before `size()` or `remapVariant()`.
    // Note: This method can rely on the field IDs being assigned in ascending order for determining the write order of object fields.
    public void finalize(IntUnaryOperator remapFieldIds)
    {
        if (remapMode == RemapMode.NONE) {
            return;
        }
        if (remapMode != null) {
            throw new IllegalStateException("finalize() already called");
        }

        boolean identity = true;
        int maxFieldId = -1;
        for (int variantFieldId = 0; variantFieldId < fieldIdMapping.length; variantFieldId++) {
            int provisionalFieldId = fieldIdMapping[variantFieldId];
            if (provisionalFieldId >= 0) {
                int finalFieldId = remapFieldIds.applyAsInt(provisionalFieldId);
                fieldIdMapping[variantFieldId] = finalFieldId;
                identity &= (finalFieldId == variantFieldId);
                maxFieldId = max(maxFieldId, finalFieldId);
            }
        }
        if (identity) {
            remapMode = RemapMode.IDENTITY;
        }
        else if (originalFieldIdEncodedWidth == 1 && getOffsetSize(maxFieldId) == 1) {
            // fast path where original and final field id encoded widths are both 1 byte
            // this cannot be used if size is > 1, because an object inside the
            // variant could have originally been encoded with a larger field offset size, and
            // with the compacted metadata dictionary, the max field id could be smaller, allowing
            // the field offset size to be reduced.
            remapMode = RemapMode.SAME_SIZE;
        }
        else {
            remapMode = RemapMode.RESIZE;
        }

        // compute size of remapped variant data
        if (remapMode == RemapMode.IDENTITY) {
            size = variant.length();
        }
        else {
            containerSizeCache = new Int2IntOpenHashMap(16);
            size = calculateFullyRemappedSize(variant, 0, variant.length(), containerSizeCache);
        }
    }

    /// Returns the size, in bytes, required to write the variant.
    /// This cannot be called before `finalize()`.
    public int size()
    {
        if (remapMode == null) {
            throw new IllegalStateException("size() called before finalize()");
        }
        return size;
    }

    /// Writes the value to the given output slice at the specified offset.
    /// This must be called after `finalize()`.
    /// This method can be called multiple times to write the same value to different output slices.
    ///
    /// @return the number of bytes written, which is equal to `size()`
    public int write(Slice output, int outputOffset)
    {
        if (remapMode == null) {
            throw new IllegalStateException("remapVariant() called before finalize()");
        }
        checkFromIndexSize(outputOffset, size, output.length());

        if (remapMode == RemapMode.IDENTITY || remapMode == RemapMode.NONE) {
            output.setBytes(outputOffset, variant);
            return size;
        }

        int written = write(variant, 0, output, outputOffset, variant.length());
        verify(written == size, "unexpected size mismatch in remapVariant");
        return written;
    }

    private int calculateFullyRemappedSize(Slice data, int offset, int length, Int2IntOpenHashMap containerSizeCache)
    {
        return switch (decode(data, offset)) {
            case VariantDecoder.ArrayLayout array -> {
                int totalChildrenLength = 0;
                for (int index = 0; index < array.count(); index++) {
                    int start = array.elementStart(index);
                    int end = array.elementEnd(index);
                    totalChildrenLength += calculateFullyRemappedSize(data, start, end - start, containerSizeCache);
                }
                int arrayTotalSize = VariantEncoder.encodedArraySize(array.count(), totalChildrenLength);
                containerSizeCache.putIfAbsent(offset, arrayTotalSize);
                yield arrayTotalSize;
            }
            case VariantDecoder.ObjectLayout object -> {
                int maxFieldId = -1;
                int totalChildrenLength = 0;

                for (int index = 0; index < object.count(); index++) {
                    int remappedFieldId = fieldIdMapping[object.fieldId(index)];
                    maxFieldId = max(maxFieldId, remappedFieldId);

                    int start = object.valueStart(index);
                    int end = object.valueEnd(index);
                    totalChildrenLength += calculateFullyRemappedSize(data, start, end - start, containerSizeCache);
                }

                int objectTotalSize = VariantEncoder.encodedObjectSize(maxFieldId, object.count(), totalChildrenLength);
                containerSizeCache.putIfAbsent(offset, objectTotalSize);
                yield objectTotalSize;
            }
            case VariantDecoder.PrimitiveLayout _ -> length;
        };
    }

    private int write(Slice input, int inputOffset, Slice output, int outputOffset, int length)
    {
        return switch (decode(input, inputOffset)) {
            case VariantDecoder.ArrayLayout array -> {
                // write array header
                int written = switch (remapMode) {
                    case SAME_SIZE -> {
                        // Header is unchanged byte-for-byte when SAME_SIZE.
                        int headerSize = array.headerSize();
                        output.setBytes(outputOffset, input, inputOffset, headerSize);
                        yield headerSize;
                    }
                    case RESIZE -> VariantEncoder.encodeArrayHeading(
                            array.count(),
                            i -> {
                                int start = array.elementStart(i);

                                int cachedContainerSize = containerSizeCache.get(start);
                                if (cachedContainerSize != Int2IntOpenHashMap.DEFAULT_RETURN_VALUE) {
                                    return cachedContainerSize;
                                }
                                return array.elementEnd(i) - start;
                            },
                            output,
                            outputOffset);
                    case IDENTITY, NONE -> throw new VerifyException("unexpected remap mode " + remapMode);
                };

                // write remapped elements
                for (int index = 0; index < array.count(); index++) {
                    int start = array.elementStart(index);
                    int end = array.elementEnd(index);
                    written += write(input, start, output, outputOffset + written, end - start);
                }

                int expectedSize = (remapMode == RemapMode.SAME_SIZE) ? length : containerSizeCache.get(inputOffset);
                verify(written == expectedSize, "unexpected size mismatch in complete remap");
                yield written;
            }
            case VariantDecoder.ObjectLayout object -> {
                // write the object header with remapped field IDs
                int written = VariantEncoder.encodeObjectHeading(
                        object.count(),
                        i -> fieldIdMapping[object.fieldId(i)],
                        i -> {
                            int start = object.valueStart(i);
                            if (remapMode == RemapMode.RESIZE) {
                                int cachedSize = containerSizeCache.get(start);
                                if (cachedSize != Int2IntOpenHashMap.DEFAULT_RETURN_VALUE) {
                                    return cachedSize;
                                }
                            }
                            return object.valueEnd(i) - start;
                        },
                        output,
                        outputOffset);

                // write remapped elements
                for (int index = 0; index < object.count(); index++) {
                    int start = object.valueStart(index);
                    int end = object.valueEnd(index);
                    written += write(input, start, output, outputOffset + written, end - start);
                }

                int expectedSize = (remapMode == RemapMode.SAME_SIZE) ? length : containerSizeCache.get(inputOffset);
                verify(written == expectedSize, "unexpected size mismatch in complete remap");
                yield written;
            }
            case VariantDecoder.PrimitiveLayout _ -> {
                output.setBytes(outputOffset, input, inputOffset, length);
                yield length;
            }
        };
    }

    /// Computes the number of containers nested below each value along its deepest path. Containers can
    /// share their values, so heights are cached by offset and shared children are checked once.
    private static final class NestingHeights
    {
        private final Slice data;
        private final Int2IntOpenHashMap heights = new Int2IntOpenHashMap(16);
        // A container holding n values has a header of at least n + 3 bytes (header, count, and n + 1 offsets),
        // and the headers of distinct containers do not overlap, so the containers hold fewer values than
        // the value has bytes
        private int remainingElements;

        private NestingHeights(Slice data, int offset)
        {
            this.data = requireNonNull(data, "data is null");
            this.remainingElements = data.length() - offset;
        }

        /// Returns the height of the value at `offset`, rejecting the value when `depth` plus its height
        /// exceeds the limit.
        public int height(int offset, int depth)
        {
            VariantUtils.checkNestingDepth(depth);
            BasicType basicType = Header.getBasicType(data.getByte(offset));
            if (!basicType.isContainer()) {
                return 0;
            }
            int height = heights.get(offset);
            if (height == Int2IntOpenHashMap.DEFAULT_RETURN_VALUE) {
                height = 0;
                if (basicType == BasicType.ARRAY) {
                    VariantDecoder.ArrayLayout array = VariantDecoder.decodeArray(data, offset);
                    countElements(array.count());
                    for (int index = 0; index < array.count(); index++) {
                        height = max(height, 1 + height(array.elementStart(index), depth + 1));
                    }
                }
                else {
                    VariantDecoder.ObjectHeader object = VariantDecoder.decodeObjectHeader(data, offset);
                    countElements(object.count());
                    for (int index = 0; index < object.count(); index++) {
                        height = max(height, 1 + height(object.valueOffset(index), depth + 1));
                    }
                }
                heights.putIfAbsent(offset, height);
            }
            VariantUtils.checkNestingDepth(depth + height);
            return height;
        }

        private void countElements(int count)
        {
            remainingElements -= count;
            VariantUtils.checkArgument(remainingElements >= 0, "Corrupt variant: containers overlap");
        }
    }

    private static final class Builder
    {
        private final Variant variant;
        private final Metadata.Builder metadataBuilder;
        private int[] variantFieldIdToProvisionalFieldId;
        private int maxEnabledFieldId = -1;
        private int enabledFieldCount;

        private Builder(Variant variant, Metadata.Builder metadataBuilder)
        {
            this.variant = requireNonNull(variant, "variant is null");
            this.metadataBuilder = requireNonNull(metadataBuilder, "metadataBuilder is null");

            if (variant.metadata().dictionarySize() == 0) {
                variantFieldIdToProvisionalFieldId = new int[0];
                return;
            }

            mapVariantFields(variant.data(), 0);
        }

        private boolean isFullyMapped()
        {
            return enabledFieldCount == variant.metadata().dictionarySize();
        }

        public void enableField(int variantFieldId)
        {
            if (variantFieldIdToProvisionalFieldId == null) {
                variantFieldIdToProvisionalFieldId = new int[variant.metadata().dictionarySize()];
                Arrays.fill(variantFieldIdToProvisionalFieldId, -1);
            }
            if (variantFieldIdToProvisionalFieldId[variantFieldId] == -1) {
                variantFieldIdToProvisionalFieldId[variantFieldId] = metadataBuilder.addFieldName(variant.metadata().get(variantFieldId));
                if (variantFieldId > maxEnabledFieldId) {
                    maxEnabledFieldId = variantFieldId;
                }
                enabledFieldCount++;
            }
        }

        private void mapVariantFields(Slice data, int offset)
        {
            switch (decode(data, offset)) {
                case VariantDecoder.ArrayLayout array -> {
                    for (int index = 0; index < array.count(); index++) {
                        mapVariantFields(data, array.elementStart(index));
                        if (isFullyMapped()) {
                            return;
                        }
                    }
                }
                case VariantDecoder.ObjectLayout object -> {
                    for (int index = 0; index < object.count(); index++) {
                        enableField(object.fieldId(index));
                        if (isFullyMapped()) {
                            return;
                        }
                        mapVariantFields(data, object.valueStart(index));
                        if (isFullyMapped()) {
                            return;
                        }
                    }
                }
                case VariantDecoder.PrimitiveLayout _ -> {
                    // No fields to map
                }
            }
        }

        public VariantFieldRemapper build()
        {
            if (variantFieldIdToProvisionalFieldId == null) {
                return new VariantFieldRemapper(variant.data());
            }
            return new VariantFieldRemapper(variant.data(), variantFieldIdToProvisionalFieldId, getOffsetSize(maxEnabledFieldId));
        }
    }
}
