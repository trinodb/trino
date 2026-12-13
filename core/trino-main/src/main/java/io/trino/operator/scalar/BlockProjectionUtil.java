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
package io.trino.operator.scalar;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.ColumnarArray;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.function.SelectedPositions;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import io.trino.type.BlockTypeOperators.BlockPositionHashCode;
import io.trino.type.BlockTypeOperators.BlockPositionIsIdentical;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.Optional;

import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.hasUnsetBit;
import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.addExact;
import static java.lang.Math.toIntExact;

final class BlockProjectionUtil
{
    static final int MAX_INITIAL_RESULT_SIZE = 1 << 20;

    private BlockProjectionUtil() {}

    static boolean isNullRun(@Nullable Block block)
    {
        return block instanceof RunLengthEncodedBlock run && run.isNull(0);
    }

    static boolean isNonNullRun(@Nullable Block block)
    {
        return block instanceof RunLengthEncodedBlock run && !run.isNull(0);
    }

    @Nullable
    static Slice constantSlice(@Nullable Block block)
    {
        return block instanceof RunLengthEncodedBlock run && !run.isNull(0) ? VARCHAR.getSlice(run, 0) : null;
    }

    static Optional<long[]> compactValidBitmap(@Nullable long[] valueIsValid, int positionCount)
    {
        if (valueIsValid == null || !hasUnsetBit(valueIsValid, 0, positionCount)) {
            return Optional.empty();
        }
        return Optional.of(valueIsValid);
    }

    static Block buildArrayFromElementIds(Block elements, int[] ids, int[] offsets, @Nullable long[] valueIsValid, int positionCount)
    {
        return ArrayBlock.fromElementBlock(
                positionCount,
                compactValidBitmap(valueIsValid, positionCount),
                offsets,
                DictionaryBlock.create(ids.length, elements, ids));
    }

    @FunctionalInterface
    interface ArrayElementOrder
    {
        void fillIds(int[] ids, int outputOffset, int sourceOffset, int length);
    }

    static Block permuteArrayElements(SelectedPositions selectedPositions, Block arrayColumn, ArrayElementOrder elementOrder)
    {
        if (!selectedPositions.isList() && arrayColumn instanceof ArrayBlock arrayBlock) {
            if (selectedPositions.offset() != 0 || selectedPositions.size() != arrayBlock.getPositionCount()) {
                arrayBlock = (ArrayBlock) arrayBlock.getRegion(selectedPositions.offset(), selectedPositions.size());
            }
            ColumnarArray arrays = ColumnarArray.toColumnarArray(arrayBlock);
            int[] ids = new int[arrays.getElementsBlock().getPositionCount()];
            int nextId = 0;
            for (int position = 0; position < arrays.getPositionCount(); position++) {
                int offset = arrays.getOffset(position);
                int length = arrays.getLength(position);
                elementOrder.fillIds(ids, nextId, offset, length);
                nextId += length;
            }
            return arrayBlock.createProjection(DictionaryBlock.create(ids.length, arrays.getElementsBlock(), ids));
        }

        // Read the arrays under a dictionary or a run, so only the selected arrays are resolved
        ColumnarArray arrays = ColumnarArray.toColumnarArray(arrayColumn.getUnderlyingValueBlock());
        int positionCount = selectedPositions.size();
        int[] offsets = new int[positionCount + 1];
        long[] valueIsValid = arrays.mayHaveNull() ? allocateWords(positionCount, false) : null;
        for (int index = 0; index < positionCount; index++) {
            int arrayPosition = arrayColumn.getUnderlyingValuePosition(selectedPositions.position(index));
            offsets[index + 1] = addExact(offsets[index], arrays.getLength(arrayPosition));
            if (valueIsValid != null && !arrays.isNull(arrayPosition)) {
                set(valueIsValid, 0, index);
            }
        }

        int[] ids = new int[offsets[positionCount]];
        for (int index = 0; index < positionCount; index++) {
            int arrayPosition = arrayColumn.getUnderlyingValuePosition(selectedPositions.position(index));
            elementOrder.fillIds(ids, offsets[index], arrays.getOffset(arrayPosition), arrays.getLength(arrayPosition));
        }

        return buildArrayFromElementIds(arrays.getElementsBlock(), ids, offsets, valueIsValid, positionCount);
    }

    static int findDuplicateKey(
            Block keysBlock,
            int start,
            int length,
            BlockPositionIsIdentical keysIdentical,
            BlockPositionHashCode keyHashCode)
    {
        if (length < 2) {
            return -1;
        }
        if (length == 2) {
            return keysIdentical.isIdentical(keysBlock, start, keysBlock, start + 1) ? start + 1 : -1;
        }
        BlockSet seenKeys = new BlockSet(keysIdentical, keyHashCode, length);
        for (int position = start; position < start + length; position++) {
            if (!seenKeys.add(keysBlock, position)) {
                return position;
            }
        }
        return -1;
    }

    static int findDuplicateKey(
            Block keysBlock,
            int[] positions,
            int start,
            int length,
            BlockPositionIsIdentical keysIdentical,
            BlockPositionHashCode keyHashCode)
    {
        if (length < 2) {
            return -1;
        }
        if (length == 2) {
            return keysIdentical.isIdentical(keysBlock, positions[start], keysBlock, positions[start + 1]) ? positions[start + 1] : -1;
        }
        BlockSet seenKeys = new BlockSet(keysIdentical, keyHashCode, length);
        for (int index = start; index < start + length; index++) {
            int keyPosition = positions[index];
            if (!seenKeys.add(keysBlock, keyPosition)) {
                return keyPosition;
            }
        }
        return -1;
    }

    @FunctionalInterface
    interface ArrayElementMatcher
    {
        boolean matches(int elementPosition, int valuePosition);
    }

    static boolean hasFastElementEquality(Type elementType)
    {
        // Only BIGINT uses plain long equality; floating-point types have -0.0/NaN semantics and narrower integers use other ValueBlock types
        return elementType.equals(BIGINT) || elementType instanceof VarcharType || elementType instanceof VarbinaryType;
    }

    static ArrayElementMatcher createElementMatcher(Type elementType, Block elements, Block values)
    {
        if (elementType.equals(BIGINT)) {
            LongArrayBlock elementValues = (LongArrayBlock) elements.getUnderlyingValueBlock();
            LongArrayBlock targetValues = (LongArrayBlock) values.getUnderlyingValueBlock();
            if (elements == elementValues) {
                return (elementPosition, valuePosition) -> elementValues.getLong(elementPosition) == targetValues.getLong(valuePosition);
            }
            return (elementPosition, valuePosition) -> elementValues.getLong(elements.getUnderlyingValuePosition(elementPosition)) == targetValues.getLong(valuePosition);
        }
        if (elementType instanceof VarcharType || elementType instanceof VarbinaryType) {
            VariableWidthInput elementInput = VariableWidthInput.from(elements);
            VariableWidthInput targetInput = VariableWidthInput.from(values);
            byte[] elementBytes = elementInput.bytes();
            byte[] targetBytes = targetInput.bytes();
            return (elementPosition, valuePosition) -> {
                int resolvedElementPosition = elementInput.valuePosition(elements, elementPosition);
                int elementStart = elementInput.start(resolvedElementPosition);
                int elementLength = elementInput.length(resolvedElementPosition);
                int resolvedTargetPosition = targetInput.arrayBase() + valuePosition;
                int targetStart = targetInput.start(resolvedTargetPosition);
                int targetLength = targetInput.length(resolvedTargetPosition);
                return elementLength == targetLength
                        && Arrays.equals(elementBytes, elementStart, elementStart + elementLength, targetBytes, targetStart, targetStart + targetLength);
            };
        }
        throw new IllegalArgumentException("Unsupported fast element equality type: " + elementType);
    }

    static Block buildSlicePartsBlock(byte[] sourceBytes, int[] partStarts, int[] resultOffsets, @Nullable long[] resultIsValid, int positionCount)
    {
        byte[] result = new byte[resultOffsets[positionCount]];
        for (int index = 0; index < positionCount; index++) {
            int length = resultOffsets[index + 1] - resultOffsets[index];
            if (length > 0) {
                System.arraycopy(sourceBytes, partStarts[index], result, resultOffsets[index], length);
            }
        }
        return new VariableWidthBlock(positionCount, Slices.wrappedBuffer(result), resultOffsets, compactValidBitmap(resultIsValid, positionCount));
    }

    static byte[] ensureCapacity(byte[] buffer, long capacity)
    {
        if (capacity <= buffer.length) {
            return buffer;
        }
        long grownCapacity = Math.min((long) buffer.length + (buffer.length >> 1), Integer.MAX_VALUE - 8L);
        return Arrays.copyOf(buffer, toIntExact(Math.max(capacity, grownCapacity)));
    }

    static Block buildVariableWidthBlock(byte[] buffer, int size, int[] resultOffsets, @Nullable long[] resultIsValid, int positionCount)
    {
        if (buffer.length > 2L * size) {
            // The block retains the whole buffer, so drop the unused part when it is larger than the result
            buffer = Arrays.copyOf(buffer, size);
        }
        return new VariableWidthBlock(positionCount, Slices.wrappedBuffer(buffer, 0, size), resultOffsets, compactValidBitmap(resultIsValid, positionCount));
    }

    record VariableWidthInput(int[] offsets, int arrayBase, @Nullable long[] valueIsValid, byte[] bytes, int bytesOffset)
    {
        static VariableWidthInput from(Block column)
        {
            VariableWidthBlock values = (VariableWidthBlock) column.getUnderlyingValueBlock();
            Slice slice = values.getRawSlice();
            return new VariableWidthInput(
                    values.getRawOffsets(),
                    values.getRawArrayBase(),
                    values.getRawValueIsValid(),
                    slice.byteArray(),
                    slice.byteArrayOffset());
        }

        int valuePosition(Block column, int position)
        {
            return arrayBase + column.getUnderlyingValuePosition(position);
        }

        boolean isNull(int valuePosition)
        {
            return valueIsValid != null && !isSet(valueIsValid, 0, valuePosition);
        }

        int start(int valuePosition)
        {
            return bytesOffset + offsets[valuePosition];
        }

        int length(int valuePosition)
        {
            return offsets[valuePosition + 1] - offsets[valuePosition];
        }
    }

    static final class VariableWidthBuffer
    {
        private final int positionCount;
        private final int[] offsets;
        private byte[] bytes;
        private int size;
        private int nextEntry;

        VariableWidthBuffer(int positionCount, long initialCapacity)
        {
            this.positionCount = positionCount;
            this.offsets = new int[positionCount + 1];
            this.bytes = new byte[toIntExact(Math.min(Math.max(initialCapacity, 0L), MAX_INITIAL_RESULT_SIZE))];
        }

        byte[] ensureWritable(long additionalBytes)
        {
            bytes = ensureCapacity(bytes, size + additionalBytes);
            return bytes;
        }

        int size()
        {
            return size;
        }

        void advance(int length)
        {
            size += length;
        }

        void appendBytes(byte[] source, int offset, int length)
        {
            if (length > 0) {
                ensureWritable(length);
                System.arraycopy(source, offset, bytes, size, length);
                size += length;
            }
        }

        void appendSlice(Slice slice)
        {
            int length = slice.length();
            if (length > 0) {
                ensureWritable(length);
                slice.getBytes(0, bytes, size, length);
                size += length;
            }
        }

        void finishEntry()
        {
            offsets[++nextEntry] = size;
        }

        Block build(@Nullable long[] resultIsValid)
        {
            return buildVariableWidthBlock(bytes, size, offsets, resultIsValid, positionCount);
        }
    }
}
