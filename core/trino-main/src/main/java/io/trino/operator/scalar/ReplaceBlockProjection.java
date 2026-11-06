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
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.function.SelectedPositions;
import jakarta.annotation.Nullable;

import static io.trino.operator.scalar.BlockProjectionUtil.MAX_INITIAL_RESULT_SIZE;
import static io.trino.operator.scalar.BlockProjectionUtil.buildVariableWidthBlock;
import static io.trino.operator.scalar.BlockProjectionUtil.constantSlice;
import static io.trino.operator.scalar.BlockProjectionUtil.ensureCapacity;
import static io.trino.operator.scalar.BlockProjectionUtil.indexOfByte;
import static io.trino.operator.scalar.BlockProjectionUtil.indexOfBytes;
import static io.trino.operator.scalar.BlockProjectionUtil.isNullRun;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.clear;
import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.toIntExact;

final class ReplaceBlockProjection
{
    private ReplaceBlockProjection() {}

    /// Replaces the search string in each selected value. The replacements block is null when the search string is
    /// removed, which differs from a block of null replacements, as a null replacement makes the result null.
    public static Block project(SelectedPositions selectedPositions, Block column, Block searches, Block replacements)
    {
        int positionCount = selectedPositions.size();
        if (isNullRun(column) || isNullRun(searches) || isNullRun(replacements)) {
            return RunLengthEncodedBlock.create(VARCHAR, null, positionCount);
        }

        // Read the values under a dictionary or a run, so only the selected values are resolved
        VariableWidthBlock values = (VariableWidthBlock) column.getUnderlyingValueBlock();
        int[] offsets = values.getRawOffsets();
        int arrayBase = values.getRawArrayBase();
        long[] valueIsValid = values.getRawValueIsValid();
        Slice slice = values.getRawSlice();
        byte[] bytes = slice.byteArray();
        int bytesOffset = slice.byteArrayOffset();

        // Read a constant search and replacement once, so only the values are read at each position
        Slice constantSearch = constantSlice(searches);
        Slice constantReplacement = replacements == null ? Slices.EMPTY_SLICE : constantSlice(replacements);
        byte[] constantSearchBytes = constantSearch != null ? constantSearch.byteArray() : null;
        int constantSearchOffset = constantSearch != null ? constantSearch.byteArrayOffset() : 0;
        int constantSearchLength = constantSearch != null ? constantSearch.length() : 0;

        // Scan without allocating while values are unchanged; switch to a single replacement pass on the first change
        long unchangedLength = 0;
        for (int index = 0; index < positionCount; index++) {
            int position = selectedPositions.position(index);
            int valuePosition = arrayBase + column.getUnderlyingValuePosition(position);
            if (valueIsValid != null && !isSet(valueIsValid, 0, valuePosition)) {
                continue;
            }
            if ((constantSearch == null && searches.isNull(position)) || (constantReplacement == null && replacements.isNull(position))) {
                return replaceFrom(
                        selectedPositions,
                        column,
                        values,
                        searches,
                        replacements,
                        constantSearch,
                        constantReplacement,
                        index,
                        -1,
                        unchangedLength);
            }

            int valueStart = bytesOffset + offsets[valuePosition];
            int valueEnd = bytesOffset + offsets[valuePosition + 1];
            int firstMatch;
            if (constantSearch != null) {
                if (constantSearchLength == 0) {
                    firstMatch = valueStart;
                }
                else if (constantSearchLength == 1) {
                    firstMatch = indexOfByte(bytes, valueStart, valueEnd, constantSearchBytes[constantSearchOffset]);
                }
                else {
                    firstMatch = indexOfBytes(bytes, valueStart, valueEnd, constantSearchBytes, constantSearchOffset, constantSearchLength);
                }
            }
            else {
                Slice search = VARCHAR.getSlice(searches, position);
                firstMatch = search.length() == 0
                        ? valueStart
                        : indexOfBytes(bytes, valueStart, valueEnd, search.byteArray(), search.byteArrayOffset(), search.length());
            }
            if (firstMatch >= 0) {
                if (constantSearch != null && constantReplacement != null && constantSearchLength == 1 && constantReplacement.length() == 1) {
                    return replaceSingleByteFrom(
                            selectedPositions,
                            column,
                            values,
                            constantSearchBytes[constantSearchOffset],
                            constantReplacement.byteArray()[constantReplacement.byteArrayOffset()],
                            index,
                            unchangedLength,
                            valueEnd - valueStart);
                }
                return replaceFrom(
                        selectedPositions,
                        column,
                        values,
                        searches,
                        replacements,
                        constantSearch,
                        constantReplacement,
                        index,
                        firstMatch,
                        unchangedLength);
            }
            unchangedLength += valueEnd - valueStart;
        }

        return selectedPositions.select(column);
    }

    private static Block replaceSingleByteFrom(
            SelectedPositions selectedPositions,
            Block column,
            VariableWidthBlock values,
            byte searchByte,
            byte replacementByte,
            int firstChangedIndex,
            long unchangedLength,
            int firstValueLength)
    {
        int positionCount = selectedPositions.size();
        int[] offsets = values.getRawOffsets();
        int arrayBase = values.getRawArrayBase();
        long[] valueIsValid = values.getRawValueIsValid();
        Slice slice = values.getRawSlice();
        byte[] bytes = slice.byteArray();
        int bytesOffset = slice.byteArrayOffset();

        long estimatedSize = Math.max(unchangedLength + firstValueLength, (long) positionCount * Math.max((long) firstValueLength + (firstValueLength >> 2), 1));
        byte[] result = new byte[toIntExact(Math.min(estimatedSize, MAX_INITIAL_RESULT_SIZE))];
        int[] resultOffsets = new int[positionCount + 1];
        long[] resultIsValid = null;
        int size = 0;

        for (int index = 0; index < firstChangedIndex; index++) {
            int position = selectedPositions.position(index);
            int valuePosition = arrayBase + column.getUnderlyingValuePosition(position);
            if (valueIsValid != null && !isSet(valueIsValid, 0, valuePosition)) {
                if (resultIsValid == null) {
                    resultIsValid = allocateWords(positionCount, true);
                }
                clear(resultIsValid, 0, index);
                resultOffsets[index + 1] = size;
                continue;
            }
            int valueStart = bytesOffset + offsets[valuePosition];
            int valueLength = offsets[valuePosition + 1] - offsets[valuePosition];
            if (valueLength > 0) {
                result = ensureCapacity(result, (long) size + valueLength);
                System.arraycopy(bytes, valueStart, result, size, valueLength);
                size += valueLength;
            }
            resultOffsets[index + 1] = size;
        }

        for (int index = firstChangedIndex; index < positionCount; index++) {
            int position = selectedPositions.position(index);
            int valuePosition = arrayBase + column.getUnderlyingValuePosition(position);
            if (valueIsValid != null && !isSet(valueIsValid, 0, valuePosition)) {
                if (resultIsValid == null) {
                    resultIsValid = allocateWords(positionCount, true);
                }
                clear(resultIsValid, 0, index);
                resultOffsets[index + 1] = size;
                continue;
            }
            int valueStart = bytesOffset + offsets[valuePosition];
            int valueLength = offsets[valuePosition + 1] - offsets[valuePosition];
            if (valueLength > 0) {
                result = ensureCapacity(result, (long) size + valueLength);
                for (int i = 0; i < valueLength; i++) {
                    byte value = bytes[valueStart + i];
                    result[size + i] = value == searchByte ? replacementByte : value;
                }
                size += valueLength;
            }
            resultOffsets[index + 1] = size;
        }

        return buildVariableWidthBlock(result, size, resultOffsets, resultIsValid, positionCount);
    }

    private static Block replaceFrom(
            SelectedPositions selectedPositions,
            Block column,
            VariableWidthBlock values,
            Block searches,
            @Nullable Block replacements,
            @Nullable Slice constantSearch,
            @Nullable Slice constantReplacement,
            int firstChangedIndex,
            int firstMatch,
            long unchangedLength)
    {
        int positionCount = selectedPositions.size();
        int[] offsets = values.getRawOffsets();
        int arrayBase = values.getRawArrayBase();
        long[] valueIsValid = values.getRawValueIsValid();
        Slice slice = values.getRawSlice();
        byte[] bytes = slice.byteArray();
        int bytesOffset = slice.byteArrayOffset();

        int firstValuePosition = arrayBase + column.getUnderlyingValuePosition(selectedPositions.position(firstChangedIndex));
        int firstValueLength = offsets[firstValuePosition + 1] - offsets[firstValuePosition];
        long estimatedSize = Math.max(unchangedLength + firstValueLength, (long) positionCount * Math.max((long) firstValueLength + (firstValueLength >> 2), 16));
        byte[] result = new byte[toIntExact(Math.min(estimatedSize, MAX_INITIAL_RESULT_SIZE))];
        int[] resultOffsets = new int[positionCount + 1];
        long[] resultIsValid = null;
        int size = 0;

        for (int index = 0; index < firstChangedIndex; index++) {
            int position = selectedPositions.position(index);
            int valuePosition = arrayBase + column.getUnderlyingValuePosition(position);
            if (valueIsValid != null && !isSet(valueIsValid, 0, valuePosition)) {
                if (resultIsValid == null) {
                    resultIsValid = allocateWords(positionCount, true);
                }
                clear(resultIsValid, 0, index);
                resultOffsets[index + 1] = size;
                continue;
            }
            int valueStart = bytesOffset + offsets[valuePosition];
            int valueLength = offsets[valuePosition + 1] - offsets[valuePosition];
            if (valueLength > 0) {
                result = ensureCapacity(result, (long) size + valueLength);
                System.arraycopy(bytes, valueStart, result, size, valueLength);
                size += valueLength;
            }
            resultOffsets[index + 1] = size;
        }

        byte[] constantSearchBytes = constantSearch != null ? constantSearch.byteArray() : null;
        int constantSearchOffset = constantSearch != null ? constantSearch.byteArrayOffset() : 0;
        int constantSearchLength = constantSearch != null ? constantSearch.length() : 0;
        byte[] constantReplacementBytes = constantReplacement != null ? constantReplacement.byteArray() : null;
        int constantReplacementOffset = constantReplacement != null ? constantReplacement.byteArrayOffset() : 0;
        int constantReplacementLength = constantReplacement != null ? constantReplacement.length() : 0;

        for (int index = firstChangedIndex; index < positionCount; index++) {
            int position = selectedPositions.position(index);
            int valuePosition = arrayBase + column.getUnderlyingValuePosition(position);
            if ((valueIsValid != null && !isSet(valueIsValid, 0, valuePosition))
                    || (constantSearch == null && searches.isNull(position))
                    || (constantReplacement == null && replacements.isNull(position))) {
                if (resultIsValid == null) {
                    resultIsValid = allocateWords(positionCount, true);
                }
                clear(resultIsValid, 0, index);
                resultOffsets[index + 1] = size;
                continue;
            }

            int valueStart = bytesOffset + offsets[valuePosition];
            int valueEnd = bytesOffset + offsets[valuePosition + 1];
            int valueLength = valueEnd - valueStart;

            byte[] searchBytes;
            int searchOffset;
            int searchLength;
            if (constantSearch != null) {
                searchBytes = constantSearchBytes;
                searchOffset = constantSearchOffset;
                searchLength = constantSearchLength;
            }
            else {
                Slice search = VARCHAR.getSlice(searches, position);
                searchBytes = search.byteArray();
                searchOffset = search.byteArrayOffset();
                searchLength = search.length();
            }

            if (searchLength == 0) {
                // An empty search string inserts the replacement around every code point
                Slice replacement = constantReplacement != null ? constantReplacement : VARCHAR.getSlice(replacements, position);
                Slice replacedValue = StringFunctions.replace(Slices.wrappedBuffer(bytes, valueStart, valueLength), Slices.EMPTY_SLICE, replacement);
                if (replacedValue.length() > 0) {
                    result = ensureCapacity(result, (long) size + replacedValue.length());
                    replacedValue.getBytes(0, result, size, replacedValue.length());
                    size += replacedValue.length();
                }
                resultOffsets[index + 1] = size;
                continue;
            }

            int match;
            if (index == firstChangedIndex) {
                match = firstMatch;
            }
            else if (searchLength == 1) {
                match = indexOfByte(bytes, valueStart, valueEnd, searchBytes[searchOffset]);
            }
            else {
                match = indexOfBytes(bytes, valueStart, valueEnd, searchBytes, searchOffset, searchLength);
            }
            if (match < 0) {
                if (valueLength > 0) {
                    result = ensureCapacity(result, (long) size + valueLength);
                    System.arraycopy(bytes, valueStart, result, size, valueLength);
                    size += valueLength;
                }
                resultOffsets[index + 1] = size;
                continue;
            }

            byte[] replacementBytes;
            int replacementOffset;
            int replacementLength;
            if (constantReplacement != null) {
                replacementBytes = constantReplacementBytes;
                replacementOffset = constantReplacementOffset;
                replacementLength = constantReplacementLength;
            }
            else {
                Slice replacement = VARCHAR.getSlice(replacements, position);
                replacementBytes = replacement.byteArray();
                replacementOffset = replacement.byteArrayOffset();
                replacementLength = replacement.length();
            }

            int cursor = valueStart;
            if (replacementLength <= searchLength) {
                result = ensureCapacity(result, (long) size + valueLength);
                while (match >= 0) {
                    int prefixLength = match - cursor;
                    if (prefixLength > 0) {
                        System.arraycopy(bytes, cursor, result, size, prefixLength);
                        size += prefixLength;
                    }
                    if (replacementLength == 1) {
                        result[size++] = replacementBytes[replacementOffset];
                    }
                    else if (replacementLength > 0) {
                        System.arraycopy(replacementBytes, replacementOffset, result, size, replacementLength);
                        size += replacementLength;
                    }
                    cursor = match + searchLength;
                    match = cursor < valueEnd ? findNext(bytes, cursor, valueEnd, searchBytes, searchOffset, searchLength) : -1;
                }
                int tailLength = valueEnd - cursor;
                if (tailLength > 0) {
                    System.arraycopy(bytes, cursor, result, size, tailLength);
                    size += tailLength;
                }
            }
            else {
                while (match >= 0) {
                    int prefixLength = match - cursor;
                    result = ensureCapacity(result, (long) size + prefixLength + replacementLength);
                    if (prefixLength > 0) {
                        System.arraycopy(bytes, cursor, result, size, prefixLength);
                        size += prefixLength;
                    }
                    System.arraycopy(replacementBytes, replacementOffset, result, size, replacementLength);
                    size += replacementLength;
                    cursor = match + searchLength;
                    match = cursor < valueEnd ? findNext(bytes, cursor, valueEnd, searchBytes, searchOffset, searchLength) : -1;
                }
                int tailLength = valueEnd - cursor;
                if (tailLength > 0) {
                    result = ensureCapacity(result, (long) size + tailLength);
                    System.arraycopy(bytes, cursor, result, size, tailLength);
                    size += tailLength;
                }
            }
            resultOffsets[index + 1] = size;
        }

        return buildVariableWidthBlock(result, size, resultOffsets, resultIsValid, positionCount);
    }

    private static int findNext(byte[] bytes, int start, int end, byte[] searchBytes, int searchOffset, int searchLength)
    {
        return searchLength == 1
                ? indexOfByte(bytes, start, end, searchBytes[searchOffset])
                : indexOfBytes(bytes, start, end, searchBytes, searchOffset, searchLength);
    }
}
