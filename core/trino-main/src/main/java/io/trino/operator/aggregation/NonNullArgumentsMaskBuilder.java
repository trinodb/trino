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
package io.trino.operator.aggregation;

import com.google.common.annotations.VisibleForTesting;
import io.trino.spi.Page;
import io.trino.spi.block.BitArrayBlock;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.Optional;

import static io.airlift.slice.SizeOf.sizeOf;

/**
 * Selects the positions whose arguments in the given channels are all non-null.
 */
public final class NonNullArgumentsMaskBuilder
        implements AggregationMaskBuilder
{
    private final int[] nonNullArgumentChannels;
    private final Bitmap[] validities;
    private int[] selectedPositions = new int[0];

    public NonNullArgumentsMaskBuilder(int... nonNullArgumentChannels)
    {
        this.nonNullArgumentChannels = nonNullArgumentChannels.clone();
        this.validities = new Bitmap[nonNullArgumentChannels.length];
    }

    @Override
    public AggregationMask buildAggregationMask(Page arguments, Optional<Block> optionalMaskBlock)
    {
        int positionCount = arguments.getPositionCount();
        if (positionCount == 0) {
            return AggregationMask.createSelectNone(positionCount);
        }

        Block maskBlock = optionalMaskBlock.orElse(null);
        // a run length encoded mask selects either every position or none
        if (maskBlock instanceof RunLengthEncodedBlock runLength) {
            if (!isSelected((BitArrayBlock) runLength.getValue(), 0)) {
                return AggregationMask.createSelectNone(positionCount);
            }
            maskBlock = null;
        }

        boolean mayHaveNull = false;
        for (int channel : nonNullArgumentChannels) {
            Block argument = arguments.getBlock(channel);
            if (argument instanceof RunLengthEncodedBlock runLength && runLength.getValue().isNull(0)) {
                return AggregationMask.createSelectNone(positionCount);
            }
            mayHaveNull |= argument.mayHaveNull();
        }
        if (maskBlock == null && !mayHaveNull) {
            return AggregationMask.createSelectAll(positionCount);
        }

        if (selectedPositions.length < positionCount) {
            selectedPositions = new int[positionCount];
        }
        int selectedCount = -1;
        if (!(maskBlock instanceof DictionaryBlock)) {
            selectedCount = selectPositionsByWord(selectedPositions, positionCount, (BitArrayBlock) maskBlock, arguments, nonNullArgumentChannels, validities);
        }
        if (selectedCount < 0) {
            selectedCount = selectPositionsByChannel(selectedPositions, positionCount, maskBlock, arguments, nonNullArgumentChannels);
        }
        return AggregationMask.createSelectedPositions(positionCount, selectedPositions, selectedCount);
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        return sizeOf(selectedPositions);
    }

    private static boolean isSelected(BitArrayBlock maskBlock, int position)
    {
        return !maskBlock.isNull(position) && maskBlock.getBoolean(position);
    }

    // Narrows the selection one block at a time, so that each loop reads a single kind of block
    private static int selectPositionsByChannel(int[] selectedPositions, int positionCount, @Nullable Block maskBlock, Page arguments, int[] nonNullArgumentChannels)
    {
        int selectedCount = 0;
        if (maskBlock == null) {
            for (int position = 0; position < positionCount; position++) {
                selectedPositions[position] = position;
            }
            selectedCount = positionCount;
        }
        else {
            BitArrayBlock maskValues = (BitArrayBlock) maskBlock.getUnderlyingValueBlock();
            for (int position = 0; position < positionCount; position++) {
                selectedPositions[selectedCount] = position;
                selectedCount += isSelected(maskValues, maskBlock.getUnderlyingValuePosition(position)) ? 1 : 0;
            }
        }

        for (int channel : nonNullArgumentChannels) {
            Block argument = arguments.getBlock(channel);
            if (argument.mayHaveNull()) {
                selectedCount = selectNonNull(selectedPositions, selectedCount, argument);
            }
        }
        return selectedCount;
    }

    private static int selectNonNull(int[] selectedPositions, int selectedCount, Block argument)
    {
        if (argument instanceof DictionaryBlock dictionary) {
            Bitmap validity = dictionary.getDictionary().getValidityBitmap().orElse(null);
            if (validity != null) {
                return selectValidIds(selectedPositions, selectedCount, dictionary.getRawIds(), dictionary.getRawIdsOffset(), validity);
            }
        }
        else if (argument instanceof ValueBlock valueBlock) {
            Bitmap validity = valueBlock.getValidityBitmap().orElse(null);
            if (validity != null) {
                return selectValidPositions(selectedPositions, selectedCount, validity);
            }
        }

        int nonNullCount = 0;
        for (int index = 0; index < selectedCount; index++) {
            int position = selectedPositions[index];
            selectedPositions[nonNullCount] = position;
            nonNullCount += argument.isNull(position) ? 0 : 1;
        }
        return nonNullCount;
    }

    private static int selectValidPositions(int[] selectedPositions, int selectedCount, Bitmap validity)
    {
        long[] words = validity.getRawWords();
        int bitOffset = validity.getRawBitOffset();
        int validCount = 0;
        for (int index = 0; index < selectedCount; index++) {
            int position = selectedPositions[index];
            selectedPositions[validCount] = position;
            validCount += Bitmap.isSet(words, bitOffset, position) ? 1 : 0;
        }
        return validCount;
    }

    private static int selectValidIds(int[] selectedPositions, int selectedCount, int[] ids, int idsOffset, Bitmap validity)
    {
        long[] words = validity.getRawWords();
        int bitOffset = validity.getRawBitOffset();
        int validCount = 0;
        for (int index = 0; index < selectedCount; index++) {
            int position = selectedPositions[index];
            selectedPositions[validCount] = position;
            validCount += Bitmap.isSet(words, bitOffset, ids[idsOffset + position]) ? 1 : 0;
        }
        return validCount;
    }

    @VisibleForTesting
    static int selectPositionsByWord(int[] selectedPositions, int positionCount, @Nullable BitArrayBlock maskBlock, Page arguments, int[] nonNullArgumentChannels, Bitmap[] validities)
    {
        try {
            return selectPositionsByValidity(selectedPositions, positionCount, maskBlock, arguments, nonNullArgumentChannels, validities);
        }
        finally {
            // clear references to previous inputs' validity bitmaps so the reusable array does not retain them
            Arrays.fill(validities, null);
        }
    }

    private static int selectPositionsByValidity(int[] selectedPositions, int positionCount, @Nullable BitArrayBlock maskBlock, Page arguments, int[] nonNullArgumentChannels, Bitmap[] validities)
    {
        for (int index = 0; index < nonNullArgumentChannels.length; index++) {
            Block block = arguments.getBlock(nonNullArgumentChannels[index]);
            if (!block.mayHaveNull()) {
                continue;
            }
            if (!(block instanceof ValueBlock valueBlock)) {
                return -1;
            }
            validities[index] = valueBlock.getValidityBitmap().orElse(null);
            if (validities[index] == null) {
                return -1;
            }
        }

        int selectedPositionsIndex = 0;
        for (int position = 0; position < positionCount; position += Long.SIZE) {
            int bitsInWord = Math.min(Long.SIZE, positionCount - position);
            long selected = bitsInWord == Long.SIZE ? -1L : (1L << bitsInWord) - 1;
            if (maskBlock != null) {
                selected &= Bitmap.getBits(maskBlock.getRawValues(), maskBlock.getRawValuesOffset(), position, bitsInWord);
                long[] maskValidity = maskBlock.getRawValueIsValid();
                if (maskValidity != null) {
                    selected &= Bitmap.getBits(maskValidity, maskBlock.getRawValuesOffset(), position, bitsInWord);
                }
            }
            for (Bitmap validity : validities) {
                if (validity != null) {
                    selected &= Bitmap.getBits(validity.getRawWords(), validity.getRawBitOffset(), position, bitsInWord);
                }
            }

            while (selected != 0) {
                selectedPositions[selectedPositionsIndex++] = position + Long.numberOfTrailingZeros(selected);
                selected &= selected - 1;
            }
        }
        return selectedPositionsIndex;
    }
}
