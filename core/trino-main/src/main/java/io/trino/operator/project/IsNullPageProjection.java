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
package io.trino.operator.project;

import io.trino.spi.block.BitArrayBlock;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.BooleanType;
import io.trino.sql.ir.IsNull;

import java.util.Optional;

import static com.google.common.base.MoreObjects.toStringHelper;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.getBits;
import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.block.Bitmap.set;
import static java.util.Objects.requireNonNull;

public final class IsNullPageProjection
        implements PageProjection
{
    private static final Block TRUE_BLOCK = BooleanType.createBlockForSingleNonNullValue(true);
    private static final Block FALSE_BLOCK = BooleanType.createBlockForSingleNonNullValue(false);

    private final IsNull expression;
    private final InputChannels inputChannels;

    public IsNullPageProjection(IsNull expression, int inputChannel)
    {
        this.expression = requireNonNull(expression, "expression is null");
        this.inputChannels = new InputChannels(inputChannel);
    }

    @Override
    public boolean isDeterministic()
    {
        return true;
    }

    @Override
    public InputChannels getInputChannels()
    {
        return inputChannels;
    }

    @Override
    public Block project(ConnectorSession session, SourcePage page, SelectedPositions selectedPositions)
    {
        Block block = page.getBlock(0);
        int positionCount = selectedPositions.size();
        if (!block.mayHaveNull()) {
            return RunLengthEncodedBlock.create(FALSE_BLOCK, positionCount);
        }

        return switch (block) {
            case ValueBlock valueBlock -> evaluateValueBlock(valueBlock, selectedPositions);
            case DictionaryBlock _, RunLengthEncodedBlock _ -> evaluateWrappedBlock(block, selectedPositions);
        };
    }

    private static Block evaluateValueBlock(ValueBlock valueBlock, SelectedPositions selectedPositions)
    {
        int positionCount = selectedPositions.size();
        Optional<Bitmap> validityBitmap = valueBlock.getValidityBitmap();
        if (validityBitmap.isEmpty()) {
            return RunLengthEncodedBlock.create(FALSE_BLOCK, positionCount);
        }

        long[] rawValidity = validityBitmap.get().getRawWords();
        int rawBitOffset = validityBitmap.get().getRawBitOffset();
        long[] result = allocateWords(positionCount, false);
        int nullCount = 0;
        int offset = selectedPositions.getOffset();
        if (selectedPositions.isList()) {
            int[] positions = selectedPositions.getPositions();
            for (int index = 0; index < positionCount; index++) {
                if (!isSet(rawValidity, rawBitOffset, positions[offset + index])) {
                    set(result, 0, index);
                    nullCount++;
                }
            }
        }
        else {
            int bitOffset = rawBitOffset + offset;
            for (int wordIndex = 0; wordIndex < result.length; wordIndex++) {
                int bitPosition = wordIndex * Long.SIZE;
                int bitsInWord = Math.min(Long.SIZE, positionCount - bitPosition);
                long validBits = getBits(rawValidity, bitOffset, bitPosition, bitsInWord);
                long mask = bitsInWord == Long.SIZE ? -1L : (1L << bitsInWord) - 1;
                long isNullBits = ~validBits & mask;
                result[wordIndex] = isNullBits;
                nullCount += Long.bitCount(isNullBits);
            }
        }

        return buildResult(result, nullCount, positionCount);
    }

    private static Block evaluateWrappedBlock(Block block, SelectedPositions selectedPositions)
    {
        int positionCount = selectedPositions.size();
        ValueBlock valueBlock = block.getUnderlyingValueBlock();
        Optional<Bitmap> validityBitmap = valueBlock.getValidityBitmap();
        if (validityBitmap.isEmpty()) {
            return RunLengthEncodedBlock.create(FALSE_BLOCK, positionCount);
        }

        long[] rawValidity = validityBitmap.get().getRawWords();
        int rawBitOffset = validityBitmap.get().getRawBitOffset();
        long[] result = allocateWords(positionCount, false);
        int nullCount = 0;
        int offset = selectedPositions.getOffset();
        if (selectedPositions.isList()) {
            int[] positions = selectedPositions.getPositions();
            for (int index = 0; index < positionCount; index++) {
                if (!isSet(rawValidity, rawBitOffset, block.getUnderlyingValuePosition(positions[offset + index]))) {
                    set(result, 0, index);
                    nullCount++;
                }
            }
        }
        else {
            for (int index = 0; index < positionCount; index++) {
                if (!isSet(rawValidity, rawBitOffset, block.getUnderlyingValuePosition(offset + index))) {
                    set(result, 0, index);
                    nullCount++;
                }
            }
        }

        return buildResult(result, nullCount, positionCount);
    }

    private static Block buildResult(long[] result, int nullCount, int positionCount)
    {
        if (nullCount == 0) {
            return RunLengthEncodedBlock.create(FALSE_BLOCK, positionCount);
        }
        if (nullCount == positionCount) {
            return RunLengthEncodedBlock.create(TRUE_BLOCK, positionCount);
        }
        return new BitArrayBlock(positionCount, Optional.empty(), result);
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("expression", expression)
                .toString();
    }
}
