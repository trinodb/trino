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
package io.trino.execution.buffer;

import io.airlift.slice.SliceInput;
import io.airlift.slice.SliceOutput;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.block.IntArrayBlock;

import java.util.Optional;

/// Writes an [IntArrayBlock] as its validity and its non-null values, packed per mini-block, or at native width and
/// compressed when they do not pack, as for reals. See [PackedBlockFormat].
public class PackedIntArrayBlockEncoding
        implements PackedBlockEncoding
{
    public static final String NAME = "PACKED_INT";

    @Override
    public String getName()
    {
        return NAME;
    }

    @Override
    public Class<? extends Block> getBlockClass()
    {
        return IntArrayBlock.class;
    }

    @Override
    public void writeBlock(BlockEncodingSerde blockEncodingSerde, SliceOutput sliceOutput, Block block)
    {
        IntArrayBlock intArrayBlock = (IntArrayBlock) block;
        int positionCount = intArrayBlock.getPositionCount();
        sliceOutput.appendInt(positionCount);
        PackedValueWriter.forSerde(blockEncodingSerde)
                .writeIntColumn(sliceOutput, intArrayBlock.getRawValues(), intArrayBlock.getRawValuesOffset(), positionCount, intArrayBlock.getRawValueIsValid(), true);
    }

    @Override
    public Block readBlock(BlockEncodingSerde blockEncodingSerde, SliceInput sliceInput)
    {
        PackedValueReader reader = new PackedValueReader(sliceInput);
        int positionCount = reader.readPositionCount();
        long[] valueIsValid = reader.readValidity(positionCount);
        return new IntArrayBlock(positionCount, Optional.ofNullable(valueIsValid), reader.readInts(positionCount, valueIsValid));
    }
}
