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
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockEncodingSerde;

import java.util.Optional;

import static io.trino.execution.buffer.PackedBlockFormat.corrupt;

/// Writes an [ArrayBlock] as its validity, the packed lengths of its positions, and its elements through the serde.
public class PackedArrayBlockEncoding
        implements PackedBlockEncoding
{
    public static final String NAME = "PACKED_ARRAY";

    @Override
    public String getName()
    {
        return NAME;
    }

    @Override
    public Class<? extends Block> getBlockClass()
    {
        return ArrayBlock.class;
    }

    @Override
    public void writeBlock(BlockEncodingSerde blockEncodingSerde, SliceOutput sliceOutput, Block block)
    {
        ArrayBlock arrayBlock = (ArrayBlock) block;
        int positionCount = arrayBlock.getPositionCount();
        int offsetBase = arrayBlock.getOffsetBase();
        int[] offsets = arrayBlock.getRawOffsets();
        sliceOutput.appendInt(positionCount);
        PackedValueWriter writer = PackedValueWriter.forSerde(blockEncodingSerde);
        writer.writeValidity(sliceOutput, arrayBlock.getRawValueIsValid(), offsetBase, positionCount);
        writer.writeLengths(sliceOutput, offsets, offsetBase, positionCount);
        int start = offsets[offsetBase];
        blockEncodingSerde.writeBlock(sliceOutput, arrayBlock.getRawElementBlock().getRegion(start, offsets[offsetBase + positionCount] - start));
    }

    @Override
    public Block readBlock(BlockEncodingSerde blockEncodingSerde, SliceInput sliceInput)
    {
        PackedValueReader reader = new PackedValueReader(sliceInput);
        int positionCount = reader.readOffsetsPositionCount();
        long[] valueIsValid = reader.readValidity(positionCount);
        int[] offsets = reader.readOffsets(positionCount);
        Block elements = blockEncodingSerde.readBlock(sliceInput);
        if (elements.getPositionCount() != offsets[positionCount]) {
            throw corrupt("array block has %s elements, expected %s".formatted(elements.getPositionCount(), offsets[positionCount]));
        }
        return ArrayBlock.fromElementBlock(positionCount, Optional.ofNullable(valueIsValid), offsets, elements);
    }
}
