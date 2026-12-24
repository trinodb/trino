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
import io.trino.spi.block.ShortArrayBlock;

import java.util.Optional;

/// Writes a [ShortArrayBlock] as its validity and its non-null values, packed per mini-block. See [PackedBlockFormat].
public class PackedShortArrayBlockEncoding
        implements PackedBlockEncoding
{
    public static final String NAME = "PACKED_SHORT";

    @Override
    public String getName()
    {
        return NAME;
    }

    @Override
    public Class<? extends Block> getBlockClass()
    {
        return ShortArrayBlock.class;
    }

    @Override
    public void writeBlock(BlockEncodingSerde blockEncodingSerde, SliceOutput sliceOutput, Block block)
    {
        ShortArrayBlock shortArrayBlock = (ShortArrayBlock) block;
        int positionCount = shortArrayBlock.getPositionCount();
        sliceOutput.appendInt(positionCount);
        PackedValueWriter.forSerde(blockEncodingSerde)
                .writeShortColumn(sliceOutput, shortArrayBlock.getRawValues(), shortArrayBlock.getRawValuesOffset(), positionCount, shortArrayBlock.getRawValueIsValid());
    }

    @Override
    public Block readBlock(BlockEncodingSerde blockEncodingSerde, SliceInput sliceInput)
    {
        PackedValueReader reader = new PackedValueReader(sliceInput);
        int positionCount = reader.readPositionCount();
        long[] valueIsValid = reader.readValidity(positionCount);
        return new ShortArrayBlock(positionCount, Optional.ofNullable(valueIsValid), reader.readShorts(positionCount, valueIsValid));
    }
}
