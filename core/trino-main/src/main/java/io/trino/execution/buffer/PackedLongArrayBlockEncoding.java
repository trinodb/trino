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
import io.trino.spi.block.LongArrayBlock;

import java.util.Optional;

/// Writes a [LongArrayBlock] as its validity and its non-null values, packed per mini-block, or at native width and
/// compressed when they do not pack, as for doubles. See [PackedBlockFormat].
public class PackedLongArrayBlockEncoding
        implements PackedBlockEncoding
{
    public static final String NAME = "PACKED_LONG";

    @Override
    public String getName()
    {
        return NAME;
    }

    @Override
    public Class<? extends Block> getBlockClass()
    {
        return LongArrayBlock.class;
    }

    @Override
    public void writeBlock(BlockEncodingSerde blockEncodingSerde, SliceOutput sliceOutput, Block block)
    {
        LongArrayBlock longArrayBlock = (LongArrayBlock) block;
        int positionCount = longArrayBlock.getPositionCount();
        sliceOutput.appendInt(positionCount);
        PackedValueWriter.forSerde(blockEncodingSerde)
                .writeLongColumn(sliceOutput, longArrayBlock.getRawValues(), longArrayBlock.getRawValuesOffset(), positionCount, longArrayBlock.getRawValueIsValid(), true);
    }

    @Override
    public Block readBlock(BlockEncodingSerde blockEncodingSerde, SliceInput sliceInput)
    {
        PackedValueReader reader = new PackedValueReader(sliceInput);
        int positionCount = reader.readPositionCount();
        long[] valueIsValid = reader.readValidity(positionCount);
        return new LongArrayBlock(positionCount, Optional.ofNullable(valueIsValid), reader.readLongs(positionCount, valueIsValid));
    }
}
