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
import io.airlift.slice.Slices;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.block.VariableWidthBlock;

import java.util.Optional;

/// Writes a [VariableWidthBlock] as its validity, the packed lengths of its non-null positions, and their bytes,
/// compressed when they are compressible. See [PackedBlockFormat].
public class PackedVariableWidthBlockEncoding
        implements PackedBlockEncoding
{
    public static final String NAME = "PACKED_VARWIDTH";

    @Override
    public String getName()
    {
        return NAME;
    }

    @Override
    public Class<? extends Block> getBlockClass()
    {
        return VariableWidthBlock.class;
    }

    @Override
    public void writeBlock(BlockEncodingSerde blockEncodingSerde, SliceOutput sliceOutput, Block block)
    {
        VariableWidthBlock variableWidthBlock = (VariableWidthBlock) block;
        int positionCount = variableWidthBlock.getPositionCount();
        sliceOutput.appendInt(positionCount);
        PackedValueWriter.forSerde(blockEncodingSerde).writeText(
                sliceOutput,
                variableWidthBlock.getRawValueIsValid(),
                variableWidthBlock.getRawArrayBase(),
                variableWidthBlock.getRawOffsets(),
                variableWidthBlock.getRawSlice(),
                positionCount);
    }

    @Override
    public Block readBlock(BlockEncodingSerde blockEncodingSerde, SliceInput sliceInput)
    {
        PackedValueReader reader = new PackedValueReader(sliceInput);
        int positionCount = reader.readOffsetsPositionCount();
        long[] valueIsValid = reader.readValidity(positionCount);
        int[] offsets = reader.readOffsets(positionCount, valueIsValid);
        return new VariableWidthBlock(positionCount, Slices.wrappedBuffer(reader.readText(offsets[positionCount])), offsets, Optional.ofNullable(valueIsValid));
    }
}
