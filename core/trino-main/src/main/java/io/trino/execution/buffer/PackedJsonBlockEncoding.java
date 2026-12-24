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
import io.trino.json.JsonBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockEncodingSerde;

import java.util.Optional;

/// Writes a [JsonBlock] as its validity, the packed lengths of its non-null positions, and their bytes, compressed
/// when they are compressible. See [PackedBlockFormat].
public class PackedJsonBlockEncoding
        implements PackedBlockEncoding
{
    public static final String NAME = "PACKED_JSON";

    @Override
    public String getName()
    {
        return NAME;
    }

    @Override
    public Class<? extends Block> getBlockClass()
    {
        return JsonBlock.class;
    }

    @Override
    public void writeBlock(BlockEncodingSerde blockEncodingSerde, SliceOutput sliceOutput, Block block)
    {
        JsonBlock jsonBlock = (JsonBlock) block;
        int positionCount = jsonBlock.getPositionCount();
        sliceOutput.appendInt(positionCount);
        PackedValueWriter.forSerde(blockEncodingSerde).writeText(
                sliceOutput,
                jsonBlock.getRawValueIsValid(),
                jsonBlock.getArrayOffset(),
                jsonBlock.getRawOffsets(),
                jsonBlock.getRawSlice(),
                positionCount);
    }

    @Override
    public Block readBlock(BlockEncodingSerde blockEncodingSerde, SliceInput sliceInput)
    {
        PackedValueReader reader = new PackedValueReader(sliceInput);
        int positionCount = reader.readOffsetsPositionCount();
        long[] valueIsValid = reader.readValidity(positionCount);
        int[] offsets = reader.readOffsets(positionCount, valueIsValid);
        return new JsonBlock(positionCount, Optional.ofNullable(valueIsValid), offsets, Slices.wrappedBuffer(reader.readText(offsets[positionCount])));
    }
}
