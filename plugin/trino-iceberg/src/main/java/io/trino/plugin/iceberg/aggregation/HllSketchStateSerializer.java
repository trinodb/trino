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
package io.trino.plugin.iceberg.aggregation;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AccumulatorStateSerializer;
import io.trino.spi.type.Type;
import org.apache.datasketches.hll.HllSketch;

import java.lang.foreign.MemorySegment;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.spi.type.VarbinaryType.VARBINARY;

public class HllSketchStateSerializer
        implements AccumulatorStateSerializer<HllSketchState>
{
    @Override
    public Type getSerializedType()
    {
        return VARBINARY;
    }

    @Override
    public void serialize(HllSketchState state, BlockBuilder out)
    {
        serializeToVarbinary(state, out);
    }

    public static void serializeToVarbinary(HllSketchState state, BlockBuilder out)
    {
        if (state.getSketch() == null) {
            out.appendNull();
        }
        else {
            VARBINARY.writeSlice(out, Slices.wrappedBuffer(state.getSketch().toCompactByteArray()));
        }
    }

    @Override
    public void deserialize(Block block, int index, HllSketchState state)
    {
        if (!block.isNull(index)) {
            state.setSketch(deserialize(block, index));
        }
    }

    public static HllSketch deserialize(Block block, int index)
    {
        checkArgument(!block.isNull(index), "Value is null");
        Slice slice = VARBINARY.getSlice(block, index);
        return HllSketch.heapify(MemorySegment.ofArray(slice.byteArray())
                .asSlice(slice.byteArrayOffset(), slice.length()));
    }
}
