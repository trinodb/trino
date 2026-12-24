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

import io.airlift.slice.Slice;
import io.airlift.slice.SliceInput;
import io.airlift.slice.SliceOutput;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockEncoding;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.type.Type;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.Slices.utf8Slice;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/// The block encoding serde of one exchange page serializer, which writes the packed block encodings in place of the
/// default ones for the block classes that have one.
///
/// It runs the write loop itself, so every encoding, including the default container encodings that write their
/// children through the serde, receives this serde and through it the scratch buffers and compression state of the
/// serializer. Compression backs off per compression slot: each top-level channel has its own slots, one for the
/// column and one for each of its first nested blocks in write order, so a column that switches between flat,
/// dictionary and run-length blocks never moves the slots of another column. Reading goes to the serde it wraps,
/// which resolves the names of both the packed and the default encodings.
public final class PackedBlockEncodingSerde
        implements BlockEncodingSerde
{
    private static final int INSTANCE_SIZE = instanceSize(PackedBlockEncodingSerde.class);
    private static final int SLOTS_PER_CHANNEL = 8;
    // a hash map entry, the named encoding and its name
    private static final int ENCODING_ENTRY_RETAINED_SIZE = 32 + instanceSize(NamedBlockEncoding.class) + instanceSize(Slice.class) + 32;

    private final BlockEncodingSerde blockEncodingSerde;
    private final Function<Class<? extends Block>, BlockEncoding> blockToEncoding;
    private final Map<Class<? extends Block>, NamedBlockEncoding> encodingsByBlockClass = new HashMap<>();
    private final PackedValueWriter valueWriter;

    private int channel;
    private int nestedBlocks;
    private int depth;
    private long packedBlocks;

    /// Creates a serde that reads and handles types through `blockEncodingSerde`, and writes each block with the
    /// encoding `blockToEncoding` returns for its class. With `compress`, native width values are LZ4 compressed when
    /// a sample shows them to be compressible.
    public PackedBlockEncodingSerde(BlockEncodingSerde blockEncodingSerde, Function<Class<? extends Block>, BlockEncoding> blockToEncoding, boolean compress)
    {
        this.blockEncodingSerde = requireNonNull(blockEncodingSerde, "blockEncodingSerde is null");
        this.blockToEncoding = requireNonNull(blockToEncoding, "blockToEncoding is null");
        this.valueWriter = new PackedValueWriter(compress);
    }

    /// Starts the top-level block of `channel`, so its compression state is kept apart from other channels.
    void beginChannel(int channel)
    {
        this.channel = channel;
        nestedBlocks = 0;
    }

    /// Returns the number of blocks written with a packed encoding since the last reset.
    long packedBlockCount()
    {
        return packedBlocks;
    }

    void resetPackedBlockCount()
    {
        packedBlocks = 0;
    }

    /// Returns the bytes the packed encodings saved since the last reset, by packing and compressing values, which with
    /// the bytes written give the size of the values at native width, uncompressed.
    long savedBytes()
    {
        return valueWriter.savedBytes();
    }

    void resetSavedBytes()
    {
        valueWriter.resetSavedBytes();
    }

    PackedValueWriter valueWriter()
    {
        return valueWriter;
    }

    @Override
    public Block readBlock(SliceInput input)
    {
        return blockEncodingSerde.readBlock(input);
    }

    @Override
    public void writeBlock(SliceOutput output, Block block)
    {
        while (true) {
            NamedBlockEncoding namedBlockEncoding = encodingsByBlockClass.get(block.getClass());
            if (namedBlockEncoding == null) {
                BlockEncoding blockEncoding = blockToEncoding.apply(block.getClass());
                namedBlockEncoding = new NamedBlockEncoding(blockEncoding, utf8Slice(blockEncoding.getName()));
                encodingsByBlockClass.put(block.getClass(), namedBlockEncoding);
            }
            BlockEncoding blockEncoding = namedBlockEncoding.blockEncoding();

            // see if a replacement block should be written instead
            Optional<Block> replacementBlock = blockEncoding.replacementBlockForWrite(block);
            if (replacementBlock.isPresent()) {
                block = replacementBlock.get();
                continue;
            }

            Slice encodedName = namedBlockEncoding.encodedName();
            output.writeInt(encodedName.length());
            output.writeBytes(encodedName);
            if (blockEncoding instanceof PackedBlockEncoding) {
                packedBlocks++;
            }

            int parentSlot = valueWriter.compressionSlot();
            int slot = channel * SLOTS_PER_CHANNEL;
            if (depth > 0) {
                nestedBlocks++;
                slot += min(nestedBlocks, SLOTS_PER_CHANNEL - 1);
            }
            valueWriter.setCompressionSlot(slot);
            depth++;
            try {
                blockEncoding.writeBlock(this, output, block);
            }
            finally {
                depth--;
                valueWriter.setCompressionSlot(parentSlot);
                if (depth == 0) {
                    valueWriter.releaseOversizedScratch();
                }
            }
            return;
        }
    }

    @Override
    public long estimatedWriteSize(Block block)
    {
        return blockEncodingSerde.estimatedWriteSize(block);
    }

    @Override
    public Type readType(SliceInput sliceInput)
    {
        return blockEncodingSerde.readType(sliceInput);
    }

    @Override
    public void writeType(SliceOutput sliceOutput, Type type)
    {
        blockEncodingSerde.writeType(sliceOutput, type);
    }

    long getRetainedSizeInBytes()
    {
        return INSTANCE_SIZE + valueWriter.getRetainedSizeInBytes() + (long) encodingsByBlockClass.size() * ENCODING_ENTRY_RETAINED_SIZE;
    }

    private record NamedBlockEncoding(BlockEncoding blockEncoding, Slice encodedName) {}
}
