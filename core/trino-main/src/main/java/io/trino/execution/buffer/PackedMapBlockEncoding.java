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
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.MapBlockEncoding;
import io.trino.spi.type.MapType;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.Optional;

import static io.trino.execution.buffer.PackedBlockFormat.MAX_ARRAY_SIZE;
import static io.trino.execution.buffer.PackedBlockFormat.corrupt;
import static io.trino.execution.buffer.PackedBlockFormat.lowBits;
import static java.lang.Math.min;

/// Writes a [MapBlock] as its map type, its validity, the packed lengths of its positions, and its keys and values
/// through the serde. Hash tables are not sent: the reader rebuilds them on the first lookup. An empty block, which
/// cannot name its map type, is written with the default map encoding.
public class PackedMapBlockEncoding
        implements PackedBlockEncoding
{
    public static final String NAME = "PACKED_MAP";
    private static final MapBlockEncoding EMPTY_BLOCK_ENCODING = new MapBlockEncoding();

    @Override
    public String getName()
    {
        return NAME;
    }

    @Override
    public Class<? extends Block> getBlockClass()
    {
        return MapBlock.class;
    }

    @Override
    public void writeBlock(BlockEncodingSerde blockEncodingSerde, SliceOutput sliceOutput, Block block)
    {
        MapBlock mapBlock = (MapBlock) block;
        int positionCount = mapBlock.getPositionCount();
        sliceOutput.appendInt(positionCount);
        if (positionCount == 0) {
            EMPTY_BLOCK_ENCODING.writeBlock(blockEncodingSerde, sliceOutput, mapBlock);
            return;
        }
        PackedValueWriter writer = PackedValueWriter.forSerde(blockEncodingSerde);
        int offsetBase = mapBlock.getOffsetBase();
        int[] offsets = mapBlock.getRawOffsets();
        blockEncodingSerde.writeType(sliceOutput, mapBlock.getMap(0).getMapType());
        writer.writeValidity(sliceOutput, mapBlock.getRawValueIsValid(), offsetBase, positionCount);
        writer.writeLengths(sliceOutput, offsets, offsetBase, positionCount);
        int start = offsets[offsetBase];
        int entryCount = offsets[offsetBase + positionCount] - start;
        blockEncodingSerde.writeBlock(sliceOutput, mapBlock.getRawKeyBlock().getRegion(start, entryCount));
        blockEncodingSerde.writeBlock(sliceOutput, mapBlock.getRawValueBlock().getRegion(start, entryCount));
    }

    @Override
    public Block readBlock(BlockEncodingSerde blockEncodingSerde, SliceInput sliceInput)
    {
        PackedValueReader reader = new PackedValueReader(sliceInput);
        int positionCount = reader.readOffsetsPositionCount();
        if (positionCount == 0) {
            Block block = EMPTY_BLOCK_ENCODING.readBlock(blockEncodingSerde, sliceInput);
            if (block.getPositionCount() != 0) {
                throw corrupt("empty map block has %s positions".formatted(block.getPositionCount()));
            }
            return block;
        }
        Type type = blockEncodingSerde.readType(sliceInput);
        if (!(type instanceof MapType mapType)) {
            throw corrupt("expected a map type but found " + type);
        }
        long[] valueIsValid = reader.readValidity(positionCount);
        int[] offsets = reader.readOffsets(positionCount);
        int entryCount = offsets[positionCount];
        // hash tables are built lazily, so a null map with entries would only fail on a later lookup
        if (hasEntriesForNulls(valueIsValid, 0, offsets, positionCount)) {
            throw corrupt("null map has entries");
        }
        // the hash tables take two slots per entry
        if (entryCount > MAX_ARRAY_SIZE / 2) {
            throw corrupt("map has too many entries for its hash tables");
        }
        Block keys = blockEncodingSerde.readBlock(sliceInput);
        Block values = blockEncodingSerde.readBlock(sliceInput);
        if (keys.getPositionCount() != entryCount || values.getPositionCount() != entryCount) {
            throw corrupt("map block has %s keys and %s values, expected %s".formatted(keys.getPositionCount(), values.getPositionCount(), entryCount));
        }
        return MapBlock.fromKeyValueBlock(Optional.ofNullable(valueIsValid), offsets, positionCount, keys, values, mapType);
    }

    @Override
    public Optional<Block> replacementBlockForWrite(Block block)
    {
        // the hash tables the reader rebuilds cannot hold entries of null maps
        MapBlock mapBlock = (MapBlock) block;
        if (hasEntriesForNulls(mapBlock.getRawValueIsValid(), mapBlock.getOffsetBase(), mapBlock.getRawOffsets(), mapBlock.getPositionCount())) {
            return Optional.<Block>of(mapBlock.copyPositions(identityPositions(mapBlock.getPositionCount()), 0, mapBlock.getPositionCount()));
        }
        return Optional.empty();
    }

    /// Returns true if any null position in `[offsetBase, offsetBase + positionCount)` owns entries.
    private static boolean hasEntriesForNulls(@Nullable long[] valueIsValid, int offsetBase, int[] offsets, int positionCount)
    {
        if (valueIsValid == null) {
            return false;
        }
        for (int position = 0; position < positionCount; position += Long.SIZE) {
            int bitCount = min(Long.SIZE, positionCount - position);
            long nulls = ~Bitmap.getBits(valueIsValid, offsetBase, position, bitCount) & lowBits(bitCount);
            while (nulls != 0) {
                int nullPosition = offsetBase + position + Long.numberOfTrailingZeros(nulls);
                if (offsets[nullPosition + 1] != offsets[nullPosition]) {
                    return true;
                }
                nulls &= nulls - 1;
            }
        }
        return false;
    }

    private static int[] identityPositions(int positionCount)
    {
        int[] positions = new int[positionCount];
        Arrays.setAll(positions, position -> position);
        return positions;
    }
}
