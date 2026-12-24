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
import io.trino.spi.block.DictionaryBlock;

import java.util.Optional;

import static io.trino.execution.buffer.PackedBlockFormat.corrupt;

/// Writes a [DictionaryBlock] as its dictionary, through the serde, and its packed ids. Like the default dictionary
/// encoding, the reader flattens the dictionary.
public class PackedDictionaryBlockEncoding
        implements PackedBlockEncoding
{
    public static final String NAME = "PACKED_DICT";

    @Override
    public String getName()
    {
        return NAME;
    }

    @Override
    public Class<? extends Block> getBlockClass()
    {
        return DictionaryBlock.class;
    }

    @Override
    public void writeBlock(BlockEncodingSerde blockEncodingSerde, SliceOutput sliceOutput, Block block)
    {
        DictionaryBlock dictionaryBlock = (DictionaryBlock) block;
        int positionCount = dictionaryBlock.getPositionCount();
        sliceOutput.appendInt(positionCount);
        blockEncodingSerde.writeBlock(sliceOutput, dictionaryBlock.getDictionary());
        PackedValueWriter.forSerde(blockEncodingSerde)
                .writeIntegers(sliceOutput, dictionaryBlock.getRawIds(), dictionaryBlock.getRawIdsOffset(), positionCount, Integer.BYTES, false);
    }

    @Override
    public Block readBlock(BlockEncodingSerde blockEncodingSerde, SliceInput sliceInput)
    {
        PackedValueReader reader = new PackedValueReader(sliceInput);
        int positionCount = reader.readPositionCount();
        Block dictionary = blockEncodingSerde.readBlock(sliceInput);
        int dictionarySize = dictionary.getPositionCount();
        int header = reader.readIntegersHeader(positionCount, Integer.BYTES);
        int[] ids = new int[positionCount];
        reader.readIntegers(header, positionCount, Integer.BYTES, ids, 0);
        for (int id : ids) {
            if (id < 0 || id >= dictionarySize) {
                throw corrupt("dictionary id %s out of range [0, %s)".formatted(id, dictionarySize));
            }
        }
        // TODO return a DictionaryBlock when flattening would exceed the page size (https://github.com/trinodb/trino/issues/32982);
        //  the fix in https://github.com/trinodb/trino/pull/32983 changes only DictionaryBlockEncoding, so it does not reach this encoding
        return dictionary.copyPositions(ids, 0, positionCount);
    }

    @Override
    public Optional<Block> replacementBlockForWrite(Block block)
    {
        // compaction drops unused dictionary entries, and unwraps a dictionary whose ids are the identity
        Block compacted = ((DictionaryBlock) block).compact();
        if (compacted == block) {
            return Optional.empty();
        }
        return Optional.of(compacted);
    }
}
