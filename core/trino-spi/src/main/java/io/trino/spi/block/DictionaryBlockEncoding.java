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
package io.trino.spi.block;

import io.airlift.slice.SliceInput;
import io.airlift.slice.SliceOutput;

import java.util.Optional;

import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static java.lang.Math.max;

public class DictionaryBlockEncoding
        implements BlockEncoding
{
    public static final String NAME = "DICTIONARY";

    // if the flattened block could be larger than this, add up its exact size instead of
    // estimating it from the average entry
    private static final long EXACT_SIZE_THRESHOLD_IN_BYTES = 256L * 1024 * 1024;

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
        // The down casts here are safe because it is the block itself the provides this encoding implementation.
        DictionaryBlock dictionaryBlock = (DictionaryBlock) block;

        if (!dictionaryBlock.isCompact()) {
            throw new IllegalArgumentException("Dictionary should be compact");
        }

        // positionCount
        int positionCount = dictionaryBlock.getPositionCount();
        sliceOutput.appendInt(positionCount);

        // dictionary
        Block dictionary = dictionaryBlock.getDictionary();
        blockEncodingSerde.writeBlock(sliceOutput, dictionary);

        // ids
        sliceOutput.writeInts(dictionaryBlock.getRawIds(), dictionaryBlock.getRawIdsOffset(), dictionaryBlock.getPositionCount());
    }

    @Override
    public Block readBlock(BlockEncodingSerde blockEncodingSerde, SliceInput sliceInput)
    {
        // positionCount
        int positionCount = sliceInput.readInt();

        // dictionary
        Block dictionaryBlock = blockEncodingSerde.readBlock(sliceInput);

        // ids
        int[] ids = new int[positionCount];
        sliceInput.readInts(ids);

        if (shouldKeepDictionary(dictionaryBlock, ids)) {
            return DictionaryBlock.create(positionCount, dictionaryBlock, ids);
        }

        // flatten the dictionary
        return dictionaryBlock.copyPositions(ids, 0, ids.length);
    }

    /**
     * Returns true if the dictionary and its ids are smaller than the flattened block, and the
     * flattened block would exceed the default maximum page size.
     */
    private static boolean shouldKeepDictionary(Block dictionary, int[] ids)
    {
        long dictionarySize = dictionary.getSizeInBytes();
        long limit = max(DEFAULT_MAX_PAGE_SIZE_IN_BYTES, dictionarySize + (long) Integer.BYTES * ids.length);

        // no entry is larger than the whole dictionary
        long maxFlattenedSize = dictionarySize * ids.length;
        if (maxFlattenedSize <= EXACT_SIZE_THRESHOLD_IN_BYTES) {
            return maxFlattenedSize / dictionary.getPositionCount() > limit;
        }

        // the average hides a large entry that most positions reference
        long flattenedSize = 0;
        for (int id : ids) {
            flattenedSize += dictionary.getRegionSizeInBytes(id, 1);
            if (flattenedSize > limit) {
                return true;
            }
        }
        return false;
    }

    @Override
    public Optional<Block> replacementBlockForWrite(Block block)
    {
        DictionaryBlock dictionaryBlock = (DictionaryBlock) block;
        // compaction replaces a block with unreferenced entries by a compact one, and a block whose ids are the identity by
        // its dictionary; it returns the block itself when there is nothing to replace
        Block compactBlock = dictionaryBlock.compact();
        if (compactBlock != dictionaryBlock) {
            return Optional.of(compactBlock);
        }
        return Optional.empty();
    }
}
