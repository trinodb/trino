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
package io.trino.operator;

import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;

import java.util.Arrays;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.operator.FlatHash.sumExact;
import static java.lang.Math.multiplyExact;

/**
 * The group ids of the combinations of dictionary entries seen in the key channels, for later pages with the same dictionaries.
 */
final class DictionaryCombinationLookBack
{
    private static final int INSTANCE_SIZE = instanceSize(DictionaryCombinationLookBack.class);

    // The dictionary of each channel. A run-length encoded channel is a dictionary with its value as the only entry.
    private final Block[] dictionaries;
    private final int[] groupIds;

    public DictionaryCombinationLookBack(Block[] blocks)
    {
        dictionaries = new Block[blocks.length];
        int combinationCount = 1;
        for (int channel = 0; channel < blocks.length; channel++) {
            dictionaries[channel] = getDictionary(blocks[channel]);
            combinationCount = multiplyExact(combinationCount, dictionaries[channel].getPositionCount());
        }
        groupIds = new int[combinationCount];
        Arrays.fill(groupIds, -1);
    }

    private DictionaryCombinationLookBack(DictionaryCombinationLookBack other)
    {
        dictionaries = other.dictionaries;
        groupIds = Arrays.copyOf(other.groupIds, other.groupIds.length);
    }

    public boolean hasSameDictionaries(Block[] blocks)
    {
        for (int channel = 0; channel < dictionaries.length; channel++) {
            if (dictionaries[channel] != getDictionary(blocks[channel])) {
                return false;
            }
        }
        return true;
    }

    /**
     * Direct access to the group id of each combination, or -1 while it is not known, for hot loops that read and fill it.
     */
    public int[] getRawGroupIds()
    {
        return groupIds;
    }

    public long getDictionariesRetainedSizeInBytes()
    {
        long size = 0;
        for (Block dictionary : dictionaries) {
            size += dictionary.getRetainedSizeInBytes();
        }
        return size;
    }

    public long getRetainedSizeInBytes()
    {
        return sumExact(
                INSTANCE_SIZE,
                sizeOf(dictionaries),
                sizeOf(groupIds),
                getDictionariesRetainedSizeInBytes());
    }

    public DictionaryCombinationLookBack copy()
    {
        return new DictionaryCombinationLookBack(this);
    }

    private static Block getDictionary(Block block)
    {
        return switch (block) {
            case DictionaryBlock dictionaryBlock -> dictionaryBlock.getDictionary();
            case RunLengthEncodedBlock rleBlock -> rleBlock.getValue();
            case ValueBlock _ -> throw new IllegalArgumentException("Unexpected block: " + block.getClass().getName());
        };
    }
}
