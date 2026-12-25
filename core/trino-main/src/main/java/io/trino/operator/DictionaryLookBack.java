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

import java.util.Arrays;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.operator.FlatHash.sumExact;

final class DictionaryLookBack
{
    private static final int INSTANCE_SIZE = instanceSize(DictionaryLookBack.class);

    private final Block dictionary;
    private final int[] processed;

    public DictionaryLookBack(Block dictionary)
    {
        this.dictionary = dictionary;
        this.processed = new int[dictionary.getPositionCount()];
        Arrays.fill(processed, -1);
    }

    private DictionaryLookBack(DictionaryLookBack other)
    {
        dictionary = other.dictionary;
        processed = Arrays.copyOf(other.processed, other.processed.length);
    }

    public Block getDictionary()
    {
        return dictionary;
    }

    /**
     * Returns the group id of each dictionary entry, or -1 for an entry that is not processed, in the array that
     * {@link #setProcessed} writes to.
     */
    public int[] getRawGroupIds()
    {
        return processed;
    }

    public int getGroupId(int position)
    {
        return processed[position];
    }

    public boolean isProcessed(int position)
    {
        return processed[position] != -1;
    }

    public void setProcessed(int position, int groupId)
    {
        processed[position] = groupId;
    }

    public long getRetainedSizeInBytes()
    {
        return sumExact(
                INSTANCE_SIZE,
                sizeOf(processed),
                dictionary.getRetainedSizeInBytes());
    }

    public DictionaryLookBack copy()
    {
        return new DictionaryLookBack(this);
    }
}
