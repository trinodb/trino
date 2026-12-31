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
package io.trino.operator.output;

import com.google.common.annotations.VisibleForTesting;
import io.trino.spi.block.ValueBlock;
import it.unimi.dsi.fastutil.ints.IntArrays;
import it.unimi.dsi.fastutil.longs.LongArrays;

import java.util.Arrays;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static java.lang.Math.min;

/**
 * Scratch for sealing a dictionary run into a local dictionary, reused across runs and grown to the largest source
 * dictionary seen. A {@link PagePartitioner} owns it and passes it to each seal; appenders never keep it, because pooled
 * partitioners swap page builders when they merge.
 */
final class DictionarySealScratch
{
    private static final int INSTANCE_SIZE = instanceSize(DictionarySealScratch.class);

    // Each run marks the entries it references with consecutive values from its first mark, which is above every mark of
    // earlier runs, so source entry s is referenced by the current run when marks[s] >= firstMark, and is then its new
    // entry marks[s] - firstMark.
    private int[] marks = IntArrays.EMPTY_ARRAY;
    private int nextMark;

    // the source entries the current run references, in first reference order, and the size of each
    private int[] newEntries = IntArrays.EMPTY_ARRAY;
    private long[] newEntrySizes = LongArrays.EMPTY_ARRAY;
    private int newEntryCount;
    private long newEntriesSizeInBytes;
    private long flattenedSizeInBytes;

    public DictionarySealScratch()
    {
        this(1);
    }

    @VisibleForTesting
    DictionarySealScratch(int nextMark)
    {
        checkArgument(nextMark > 0, "nextMark must be positive: %s", nextMark);
        this.nextMark = nextMark;
    }

    /**
     * Numbers the entries of {@code dictionary} that the {@code length} {@code ids} starting at {@code offset} reference
     * from {@code firstLocalId} on, in first reference order, and replaces each of those ids with its local id. Afterward,
     * this scratch describes the referenced entries and the flattened size of the run.
     */
    public void assignLocalIds(ValueBlock dictionary, int[] ids, int offset, int length, int firstLocalId)
    {
        int dictionarySize = dictionary.getPositionCount();
        if (marks.length < dictionarySize) {
            // the new marks are 0, below any first mark
            marks = new int[dictionarySize];
        }
        int maxNewEntryCount = min(length, dictionarySize);
        if (nextMark > Integer.MAX_VALUE - maxNewEntryCount) {
            // the marks of this run could overflow, so unmark every entry and start over
            Arrays.fill(marks, 0);
            nextMark = 1;
        }
        if (newEntries.length < maxNewEntryCount) {
            newEntries = new int[maxNewEntryCount];
            newEntrySizes = new long[maxNewEntryCount];
        }

        int[] marks = this.marks;
        int[] newEntries = this.newEntries;
        long[] newEntrySizes = this.newEntrySizes;
        int firstMark = nextMark;
        int newEntryCount = 0;
        long newEntriesSizeInBytes = 0;
        long flattenedSizeInBytes = 0;
        for (int i = offset; i < offset + length; i++) {
            int id = ids[i];
            int newEntry = marks[id] - firstMark;
            if (newEntry < 0) {
                newEntry = newEntryCount++;
                marks[id] = firstMark + newEntry;
                newEntries[newEntry] = id;
                long entrySizeInBytes = dictionary.getRegionSizeInBytes(id, 1);
                newEntrySizes[newEntry] = entrySizeInBytes;
                newEntriesSizeInBytes += entrySizeInBytes;
            }
            ids[i] = firstLocalId + newEntry;
            flattenedSizeInBytes += newEntrySizes[newEntry];
        }
        nextMark = firstMark + newEntryCount;
        this.newEntryCount = newEntryCount;
        this.newEntriesSizeInBytes = newEntriesSizeInBytes;
        this.flattenedSizeInBytes = flattenedSizeInBytes;
    }

    /**
     * The referenced source entries in local id order; the first {@link #newEntryCount()} are valid.
     */
    public int[] newEntries()
    {
        return newEntries;
    }

    public int newEntryCount()
    {
        return newEntryCount;
    }

    public long newEntriesSizeInBytes()
    {
        return newEntriesSizeInBytes;
    }

    /**
     * The size of the run once each id is replaced by the entry it references.
     */
    public long flattenedSizeInBytes()
    {
        return flattenedSizeInBytes;
    }

    public long getRetainedSizeInBytes()
    {
        return INSTANCE_SIZE + sizeOf(marks) + sizeOf(newEntries) + sizeOf(newEntrySizes);
    }
}
