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
package io.trino.parquet.writer.valuewriter;

import java.util.ArrayList;
import java.util.List;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static java.lang.Math.max;
import static java.lang.Math.min;

/**
 * Append-only buffer of dictionary indexes backed by a growing list of slabs. Slabs never move once
 * allocated, so appends never copy existing data. Slab size doubles from {@code INITIAL_SLAB_SIZE}
 * to {@code MAX_SLAB_SIZE} so small writers stay compact while large writers append into long
 * contiguous runs. The hybrid RLE/bit-packed run layout is computed lazily by
 * {@link #estimatedSerializedSize(int)}, scanning each index at most once, so writers that fall
 * back to plain encoding before querying never pay for it.
 * Based on org.apache.parquet.column.values.dictionary.IntList.
 */
final class DictionaryIndexBuffer
{
    private static final int INSTANCE_SIZE = instanceSize(DictionaryIndexBuffer.class);
    private static final int INITIAL_SLAB_SIZE = 1024;
    private static final int MAX_SLAB_SIZE = 16 * 1024;

    // filled slabs in append order; every entry is fully populated
    private final List<int[]> slabs = new ArrayList<>();
    // slab currently being appended to; null until the first value is added
    private int[] currentSlab;
    private int currentSlabOffset;
    private int currentSlabSize = INITIAL_SLAB_SIZE;
    private long slabsRetainedSize;
    private int size;

    // lazy scan cursor for estimatedSerializedSize; estimatedSlabIndex == slabs.size() points into currentSlab
    private int estimatedSlabIndex;
    private int estimatedSlabOffset;

    private int previousValue;
    private int bufferedValues;
    private int repeatCount;
    private int currentBitPackedGroupCount;

    private long bitPackedRuns;
    private long bitPackedGroups;
    private long rleRuns;
    private long rleHeadersSize;

    public void add(int value)
    {
        if (currentSlab == null) {
            currentSlab = new int[currentSlabSize];
            slabsRetainedSize += sizeOfIntArray(currentSlabSize);
        }
        else if (currentSlabOffset == currentSlab.length) {
            slabs.add(currentSlab);
            currentSlabSize = min(currentSlabSize * 2, MAX_SLAB_SIZE);
            currentSlab = new int[currentSlabSize];
            slabsRetainedSize += sizeOfIntArray(currentSlabSize);
            currentSlabOffset = 0;
        }
        currentSlab[currentSlabOffset] = value;
        currentSlabOffset++;
        size++;
    }

    public int size()
    {
        return size;
    }

    public long estimatedSerializedSize(int bitWidth)
    {
        advanceEstimatedSize();

        long estimatedBitPackedRuns = bitPackedRuns;
        long estimatedBitPackedGroups = bitPackedGroups;
        long estimatedRleRuns = rleRuns;
        long estimatedRleHeadersSize = rleHeadersSize;

        if (repeatCount >= 8) {
            estimatedRleRuns++;
            estimatedRleHeadersSize += unsignedVarIntSize(repeatCount << 1);
        }
        else if (bufferedValues > 0) {
            estimatedBitPackedGroups++;
            if (currentBitPackedGroupCount == 0 || currentBitPackedGroupCount >= 63) {
                estimatedBitPackedRuns++;
            }
        }

        // One byte stores the bit width before the hybrid RLE/bit-packed stream.
        return 1 +
                estimatedBitPackedRuns +
                estimatedBitPackedGroups * bitWidth +
                estimatedRleHeadersSize +
                estimatedRleRuns * ((bitWidth + 7) / 8);
    }

    /**
     * Invokes {@code consumer} once per slab, in append order, over the exact populated range.
     */
    public void forEachSegment(SegmentConsumer consumer)
    {
        for (int[] slab : slabs) {
            consumer.accept(slab, 0, slab.length);
        }
        if (currentSlabOffset > 0) {
            consumer.accept(currentSlab, 0, currentSlabOffset);
        }
    }

    public long sizeOf()
    {
        return INSTANCE_SIZE + sizeOfObjectArray(slabs.size()) + slabsRetainedSize;
    }

    private void advanceEstimatedSize()
    {
        int fullSlabCount = slabs.size();
        while (estimatedSlabIndex < fullSlabCount) {
            int[] slab = slabs.get(estimatedSlabIndex);
            updateEstimatedSize(slab, estimatedSlabOffset, slab.length);
            estimatedSlabIndex++;
            estimatedSlabOffset = 0;
        }
        if (estimatedSlabOffset < currentSlabOffset) {
            updateEstimatedSize(currentSlab, estimatedSlabOffset, currentSlabOffset);
            estimatedSlabOffset = currentSlabOffset;
        }
    }

    private void updateEstimatedSize(int[] segment, int offset, int end)
    {
        if (offset >= end) {
            return;
        }

        int previousValue = this.previousValue;
        int bufferedValues = this.bufferedValues;
        int repeatCount = this.repeatCount;
        int currentBitPackedGroupCount = this.currentBitPackedGroupCount;
        long bitPackedRuns = this.bitPackedRuns;
        long bitPackedGroups = this.bitPackedGroups;
        long rleRuns = this.rleRuns;
        long rleHeadersSize = this.rleHeadersSize;

        int position = offset;
        while (position < end) {
            if (bufferedValues == 0 && repeatCount == 0) {
                while (position + 8 <= end) {
                    int firstValue = segment[position];
                    if (firstValue != segment[position + 1]
                            || firstValue != segment[position + 2]
                            || firstValue != segment[position + 3]
                            || firstValue != segment[position + 4]
                            || firstValue != segment[position + 5]
                            || firstValue != segment[position + 6]
                            || firstValue != segment[position + 7]) {
                        // Starting from an aligned empty group, any non-uniform 8-value block must emit one bit-packed group
                        if (currentBitPackedGroupCount == 0 || currentBitPackedGroupCount >= 63) {
                            bitPackedRuns++;
                            currentBitPackedGroupCount = 1;
                        }
                        else {
                            currentBitPackedGroupCount++;
                        }
                        bitPackedGroups++;
                        position += 8;
                        continue;
                    }

                    // All 8 values match firstValue, so this starts an RLE run; consume the rest of the run in this slab
                    previousValue = firstValue;
                    // 7 mirrors the per-value path's state after eight repeats (the eighth isn't buffered)
                    bufferedValues = 7;
                    int runEnd = position + 8;
                    while (runEnd < end && segment[runEnd] == firstValue) {
                        runEnd++;
                    }
                    repeatCount = runEnd - position;
                    position = runEnd;
                    break;
                }
                if (position >= end) {
                    break;
                }
            }

            if (repeatCount >= 8) {
                int runEnd = position;
                while (runEnd < end && segment[runEnd] == previousValue) {
                    runEnd++;
                }
                repeatCount += runEnd - position;
                position = runEnd;
                if (position >= end) {
                    break;
                }
                currentBitPackedGroupCount = 0;
                rleRuns++;
                rleHeadersSize += unsignedVarIntSize(repeatCount << 1);
                repeatCount = 0;
                bufferedValues = 0;
                continue;
            }

            int value = segment[position++];
            if (value == previousValue) {
                repeatCount++;
                if (repeatCount >= 8) {
                    continue;
                }
            }
            else {
                previousValue = value;
                repeatCount = 1;
            }

            bufferedValues++;
            if (bufferedValues == 8) {
                if (currentBitPackedGroupCount == 0 || currentBitPackedGroupCount >= 63) {
                    bitPackedRuns++;
                    currentBitPackedGroupCount = 1;
                }
                else {
                    currentBitPackedGroupCount++;
                }
                bitPackedGroups++;
                bufferedValues = 0;
                repeatCount = 0;
            }
        }

        this.previousValue = previousValue;
        this.bufferedValues = bufferedValues;
        this.repeatCount = repeatCount;
        this.currentBitPackedGroupCount = currentBitPackedGroupCount;
        this.bitPackedRuns = bitPackedRuns;
        this.bitPackedGroups = bitPackedGroups;
        this.rleRuns = rleRuns;
        this.rleHeadersSize = rleHeadersSize;
    }

    private static int unsignedVarIntSize(int value)
    {
        int bitLength = Integer.SIZE - Integer.numberOfLeadingZeros(value);
        return max(1, (bitLength + 6) / 7);
    }

    public interface SegmentConsumer
    {
        // consumes a contiguous run of length elements starting at offset within segment
        void accept(int[] segment, int offset, int length);
    }
}
