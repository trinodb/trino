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
package io.trino.array;

import io.airlift.slice.SizeOf;
import io.airlift.slice.Slice;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.airlift.slice.Slices.wrappedBuffer;
import static java.lang.Math.min;

public final class SliceBigArray
        extends CompactableBigArray<Slice>
{
    private static final int INSTANCE_SIZE = instanceSize(SliceBigArray.class);
    private static final int SLICE_INSTANCE_SIZE = instanceSize(Slice.class);

    public SliceBigArray()
    {
        this(null);
    }

    public SliceBigArray(Slice slice)
    {
        super(slice);
    }

    /**
     * Returns the size of this big array in bytes.
     */
    public long sizeOf()
    {
        return INSTANCE_SIZE + retainedSize();
    }

    /**
     * Returns the element of this big array at specified index.
     * The returned slice may be a copy of the slice that was set, with the same content.
     *
     * @param index a position in this big array.
     * @return the element of this big array at the specified position.
     */
    public Slice get(long index)
    {
        return array.get(index);
    }

    /**
     * Sets the element of this big array at specified index.
     *
     * @param index a position in this big array.
     */
    public void set(long index, Slice value)
    {
        Slice oldValue = array.getAndSet(index, value);
        updateRetainedSize(oldValue, value);
        sizeOfCopies += sizeOfCopy(value) - sizeOfCopy(oldValue);
        recordUpdate(index);
    }

    @Override
    boolean hasCompactableValues()
    {
        return sizeOfCopies > 0;
    }

    @Override
    long compactableSize()
    {
        return sizeOfValues;
    }

    @Override
    long passThreshold()
    {
        return 2 * sizeOfCopies;
    }

    @Override
    long copyBudget()
    {
        return min(sizeOfCopies, MAX_COPY_SIZE);
    }

    @Override
    byte[] backing(Slice value)
    {
        // An exact or empty view always keeps its backing. Its reference count also
        // prevents moving shorter views of that same array.
        if (value == null || value.length() == 0 || value.length() == value.byteArray().length) {
            return null;
        }
        return value.byteArray();
    }

    @Override
    byte[] indexBacking(Slice value)
    {
        byte[] backing = backing(value);
        if (backing == null || !isWorthCompacting(sizeOfCopy(value), SizeOf.sizeOf(backing))) {
            return null;
        }
        return backing;
    }

    @Override
    long compactBucket(BucketIndex index, Object lastBacking, long remaining)
    {
        byte[] backing = null;
        long bytes = 0;
        int sliceCount = 0;

        // Re-validate the whole chain: a position may have changed since the index
        // was built, or a second backing may have hashed to the same bucket.
        for (int entry = index.firstEntry(); entry >= 0; entry = index.nextEntry(entry)) {
            Slice value = array.get(index.position(entry));
            byte[] valueBacking = backing(value);
            if (valueBacking == null) {
                continue;
            }
            if (valueBacking != backing) {
                if (valueBacking == lastBacking || !index.hashesToCurrentBucket(valueBacking)) {
                    continue;
                }
                if (backing != null) {
                    return 0;
                }
                backing = valueBacking;
            }
            // Leave shared Slice instances alone so copying does not add keys to trackedObjects.
            if (trackedObjects.referenceCount(value) != 1) {
                return 0;
            }
            bytes += value.length();
            if (bytes > MAX_COPY_SIZE) {
                return 0;
            }
            sliceCount++;
        }
        // A replacement, window overflow, or identity collision can leave references outside
        // this bucket. compactSlices removes one key before adding each replacement key, so
        // trackedObjects drops by at most 1 key below its starting size.
        if (backing == null || trackedObjects.referenceCount(backing) != sliceCount || !trackedObjects.canReplaceWithoutResizing(1)) {
            return 0;
        }

        long copySize = sizeOfByteArray((int) bytes) + (long) sliceCount * SLICE_INSTANCE_SIZE;
        if (copySize > MAX_COPY_SIZE || !isWorthCompacting(copySize, SizeOf.sizeOf(backing))) {
            return 0;
        }
        if (copySize > remaining) {
            return copySize;
        }

        compactSlices(index, backing, sliceCount, (int) bytes);
        return copySize;
    }

    private void compactSlices(BucketIndex index, byte[] backing, int sliceCount, int totalBytes)
    {
        // Keep one backing per compacted bucket and remove old keys before adding new ones
        // so trackedObjects never grows during compaction.
        byte[] buffer = new byte[totalBytes];
        if (trackedObjects.addAndGet(backing, -sliceCount) == 0) {
            sizeOfValues -= SizeOf.sizeOf(backing);
        }
        if (trackedObjects.addAndGet(buffer, sliceCount) == sliceCount) {
            sizeOfValues += SizeOf.sizeOf(buffer);
        }

        int offset = 0;
        for (int entry = index.firstEntry(); entry >= 0; entry = index.nextEntry(entry)) {
            long position = index.position(entry);
            Slice value = array.get(position);
            if (backing(value) == backing) {
                int length = value.length();
                value.getBytes(0, buffer, offset, length);
                Slice copy = wrappedBuffer(buffer, offset, length);
                array.set(position, copy);
                if (trackedObjects.decrementAndGet(value) == 0) {
                    sizeOfValues -= SLICE_INSTANCE_SIZE;
                }
                if (trackedObjects.incrementAndGet(copy) == 1) {
                    sizeOfValues += SLICE_INSTANCE_SIZE;
                }
                offset += length;
            }
        }
    }

    private static boolean isWorthCompacting(long copySize, long backingSize)
    {
        return 2 * copySize < backingSize;
    }

    private static long sizeOfCopy(Slice value)
    {
        if (value == null) {
            return 0;
        }
        return SLICE_INSTANCE_SIZE + sizeOfByteArray(value.length());
    }

    private void updateRetainedSize(Slice oldValue, Slice newValue)
    {
        if (oldValue != null) {
            int baseReferenceCount = trackedObjects.decrementAndGet(oldValue.byteArray());
            int sliceReferenceCount = trackedObjects.decrementAndGet(oldValue);
            if (baseReferenceCount == 0) {
                // it is the last referenced base
                sizeOfValues -= oldValue.getRetainedSize();
            }
            else if (sliceReferenceCount == 0) {
                // it is the last referenced slice
                sizeOfValues -= SLICE_INSTANCE_SIZE;
            }
        }
        if (newValue != null) {
            int baseReferenceCount = trackedObjects.incrementAndGet(newValue.byteArray());
            int sliceReferenceCount = trackedObjects.incrementAndGet(newValue);
            if (baseReferenceCount == 1) {
                // it is the first referenced base
                sizeOfValues += newValue.getRetainedSize();
            }
            else if (sliceReferenceCount == 1) {
                // it is the first referenced slice
                sizeOfValues += SLICE_INSTANCE_SIZE;
            }
        }
    }
}
