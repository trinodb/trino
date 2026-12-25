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

import com.google.common.primitives.Ints;
import it.unimi.dsi.fastutil.objects.ObjectArrayList;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static java.lang.Math.addExact;
import static java.lang.Math.clamp;
import static java.lang.Math.max;
import static java.util.Objects.checkIndex;

/**
 * Variation of {@link VariableWidthData} that does not support {@link VariableWidthData#free}. As a result of that
 * limitation, the embedded variable width data pointer only needs to encode the chunk index and chunk offset but not
 * the variable width length. This reduces the number of bytes required in each fixed size record by 4.
 */
public final class AppendOnlyVariableWidthData
{
    private static final int INSTANCE_SIZE = instanceSize(AppendOnlyVariableWidthData.class);

    public static final int MIN_CHUNK_SIZE = 1024;
    public static final int MAX_CHUNK_SIZE = 8 * 1024 * 1024;
    private static final int DOUBLING_CHUNK_THRESHOLD = 512 * 1024;

    public static final int POINTER_SIZE = Integer.BYTES + Integer.BYTES;

    private static final VarHandle INT_HANDLE = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
    private static final byte[] EMPTY_CHUNK = VariableWidthData.EMPTY_CHUNK;

    private final ObjectArrayList<byte[]> chunks = new ObjectArrayList<>();
    private int openChunkOffset;

    private long chunksRetainedSizeInBytes;
    // counted in the retained size only while beforeNewChunk runs
    private long pendingChunkRetainedSizeInBytes;

    private long allocatedBytes;
    private long freeBytes;

    public AppendOnlyVariableWidthData() {}

    public AppendOnlyVariableWidthData(AppendOnlyVariableWidthData other)
    {
        for (byte[] chunk : other.chunks) {
            chunks.add(Arrays.copyOf(chunk, chunk.length));
        }
        this.openChunkOffset = other.openChunkOffset;

        this.chunksRetainedSizeInBytes = other.chunksRetainedSizeInBytes;

        this.allocatedBytes = other.allocatedBytes;
        this.freeBytes = other.freeBytes;
    }

    public long getRetainedSizeBytes()
    {
        return addExact(
                INSTANCE_SIZE,
                addExact(addExact(chunksRetainedSizeInBytes, pendingChunkRetainedSizeInBytes), sizeOf(chunks.elements())));
    }

    public long getFreeBytes()
    {
        return freeBytes;
    }

    public byte[] allocate(byte[] pointer, int pointerOffset, int size)
    {
        return allocate(pointer, pointerOffset, size, () -> {});
    }

    /**
     * Before allocating a chunk, calls {@code beforeNewChunk} while {@link #getRetainedSizeBytes()}
     * counts the chunk. If {@code beforeNewChunk} throws, the chunks and the pointer are unchanged.
     * Adding the chunk can grow the list of chunks, which {@link #getRetainedSizeBytes()} counts
     * only afterward.
     */
    byte[] allocate(byte[] pointer, int pointerOffset, int size, Runnable beforeNewChunk)
    {
        if (size == 0) {
            writePointer(pointer, pointerOffset, 0, 0);
            return EMPTY_CHUNK;
        }

        byte[] openChunk = chunks.isEmpty() ? EMPTY_CHUNK : chunks.getLast();
        if (openChunk.length - openChunkOffset < size) {
            openChunk = addChunk(openChunk, size, beforeNewChunk);
        }

        writePointer(
                pointer,
                pointerOffset,
                chunks.size() - 1,
                openChunkOffset);
        openChunkOffset += size;
        return openChunk;
    }

    /**
     * Allocates a region for each of the first {@code count} sizes, exactly as that many calls to
     * {@link #allocate(byte[], int, int)} would: back to back in the open chunk and the chunks after it, a region never
     * straddling two chunks. Writes the chunk index and offset of region {@code i} to {@code chunkIndexes[i]} and
     * {@code chunkOffsets[i]}; an empty region gets chunk 0 and offset 0.
     */
    public void allocateAll(int[] sizes, int count, int[] chunkIndexes, int[] chunkOffsets)
    {
        byte[] openChunk = chunks.isEmpty() ? EMPTY_CHUNK : chunks.getLast();
        for (int i = 0; i < count; i++) {
            int size = sizes[i];
            checkArgument(size >= 0, "size is negative: %s", size);
            if (size == 0) {
                chunkIndexes[i] = 0;
                chunkOffsets[i] = 0;
                continue;
            }
            if (openChunk.length - openChunkOffset < size) {
                openChunk = addChunk(openChunk, size, () -> {});
            }
            chunkIndexes[i] = chunks.size() - 1;
            chunkOffsets[i] = openChunkOffset;
            openChunkOffset += size;
        }
    }

    private byte[] addChunk(byte[] openChunk, int size, Runnable beforeNewChunk)
    {
        // allocate enough space for 32 values of the current size, or the next chunk size, whichever is larger
        int newSize = Ints.saturatedCast(max(size * 32L, nextChunkSize(openChunk.length)));
        // constrain to be between min and max chunk size
        newSize = clamp(newSize, MIN_CHUNK_SIZE, MAX_CHUNK_SIZE);
        // jumbo rows get a separate allocation
        newSize = max(newSize, size);

        pendingChunkRetainedSizeInBytes = sizeOfByteArray(newSize);
        try {
            beforeNewChunk.run();
        }
        finally {
            pendingChunkRetainedSizeInBytes = 0;
        }

        // record unused space as free bytes
        freeBytes += (openChunk.length - openChunkOffset);
        byte[] newChunk = new byte[newSize];
        chunks.add(newChunk);
        allocatedBytes += newSize;
        chunksRetainedSizeInBytes = addExact(chunksRetainedSizeInBytes, sizeOf(newChunk));
        openChunkOffset = 0;
        return newChunk;
    }

    /**
     * The chunk {@code chunkIndex}; while there is no chunk, every index is an empty chunk.
     */
    public byte[] chunk(int chunkIndex)
    {
        if (chunks.isEmpty()) {
            return EMPTY_CHUNK;
        }
        return chunks.get(chunkIndex);
    }

    public byte[] getChunk(byte[] pointer, int pointerOffset)
    {
        int chunkIndex = getChunkIndex(pointer, pointerOffset);
        if (chunks.isEmpty()) {
            verify(chunkIndex == 0);
            return EMPTY_CHUNK;
        }
        checkIndex(chunkIndex, chunks.size());
        return chunks.get(chunkIndex);
    }

    /**
     * The index of the chunk that allocations go to until it is full. No later allocation goes to an earlier chunk.
     */
    public int openChunkIndex()
    {
        return max(chunks.size() - 1, 0);
    }

    public void freeChunksBefore(int chunkIndex)
    {
        if (chunks.isEmpty()) {
            verify(chunkIndex == 0);
            return;
        }
        checkIndex(chunkIndex, chunks.size());
        // Release any previous chunks until a null chunk is encountered, which means it and any previous
        // batches have already been released
        int releaseIndex = chunkIndex - 1;
        while (releaseIndex >= 0) {
            byte[] releaseChunk = chunks.set(releaseIndex, null);
            if (releaseChunk == null) {
                break;
            }
            chunksRetainedSizeInBytes -= sizeOf(releaseChunk);
            releaseIndex--;
        }
    }

    /**
     * Drops every chunk, so the retained size is that of an empty instance. Pointers written before are no longer
     * valid; allocation starts again from the first chunk.
     */
    public void release()
    {
        chunks.clear();
        chunks.trim();
        openChunkOffset = 0;
        chunksRetainedSizeInBytes = 0;
        allocatedBytes = 0;
        freeBytes = 0;
    }

    // growth factor for each chunk doubles up to 512KB, then increases by 1.5x for each chunk after that
    private static long nextChunkSize(long previousChunkSize)
    {
        if (previousChunkSize < DOUBLING_CHUNK_THRESHOLD) {
            return previousChunkSize * 2;
        }
        return previousChunkSize + (previousChunkSize >> 1);
    }

    private static int getChunkIndex(byte[] pointer, int pointerOffset)
    {
        return (int) INT_HANDLE.get(pointer, pointerOffset);
    }

    public static int getChunkOffset(byte[] pointer, int pointerOffset)
    {
        return (int) INT_HANDLE.get(pointer, pointerOffset + Integer.BYTES);
    }

    public static void writePointer(byte[] pointer, int pointerOffset, int chunkIndex, int chunkOffset)
    {
        INT_HANDLE.set(pointer, pointerOffset, chunkIndex);
        INT_HANDLE.set(pointer, pointerOffset + Integer.BYTES, chunkOffset);
    }
}
