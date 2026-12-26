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

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static java.lang.Math.addExact;
import static java.lang.Math.clamp;
import static java.lang.Math.max;
import static java.util.Objects.checkIndex;
import static java.util.Objects.requireNonNull;

/**
 * Variation of {@link VariableWidthData} that does not support {@link VariableWidthData#free}. As a result of that
 * limitation, the embedded variable width data pointer only needs to encode the chunk index and chunk offset but not
 * the variable width length. This reduces the number of bytes required in each fixed size record by 4.
 * <p>
 * An instance created with a max chunk size of at most {@code 2^19} bytes can also hand out a 4-byte packed pointer,
 * {@code chunkIndex << 19 | chunkOffset}, through {@link #allocatePacked}, for up to {@link #maxPackedChunks()}
 * chunks. A value larger than the max chunk size gets a chunk of its own starting at offset 0. Pointers are relative
 * to the instance, so chunks can be written out raw and adopted again with {@link #fromChunks}.
 */
public final class AppendOnlyVariableWidthData
{
    private static final int INSTANCE_SIZE = instanceSize(AppendOnlyVariableWidthData.class);

    public static final int MIN_CHUNK_SIZE = 1024;
    public static final int MAX_CHUNK_SIZE = 8 * 1024 * 1024;
    private static final int DOUBLING_CHUNK_THRESHOLD = 512 * 1024;
    // the chunk array starts at this many entries and grows by 1.5x
    private static final int INITIAL_CHUNKS_LENGTH = 10;

    public static final int POINTER_SIZE = Integer.BYTES + Integer.BYTES;

    public static final int PACKED_POINTER_SIZE = Integer.BYTES;
    public static final int PACKED_OFFSET_BITS = 19;
    private static final int PACKED_OFFSET_MASK = (1 << PACKED_OFFSET_BITS) - 1;
    public static final int MAX_PACKED_CHUNKS = 1 << (Integer.SIZE - PACKED_OFFSET_BITS);

    private static final VarHandle INT_HANDLE = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
    private static final byte[] EMPTY_CHUNK = VariableWidthData.EMPTY_CHUNK;
    private static final byte[][] EMPTY_CHUNKS = new byte[0][];

    private final int maxChunkSize;
    // 0 when packed pointers are not supported
    private final int maxPackedChunks;

    private byte[][] chunks = EMPTY_CHUNKS;
    private int chunkCount;
    private int openChunkOffset;

    private long chunksRetainedSizeInBytes;
    // counted in the retained size only while beforeNewChunk runs
    private long pendingChunkRetainedSizeInBytes;

    private long freeBytes;

    public AppendOnlyVariableWidthData()
    {
        this.maxChunkSize = MAX_CHUNK_SIZE;
        this.maxPackedChunks = 0;
    }

    /**
     * An instance whose chunks hold at most {@code maxChunkSize} bytes, unless a single value is larger, and that hands
     * out packed pointers for its first {@code maxPackedChunks} chunks.
     */
    public AppendOnlyVariableWidthData(int maxChunkSize, int maxPackedChunks)
    {
        checkArgument(maxChunkSize >= MIN_CHUNK_SIZE && maxChunkSize <= (1 << PACKED_OFFSET_BITS), "maxChunkSize (%s) out of range [%s, %s]", maxChunkSize, MIN_CHUNK_SIZE, 1 << PACKED_OFFSET_BITS);
        checkArgument(maxPackedChunks >= 1 && maxPackedChunks <= MAX_PACKED_CHUNKS, "maxPackedChunks (%s) out of range [1, %s]", maxPackedChunks, MAX_PACKED_CHUNKS);
        this.maxChunkSize = maxChunkSize;
        this.maxPackedChunks = maxPackedChunks;
    }

    public AppendOnlyVariableWidthData(AppendOnlyVariableWidthData other)
    {
        this.maxChunkSize = other.maxChunkSize;
        this.maxPackedChunks = other.maxPackedChunks;
        this.chunks = other.chunks.length == 0 ? EMPTY_CHUNKS : new byte[other.chunks.length][];
        for (int i = 0; i < other.chunkCount; i++) {
            chunks[i] = Arrays.copyOf(other.chunks[i], other.chunks[i].length);
        }
        this.chunkCount = other.chunkCount;
        this.openChunkOffset = other.openChunkOffset;

        this.chunksRetainedSizeInBytes = other.chunksRetainedSizeInBytes;

        this.freeBytes = other.freeBytes;
    }

    /**
     * Adopts chunks the caller materialized, for example reloaded from a spill; {@code openChunkOffset} is the used
     * length of the last chunk.
     */
    public static AppendOnlyVariableWidthData fromChunks(byte[][] chunks, int openChunkOffset, int maxChunkSize, int maxPackedChunks)
    {
        requireNonNull(chunks, "chunks is null");
        checkArgument(openChunkOffset >= 0, "openChunkOffset is negative: %s", openChunkOffset);
        AppendOnlyVariableWidthData data = new AppendOnlyVariableWidthData(maxChunkSize, maxPackedChunks);
        long chunksRetainedSizeInBytes = 0;
        for (byte[] chunk : chunks) {
            requireNonNull(chunk, "chunk is null");
            chunksRetainedSizeInBytes = addExact(chunksRetainedSizeInBytes, sizeOfByteArray(chunk.length));
        }
        int openChunkLength = chunks.length == 0 ? 0 : chunks[chunks.length - 1].length;
        checkArgument(openChunkOffset <= openChunkLength, "openChunkOffset %s exceeds the last chunk length %s", openChunkOffset, openChunkLength);
        data.chunks = chunks.length == 0 ? EMPTY_CHUNKS : chunks;
        data.chunkCount = chunks.length;
        data.openChunkOffset = openChunkOffset;
        data.chunksRetainedSizeInBytes = chunksRetainedSizeInBytes;
        return data;
    }

    public long getRetainedSizeBytes()
    {
        return addExact(
                INSTANCE_SIZE,
                addExact(addExact(chunksRetainedSizeInBytes, pendingChunkRetainedSizeInBytes), sizeOf(chunks)));
    }

    public long getFreeBytes()
    {
        return freeBytes;
    }

    public int chunkCount()
    {
        return chunkCount;
    }

    /**
     * Direct access to the chunk array; entries past {@link #chunkCount()} are unused. It is replaced when a chunk is
     * added.
     */
    public byte[][] chunks()
    {
        return chunks;
    }

    /**
     * Bytes of chunk {@code chunkIndex} that may hold values: all of a closed chunk, the written prefix of the last.
     */
    public int usedBytes(int chunkIndex)
    {
        checkIndex(chunkIndex, chunkCount);
        if (chunkIndex == chunkCount - 1) {
            return openChunkOffset;
        }
        return chunks[chunkIndex].length;
    }

    public int openChunkOffset()
    {
        return openChunkOffset;
    }

    public int maxPackedChunks()
    {
        return maxPackedChunks;
    }

    /**
     * Whether every chunk can be addressed by a packed pointer.
     */
    public boolean fitsPackedPointer()
    {
        return chunkCount <= maxPackedChunks;
    }

    public byte[] allocate(byte[] pointer, int pointerOffset, int size)
    {
        return allocate(pointer, pointerOffset, size, () -> {});
    }

    /**
     * Before adding a chunk, calls {@code beforeNewChunk} while {@link #getRetainedSizeBytes()}
     * counts the chunk. If {@code beforeNewChunk} throws, nothing changes. Adding the chunk can
     * grow the chunk array, which {@link #getRetainedSizeBytes()} counts only afterward.
     */
    byte[] allocate(byte[] pointer, int pointerOffset, int size, Runnable beforeNewChunk)
    {
        if (size == 0) {
            writePointer(pointer, pointerOffset, 0, 0);
            return EMPTY_CHUNK;
        }

        byte[] openChunk = chunkCount == 0 ? EMPTY_CHUNK : chunks[chunkCount - 1];
        if (openChunk.length - openChunkOffset < size) {
            openChunk = addChunk(openChunk, newChunkSize(openChunk.length, size), beforeNewChunk);
        }

        writePointer(
                pointer,
                pointerOffset,
                chunkCount - 1,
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
        byte[] openChunk = chunkCount == 0 ? EMPTY_CHUNK : chunks[chunkCount - 1];
        for (int i = 0; i < count; i++) {
            int size = sizes[i];
            checkArgument(size >= 0, "size is negative: %s", size);
            if (size == 0) {
                chunkIndexes[i] = 0;
                chunkOffsets[i] = 0;
                continue;
            }
            if (openChunk.length - openChunkOffset < size) {
                openChunk = addChunk(openChunk, newChunkSize(openChunk.length, size), () -> {});
            }
            chunkIndexes[i] = chunkCount - 1;
            chunkOffsets[i] = openChunkOffset;
            openChunkOffset += size;
        }
    }

    /**
     * Allocates {@code size} bytes within one chunk and returns their packed pointer, which {@link #packedChunkIndex}
     * and {@link #packedOffset} decode; an empty region gets pointer 0. Fails, changing nothing, if the region would
     * need a chunk past {@link #maxPackedChunks()}.
     */
    public int allocatePacked(int size)
    {
        ensureSpace(size, true);
        if (size == 0) {
            return 0;
        }
        int pointer = ((chunkCount - 1) << PACKED_OFFSET_BITS) | openChunkOffset;
        openChunkOffset += size;
        return pointer;
    }

    /**
     * Returns the open chunk after making sure it has {@code size} free bytes at {@link #openChunkOffset()}, adding a
     * chunk if it has not; an empty region gets an empty chunk. With {@code packed}, fails, changing nothing, if the
     * chunk would be past {@link #maxPackedChunks()}. A caller writing values into the chunk itself, rather than through
     * an allocate method, commits them with {@link #advanceOpenChunk}.
     */
    public byte[] ensureSpace(int size, boolean packed)
    {
        checkArgument(size >= 0, "size is negative: %s", size);
        if (size == 0) {
            return EMPTY_CHUNK;
        }
        byte[] openChunk = chunkCount == 0 ? EMPTY_CHUNK : chunks[chunkCount - 1];
        if (openChunk.length - openChunkOffset >= size) {
            checkState(!packed || chunkCount <= maxPackedChunks, "packed variable width data exceeds %s chunks", maxPackedChunks);
            return openChunk;
        }
        checkState(!packed || chunkCount < maxPackedChunks, "packed variable width data exceeds %s chunks", maxPackedChunks);
        return addChunk(openChunk, newChunkSize(openChunk.length, size), () -> {});
    }

    /**
     * Moves the open chunk offset to {@code newOffset}, past values the caller wrote into the chunk
     * {@link #ensureSpace} returned.
     */
    public void advanceOpenChunk(int newOffset)
    {
        int openChunkLength = chunkCount == 0 ? 0 : chunks[chunkCount - 1].length;
        checkArgument(newOffset >= openChunkOffset && newOffset <= openChunkLength, "newOffset %s out of range [%s, %s]", newOffset, openChunkOffset, openChunkLength);
        openChunkOffset = newOffset;
    }

    /**
     * Starts the first chunk at {@code firstChunkSize} bytes, as {@link #planAppend} sized it. Does nothing when there
     * is a chunk or the size is 0.
     */
    public void startFirstChunk(int firstChunkSize)
    {
        if (chunkCount == 0 && firstChunkSize > 0) {
            addChunk(EMPTY_CHUNK, firstChunkSize, () -> {});
        }
    }

    /**
     * What appending {@code baseSize + sizes[i]} for {@code i in [0, count)} one by one costs, after
     * {@link #startFirstChunk} with {@link AppendPlan#firstChunkSize()}: the peak bytes added to
     * {@link #getRetainedSizeBytes()}, whether every value has a packed pointer, and, when there is no chunk yet, a first
     * chunk large enough for the values before the first one that would take it past the max chunk size, so a first
     * batch takes about its own size rather than a run of doubling chunks. Changes nothing.
     */
    public AppendPlan planAppend(int[] sizes, int baseSize, int count)
    {
        checkArgument(baseSize >= 0, "baseSize is negative: %s", baseSize);
        int firstChunkSize = chunkCount == 0 ? firstChunkSize(sizes, baseSize, count) : 0;
        int plannedChunkCount = chunkCount;
        int plannedChunksLength = chunks.length;
        int plannedChunkLength = chunkCount == 0 ? 0 : chunks[chunkCount - 1].length;
        int plannedOffset = openChunkOffset;
        long currentBytes = 0;
        long peakBytes = 0;
        boolean fitsPacked = fitsPackedPointer();
        for (int i = 0; i < count; i++) {
            int size = addExact(baseSize, sizes[i]);
            checkArgument(size >= 0, "size is negative: %s", size);
            if (size == 0 || plannedChunkLength - plannedOffset >= size) {
                plannedOffset += size;
                continue;
            }
            fitsPacked &= plannedChunkCount < maxPackedChunks;
            int newSize = plannedChunkCount == 0 ? firstChunkSize : newChunkSize(plannedChunkLength, size);
            long allocatedBytes = sizeOfByteArray(newSize);
            long releasedBytes = 0;
            if (plannedChunkCount == plannedChunksLength) {
                int newChunksLength = grownChunksLength(plannedChunksLength);
                allocatedBytes = addExact(allocatedBytes, sizeOfObjectArray(newChunksLength));
                releasedBytes = sizeOfObjectArray(plannedChunksLength);
                plannedChunksLength = newChunksLength;
            }
            peakBytes = max(peakBytes, addExact(currentBytes, allocatedBytes));
            currentBytes = addExact(currentBytes, allocatedBytes) - releasedBytes;
            plannedChunkLength = newSize;
            plannedChunkCount++;
            plannedOffset = size;
        }
        return new AppendPlan(peakBytes, fitsPacked, firstChunkSize);
    }

    public record AppendPlan(long peakAdditionalBytes, boolean fitsPacked, int firstChunkSize) {}

    /**
     * Size of the chunk {@link #startFirstChunk} starts for a batch: what the first value would start, grown to hold the
     * values before the first one that would take the total past the max chunk size; 0 when every size is 0. Values are
     * appended in order, so none from that one on can land in the first chunk, and sizing for them would strand it.
     */
    private int firstChunkSize(int[] sizes, int baseSize, int count)
    {
        int firstSize = 0;
        long totalSize = 0;
        boolean full = false;
        for (int i = 0; i < count; i++) {
            int size = addExact(baseSize, sizes[i]);
            checkArgument(size >= 0, "size is negative: %s", size);
            if (firstSize == 0) {
                firstSize = size;
            }
            full |= totalSize + size > maxChunkSize;
            if (!full) {
                totalSize += size;
            }
        }
        if (firstSize == 0) {
            return 0;
        }
        return max(newChunkSize(0, firstSize), clamp(totalSize, MIN_CHUNK_SIZE, maxChunkSize));
    }

    private byte[] addChunk(byte[] openChunk, int newSize, Runnable beforeNewChunk)
    {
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
        if (chunkCount == chunks.length) {
            chunks = Arrays.copyOf(chunks, grownChunksLength(chunks.length));
        }
        chunks[chunkCount++] = newChunk;
        chunksRetainedSizeInBytes = addExact(chunksRetainedSizeInBytes, sizeOf(newChunk));
        openChunkOffset = 0;
        return newChunk;
    }

    private int newChunkSize(int openChunkLength, int size)
    {
        // allocate enough space for 32 values of the current size, or the next chunk size, whichever is larger
        int newSize = Ints.saturatedCast(max(size * 32L, nextChunkSize(openChunkLength)));
        // constrain to be between min and max chunk size
        newSize = clamp(newSize, MIN_CHUNK_SIZE, maxChunkSize);
        // jumbo rows get a separate allocation
        return max(newSize, size);
    }

    private static int grownChunksLength(int length)
    {
        if (length == 0) {
            return INITIAL_CHUNKS_LENGTH;
        }
        return length + max(1, length >> 1);
    }

    /**
     * The chunk {@code chunkIndex}; while there is no chunk, every index is an empty chunk.
     */
    public byte[] chunk(int chunkIndex)
    {
        if (chunkCount == 0) {
            return EMPTY_CHUNK;
        }
        return chunks[chunkIndex];
    }

    public byte[] getChunk(byte[] pointer, int pointerOffset)
    {
        int chunkIndex = getChunkIndex(pointer, pointerOffset);
        if (chunkCount == 0) {
            verify(chunkIndex == 0);
            return EMPTY_CHUNK;
        }
        checkIndex(chunkIndex, chunkCount);
        return chunks[chunkIndex];
    }

    public void freeChunksBefore(byte[] pointer, int pointerOffset)
    {
        int chunkIndex = getChunkIndex(pointer, pointerOffset);
        if (chunkCount == 0) {
            verify(chunkIndex == 0);
            return;
        }
        checkIndex(chunkIndex, chunkCount);
        // Release any previous chunks until a null chunk is encountered, which means it and any previous
        // batches have already been released
        int releaseIndex = chunkIndex - 1;
        while (releaseIndex >= 0) {
            byte[] releaseChunk = chunks[releaseIndex];
            if (releaseChunk == null) {
                break;
            }
            chunks[releaseIndex] = null;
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
        chunks = EMPTY_CHUNKS;
        chunkCount = 0;
        openChunkOffset = 0;
        chunksRetainedSizeInBytes = 0;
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

    public static int getChunkIndex(byte[] pointer, int pointerOffset)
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

    public static int packedChunkIndex(int packedPointer)
    {
        return packedPointer >>> PACKED_OFFSET_BITS;
    }

    public static int packedOffset(int packedPointer)
    {
        return packedPointer & PACKED_OFFSET_MASK;
    }
}
