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
package io.trino.parquet.reader;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.BasicSliceInput;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.parquet.ChunkReader;
import io.trino.parquet.ParquetReaderOptions;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.Collection;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static java.lang.Math.max;
import static java.util.Objects.checkFromToIndex;
import static java.util.Objects.requireNonNull;

/**
 * A single continuous {@link InputStream} over multiple {@link Slice}s read on demand using given collection of {@link ChunkReader}s.
 * It is used to read parquet column chunk in limited (small) byte chunks (8MB by default, controlled by {@link ParquetReaderOptions#getMaxBufferSize()}).
 * Column chunks consist of multiple pages.
 * This abstraction is used because the page size is unknown until the page header is read
 * and page header and page data can be split between two or more byte chunks.
 */
public final class ChunkedInputStream
        extends InputStream
{
    private static final long NO_PREFETCH = Long.MAX_VALUE;

    private final List<ChunkReader> chunks;
    // Index of the chunk after the current one
    private int nextChunk;
    private ChunkReader currentChunkReader;
    // current is explicitly initialized to EMPTY_SLICE as this field is set to null when the stream is closed
    private BasicSliceInput current = EMPTY_SLICE.getInput();

    // Cleared when a prefetched chunk is skipped, as more of them would probably be skipped too
    private boolean prefetchNextRead;
    // Position in the current chunk from which on a page read starts the prefetch of the next read, NO_PREFETCH when there is nothing to start
    private long prefetchPosition = NO_PREFETCH;
    // The first read returns more than one chunk when small ranges are read together, such as a dictionary and the pages after it
    private long firstReadOffset = -1;
    // Index of the first chunk that is not read together with the current one
    private int nextRead;
    private int lastPrefetchedChunk = -1;
    // The chunks before this one were read, or are being read
    private int firstUnstartedChunk;

    public ChunkedInputStream(Collection<? extends ChunkReader> chunks)
    {
        this(chunks, false);
    }

    /**
     * @param prefetch whether the next chunk is prefetched while the current one is read
     */
    public ChunkedInputStream(Collection<? extends ChunkReader> chunks, boolean prefetch)
    {
        requireNonNull(chunks, "chunks is null");
        checkArgument(!chunks.isEmpty(), "At least one chunk is expected but got none");
        this.chunks = ImmutableList.copyOf(chunks);
        this.prefetchNextRead = prefetch;
    }

    /**
     * Prefetches the first chunk, unless the stream was already read
     *
     * @param soon whether the stream is expected to be read soon
     * @return false if the first chunk is still not being read
     */
    boolean prefetchFirstChunk(boolean soon)
    {
        if (current == null || nextChunk > 0) {
            return true;
        }
        return prefetch(0, soon);
    }

    /**
     * Prevents this stream from automatically prefetching subsequent chunks as earlier chunks are read.
     * Explicit {@link #prefetchFirstChunk(boolean)} calls are unaffected.
     */
    public void disableNextReadPrefetch()
    {
        prefetchNextRead = false;
        prefetchPosition = NO_PREFETCH;
    }

    long firstChunkReadOffset()
    {
        return chunks.getFirst().getReadOffset();
    }

    /**
     * True once the first chunk is being read, has been consumed or skipped, or the stream is closed.
     */
    boolean isFirstChunkReadStarted()
    {
        return current == null || nextChunk > 0 || chunks.getFirst().isReadStarted();
    }

    /**
     * Returns whether there are chunks left which are neither read nor being read
     */
    boolean hasUnstartedChunks()
    {
        if (current == null) {
            return false;
        }
        firstUnstartedChunk = max(firstUnstartedChunk, nextChunk);
        while (firstUnstartedChunk < chunks.size() && chunks.get(firstUnstartedChunk).isReadStarted()) {
            firstUnstartedChunk++;
        }
        return firstUnstartedChunk < chunks.size();
    }

    long getFilePosition()
    {
        if (currentChunkReader == null) {
            // Nothing was read yet
            return chunks.getFirst().getDiskOffset();
        }
        if (!current.isReadable() && hasNextChunk()) {
            // The chunks may leave gaps between them, so the next byte comes from the start of the next chunk
            return chunks.get(nextChunk).getDiskOffset();
        }
        return currentChunkReader.getDiskOffset() + current.position();
    }

    public Slice getSlice(int length)
            throws IOException
    {
        if (length == 0) {
            return EMPTY_SLICE;
        }
        ensureOpen();
        while (!current.isReadable()) {
            checkArgument(hasNextChunk(), "Requested %s bytes but 0 was available", length);
            readNextChunk();
        }
        if (current.available() >= length) {
            Slice slice = current.readSlice(length);
            prefetchNextReadIfReached();
            return slice;
        }
        // requested length crosses the slice boundary
        byte[] bytes = new byte[length];
        try {
            int read = this.readNBytes(bytes, 0, bytes.length);
            verify(read == length, "expected to read %s bytes but got %s", length, read);
        }
        catch (IOException e) {
            throw new UncheckedIOException("Failed to read " + length + " bytes", e);
        }
        prefetchNextReadIfReached();
        return Slices.wrappedBuffer(bytes);
    }

    /**
     * Moves to the given position in the file, without reading the chunks that are entirely before it
     */
    public void skipTo(long diskOffset)
            throws IOException
    {
        ensureOpen();
        if (currentChunkReader != null) {
            long position = currentChunkReader.getDiskOffset() + current.position();
            checkArgument(diskOffset >= position, "Cannot skip back from %s to %s", position, diskOffset);
        }
        // The chunks are ordered by their position, so a chunk is entirely before the given position when the next one does not start after it
        if (currentChunkReader == null || isNextChunkStartingAtOrBefore(diskOffset)) {
            checkArgument(isNextChunkStartingAtOrBefore(diskOffset), "Position %s is outside of the chunks", diskOffset);
            // Drop the current chunk's input before it is freed, as readNextChunk does
            current = EMPTY_SLICE.getInput();
            int firstSkippedChunk = nextChunk;
            // The chunks entirely before the position are freed without being read
            while (isNextChunkStartingAtOrBefore(diskOffset)) {
                if (currentChunkReader != null) {
                    currentChunkReader.free();
                }
                currentChunkReader = chunks.get(nextChunk);
                nextChunk++;
            }
            if (lastPrefetchedChunk >= firstSkippedChunk && chunks.get(lastPrefetchedChunk).getReadOffset() < currentChunkReader.getReadOffset()) {
                prefetchNextRead = false;
            }
            readCurrentChunk();
        }
        long offsetInChunk = diskOffset - currentChunkReader.getDiskOffset();
        checkArgument(offsetInChunk <= current.length(), "Position %s is outside of the chunk at %s with %s bytes", diskOffset, currentChunkReader.getDiskOffset(), current.length());
        current.setPosition(offsetInChunk);
    }

    private boolean isNextChunkStartingAtOrBefore(long diskOffset)
    {
        return hasNextChunk() && chunks.get(nextChunk).getDiskOffset() <= diskOffset;
    }

    @Override
    public int read(byte[] b, int off, int len)
            throws IOException
    {
        checkFromToIndex(off, off + len, b.length);
        if (len == 0) {
            return 0;
        }
        ensureOpen();
        while (!current.isReadable()) {
            if (!hasNextChunk()) {
                return -1;
            }
            readNextChunk();
        }

        return current.read(b, off, len);
    }

    @Override
    public int read()
            throws IOException
    {
        ensureOpen();
        while (!current.isReadable() && hasNextChunk()) {
            readNextChunk();
        }

        return current.read();
    }

    @Override
    public int available()
            throws IOException
    {
        ensureOpen();
        return current.available();
    }

    @Override
    public void close()
    {
        if (current == null) {
            // already closed
            return;
        }
        if (currentChunkReader != null) {
            currentChunkReader.free();
        }
        while (hasNextChunk()) {
            chunks.get(nextChunk).free();
            nextChunk++;
        }
        current = null;
    }

    private void ensureOpen()
            throws IOException
    {
        if (current == null) {
            throw new IOException("Stream closed");
        }
    }

    private boolean hasNextChunk()
    {
        return nextChunk < chunks.size();
    }

    private void prefetchNextReadIfReached()
    {
        if (current.position() >= prefetchPosition) {
            prefetchNextRead();
        }
    }

    private void prefetchNextRead()
    {
        prefetchPosition = NO_PREFETCH;
        if (!prefetchNextRead) {
            return;
        }
        nextRead = max(nextRead, nextChunk);
        while (nextRead < chunks.size() && chunks.get(nextRead).getReadOffset() == currentChunkReader.getReadOffset()) {
            nextRead++;
        }
        if (nextRead < chunks.size() && !prefetch(nextRead, true)) {
            // Refused, so try again with the next page
            prefetchPosition = 0;
        }
    }

    private boolean prefetch(int chunk, boolean soon)
    {
        ChunkReader chunkReader = chunks.get(chunk);
        chunkReader.prefetch(soon);
        if (!chunkReader.isReadStarted()) {
            return false;
        }
        lastPrefetchedChunk = chunk;
        return true;
    }

    private void readNextChunk()
    {
        if (currentChunkReader != null) {
            // Drop the chunk's input before it is freed, so its buffer is not kept while the next chunk is read
            current = EMPTY_SLICE.getInput();
            currentChunkReader.free();
        }
        currentChunkReader = chunks.get(nextChunk);
        nextChunk++;
        readCurrentChunk();
    }

    private void readCurrentChunk()
    {
        if (firstReadOffset < 0) {
            firstReadOffset = currentChunkReader.getReadOffset();
        }
        boolean firstRead = currentChunkReader.getReadOffset() == firstReadOffset;
        if (!firstRead) {
            // Started before waiting for the current chunk, so that the two reads overlap
            prefetchNextRead();
        }
        Slice slice = currentChunkReader.readUnchecked();
        checkArgument(slice.length() > 0, "all chunks have to be not empty");
        current = slice.getInput();
        if (firstRead) {
            // The stream may be read for a few rows only, so wait until it is read further. The first of several chunks may be just the dictionary.
            boolean moreChunksInRead = hasNextChunk() && chunks.get(nextChunk).getReadOffset() == firstReadOffset;
            boolean maybeDictionaryOnly = nextChunk == 1 && moreChunksInRead;
            prefetchPosition = prefetchNextRead && !maybeDictionaryOnly ? slice.length() / 4 : NO_PREFETCH;
        }
    }
}
