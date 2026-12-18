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

import com.google.common.collect.Iterators;
import com.google.common.collect.PeekingIterator;
import io.airlift.slice.BasicSliceInput;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.parquet.ChunkReader;
import io.trino.parquet.ParquetReaderOptions;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.Collection;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static java.util.Objects.checkFromToIndex;
import static java.util.Objects.requireNonNull;

/**
 * A single continuous {@link InputStream} over multiple {@link Slice}s read on demand using given collection of {@link ChunkReader}s.
 * It is used to read parquet column chunk in limited (small) byte chunks (8MB by default, controlled by {@link ParquetReaderOptions#getMaxReadBlockSize()}).
 * Column chunks consists of multiple pages.
 * This abstraction is used because the page size is unknown until the page header is read
 * and page header and page data can be split between two or more byte chunks.
 */
public final class ChunkedInputStream
        extends InputStream
{
    private final PeekingIterator<? extends ChunkReader> chunks;
    private ChunkReader currentChunkReader;
    // current is explicitly initialized to EMPTY_SLICE as this field is set to null when the stream is closed
    private BasicSliceInput current = EMPTY_SLICE.getInput();

    public ChunkedInputStream(Collection<? extends ChunkReader> chunks)
    {
        requireNonNull(chunks, "chunks is null");
        checkArgument(!chunks.isEmpty(), "At least one chunk is expected but got none");
        this.chunks = Iterators.peekingIterator(chunks.iterator());
    }

    long getFilePosition()
    {
        if (currentChunkReader == null) {
            // Nothing was read yet
            return chunks.peek().getDiskOffset();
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
            checkArgument(chunks.hasNext(), "Requested %s bytes but 0 was available", length);
            readNextChunk();
        }
        if (current.available() >= length) {
            return current.readSlice(length);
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
            // The chunks entirely before the position are freed without being read
            while (isNextChunkStartingAtOrBefore(diskOffset)) {
                if (currentChunkReader != null) {
                    currentChunkReader.free();
                }
                currentChunkReader = chunks.next();
            }
            current = currentChunkReader.readUnchecked().getInput();
        }
        long offsetInChunk = diskOffset - currentChunkReader.getDiskOffset();
        checkArgument(offsetInChunk <= current.length(), "Position %s is outside of the chunk at %s with %s bytes", diskOffset, currentChunkReader.getDiskOffset(), current.length());
        current.setPosition(offsetInChunk);
    }

    private boolean isNextChunkStartingAtOrBefore(long diskOffset)
    {
        return chunks.hasNext() && chunks.peek().getDiskOffset() <= diskOffset;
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
            if (!chunks.hasNext()) {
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
        while (!current.isReadable() && chunks.hasNext()) {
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
        while (chunks.hasNext()) {
            chunks.next().free();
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

    private void readNextChunk()
    {
        if (currentChunkReader != null) {
            // Drop the chunk's input before it is freed, so its buffer is not kept while the next chunk is read
            current = EMPTY_SLICE.getInput();
            currentChunkReader.free();
        }
        currentChunkReader = chunks.next();
        Slice slice = currentChunkReader.readUnchecked();
        checkArgument(slice.length() > 0, "all chunks have to be not empty");
        current = slice.getInput();
    }
}
