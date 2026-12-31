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
package io.trino.plugin.exchange.filesystem;

import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceInput;
import io.airlift.slice.Slices;
import io.trino.plugin.exchange.filesystem.MetricsBuilder.CounterMetricBuilder;
import jakarta.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.function.Function;

import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.airlift.concurrent.MoreFutures.asVoid;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.plugin.exchange.filesystem.MetricsBuilder.SOURCE_FILES_PROCESSED;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

@ThreadSafe
public final class BufferedExchangeStorageReader
        implements ExchangeStorageReader
{
    private static final int INSTANCE_SIZE = instanceSize(BufferedExchangeStorageReader.class);

    private final Function<URI, RangeReader> openRangeReader;
    @GuardedBy("this")
    private final Queue<ExchangeSourceFile> sourceFiles;
    private final int blockSize;
    private final int bufferSize;
    private final CounterMetricBuilder sourceFilesProcessedMetric;

    @GuardedBy("this")
    private ExchangeSourceFile currentFile;
    @GuardedBy("this")
    private RangeReader rangeReader;
    @GuardedBy("this")
    private long fileOffset;
    @GuardedBy("this")
    private long remainingBytes;
    @GuardedBy("this")
    private SliceInput activeSliceInput;
    @GuardedBy("this")
    private Prefetch nextPrefetch;
    @GuardedBy("this")
    private int sliceSize = -1;
    private volatile boolean closed;
    private volatile long bufferRetainedSize;
    private volatile ListenableFuture<Void> blocked = immediateVoidFuture();

    public BufferedExchangeStorageReader(
            Function<URI, RangeReader> openRangeReader,
            List<ExchangeSourceFile> sourceFiles,
            MetricsBuilder metricsBuilder,
            int blockSize,
            int maxPageStorageSize)
    {
        this.openRangeReader = requireNonNull(openRangeReader, "openRangeReader is null");
        this.sourceFiles = new ArrayDeque<>(requireNonNull(sourceFiles, "sourceFiles is null"));
        requireNonNull(metricsBuilder, "metricsBuilder is null");
        sourceFilesProcessedMetric = metricsBuilder.getCounterMetric(SOURCE_FILES_PROCESSED);
        this.blockSize = blockSize;
        // Leave room for block alignment: even with an unused tail, a non-final buffer
        // holds at least one maximum-sized page, so no page needs more than two buffers.
        this.bufferSize = maxPageStorageSize + blockSize;

        remainingBytes = this.sourceFiles.stream().mapToLong(ExchangeSourceFile::getFileSize).sum();
        synchronized (this) {
            prefetch();
            releaseActiveBuffer();
        }
    }

    @Override
    public synchronized Slice read()
            throws IOException
    {
        if (closed) {
            return null;
        }
        if (activeSliceInput == null) {
            if (!prefetchReady()) {
                return null;
            }
            promotePrefetch();
        }

        if (sliceSize < 0) {
            if (activeSliceInput.available() >= Integer.BYTES) {
                sliceSize = activeSliceInput.readInt();
            }
            else {
                Slice header = readStraddlingSlice(Integer.BYTES);
                if (header == null) {
                    return null;
                }
                sliceSize = header.getInt(0);
            }
            if (sliceSize < 0 || sliceSize > bufferSize - blockSize - Integer.BYTES) {
                throw new IOException("Invalid exchange slice size: " + sliceSize);
            }
        }

        Slice data;
        if (activeSliceInput.available() >= sliceSize) {
            data = activeSliceInput.readSlice(sliceSize);
        }
        else {
            data = readStraddlingSlice(sliceSize);
            if (data == null) {
                return null;
            }
        }
        sliceSize = -1;
        if (activeSliceInput.available() == 0) {
            releaseActiveBuffer();
        }
        return data;
    }

    @Override
    public ListenableFuture<Void> isBlocked()
    {
        // rely on FileSystemExchangeSource implementation to wrap with nonCancellationPropagating
        return blocked;
    }

    @Override
    public long getRetainedSize()
    {
        return INSTANCE_SIZE + bufferRetainedSize;
    }

    @Override
    public boolean isFinished()
    {
        return closed;
    }

    @Override
    public synchronized void close()
    {
        if (closed) {
            return;
        }
        closed = true;
        currentFile = null;
        rangeReader = null;
        sourceFiles.clear();
        activeSliceInput = null;
        bufferRetainedSize = 0;
        blocked = immediateVoidFuture();
        if (nextPrefetch != null) {
            Prefetch prefetch = nextPrefetch;
            nextPrefetch = null;
            // Cancel the individual requests even if the aggregate has already failed.
            prefetch.downloads().forEach(download -> download.cancel(true));
        }
    }

    @GuardedBy("this")
    private boolean prefetchReady()
            throws IOException
    {
        if (nextPrefetch == null) {
            throw new IOException("Unexpected end of exchange data");
        }
        ListenableFuture<Void> ready = nextPrefetch.ready();
        if (!ready.isDone()) {
            blocked = ready;
            return false;
        }
        try {
            getFutureValue(ready);
            return true;
        }
        catch (UncheckedIOException e) {
            throw e.getCause();
        }
        catch (RuntimeException e) {
            throw new IOException(e);
        }
    }

    @Nullable
    @GuardedBy("this")
    private Slice readStraddlingSlice(int length)
            throws IOException
    {
        if (!prefetchReady()) {
            return null;
        }
        int prefixLength = activeSliceInput.available();
        int suffixLength = length - prefixLength;
        if (nextPrefetch.input().available() < suffixLength) {
            throw new IOException("Unexpected end of exchange data");
        }

        Slice result;
        if (prefixLength == 0) {
            result = nextPrefetch.input().readSlice(length);
        }
        else {
            result = Slices.allocate(length);
            activeSliceInput.readBytes(result, 0, prefixLength);
            nextPrefetch.input().readBytes(result, prefixLength, suffixLength);
        }
        promotePrefetch();
        return result;
    }

    @GuardedBy("this")
    private void promotePrefetch()
    {
        // Release the old buffer before allocating the next one.
        activeSliceInput = nextPrefetch.input();
        nextPrefetch = null;
        bufferRetainedSize = activeSliceInput.getRetainedSize();
        blocked = immediateVoidFuture();
        prefetch();
    }

    @GuardedBy("this")
    private void releaseActiveBuffer()
    {
        activeSliceInput = null;
        if (nextPrefetch == null) {
            close();
            return;
        }
        bufferRetainedSize = nextPrefetch.input().getRetainedSize();
        blocked = nextPrefetch.ready();
    }

    @GuardedBy("this")
    private void prefetch()
    {
        if (remainingBytes == 0) {
            return;
        }

        byte[] buffer = new byte[(int) min(bufferSize, remainingBytes)];
        int bufferFill = 0;
        List<ListenableFuture<Void>> downloads = new ArrayList<>();
        try {
            while (bufferFill < buffer.length) {
                if (currentFile == null) {
                    currentFile = sourceFiles.remove();
                    fileOffset = 0;
                }
                long fileSize = currentFile.getFileSize();
                if (fileOffset == fileSize) {
                    sourceFilesProcessedMetric.increment();
                    currentFile = null;
                    continue;
                }

                // Leave space unused rather than splitting a block into unaligned requests.
                int length = (int) min(blockSize, fileSize - fileOffset);
                if (length > buffer.length - bufferFill) {
                    break;
                }
                if (rangeReader == null) {
                    rangeReader = openRangeReader.apply(currentFile.getFileUri());
                }
                downloads.add(rangeReader.readRange(fileOffset, length, buffer, bufferFill));
                bufferFill += length;
                fileOffset += length;
                if (fileOffset == fileSize) {
                    sourceFilesProcessedMetric.increment();
                    currentFile = null;
                    rangeReader = null;
                }
            }
        }
        catch (RuntimeException e) {
            downloads.forEach(download -> download.cancel(true));
            throw e;
        }
        remainingBytes -= bufferFill;
        SliceInput input = Slices.wrappedBuffer(buffer, 0, bufferFill).getInput();
        nextPrefetch = new Prefetch(input, asVoid(Futures.allAsList(downloads)), downloads);
        bufferRetainedSize = input.getRetainedSize() + (activeSliceInput == null ? 0 : activeSliceInput.getRetainedSize());
    }

    @FunctionalInterface
    public interface RangeReader
    {
        // Complete only after exactly length bytes have been written to the assigned buffer range.
        ListenableFuture<Void> readRange(long fileOffset, int length, byte[] buffer, int bufferOffset);
    }

    private record Prefetch(SliceInput input, ListenableFuture<Void> ready, List<ListenableFuture<Void>> downloads) {}
}
