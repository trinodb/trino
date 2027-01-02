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
package io.trino.client.spooling;

import com.google.common.collect.AbstractIterator;
import com.google.common.io.Closer;
import io.trino.client.CloseableIterator;
import io.trino.client.QueryDataDecoder;
import io.trino.client.spooling.SegmentPrefetcher.PrefetchTask;
import jakarta.annotation.Nullable;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.base.Verify.verify;
import static java.util.Objects.requireNonNull;

// Accessible through the SpooledSegment.toIterator
class SpooledSegmentIterator
        extends AbstractIterator<List<Object>>
        implements CloseableIterator<List<Object>>
{
    private final SpooledSegment segment;
    private final long rowsCount;
    private final SegmentLoader loader;
    private final QueryDataDecoder decoder;
    private final Closer closer = Closer.create();
    private final LoadCancellation cancellation = new LoadCancellation();
    @Nullable
    private final PrefetchTask prefetched;
    private long currentRow;
    private boolean loaded;
    private boolean closed;
    private Iterator<List<Object>> iterator;

    public SpooledSegmentIterator(SpooledSegment spooledSegment, SegmentLoader loader, QueryDataDecoder decoder)
    {
        this(spooledSegment, loader, decoder, null);
    }

    public SpooledSegmentIterator(SpooledSegment spooledSegment, SegmentLoader loader, QueryDataDecoder decoder, @Nullable PrefetchTask prefetched)
    {
        this.segment = requireNonNull(spooledSegment, "spooledSegment is null");
        this.rowsCount = spooledSegment.getRowsCount();
        this.loader = requireNonNull(loader, "loader is null");
        this.decoder = requireNonNull(decoder, "decoder is null");
        // Register acknowledgement first so Closer (LIFO) closes the decoder and stream before acknowledging.
        // Failed segments are acknowledged too so storage can reclaim them immediately instead of waiting for TTL.
        closer.register(() -> loader.acknowledge(segment));
        this.prefetched = prefetched;
        if (prefetched != null) {
            // Aborts the download, and releases the memory of a segment that was never asked for
            closer.register(prefetched::cancel);
        }
    }

    public void load()
    {
        checkState(!closed, "Iterator is already closed");
        checkState(!loaded, "Iterator is already loaded");
        checkState(iterator == null, "Iterator should be unloaded");

        // A prefetch that failed before the segment is asked for may have failed long ago, on a fault that is over,
        // so the segment is downloaded on demand, as it would be without prefetching
        IOException prefetchFailure = prefetched == null ? null : prefetched.failure();
        try {
            if (prefetched != null && prefetchFailure == null) {
                iterator = closer.register(decoder.decode(prefetched.await(), segment.getMetadata()));
            }
            else {
                InputStream stream = closer.register(loader.load(segment, cancellation::onLoad));
                iterator = closer.register(decoder.decode(stream, segment.getMetadata()));
            }
            // A segment that declares no rows has no last row to make this check with
            verify(rowsCount > 0 || !iterator.hasNext(), "Segment has more rows than the %s declared", rowsCount);
            loaded = true;
        }
        catch (Throwable t) {
            if (prefetchFailure != null && prefetchFailure != t) {
                t.addSuppressed(prefetchFailure);
            }
            try {
                closer.close();
            }
            catch (Throwable closeException) {
                t.addSuppressed(closeException);
            }
            closed = true;
            if (t instanceof IOException) {
                throw new UncheckedIOException((IOException) t);
            }
            throwIfUnchecked(t);
            throw new RuntimeException(t);
        }
    }

    /**
     * Makes a load or a read in progress fail. Closing what the iterator holds is left to
     * the thread iterating, or to {@link #close()}. This is the only method that may be
     * called while another thread iterates.
     */
    public void abort()
    {
        try {
            if (prefetched != null) {
                prefetched.cancel();
            }
        }
        finally {
            cancellation.cancel();
        }
    }

    public void unload()
    {
        checkState(!closed, "Iterator is already closed");
        closed = true;
        try {
            closer.close();
            iterator = null;
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    protected List<Object> computeNext()
    {
        if (!loaded) {
            load();
        }

        if (++currentRow > rowsCount) {
            return endOfData();
        }

        if (closed) {
            throw new NoSuchElementException();
        }

        try {
            verify(iterator.hasNext(), "Iterator should have more rows, current: %s, count: %s", currentRow, rowsCount);
            List<Object> rows = iterator.next();
            if (currentRow == this.rowsCount) {
                verify(!iterator.hasNext(), "Segment has more rows than the %s declared", rowsCount);
                unload(); // Unload when the last row was fetched
            }
            return rows;
        }
        catch (Throwable t) {
            // Cleanup if decoding has failed
            if (!closed) {
                try {
                    unload();
                }
                catch (Throwable closeException) {
                    t.addSuppressed(closeException);
                }
            }
            throw t;
        }
    }

    @Override
    public void close()
            throws IOException
    {
        if (!closed) {
            unload();
        }
    }

    @Override
    public String toString()
    {
        return "SpooledSegmentIterator{segment=" + segment + "}";
    }
}
