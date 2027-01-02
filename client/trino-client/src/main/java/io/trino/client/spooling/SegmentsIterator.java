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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.AbstractIterator;
import io.trino.client.CloseableIterator;
import io.trino.client.QueryDataDecoder;
import io.trino.client.spooling.SegmentPrefetcher.PrefetchTask;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.locks.ReentrantLock;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static java.util.Objects.requireNonNull;

public class SegmentsIterator
        extends AbstractIterator<List<Object>>
        implements CloseableIterator<List<Object>>
{
    private final SegmentLoader loader;
    private final QueryDataDecoder decoder;
    private final Deque<Segment> remainingSegments;
    private final SegmentPrefetcher prefetcher;
    // Held while a row is computed, so that close() releases a segment only when no other thread is reading it
    private final ReentrantLock lock = new ReentrantLock();
    private volatile CloseableIterator<List<Object>> currentIterator;
    private volatile boolean closed;
    private boolean prefetchStarted;

    public SegmentsIterator(SegmentLoader loader, QueryDataDecoder decoder, List<Segment> segments)
    {
        this(loader, decoder, segments, new SegmentPrefetcher(loader));
    }

    @VisibleForTesting
    SegmentsIterator(SegmentLoader loader, QueryDataDecoder decoder, List<Segment> segments, SegmentPrefetcher prefetcher)
    {
        verify(!segments.isEmpty(), "Expected at least a single segment to iterate over");
        this.loader = requireNonNull(loader, "loader is null");
        this.decoder = requireNonNull(decoder, "decoder is null");
        this.prefetcher = requireNonNull(prefetcher, "prefetcher is null");
        this.remainingSegments = new ArrayDeque<>(segments);
        this.currentIterator = iterate(this.remainingSegments.removeFirst());
    }

    @Override
    protected List<Object> computeNext()
    {
        lock.lock();
        try {
            checkState(!closed, "Iterator is already closed");
            if (!prefetchStarted) {
                // Not in the constructor, so that a result set that is never read downloads nothing
                prefetchStarted = true;
                prefetcher.fill(remainingSegments);
            }
            if (currentIterator.hasNext()) {
                return currentIterator.next();
            }

            // Current iterator exhausted, move to next one. Prefetched segments come before the remaining ones.
            PrefetchTask prefetched = prefetcher.poll();
            if (prefetched != null) {
                currentIterator = new SpooledSegmentIterator(prefetched.segment(), loader, decoder, prefetched);
            }
            else if (!remainingSegments.isEmpty()) {
                currentIterator = iterate(remainingSegments.removeFirst());
            }
            else {
                return endOfData();
            }
            // Checked again once the iterator is visible to close(), which then either aborts it or is seen here
            checkState(!closed, "Iterator is already closed");
            prefetcher.fill(remainingSegments);
            verify(currentIterator.hasNext(), "New current iterator is empty");
            return currentIterator.next();
        }
        catch (Throwable t) {
            // A failed iterator cannot be read again, so what it holds is released now, and not only when it is closed
            releaseSegments(t);
            throw t;
        }
        finally {
            lock.unlock();
        }
    }

    private CloseableIterator<List<Object>> iterate(Segment segment)
    {
        if (segment instanceof InlineSegment) {
            return new InlineSegmentIterator((InlineSegment) segment, decoder);
        }

        if (segment instanceof SpooledSegment) {
            return new SpooledSegmentIterator((SpooledSegment) segment, loader, decoder);
        }

        throw new UnsupportedOperationException("Unsupported segment type: " + segment.getClass().getName());
    }

    /**
     * Unlike iteration, this may be called from any thread, also while another one iterates.
     * It then waits for that thread to stop reading the current segment, which is prompt when
     * the load can be aborted. A loader that takes no cancel handler cannot be, nor can a DNS lookup.
     */
    @Override
    public void close()
            throws IOException
    {
        IOException exception = new IOException("Could not close all segments");
        closed = true;
        // A thread waiting for the current segment holds the lock, and must fail for it to be released
        CloseableIterator<List<Object>> current = currentIterator;
        if (current instanceof SpooledSegmentIterator) {
            try {
                ((SpooledSegmentIterator) current).abort();
            }
            catch (RuntimeException e) {
                exception.addSuppressed(e);
            }
        }

        lock.lock();
        try {
            releaseSegments(exception);
        }
        finally {
            lock.unlock();
        }

        if (exception.getSuppressed().length > 0) {
            throw exception;
        }
    }

    // Closes and acknowledges every segment, adding what goes wrong to the failure. The lock must be held.
    private void releaseSegments(Throwable failure)
    {
        try {
            currentIterator.close();
        }
        catch (IOException | RuntimeException e) {
            addSuppressed(failure, e);
        }

        for (PrefetchTask prefetched = prefetcher.poll(); prefetched != null; prefetched = prefetcher.poll()) {
            try {
                new SpooledSegmentIterator(prefetched.segment(), loader, decoder, prefetched).close();
            }
            catch (IOException | RuntimeException e) {
                addSuppressed(failure, e);
            }
        }

        while (!remainingSegments.isEmpty()) {
            try {
                iterate(remainingSegments.removeFirst()).close();
            }
            catch (IOException | RuntimeException e) {
                addSuppressed(failure, e);
            }
        }
    }

    private static void addSuppressed(Throwable failure, Throwable suppressed)
    {
        if (suppressed != failure) {
            failure.addSuppressed(suppressed);
        }
    }

    @Override
    public String toString()
    {
        return "SegmentsIterator{currentIterator=" + currentIterator + ", prefetchedSegments=" + prefetcher + ", remainingSegments=" + remainingSegments + "}";
    }
}
