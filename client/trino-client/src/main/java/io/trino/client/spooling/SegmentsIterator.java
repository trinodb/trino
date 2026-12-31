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
import io.trino.client.CloseableIterator;
import io.trino.client.QueryDataDecoder;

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
    // Held while a row is computed, so that close() releases a segment only when no other thread is reading it
    private final ReentrantLock lock = new ReentrantLock();
    private volatile CloseableIterator<List<Object>> currentIterator;
    private volatile boolean closed;

    public SegmentsIterator(SegmentLoader loader, QueryDataDecoder decoder, List<Segment> segments)
    {
        verify(!segments.isEmpty(), "Expected at least a single segment to iterate over");
        this.loader = requireNonNull(loader, "loader is null");
        this.decoder = requireNonNull(decoder, "decoder is null");
        this.remainingSegments = new ArrayDeque<>(segments);
        this.currentIterator = iterate(this.remainingSegments.removeFirst());
    }

    @Override
    protected List<Object> computeNext()
    {
        lock.lock();
        try {
            checkState(!closed, "Iterator is already closed");
            if (currentIterator.hasNext()) {
                return currentIterator.next();
            }

            // Current iterator exhausted, move to next one
            if (remainingSegments.isEmpty()) {
                return endOfData();
            }
            currentIterator = iterate(remainingSegments.removeFirst());
            // Checked again once the iterator is visible to close(), which then either aborts it or is seen here
            checkState(!closed, "Iterator is already closed");
            verify(currentIterator.hasNext(), "New current iterator is empty");
            return currentIterator.next();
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
            try {
                currentIterator.close();
            }
            catch (IOException | RuntimeException e) {
                exception.addSuppressed(e);
            }

            while (!remainingSegments.isEmpty()) {
                try {
                    iterate(remainingSegments.removeFirst()).close();
                }
                catch (IOException | RuntimeException e) {
                    exception.addSuppressed(e);
                }
            }
        }
        finally {
            lock.unlock();
        }

        if (exception.getSuppressed().length > 0) {
            throw exception;
        }
    }

    @Override
    public String toString()
    {
        return "SegmentsIterator{currentIterator=" + currentIterator + ", remainingSegments=" + remainingSegments + "}";
    }
}
