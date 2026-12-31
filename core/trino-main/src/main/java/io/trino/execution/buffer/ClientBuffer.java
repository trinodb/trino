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
package io.trino.execution.buffer;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.Immutable;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.buffer.SerializedPageReference.PagesReleasedListener;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static com.google.common.util.concurrent.Futures.immediateCancelledFuture;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static io.trino.execution.buffer.BufferResult.emptyResults;
import static io.trino.execution.buffer.SerializedPageReference.dereferencePages;
import static java.lang.Math.toIntExact;
import static java.util.Objects.checkIndex;
import static java.util.Objects.requireNonNull;

@ThreadSafe
class ClientBuffer
{
    private final long taskInstanceId;
    private final OutputBufferId bufferId;
    private final PagesReleasedListener onPagesReleased;

    private final LongAdder rowsAdded = new LongAdder();
    private final LongAdder pagesAdded = new LongAdder();

    private final AtomicLong bufferedBytes = new AtomicLong();

    @GuardedBy("this")
    private final AtomicLong currentSequenceId = new AtomicLong();

    @GuardedBy("this")
    private final PageQueue pages = new PageQueue();

    @GuardedBy("this")
    private boolean noMorePages;

    // destroyed is set when the client sends a DELETE to the buffer
    // this is an acknowledgement that the client has observed the end of the buffer
    @GuardedBy("this")
    private final AtomicBoolean destroyed = new AtomicBoolean();

    @GuardedBy("this")
    private PendingRead pendingRead;

    // the newest reader that read ahead, whose reads earlier readers must not disturb
    @GuardedBy("this")
    private long newestReaderId = -1;

    public ClientBuffer(long taskInstanceId, OutputBufferId bufferId, PagesReleasedListener onPagesReleased)
    {
        this.taskInstanceId = taskInstanceId;
        this.bufferId = requireNonNull(bufferId, "bufferId is null");
        this.onPagesReleased = requireNonNull(onPagesReleased, "onPagesReleased is null");
    }

    public PipelinedBufferInfo getInfo()
    {
        //
        // NOTE: this code must be lock free so state machine updates do not hang
        //

        @SuppressWarnings("FieldAccessNotGuarded")
        boolean destroyed = this.destroyed.get();

        @SuppressWarnings("FieldAccessNotGuarded")
        long sequenceId = this.currentSequenceId.get();

        long pagesAdded = this.pagesAdded.sum();
        int bufferedPages = getBufferedPages(destroyed, pagesAdded, sequenceId);

        return new PipelinedBufferInfo(bufferId, rowsAdded.sum(), pagesAdded, bufferedPages, bufferedBytes.get(), sequenceId, destroyed);
    }

    public int getBufferedPages()
    {
        //
        // NOTE: this code must be lock free so state machine updates do not hang
        //
        @SuppressWarnings("FieldAccessNotGuarded")
        boolean destroyed = this.destroyed.get();
        @SuppressWarnings("FieldAccessNotGuarded")
        long sequenceId = this.currentSequenceId.get();

        return getBufferedPages(destroyed, destroyed ? 0 : pagesAdded.sum(), sequenceId);
    }

    private static int getBufferedPages(boolean destroyed, long pagesAdded, long sequenceId)
    {
        // if destroyed the buffered page count must be zero regardless of observation ordering in this lock free code
        return destroyed ? 0 : Math.max(toIntExact(pagesAdded - sequenceId), 0);
    }

    public boolean isDestroyed()
    {
        //
        // NOTE: this code must be lock free so state machine updates do not hang
        //
        @SuppressWarnings("FieldAccessNotGuarded")
        boolean destroyed = this.destroyed.get();
        return destroyed;
    }

    public void destroy()
    {
        List<SerializedPageReference> removedPages;
        PendingRead pendingRead;
        synchronized (this) {
            removedPages = pages.removeAll();

            bufferedBytes.set(0);

            noMorePages = true;
            destroyed.set(true);

            pendingRead = this.pendingRead;
            this.pendingRead = null;
        }

        dereferencePages(removedPages, onPagesReleased);

        if (pendingRead != null) {
            if (pendingRead.isReadAhead()) {
                // a destroyed buffer will have no more pages, which completes a read ahead at once
                processRead(pendingRead);
            }
            else {
                pendingRead.completeResultFutureWithEmpty();
            }
        }
    }

    public void enqueuePages(Collection<SerializedPageReference> pages)
    {
        PendingRead pendingRead;
        synchronized (this) {
            // ignore pages after no more pages is set
            // this can happen with limit queries
            if (noMorePages) {
                return;
            }

            addPages(pages);

            pendingRead = this.pendingRead;
            this.pendingRead = null;
        }

        // we just added a page, so process the pending read
        if (pendingRead != null) {
            processRead(pendingRead);
        }
    }

    private synchronized void addPages(Collection<SerializedPageReference> pages)
    {
        long rowCount = 0;
        long bytesAdded = 0;
        int pageCount = 0;
        for (SerializedPageReference page : pages) {
            page.addReference();
            pageCount++;
            rowCount += page.getPositionCount();
            bytesAdded += page.getRetainedSizeInBytes();
        }
        this.pages.addAll(pages);
        rowsAdded.add(rowCount);
        pagesAdded.add(pageCount);
        bufferedBytes.addAndGet(bytesAdded);
    }

    public ListenableFuture<BufferResult> getPages(long sequenceId, DataSize maxSize)
    {
        return getPages(sequenceId, maxSize, Optional.empty());
    }

    public ListenableFuture<BufferResult> getPages(long sequenceId, DataSize maxSize, Optional<PagesSupplier> pagesSupplier)
    {
        // acknowledge pages first, out side of locks to not trigger callbacks while holding the lock
        acknowledgePages(sequenceId);

        // attempt to load some data before processing the read
        pagesSupplier.ifPresent(supplier -> loadPagesIfNecessary(supplier, sequenceId, maxSize));

        PendingRead oldPendingRead = null;
        ListenableFuture<BufferResult> resultFuture;
        try {
            synchronized (this) {
                // save off the old pending read so we can abort it out side of the lock
                oldPendingRead = this.pendingRead;
                this.pendingRead = null;

                // Return results immediately if we have data, there will be no more data, or this is
                // an out of order request
                if (!pages.isEmpty() || noMorePages || sequenceId != currentSequenceId.get()) {
                    return immediateFuture(processRead(sequenceId, maxSize));
                }

                // otherwise, wait for more data to arrive
                pendingRead = new PendingRead(taskInstanceId, sequenceId, maxSize, OptionalLong.empty());
                resultFuture = pendingRead.getResultFuture();
            }
        }
        finally {
            if (oldPendingRead != null) {
                // Each buffer is private to a single client, and each client should only have one outstanding
                // read.  Therefore, we abort the existing read since it was most likely abandoned by the client.
                oldPendingRead.completeResultFutureWithEmpty();
            }
        }

        // load pages added to the supplier before the pending read was registered
        pagesSupplier.ifPresent(this::loadPagesIfNecessary);
        return resultFuture;
    }

    public ListenableFuture<BufferResult> readAhead(long readerId, long sequenceId, long maxBytes)
    {
        return readAhead(readerId, sequenceId, maxBytes, Optional.empty());
    }

    /**
     * Reads pages starting at the sequence id without acknowledging any, so a client can read past
     * pages it has not acknowledged yet, and read them again after it reconnects. The result holds
     * at least one page when one is ready, and more while their total serialized size stays within
     * {@code maxBytes}. Pages are acknowledged with {@link #acknowledgePages}.
     * <p>
     * Readers take increasing ids, and once a reader read ahead, a read of an earlier reader is
     * cancelled without disturbing the newer reader's read, so a stream the client replaced never
     * takes the pages its successor waits for. The read an earlier reader waits with is cancelled
     * too, so its stream ends. A read of pages already acknowledged is cancelled the same way.
     */
    public ListenableFuture<BufferResult> readAhead(long readerId, long sequenceId, long maxBytes, Optional<PagesSupplier> pagesSupplier)
    {
        checkArgument(readerId >= 0, "Invalid reader id: %s", readerId);
        checkArgument(sequenceId >= 0, "Invalid sequence id: %s", sequenceId);
        checkArgument(maxBytes > 0, "maxBytes must be at least 1 byte");
        requireNonNull(pagesSupplier, "pagesSupplier is null");

        // every check happens before the pending read or the newest reader changes, so a read that fails or is refused leaves them in place
        PendingRead oldPendingRead;
        List<SerializedPageReference> loadedPages = ImmutableList.of();
        ListenableFuture<BufferResult> result;
        synchronized (this) {
            if (readerId < newestReaderId) {
                return immediateCancelledFuture();
            }
            // a destroyed buffer has no pages, so a read past the pages it had is complete rather than invalid
            checkArgument(destroyed.get() || sequenceId <= currentSequenceId.get() + pages.size(), "Invalid sequence id %s, the next page is %s", sequenceId, currentSequenceId.get() + pages.size());
            // a read of pages already acknowledged comes from a stream that opened before the client acknowledged
            // them, even if it arrived later, so it does not replace the current stream, and ends as a replaced one does
            if (sequenceId < currentSequenceId.get()) {
                return immediateCancelledFuture();
            }
            newestReaderId = readerId;

            if (pagesSupplier.isPresent()) {
                loadedPages = loadPages(pagesSupplier.get(), sequenceId, DataSize.ofBytes(maxBytes));
            }

            // the client has only one outstanding read, so an existing one was abandoned, and is aborted outside of the lock
            oldPendingRead = this.pendingRead;
            this.pendingRead = null;

            // Return results immediately if we have data past the sequence id, or there will be no more data
            if (currentSequenceId.get() + pages.size() > sequenceId || noMorePages) {
                result = immediateFuture(processReadAhead(sequenceId, maxBytes));
            }
            else {
                // otherwise, wait for more data to arrive
                pendingRead = new PendingRead(taskInstanceId, sequenceId, DataSize.ofBytes(maxBytes), OptionalLong.of(readerId));
                result = pendingRead.getResultFuture();
            }
        }

        // sent pages will have an initial reference count, so drop it
        dereferencePages(loadedPages, onPagesReleased);
        if (oldPendingRead != null) {
            OptionalLong oldReaderId = oldPendingRead.getReaderId();
            if (oldReaderId.isPresent() && oldReaderId.orElseThrow() < readerId) {
                oldPendingRead.getResultFuture().cancel(false);
            }
            else {
                oldPendingRead.completeResultFutureWithEmpty();
            }
        }
        return result;
    }

    public void setNoMorePages()
    {
        PendingRead pendingRead;
        synchronized (this) {
            // ignore duplicate calls
            if (noMorePages) {
                return;
            }

            noMorePages = true;

            pendingRead = this.pendingRead;
            this.pendingRead = null;
        }

        // there will be no more pages, so process the pending read
        if (pendingRead != null) {
            processRead(pendingRead);
        }
    }

    public void loadPagesIfNecessary(PagesSupplier pagesSupplier)
    {
        requireNonNull(pagesSupplier, "pagesSupplier is null");

        // The pages are loaded for the pending read and handed to it under one lock, so they never
        // go to a read that replaced it in the meantime.
        PendingRead pendingRead;
        List<SerializedPageReference> loadedPages;
        synchronized (this) {
            pendingRead = this.pendingRead;
            if (pendingRead == null) {
                return;
            }
            if (pendingRead.isReadAhead() && pendingRead.getResultFuture().isDone()) {
                // the stream that read ahead ended, and takes no more pages
                this.pendingRead = null;
                return;
            }
            loadedPages = loadPages(pagesSupplier, pendingRead.getSequenceId(), pendingRead.getMaxSize());
            if (loadedPages.isEmpty() && !noMorePages) {
                return;
            }
            // a completed read ahead must not load more pages, since its credit may be spent by then
            if (pendingRead.isReadAhead()) {
                this.pendingRead = null;
            }
        }

        // sent pages will have an initial reference count, so drop it
        dereferencePages(loadedPages, onPagesReleased);
        processRead(pendingRead);
    }

    /**
     * If there is no data for a read at the sequence id, attempt to load some from the pages supplier.
     */
    private void loadPagesIfNecessary(PagesSupplier pagesSupplier, long sequenceId, DataSize maxSize)
    {
        assertNotHoldsLock("Cannot load pages while holding a lock on this");

        List<SerializedPageReference> loadedPages;
        synchronized (this) {
            loadedPages = loadPages(pagesSupplier, sequenceId, maxSize);
        }
        // sent pages will have an initial reference count, so drop it
        dereferencePages(loadedPages, onPagesReleased);
    }

    /**
     * Loads pages from the pages supplier for a read that has no data. The caller must drop the
     * initial reference of the returned pages after releasing the lock.
     */
    @GuardedBy("this")
    private List<SerializedPageReference> loadPages(PagesSupplier pagesSupplier, long sequenceId, DataSize maxSize)
    {
        // Only a read of the next page past the queued pages has no data: a read of acknowledged pages gets
        // nothing, a read ahead of a queued page has it already, and a read past the next page is invalid.
        // A read ahead may already have the queued pages, which are not acknowledged yet.
        if (noMorePages || sequenceId != currentSequenceId.get() + pages.size()) {
            return ImmutableList.of();
        }

        // The page supplier has incremented the page reference count, and addPages below also increments
        // the reference count, so the caller drops the page supplier reference. Dereferencing is performed
        // outside of synchronized to avoid making a callback while holding a lock.
        List<SerializedPageReference> pageReferences = pagesSupplier.getPages(maxSize);

        // add the pages to this buffer, which will increase the reference count
        addPages(pageReferences);

        // check for no more pages
        if (!pagesSupplier.mayHaveMorePages()) {
            noMorePages = true;
        }
        return pageReferences;
    }

    private void processRead(PendingRead pendingRead)
    {
        assertNotHoldsLock("Cannot process pending read while holding a lock on this");

        if (pendingRead.getResultFuture().isDone()) {
            return;
        }

        BufferResult bufferResult;
        if (pendingRead.isReadAhead()) {
            bufferResult = processReadAhead(pendingRead.getSequenceId(), pendingRead.getMaxSize().toBytes());
        }
        else {
            bufferResult = processRead(pendingRead.getSequenceId(), pendingRead.getMaxSize());
        }
        pendingRead.getResultFuture().set(bufferResult);
    }

    /**
     * @return a result with at least one page if we have pages in buffer, empty result otherwise
     */
    private synchronized BufferResult processRead(long sequenceId, DataSize maxSize)
    {
        // When pages are added to the partition buffer they are effectively
        // assigned an id starting from zero. When a read is processed, the
        // "token" is the id of the page to start the read from, so the first
        // step of the read is to acknowledge, and drop all pages up to the
        // provided sequenceId.  Then pages starting from the sequenceId are
        // returned with the sequenceId of the next page to read.
        //
        // Since the buffer API is asynchronous there are a number of problems
        // that can occur our of order request (typically from retries due to
        // request failures):
        // - Request to read pages that have already been acknowledged.
        //   Simply, send an result with no pages and the requested sequenceId,
        //   and since the client has already acknowledge the pages, it will
        //   ignore the out of order response.
        // - Request to read after the buffer has been destroyed.  When the
        //   buffer is destroyed all pages are dropped, so the read sequenceId
        //   appears to be off the end of the queue.  Normally a read past the
        //   end of the queue would be an error, but this specific case is
        //   detected and handled.  The client is sent an empty response with
        //   the finished flag set and next token is the max acknowledged page
        //   when the buffer is destroyed.
        //

        // if request is for pages before the current position, just return an empty result
        if (sequenceId < currentSequenceId.get()) {
            return emptyResults(taskInstanceId, sequenceId, false);
        }

        // if this buffer is finished, notify the client of this, so the client
        // will destroy this buffer
        if (pages.isEmpty() && noMorePages) {
            return emptyResults(taskInstanceId, currentSequenceId.get(), true);
        }

        // if request is for pages after the current position, there is a bug somewhere
        // a read call is always proceeded by acknowledge pages, which
        // will advance the sequence id to at least the request position, unless
        // the buffer is destroyed, and in that case the buffer will be empty with
        // no more pages set, which is checked above
        verify(sequenceId == currentSequenceId.get(), "Invalid sequence id");

        // read the new pages
        long maxBytes = maxSize.toBytes();
        List<Slice> result = new ArrayList<>();
        long bytes = 0;

        for (SerializedPageReference page : pages) {
            bytes += page.getRetainedSizeInBytes();
            // break (and don't add) if this page would exceed the limit
            if (!result.isEmpty() && bytes > maxBytes) {
                break;
            }
            result.add(page.getSerializedPage());
        }
        return new BufferResult(taskInstanceId, sequenceId, sequenceId + result.size(), false, result);
    }

    /**
     * @return a result with at least one page if we have pages in buffer past the sequence id, empty result otherwise
     */
    private synchronized BufferResult processReadAhead(long sequenceId, long maxBytes)
    {
        // pages before the current position were acknowledged, so the client already has them
        long firstPageSequenceId = currentSequenceId.get();
        if (sequenceId < firstPageSequenceId) {
            return emptyResults(taskInstanceId, sequenceId, false);
        }

        // if every page was read, and there will be no more, notify the client of this, so the client
        // will destroy this buffer; a destroyed buffer has no pages, so a read past the pages it had is complete too
        if (sequenceId - firstPageSequenceId >= pages.size()) {
            return emptyResults(taskInstanceId, sequenceId, noMorePages);
        }

        // read the new pages, limited by the serialized size the client can take
        List<Slice> result = new ArrayList<>();
        long bytes = 0;
        for (int index = toIntExact(sequenceId - firstPageSequenceId); index < pages.size(); index++) {
            Slice page = pages.get(index).getSerializedPage();
            bytes += page.length();
            // break (and don't add) if this page would exceed the limit
            if (!result.isEmpty() && bytes > maxBytes) {
                break;
            }
            result.add(page);
        }
        return new BufferResult(taskInstanceId, sequenceId, sequenceId + result.size(), false, result);
    }

    /**
     * Drops pages up to the specified sequence id
     */
    public void acknowledgePages(long sequenceId)
    {
        checkArgument(sequenceId >= 0, "Invalid sequence id");
        // Fast path early-return without synchronizing
        if (destroyed.get() || sequenceId < currentSequenceId.get()) {
            return;
        }

        List<SerializedPageReference> removedPages;
        synchronized (this) {
            if (destroyed.get()) {
                return;
            }

            // if pages have already been acknowledged, just ignore this
            long oldCurrentSequenceId = currentSequenceId.get();
            if (sequenceId < oldCurrentSequenceId) {
                return;
            }

            int pagesToRemove = toIntExact(sequenceId - oldCurrentSequenceId);
            checkArgument(pagesToRemove <= pages.size(), "Invalid sequence id");

            removedPages = pages.removeFirst(pagesToRemove);
            long bytesRemoved = 0;
            for (SerializedPageReference removedPage : removedPages) {
                bytesRemoved += removedPage.getRetainedSizeInBytes();
            }

            // update current sequence id
            verify(currentSequenceId.compareAndSet(oldCurrentSequenceId, oldCurrentSequenceId + pagesToRemove));

            // update memory tracking
            verify(bufferedBytes.addAndGet(-bytesRemoved) >= 0);
        }
        //  Dereference pages outside of synchronized block to trigger callbacks
        dereferencePages(removedPages, onPagesReleased);
    }

    @SuppressWarnings("checkstyle:IllegalToken")
    private void assertNotHoldsLock(String message)
    {
        assert !Thread.holdsLock(this) : message;
    }

    @Override
    public String toString()
    {
        @SuppressWarnings("FieldAccessNotGuarded")
        long sequenceId = currentSequenceId.get();

        @SuppressWarnings("FieldAccessNotGuarded")
        boolean destroyed = this.destroyed.get();

        return toStringHelper(this)
                .add("bufferId", bufferId)
                .add("sequenceId", sequenceId)
                .add("destroyed", destroyed)
                .toString();
    }

    /**
     * The queued pages in sequence order, with constant time access by position, so a read ahead of
     * many unacknowledged pages does not walk them while holding the lock.
     */
    private static final class PageQueue
            implements Iterable<SerializedPageReference>
    {
        private final List<SerializedPageReference> pages = new ArrayList<>();
        // the pages before this position were removed
        private int first;

        public int size()
        {
            return pages.size() - first;
        }

        public boolean isEmpty()
        {
            return size() == 0;
        }

        public SerializedPageReference get(int index)
        {
            return pages.get(first + checkIndex(index, size()));
        }

        public void addAll(Collection<SerializedPageReference> newPages)
        {
            pages.addAll(newPages);
        }

        /**
         * Removes the first pages, and compacts the queue at most once, however many pages are removed.
         */
        public List<SerializedPageReference> removeFirst(int count)
        {
            List<SerializedPageReference> removedPositions = pages.subList(first, first + count);
            List<SerializedPageReference> removed = ImmutableList.copyOf(removedPositions);
            removedPositions.replaceAll(_ -> null);
            first += count;
            // the removed positions are dropped once they outnumber the queued pages, which keeps removal constant time on average
            if (first >= pages.size() - first) {
                pages.subList(0, first).clear();
                first = 0;
            }
            return removed;
        }

        public List<SerializedPageReference> removeAll()
        {
            List<SerializedPageReference> removed = ImmutableList.copyOf(pages.subList(first, pages.size()));
            pages.clear();
            first = 0;
            return removed;
        }

        @Override
        public Iterator<SerializedPageReference> iterator()
        {
            return pages.subList(first, pages.size()).iterator();
        }
    }

    @Immutable
    private static class PendingRead
    {
        private final long taskInstanceId;
        private final long sequenceId;
        private final DataSize maxSize;
        // the reader of a read ahead; a read that acknowledges the pages before it has none
        private final OptionalLong readerId;
        private final SettableFuture<BufferResult> resultFuture = SettableFuture.create();

        private PendingRead(long taskInstanceId, long sequenceId, DataSize maxSize, OptionalLong readerId)
        {
            this.taskInstanceId = taskInstanceId;
            this.sequenceId = sequenceId;
            this.maxSize = maxSize;
            this.readerId = requireNonNull(readerId, "readerId is null");
        }

        public long getSequenceId()
        {
            return sequenceId;
        }

        public DataSize getMaxSize()
        {
            return maxSize;
        }

        public boolean isReadAhead()
        {
            return readerId.isPresent();
        }

        public OptionalLong getReaderId()
        {
            return readerId;
        }

        public SettableFuture<BufferResult> getResultFuture()
        {
            return resultFuture;
        }

        public void completeResultFutureWithEmpty()
        {
            resultFuture.set(emptyResults(taskInstanceId, sequenceId, false));
        }
    }

    public interface PagesSupplier
    {
        /**
         * Gets pages up to the specified size limit or a single page that exceeds the size limit.
         */
        List<SerializedPageReference> getPages(DataSize maxSize);

        /**
         * @return true if more pages may be produced; false otherwise
         */
        boolean mayHaveMorePages();
    }
}
