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
package io.trino.exchange;

import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.execution.TaskId;
import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.execution.v2.spill.SpillSegmentStore;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.OperatorInfo;
import jakarta.annotation.Nullable;

import java.util.ArrayDeque;
import java.util.List;
import java.util.Queue;

import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.Futures.nonCancellationPropagating;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.execution.v2.spill.SpillRunHints.ReadPattern.READ_ONCE;
import static java.util.Objects.requireNonNull;

/**
 * Reads the parts of a checkpoint that are for one task, several at a time.
 */
public class CheckpointExchangeDataSource
        implements ExchangeDataSource
{
    // Enough for two reads of whole segments while the operators work on the pages of a third one
    private static final long MAX_BUFFERED_BYTES = DataSize.of(96, MEGABYTE).toBytes();
    // Parts of segments can be small, and every read is a request to the object storage
    private static final int MAX_CONCURRENT_READS = 32;

    private final SpillSegmentStore store;
    private final LocalMemoryContext memoryContext;

    @GuardedBy("this")
    private final Queue<UnreadRange> unreadRanges = new ArrayDeque<>();
    @GuardedBy("this")
    private final Queue<Slice> pages = new ArrayDeque<>();
    @GuardedBy("this")
    private long pageBytes;
    @GuardedBy("this")
    private long readingBytes;
    @GuardedBy("this")
    private int activeReads;
    @GuardedBy("this")
    private boolean noMoreInputs;
    @GuardedBy("this")
    private boolean closed;
    @GuardedBy("this")
    @Nullable
    private Throwable failure;
    @GuardedBy("this")
    private SettableFuture<Void> blocked = SettableFuture.create();

    public CheckpointExchangeDataSource(SpillSegmentStore store, LocalMemoryContext memoryContext)
    {
        this.store = requireNonNull(store, "store is null");
        this.memoryContext = requireNonNull(memoryContext, "memoryContext is null");
    }

    /**
     * The storage has already decrypted the pages.
     */
    @Override
    public boolean usesExternalStorage()
    {
        return false;
    }

    @Override
    public Slice pollPage()
    {
        Slice page;
        synchronized (this) {
            throwIfFailed();
            page = pages.poll();
            if (page == null) {
                return null;
            }
            pageBytes -= page.getRetainedSize();
        }
        readRanges();
        return page;
    }

    @Override
    public synchronized boolean isFinished()
    {
        return closed || (failure == null && noMoreInputs && unreadRanges.isEmpty() && readingBytes == 0 && pages.isEmpty());
    }

    @Override
    public synchronized void throwIfFailed()
    {
        if (failure != null && !closed) {
            throwIfUnchecked(failure);
            throw new RuntimeException(failure);
        }
    }

    @Override
    public synchronized ListenableFuture<Void> isBlocked()
    {
        if (failure != null || !pages.isEmpty() || isFinished()) {
            return immediateVoidFuture();
        }
        if (blocked.isDone()) {
            blocked = SettableFuture.create();
        }
        return nonCancellationPropagating(blocked);
    }

    @Override
    public void addInput(ExchangeInput input)
    {
        CheckpointExchangeInput checkpoint = (CheckpointExchangeInput) input;
        synchronized (this) {
            if (closed) {
                return;
            }
            checkpoint.ranges().forEach(range -> unreadRanges.add(new UnreadRange(checkpoint.taskId(), range)));
        }
        readRanges();
    }

    @Override
    public void noMoreInputs()
    {
        SettableFuture<Void> unblocked;
        synchronized (this) {
            noMoreInputs = true;
            unblocked = blocked;
        }
        unblocked.set(null);
    }

    private void readRanges()
    {
        while (true) {
            UnreadRange unread;
            long bytes;
            synchronized (this) {
                updateMemoryUsage();
                unread = unreadRanges.peek();
                if (closed || failure != null || unread == null) {
                    return;
                }
                // While a read runs, it holds the stored bytes and the pages
                bytes = 2 * unread.range().length();
                long bufferedBytes = pageBytes + readingBytes;
                if (activeReads == MAX_CONCURRENT_READS || (bufferedBytes > 0 && bufferedBytes + bytes > MAX_BUFFERED_BYTES)) {
                    return;
                }
                unreadRanges.remove();
                activeReads++;
                readingBytes += bytes;
                updateMemoryUsage();
            }
            CheckpointRange range = unread.range();
            SpillRunHandle handle = store.attachSegment(range.segment(), unread.taskId(), READ_ONCE);
            Futures.addCallback(
                    store.readPages(handle, range.offset(), range.length()),
                    new FutureCallback<>()
                    {
                        @Override
                        public void onSuccess(List<Slice> pages)
                        {
                            store.deleteSegment(handle);
                            readFinished(pages, bytes);
                        }

                        @Override
                        public void onFailure(Throwable failure)
                        {
                            store.deleteSegment(handle);
                            readFailed(failure);
                        }
                    },
                    directExecutor());
        }
    }

    private void readFinished(List<Slice> newPages, long bytes)
    {
        SettableFuture<Void> unblocked;
        synchronized (this) {
            activeReads--;
            readingBytes -= bytes;
            if (closed) {
                return;
            }
            for (Slice page : newPages) {
                pages.add(page);
                pageBytes += page.getRetainedSize();
            }
            try {
                updateMemoryUsage();
            }
            catch (Throwable e) {
                // The query is at its memory limit. This is not the thread of a driver, so nobody else would fail the task.
                failure = e;
            }
            unblocked = blocked;
        }
        unblocked.set(null);
    }

    private void readFailed(Throwable failure)
    {
        SettableFuture<Void> unblocked;
        synchronized (this) {
            if (this.failure == null) {
                this.failure = failure;
            }
            unblocked = blocked;
        }
        unblocked.set(null);
    }

    @GuardedBy("this")
    private void updateMemoryUsage()
    {
        // The memory context belongs to an operator that may be gone once this is closed
        if (!closed) {
            memoryContext.setBytes(pageBytes + readingBytes);
        }
    }

    @Override
    public OperatorInfo getInfo()
    {
        return null;
    }

    @Override
    public void close()
    {
        SettableFuture<Void> unblocked;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            unreadRanges.clear();
            pages.clear();
            pageBytes = 0;
            memoryContext.setBytes(0);
            unblocked = blocked;
        }
        unblocked.set(null);
    }

    private record UnreadRange(TaskId taskId, CheckpointRange range) {}
}
