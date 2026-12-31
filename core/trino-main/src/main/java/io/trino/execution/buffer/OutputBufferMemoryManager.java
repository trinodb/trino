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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.stats.TDigest;
import io.airlift.units.Duration;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.plugin.base.metrics.DurationTiming;
import io.trino.plugin.base.util.Lazy;
import io.trino.spi.metrics.Metrics;
import jakarta.annotation.Nullable;

import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.trino.execution.buffer.OutputBufferInfo.BUFFER_FULL_TIME_METRIC_NAME;
import static io.trino.execution.buffer.OutputBufferInfo.MEMORY_BLOCKED_TIME_METRIC_NAME;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * OutputBufferMemoryManager will block when any condition below holds
 * - the number of buffered bytes exceeds maxBufferedBytes and blockOnFull is true
 * - the memory pool is exhausted
 */
@ThreadSafe
final class OutputBufferMemoryManager
{
    private static final ListenableFuture<Void> NOT_BLOCKED = immediateVoidFuture();

    private final long maxBufferedBytes;
    private final AtomicLong bufferedBytes = new AtomicLong();
    private final AtomicLong peakMemoryUsage = new AtomicLong();

    @GuardedBy("this")
    private boolean closed;
    // guarded by "this" for updates
    @Nullable
    private volatile SettableFuture<Void> bufferBlockedFuture;
    // guarded by "this" for updates
    private volatile ListenableFuture<Void> blockedOnMemory = NOT_BLOCKED;

    private final Ticker ticker;

    private final AtomicBoolean blockOnFull = new AtomicBoolean(true);

    private final Lazy<LocalMemoryContext> memoryContextSupplier;
    private final Executor notificationExecutor;

    @GuardedBy("this")
    private final TDigest bufferUtilization = new TDigest();
    @GuardedBy("this")
    private long lastRecordTime;
    @GuardedBy("this")
    private double lastBufferUtilization;
    @GuardedBy("this")
    private boolean lastBufferFull;
    @GuardedBy("this")
    private boolean lastBlockedOnMemory;
    @GuardedBy("this")
    private long bufferFullTimeNanos;
    @GuardedBy("this")
    private long memoryBlockedTimeNanos;

    public OutputBufferMemoryManager(long maxBufferedBytes, Lazy<LocalMemoryContext> memoryContextSupplier, Executor notificationExecutor)
    {
        this(maxBufferedBytes, memoryContextSupplier, notificationExecutor, Ticker.systemTicker());
    }

    @VisibleForTesting
    OutputBufferMemoryManager(long maxBufferedBytes, Lazy<LocalMemoryContext> memoryContextSupplier, Executor notificationExecutor, Ticker ticker)
    {
        requireNonNull(memoryContextSupplier, "memoryContextSupplier is null");
        checkArgument(maxBufferedBytes > 0, "maxBufferedBytes must be > 0");
        this.maxBufferedBytes = maxBufferedBytes;
        this.memoryContextSupplier = requireNonNull(memoryContextSupplier, "memoryContextSupplier is null");
        this.notificationExecutor = requireNonNull(notificationExecutor, "notificationExecutor is null");
        this.ticker = requireNonNull(ticker, "ticker is null");
        this.lastRecordTime = ticker.read();
        this.lastBufferUtilization = 0;
    }

    public void updateMemoryUsage(long bytesAdded)
    {
        // If the memoryContext doesn't exist, the task is probably already
        // aborted, so we can just return (see the comment in getMemoryContextOrNull()).
        LocalMemoryContext memoryContext = getMemoryContextOrNull();
        if (memoryContext == null) {
            return;
        }

        ListenableFuture<Void> waitForMemory = null;
        SettableFuture<Void> notifyUnblocked = null;
        final long currentBufferedBytes;
        synchronized (this) {
            // If closed is true, that means the task is completed. In that state,
            // the output buffers already ignore the newly added pages, and therefore
            // we can also safely ignore any calls after OutputBufferMemoryManager is closed.
            if (closed) {
                return;
            }

            currentBufferedBytes = bufferedBytes.accumulateAndGet(bytesAdded, (bufferedBytes, delta) -> {
                long result = bufferedBytes + delta;
                checkArgument(result >= 0, "bufferedBytes (%s) plus delta (%s) would be negative", bufferedBytes, delta);
                return result;
            });
            ListenableFuture<Void> blockedOnMemory = memoryContext.setBytes(currentBufferedBytes);
            if (!blockedOnMemory.isDone()) {
                if (this.blockedOnMemory != blockedOnMemory) {
                    this.blockedOnMemory = blockedOnMemory;
                    waitForMemory = blockedOnMemory; // only register a callback when blocked and the future is different
                }
            }
            else {
                this.blockedOnMemory = NOT_BLOCKED;
                if (!isBufferFull()) {
                    // Complete future in a new thread to avoid making a callback on the caller thread.
                    // This make is easier for callers to use this class since they can update the memory
                    // usage while holding locks.
                    notifyUnblocked = this.bufferBlockedFuture;
                    this.bufferBlockedFuture = null;
                }
            }
            recordBufferState(currentBufferedBytes);
        }
        // Reduce contention by reading first and only updating if the new value might become the maximum (uncommon)
        if (currentBufferedBytes > peakMemoryUsage.get()) {
            peakMemoryUsage.accumulateAndGet(currentBufferedBytes, Math::max);
        }
        // Notify listeners outside of the critical section
        notifyListener(notifyUnblocked);
        if (waitForMemory != null) {
            waitForMemory.addListener(this::onMemoryAvailable, notificationExecutor);
        }
    }

    private synchronized void recordBufferState(long currentBufferedBytes)
    {
        long recordTime = ticker.read();
        long elapsed = recordTime - lastRecordTime;
        // TDigest rejects non-positive weights
        if (elapsed > 0) {
            bufferUtilization.add(lastBufferUtilization, elapsed);
            if (lastBufferFull) {
                bufferFullTimeNanos += elapsed;
            }
            if (lastBlockedOnMemory) {
                memoryBlockedTimeNanos += elapsed;
            }
            lastRecordTime = recordTime;
        }
        lastBufferUtilization = getUtilization(currentBufferedBytes);
        // the blocking state that holds from now until the next recording
        lastBufferFull = isBufferFull();
        lastBlockedOnMemory = !blockedOnMemory.isDone();
    }

    public ListenableFuture<Void> getBufferBlockedFuture()
    {
        ListenableFuture<Void> bufferBlockedFuture = this.bufferBlockedFuture;
        if (bufferBlockedFuture == null) {
            if (blockedOnMemory.isDone() && !isBufferFull()) {
                return NOT_BLOCKED;
            }
            synchronized (this) {
                if (this.bufferBlockedFuture == null) {
                    if (blockedOnMemory.isDone() && !isBufferFull()) {
                        return NOT_BLOCKED;
                    }
                    this.bufferBlockedFuture = SettableFuture.create();
                }
                return this.bufferBlockedFuture;
            }
        }
        return bufferBlockedFuture;
    }

    public void setNoBlockOnFull()
    {
        SettableFuture<Void> future = null;
        synchronized (this) {
            blockOnFull.set(false);
            recordBufferState(bufferedBytes.get());

            if (blockedOnMemory.isDone()) {
                future = this.bufferBlockedFuture;
                this.bufferBlockedFuture = null;
            }
        }
        // Complete future in a new thread to avoid making a callback on the caller thread.
        notifyListener(future);
    }

    public long getBufferedBytes()
    {
        return bufferedBytes.get();
    }

    public double getUtilization()
    {
        return getUtilization(bufferedBytes.get());
    }

    private double getUtilization(long currentBufferedBytes)
    {
        return currentBufferedBytes / (double) maxBufferedBytes;
    }

    public synchronized TDigest getUtilizationHistogram()
    {
        // always get most up to date histogram
        recordBufferState(bufferedBytes.get());
        return TDigest.copyOf(bufferUtilization);
    }

    public synchronized Metrics getMetrics()
    {
        // always get most up to date blocked times
        recordBufferState(bufferedBytes.get());
        return new Metrics(ImmutableMap.of(
                BUFFER_FULL_TIME_METRIC_NAME, new DurationTiming(new Duration(bufferFullTimeNanos, NANOSECONDS)),
                MEMORY_BLOCKED_TIME_METRIC_NAME, new DurationTiming(new Duration(memoryBlockedTimeNanos, NANOSECONDS))));
    }

    public boolean isOverutilized()
    {
        return isBufferFull();
    }

    private boolean isBufferFull()
    {
        return bufferedBytes.get() > maxBufferedBytes && blockOnFull.get();
    }

    @VisibleForTesting
    void onMemoryAvailable()
    {
        SettableFuture<Void> future;
        synchronized (this) {
            // record the end of the memory wait even if the buffer stays full
            recordBufferState(bufferedBytes.get());
            // skip notifying listeners if the buffer is full or the current memory future is not completed
            if (isBufferFull() || !blockedOnMemory.isDone()) {
                return;
            }
            future = this.bufferBlockedFuture;
            this.bufferBlockedFuture = null;
        }
        // notify listeners if the buffer is not full
        notifyListener(future);
    }

    public long getPeakMemoryUsage()
    {
        return peakMemoryUsage.get();
    }

    public synchronized void close()
    {
        updateMemoryUsage(-bufferedBytes.get());
        LocalMemoryContext memoryContext = getMemoryContextOrNull();
        if (memoryContext != null) {
            memoryContext.close();
        }
        closed = true;
    }

    private void notifyListener(@Nullable SettableFuture<Void> future)
    {
        if (future != null) {
            notificationExecutor.execute(() -> future.set(null));
        }
    }

    @Nullable
    private LocalMemoryContext getMemoryContextOrNull()
    {
        try {
            return memoryContextSupplier.get();
        }
        catch (RuntimeException _) {
            // This is possible with races, e.g., a task is created and then immediately aborted,
            // so that the task context hasn't been created yet (as a result there's no memory context available).
            return null;
        }
    }
}
