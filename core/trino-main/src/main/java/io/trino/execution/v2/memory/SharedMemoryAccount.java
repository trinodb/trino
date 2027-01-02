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
package io.trino.execution.v2.memory;

import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.execution.TaskId;
import io.trino.execution.v2.memory.DynamicQueryBudget.SharedAccountParticipant;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.spi.UncheckedCloseable;
import jakarta.annotation.Nullable;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.Future;
import java.util.function.Consumer;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.operator.Operator.NOT_BLOCKED;
import static java.lang.Math.max;
import static java.util.Objects.requireNonNull;

/// Thread-safe exact memory account for cross-driver or task-scoped V2 owners
/// (hash build tables, exchanges, output buffers, and page partitioners).
/// Reserves directly through [DynamicQueryBudget]'s untagged pool path and
/// publishes exact bytes lock-free via opaque stores.
@ThreadSafe
public final class SharedMemoryAccount
        implements LocalMemoryContext, SharedAccountParticipant
{
    private static final VarHandle PUBLISHED_USED;
    private static final VarHandle PUBLISHED_PEAK;

    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            PUBLISHED_USED = lookup.findVarHandle(SharedMemoryAccount.class, "publishedUsedBytes", long.class);
            PUBLISHED_PEAK = lookup.findVarHandle(SharedMemoryAccount.class, "publishedPeakBytes", long.class);
        }
        catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private final TaskId taskId;
    private final String tag;
    private final LeaseGrantor grantor;
    @Nullable
    private final V2TaskMemory taskMemory;
    @Nullable
    private final Consumer<SharedMemoryAccount> onClose;
    private final UncheckedCloseable accountRegistration;

    /// The bytes the owner holds. After [#close] they no longer count as reserved, but the owner may still release them.
    @GuardedBy("this")
    private long usedBytes;
    @GuardedBy("this")
    private long peakBytes;
    @GuardedBy("this")
    private boolean closed;

    private volatile long publishedUsedBytes;
    private volatile long publishedPeakBytes;
    private volatile ListenableFuture<Void> blockedFuture = NOT_BLOCKED;

    SharedMemoryAccount(
            TaskId taskId,
            String tag,
            LeaseGrantor grantor,
            @Nullable V2TaskMemory taskMemory,
            @Nullable Consumer<SharedMemoryAccount> onClose)
    {
        this.taskId = requireNonNull(taskId, "taskId is null");
        this.tag = requireNonNull(tag, "tag is null");
        this.grantor = requireNonNull(grantor, "grantor is null");
        this.taskMemory = taskMemory;
        this.onClose = onClose;
        this.accountRegistration = grantor.registerSharedAccount(this);
    }

    @Override
    public String tag()
    {
        return tag;
    }

    @Override
    public long usedBytesOpaque()
    {
        return (long) PUBLISHED_USED.getOpaque(this);
    }

    /// Called only by this account's own reserve or tryReserve path through [LeaseGrantor]
    /// while holding `this`'s monitor.
    void publishUsedOpaque(long bytes)
    {
        PUBLISHED_USED.setOpaque(this, bytes);
    }

    public long peakBytesOpaque()
    {
        return (long) PUBLISHED_PEAK.getOpaque(this);
    }

    public ListenableFuture<Void> blockedFuture()
    {
        ListenableFuture<Void> current = blockedFuture;
        return current.state() == Future.State.SUCCESS ? NOT_BLOCKED : current;
    }

    @Override
    public long getBytes()
    {
        return usedBytesOpaque();
    }

    @Override
    public ListenableFuture<Void> setBytes(long bytes)
    {
        checkArgument(bytes >= 0, "bytes cannot be negative: %s", bytes);
        long freeOutsideLock = 0;
        ListenableFuture<Void> result;
        synchronized (this) {
            if (closed) {
                // Closing returned all memory, but the owner may still release its bytes in several steps
                if (bytes <= usedBytes) {
                    usedBytes = bytes;
                    return NOT_BLOCKED;
                }
                throw new IllegalStateException("SharedMemoryAccount is already closed");
            }
            long delta = bytes - usedBytes;
            if (delta == 0) {
                return NOT_BLOCKED;
            }
            if (delta > 0) {
                result = reserveLocked(bytes, delta);
            }
            else {
                applyLocalLocked(bytes, delta);
                freeOutsideLock = -delta;
                result = NOT_BLOCKED;
            }
        }
        if (freeOutsideLock > 0) {
            grantor.free(taskId, freeOutsideLock);
        }
        return result;
    }

    @Override
    public ListenableFuture<Void> addBytes(long delta)
    {
        long target;
        synchronized (this) {
            if (closed) {
                if (delta <= 0) {
                    usedBytes = max(0, usedBytes + delta);
                    return NOT_BLOCKED;
                }
                throw new IllegalStateException("SharedMemoryAccount is already closed");
            }
            target = Math.addExact(usedBytes, delta);
            checkArgument(target >= 0, "bytes cannot be negative: %s", target);
            if (delta == 0) {
                return NOT_BLOCKED;
            }
            if (delta > 0) {
                return reserveLocked(target, delta);
            }
            applyLocalLocked(target, delta);
        }
        grantor.free(taskId, -delta);
        return NOT_BLOCKED;
    }

    @GuardedBy("this")
    private ListenableFuture<Void> reserveLocked(long target, long delta)
    {
        long previous = usedBytes;
        ListenableFuture<Void> result;
        try {
            result = grantor.reserveShared(this, taskId, target, delta);
        }
        catch (Throwable failure) {
            PUBLISHED_USED.setOpaque(this, previous);
            throw failure;
        }
        applyLocalLocked(target, delta);
        if (result.state() != Future.State.SUCCESS) {
            blockedFuture = result;
        }
        return result;
    }

    @Override
    public boolean trySetBytes(long bytes)
    {
        checkArgument(bytes >= 0, "bytes cannot be negative: %s", bytes);
        long freeOutsideLock = 0;
        synchronized (this) {
            if (closed) {
                if (bytes == 0) {
                    usedBytes = 0;
                    return true;
                }
                throw new IllegalStateException("SharedMemoryAccount is already closed");
            }
            long delta = bytes - usedBytes;
            if (delta == 0) {
                return true;
            }
            if (delta > 0) {
                if (!grantor.tryReserveShared(this, taskId, bytes, delta)) {
                    return false;
                }
                applyLocalLocked(bytes, delta);
                return true;
            }
            applyLocalLocked(bytes, delta);
            freeOutsideLock = -delta;
        }
        grantor.free(taskId, freeOutsideLock);
        return true;
    }

    @Override
    public void close()
    {
        long toFree;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            blockedFuture = NOT_BLOCKED;
            toFree = usedBytes;
            PUBLISHED_USED.setOpaque(this, 0L);
            if (toFree > 0 && taskMemory != null) {
                taskMemory.recordReservedDelta(-toFree);
            }
        }
        try {
            if (toFree > 0) {
                grantor.free(taskId, toFree);
            }
        }
        finally {
            accountRegistration.close();
            if (onClose != null) {
                onClose.accept(this);
            }
        }
    }

    @GuardedBy("this")
    private void applyLocalLocked(long nextBytes, long delta)
    {
        usedBytes = nextBytes;
        PUBLISHED_USED.setOpaque(this, nextBytes);
        if (nextBytes > peakBytes) {
            peakBytes = nextBytes;
            PUBLISHED_PEAK.setOpaque(this, nextBytes);
        }
        if (taskMemory != null) {
            taskMemory.recordReservedDelta(delta);
        }
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("tag", tag)
                .add("usedBytes", usedBytesOpaque())
                .toString();
    }
}
