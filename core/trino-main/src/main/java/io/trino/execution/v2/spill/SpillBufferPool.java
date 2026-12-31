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
package io.trino.execution.v2.spill;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.spi.TrinoException;
import io.trino.spi.UncheckedCloseable;

import java.util.ArrayDeque;
import java.util.List;
import java.util.Optional;
import java.util.Queue;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.trino.spi.StandardErrorCode.SERVER_SHUTTING_DOWN;
import static java.lang.Math.clamp;

/// Memory for remote spill IO that is charged to no query. The pool only counts
/// bytes. The buffers are allocated by whoever holds a lease, and by the store's
/// client on its behalf.
///
/// Whatever the holder of a lease waits for must not itself wait for a lease.
/// So a driver waits for one lease at a time, and only while it holds no other
/// lease that it waited for.
@ThreadSafe
final class SpillBufferPool
{
    private final long capacityBytes;

    // Below zero while a lease larger than the pool is out.
    @GuardedBy("this")
    private long freeBytes;
    @GuardedBy("this")
    private final Queue<Lease> waiting = new ArrayDeque<>();
    @GuardedBy("this")
    private boolean closed;

    SpillBufferPool(long capacityBytes)
    {
        checkArgument(capacityBytes >= 0, "capacityBytes is negative: %s", capacityBytes);
        this.capacityBytes = capacityBytes;
        this.freeBytes = capacityBytes;
    }

    /// Bytes on lease now.
    synchronized long leasedBytes()
    {
        return capacityBytes - freeBytes;
    }

    /// Whether someone waits for a lease.
    synchronized boolean hasWaiting()
    {
        return !waiting.isEmpty();
    }

    /// Ask for a lease. Requests are granted in order, and one that is larger
    /// than the pool gets the pool to itself. Close the lease even when no
    /// longer waiting for it, which gives back whatever was or is being granted.
    Lease request(long bytes)
    {
        checkArgument(bytes >= 0, "bytes is negative: %s", bytes);
        Lease lease = new Lease(bytes, LeaseState.WAITING);
        List<Lease> granted;
        synchronized (this) {
            if (closed) {
                throw shuttingDown();
            }
            waiting.add(lease);
            granted = grantWaiting();
        }
        granted.forEach(Lease::signalGranted);
        return lease;
    }

    /// Take up to `maxBytes`, but leave `reservedBytes` of the pool to others,
    /// without waiting. Nothing when no more than that is free.
    synchronized Lease takeAvailable(long maxBytes, long reservedBytes)
    {
        checkArgument(maxBytes >= 0, "maxBytes is negative: %s", maxBytes);
        checkArgument(reservedBytes >= 0, "reservedBytes is negative: %s", reservedBytes);
        long bytes = clamp(freeBytes - reservedBytes, 0, maxBytes);
        freeBytes -= bytes;
        return new Lease(bytes, LeaseState.GRANTED);
    }

    /// Take all of `bytes`, or nothing when the pool does not have that much, without waiting.
    synchronized Optional<Lease> tryTake(long bytes)
    {
        checkArgument(bytes >= 0, "bytes is negative: %s", bytes);
        if (bytes > freeBytes) {
            return Optional.empty();
        }
        freeBytes -= bytes;
        return Optional.of(new Lease(bytes, LeaseState.GRANTED));
    }

    /// Fail every waiting and later request. Granted leases stay valid.
    void close()
    {
        List<Lease> failed;
        synchronized (this) {
            closed = true;
            failed = ImmutableList.copyOf(waiting);
            waiting.clear();
            failed.forEach(lease -> lease.state = LeaseState.CLOSED);
        }
        failed.forEach(lease -> lease.granted.setException(shuttingDown()));
    }

    /// The caller signals the returned leases after it leaves the lock, because
    /// that runs the listeners of their waiters.
    @GuardedBy("this")
    private List<Lease> grantWaiting()
    {
        ImmutableList.Builder<Lease> granted = ImmutableList.builder();
        while (!waiting.isEmpty() && (waiting.peek().bytes <= freeBytes || freeBytes == capacityBytes)) {
            Lease lease = waiting.remove();
            freeBytes -= lease.bytes;
            lease.state = LeaseState.GRANTED;
            granted.add(lease);
        }
        return granted.build();
    }

    private void close(Lease lease)
    {
        List<Lease> granted;
        synchronized (this) {
            switch (lease.state) {
                case WAITING -> waiting.remove(lease);
                case GRANTED -> freeBytes += lease.bytes;
                case CLOSED -> {
                    return;
                }
            }
            lease.state = LeaseState.CLOSED;
            // A canceled request may have held up smaller ones behind it.
            granted = grantWaiting();
        }
        granted.forEach(Lease::signalGranted);
    }

    private void shrink(Lease lease, long bytes)
    {
        List<Lease> granted;
        synchronized (this) {
            checkState(lease.state == LeaseState.GRANTED, "Lease is %s", lease.state);
            checkArgument(bytes >= 0 && bytes <= lease.bytes, "Cannot shrink a lease of %s bytes to %s", lease.bytes, bytes);
            freeBytes += lease.bytes - bytes;
            lease.bytes = bytes;
            granted = grantWaiting();
        }
        granted.forEach(Lease::signalGranted);
    }

    private static TrinoException shuttingDown()
    {
        return new TrinoException(SERVER_SHUTTING_DOWN, "Spill storage is shut down");
    }

    private enum LeaseState
    {
        WAITING,
        GRANTED,
        CLOSED,
    }

    final class Lease
            implements UncheckedCloseable
    {
        @GuardedBy("SpillBufferPool.this")
        private long bytes;
        private final SettableFuture<Void> granted = SettableFuture.create();
        @GuardedBy("SpillBufferPool.this")
        private LeaseState state;

        private Lease(long bytes, LeaseState state)
        {
            this.bytes = bytes;
            this.state = state;
            if (state == LeaseState.GRANTED) {
                signalGranted();
            }
        }

        long bytes()
        {
            synchronized (SpillBufferPool.this) {
                return bytes;
            }
        }

        /// Give back all but `bytes` of a granted lease.
        void shrinkTo(long bytes)
        {
            SpillBufferPool.this.shrink(this, bytes);
        }

        ListenableFuture<Void> granted()
        {
            return granted;
        }

        private void signalGranted()
        {
            granted.set(null);
        }

        @Override
        public void close()
        {
            SpillBufferPool.this.close(this);
        }
    }
}
