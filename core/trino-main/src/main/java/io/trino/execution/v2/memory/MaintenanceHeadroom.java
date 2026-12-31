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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.AbstractFuture;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.spi.UncheckedCloseable;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static java.util.Objects.requireNonNull;

/// A fixed worker-wide reserve, carved out of the memory pool, that funds
/// spill writes, compaction and merges from one spilled run to another.
/// Ordinary query growth can never use it, so a query at its budget can
/// always make room by spilling.
///
/// A driver holds at most one ticket. While it holds one it must not grow
/// its query charge or emit output, and it may wait only for spill IO, for disk
/// space that caches give back to spill, and for the buffers of remote spill:
/// never for input, output credit, query memory or another ticket.
@ThreadSafe
public final class MaintenanceHeadroom
{
    public static final MaintenanceHeadroom NONE = new MaintenanceHeadroom(0);

    private static final Comparator<Waiter> WAITER_COMPARATOR = Comparator
            .comparingInt((Waiter waiter) -> waiter.priority.rank())
            .reversed()
            .thenComparingLong(waiter -> waiter.sequence);

    public interface Ticket
            extends UncheckedCloseable
    {
        long bytes();

        /// Idempotent. Close only after every writer or reader funded by
        /// this ticket has closed and dropped its pages; closing wakes the
        /// next waiter.
        @Override
        void close();
    }

    private final long maxBytes;
    private final long maxTicketBytes;

    @GuardedBy("this")
    private long availableBytes;
    @GuardedBy("this")
    private long nextSequence;
    @GuardedBy("this")
    private final PriorityQueue<Waiter> waiters = new PriorityQueue<>(WAITER_COMPARATOR);

    public MaintenanceHeadroom(long maxBytes)
    {
        this(maxBytes, maxBytes);
    }

    public MaintenanceHeadroom(long maxBytes, long maxTicketBytes)
    {
        checkArgument(maxBytes >= 0, "maxBytes must be >= 0: %s", maxBytes);
        checkArgument(maxTicketBytes >= 0 && maxTicketBytes <= maxBytes, "maxTicketBytes (%s) must be in [0, %s]", maxTicketBytes, maxBytes);
        this.maxBytes = maxBytes;
        this.maxTicketBytes = maxTicketBytes;
        this.availableBytes = maxBytes;
    }

    /// Queue for between `minBytes` and `preferredBytes`, granting as much as
    /// is free once at least `minBytes` is, so a merge can widen its fan-in
    /// when the worker is idle and narrow it under contention. Higher
    /// priorities are served first. A caller that stops waiting cancels the
    /// future and closes the ticket if the cancellation lost the race.
    public ListenableFuture<Ticket> acquire(long minBytes, long preferredBytes, ReclaimPriority priority)
    {
        requireNonNull(priority, "priority is null");
        checkArgument(minBytes > 0, "minBytes must be > 0: %s", minBytes);
        checkArgument(preferredBytes >= minBytes, "preferredBytes (%s) must be >= minBytes (%s)", preferredBytes, minBytes);
        checkArgument(minBytes <= maxTicketBytes, "minBytes (%s) exceeds maxTicketBytes (%s)", minBytes, maxTicketBytes);

        long targetBytes = Math.min(preferredBytes, maxTicketBytes);
        List<GrantedWaiter> toWake;
        ListenableFuture<Ticket> result;
        synchronized (this) {
            boolean droppedCancelled = dropCancelledHeadsLocked();
            toWake = droppedCancelled ? drainGrantableLocked() : ImmutableList.of();
            if (availableBytes >= minBytes
                    && (waiters.isEmpty() || priority.isHigherThan(waiters.peek().priority))) {
                long granted = Math.min(availableBytes, targetBytes);
                availableBytes -= granted;
                result = immediateFuture(new TicketImpl(granted));
            }
            else {
                Waiter waiter = new Waiter(minBytes, targetBytes, priority, nextSequence++);
                waiters.add(waiter);
                result = waiter.future;
            }
        }
        completeGrants(toWake);
        return result;
    }

    /// Total headroom reserve configured on this worker.
    public long maxBytes()
    {
        return maxBytes;
    }

    /// The largest ticket a single request can be granted.
    public long maxTicketBytes()
    {
        return maxTicketBytes;
    }

    @VisibleForTesting
    public synchronized long availableBytes()
    {
        return availableBytes;
    }

    private void onWaiterCancelled(Waiter waiter)
    {
        List<GrantedWaiter> toWake;
        synchronized (this) {
            if (waiter.settled) {
                return;
            }
            waiter.settled = true;
            waiters.remove(waiter);
            toWake = drainGrantableLocked();
        }
        completeGrants(toWake);
    }

    @GuardedBy("this")
    private boolean dropCancelledHeadsLocked()
    {
        boolean dropped = false;
        while (!waiters.isEmpty() && waiters.peek().future.isCancelled()) {
            Waiter cancelled = waiters.poll();
            cancelled.settled = true;
            dropped = true;
        }
        return dropped;
    }

    @GuardedBy("this")
    private List<GrantedWaiter> drainGrantableLocked()
    {
        List<GrantedWaiter> grants = ImmutableList.of();
        while (!waiters.isEmpty()) {
            Waiter head = waiters.peek();
            if (head.future.isCancelled()) {
                waiters.poll();
                head.settled = true;
                continue;
            }
            if (availableBytes < head.minBytes) {
                break;
            }
            waiters.poll();
            head.settled = true;
            long granted = Math.min(availableBytes, head.targetBytes);
            availableBytes -= granted;
            if (grants.isEmpty()) {
                grants = new ArrayList<>();
            }
            grants.add(new GrantedWaiter(head, new TicketImpl(granted)));
        }
        return grants;
    }

    private void completeGrants(List<GrantedWaiter> initialGrants)
    {
        List<GrantedWaiter> pending = initialGrants;
        while (!pending.isEmpty()) {
            long reclaimedBytes = 0;
            for (GrantedWaiter grant : pending) {
                if (!grant.waiter.future.grant(grant.ticket)) {
                    if (grant.ticket.markClosed()) {
                        reclaimedBytes += grant.ticket.bytes();
                    }
                }
            }
            if (reclaimedBytes == 0) {
                return;
            }
            synchronized (this) {
                availableBytes += reclaimedBytes;
                pending = drainGrantableLocked();
            }
        }
    }

    private record GrantedWaiter(Waiter waiter, TicketImpl ticket) {}

    private final class Waiter
    {
        private final long minBytes;
        private final long targetBytes;
        private final ReclaimPriority priority;
        private final long sequence;
        private final WaiterFuture future;

        @GuardedBy("MaintenanceHeadroom.this")
        private boolean settled;

        private Waiter(long minBytes, long targetBytes, ReclaimPriority priority, long sequence)
        {
            this.minBytes = minBytes;
            this.targetBytes = targetBytes;
            this.priority = priority;
            this.sequence = sequence;
            this.future = new WaiterFuture(this);
        }
    }

    private final class WaiterFuture
            extends AbstractFuture<Ticket>
    {
        private final Waiter waiter;

        private WaiterFuture(Waiter waiter)
        {
            this.waiter = waiter;
        }

        private boolean grant(Ticket ticket)
        {
            return super.set(ticket);
        }

        @Override
        protected void afterDone()
        {
            if (isCancelled()) {
                onWaiterCancelled(waiter);
            }
        }
    }

    private final class TicketImpl
            implements Ticket
    {
        private final long bytes;
        private final AtomicBoolean closed = new AtomicBoolean();

        private TicketImpl(long bytes)
        {
            this.bytes = bytes;
        }

        @Override
        public long bytes()
        {
            return bytes;
        }

        private boolean markClosed()
        {
            return closed.compareAndSet(false, true);
        }

        @Override
        public void close()
        {
            if (!markClosed()) {
                return;
            }
            List<GrantedWaiter> toWake;
            synchronized (MaintenanceHeadroom.this) {
                availableBytes += bytes;
                toWake = drainGrantableLocked();
            }
            completeGrants(toWake);
        }
    }
}
