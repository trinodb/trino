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
package io.trino.execution.v2;

import com.google.common.util.concurrent.ListenableFuture;
import io.trino.execution.v2.memory.DriverMemoryLease;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.memory.SpillableOwner;
import io.trino.execution.v2.memory.V2OperatorMemory;
import io.trino.execution.v2.memory.V2OperatorMemory.Slot;
import io.trino.plugin.base.util.UncheckedCloseable;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Future;
import java.util.function.LongSupplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static java.util.Objects.requireNonNull;

/**
 * Charges the state of one operator to the task's memory pool. All calls run
 * on the driver thread.
 * <p>
 * Data borrowed during a call stays charged to its producer until the call
 * unwinds. State that outlives a call is either storage the operator builds
 * or a detached copy of its input, and is charged through an allocation:
 * reserve the size the state will reach before it grows, then set the
 * measured size. Never keep a borrowed block by charging it, and never charge
 * state twice.
 * <p>
 * On successful completion an operator releases every allocation and closes
 * every scoped charge, which tests check with {@link #verifyReleased()}.
 * {@link #close()} clears everything on every exit, including failure and
 * cancellation.
 */
public final class OperatorMemory
        implements UncheckedCloseable
{
    private final ExecutionContext context;
    private final DriverMemoryLease lease;
    private final V2OperatorMemory operatorMemory;
    private final Slot chargesSlot;
    private final List<Allocation> allocations = new ArrayList<>();
    private final List<UncheckedCloseable> registrations = new ArrayList<>();
    private long ownedBytes;
    private long charged;
    private volatile boolean closed;
    @Nullable
    private HeadroomTicket activeHeadroom;

    public static OperatorMemory create(ExecutionContext context)
    {
        return new OperatorMemory(context);
    }

    private OperatorMemory(ExecutionContext context)
    {
        this.context = requireNonNull(context, "context is null");
        this.lease = context.memoryLease();
        this.operatorMemory = context.operatorMemory();
        this.chargesSlot = operatorMemory.allocateSlot(OperatorMemory.class.getSimpleName());
    }

    /**
     * A resizable charge for one state structure, under its own tag.
     */
    public Allocation allocate(String tag)
    {
        return allocateCoarse(tag, 1);
    }

    /**
     * A resizable charge rounded up to {@code granularity} bytes (a power of
     * two), suppressing parent memory-context updates within the same step.
     * Zero remains zero.
     */
    public Allocation allocateCoarse(String tag, long granularity)
    {
        checkOpen();
        checkArgument(granularity > 0 && (granularity & (granularity - 1)) == 0, "granularity must be a positive power of two: %s", granularity);
        Allocation allocation = new Allocation(tag, operatorMemory.allocateSlot(requireNonNull(tag, "tag is null")), granularity);
        allocations.add(allocation);
        return allocation;
    }

    /**
     * Charge storage this operator owns for the scope of the returned handle,
     * waiting for memory before returning.
     */
    public Charge charge(long bytes)
    {
        checkOpen();
        checkArgument(bytes >= 0, "bytes is negative");
        if (bytes > 0) {
            checkNotHoldingHeadroom();
        }
        Charge charge = new Charge(bytes);
        try {
            context.waitForMemory();
        }
        catch (Throwable failure) {
            charge.close();
            throw failure;
        }
        return charge;
    }

    /**
     * Register compaction that this driver runs before it blocks for memory.
     * It may run while this operator is suspended in an emit or its own
     * reservation: release only storage that no suspended frame still uses.
     * It does not run after {@link #close()}.
     */
    public void onPressure(Runnable compaction)
    {
        checkOpen();
        requireNonNull(compaction, "compaction is null");
        registrations.add(context.control().onMemoryPressure(context.stats(), () -> {
            if (!closed) {
                compaction.run();
            }
        }));
    }

    /**
     * Register state that the query budget can ask this operator to spill or
     * compact. The driver runs the reclaim on its own thread, possibly while
     * this operator is suspended in an emit or its own reservation. It does
     * not run after {@link #close()}.
     */
    public void registerOwner(SpillableOwner owner)
    {
        checkOpen();
        requireNonNull(owner, "owner is null");
        registrations.add(context.control().onReclaim(context.stats(), new SpillableOwner()
        {
            @Override
            public long reclaimableBytes()
            {
                if (closed) {
                    return 0;
                }
                return owner.reclaimableBytes();
            }

            @Override
            public long reclaim(long targetBytes)
            {
                if (closed) {
                    return 0;
                }
                return owner.reclaim(targetBytes);
            }

            @Override
            public String toString()
            {
                return context.operatorType() + "[" + context.operatorId() + "]";
            }
        }));
    }

    /**
     * Join the drivers that can each reclaim the same memory, until {@link #close()}.
     */
    ReclaimGroup.Member joinReclaimers(ReclaimGroup group)
    {
        checkOpen();
        ReclaimGroup.Member member = group.join();
        registrations.add(member);
        return member;
    }

    /**
     * Run a spill that releases memory from this operator while keeping the
     * query budget aware that memory is being freed. On normal return, ends
     * the spill mark immediately after {@code action} releases memory; on
     * unwind, leaves the mark open until {@link #close()} frees this
     * operator's allocations before ending the round.
     */
    public long spill(LongSupplier action)
    {
        checkOpen();
        requireNonNull(action, "action is null");
        UncheckedCloseable mark = context.spillRuntime().beginSpill();
        registrations.add(mark);
        boolean completed = false;
        try {
            long result = action.getAsLong();
            completed = true;
            return result;
        }
        finally {
            if (completed) {
                registrations.remove(mark);
                // The budget must see the spill's frees before the spill ends
                context.flushMemory();
                mark.close();
            }
        }
    }

    /**
     * Void overload of {@link #spill(LongSupplier)}.
     */
    public void spill(Runnable action)
    {
        requireNonNull(action, "action is null");
        spill(() -> {
            action.run();
            return 0L;
        });
    }

    /**
     * Largest maintenance headroom ticket a single acquire can grant, or zero
     * when worker maintenance headroom is disabled.
     */
    public long maxHeadroomTicketBytes()
    {
        checkOpen();
        return context.spillRuntime().maxHeadroomTicketBytes();
    }

    /**
     * Acquire worker maintenance headroom to spill, compact or merge runs,
     * waiting on the driver while queued. While the ticket is open, do not
     * grow this operator's charge or emit output. Close it after the writer
     * or reader it funds has closed.
     */
    public MaintenanceHeadroom.Ticket acquireHeadroom(long minBytes, long preferredBytes)
    {
        checkOpen();
        checkArgument(minBytes > 0, "minBytes must be positive");
        checkArgument(preferredBytes >= minBytes, "preferredBytes must be >= minBytes");
        checkState(!context.control().isHoldingHeadroom(), "Driver already holds a maintenance headroom ticket");

        SpillRuntime spillRuntime = context.spillRuntime();
        checkState(spillRuntime.maxHeadroomTicketBytes() > 0, "Maintenance headroom is not available");
        ListenableFuture<MaintenanceHeadroom.Ticket> grant = spillRuntime.acquireHeadroom(minBytes, preferredBytes, context.control().reclaimPriority());
        MaintenanceHeadroom.Ticket rawTicket;
        try {
            context.awaitHeadroom(grant);
            rawTicket = grant.resultNow();
        }
        catch (Throwable failure) {
            if (!grant.cancel(false) && grant.state() == Future.State.SUCCESS) {
                try {
                    grant.resultNow().close();
                }
                catch (Throwable closeFailure) {
                    failure.addSuppressed(closeFailure);
                }
            }
            throw failure;
        }

        UncheckedCloseable guard;
        try {
            guard = context.control().enterHeadroom();
        }
        catch (Throwable failure) {
            try {
                rawTicket.close();
            }
            catch (Throwable closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
        HeadroomTicket ticket = new HeadroomTicket(rawTicket, guard);
        activeHeadroom = ticket;
        return ticket;
    }

    /**
     * Bytes currently charged by every allocation and scoped charge.
     */
    public long bytes()
    {
        return closed ? 0 : ownedBytes;
    }

    /**
     * On successful completion, check that every allocation was released and
     * every scoped charge closed. Call it before {@link #close()}.
     */
    public void verifyReleased()
    {
        checkOpen();
        List<String> open = new ArrayList<>();
        for (Allocation allocation : allocations) {
            if (!allocation.isReleased()) {
                open.add(allocation.tag + "=" + allocation.bytes);
            }
        }
        if (charged != 0) {
            open.add("charges=" + charged);
        }
        checkState(activeHeadroom == null, "Maintenance headroom ticket is still open");
        checkState(open.isEmpty(), "Operator memory is not released: %s", open);
        checkState(ownedBytes == 0, "Operator memory still charges %s bytes", ownedBytes);
    }

    @Override
    public void close()
    {
        if (closed) {
            return;
        }
        closed = true;
        Throwable failure = null;
        HeadroomTicket headroom = activeHeadroom;
        activeHeadroom = null;
        try {
            try {
                if (headroom != null) {
                    headroom.close();
                }
            }
            catch (Throwable t) {
                failure = t;
            }
            finally {
                // Free under the original tags before unregistering owners, so closing
                // releases memory and satisfies parked waiters before ending a reclaim round.
                for (Allocation allocation : allocations) {
                    lease.closeSlot(allocation.slot);
                }
                allocations.clear();
                lease.closeSlot(chargesSlot);
                charged = 0;
                ownedBytes = 0;
                context.flushMemory();
            }
        }
        finally {
            for (UncheckedCloseable registration : registrations) {
                try {
                    registration.close();
                }
                catch (Throwable t) {
                    if (failure == null) {
                        failure = t;
                    }
                    else {
                        failure.addSuppressed(t);
                    }
                }
            }
            registrations.clear();
        }
        if (failure != null) {
            throwIfUnchecked(failure);
            throw new RuntimeException(failure);
        }
    }

    private void checkOpen()
    {
        checkState(!closed, "Operator memory is closed");
    }

    private void checkNotHoldingHeadroom()
    {
        checkState(!context.control().isHoldingHeadroom(), "Cannot grow query memory while holding maintenance headroom");
    }

    public final class Allocation
    {
        private final String tag;
        private final Slot slot;
        private final long granularity;
        private final long mask;
        private long bytes;
        private boolean used;
        private boolean released;

        private Allocation(String tag, Slot slot, long granularity)
        {
            this.tag = tag;
            this.slot = slot;
            this.granularity = granularity;
            this.mask = ~(granularity - 1);
        }

        /**
         * Before the state grows, charge the absolute size it will reach. If
         * the pool is full, the driver first runs pressure hooks, then waits.
         * A reservation never lowers the current charge.
         */
        public void reserve(long bytes)
        {
            checkOpen();
            checkArgument(bytes >= 0, "bytes is negative");
            long charged = roundUp(bytes);
            if (charged > this.bytes) {
                checkNotHoldingHeadroom();
                updateCharged(charged);
            }
            context.waitForMemory();
        }

        /**
         * Before the state grows, try to charge the absolute size it will
         * reach, without waiting. If the query budget or the pool cannot grant
         * it now, leave the charge unchanged and return false, so the operator
         * spills or compacts and tries again. A reservation never lowers the
         * current charge.
         */
        public boolean tryReserve(long bytes)
        {
            checkOpen();
            checkArgument(bytes >= 0, "bytes is negative");
            if (context.spillRuntime().failAtBudget()) {
                reserve(bytes);
                return true;
            }
            long charged = roundUp(bytes);
            if (charged <= this.bytes) {
                return true;
            }
            checkNotHoldingHeadroom();
            if (!lease.tryUpdateSlot(slot, charged)) {
                return false;
            }
            ownedBytes += charged - this.bytes;
            this.bytes = charged;
            used = true;
            released = false;
            return true;
        }

        /**
         * Replace the charge with the measured size after a change. This never
         * waits. If the measurement can exceed the reservation, wait for memory
         * at the next point where the state is consistent.
         */
        public void set(long bytes)
        {
            checkOpen();
            checkArgument(bytes >= 0, "bytes is negative");
            long charged = roundUp(bytes);
            if (charged > this.bytes) {
                checkNotHoldingHeadroom();
            }
            updateCharged(charged);
        }

        // The caller knows the entire next charge, including any live state.
        // Release obsolete scratch before waiting without an intermediate dip.
        void setAndWait(long bytes)
        {
            set(bytes);
            context.waitForMemory();
        }

        public long bytes()
        {
            return bytes;
        }

        /**
         * The state is gone. A later reservation reopens the allocation.
         */
        public void release()
        {
            checkOpen();
            updateCharged(0);
            released = true;
        }

        private void updateCharged(long charged)
        {
            if (charged != this.bytes) {
                lease.updateSlot(slot, charged);
                ownedBytes += charged - this.bytes;
                this.bytes = charged;
            }
            used |= charged > 0;
            released = false;
        }

        private long roundUp(long bytes)
        {
            if (granularity == 1 || bytes == 0) {
                return bytes;
            }
            long masked = bytes & mask;
            if (masked == bytes) {
                return masked;
            }
            return masked > Long.MAX_VALUE - granularity ? Long.MAX_VALUE : masked + granularity;
        }

        private boolean isReleased()
        {
            return bytes == 0 && (released || !used);
        }
    }

    public final class Charge
            implements UncheckedCloseable
    {
        private long bytes;

        private Charge(long bytes)
        {
            this.bytes = bytes;
            charged += bytes;
            ownedBytes += bytes;
            lease.updateSlot(chargesSlot, charged);
        }

        @Override
        public void close()
        {
            if (bytes == 0 || closed) {
                bytes = 0;
                return;
            }
            charged -= bytes;
            ownedBytes -= bytes;
            bytes = 0;
            lease.updateSlot(chargesSlot, charged);
        }
    }

    private final class HeadroomTicket
            implements MaintenanceHeadroom.Ticket
    {
        private final MaintenanceHeadroom.Ticket delegate;
        private final UncheckedCloseable guard;
        private boolean ticketClosed;

        private HeadroomTicket(MaintenanceHeadroom.Ticket delegate, UncheckedCloseable guard)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
            this.guard = requireNonNull(guard, "guard is null");
        }

        @Override
        public long bytes()
        {
            return delegate.bytes();
        }

        @Override
        public void close()
        {
            if (ticketClosed) {
                return;
            }
            ticketClosed = true;
            if (activeHeadroom == this) {
                activeHeadroom = null;
            }
            try {
                delegate.close();
            }
            finally {
                guard.close();
            }
        }
    }
}
