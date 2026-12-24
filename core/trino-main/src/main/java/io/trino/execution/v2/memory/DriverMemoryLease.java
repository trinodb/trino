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
import com.google.common.util.concurrent.ListenableFuture;
import io.trino.execution.TaskId;
import io.trino.execution.v2.memory.DynamicQueryBudget.LeaseGrant;
import io.trino.execution.v2.memory.DynamicQueryBudget.LeaseParticipant;
import io.trino.execution.v2.memory.DynamicQueryBudget.TrimSignal;
import io.trino.execution.v2.memory.V2OperatorMemory.Slot;
import io.trino.plugin.base.util.UncheckedCloseable;
import jakarta.annotation.Nullable;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Future;
import java.util.function.BooleanSupplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static java.util.Objects.requireNonNull;

/// Level-1 per-driver unsynchronized memory lease. Absorbs hot-path operator
/// churn inside the leased window with zero locks or atomics, and cooperates
/// with [DynamicQueryBudget] to return idle slack before parking or spilling.
public final class DriverMemoryLease
        implements LeaseParticipant, UncheckedCloseable
{
    public static final String LEASE_SLACK_TAG = "V2 driver lease slack";
    private static final boolean CHECK_OWNER_THREAD = DriverMemoryLease.class.desiredAssertionStatus();

    private static final VarHandle USED_BYTES;
    private static final VarHandle LEASED_BYTES;
    private static final VarHandle PEAK_USED_BYTES;

    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            USED_BYTES = lookup.findVarHandle(DriverMemoryLease.class, "usedBytes", long.class);
            LEASED_BYTES = lookup.findVarHandle(DriverMemoryLease.class, "leasedBytes", long.class);
            PEAK_USED_BYTES = lookup.findVarHandle(DriverMemoryLease.class, "peakUsedBytes", long.class);
        }
        catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private final TaskId taskId;
    private final LeaseGrantor grantor;
    private final TrimSignal trimSignal;
    @Nullable
    private final V2TaskMemory taskMemory;
    private final BooleanSupplier holdingHeadroom;
    private final long maxCushionBytes;
    private final CopyOnWriteArrayList<V2OperatorMemory> operators = new CopyOnWriteArrayList<>();
    private final UncheckedCloseable leaseRegistration;

    private long usedBytes;
    private long leasedBytes;
    private long peakUsedBytes;
    private long slackCeiling;
    private boolean slackExposed;
    private int observedTrimEpoch;
    @Nullable
    private Thread ownerThread;
    private boolean closed;

    public DriverMemoryLease(TaskId taskId, DynamicQueryBudget budget, @Nullable V2TaskMemory taskMemory, BooleanSupplier holdingHeadroom)
    {
        this(taskId, (LeaseGrantor) budget, taskMemory, holdingHeadroom, DynamicQueryBudget.MAX_LEASE_BYTES);
    }

    public DriverMemoryLease(TaskId taskId, DynamicQueryBudget budget)
    {
        this(taskId, (LeaseGrantor) budget, null, () -> false, DynamicQueryBudget.MAX_LEASE_BYTES);
    }

    DriverMemoryLease(TaskId taskId, LeaseGrantor grantor, @Nullable V2TaskMemory taskMemory, BooleanSupplier holdingHeadroom)
    {
        this(taskId, grantor, taskMemory, holdingHeadroom, DynamicQueryBudget.MAX_LEASE_BYTES);
    }

    DriverMemoryLease(
            TaskId taskId,
            LeaseGrantor grantor,
            @Nullable V2TaskMemory taskMemory,
            BooleanSupplier holdingHeadroom,
            long maxCushionBytes)
    {
        this.taskId = requireNonNull(taskId, "taskId is null");
        this.grantor = requireNonNull(grantor, "grantor is null");
        this.trimSignal = requireNonNull(grantor.trimSignal(), "trimSignal is null");
        this.taskMemory = taskMemory;
        this.holdingHeadroom = requireNonNull(holdingHeadroom, "holdingHeadroom is null");
        checkArgument(maxCushionBytes >= 0, "maxCushionBytes must be >= 0: %s", maxCushionBytes);
        this.maxCushionBytes = maxCushionBytes;
        this.observedTrimEpoch = trimSignal.epochOpaque();
        this.leaseRegistration = grantor.registerLease(this);
    }

    public V2OperatorMemory newOperatorMemory()
    {
        return newOperatorMemory(-1);
    }

    public V2OperatorMemory newOperatorMemory(int operatorId)
    {
        checkState(!closed, "DriverMemoryLease is closed");
        V2OperatorMemory operator = new V2OperatorMemory(this, operatorId);
        operators.add(operator);
        return operator;
    }

    @Nullable
    public V2OperatorMemory operatorMemory(int operatorId)
    {
        for (V2OperatorMemory operator : operators) {
            if (operator.operatorId() == operatorId) {
                return operator;
            }
        }
        return null;
    }

    @Override
    public long leasedBytesOpaque()
    {
        return (long) LEASED_BYTES.getAcquire(this);
    }

    @Override
    public long usedBytesOpaque()
    {
        return (long) USED_BYTES.getOpaque(this);
    }

    /// Driver-level used bytes for pull-only stats, including any thread-safe
    /// operator-owned shared accounts (such as a scan's connector page source).
    public long driverUsedBytesOpaque()
    {
        long total = usedBytesOpaque();
        for (V2OperatorMemory operator : operators) {
            total += operator.sharedBytesOpaque();
        }
        return total;
    }

    @VisibleForTesting
    public long peakSlotBytes(String tag)
    {
        requireNonNull(tag, "tag is null");
        long peak = 0;
        for (V2OperatorMemory operator : operators) {
            peak = Math.max(peak, operator.peakSlotBytes(tag));
        }
        return peak;
    }

    @VisibleForTesting
    long peakUsedBytesOpaque()
    {
        return (long) PEAK_USED_BYTES.getOpaque(this);
    }

    /// Lock-free pull of active operator tags and any live lease slack.
    @Override
    public void accumulateTags(Map<String, Long> totals)
    {
        for (V2OperatorMemory operator : operators) {
            operator.accumulateTags(totals);
        }
        long slack = leasedBytesOpaque() - usedBytesOpaque();
        if (slack > 0) {
            totals.merge(LEASE_SLACK_TAG, slack, Long::sum);
        }
    }

    /// Update `slot` to `newBytes` on the owning driver thread.
    public ListenableFuture<Void> updateSlot(Slot slot, long newBytes)
    {
        checkOwnerThread();
        long delta = validateUpdate(slot, newBytes);
        if (delta == 0) {
            checkpointTrim();
            return slot.operator().blockedFuture();
        }
        long nextUsed = Math.addExact(usedBytes, delta);
        if (nextUsed <= leasedBytes) {
            applyInLeaseUpdate(slot, newBytes, delta, nextUsed);
            return slot.operator().blockedFuture();
        }
        long exactNeed = nextUsed - leasedBytes;
        LeaseGrant grant = grantor.reserveLease(this, taskId, exactNeed, maxCushionBytes);
        applyGrant(grant, slot, newBytes, delta, exactNeed, nextUsed);
        if (grant.blocked().state() != Future.State.SUCCESS) {
            slot.operator().setBlockedFuture(grant.blocked());
        }
        return slot.operator().blockedFuture();
    }

    /// Try to update `slot` to `newBytes` without exceeding budget or pool.
    public boolean tryUpdateSlot(Slot slot, long newBytes)
    {
        checkOwnerThread();
        long delta = validateUpdate(slot, newBytes);
        if (delta == 0) {
            checkpointTrim();
            return true;
        }
        long nextUsed = Math.addExact(usedBytes, delta);
        if (nextUsed <= leasedBytes) {
            applyInLeaseUpdate(slot, newBytes, delta, nextUsed);
            return true;
        }
        long exactNeed = nextUsed - leasedBytes;
        LeaseGrant grant = grantor.tryReserveLease(this, taskId, exactNeed, maxCushionBytes);
        if (grant == null) {
            return false;
        }
        applyGrant(grant, slot, newBytes, delta, exactNeed, nextUsed);
        return true;
    }

    /// Zero and detach `slot` from its operator's active list.
    public void closeSlot(Slot slot)
    {
        requireNonNull(slot, "slot is null");
        if (slot.isClosed()) {
            return;
        }
        if (!closed && slot.bytesOpaque() > 0) {
            updateSlot(slot, 0);
        }
        slot.operator().detachSlot(slot);
    }

    /// Fast checkpoint poll: trims slack only when the budget raised the trim epoch.
    public void checkpointTrim()
    {
        checkOwnerThread();
        if (!closed && trimSignal.epochOpaque() != observedTrimEpoch) {
            trimToExact();
        }
    }

    /// Return all idle slack before parking or yielding. Publishes the reduced
    /// leased bytes before calling [LeaseGrantor#freeLease], and synchronizes
    /// with the budget whenever cushion was exposed since the last sync so a
    /// parked driver can never remain pending. When `!slackExposed` and
    /// `slack == 0`, refreshes `observedTrimEpoch` lock-free: every path that
    /// can show `leased > used` either sets `slackExposed` (a cushioned grant)
    /// or synchronously publishes `LEASED_BYTES.setRelease` and removes itself
    /// via `freeLease`/`closeLease` before returning (exact shrink and close),
    /// while an exact grant writes `USED_BYTES` before `LEASED_BYTES.setRelease`
    /// so readers pairing `getAcquire` never see false slack. Thus a lease with
    /// `!slackExposed` and `slack == 0` cannot be in `pendingTrimLeases`.
    public void trimToExact()
    {
        checkOwnerThread();
        if (closed) {
            return;
        }
        long currentUsed = usedBytes;
        long slack = leasedBytes - currentUsed;
        if (slack > 0) {
            // Publish reduced leasedBytes before freeLease so a concurrent waiter
            // taking the budget monitor cannot observe stale slack and re-add us.
            LEASED_BYTES.setRelease(this, currentUsed);
            slackCeiling = 0;
            slackExposed = false;
            if (taskMemory != null) {
                taskMemory.recordReservedDelta(-slack);
            }
            observedTrimEpoch = grantor.freeLease(this, taskId, slack);
        }
        else if (slackExposed) {
            // Even when we consumed our own cushion (slack == 0), synchronize
            // with the budget so a waiter that saw earlier slack cannot leave us pending.
            slackCeiling = 0;
            slackExposed = false;
            observedTrimEpoch = grantor.onTrimObserved(this);
        }
        else {
            // No cushion was exposed since the last budget sync, so this lease cannot
            // be in pendingTrimLeases; refresh the trim epoch without taking the lock.
            slackCeiling = 0;
            observedTrimEpoch = trimSignal.epochOpaque();
        }
    }

    @Override
    public void close()
    {
        checkOwnerThread();
        if (closed) {
            return;
        }
        closed = true;
        for (V2OperatorMemory operator : operators) {
            operator.forceZeroAllSlots();
        }
        long remaining = leasedBytes;
        USED_BYTES.setOpaque(this, 0L);
        LEASED_BYTES.setRelease(this, 0L);
        slackCeiling = 0;
        slackExposed = false;
        if (remaining > 0 && taskMemory != null) {
            taskMemory.recordReservedDelta(-remaining);
        }
        try {
            grantor.closeLease(this, taskId, remaining);
        }
        finally {
            leaseRegistration.close();
        }
    }

    private long validateUpdate(Slot slot, long newBytes)
    {
        checkState(!closed, "DriverMemoryLease is closed");
        checkState(!slot.isClosed(), "Slot is closed");
        checkArgument(newBytes >= 0, "bytes cannot be negative: %s", newBytes);
        long delta = newBytes - slot.bytesOpaque();
        if (delta > 0) {
            checkState(!holdingHeadroom.getAsBoolean(), "Cannot grow operator memory while holding maintenance headroom");
        }
        return delta;
    }

    private void applyInLeaseUpdate(Slot slot, long newBytes, long delta, long nextUsed)
    {
        applyLocalUsed(slot, newBytes, delta, nextUsed);
        if (leasedBytes - nextUsed > slackCeiling || trimSignal.epochOpaque() != observedTrimEpoch) {
            trimToExact();
        }
    }

    private void applyGrant(LeaseGrant grant, Slot slot, long newBytes, long delta, long exactNeed, long nextUsed)
    {
        long grantedCushion = grant.grantedBytes() - exactNeed;
        long nextLeased = leasedBytes + grant.grantedBytes();
        // Publish usedBytes before release-storing leasedBytes so a concurrent reader
        // seeing nextLeased never observes transient false slack on an exact grant.
        applyLocalUsed(slot, newBytes, delta, nextUsed);
        LEASED_BYTES.setRelease(this, nextLeased);
        slackCeiling = grantedCushion * 2;
        if (grantedCushion > 0) {
            slackExposed = true;
        }
        observedTrimEpoch = grant.trimEpoch();
        if (taskMemory != null) {
            taskMemory.recordReservedDelta(grant.grantedBytes());
        }
    }

    private void applyLocalUsed(Slot slot, long newBytes, long delta, long nextUsed)
    {
        slot.setBytesOpaque(newBytes);
        slot.operator().addBytesOpaque(delta);
        USED_BYTES.setOpaque(this, nextUsed);
        if (nextUsed > peakUsedBytes) {
            PEAK_USED_BYTES.setOpaque(this, nextUsed);
        }
    }

    void checkOwnerThread()
    {
        if (CHECK_OWNER_THREAD) {
            Thread current = Thread.currentThread();
            Thread owner = ownerThread;
            if (owner == null) {
                ownerThread = current;
                return;
            }
            verify(owner == current, "DriverMemoryLease accessed from %s instead of owning thread %s", current, owner);
        }
    }
}
