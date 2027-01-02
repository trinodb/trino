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
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.AbstractFuture;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.log.Logger;
import io.trino.execution.TaskId;
import io.trino.memory.MemoryPool;
import io.trino.spi.QueryId;
import io.trino.spi.UncheckedCloseable;
import jakarta.annotation.Nullable;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.math.LongMath.saturatedAdd;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.units.DataSize.succinctBytes;
import static io.trino.ExceededMemoryLimitException.exceededLocalUserMemoryLimit;
import static io.trino.execution.NodeResourceController.DEFAULT_HIGH_WATERMARK;
import static io.trino.memory.QueryContext.getAdditionalFailureInfo;
import static io.trino.operator.Operator.NOT_BLOCKED;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/// The memory budget of one query on one worker, shared by the query's V2
/// tasks. The memory pool still counts every byte the query uses, apart from
/// hard-cap charges briefly held back until they fit; the budget decides when
/// growth must spill or wait instead of proceeding. It can shrink or grow
/// while the query runs.
///
/// Never complete a future or signal an owner while holding the budget's
/// lock.
@ThreadSafe
public final class DynamicQueryBudget
        implements LeaseGrantor
{
    private static final Logger log = Logger.get(DynamicQueryBudget.class);
    @VisibleForTesting
    public static final int MAX_ZERO_PROGRESS_ROUNDS = 8;

    public static final long MIN_LEASE_GRANULE_BYTES = 16L * 1024;
    public static final long MAX_LEASE_BYTES = 1024L * 1024;

    public enum BudgetMode
    {
        /// Spillable growth spills at the budget, and unspillable growth waits
        /// for owners to spill. Fails only when nothing is left to reclaim.
        SPILL_AT_BUDGET,
        /// Without spill storage, growth past the budget fails as it does today.
        FAIL_AT_BUDGET,
    }

    /// Handle returned by [#registerOwner]. Closing it unregisters the owner;
    /// callers report completion of each reclaim pass for this owner via
    /// [#reclaimFinished(long)].
    public interface OwnerHandle
            extends UncheckedCloseable
    {
        void reclaimFinished(long bytesFreed);
    }

    /// Asks one registered owner to reclaim, by waking its driver or by handing
    /// the work to an executor. Any thread may call it; it never runs the reclaim.
    @FunctionalInterface
    public interface ReclaimSignal
    {
        void request(long targetBytes, ReclaimPriority priority);
    }

    /// Trim epoch published under this budget's lock and polled lock-free
    /// by running drivers at every checkpoint.
    public static final class TrimSignal
    {
        private static final VarHandle EPOCH;

        static {
            try {
                EPOCH = MethodHandles.lookup().findVarHandle(TrimSignal.class, "epoch", int.class);
            }
            catch (ReflectiveOperationException e) {
                throw new ExceptionInInitializerError(e);
            }
        }

        private volatile int epoch;

        public int epochOpaque()
        {
            return (int) EPOCH.getOpaque(this);
        }

        void setEpochRelease(int epoch)
        {
            EPOCH.setRelease(this, epoch);
        }
    }

    /// Driver-local memory lease visible to this budget for lock-free slack
    /// inspection and on-demand OOM tag snapshots.
    public interface LeaseParticipant
    {
        /// Acquire load of leased bytes; readers computing slack must call this
        /// before [#usedBytesOpaque()] so an exact grant cannot expose false slack.
        long leasedBytesOpaque();

        long usedBytesOpaque();

        void accumulateTags(Map<String, Long> totals);
    }

    /// Cross-driver shared account visible to this budget for lock-free
    /// on-demand OOM tag snapshots.
    public interface SharedAccountParticipant
    {
        String tag();

        long usedBytesOpaque();
    }

    /// Result of a lease acquisition against this budget.
    public record LeaseGrant(long grantedBytes, int trimEpoch, ListenableFuture<Void> blocked)
    {
        public LeaseGrant
        {
            checkArgument(grantedBytes >= 0, "grantedBytes must be >= 0: %s", grantedBytes);
            requireNonNull(blocked, "blocked is null");
        }
    }

    private final QueryId queryId;
    private final MemoryPool memoryPool;
    private final BudgetMode mode;
    private final TrimSignal trimSignal = new TrimSignal();
    private final CopyOnWriteArrayList<OwnerRegistration> owners = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<LeaseParticipant> liveLeases = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<SharedAccountParticipant> liveSharedAccounts = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<Consumer<Throwable>> taskFailureHooks = new CopyOnWriteArrayList<>();
    private final AtomicInteger activeSpills = new AtomicInteger();
    // Strongly retained on this budget so MemoryPool's WeakReference stays live for this budget's lifetime.
    private final Supplier<Map<String, Long>> tagProvider = this::snapshotTaggedAllocations;

    private volatile long budgetBytes;
    private volatile long hardCapBytes;
    private volatile boolean pendingTrimActive;
    private volatile long totalDeferredBytes;

    @GuardedBy("this")
    private int trimEpoch;
    // Leases holding a cushion, each with the cushion the budget last charged it
    @GuardedBy("this")
    private final Map<LeaseParticipant, ChargedCushion> leasesWithSlack = new IdentityHashMap<>();
    @GuardedBy("this")
    private final Set<LeaseParticipant> pendingTrimLeases = Collections.newSetFromMap(new IdentityHashMap<>());
    @GuardedBy("this")
    private final List<DeferredReserve> deferredReserves = new ArrayList<>();
    @GuardedBy("this")
    @Nullable
    private ListenableFuture<Void> deferredPoolWait;
    @GuardedBy("this")
    private ReclaimPriority activeReclaimPriority = ReclaimPriority.ROUTINE;
    @GuardedBy("this")
    private long reclaimEpoch = 1;
    @GuardedBy("this")
    private int zeroProgressRounds;
    @GuardedBy("this")
    private int stalledOwnerCount;
    @GuardedBy("this")
    private long poolFreesObserved;
    @GuardedBy("this")
    @Nullable
    private NonCancellableFuture allowedToGrowFuture;
    @GuardedBy("this")
    @Nullable
    private NonCancellableFuture reserveWaitFuture;

    public DynamicQueryBudget(QueryId queryId, MemoryPool memoryPool, long budgetBytes, long hardCapBytes, BudgetMode mode)
    {
        checkArgument(budgetBytes >= 0, "budgetBytes must be >= 0: %s", budgetBytes);
        checkArgument(hardCapBytes >= 0, "hardCapBytes must be >= 0: %s", hardCapBytes);
        this.queryId = requireNonNull(queryId, "queryId is null");
        this.memoryPool = requireNonNull(memoryPool, "memoryPool is null");
        this.budgetBytes = budgetBytes;
        this.hardCapBytes = hardCapBytes;
        this.mode = requireNonNull(mode, "mode is null");
        memoryPool.registerTagProvider(queryId, tagProvider);
    }

    @Override
    public TrimSignal trimSignal()
    {
        return trimSignal;
    }

    @Override
    public UncheckedCloseable registerLease(LeaseParticipant lease)
    {
        requireNonNull(lease, "lease is null");
        liveLeases.add(lease);
        AtomicBoolean removed = new AtomicBoolean();
        return () -> {
            if (removed.compareAndSet(false, true)) {
                unregisterLease(lease);
            }
        };
    }

    @Override
    public UncheckedCloseable registerSharedAccount(SharedAccountParticipant account)
    {
        requireNonNull(account, "account is null");
        liveSharedAccounts.add(account);
        AtomicBoolean removed = new AtomicBoolean();
        return () -> {
            if (removed.compareAndSet(false, true)) {
                liveSharedAccounts.remove(account);
            }
        };
    }

    /// Lock-free pull snapshot of live tagged allocations across registered
    /// driver leases and shared accounts. Acquires no locks.
    public Map<String, Long> snapshotTaggedAllocations()
    {
        if (liveLeases.isEmpty() && liveSharedAccounts.isEmpty()) {
            return ImmutableMap.of();
        }
        Map<String, Long> totals = new HashMap<>();
        for (LeaseParticipant lease : liveLeases) {
            lease.accumulateTags(totals);
        }
        for (SharedAccountParticipant account : liveSharedAccounts) {
            long bytes = account.usedBytesOpaque();
            if (bytes > 0) {
                totals.merge(account.tag(), bytes, Long::sum);
            }
        }
        return totals;
    }

    public BudgetMode mode()
    {
        return mode;
    }

    /// The current budget, or [Long#MAX_VALUE] when unlimited.
    public long budgetBytes()
    {
        return budgetBytes;
    }

    /// The hard memory cap above which unspillable growth fails once nothing
    /// reclaimable remains. Never lowered by [#setBudget].
    public long hardCapBytes()
    {
        return hardCapBytes;
    }

    /// The most memory the final phase of one of `liveDrivers` drivers of an
    /// operator may hold: the stretch where it emits from memory it cannot
    /// give back until it finishes. The drivers of an operator finish
    /// together, and a local merge of their streams needs all of them at
    /// once, so each takes a fixed share of the query limit, not what is
    /// free. The share is half the limit divided among the drivers. The other
    /// half stays free for the consumers downstream, which fill while the
    /// operator emits, and for the query's other operators, none of which can
    /// be reclaimed either. The V2 local execution planner bounds each local
    /// exchange within the other half of the hard cap.
    public long finalPhaseShareBytes(int liveDrivers)
    {
        checkArgument(liveDrivers > 0, "liveDrivers must be positive: %s", liveDrivers);
        return min(budgetBytes, hardCapBytes) / (2L * liveDrivers);
    }

    /// This query's worker memory pool reservation plus hard-cap charges
    /// deferred until they fit.
    public long usedBytes()
    {
        long deferred = totalDeferredBytes;
        return memoryPool.getQueryMemoryReservation(queryId) + deferred;
    }

    /// This query's reservation in the worker memory pool, excluding hard-cap
    /// charges deferred while a trim resolves.
    public long poolUsedBytes()
    {
        return memoryPool.getQueryMemoryReservation(queryId);
    }

    /// Whether the query budget has been paused to zero.
    public boolean isPaused()
    {
        return budgetBytes == 0;
    }

    /// Total bytes currently reported as reclaimable across registered owners.
    /// Lock-free; safe to call from policy controllers without acquiring the
    /// budget lock.
    public long reclaimableBytes()
    {
        if (mode != BudgetMode.SPILL_AT_BUDGET) {
            return 0;
        }
        long total = 0;
        for (OwnerRegistration registration : owners) {
            if (registration.stalled) {
                continue;
            }
            long reclaimable = registration.owner.reclaimableBytes();
            if (reclaimable > 0) {
                total = saturatedAdd(total, reclaimable);
            }
        }
        return total;
    }

    /// Whether any registered owner has an uncompleted reclaim request or an
    /// active self-triggered spill. Lock-free; safe to call from policy
    /// controllers.
    public boolean hasOutstandingReclaim()
    {
        if (activeSpills.get() > 0) {
            return true;
        }
        for (OwnerRegistration registration : owners) {
            if (registration.reclaimOutstanding) {
                return true;
            }
        }
        return false;
    }

    /// Update both budget and hard cap during query limit initialization.
    public void initializeLimits(long budgetBytes, long hardCapBytes)
    {
        checkArgument(budgetBytes >= 0, "budgetBytes must be >= 0: %s", budgetBytes);
        checkArgument(hardCapBytes >= 0, "hardCapBytes must be >= 0: %s", hardCapBytes);

        Resolution resolution;
        List<PendingSignal> signals;
        synchronized (this) {
            if (budgetBytes != this.budgetBytes || hardCapBytes != this.hardCapBytes) {
                resetZeroProgressLocked();
            }
            this.hardCapBytes = hardCapBytes;
            this.budgetBytes = budgetBytes;
            signals = applyLimitsLocked(usedBytes(), activeReclaimPriority);
            resolution = resolveWaitersLocked(owners.isEmpty());
        }
        applyResolution(resolution);
        dispatchSignals(signals);
    }

    /// Shrinking below the bytes in use closes the growth gate and asks
    /// registered owners to reclaim the difference at `priority`. Growing
    /// above them reopens the gate and wakes waiting drivers.
    public void setBudget(long budgetBytes, ReclaimPriority priority)
    {
        checkArgument(budgetBytes >= 0, "budgetBytes must be >= 0: %s", budgetBytes);
        requireNonNull(priority, "priority is null");
        updateBudget(false, 0, budgetBytes, priority);
    }

    /// Update the budget to `newBudgetBytes` only if it currently equals
    /// `expectedBudgetBytes`. Prevents a policy controller from overwriting
    /// a concurrent external [#setBudget] call.
    public boolean setBudgetIf(long expectedBudgetBytes, long newBudgetBytes, ReclaimPriority priority)
    {
        checkArgument(expectedBudgetBytes >= 0, "expectedBudgetBytes must be >= 0: %s", expectedBudgetBytes);
        checkArgument(newBudgetBytes >= 0, "newBudgetBytes must be >= 0: %s", newBudgetBytes);
        requireNonNull(priority, "priority is null");
        return updateBudget(true, expectedBudgetBytes, newBudgetBytes, priority);
    }

    private boolean updateBudget(boolean checkExpected, long expectedBudgetBytes, long newBudgetBytes, ReclaimPriority priority)
    {
        Resolution resolution;
        List<PendingSignal> signals;
        synchronized (this) {
            if (checkExpected && this.budgetBytes != expectedBudgetBytes) {
                return false;
            }
            long limit = Math.min(newBudgetBytes, hardCapBytes);
            long used = usedBytes();
            boolean budgetChanged = newBudgetBytes != this.budgetBytes;
            boolean priorityEscalated = (newBudgetBytes == 0 || used > limit)
                    && priority.isHigherThan(activeReclaimPriority);
            if (budgetChanged || priorityEscalated) {
                resetZeroProgressLocked();
            }
            this.budgetBytes = newBudgetBytes;
            signals = applyLimitsLocked(used, priority);
            // With nothing left to reclaim or trim, no later event would wake a waiter above the new budget
            resolution = resolveWaitersLocked(true);
        }
        applyResolution(resolution);
        dispatchSignals(signals);
        return true;
    }

    /// Applies the current budget and hard cap to `used` bytes: arms a peer
    /// trim and asks owners to reclaim at `priority` or the active round's
    /// priority, whichever is higher, when over the limit, and closes the
    /// growth gate when it must stay closed. Returns the signals to dispatch
    /// outside the lock.
    @GuardedBy("this")
    private List<PendingSignal> applyLimitsLocked(long used, ReclaimPriority priority)
    {
        long limit = Math.min(budgetBytes, hardCapBytes);
        boolean overLimit = budgetBytes == 0 || used > limit;
        if (overLimit) {
            armTrimLocked(null);
        }
        boolean hasReclaimableOrOutstanding = mode == BudgetMode.SPILL_AT_BUDGET
                && (hasReclaimableMemory() || hasOutstandingReclaim());
        if (isGateClosedLocked(budgetBytes, limit, used, hasReclaimableOrOutstanding) && allowedToGrowFuture == null) {
            allowedToGrowFuture = new NonCancellableFuture();
        }
        if (!overLimit) {
            return ImmutableList.of();
        }
        activeReclaimPriority = ReclaimPriority.higher(activeReclaimPriority, priority);
        long targetFree = budgetBytes == 0 ? used : used - limit;
        return selectSignalsLocked(targetFree, activeReclaimPriority, true);
    }

    /// Atomically lift a controller-created zero-budget pause to
    /// `min(max(1, used), hardCap)` under the budget lock when no reclaim is
    /// outstanding, no peer lease trim or deferred hard-cap charge is pending,
    /// and nothing is reclaimable, waking both the growth gate and any parked
    /// reservation. A query that holds no memory lifts too, because pausing it
    /// frees nothing. Returns the new budget if lifted, or 0 if not stuck at zero.
    public long liftPause()
    {
        Resolution resolution;
        long lifted;
        synchronized (this) {
            if (budgetBytes != 0 || hasOutstandingReclaim() || !pendingTrimLeases.isEmpty() || !deferredReserves.isEmpty()) {
                return 0;
            }
            long used = usedBytes();
            boolean hasReclaimable = mode == BudgetMode.SPILL_AT_BUDGET && hasReclaimableMemory();
            if (hasReclaimable) {
                return 0;
            }
            lifted = Math.min(Math.max(1L, used), hardCapBytes);
            this.budgetBytes = lifted;
            zeroProgressRounds = 0;
            resolution = resolveWaitersLocked(true);
        }
        applyResolution(resolution);
        return lifted;
    }

    /// Reserve `deltaBytes` if the query stays within its budget and the pool
    /// can grant them now. Otherwise reserve nothing and return false, so the
    /// caller spills on its own thread.
    public boolean tryReserve(TaskId taskId, String tag, long deltaBytes)
    {
        requireNonNull(taskId, "taskId is null");
        requireNonNull(tag, "tag is null");
        if (deltaBytes < 0) {
            free(taskId, tag, -deltaBytes);
            return true;
        }
        return tryReserveInternal(taskId, tag, deltaBytes, null, 0);
    }

    @Override
    public boolean tryReserveShared(SharedMemoryAccount account, TaskId taskId, long targetBytes, long deltaBytes)
    {
        requireNonNull(account, "account is null");
        requireNonNull(taskId, "taskId is null");
        checkArgument(deltaBytes > 0, "deltaBytes must be > 0: %s", deltaBytes);
        return tryReserveInternal(taskId, null, deltaBytes, account, targetBytes);
    }

    private boolean tryReserveInternal(
            TaskId taskId,
            @Nullable String tag,
            long deltaBytes,
            @Nullable SharedMemoryAccount sharedAccount,
            long sharedAccountTarget)
    {
        synchronized (this) {
            long limit = Math.min(budgetBytes, hardCapBytes);
            long used = usedBytes();
            if (limit == 0 || exceedsLimit(used, deltaBytes, limit)) {
                bumpTrimIfPeerSlackLocked(null);
                return false;
            }
            if (deltaBytes == 0) {
                return memoryPool.getFreeBytes() >= 0;
            }
            boolean reserved;
            if (sharedAccount != null) {
                long previousShared = sharedAccount.usedBytesOpaque();
                sharedAccount.publishUsedOpaque(sharedAccountTarget);
                try {
                    reserved = memoryPool.tryReserve(taskId, deltaBytes);
                }
                catch (Throwable failure) {
                    sharedAccount.publishUsedOpaque(previousShared);
                    throw failure;
                }
                if (!reserved) {
                    sharedAccount.publishUsedOpaque(previousShared);
                }
            }
            else {
                reserved = memoryPool.tryReserve(taskId, requireNonNull(tag, "tag is null"), deltaBytes);
            }
            if (!reserved) {
                bumpTrimIfPeerSlackLocked(null);
                return false;
            }
            return true;
        }
    }

    /// Try to extend `lease` by at least `exactNeed` (plus up to `desiredCushion`
    /// scaled to remaining headroom). Cushion never causes refusal: if headroom
    /// or pool space cannot cover cushion, falls back to exact `exactNeed`.
    /// Returns null if `exactNeed` itself does not fit within budget and pool.
    @Override
    @Nullable
    public LeaseGrant tryReserveLease(LeaseParticipant lease, TaskId taskId, long exactNeed, long desiredCushion)
    {
        requireNonNull(lease, "lease is null");
        requireNonNull(taskId, "taskId is null");
        checkArgument(exactNeed > 0, "exactNeed must be > 0: %s", exactNeed);
        checkArgument(desiredCushion >= 0, "desiredCushion must be >= 0: %s", desiredCushion);

        StepResult trimStep = null;
        LeaseGrant grant = null;
        synchronized (this) {
            long limit = Math.min(budgetBytes, hardCapBytes);
            long used = usedBytes();
            if (limit == 0 || exceedsLimit(used, exactNeed, limit)) {
                bumpTrimIfPeerSlackLocked(lease);
            }
            else {
                long usedAfterExact = used + exactNeed;
                long safeCushion = computeSafeCushionLocked(limit, usedAfterExact, exactNeed, desiredCushion, lease);
                long totalGrant = exactNeed + safeCushion;
                boolean reserved = memoryPool.tryReserve(taskId, totalGrant);
                if (!reserved && safeCushion > 0) {
                    safeCushion = 0;
                    totalGrant = exactNeed;
                    reserved = memoryPool.tryReserve(taskId, totalGrant);
                }
                if (reserved) {
                    updateLeaseSlackMembershipLocked(lease, safeCushion);
                    grant = new LeaseGrant(totalGrant, trimEpoch, NOT_BLOCKED);
                }
                else {
                    bumpTrimIfPeerSlackLocked(lease);
                }
            }
            // A refused lease keeps its slack, which a parked waiter may still need, so its trim stays pending
            boolean trimResolved = grant != null || lease.leasedBytesOpaque() <= lease.usedBytesOpaque();
            if (trimResolved && removePendingTrimLocked(lease)) {
                trimStep = finishTrimWaveLocked();
            }
        }
        if (trimStep != null) {
            applyStep(trimStep);
        }
        return grant;
    }

    /// Reserve `deltaBytes` for unspillable growth. Within budget the future
    /// is done. Over budget the bytes stay charged, owners are asked to
    /// reclaim, and the future completes once the query is back within its
    /// budget. Fails with an exceeded-memory error when nothing reclaimable
    /// remains. A negative delta frees and never waits.
    public ListenableFuture<Void> reserveOrWait(TaskId taskId, String tag, long deltaBytes)
    {
        requireNonNull(taskId, "taskId is null");
        requireNonNull(tag, "tag is null");
        if (deltaBytes < 0) {
            free(taskId, tag, -deltaBytes);
            return NOT_BLOCKED;
        }
        if (deltaBytes == 0) {
            return NOT_BLOCKED;
        }
        return reserveInternal(taskId, tag, deltaBytes, 0, null, null, 0).blocked();
    }

    @Override
    public ListenableFuture<Void> reserveShared(SharedMemoryAccount account, TaskId taskId, long targetBytes, long deltaBytes)
    {
        requireNonNull(account, "account is null");
        requireNonNull(taskId, "taskId is null");
        checkArgument(deltaBytes > 0, "deltaBytes must be > 0: %s", deltaBytes);
        return reserveInternal(taskId, null, deltaBytes, 0, null, account, targetBytes).blocked();
    }

    /// Extend `lease` by at least `exactNeed` (plus up to `desiredCushion` when
    /// within budget with ample headroom). When over budget or paused, grants
    /// exact `exactNeed` (zero cushion), triggers cooperative trim of peer
    /// idle slack before spilling, and returns a wait future when recovery is
    /// in flight.
    @Override
    public LeaseGrant reserveLease(LeaseParticipant lease, TaskId taskId, long exactNeed, long desiredCushion)
    {
        requireNonNull(lease, "lease is null");
        requireNonNull(taskId, "taskId is null");
        checkArgument(exactNeed > 0, "exactNeed must be > 0: %s", exactNeed);
        checkArgument(desiredCushion >= 0, "desiredCushion must be >= 0: %s", desiredCushion);
        return reserveInternal(taskId, null, exactNeed, desiredCushion, lease, null, 0);
    }

    private LeaseGrant reserveInternal(
            TaskId taskId,
            @Nullable String tag,
            long exactNeed,
            long desiredCushion,
            @Nullable LeaseParticipant callerLease,
            @Nullable SharedMemoryAccount sharedAccount,
            long sharedAccountTarget)
    {
        List<PendingSignal> signals = ImmutableList.of();
        StepResult trimStep = null;
        RuntimeException failure = null;
        LeaseGrant grant = null;
        synchronized (this) {
            boolean trimEmptied = callerLease != null && removePendingTrimLocked(callerLease);
            long used = usedBytes();
            long budget = budgetBytes;
            long hardCap = hardCapBytes;
            long limit = Math.min(budget, hardCap);
            if (limit > 0 && !exceedsLimit(used, exactNeed, limit)) {
                long usedAfterExact = used + exactNeed;
                long safeCushion = computeSafeCushionLocked(limit, usedAfterExact, exactNeed, desiredCushion, callerLease);
                long totalGrant = exactNeed + safeCushion;
                ListenableFuture<Void> poolFuture = reservePool(taskId, tag, totalGrant, sharedAccount, sharedAccountTarget);
                if (callerLease != null) {
                    updateLeaseSlackMembershipLocked(callerLease, safeCushion);
                }
                int epoch = trimEpoch;
                if (trimEmptied) {
                    trimStep = finishTrimWaveLocked();
                }
                grant = new LeaseGrant(totalGrant, epoch, poolFuture.isDone() ? NOT_BLOCKED : poolFuture);
            }
            else {
                // Over budget or paused: never add cushion so overshoot is not amplified.
                boolean exceedsHardCap = exceedsLimit(used, exactNeed, hardCap);
                List<LeaseParticipant> slackHolders = liveLeases.isEmpty() ? ImmutableList.of() : new ArrayList<>(liveLeases.size());
                // TODO: Walk only leasesWithSlack once it tracks every lease with slack; today it follows only cushion grants
                long reclaimableSlack = sumReclaimableSlackLocked(callerLease, slackHolders);
                boolean slackCoversLimit = limit > 0
                        && reclaimableSlack > 0
                        && !exceedsLimit(Math.max(0L, used - reclaimableSlack), exactNeed, limit);
                boolean slackCoversHardCap = reclaimableSlack > 0
                        && !exceedsLimit(Math.max(0L, used - reclaimableSlack), exactNeed, hardCap);
                boolean canSpill = mode == BudgetMode.SPILL_AT_BUDGET
                        && (hasReclaimableMemory() || hasOutstandingReclaim());
                // A lease in a pending trim hides its slack before the budget sees the bytes freed
                boolean canRecover = canSpill || slackCoversLimit || (exceedsHardCap && (slackCoversHardCap || !pendingTrimLeases.isEmpty()));

                if (!canRecover) {
                    if (exceedsHardCap) {
                        if (trimEmptied) {
                            trimStep = finishTrimWaveLocked();
                        }
                        failure = exceededLimitException(hardCap, used, exactNeed);
                    }
                    else {
                        ListenableFuture<Void> poolFuture = reservePool(taskId, tag, exactNeed, sharedAccount, sharedAccountTarget);
                        if (budget > 0) {
                            if (trimEmptied) {
                                trimStep = finishTrimWaveLocked();
                            }
                            if (callerLease != null) {
                                leasesWithSlack.remove(callerLease);
                            }
                            grant = new LeaseGrant(exactNeed, trimEpoch, poolFuture.isDone() ? NOT_BLOCKED : poolFuture);
                        }
                        else {
                            // Paused at budget == 0 within hardCap: drop peer slack, charge, and park until budget grows back.
                            armTrimLocked(slackHolders);
                            if (callerLease != null) {
                                leasesWithSlack.remove(callerLease);
                            }
                            grant = new LeaseGrant(exactNeed, trimEpoch, parkOnBudgetAndPoolLocked(poolFuture));
                        }
                    }
                }
                else {
                    // Trim-before-spill: arm cooperative lease trim first; selectSignalsLocked
                    // credits pendingTrimSlackLocked() and skips disk owners when slack covers targetFree.
                    armTrimLocked(slackHolders);
                    ListenableFuture<Void> poolFuture;
                    if (exceedsHardCap && !canSpill) {
                        // Defer the pool charge until frees make room under hardCap, so MemoryPool never records past it.
                        if (sharedAccount != null) {
                            sharedAccount.publishUsedOpaque(sharedAccountTarget);
                        }
                        deferredReserves.add(new DeferredReserve(taskId, tag, exactNeed));
                        totalDeferredBytes += exactNeed;
                        poolFuture = NOT_BLOCKED;
                    }
                    else {
                        // Charge exactNeed so cancel unwinds stay balanced.
                        poolFuture = reservePool(taskId, tag, exactNeed, sharedAccount, sharedAccountTarget);
                    }
                    // Close the growth gate and park on reserveWaitFuture.
                    ListenableFuture<Void> blocked = parkOnBudgetAndPoolLocked(poolFuture);
                    if (canSpill) {
                        long targetFree = saturatedOverBudget(used, exactNeed, limit);
                        signals = selectSignalsLocked(targetFree, activeReclaimPriority, true);
                    }
                    if (callerLease != null) {
                        leasesWithSlack.remove(callerLease);
                    }
                    grant = new LeaseGrant(exactNeed, trimEpoch, blocked);
                }
            }
        }
        if (trimStep != null) {
            applyStep(trimStep);
        }
        if (failure != null) {
            throw failure;
        }
        dispatchSignals(signals);
        return requireNonNull(grant, "grant is null");
    }

    @GuardedBy("this")
    private ListenableFuture<Void> parkOnBudgetAndPoolLocked(ListenableFuture<Void> poolFuture)
    {
        if (allowedToGrowFuture == null) {
            allowedToGrowFuture = new NonCancellableFuture();
        }
        if (reserveWaitFuture == null) {
            reserveWaitFuture = new NonCancellableFuture();
        }
        return combineBudgetAndPool(reserveWaitFuture, poolFuture);
    }

    private ListenableFuture<Void> reservePool(
            TaskId taskId,
            @Nullable String tag,
            long bytes,
            @Nullable SharedMemoryAccount sharedAccount,
            long sharedAccountTarget)
    {
        if (sharedAccount != null) {
            sharedAccount.publishUsedOpaque(sharedAccountTarget);
        }
        return tag == null ? memoryPool.reserve(taskId, bytes) : memoryPool.reserve(taskId, tag, bytes);
    }

    private long deductDeferredIfAny(TaskId taskId, @Nullable String tag, long bytes)
    {
        if (totalDeferredBytes == 0) {
            return 0;
        }
        synchronized (this) {
            long remaining = bytes;
            long deducted = 0;
            for (DeferredReserve entry : deferredReserves) {
                // A closing context frees the bytes of all its tags under one tag, which can net a sibling's entry, so any
                // tagged free of the task nets any of its tagged entries; leases net their own untagged entries
                boolean sameKind = (entry.tag == null) == (tag == null);
                if (entry.taskId.equals(taskId) && sameKind) {
                    long take = Math.min(remaining, entry.bytes);
                    entry.bytes -= take;
                    remaining -= take;
                    deducted += take;
                    if (remaining == 0) {
                        break;
                    }
                }
            }
            if (deducted > 0) {
                deferredReserves.removeIf(entry -> entry.bytes == 0);
                totalDeferredBytes -= deducted;
                verify(totalDeferredBytes >= 0, "totalDeferredBytes underflow: %s", totalDeferredBytes);
                if (reserveWaitFuture != null && memoryPool.getFreeBytes() <= 0) {
                    // Netted bytes never reach the pool, so keep the waiter behind the pool's own wait;
                    // a 0-byte reserve returns that future and only fires async reserve listeners.
                    recordDeferredPoolWaitLocked(memoryPool.reserve(taskId, 0));
                }
            }
            return deducted;
        }
    }

    @GuardedBy("this")
    private void flushDeferredLocked()
    {
        if (deferredReserves.isEmpty()) {
            return;
        }
        long hardCap = hardCapBytes;
        boolean flushed = false;
        for (DeferredReserve entry : deferredReserves) {
            long poolUsed = memoryPool.getQueryMemoryReservation(queryId);
            if (!exceedsLimit(poolUsed, entry.bytes, hardCap)) {
                ListenableFuture<Void> poolFuture = reservePool(entry.taskId, entry.tag, entry.bytes, null, 0);
                totalDeferredBytes -= entry.bytes;
                entry.bytes = 0;
                flushed = true;
                recordDeferredPoolWaitLocked(poolFuture);
            }
        }
        if (flushed) {
            deferredReserves.removeIf(entry -> entry.bytes == 0);
            verify(totalDeferredBytes >= 0, "totalDeferredBytes underflow: %s", totalDeferredBytes);
        }
    }

    @GuardedBy("this")
    private void recordDeferredPoolWaitLocked(ListenableFuture<Void> poolFuture)
    {
        if (reserveWaitFuture != null && !poolFuture.isDone()) {
            deferredPoolWait = poolFuture;
        }
    }

    @GuardedBy("this")
    @Nullable
    private ListenableFuture<Void> takeDeferredPoolWaitLocked()
    {
        ListenableFuture<Void> wait = deferredPoolWait;
        deferredPoolWait = null;
        return wait;
    }

    private void freePoolOrDeferred(TaskId taskId, @Nullable String tag, long bytes)
    {
        long deducted = deductDeferredIfAny(taskId, tag, bytes);
        long poolFree = bytes - deducted;
        if (poolFree > 0) {
            // Free the pool outside the budget lock so pool future completions never run while this budget monitor is held.
            if (tag == null) {
                memoryPool.free(taskId, poolFree);
            }
            else {
                memoryPool.free(taskId, tag, poolFree);
            }
        }
    }

    public void free(TaskId taskId, String tag, long bytes)
    {
        requireNonNull(taskId, "taskId is null");
        requireNonNull(tag, "tag is null");
        checkArgument(bytes >= 0, "bytes must be >= 0: %s", bytes);
        if (bytes == 0) {
            return;
        }
        freePoolOrDeferred(taskId, tag, bytes);
        onPoolBytesFreed();
    }

    @Override
    public void free(TaskId taskId, long bytes)
    {
        requireNonNull(taskId, "taskId is null");
        checkArgument(bytes >= 0, "bytes must be >= 0: %s", bytes);
        if (bytes == 0) {
            return;
        }
        freePoolOrDeferred(taskId, null, bytes);
        onPoolBytesFreed();
    }

    private void onPoolBytesFreed()
    {
        Resolution resolution;
        synchronized (this) {
            poolFreesObserved++;
            resetZeroProgressLocked();
            resolution = resolveWaitersLocked(false);
        }
        resolution.apply();
    }

    /// Release `bytes` trimmed from `lease` (such as on park or trim-signal
    /// handling) and acknowledge any pending trim wave for `lease`. Returns
    /// the trim epoch observed under the budget lock.
    @Override
    public int freeLease(LeaseParticipant lease, TaskId taskId, long bytes)
    {
        requireNonNull(lease, "lease is null");
        requireNonNull(taskId, "taskId is null");
        checkArgument(bytes >= 0, "bytes must be >= 0: %s", bytes);
        if (bytes > 0) {
            freePoolOrDeferred(taskId, null, bytes);
        }
        StepResult step;
        int epoch;
        synchronized (this) {
            if (bytes > 0) {
                poolFreesObserved++;
                resetZeroProgressLocked();
            }
            leasesWithSlack.remove(lease);
            boolean trimEmptied = removePendingTrimLocked(lease);
            epoch = trimEpoch;
            step = trimEmptied
                    ? finishTrimWaveLocked()
                    : new StepResult(resolveWaitersLocked(false), ImmutableList.of(), null);
        }
        applyStep(step);
        return epoch;
    }

    /// Acknowledge a trim signal when `lease` already consumed its slack
    /// (zero bytes to free), preventing waiters from stranding on `lease`.
    /// Returns the trim epoch observed under the budget lock.
    @Override
    public int onTrimObserved(LeaseParticipant lease)
    {
        requireNonNull(lease, "lease is null");
        StepResult step = null;
        int epoch;
        synchronized (this) {
            leasesWithSlack.remove(lease);
            boolean trimEmptied = removePendingTrimLocked(lease);
            epoch = trimEpoch;
            if (trimEmptied) {
                step = finishTrimWaveLocked();
            }
        }
        if (step != null) {
            applyStep(step);
        }
        return epoch;
    }

    /// Unregister `lease`, release any remaining `remainingBytes`, and drain
    /// `pendingTrimLeases`. Safe on normal exit, park, abort, cancel, and
    /// exception unwind.
    @Override
    public void closeLease(LeaseParticipant lease, TaskId taskId, long remainingBytes)
    {
        requireNonNull(lease, "lease is null");
        requireNonNull(taskId, "taskId is null");
        checkArgument(remainingBytes >= 0, "remainingBytes must be >= 0: %s", remainingBytes);
        liveLeases.remove(lease);
        freeLease(lease, taskId, remainingBytes);
    }

    private void unregisterLease(LeaseParticipant lease)
    {
        liveLeases.remove(lease);
        onTrimObserved(lease);
    }

    /// Whether the query must stop pulling new input, such as the next
    /// remote fetch, because it is paused or over its budget with reclaimable
    /// or actively reclaiming memory.
    public boolean isPausedOrOverBudget()
    {
        long budget = budgetBytes;
        if (budget == 0) {
            return true;
        }
        long limit = Math.min(budget, hardCapBytes);
        long used = usedBytes();
        if (used <= limit) {
            return false;
        }
        return pendingTrimActive
                || (mode == BudgetMode.SPILL_AT_BUDGET && (hasReclaimableMemory() || hasOutstandingReclaim()));
    }

    /// The most memory the query can use now: the smaller of its budget and hard
    /// cap, or less if other queries have taken a part of the worker memory pool.
    /// What the query itself reserves does not change it while the pool is below the
    /// high watermark, above which the
    /// [NodeResourceController][io.trino.execution.NodeResourceController] takes memory
    /// back. It is never less than what the query uses, unless its budget is. Does not
    /// take the budget lock.
    public long availableLimitBytes()
    {
        long used = poolUsedBytes();
        long maxPoolBytes = memoryPool.getMaxBytes();
        long freeBytes = memoryPool.getFreeBytes() - (maxPoolBytes - (long) (maxPoolBytes * DEFAULT_HIGH_WATERMARK));
        return Math.min(Math.min(budgetBytes, hardCapBytes), saturatedAdd(used, Math.max(0, freeBytes)));
    }

    /// Whether the query uses less than half of its [available limit][#availableLimitBytes()],
    /// so an operator can buffer more rows before it spills. Does not take the budget lock.
    public boolean hasSpareMemory()
    {
        return usedBytes() < availableLimitBytes() / 2;
    }

    /// Completes when the query may grow again. Never fails.
    public ListenableFuture<Void> whenAllowedToGrow()
    {
        List<PendingSignal> signals = ImmutableList.of();
        ListenableFuture<Void> result;
        synchronized (this) {
            long budget = budgetBytes;
            long limit = Math.min(budget, hardCapBytes);
            long used = usedBytes();
            boolean hasReclaimableOrOutstanding = mode == BudgetMode.SPILL_AT_BUDGET
                    && (hasReclaimableMemory() || hasOutstandingReclaim());
            if (!isGateClosedLocked(budget, limit, used, hasReclaimableOrOutstanding)) {
                return NOT_BLOCKED;
            }
            if (allowedToGrowFuture == null) {
                allowedToGrowFuture = new NonCancellableFuture();
                armTrimLocked(null);
                long targetFree = budget == 0 ? used : used - limit;
                signals = selectSignalsLocked(targetFree, activeReclaimPriority, true);
            }
            result = allowedToGrowFuture;
        }
        dispatchSignals(signals);
        return result;
    }

    /// Track an owner until the returned handle closes. The budget reads
    /// [SpillableOwner#reclaimableBytes()] to choose whom to ask, and asks
    /// through `signal`. Callers report each completed reclaim pass through
    /// [OwnerHandle#reclaimFinished(long)]; unwound passes clear when
    /// re-serviced or when the handle closes.
    public OwnerHandle registerOwner(SpillableOwner owner, ReclaimSignal signal)
    {
        requireNonNull(owner, "owner is null");
        requireNonNull(signal, "signal is null");
        OwnerRegistration registration = new OwnerRegistration(owner, signal);
        owners.add(registration);

        PendingSignal immediateSignal = null;
        synchronized (this) {
            resetZeroProgressLocked();
            if (mode == BudgetMode.SPILL_AT_BUDGET) {
                long budget = budgetBytes;
                long limit = Math.min(budget, hardCapBytes);
                long used = usedBytes();
                if (budget == 0 || used > limit) {
                    long reclaimable = owner.reclaimableBytes();
                    long targetFree = budget == 0 ? used : used - limit;
                    if (budget > 0) {
                        long inFlight = saturatedAdd(inFlightReclaimBytesLocked(), pendingTrimSlackLocked());
                        targetFree = inFlight >= targetFree ? 0L : targetFree - inFlight;
                    }
                    if (reclaimable > 0 && targetFree > 0) {
                        long requested = Math.min(targetFree, reclaimable);
                        registration.signaledEpoch = reclaimEpoch;
                        registration.signaledFreesObserved = poolFreesObserved;
                        registration.signaledUsedBytes = used;
                        registration.reclaimRequestedBytes = requested;
                        registration.signaledPriority = activeReclaimPriority;
                        registration.reclaimOutstanding = true;
                        immediateSignal = new PendingSignal(signal, requested, activeReclaimPriority);
                    }
                }
            }
        }
        if (immediateSignal != null) {
            immediateSignal.dispatch();
        }
        return new OwnerHandle()
        {
            @Override
            public void reclaimFinished(long bytesFreed)
            {
                onOwnerReclaimFinished(registration, bytesFreed);
            }

            @Override
            public void close()
            {
                unregisterOwner(registration);
            }
        };
    }

    /// Mark an operator-initiated spill in progress until the returned handle
    /// closes. While open, peers reserving past the hard cap wait instead of
    /// failing immediately, and closing the handle resolves waiters once no
    /// reclaim or spill remains active.
    public UncheckedCloseable beginSpill()
    {
        if (mode != BudgetMode.SPILL_AT_BUDGET) {
            return () -> {};
        }
        synchronized (this) {
            activeSpills.incrementAndGet();
        }
        AtomicBoolean closed = new AtomicBoolean();
        return () -> {
            if (closed.compareAndSet(false, true)) {
                endSpill();
            }
        };
    }

    private void endSpill()
    {
        StepResult step;
        synchronized (this) {
            checkState(activeSpills.get() > 0, "No active spill to finish");
            activeSpills.decrementAndGet();
            step = finishReclaimStepLocked(false);
        }
        applyStep(step);
    }

    private void onOwnerReclaimFinished(OwnerRegistration registration, long bytesFreed)
    {
        checkArgument(bytesFreed >= 0, "bytesFreed must be >= 0: %s", bytesFreed);
        StepResult step;
        synchronized (this) {
            if (registration.removed.get()) {
                return;
            }
            registration.reclaimOutstanding = false;
            registration.reclaimRequestedBytes = 0;
            registration.signaledPriority = ReclaimPriority.ROUTINE;
            boolean madeProgress = bytesFreed > 0
                    && (poolFreesObserved != registration.signaledFreesObserved || usedBytes() < registration.signaledUsedBytes);
            if (madeProgress) {
                resetZeroProgressLocked();
            }
            step = finishReclaimStepLocked(madeProgress);
        }
        applyStep(step);
    }

    /// Register a task failure hook invoked outside the budget lock when a
    /// reclaim round ends with nothing reclaimable above the hard cap. Close
    /// the returned handle when the task ends.
    public UncheckedCloseable registerTaskFailureHook(Consumer<Throwable> onFailure)
    {
        requireNonNull(onFailure, "onFailure is null");
        taskFailureHooks.add(onFailure);
        AtomicBoolean removed = new AtomicBoolean();
        return () -> {
            if (removed.compareAndSet(false, true)) {
                taskFailureHooks.remove(onFailure);
            }
        };
    }

    private void unregisterOwner(OwnerRegistration registration)
    {
        if (!registration.markRemoved()) {
            return;
        }
        owners.remove(registration);
        StepResult step;
        synchronized (this) {
            registration.reclaimOutstanding = false;
            registration.reclaimRequestedBytes = 0;
            registration.signaledPriority = ReclaimPriority.ROUTINE;
            resetZeroProgressLocked();
            step = finishReclaimStepLocked(false);
        }
        applyStep(step);
    }

    @GuardedBy("this")
    private void resetZeroProgressLocked()
    {
        zeroProgressRounds = 0;
        if (stalledOwnerCount == 0) {
            return;
        }
        for (OwnerRegistration registration : owners) {
            if (registration.stalled) {
                registration.stalled = false;
            }
        }
        stalledOwnerCount = 0;
    }

    @GuardedBy("this")
    private StepResult finishReclaimStepLocked(boolean startNewRoundOnProgress)
    {
        boolean roundEnded = !hasOutstandingReclaim() && pendingTrimLeases.isEmpty();
        Resolution resolution = resolveWaitersLocked(roundEnded);
        List<PendingSignal> signals = ImmutableList.of();
        String stallWarning = null;
        if (mode == BudgetMode.SPILL_AT_BUDGET && resolution.failure == null) {
            long budget = budgetBytes;
            long limit = Math.min(budget, hardCapBytes);
            long used = usedBytes();
            if ((budget == 0 || used > limit) && hasReclaimableMemory()) {
                long targetFree = budget == 0 ? used : used - limit;
                boolean pendingWaiter = reserveWaitFuture != null || allowedToGrowFuture != null;
                signals = selectSignalsLocked(targetFree, activeReclaimPriority, startNewRoundOnProgress);
                if (signals.isEmpty() && pendingWaiter && !hasOutstandingReclaim() && pendingTrimLeases.isEmpty()) {
                    if (++zeroProgressRounds >= MAX_ZERO_PROGRESS_ROUNDS) {
                        stallWarning = markStalledOwnersLocked();
                        zeroProgressRounds = 0;
                        verify(resolution.isEmpty(), "Overwriting non-empty resolution on stall");
                        resolution = resolveWaitersLocked(true);
                        if (resolution.failure == null && hasReclaimableMemory()) {
                            signals = selectSignalsLocked(targetFree, activeReclaimPriority, false);
                        }
                    }
                    else {
                        signals = selectSignalsLocked(targetFree, activeReclaimPriority, true);
                    }
                }
            }
        }
        return new StepResult(resolution, signals, stallWarning);
    }

    @GuardedBy("this")
    private StepResult finishTrimWaveLocked()
    {
        boolean roundEnded = !hasOutstandingReclaim();
        Resolution resolution = resolveWaitersLocked(roundEnded);
        List<PendingSignal> signals = ImmutableList.of();
        if (mode == BudgetMode.SPILL_AT_BUDGET && resolution.failure == null) {
            long budget = budgetBytes;
            long limit = Math.min(budget, hardCapBytes);
            long used = usedBytes();
            if ((budget == 0 || used > limit) && hasReclaimableMemory()) {
                long targetFree = budget == 0 ? used : used - limit;
                signals = selectSignalsLocked(targetFree, activeReclaimPriority, true);
            }
        }
        return new StepResult(resolution, signals, null);
    }

    @GuardedBy("this")
    private String markStalledOwnersLocked()
    {
        long total = 0;
        List<String> stalledOwners = new ArrayList<>();
        for (OwnerRegistration registration : owners) {
            if (registration.stalled || registration.signaledEpoch != reclaimEpoch) {
                continue;
            }
            long reclaimable = registration.owner.reclaimableBytes();
            if (reclaimable > 0) {
                registration.stalled = true;
                stalledOwnerCount++;
                total = saturatedAdd(total, reclaimable);
                stalledOwners.add(registration.owner + "=" + succinctBytes(reclaimable));
            }
        }
        return "Reclaim made no progress after %s rounds for query %s; treating %s as non-reclaimable (owners: %s)".formatted(
                zeroProgressRounds,
                queryId,
                succinctBytes(total),
                stalledOwners);
    }

    private void applyStep(StepResult step)
    {
        if (step.stallWarning() != null) {
            log.warn("%s", step.stallWarning());
        }
        applyResolution(step.resolution());
        dispatchSignals(step.signals());
    }

    private boolean hasReclaimableMemory()
    {
        for (OwnerRegistration registration : owners) {
            if (!registration.stalled && registration.owner.reclaimableBytes() > 0) {
                return true;
            }
        }
        return false;
    }

    @GuardedBy("this")
    private boolean isGateClosedLocked(long budget, long limit, long used, boolean hasReclaimableOrOutstanding)
    {
        if (budget == 0) {
            return true;
        }
        if (used > limit && !pendingTrimLeases.isEmpty()) {
            return true;
        }
        return mode == BudgetMode.SPILL_AT_BUDGET && used > limit && hasReclaimableOrOutstanding;
    }

    @GuardedBy("this")
    private Resolution resolveWaitersLocked(boolean allowExhaustion)
    {
        if (!allowExhaustion
                && allowedToGrowFuture == null
                && reserveWaitFuture == null
                && pendingTrimLeases.isEmpty()
                && deferredReserves.isEmpty()
                && deferredPoolWait == null
                && activeReclaimPriority == ReclaimPriority.ROUTINE) {
            return Resolution.EMPTY;
        }

        flushDeferredLocked();

        NonCancellableFuture completeAllowed = null;
        NonCancellableFuture completeReserve = null;
        ListenableFuture<Void> completeReservePoolWait = null;
        NonCancellableFuture failReserve = null;
        RuntimeException failure = null;

        long budget = budgetBytes;
        long hardCap = hardCapBytes;
        long limit = Math.min(budget, hardCap);
        long used = usedBytes();
        boolean hasPendingTrim = !pendingTrimLeases.isEmpty();
        boolean hasReclaimable = mode == BudgetMode.SPILL_AT_BUDGET && hasReclaimableMemory();
        boolean hasOutstanding = hasOutstandingReclaim();

        if (allowedToGrowFuture != null && !isGateClosedLocked(budget, limit, used, hasReclaimable || hasOutstanding)) {
            completeAllowed = allowedToGrowFuture;
            allowedToGrowFuture = null;
        }

        if (reserveWaitFuture != null) {
            if (budget > 0 && used <= limit && deferredReserves.isEmpty()) {
                completeReserve = reserveWaitFuture;
                reserveWaitFuture = null;
                completeReservePoolWait = takeDeferredPoolWaitLocked();
                clearPendingTrimLocked();
                activeReclaimPriority = ReclaimPriority.ROUTINE;
            }
            else if (allowExhaustion && !hasPendingTrim && !hasReclaimable && !hasOutstanding) {
                if (used > hardCap) {
                    failReserve = reserveWaitFuture;
                    reserveWaitFuture = null;
                    deferredPoolWait = null;
                    failure = hardCapExceededLocked(hardCap, used);
                }
                else if (budget > 0 && deferredReserves.isEmpty()) {
                    completeReserve = reserveWaitFuture;
                    reserveWaitFuture = null;
                    completeReservePoolWait = takeDeferredPoolWaitLocked();
                    activeReclaimPriority = ReclaimPriority.ROUTINE;
                }
            }
        }
        else {
            deferredPoolWait = null;
            if (budget > 0 && used <= limit && deferredReserves.isEmpty()) {
                clearPendingTrimLocked();
                activeReclaimPriority = ReclaimPriority.ROUTINE;
            }
            else if (allowExhaustion && !hasPendingTrim && !hasReclaimable && !hasOutstanding && used > hardCap) {
                failure = hardCapExceededLocked(hardCap, used);
            }
        }

        return new Resolution(completeAllowed, completeReserve, completeReservePoolWait, failReserve, failure);
    }

    @GuardedBy("this")
    private RuntimeException hardCapExceededLocked(long hardCap, long used)
    {
        long deferred = totalDeferredBytes;
        return exceededLimitException(hardCap, used - deferred, deferred);
    }

    private void applyResolution(Resolution resolution)
    {
        resolution.apply();
        if (resolution.failure != null) {
            for (Consumer<Throwable> hook : taskFailureHooks) {
                hook.accept(resolution.failure);
            }
        }
    }

    @GuardedBy("this")
    private long inFlightReclaimBytesLocked()
    {
        long total = 0;
        for (OwnerRegistration registration : owners) {
            if (registration.stalled || !registration.reclaimOutstanding) {
                continue;
            }
            long inFlight = Math.max(registration.reclaimRequestedBytes, Math.max(0L, registration.owner.reclaimableBytes()));
            total = saturatedAdd(total, inFlight);
        }
        return total;
    }

    @GuardedBy("this")
    private void updateLeaseSlackMembershipLocked(LeaseParticipant lease, long grantedCushion)
    {
        if (grantedCushion > 0) {
            // The caller is the lease's own driver, so its leased bytes are the value before this grant
            leasesWithSlack.put(lease, new ChargedCushion(lease.leasedBytesOpaque(), grantedCushion));
        }
        else {
            leasesWithSlack.remove(lease);
        }
    }

    @GuardedBy("this")
    private long computeSafeCushionLocked(
            long effectiveLimit,
            long usedAfterExact,
            long exactNeed,
            long desiredCushion,
            @Nullable LeaseParticipant callerLease)
    {
        if (desiredCushion <= 0 || effectiveLimit <= 0) {
            return 0;
        }
        long queryHeadroom = effectiveLimit > usedAfterExact ? effectiveLimit - usedAfterExact : 0;
        long poolFree = memoryPool.getFreeBytes();
        long poolHeadroom = poolFree > exactNeed ? poolFree - exactNeed : 0;
        long headroom = Math.min(queryHeadroom, poolHeadroom);
        // Scale cushion by active slack holders rather than all live leases: parked
        // drivers trim before parking and hold zero slack, so counting them would
        // drop the cushion to zero hundreds of MiB below the cap on deep queries.
        int activeWithSlack = leasesWithSlack.size() + (callerLease != null && leasesWithSlack.containsKey(callerLease) ? 0 : 1);
        int activeDrivers = Math.max(4, activeWithSlack);
        long perDriverShare = headroom / (4L * activeDrivers);
        if (perDriverShare < MIN_LEASE_GRANULE_BYTES) {
            return 0;
        }
        long capped = Math.min(MAX_LEASE_BYTES, Long.highestOneBit(perDriverShare));
        return Math.min(desiredCushion, capped);
    }

    @GuardedBy("this")
    private long sumReclaimableSlackLocked(@Nullable LeaseParticipant excludeLease, @Nullable List<LeaseParticipant> slackHolders)
    {
        long total = 0;
        for (LeaseParticipant lease : liveLeases) {
            if (lease == excludeLease) {
                continue;
            }
            long slack = reclaimableSlackLocked(lease);
            if (slack > 0) {
                total = saturatedAdd(total, slack);
                if (slackHolders != null) {
                    slackHolders.add(lease);
                }
            }
        }
        return total;
    }

    @GuardedBy("this")
    private long pendingTrimSlackLocked()
    {
        long total = 0;
        for (LeaseParticipant lease : pendingTrimLeases) {
            long slack = reclaimableSlackLocked(lease);
            if (slack > 0) {
                total = saturatedAdd(total, slack);
            }
        }
        return total;
    }

    /// Slack `lease` can return on a trim. A lease publishes a grant only after
    /// the budget charged it, so until it does, the charged cushion counts as
    /// reclaimable even though the lease still shows no slack; a reservation in
    /// between then waits for the trim instead of failing the query.
    @GuardedBy("this")
    private long reclaimableSlackLocked(LeaseParticipant lease)
    {
        // Acquire-read leasedBytes before opaque-read usedBytes: exact grants write
        // usedBytes before release-storing leasedBytes, and lock-free !slackExposed
        // epoch refresh relies on this order so an exact grant never enters pendingTrimLeases.
        long leased = lease.leasedBytesOpaque();
        long used = lease.usedBytesOpaque();
        ChargedCushion charged = leasesWithSlack.get(lease);
        // Only while the lease has published nothing since. The grant covers the lease's new used
        // bytes exactly, plus the cushion. A close, or a trim back to the pre-grant leased bytes
        // (zero after a lease's first grant), also matches, so the returned cushion still counts
        // until freeLease takes the lock; that is harmless, as freeLease drops the entry and
        // resolves any wait the count caused.
        if (charged != null && leased == charged.leasedBefore()) {
            return charged.cushion();
        }
        return leased - used;
    }

    @GuardedBy("this")
    private void bumpTrimIfPeerSlackLocked(@Nullable LeaseParticipant excludeLease)
    {
        if (sumReclaimableSlackLocked(excludeLease, null) > 0) {
            trimSignal.setEpochRelease(++trimEpoch);
        }
    }

    @GuardedBy("this")
    private void armTrimLocked(@Nullable List<LeaseParticipant> slackHolders)
    {
        List<LeaseParticipant> holders = slackHolders;
        if (holders == null) {
            if (liveLeases.isEmpty()) {
                return;
            }
            holders = new ArrayList<>(liveLeases.size());
            sumReclaimableSlackLocked(null, holders);
        }
        if (holders.isEmpty()) {
            return;
        }
        trimSignal.setEpochRelease(++trimEpoch);
        pendingTrimLeases.addAll(holders);
        pendingTrimActive = true;
    }

    @GuardedBy("this")
    private boolean removePendingTrimLocked(LeaseParticipant lease)
    {
        if (pendingTrimLeases.isEmpty()) {
            return false;
        }
        boolean removed = pendingTrimLeases.remove(lease);
        boolean emptied = removed && pendingTrimLeases.isEmpty();
        if (emptied) {
            pendingTrimActive = false;
        }
        return emptied;
    }

    @GuardedBy("this")
    private void clearPendingTrimLocked()
    {
        if (!pendingTrimLeases.isEmpty()) {
            pendingTrimLeases.clear();
            pendingTrimActive = false;
        }
    }

    @GuardedBy("this")
    private List<PendingSignal> selectSignalsLocked(long targetBytes, ReclaimPriority priority, boolean startNewRound)
    {
        if (mode != BudgetMode.SPILL_AT_BUDGET || targetBytes <= 0 || owners.isEmpty()) {
            return ImmutableList.of();
        }
        long epoch = startNewRound ? reclaimEpoch + 1 : reclaimEpoch;

        List<PendingSignal> signals = null;
        long pendingTrim = budgetBytes == 0 ? 0L : pendingTrimSlackLocked();
        long remaining = pendingTrim >= targetBytes ? 0L : targetBytes - pendingTrim;
        List<OwnerCandidate> candidates = null;
        for (OwnerRegistration registration : owners) {
            if (registration.stalled) {
                continue;
            }
            if (registration.reclaimOutstanding) {
                long reclaimable = Math.max(0L, registration.owner.reclaimableBytes());
                long inFlight = Math.max(registration.reclaimRequestedBytes, reclaimable);
                if (priority.isHigherThan(registration.signaledPriority)) {
                    long escalated = Math.max(registration.reclaimRequestedBytes, Math.min(remaining, reclaimable));
                    if (escalated > 0) {
                        registration.reclaimRequestedBytes = escalated;
                        registration.signaledPriority = priority;
                        if (signals == null) {
                            signals = new ArrayList<>();
                        }
                        signals.add(new PendingSignal(registration.signal, escalated, priority));
                        inFlight = Math.max(escalated, reclaimable);
                    }
                }
                remaining = inFlight >= remaining ? 0L : remaining - inFlight;
                continue;
            }
            if (registration.signaledEpoch == epoch) {
                continue;
            }
            long reclaimable = registration.owner.reclaimableBytes();
            if (reclaimable <= 0) {
                continue;
            }
            if (candidates == null) {
                candidates = new ArrayList<>();
            }
            candidates.add(new OwnerCandidate(registration, reclaimable));
        }
        if (remaining <= 0 || candidates == null) {
            return signals == null ? ImmutableList.of() : signals;
        }
        reclaimEpoch = epoch;
        if (candidates.size() > 1) {
            candidates.sort(Comparator.comparingLong(OwnerCandidate::reclaimableBytes).reversed());
        }

        if (signals == null) {
            signals = new ArrayList<>(candidates.size());
        }
        long used = usedBytes();
        for (OwnerCandidate candidate : candidates) {
            long requested = Math.min(remaining, candidate.reclaimableBytes());
            candidate.registration().signaledEpoch = epoch;
            candidate.registration().signaledFreesObserved = poolFreesObserved;
            candidate.registration().signaledUsedBytes = used;
            candidate.registration().reclaimRequestedBytes = requested;
            candidate.registration().signaledPriority = priority;
            candidate.registration().reclaimOutstanding = true;
            signals.add(new PendingSignal(candidate.registration().signal, requested, priority));
            remaining -= requested;
            if (remaining <= 0) {
                break;
            }
        }
        return signals;
    }

    @GuardedBy("this")
    private RuntimeException exceededLimitException(long limitBytes, long allocated, long delta)
    {
        return exceededLocalUserMemoryLimit(succinctBytes(limitBytes), getAdditionalFailureInfo(memoryPool, queryId, allocated, delta));
    }

    private static ListenableFuture<Void> combineBudgetAndPool(ListenableFuture<Void> budgetFuture, ListenableFuture<Void> poolFuture)
    {
        if (poolFuture.isDone()) {
            return budgetFuture;
        }
        NonCancellableFuture combined = new NonCancellableFuture();
        AtomicInteger remaining = new AtomicInteger(2);
        FutureCallback<Void> callback = new FutureCallback<>()
        {
            @Override
            public void onSuccess(@Nullable Void result)
            {
                if (remaining.decrementAndGet() == 0) {
                    combined.complete();
                }
            }

            @Override
            public void onFailure(Throwable throwable)
            {
                combined.fail(throwable);
            }
        };
        Futures.addCallback(budgetFuture, callback, directExecutor());
        Futures.addCallback(poolFuture, callback, directExecutor());
        return combined;
    }

    private static void dispatchSignals(List<PendingSignal> signals)
    {
        for (PendingSignal signal : signals) {
            signal.dispatch();
        }
    }

    private static boolean exceedsLimit(long used, long delta, long limit)
    {
        return used > limit || delta > limit - used;
    }

    private static long saturatedOverBudget(long used, long delta, long budget)
    {
        long projected = saturatedAdd(used, delta);
        return Math.max(0L, projected - budget);
    }

    private record StepResult(Resolution resolution, List<PendingSignal> signals, @Nullable String stallWarning) {}

    private record OwnerCandidate(OwnerRegistration registration, long reclaimableBytes) {}

    private record PendingSignal(ReclaimSignal signal, long targetBytes, ReclaimPriority priority)
    {
        void dispatch()
        {
            signal.request(targetBytes, priority);
        }
    }

    private record Resolution(
            @Nullable NonCancellableFuture completeAllowed,
            @Nullable NonCancellableFuture completeReserve,
            @Nullable ListenableFuture<Void> completeReservePoolWait,
            @Nullable NonCancellableFuture failReserve,
            @Nullable RuntimeException failure)
    {
        private static final Resolution EMPTY = new Resolution(null, null, null, null, null);

        boolean isEmpty()
        {
            return completeAllowed == null && completeReserve == null && failReserve == null && failure == null;
        }

        void apply()
        {
            if (completeAllowed != null) {
                completeAllowed.complete();
            }
            if (completeReserve != null) {
                if (completeReservePoolWait == null) {
                    completeReserve.complete();
                }
                else {
                    completeReservePoolWait.addListener(completeReserve::complete, directExecutor());
                }
            }
            if (failReserve != null && failure != null) {
                failReserve.fail(failure);
            }
        }
    }

    /// The leased bytes a lease held when the budget last charged it a cushioned
    /// grant, and that grant's cushion.
    private record ChargedCushion(long leasedBefore, long cushion) {}

    private static final class DeferredReserve
    {
        private final TaskId taskId;
        @Nullable
        private final String tag;
        private long bytes;

        private DeferredReserve(TaskId taskId, @Nullable String tag, long bytes)
        {
            this.taskId = taskId;
            this.tag = tag;
            this.bytes = bytes;
        }
    }

    private static final class OwnerRegistration
    {
        private final SpillableOwner owner;
        private final ReclaimSignal signal;
        private final AtomicBoolean removed = new AtomicBoolean();
        private long signaledEpoch;
        private long signaledFreesObserved;
        private long signaledUsedBytes;
        private long reclaimRequestedBytes;
        private ReclaimPriority signaledPriority = ReclaimPriority.ROUTINE;
        private volatile boolean reclaimOutstanding;
        private volatile boolean stalled;

        private OwnerRegistration(SpillableOwner owner, ReclaimSignal signal)
        {
            this.owner = owner;
            this.signal = signal;
        }

        private boolean markRemoved()
        {
            return removed.compareAndSet(false, true);
        }
    }

    private static final class NonCancellableFuture
            extends AbstractFuture<Void>
    {
        private void complete()
        {
            super.set(null);
        }

        private void fail(Throwable throwable)
        {
            super.setException(throwable);
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning)
        {
            return false;
        }
    }
}
