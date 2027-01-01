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
package io.trino.execution.v2.scheduler;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.units.Duration;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.executor.scheduler.SchedulerContext;
import io.trino.execution.v2.DriverControl;
import io.trino.execution.v2.V2OperatorStats;
import io.trino.execution.v2.memory.DriverMemoryLease;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.memory.ReclaimPriority;
import io.trino.execution.v2.memory.SpillableOwner;
import io.trino.operator.DriverContext;
import io.trino.operator.OperationTimer;
import io.trino.spi.UncheckedCloseable;
import jakarta.annotation.Nullable;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.LongConsumer;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.util.concurrent.Futures.addCallback;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.executor.scheduler.FairScheduler.QUANTUM_NANOS;
import static io.trino.execution.v2.memory.ReclaimPriority.ROUTINE;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/// Owned by the driver thread. Only cancel and reclaim signals may be called from another thread.
public final class DriverScheduler
        implements DriverControl, UncheckedCloseable
{
    private static final ThreadMXBean THREAD_MX_BEAN = ManagementFactory.getThreadMXBean();

    public interface Factory
    {
        DriverScheduler start(DriverContext driver);
    }

    @FunctionalInterface
    public interface ReclaimCoordinator
    {
        DynamicQueryBudget.OwnerHandle registerOwner(SpillableOwner owner, DynamicQueryBudget.ReclaimSignal signal);
    }

    private final DriverContext driver;
    private final boolean trackOperatorTiming;
    private final SchedulerContext scheduler;
    private final Function<BlockedReason, Runnable> splitBlocked;
    private final LongConsumer quantumProcessed;
    @Nullable
    private final ReclaimCoordinator reclaimCoordinator;
    private final Wakeup wakeup = new Wakeup();
    private final List<ListenableFuture<?>> observed = new ArrayList<>();
    private final List<PressureHook> pressureHooks = new ArrayList<>();
    private final List<ReclaimHook> reclaimHooks = new ArrayList<>();
    @Nullable
    private IdleHook idleHook;
    @Nullable
    private DriverMemoryLease memoryLease;
    private boolean relievingPressure;
    private boolean runningIdleHook;
    private boolean reclaiming;
    private boolean holdingHeadroom;
    private ReclaimPriority reclaimPriority = ROUTINE;
    private long parkedNanos;
    private long memoryParkedNanos;
    private long maintenanceParkedNanos;
    @Nullable
    private ListenableFuture<Void> downstreamFinished;
    private long startNanos;
    private long intervalWallStart;
    private long intervalCpuStart;
    private OperationTimer timer;
    @Nullable
    private V2OperatorStats activeOperator;
    @Nullable
    private TimingPhase activePhase;

    public DriverScheduler(DriverContext driver, SchedulerContext scheduler, Function<BlockedReason, Runnable> splitBlocked, LongConsumer quantumProcessed)
    {
        this(driver, scheduler, splitBlocked, quantumProcessed, defaultReclaimCoordinator(driver));
    }

    @Nullable
    private static ReclaimCoordinator defaultReclaimCoordinator(DriverContext driver)
    {
        return requireNonNull(driver, "driver is null")
                .getPipelineContext()
                .getTaskContext()
                .getQueryContext()
                .getDynamicQueryBudget()
                .filter(budget -> budget.mode() == DynamicQueryBudget.BudgetMode.SPILL_AT_BUDGET)
                .map(budget -> (ReclaimCoordinator) budget::registerOwner)
                .orElse(null);
    }

    public DriverScheduler(
            DriverContext driver,
            SchedulerContext scheduler,
            Function<BlockedReason, Runnable> splitBlocked,
            LongConsumer quantumProcessed,
            @Nullable ReclaimCoordinator reclaimCoordinator)
    {
        this.driver = requireNonNull(driver, "driver is null");
        // Unlike stock, disabling either timer flag skips per-operator wall recording too so disabled runs make zero hot-path clock reads.
        this.trackOperatorTiming = driver.isCpuTimerEnabled() && driver.isPerOperatorCpuTimerEnabled();
        this.scheduler = requireNonNull(scheduler, "scheduler is null");
        this.splitBlocked = requireNonNull(splitBlocked, "splitBlocked is null");
        this.quantumProcessed = requireNonNull(quantumProcessed, "quantumProcessed is null");
        this.reclaimCoordinator = reclaimCoordinator;
        driver.startProcessTimer();
        start();
    }

    @Override
    public UncheckedCloseable bindMemoryLease(DriverMemoryLease lease)
    {
        requireNonNull(lease, "lease is null");
        this.memoryLease = lease;
        return () -> {
            if (this.memoryLease == lease) {
                this.memoryLease = null;
            }
        };
    }

    private void trimMemoryLease()
    {
        if (memoryLease != null) {
            memoryLease.trimToExact();
        }
    }

    /// A local exchange can lose its last reader while this driver waits for
    /// input, build data or memory. Register one listener for the entire driver.
    @Override
    public void stopWhen(ListenableFuture<Void> downstreamFinished)
    {
        checkState(this.downstreamFinished == null, "Downstream completion already registered");
        this.downstreamFinished = requireNonNull(downstreamFinished, "downstreamFinished is null");
        downstreamFinished.addListener(wakeup::signal, directExecutor());
    }

    @Override
    public void checkpoint()
    {
        checkForStop(null);
        if (holdingHeadroom) {
            return;
        }
        if (memoryLease != null) {
            memoryLease.checkpointTrim();
        }
        if (!reclaiming && wakeup.reclaimPending) {
            runPendingReclaims();
            checkForStop(null);
        }
        if (System.nanoTime() - startNanos >= QUANTUM_NANOS || scheduler.isSlotOverdue()) {
            yieldQuantum();
            checkForStop(null);
            if (!reclaiming && wakeup.reclaimPending) {
                runPendingReclaims();
                checkForStop(null);
            }
        }
    }

    private void yieldQuantum()
    {
        stop();
        if (!scheduler.maybeYield()) {
            throw new CancellationException();
        }
        start();
    }

    /// Observe a pending operation once, even if the driver subsequently waits on a different resource.
    /// Its owner still has to await success before consuming its result or committing.
    @Override
    public void observe(ListenableFuture<?> future)
    {
        if (future.isDone()) {
            getFutureValue(future);
            return;
        }
        observed.add(future);
        addCallback(future, wakeup, directExecutor());
    }

    @Override
    public void flushMemory()
    {
        trimMemoryLease();
    }

    @Override
    public UncheckedCloseable onMemoryPressure(V2OperatorStats owner, Runnable relieve)
    {
        PressureHook hook = new PressureHook(requireNonNull(owner, "owner is null"), requireNonNull(relieve, "relieve is null"));
        pressureHooks.add(hook);
        return () -> {
            hook.closed = true;
            if (!relievingPressure) {
                pressureHooks.remove(hook);
            }
        };
    }

    @Override
    public UncheckedCloseable onReclaim(V2OperatorStats owner, SpillableOwner spillable)
    {
        requireNonNull(owner, "owner is null");
        requireNonNull(spillable, "spillable is null");
        ReclaimHook hook = new ReclaimHook(owner, spillable);
        reclaimHooks.add(hook);
        if (reclaimCoordinator != null) {
            try {
                hook.registration = reclaimCoordinator.registerOwner(spillable, hook);
            }
            catch (Throwable failure) {
                reclaimHooks.remove(hook);
                throw failure;
            }
        }
        return () -> closeReclaimHook(hook);
    }

    @Override
    public UncheckedCloseable onIdle(V2OperatorStats owner, Duration period, Runnable hook)
    {
        requireNonNull(owner, "owner is null");
        requireNonNull(period, "period is null");
        checkState(idleHook == null, "Idle hook already registered");
        IdleHook registered = new IdleHook(owner, period.roundTo(NANOSECONDS), requireNonNull(hook, "hook is null"));
        checkArgument(registered.periodNanos() > 0, "Idle period is not positive: %s", period);
        idleHook = registered;
        return () -> {
            if (idleHook == registered) {
                idleHook = null;
            }
        };
    }

    private void closeReclaimHook(ReclaimHook hook)
    {
        if (hook.closed) {
            return;
        }
        hook.closed = true;
        UncheckedCloseable registration = hook.registration;
        hook.registration = null;
        try {
            if (registration != null) {
                registration.close();
            }
        }
        finally {
            if (!reclaiming) {
                reclaimHooks.remove(hook);
            }
        }
    }

    @Override
    public ReclaimPriority reclaimPriority()
    {
        return reclaimPriority;
    }

    @Override
    public boolean isReclaiming()
    {
        return reclaiming;
    }

    @Override
    public boolean isHoldingHeadroom()
    {
        return holdingHeadroom;
    }

    @Override
    public UncheckedCloseable enterHeadroom()
    {
        checkState(!holdingHeadroom, "Driver already holds a maintenance headroom ticket");
        holdingHeadroom = true;
        return new UncheckedCloseable()
        {
            private boolean exited;

            @Override
            public void close()
            {
                if (!exited) {
                    exited = true;
                    holdingHeadroom = false;
                }
            }
        };
    }

    @Override
    public long parkedNanos()
    {
        return parkedNanos;
    }

    @Override
    public long memoryParkedNanos()
    {
        return memoryParkedNanos;
    }

    @Override
    public long maintenanceParkedNanos()
    {
        return maintenanceParkedNanos;
    }

    @Override
    public boolean isOperatorTimingEnabled()
    {
        return trackOperatorTiming;
    }

    @Override
    public void switchOperator(@Nullable V2OperatorStats operator, @Nullable TimingPhase phase)
    {
        if (!trackOperatorTiming) {
            return;
        }
        recordActiveOperator();
        activeOperator = operator;
        activePhase = phase;
    }

    @Override
    public void await(ListenableFuture<?> future, BlockedReason reason)
    {
        await(future, reason, null);
    }

    @Override
    public void await(ListenableFuture<?> future, BlockedReason reason, @Nullable WaitGuard inputGuard)
    {
        WaitGuard guard = activeGuard(inputGuard);
        // A hook runs inside another frame's wait. It must not wait itself.
        checkState(!relievingPressure, "A memory pressure hook must not wait");
        checkState(!runningIdleHook, "An idle hook must not wait");
        checkState(!holdingHeadroom, "Cannot wait for %s while holding maintenance headroom", reason);
        checkState(!reclaiming || reason != MEMORY, "Cannot wait for query memory while reclaiming");
        checkWait(future, guard);
        if (reason == MEMORY && !future.isDone()) {
            trimMemoryLease();
        }
        if (reason == MEMORY && !pressureHooks.isEmpty() && !future.isDone()) {
            relieveMemoryPressure(future);
            checkWait(future, guard);
        }
        if (!reclaiming && wakeup.reclaimPending && !future.isDone()) {
            runPendingReclaims();
            checkWait(future, guard);
        }
        if (!future.isDone()) {
            FutureSignal futureSignal = new FutureSignal();
            future.addListener(futureSignal, directExecutor());
            while (!future.isDone()) {
                boolean idle = parkUntilSignaled(future, futureSignal, reason, guard, !reclaiming, false);
                checkWait(future, guard);
                if (idle && !future.isDone()) {
                    runIdleHook();
                    checkWait(future, guard);
                }
                if (!reclaiming && wakeup.reclaimPending) {
                    runPendingReclaims();
                    checkWait(future, guard);
                    if (!future.isDone() && wakeup.reclaimPending && System.nanoTime() - startNanos >= QUANTUM_NANOS) {
                        yieldQuantum();
                        checkWait(future, guard);
                    }
                }
            }
        }
        getFutureValue(future);
        if (guard != null) {
            // Getting the result can publish a proof. Recheck without
            // consuming the successful operation again during unwind.
            checkWait(null, guard);
        }
    }

    @Override
    public void awaitMaintenance(ListenableFuture<?> future, @Nullable WaitGuard inputGuard)
    {
        WaitGuard guard = activeGuard(inputGuard);
        checkState(!relievingPressure, "A memory pressure hook must not wait");
        checkState(!runningIdleHook, "An idle hook must not wait");
        checkWait(future, guard);
        if (!future.isDone()) {
            FutureSignal futureSignal = new FutureSignal();
            future.addListener(futureSignal, directExecutor());
            while (!future.isDone()) {
                parkUntilSignaled(future, futureSignal, MEMORY, guard, false, true);
                checkWait(future, guard);
            }
        }
        getFutureValue(future);
        if (guard != null) {
            checkWait(null, guard);
        }
    }

    /// A reclaim runs inside another frame's wait and can spill rows other drivers still need,
    /// so input pruned meanwhile does not unwind it. The outer wait checks its guard next.
    @Nullable
    private WaitGuard activeGuard(@Nullable WaitGuard inputGuard)
    {
        return reclaiming ? null : inputGuard;
    }

    /// Return whether the park lasted the idle hook's period
    private boolean parkUntilSignaled(
            ListenableFuture<?> future,
            FutureSignal futureSignal,
            BlockedReason reason,
            @Nullable WaitGuard guard,
            boolean wakeOnReclaim,
            boolean maintenance)
    {
        SettableFuture<Void> ready = SettableFuture.create();
        boolean idle = false;
        // Publish before rechecking. Neither a cancellation, an independent failure,
        // nor a reclaim request can be lost between the check and parking this thread.
        futureSignal.ready = ready;
        wakeup.waiting = ready;
        if (wakeOnReclaim) {
            wakeup.reclaimWaiting = ready;
        }
        try {
            Runnable signal = () -> ready.set(null);
            if (guard != null) {
                guard.setWakeup(signal);
            }
            if (future.isDone()) {
                ready.set(null);
            }
            checkWait(future, guard);
            if (wakeOnReclaim && wakeup.reclaimPending) {
                ready.set(null);
            }
            if (!ready.isDone()) {
                stop();
                long parkStartNanos = System.nanoTime();
                driver.recordBlocked(ready);
                ready.addListener(splitBlocked.apply(reason), directExecutor());
                ScheduledFuture<?> idleTimer = null;
                try {
                    if (idleHook != null && !maintenance && !reclaiming) {
                        // The task's timer retains only this park's signal, never the driver
                        idleTimer = driver.getTimeoutExecutor().schedule(() -> ready.set(null), idleHook.periodNanos(), NANOSECONDS);
                    }
                    if (!scheduler.block(ready)) {
                        throw new CancellationException();
                    }
                }
                finally {
                    // Disarm on every exit. A timer that already ran ended an idle period.
                    if (idleTimer != null) {
                        idle = !idleTimer.cancel(false);
                    }
                    long blockedNanos = System.nanoTime() - parkStartNanos;
                    if (maintenance) {
                        maintenanceParkedNanos += blockedNanos;
                    }
                    else {
                        parkedNanos += blockedNanos;
                        if (reason == MEMORY) {
                            memoryParkedNanos += blockedNanos;
                        }
                    }
                }
                start();
            }
        }
        finally {
            if (guard != null) {
                guard.setWakeup(null);
            }
            futureSignal.ready = null;
            wakeup.reclaimWaiting = null;
            wakeup.waiting = null;
            // Group removal can return from block without a signal. Retire both the driver
            // and executor blocked accounting without cancelling the original operation.
            ready.set(null);
        }
        return idle;
    }

    private void checkWait(@Nullable ListenableFuture<?> future, @Nullable WaitGuard guard)
    {
        checkForStop(future);
        if (guard != null) {
            guard.check(future);
        }
    }

    @Override
    public void checkForFailure()
    {
        // Inspect on the driver even when the completion callback has not run yet.
        for (int index = observed.size() - 1; index >= 0; index--) {
            ListenableFuture<?> future = observed.get(index);
            if (future.isDone()) {
                getFutureValue(future);
                observed.remove(index);
            }
        }
    }

    private void checkForStop(@Nullable ListenableFuture<?> waiting)
    {
        if (wakeup.cancelled || driver.isTerminatingOrDone() || Thread.currentThread().isInterrupted()) {
            throw new CancellationException();
        }
        checkForFailure();
        if (downstreamFinished != null && downstreamFinished.isDone()) {
            // A successful stop must not hide an already failed wait.
            if (waiting != null && waiting.isDone()) {
                getFutureValue(waiting);
            }
            getFutureValue(downstreamFinished);
            throw new DownstreamFinishedException();
        }
    }

    private void runTimedHook(V2OperatorStats owner, Runnable action)
    {
        if (!trackOperatorTiming || activeOperator == owner) {
            action.run();
            return;
        }
        V2OperatorStats previousOperator = activeOperator;
        TimingPhase previousPhase = activePhase;
        switchOperator(owner, TimingPhase.PROCESS);
        try {
            action.run();
        }
        finally {
            switchOperator(previousOperator, previousPhase);
        }
    }

    private void runIdleHook()
    {
        IdleHook hook = idleHook;
        if (hook == null) {
            return;
        }
        runningIdleHook = true;
        try {
            runTimedHook(hook.owner(), hook.hook());
        }
        finally {
            runningIdleHook = false;
        }
    }

    /// Run the hooks registered so far until the pool can grant again. A hook
    /// can unregister itself or another hook while they run.
    private void relieveMemoryPressure(ListenableFuture<?> memory)
    {
        relievingPressure = true;
        try {
            int count = pressureHooks.size();
            for (int index = 0; index < count && !memory.isDone(); index++) {
                PressureHook hook = pressureHooks.get(index);
                if (!hook.closed) {
                    runTimedHook(hook.owner, hook.relieve);
                    // Report the freed bytes, so a satisfied wait runs no further hooks
                    trimMemoryLease();
                }
            }
        }
        finally {
            relievingPressure = false;
            pressureHooks.removeIf(hook -> hook.closed);
        }
    }

    /// Run pending reclaim requests on this driver thread. Each owner may park
    /// for maintenance headroom and spill IO, but may not re-enter reclaim. A
    /// hook must not wait, so a request it sees stays pending until it returns.
    private void runPendingReclaims()
    {
        if (reclaiming || relievingPressure || runningIdleHook || holdingHeadroom || !wakeup.reclaimPending) {
            return;
        }
        wakeup.reclaimPending = false;
        if (reclaimHooks.isEmpty()) {
            return;
        }
        reclaiming = true;
        List<FinishedReclaim> finished = null;
        Throwable failure = null;
        Throwable finishFailure = null;
        try {
            int count = reclaimHooks.size();
            for (int index = 0; index < count; index++) {
                ReclaimHook hook = reclaimHooks.get(index);
                if (hook.closed) {
                    continue;
                }
                ReclaimRequest request = hook.pending.getAndSet(null);
                if (request == null) {
                    continue;
                }
                DynamicQueryBudget.OwnerHandle registration = hook.registration;
                reclaimPriority = request.priority();
                long freed = 0;
                boolean hookCompleted = false;
                V2OperatorStats previousOperator = activeOperator;
                TimingPhase previousPhase = activePhase;
                boolean switched = trackOperatorTiming && previousOperator != hook.operator;
                if (switched) {
                    switchOperator(hook.operator, TimingPhase.PROCESS);
                }
                try {
                    freed = hook.spillable.reclaim(request.targetBytes());
                    checkState(freed >= 0, "Reclaim returned negative bytes: %s", freed);
                    hookCompleted = true;
                }
                finally {
                    if (switched) {
                        switchOperator(previousOperator, previousPhase);
                    }
                    reclaimPriority = ROUTINE;
                    if (hookCompleted) {
                        if (registration != null) {
                            if (finished == null) {
                                finished = new ArrayList<>();
                            }
                            finished.add(new FinishedReclaim(registration, freed));
                        }
                    }
                    else if (!hook.closed) {
                        hook.mergePending(request);
                    }
                }
            }
        }
        catch (Throwable t) {
            failure = t;
            throw t;
        }
        finally {
            reclaiming = false;
            reclaimHooks.removeIf(hook -> hook.closed);
            for (ReclaimHook hook : reclaimHooks) {
                if (!hook.closed && hook.pending.get() != null) {
                    wakeup.reclaimPending = true;
                    break;
                }
            }
            // Report the freed bytes before the budget learns the reclaim finished
            trimMemoryLease();
            if (finished != null) {
                for (FinishedReclaim entry : finished) {
                    try {
                        entry.handle().reclaimFinished(entry.bytesFreed());
                    }
                    catch (Throwable t) {
                        if (failure != null) {
                            failure.addSuppressed(t);
                        }
                        else if (finishFailure == null) {
                            finishFailure = t;
                        }
                        else {
                            finishFailure.addSuppressed(t);
                        }
                    }
                }
            }
        }
        if (finishFailure != null) {
            throwIfUnchecked(finishFailure);
            throw new RuntimeException(finishFailure);
        }
    }

    private record FinishedReclaim(DynamicQueryBudget.OwnerHandle handle, long bytesFreed) {}

    private static ReclaimRequest mergeRequests(@Nullable ReclaimRequest current, ReclaimRequest next)
    {
        if (current == null) {
            return next;
        }
        return new ReclaimRequest(
                Math.max(current.targetBytes(), next.targetBytes()),
                ReclaimPriority.higher(current.priority(), next.priority()));
    }

    private record ReclaimRequest(long targetBytes, ReclaimPriority priority) {}

    private record IdleHook(V2OperatorStats owner, long periodNanos, Runnable hook) {}

    private static final class PressureHook
    {
        private final V2OperatorStats owner;
        private final Runnable relieve;
        private boolean closed;

        private PressureHook(V2OperatorStats owner, Runnable relieve)
        {
            this.owner = owner;
            this.relieve = relieve;
        }
    }

    private final class ReclaimHook
            implements DynamicQueryBudget.ReclaimSignal
    {
        private final V2OperatorStats operator;
        private final SpillableOwner spillable;
        private final AtomicReference<ReclaimRequest> pending = new AtomicReference<>();
        @Nullable
        private DynamicQueryBudget.OwnerHandle registration;
        private boolean closed;

        private ReclaimHook(V2OperatorStats operator, SpillableOwner spillable)
        {
            this.operator = operator;
            this.spillable = spillable;
        }

        @Override
        public void request(long targetBytes, ReclaimPriority priority)
        {
            requireNonNull(priority, "priority is null");
            checkArgument(targetBytes >= 0, "targetBytes is negative");
            if (targetBytes == 0) {
                return;
            }
            mergePending(new ReclaimRequest(targetBytes, priority));
            wakeup.requestReclaim();
        }

        private void mergePending(ReclaimRequest incoming)
        {
            pending.accumulateAndGet(incoming, DriverScheduler::mergeRequests);
        }
    }

    public static final class DownstreamFinishedException
            extends RuntimeException
    {
        private DownstreamFinishedException()
        {
            super("Downstream finished", null, true, false);
        }
    }

    public void cancel()
    {
        wakeup.cancelled = true;
        wakeup.signal();
    }

    private void start()
    {
        startNanos = System.nanoTime();
        timer = new OperationTimer(driver.isCpuTimerEnabled(), false);
        if (trackOperatorTiming) {
            intervalWallStart = startNanos;
            intervalCpuStart = THREAD_MX_BEAN.getCurrentThreadCpuTime();
        }
    }

    private void stop()
    {
        trimMemoryLease();
        if (timer != null) {
            recordActiveOperator();
            driver.recordProcessed(timer);
            timer = null;
            // Split concurrency uses scheduled wall time. DriverContext separately records CPU.
            quantumProcessed.accept(System.nanoTime() - startNanos);
        }
    }

    private void recordActiveOperator()
    {
        if (!trackOperatorTiming || timer == null || activeOperator == null) {
            return;
        }
        long cpuEnd = THREAD_MX_BEAN.getCurrentThreadCpuTime();
        long wallEnd = System.nanoTime();
        long wallNanos = Math.max(0L, wallEnd - intervalWallStart);
        long cpuNanos = Math.max(0L, cpuEnd - intervalCpuStart);
        intervalWallStart = wallEnd;
        intervalCpuStart = cpuEnd;
        activeOperator.recordTiming(requireNonNull(activePhase, "activePhase is null"), wallNanos, cpuNanos);
    }

    @Override
    public void close()
    {
        for (ReclaimHook hook : ImmutableList.copyOf(reclaimHooks)) {
            closeReclaimHook(hook);
        }
        reclaimHooks.clear();
        pressureHooks.clear();
        idleHook = null;
        observed.clear();
        stop();
    }

    private static final class FutureSignal
            implements Runnable
    {
        @Nullable
        private volatile SettableFuture<Void> ready;

        @Override
        public void run()
        {
            SettableFuture<Void> current = ready;
            if (current != null) {
                current.set(null);
            }
        }
    }

    // An outstanding connector future must not retain a closed driver or its operators.
    private static final class Wakeup
            implements FutureCallback<Object>
    {
        private volatile boolean cancelled;
        private volatile boolean reclaimPending;
        @Nullable
        private volatile SettableFuture<Void> waiting;
        @Nullable
        private volatile SettableFuture<Void> reclaimWaiting;

        @Override
        public void onSuccess(@Nullable Object result) {}

        @Override
        public void onFailure(Throwable throwable)
        {
            signal();
        }

        public void requestReclaim()
        {
            reclaimPending = true;
            SettableFuture<Void> current = reclaimWaiting;
            if (current != null) {
                current.set(null);
            }
        }

        public void signal()
        {
            SettableFuture<Void> current = waiting;
            if (current != null) {
                current.set(null);
            }
        }
    }
}
