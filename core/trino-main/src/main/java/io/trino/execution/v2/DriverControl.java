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
import io.airlift.units.Duration;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.v2.memory.DriverMemoryLease;
import io.trino.execution.v2.memory.ReclaimPriority;
import io.trino.execution.v2.memory.SpillableOwner;
import io.trino.spi.UncheckedCloseable;
import jakarta.annotation.Nullable;

import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.v2.memory.ReclaimPriority.ROUTINE;
import static java.util.Objects.requireNonNull;

/**
 * Scheduling and cancellation for one driver. All calls run on the driver
 * thread. Cancellation and observed failures must interrupt any wait and
 * propagate to the owner before ordinary work resumes.
 */
public interface DriverControl
{
    void checkpoint();

    /**
     * A sink can lose its last reader during any wait. Register its terminal
     * signal once so the driver can unwind without flushing pending output.
     */
    default void stopWhen(ListenableFuture<Void> downstreamFinished)
    {
        throw new UnsupportedOperationException("Downstream stop is not supported");
    }

    /**
     * Relinquish runnable capacity while blocked. Return only after the
     * operation succeeds and this driver is allowed to run again.
     */
    void await(ListenableFuture<?> future, BlockedReason reason);

    /// A scheduler must publish its private wakeup before rechecking the
    /// guard, then detach it on every exit. Simple nonblocking controls
    /// only need the checks around the operation.
    default void await(ListenableFuture<?> future, BlockedReason reason, WaitGuard guard)
    {
        guard.check(future);
        await(future, reason);
        guard.check(future);
    }

    interface WaitGuard
    {
        void setWakeup(@Nullable Runnable wakeup);

        /// Pass null once the scheduler has verified operation success.
        void check(@Nullable ListenableFuture<?> waiting);
    }

    /// Check observed operations on return without yielding or starting a wait.
    default void checkForFailure() {}

    /**
     * Watch an outstanding operation for failure while doing other work.
     * The operator remains responsible for consuming its result.
     */
    void observe(ListenableFuture<?> future);

    /**
     * Register work that frees memory held by {@code owner}. Before blocking for
     * memory, the driver runs the hooks on its own thread until the pool can
     * grant again. A hook can run while its operator is suspended in an emit or
     * its own reservation, so it must keep anything a suspended frame still
     * reads. A hook must not wait. Close the handle to unregister.
     */
    default UncheckedCloseable onMemoryPressure(V2OperatorStats owner, Runnable relieve)
    {
        requireNonNull(owner, "owner is null");
        requireNonNull(relieve, "relieve is null");
        return () -> {};
    }

    /// Register state the query budget can ask {@code owner} to reclaim. After
    /// a request, the driver calls [SpillableOwner#reclaim] on its own thread
    /// at its next safe point, including while it waits. Close the handle to
    /// unregister.
    default UncheckedCloseable onReclaim(V2OperatorStats owner, SpillableOwner spillable)
    {
        requireNonNull(owner, "owner is null");
        requireNonNull(spillable, "spillable is null");
        return () -> {};
    }

    /// Register work {@code owner} runs on the driver thread each time it stays
    /// parked in an ordinary wait for `period`, then it resumes the wait. Not
    /// run in maintenance waits or reclaims. A hook can run while its operator
    /// is suspended in an emit or its own wait. A hook may change memory
    /// reservations, which a later memory wait honors, but must not wait. A
    /// driver has at most one idle hook. Close the handle to unregister.
    default UncheckedCloseable onIdle(V2OperatorStats owner, Duration period, Runnable hook)
    {
        requireNonNull(owner, "owner is null");
        requireNonNull(period, "period is null");
        requireNonNull(hook, "hook is null");
        return () -> {};
    }

    /// Report memory this driver freed but still holds for reuse, before telling
    /// the query budget that memory came back.
    default void flushMemory() {}

    /// Attach this driver's Level-1 memory lease so checkpoints poll trim epochs
    /// and every relinquish or park returns idle slack before blocking.
    default UncheckedCloseable bindMemoryLease(DriverMemoryLease lease)
    {
        requireNonNull(lease, "lease is null");
        return () -> {};
    }

    /// Wait for maintenance headroom or spill IO without running pressure or
    /// reclaim hooks. Permitted while holding a maintenance headroom ticket.
    default void awaitMaintenance(ListenableFuture<?> future, @Nullable WaitGuard guard)
    {
        if (guard != null) {
            await(future, MEMORY, guard);
            return;
        }
        await(future, MEMORY);
    }

    /// Priority of the reclaim currently running on this driver thread, or
    /// [ReclaimPriority#ROUTINE] outside an external reclaim frame.
    default ReclaimPriority reclaimPriority()
    {
        return ROUTINE;
    }

    /// Whether this driver thread is running a reclaim the query budget requested.
    default boolean isReclaiming()
    {
        return false;
    }

    /// Whether this driver thread is in a scope of [#enterHeadroom].
    default boolean isHoldingHeadroom()
    {
        return false;
    }

    /// Until the returned handle closes, keep reclaims away from this driver
    /// thread, and let it wait only for spill. For work on a maintenance headroom
    /// ticket, and for a merge that writes a run on the operator's own allocation.
    /// Nested entry is forbidden.
    default UncheckedCloseable enterHeadroom()
    {
        return () -> {};
    }

    /// Cumulative nanoseconds this driver thread spent parked in [#await],
    /// excluding nested maintenance waits. Returns negative if the control does
    /// not track parks.
    default long parkedNanos()
    {
        return -1;
    }

    /// Cumulative nanoseconds this driver thread spent parked on memory budget
    /// waits, excluding in-frame pressure hooks, reclaims and nested
    /// maintenance waits. Returns negative if the control does not track parks.
    default long memoryParkedNanos()
    {
        return -1;
    }

    /// Cumulative nanoseconds this driver thread spent parked in
    /// [#awaitMaintenance]. Returns negative if the control does not track parks.
    default long maintenanceParkedNanos()
    {
        return -1;
    }

    enum TimingPhase
    {
        SOURCE,
        PROCESS,
        FINISH,
    }

    /// Whether per-operator CPU and scheduled wall timing is active on this driver.
    default boolean isOperatorTimingEnabled()
    {
        return false;
    }

    /// Attribute the elapsed interval since the previous transition to the outgoing
    /// active operator and make `operator` active in `phase` (or null; idle intervals
    /// roll into the next activation unless cut off by a park or yield).
    default void switchOperator(@Nullable V2OperatorStats operator, @Nullable TimingPhase phase) {}
}
