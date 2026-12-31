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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ticker;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.trino.spiller.NodeSpillConfig;
import jakarta.annotation.Nullable;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.math.LongMath.saturatedAdd;
import static io.trino.execution.v2.spill.ReclaimUrgency.EMERGENCY;
import static io.trino.execution.v2.spill.ReclaimUrgency.EVICT;
import static io.trino.execution.v2.spill.ReclaimUrgency.ROUTINE;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

/// Decides when spilled data leaves the worker's spill disks for storage
/// elsewhere. The node's [io.trino.spi.disk.DiskSpaceManager] shares each disk
/// among all that use it, makes caches give space back to spill, and refuses
/// what does not fit. By then it is too late to move spill, which takes time
/// and reads the disk. So this acts before the disks are full, on what the
/// spill of the node uses of them together.
///
/// Above the routine watermark, consumers prepare to give up the excess. Above
/// the high eviction watermark they free space, and keep at it until usage is
/// down to the low one. Above the emergency watermark, data that normally stays
/// local goes too, and new spill should be written elsewhere. Consumers are
/// asked in [DiskTier] order.
///
/// The watermarks are fractions of the budget: the node's spill limit, or what
/// the consumers use plus what the disks still take if that is less. So when
/// other data takes space on the disks, consumers make room before the disks
/// refuse new files. Each pass checks how much is free.
///
/// Reclaim runs in passes on the executor, one at a time. Growth starts a pass,
/// and a timer starts others, because data may become reclaimable only later, a
/// reclaim may fail, and nothing tells when other data takes or frees space.
@ThreadSafe
final class NodeDiskManager
{
    private static final Logger log = Logger.get(NodeDiskManager.class);

    private static final double EVICT_LOW_WATERMARK = 0.60;
    private static final double ROUTINE_WATERMARK = 0.65;
    private static final double EVICT_HIGH_WATERMARK = 0.80;
    private static final double EMERGENCY_WATERMARK = 0.90;
    private static final long RECONCILE_INTERVAL_MILLIS = 200;
    private static final long MIN_GROWTH_CHECK_INTERVAL_NANOS = MILLISECONDS.toNanos(25);

    private final ScheduledExecutorService executor;
    private final Ticker ticker;
    private final long maxBudgetBytes;
    private final LongSupplier headroomBytes;

    private final List<DiskConsumer> consumers = new CopyOnWriteArrayList<>();
    private final AtomicLong lastGrowthCheckNanos;
    // Set from when a pass is scheduled until it ends, so passes never overlap.
    private final AtomicBoolean passPending = new AtomicBoolean();
    // Only the pass that holds passPending uses this.
    private boolean evicting;
    // Zero without local disk, and while other data leaves no space and no consumer holds any.
    // Read it once to compare with several watermarks.
    private volatile long budgetBytes;
    private volatile boolean stopped;

    @GuardedBy("this")
    @Nullable
    private ScheduledFuture<?> scheduledFuture;

    @Inject
    public NodeDiskManager(@ForTieredSpill ScheduledExecutorService executor, SpillDisks disks, NodeSpillConfig nodeSpillConfig)
    {
        this(executor,
                Ticker.systemTicker(),
                disks.isEmpty() ? 0 : nodeSpillConfig.getMaxSpillPerNode().toBytes(),
                disks::headroomBytes);
    }

    /// A maximum budget of zero means the worker has no local disk for spill.
    ///
    /// @param headroomBytes how much more spill the disks take now, as in [SpillDisks#headroomBytes]
    @VisibleForTesting
    NodeDiskManager(ScheduledExecutorService executor, Ticker ticker, long maxBudgetBytes, LongSupplier headroomBytes)
    {
        this.executor = requireNonNull(executor, "executor is null");
        this.ticker = requireNonNull(ticker, "ticker is null");
        checkArgument(maxBudgetBytes >= 0, "maxBudgetBytes is negative: %s", maxBudgetBytes);
        this.maxBudgetBytes = maxBudgetBytes;
        this.headroomBytes = requireNonNull(headroomBytes, "headroomBytes is null");
        this.budgetBytes = budgetFor(0);
        this.lastGrowthCheckNanos = new AtomicLong(ticker.read() - MIN_GROWTH_CHECK_INTERVAL_NANOS);
    }

    @PostConstruct
    public synchronized void start()
    {
        if (stopped || scheduledFuture != null || maxBudgetBytes == 0) {
            return;
        }
        scheduledFuture = executor.scheduleWithFixedDelay(this::reconcile, RECONCILE_INTERVAL_MILLIS, RECONCILE_INTERVAL_MILLIS, MILLISECONDS);
    }

    @PreDestroy
    public synchronized void stop()
    {
        stopped = true;
        if (scheduledFuture != null) {
            // Let a pass that is deleting files finish.
            scheduledFuture.cancel(false);
            scheduledFuture = null;
        }
    }

    public void register(DiskConsumer consumer)
    {
        consumers.add(requireNonNull(consumer, "consumer is null"));
    }

    /// Whether new spill may go to local disk.
    public boolean admitLocalSpill()
    {
        long budget = budgetBytes;
        return budget > 0 && usedBytes() <= share(budget, EMERGENCY_WATERMARK);
    }

    /// Consumers call this after putting data on disk. It is cheap enough to
    /// call for every write.
    public void usageIncreased()
    {
        try {
            if (stopped || maxBudgetBytes == 0 || passPending.get()) {
                return;
            }
            long now = ticker.read();
            long lastCheck = lastGrowthCheckNanos.get();
            if (now - lastCheck < MIN_GROWTH_CHECK_INTERVAL_NANOS || !lastGrowthCheckNanos.compareAndSet(lastCheck, now)) {
                return;
            }
            if (usedBytes() > share(budgetBytes, ROUTINE_WATERMARK) && passPending.compareAndSet(false, true)) {
                executor.execute(this::runPass);
            }
        }
        catch (Throwable e) {
            log.error(e, "Error handling local disk growth in node disk manager");
        }
    }

    /// Run a pass now, unless one is already running or about to.
    @VisibleForTesting
    void reconcile()
    {
        if (passPending.compareAndSet(false, true)) {
            runPass();
        }
    }

    private void runPass()
    {
        try {
            if (!stopped) {
                reclaimExcess();
            }
        }
        catch (Throwable e) {
            log.error(e, "Error running node disk manager pass");
        }
        finally {
            passPending.set(false);
        }
    }

    private void reclaimExcess()
    {
        long usedBytes = usedBytes();
        long budget = budgetFor(usedBytes);
        budgetBytes = budget;

        if (usedBytes > share(budget, EVICT_HIGH_WATERMARK)) {
            evicting = true;
        }
        else if (usedBytes <= share(budget, EVICT_LOW_WATERMARK)) {
            evicting = false;
        }

        ReclaimUrgency urgency;
        if (usedBytes > share(budget, EMERGENCY_WATERMARK)) {
            urgency = EMERGENCY;
        }
        else if (evicting) {
            urgency = EVICT;
        }
        else if (usedBytes > share(budget, ROUTINE_WATERMARK)) {
            urgency = ROUTINE;
        }
        else {
            return;
        }
        long targetBytes = share(budget, evicting ? EVICT_LOW_WATERMARK : ROUTINE_WATERMARK);

        // Read usage after the credit: bytes that leave the disk in between then
        // count twice and are left for the next pass, instead of being reclaimed twice.
        long reclaimingBytes = 0;
        for (DiskConsumer consumer : consumers) {
            reclaimingBytes += consumer.reclaimingBytes(urgency);
        }
        long bytesToFree = usedBytes() - targetBytes - reclaimingBytes;

        for (DiskTier tier : DiskTier.values()) {
            for (DiskConsumer consumer : consumers) {
                if (bytesToFree <= 0) {
                    return;
                }
                if (consumer.tier() == tier) {
                    bytesToFree -= reclaim(consumer, bytesToFree, urgency);
                }
            }
        }
    }

    /// Usage is read before the disks are looked at, so the two may not match.
    /// Bytes freed in between make the budget too large for one pass, and bytes
    /// written in between make it too small for one pass.
    private long budgetFor(long usedBytes)
    {
        return min(maxBudgetBytes, saturatedAdd(usedBytes, headroomBytes.getAsLong()));
    }

    private static long share(long budgetBytes, double watermark)
    {
        return (long) (budgetBytes * watermark);
    }

    private static long reclaim(DiskConsumer consumer, long bytesToFree, ReclaimUrgency urgency)
    {
        try {
            return consumer.reclaim(bytesToFree, urgency);
        }
        catch (RuntimeException e) {
            // The next consumers make up for it, so one that fails cannot let the disk fill up.
            log.error(e, "Error reclaiming local disk from %s", consumer.tier());
            return 0;
        }
    }

    private long usedBytes()
    {
        long usedBytes = 0;
        for (DiskConsumer consumer : consumers) {
            usedBytes += consumer.usedBytes();
        }
        return usedBytes;
    }
}
