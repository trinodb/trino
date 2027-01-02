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
package io.trino.memory;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ticker;
import com.google.inject.Inject;
import com.sun.management.HotSpotDiagnosticMXBean;
import io.airlift.log.Logger;
import io.trino.execution.TaskManagementExecutor;
import jakarta.annotation.PostConstruct;
import org.weakref.jmx.Managed;

import java.lang.management.ManagementFactory;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;

import static io.airlift.units.DataSize.succinctBytes;
import static java.lang.Math.clamp;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Keeps the soft heap limit of ZGC above the memory that queries reserve. When live memory exceeds
 * the soft limit, ZGC runs one collection after another without being able to get below it.
 */
public final class DynamicSoftMaxHeapController
{
    private static final Logger log = Logger.get(DynamicSoftMaxHeapController.class);

    private static final String SOFT_MAX_HEAP_SIZE = "SoftMaxHeapSize";
    private static final long UPDATE_INTERVAL_MILLIS = 100;
    private static final long COOLDOWN_NANOS = SECONDS.toNanos(30);
    // Leaves space for garbage and for memory that is not tracked by the memory pool
    private static final double HEADROOM_RATIO = 1.5;

    private final MemoryPool memoryPool;
    private final ScheduledExecutorService executor;
    private final boolean enabled;
    private final boolean usingZgc;
    private final LongSupplier softMaxHeapGetter;
    private final LongConsumer softMaxHeapSetter;
    private final long maxHeapBytes;
    private final Ticker ticker;

    private long cooldownStartNanos;
    private long highestTargetInCooldown;

    @Inject
    public DynamicSoftMaxHeapController(LocalMemoryManager localMemoryManager, TaskManagementExecutor taskManagementExecutor, NodeMemoryConfig config)
    {
        HotSpotDiagnosticMXBean diagnostics = ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class);
        this(localMemoryManager.getMemoryPool(),
                taskManagementExecutor.getExecutor(),
                config.isDynamicSoftMaxHeapEnabled(),
                ManagementFactory.getGarbageCollectorMXBeans().stream().anyMatch(collector -> collector.getName().startsWith("ZGC ")),
                () -> Long.parseLong(diagnostics.getVMOption(SOFT_MAX_HEAP_SIZE).getValue()),
                bytes -> diagnostics.setVMOption(SOFT_MAX_HEAP_SIZE, Long.toString(bytes)),
                Runtime.getRuntime().maxMemory(),
                Ticker.systemTicker());
    }

    @VisibleForTesting
    DynamicSoftMaxHeapController(
            MemoryPool memoryPool,
            ScheduledExecutorService executor,
            boolean enabled,
            boolean usingZgc,
            LongSupplier softMaxHeapGetter,
            LongConsumer softMaxHeapSetter,
            long maxHeapBytes,
            Ticker ticker)
    {
        this.memoryPool = requireNonNull(memoryPool, "memoryPool is null");
        this.executor = requireNonNull(executor, "executor is null");
        this.enabled = enabled;
        this.usingZgc = usingZgc;
        this.softMaxHeapGetter = requireNonNull(softMaxHeapGetter, "softMaxHeapGetter is null");
        this.softMaxHeapSetter = requireNonNull(softMaxHeapSetter, "softMaxHeapSetter is null");
        this.maxHeapBytes = maxHeapBytes;
        this.ticker = requireNonNull(ticker, "ticker is null");
    }

    @PostConstruct
    public void start()
    {
        if (!enabled) {
            return;
        }
        if (!usingZgc) {
            log.warn("Not adjusting SoftMaxHeapSize, because the JVM does not use ZGC");
            return;
        }
        long initialSoftMaxHeapBytes = softMaxHeapGetter.getAsLong();
        if (initialSoftMaxHeapBytes >= maxHeapBytes) {
            log.warn("Not adjusting SoftMaxHeapSize, because it is not set below the maximum heap size of %s", succinctBytes(maxHeapBytes));
            return;
        }

        log.info("Adjusting SoftMaxHeapSize between %s and %s", succinctBytes(initialSoftMaxHeapBytes), succinctBytes(maxHeapBytes));
        executor.scheduleWithFixedDelay(() -> {
            try {
                updateSoftMaxHeap(initialSoftMaxHeapBytes);
            }
            catch (Throwable e) {
                log.error(e, "Error updating SoftMaxHeapSize");
            }
        }, UPDATE_INTERVAL_MILLIS, UPDATE_INTERVAL_MILLIS, MILLISECONDS);
    }

    @VisibleForTesting
    void updateSoftMaxHeap(long initialSoftMaxHeapBytes)
    {
        // Heap usage is not considered because it includes garbage, which would keep raising the limit that is meant to get it collected
        long reservedBytes = memoryPool.getReservedBytes() + memoryPool.getReservedRevocableBytes();
        long target = clamp((long) (reservedBytes * HEADROOM_RATIO), initialSoftMaxHeapBytes, maxHeapBytes);
        long current = softMaxHeapGetter.getAsLong();
        long now = ticker.read();

        if (target >= current) {
            if (target > current) {
                softMaxHeapSetter.accept(target);
            }
            cooldownStartNanos = now;
            highestTargetInCooldown = 0;
            return;
        }

        highestTargetInCooldown = Math.max(highestTargetInCooldown, target);
        if (now - cooldownStartNanos >= COOLDOWN_NANOS) {
            softMaxHeapSetter.accept(highestTargetInCooldown);
            cooldownStartNanos = now;
            highestTargetInCooldown = 0;
        }
    }

    @Managed
    public long getSoftMaxHeapBytes()
    {
        return softMaxHeapGetter.getAsLong();
    }
}
