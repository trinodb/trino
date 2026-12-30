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
package io.trino.operator;

import com.google.common.annotations.VisibleForTesting;
import com.google.errorprone.annotations.ThreadSafe;
import io.airlift.log.Logger;
import io.trino.spi.UncheckedCloseable;
import jakarta.annotation.Nullable;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

/**
 * Periodically scans active {@link DriverYieldSignal} instances and signals yields
 * whose execution quantum deadline has elapsed.
 */
@ThreadSafe
public final class DriverYieldScanner
        implements UncheckedCloseable
{
    private static final Logger log = Logger.get(DriverYieldScanner.class);
    private static final long SCAN_INTERVAL_MILLIS = 20;

    public static final DriverYieldScanner NOOP = new DriverYieldScanner(null);

    private final Set<DriverYieldSignal> activeSignals = ConcurrentHashMap.newKeySet();
    @Nullable
    private final ScheduledExecutorService executor;

    public DriverYieldScanner()
    {
        this(newSingleThreadScheduledExecutor(daemonThreadsNamed("task-yield-scanner-%s")));
    }

    private DriverYieldScanner(@Nullable ScheduledExecutorService executor)
    {
        this.executor = executor;
        if (executor != null) {
            executor.scheduleWithFixedDelay(this::scanActiveSignals, SCAN_INTERVAL_MILLIS, SCAN_INTERVAL_MILLIS, MILLISECONDS);
        }
    }

    void register(DriverYieldSignal signal)
    {
        if (executor != null) {
            activeSignals.add(signal);
        }
    }

    void unregister(DriverYieldSignal signal)
    {
        if (executor != null) {
            activeSignals.remove(signal);
        }
    }

    @VisibleForTesting
    int activeSignalCount()
    {
        return activeSignals.size();
    }

    private void scanActiveSignals()
    {
        try {
            long now = System.nanoTime();
            for (DriverYieldSignal signal : activeSignals) {
                signal.checkYield(now);
            }
        }
        catch (Throwable t) {
            // Catch Throwable so ScheduledExecutorService does not suppress subsequent scans
            log.warn(t, "Error scanning active driver yield signals");
        }
    }

    @Override
    public void close()
    {
        if (executor != null) {
            executor.shutdownNow();
        }
    }
}
