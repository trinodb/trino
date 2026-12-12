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
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.log.Logger;
import jakarta.annotation.Nullable;

import java.lang.ref.WeakReference;
import java.util.Iterator;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

/**
 * Methods setWithDelay and reset should be used in pairs;
 * usually follow the following idiom:
 * <pre> {@code
 * DriverYieldSignal signal = ...;
 * signal.setWithDelay(duration);
 * try {
 *     // block
 * } finally {
 *     signal.reset();
 * }
 * }</pre>
 */
@ThreadSafe
public class DriverYieldSignal
{
    private static final Logger log = Logger.get(DriverYieldSignal.class);
    private static final long SCAN_INTERVAL_MILLIS = 20;
    private static final Set<WeakReference<DriverYieldSignal>> ACTIVE_SIGNALS = ConcurrentHashMap.newKeySet();

    @GuardedBy("this")
    private boolean terminationStarted;

    @Nullable
    @GuardedBy("this")
    private WeakReference<DriverYieldSignal> registration;

    private volatile boolean running;
    private volatile long startNanos;
    private volatile long maxRunNanos;

    private final AtomicBoolean yield = new AtomicBoolean();

    public synchronized void setWithDelay(long maxRunNanos)
    {
        setWithDelay(maxRunNanos, System.nanoTime());
    }

    public synchronized void setWithDelay(long maxRunNanos, long startNanos)
    {
        checkArgument(maxRunNanos >= 0, "maxRunNanos is negative: %s", maxRunNanos);
        checkState(!running, "there is an ongoing yield");
        checkState(!isSet(), "yield while driver was not running");
        if (terminationStarted) {
            return;
        }

        if (registration == null) {
            ScannerHolder.ensureStarted();
            registration = new WeakReference<>(this);
            ACTIVE_SIGNALS.add(registration);
        }

        this.startNanos = startNanos;
        this.maxRunNanos = maxRunNanos;
        this.running = true;
    }

    public void checkYield(long nowNanos)
    {
        if (!running || yield.get()) {
            return;
        }
        if (nowNanos - startNanos < maxRunNanos) {
            return;
        }
        synchronized (this) {
            if (running && nowNanos - startNanos >= maxRunNanos) {
                yield.set(true);
            }
        }
    }

    public synchronized void reset()
    {
        if (terminationStarted) {
            return;
        }
        checkState(running, "there is no ongoing yield");
        running = false;
        yield.set(false);
    }

    public synchronized void unregister()
    {
        if (registration != null) {
            ACTIVE_SIGNALS.remove(registration);
            registration = null;
        }
    }

    public boolean isSet()
    {
        return yield.get();
    }

    /**
     * Signals an immediate yield to the driver to improve responsiveness to termination commands that may arrive while drivers are
     * still running. After calling this method, the driver should not attempt to start another interval of running and attempting
     * to call {@link DriverYieldSignal#setWithDelay(long)} will fail.
     */
    public synchronized void yieldImmediatelyForTermination()
    {
        terminationStarted = true;
        running = false;
        yield.set(true);
        unregister();
    }

    @Override
    public synchronized String toString()
    {
        return toStringHelper(this)
                .add("running", running)
                .add("yield", yield.get())
                .toString();
    }

    @VisibleForTesting
    public synchronized void forceYieldForTesting()
    {
        yield.set(true);
    }

    @VisibleForTesting
    public synchronized void resetYieldForTesting()
    {
        yield.set(false);
    }

    private static void scanActiveSignals()
    {
        try {
            long now = System.nanoTime();
            for (Iterator<WeakReference<DriverYieldSignal>> iterator = ACTIVE_SIGNALS.iterator(); iterator.hasNext(); ) {
                DriverYieldSignal signal = iterator.next().get();
                if (signal == null) {
                    iterator.remove();
                }
                else {
                    signal.checkYield(now);
                }
            }
        }
        catch (Throwable t) {
            log.warn(t, "Error scanning active driver yield signals");
        }
    }

    private static final class ScannerHolder
    {
        private static final ScheduledExecutorService SCANNER = startScanner();

        private static ScheduledExecutorService startScanner()
        {
            ScheduledExecutorService scanner = newSingleThreadScheduledExecutor(daemonThreadsNamed("driver-yield-scanner-%s"));
            scanner.scheduleWithFixedDelay(DriverYieldSignal::scanActiveSignals, SCAN_INTERVAL_MILLIS, SCAN_INTERVAL_MILLIS, MILLISECONDS);
            return scanner;
        }

        private static void ensureStarted()
        {
            if (SCANNER == null) {
                throw new AssertionError();
            }
        }
    }
}
