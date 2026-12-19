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

import java.util.concurrent.atomic.AtomicBoolean;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;

/**
 * Methods setWithDelay and reset should be used in pairs;
 * usually follow the following idiom:
 * <pre> {@code
 * DriverYieldSignal signal = ...;
 * signal.setWithDelay(maxRunNanos, startNanos);
 * try {
 *     // block
 * } finally {
 *     signal.reset();
 * }
 * }</pre>
 * <p>
 * Active signals register with a shared {@link DriverYieldScanner} that checks
 * deadlines every 20 ms, so a running quantum can overrun its limit by up to ~20 ms.
 */
@ThreadSafe
public class DriverYieldSignal
{
    private final DriverYieldScanner yieldScanner;

    @GuardedBy("this")
    private boolean terminationStarted;

    private volatile boolean running;
    private volatile long startNanos;
    private volatile long maxRunNanos;

    private final AtomicBoolean yield = new AtomicBoolean();

    public DriverYieldSignal()
    {
        this(DriverYieldScanner.NOOP);
    }

    public DriverYieldSignal(DriverYieldScanner yieldScanner)
    {
        this.yieldScanner = requireNonNull(yieldScanner, "yieldScanner is null");
    }

    public synchronized void setWithDelay(long maxRunNanos, long startNanos)
    {
        checkArgument(maxRunNanos >= 0, "maxRunNanos is negative: %s", maxRunNanos);
        checkState(!running, "there is an ongoing yield");
        checkState(!isSet(), "yield while driver was not running");
        if (terminationStarted) {
            return;
        }

        this.startNanos = startNanos;
        this.maxRunNanos = maxRunNanos;
        this.running = true;
        yieldScanner.register(this);
    }

    @VisibleForTesting
    void checkYield(long nowNanos)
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
        yieldScanner.unregister(this);
        yield.set(false);
    }

    public boolean isSet()
    {
        return yield.get();
    }

    /**
     * Signals an immediate yield to the driver to improve responsiveness to termination commands that may arrive while drivers are
     * still running. After calling this method, the driver should not attempt to start another interval of running and attempting
     * to call {@link DriverYieldSignal#setWithDelay(long, long)} will fail.
     */
    public synchronized void yieldImmediatelyForTermination()
    {
        terminationStarted = true;
        running = false;
        yieldScanner.unregister(this);
        yield.set(true);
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
}
