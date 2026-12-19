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

import io.airlift.units.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static io.trino.testing.assertions.Assert.assertEventually;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestDriverYieldSignal
{
    @Test
    public void testSetCheckAndReset()
    {
        DriverYieldSignal signal = new DriverYieldSignal();
        long start = System.nanoTime();
        long delay = SECONDS.toNanos(60);

        // Before running, checkYield is a no-op
        signal.checkYield(start + delay);
        assertThat(signal.isSet()).isFalse();

        signal.setWithDelay(delay, start);
        try {
            assertThat(signal.isSet()).isFalse();

            // Before deadline
            signal.checkYield(start + delay - 1);
            assertThat(signal.isSet()).isFalse();

            // At deadline
            signal.checkYield(start + delay);
            assertThat(signal.isSet()).isTrue();
        }
        finally {
            signal.reset();
        }
        assertThat(signal.isSet()).isFalse();

        // After reset, checkYield must not set yield
        signal.checkYield(start + delay * 10);
        assertThat(signal.isSet()).isFalse();
    }

    @Test
    public void testUnlimitedDurationNeverTriggersYield()
    {
        DriverYieldSignal signal = new DriverYieldSignal();
        long start = System.nanoTime();
        signal.setWithDelay(Long.MAX_VALUE, start);
        try {
            signal.checkYield(start + SECONDS.toNanos(3600));
            assertThat(signal.isSet()).isFalse();
        }
        finally {
            signal.reset();
        }
    }

    @Test
    public void testTerminationYield()
    {
        DriverYieldSignal signal = new DriverYieldSignal();
        signal.setWithDelay(SECONDS.toNanos(10), System.nanoTime());
        assertThat(signal.isSet()).isFalse();

        signal.yieldImmediatelyForTermination();
        assertThat(signal.isSet()).isTrue();

        // reset after termination leaves yield set
        signal.reset();
        assertThat(signal.isSet()).isTrue();

        assertThatThrownBy(() -> signal.setWithDelay(SECONDS.toNanos(1), System.nanoTime()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("yield while driver was not running");
    }

    @Test
    @Timeout(10)
    public void testBackgroundScannerTriggersYield()
    {
        try (DriverYieldScanner scanner = new DriverYieldScanner()) {
            DriverYieldSignal signal = new DriverYieldSignal(scanner);
            signal.setWithDelay(MILLISECONDS.toNanos(50), System.nanoTime());
            try {
                assertEventually(new Duration(5, SECONDS), () -> assertThat(signal.isSet()).isTrue());
            }
            finally {
                signal.reset();
            }
        }
    }

    @Test
    public void testResetAndTerminationUnregisterFromScanner()
    {
        try (DriverYieldScanner scanner = new DriverYieldScanner()) {
            DriverYieldSignal signal = new DriverYieldSignal(scanner);
            signal.setWithDelay(SECONDS.toNanos(10), System.nanoTime());
            assertThat(scanner.activeSignalCount()).isEqualTo(1);
            signal.reset();
            assertThat(scanner.activeSignalCount()).isZero();

            signal.setWithDelay(SECONDS.toNanos(10), System.nanoTime());
            assertThat(scanner.activeSignalCount()).isEqualTo(1);
            signal.yieldImmediatelyForTermination();
            assertThat(scanner.activeSignalCount()).isZero();
        }
    }
}
