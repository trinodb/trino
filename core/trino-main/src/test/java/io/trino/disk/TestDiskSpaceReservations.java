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
package io.trino.disk;

import com.google.common.base.Ticker;
import io.airlift.testing.TestingTicker;
import io.airlift.units.Duration;
import io.trino.spi.disk.DiskSpaceCacheAccount;
import io.trino.spi.disk.DiskSpaceReservationAccount;
import io.trino.spi.disk.ReclaimableDiskCache;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;

import static io.trino.plugin.base.disk.DiskSpaceReservations.Outcome.GRANTED;
import static io.trino.plugin.base.disk.DiskSpaceReservations.Outcome.REFUSED;
import static io.trino.plugin.base.disk.DiskSpaceReservations.Outcome.TIMED_OUT;
import static io.trino.plugin.base.disk.DiskSpaceReservations.awaitReservation;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestDiskSpaceReservations
{
    private static final Path DIRECTORY = Path.of("/data");
    private static final Duration TIMEOUT = new Duration(1, MINUTES);

    private final TestingDiskDevice device = new TestingDiskDevice(1000);
    private final LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, Ticker.systemTicker());

    @Test
    void testGrantAndRefusal()
            throws IOException
    {
        try (DiskSpaceReservationAccount account = manager.createReservationAccount("reservation", DIRECTORY, 1.0)) {
            assertThat(awaitReservation(account, 1000, account.reserve(1000), TIMEOUT)).isEqualTo(GRANTED);
            assertThat(awaitReservation(account, 1, account.reserve(1), TIMEOUT)).isEqualTo(REFUSED);
            assertThat(account.getAvailableBytes()).isEqualTo(0);
        }
    }

    @Test
    void testInterruptedReservationHoldsNothing()
    {
        TestingCache cache = new TestingCache();
        device.track(() -> cache.usedBytes);
        try (DiskSpaceReservationAccount account = manager.createReservationAccount("reservation", DIRECTORY, 1.0);
                DiskSpaceCacheAccount _ = manager.createCacheAccount("cache", DIRECTORY, Long.MAX_VALUE, cache)) {
            Thread.currentThread().interrupt();
            try {
                assertTrinoExceptionThrownBy(() -> awaitReservation(account, 100, account.reserve(100), TIMEOUT))
                        .hasErrorCode(GENERIC_INTERNAL_ERROR)
                        .hasMessage("Interrupted while waiting for disk space");
                assertThat(Thread.currentThread().isInterrupted()).isTrue();
            }
            finally {
                Thread.interrupted();
            }

            assertThat(account.getAvailableBytes()).isEqualTo(1000);
        }
    }

    @Test
    void testTimedOutReservationHoldsNothing()
            throws IOException
    {
        TestingCache cache = new TestingCache();
        device.track(() -> cache.usedBytes);
        try (DiskSpaceReservationAccount account = manager.createReservationAccount("reservation", DIRECTORY, 1.0);
                DiskSpaceCacheAccount _ = manager.createCacheAccount("cache", DIRECTORY, Long.MAX_VALUE, cache)) {
            assertThat(awaitReservation(account, 100, account.reserve(100), new Duration(1, MILLISECONDS))).isEqualTo(TIMED_OUT);
            assertThat(account.getAvailableBytes()).isEqualTo(1000);
        }
    }

    @Test
    void testUnreadableDeviceFailsReservation()
    {
        TestingTicker ticker = new TestingTicker();
        LocalDiskSpaceManager managerWithTicker = new LocalDiskSpaceManager(_ -> device, ticker);
        try (DiskSpaceReservationAccount account = managerWithTicker.createReservationAccount("reservation", DIRECTORY, 1.0)) {
            device.setUnreadable(true);
            ticker.increment(LocalDiskSpaceManager.REFRESH_INTERVAL.toMillis(), MILLISECONDS);
            assertThatThrownBy(() -> awaitReservation(account, 100, account.reserve(100), TIMEOUT))
                    .isInstanceOf(IOException.class)
                    .hasMessage("Cannot read space of device " + device)
                    .hasRootCauseMessage("Unreadable device");
        }
    }

    /**
     * Cache that fills the device and never gives space back.
     */
    private static final class TestingCache
            implements ReclaimableDiskCache
    {
        private final long usedBytes = 1000;

        @Override
        public long getUsedBytes()
        {
            return usedBytes;
        }

        @Override
        public CompletableFuture<Void> reclaim(long bytes)
        {
            return new CompletableFuture<>();
        }
    }
}
