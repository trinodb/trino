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
package io.trino.plugin.base.disk;

import com.google.common.base.Ticker;
import io.trino.spi.TrinoException;
import io.trino.spi.disk.DiskSpaceCacheAccount;
import io.trino.spi.disk.DiskSpaceReservationAccount;
import io.trino.spi.disk.ReclaimableDiskSpace;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;

import static io.trino.plugin.base.disk.DiskSpaceReservations.reserveAndWait;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestDiskSpaceReservations
{
    private static final Path DIRECTORY = Path.of("/data");

    private final TestingDiskDevice device = new TestingDiskDevice(1000);
    private final LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, Ticker.systemTicker());

    @Test
    public void testGrantAndRefusal()
    {
        try (DiskSpaceReservationAccount account = manager.createReservationAccount("reservation", DIRECTORY, 1.0)) {
            assertThat(reserveAndWait(account, 1000)).isTrue();
            assertThat(reserveAndWait(account, 1)).isFalse();
            assertThat(account.getReservedBytes()).isEqualTo(1000);
        }
    }

    @Test
    public void testGrantAfterInterruptIsReleased()
    {
        TestingCache cache = new TestingCache();
        cache.usedBytes = 1000;
        device.track(() -> cache.usedBytes);
        try (DiskSpaceReservationAccount account = manager.createReservationAccount("reservation", DIRECTORY, 1.0);
                DiskSpaceCacheAccount _ = manager.createCacheAccount("cache", DIRECTORY, Long.MAX_VALUE, 1.0, cache)) {
            device.track(account);

            Thread.currentThread().interrupt();
            assertThatThrownBy(() -> reserveAndWait(account, 100))
                    .isInstanceOf(TrinoException.class)
                    .hasMessage("Interrupted while waiting for disk space");
            assertThat(Thread.interrupted()).isTrue();

            cache.usedBytes = 0;
            cache.reclaimed.complete(null);
            assertThat(account.getReservedBytes()).isEqualTo(0);
        }
    }

    private static final class TestingCache
            implements ReclaimableDiskSpace
    {
        private final CompletableFuture<Void> reclaimed = new CompletableFuture<>();
        private volatile long usedBytes;

        @Override
        public long getUsedBytes()
        {
            return usedBytes;
        }

        @Override
        public CompletableFuture<Void> reclaim(long bytes)
        {
            return reclaimed;
        }
    }
}
