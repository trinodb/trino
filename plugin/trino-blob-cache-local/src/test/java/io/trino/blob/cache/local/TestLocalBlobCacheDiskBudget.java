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
package io.trino.blob.cache.local;

import com.google.common.collect.ImmutableList;
import io.airlift.testing.TestingTicker;
import io.airlift.units.DataSize;
import io.trino.disk.LocalDiskSpaceManager;
import io.trino.disk.TestingDiskDevice;
import io.trino.spi.cache.Blob;
import io.trino.spi.cache.BlobSource;
import io.trino.spi.cache.CacheKey;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.disk.DiskSpaceReservationAccount;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicLong;

import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.disk.LocalDiskSpaceManager.REFRESH_INTERVAL;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The cache on a disk that it shares with spill.
 */
@Timeout(60)
final class TestLocalBlobCacheDiskBudget
{
    private static final int PAGE_SIZE = 200_000;
    private static final long PAGE_CHARGE = CacheDirectory.charge(PageFile.fileSize(new PositionProtection(), PAGE_SIZE));
    private static final long DISK_BYTES = 200 * PAGE_CHARGE;
    private static final long CACHE_MAX_BYTES = 170 * PAGE_CHARGE;
    private static final long CACHE_MIN_BYTES = (long) (CACHE_MAX_BYTES * CacheDirectory.MIN_SHARE);
    private static final double SPILL_THRESHOLD = 0.9;
    private static final long BUDGET_BYTES = (long) (DISK_BYTES * SPILL_THRESHOLD);

    @TempDir
    private Path directory;

    private final TestingTicker ticker = new TestingTicker();
    private final AtomicLong spillBytes = new AtomicLong();
    private LocalBlobCache cache;
    private int nextBlob;

    @Test
    void testCacheYieldsDiskToSpillAndGrowsBack()
            throws Exception
    {
        LocalDiskSpaceManager diskSpaceManager = openCache();
        try (DiskSpaceReservationAccount spill = diskSpaceManager.createReservationAccount("spill", directory, SPILL_THRESHOLD)) {
            fillCache();
            assertThat(cache.getCachedBytes()).isGreaterThan(CACHE_MAX_BYTES * 8 / 10);

            // Spill gets all the space except the minimum of the cache, although the cache has filled the disk
            assertAvailableBytes(spill, BUDGET_BYTES - CACHE_MIN_BYTES);
            long largeSpill = BUDGET_BYTES * 8 / 10;
            spill(spill, largeSpill);
            assertThat(cache.getCachedBytes()).isBetween(CACHE_MIN_BYTES - PAGE_CHARGE, BUDGET_BYTES - largeSpill);

            // Reads go on, and never take the space back
            fillCache();
            assertThat(cache.getCachedBytes()).isLessThanOrEqualTo(BUDGET_BYTES - largeSpill);

            long remaining = BUDGET_BYTES - CACHE_MIN_BYTES - largeSpill;
            assertAvailableBytes(spill, remaining);
            spill(spill, remaining);
            assertThat(cache.getCachedBytes()).isBetween(CACHE_MIN_BYTES - PAGE_CHARGE, CACHE_MIN_BYTES);
            assertThat(spill.reserve(PAGE_CHARGE).get(30, SECONDS)).isFalse();

            // The cache grows back over the regrowth period, and not at once
            spillBytes.set(0);
            spill.releaseWritten(largeSpill + remaining);
            ticker.increment(CacheDirectory.REGROWTH_PERIOD_NANOS / 4, NANOSECONDS);
            assertEventually(() -> assertThat(cache.getAllowedCachedBytes()).isBetween(CACHE_MAX_BYTES / 4, CACHE_MAX_BYTES / 2));
            fillCache();
            assertThat(cache.getCachedBytes()).isBetween(CACHE_MAX_BYTES / 5, CACHE_MAX_BYTES / 2);

            ticker.increment(CacheDirectory.REGROWTH_PERIOD_NANOS, NANOSECONDS);
            assertThat(cache.getAllowedCachedBytes()).isEqualTo(CACHE_MAX_BYTES);
            fillCache();
            assertThat(cache.getCachedBytes()).isGreaterThan(CACHE_MAX_BYTES * 8 / 10);
        }
        finally {
            cache.shutdown();
        }
    }

    @Test
    void testRestartedCacheYieldsDiskToSpill()
            throws Exception
    {
        openCache();
        fillCache();
        cache.shutdown();
        assertThat(cache.getCachedBytes()).isGreaterThan(CACHE_MAX_BYTES * 8 / 10);

        LocalDiskSpaceManager diskSpaceManager = openCache();
        try (DiskSpaceReservationAccount spill = diskSpaceManager.createReservationAccount("spill", directory, SPILL_THRESHOLD)) {
            long bytes = BUDGET_BYTES / 2;
            spill(spill, bytes);
            assertEventually(() -> assertThat(cache.isInitialized()).isTrue());
            // The pages from before the restart stay as far as there is room
            assertThat(cache.getCachedBytes()).isBetween(BUDGET_BYTES / 4, BUDGET_BYTES - bytes);
        }
        finally {
            cache.shutdown();
        }
    }

    /**
     * Waits for evictions, as the manager counts a page twice when it is deleted while the manager reads the disk.
     */
    private void assertAvailableBytes(DiskSpaceReservationAccount account, long bytes)
    {
        assertEventually(() -> {
            ticker.increment(REFRESH_INTERVAL.toMillis(), MILLISECONDS);
            assertThat(account.getAvailableBytes()).isEqualTo(bytes);
        });
    }

    private LocalDiskSpaceManager openCache()
            throws IOException
    {
        TestingDiskDevice disk = new TestingDiskDevice(DISK_BYTES);
        disk.track(spillBytes::get);
        disk.track(() -> TestLocalBlobCache.storedBytes(directory));
        LocalDiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> disk, ticker);
        cache = new LocalBlobCache(
                noopTracer(),
                new LocalBlobCacheConfig()
                        .setCacheDirectories(ImmutableList.of(directory.toString()))
                        .setMaxCacheSizes(ImmutableList.of(DataSize.ofBytes(CACHE_MAX_BYTES)))
                        .setCachePageSize(DataSize.ofBytes(PAGE_SIZE)),
                diskSpaceManager,
                ticker);
        return diskSpaceManager;
    }

    private void spill(DiskSpaceReservationAccount account, long bytes)
            throws Exception
    {
        assertThat(account.reserve(bytes).get(30, SECONDS)).isTrue();
        spillBytes.addAndGet(bytes);
        account.addWrittenBytes(bytes);
    }

    /**
     * Reads more new data than fits in the cache.
     */
    private void fillCache()
            throws IOException
    {
        CatalogSalt salt = cache.catalogSalt(new CatalogName("test"));
        for (int i = 0; i < 2 * DISK_BYTES / PAGE_CHARGE; i++) {
            try (Blob blob = cache.get(CacheKey.of("blob" + nextBlob++), new ZeroSource(), salt, new LocalBlobCacheStats()).orElseThrow()) {
                blob.read(0, new byte[PAGE_SIZE], 0, PAGE_SIZE);
            }
        }
        // The manager counts the new pages the next time it reads the disk
        ticker.increment(REFRESH_INTERVAL.toMillis(), MILLISECONDS);
    }

    private static class ZeroSource
            implements BlobSource
    {
        @Override
        public long length()
        {
            return PAGE_SIZE;
        }

        @Override
        public void readFully(long position, byte[] buffer, int offset, int length) {}
    }
}
