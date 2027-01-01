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
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.testing.TestingTicker;
import io.airlift.units.Duration;
import io.trino.spi.disk.DiskSpaceCacheAccount;
import io.trino.spi.disk.DiskSpaceReservationAccount;
import io.trino.spi.disk.ReclaimableDiskCache;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.Random;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.lang.Math.max;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.concurrent.CompletableFuture.failedFuture;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestLocalDiskSpaceManager
{
    private static final Path DISK_A = Path.of("/disk-a/dir");
    private static final Path DISK_B = Path.of("/disk-b/dir");

    @Test
    void testReservationAccountAloneUsesBudgetMinusForeignBytes()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 100);
        LocalDiskSpaceManager manager = manager(device);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 0.8);

        assertThat(spill.getAvailableBytes()).isEqualTo(700);
        assertThat(spill.reserve(700)).isCompletedWithValue(true);
        assertThat(spill.getAvailableBytes()).isEqualTo(0);
        assertThat(spill.reserve(1)).isCompletedWithValue(false);

        spill.releaseReserved(200);
        assertThat(spill.getAvailableBytes()).isEqualTo(200);
        assertThat(spill.reserve(200)).isCompletedWithValue(true);
    }

    @Test
    void testCacheAllowanceIsCappedAtMaxBytes()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 600);
        LocalDiskSpaceManager manager = manager(device);
        TestingCache cache = new TestingCache(manager, device, "cache", 300, new TestingReclaimer());

        assertThat(cache.getAllowedBytes()).isEqualTo(300);
        cache.setUsedBytes(300);
        assertThat(cache.getAllowedBytes()).isEqualTo(300);
    }

    @Test
    void testLowestUsedFractionBoundsEveryAccount()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 100);
        LocalDiskSpaceManager manager = manager(device);
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, new TestingReclaimer());
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 0.8);
        DiskSpaceReservationAccount sort = manager.createReservationAccount("sort", DISK_A, 0.8);
        DiskSpaceReservationAccount writer = manager.createReservationAccount("writer", DISK_A, 0.9);

        assertThat(cache.getAllowedBytes()).isEqualTo(700);
        cache.setUsedBytes(700);
        assertThat(cache.getAllowedBytes()).isEqualTo(700);
        assertThat(writer.getAvailableBytes()).isEqualTo(700);
        // the other account at the lowest fraction still bounds the device
        spill.close();
        assertThat(writer.getAvailableBytes()).isEqualTo(700);
        sort.close();
        assertThat(writer.getAvailableBytes()).isEqualTo(800);
        writer.close();
        assertThat(cache.getAllowedBytes()).isEqualTo(900);
    }

    @Test
    void testForeignBytesRefreshWhenStale()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        TestingTicker ticker = new TestingTicker();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, ticker);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);

        device.setForeign(400);
        assertThat(spill.getAvailableBytes()).isEqualTo(1000);
        tick(ticker);
        assertThat(spill.getAvailableBytes()).isEqualTo(600);
        assertThat(spill.reserve(601)).isCompletedWithValue(false);
        assertThat(spill.reserve(600)).isCompletedWithValue(true);
    }

    @Test
    void testWrittenBytesAreNotCountedTwice()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 100);
        TestingTicker ticker = new TestingTicker();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, ticker);
        DiskSpaceReservationAccount writer = manager.createReservationAccount("writer", DISK_A, 1.0);
        AtomicLong fileBytes = new AtomicLong();
        device.track(fileBytes::get);

        assertThat(writer.reserve(400)).isCompletedWithValue(true);
        tick(ticker);
        assertThat(writer.getAvailableBytes()).isEqualTo(500);

        fileBytes.set(300);
        writer.addWrittenBytes(300);
        tick(ticker);
        assertThat(writer.getAvailableBytes()).isEqualTo(500);

        // bytes beyond the reservation count as written too
        fileBytes.set(500);
        writer.addWrittenBytes(200);
        tick(ticker);
        assertThat(writer.getAvailableBytes()).isEqualTo(400);
    }

    @Test
    void testReleaseAndReleaseWritten()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(device);
        DiskSpaceReservationAccount writer = manager.createReservationAccount("writer", DISK_A, 1.0);
        AtomicLong fileBytes = new AtomicLong();
        device.track(fileBytes::get);

        assertThat(writer.reserve(400)).isCompletedWithValue(true);
        fileBytes.set(100);
        writer.addWrittenBytes(100);

        assertThatThrownBy(() -> writer.releaseReserved(301))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("Releasing 301 bytes of 300 reserved");
        writer.releaseReserved(300);
        assertThat(writer.getAvailableBytes()).isEqualTo(900);

        assertThatThrownBy(() -> writer.releaseWritten(101))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("Releasing 101 bytes of 100 written");
        fileBytes.set(0);
        writer.releaseWritten(100);
        assertThat(writer.getAvailableBytes()).isEqualTo(1000);
    }

    @Test
    void testRequestsOfMaximumSizeAreRefused()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 100);
        LocalDiskSpaceManager manager = manager(device);
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, new TestingReclaimer());
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        cache.setUsedBytes(500);

        assertThat(spill.reserve(Long.MAX_VALUE)).isCompletedWithValue(false);
        assertThat(spill.reserve(100)).isCompletedWithValue(true);
        assertThat(spill.reserve(500)).isNotDone();
        assertThat(spill.reserve(Long.MAX_VALUE)).isCompletedWithValue(false);
        assertThat(spill.getAvailableBytes()).isEqualTo(300);
    }

    @Test
    void testUnreadableDeviceReportsNoAvailableBytes()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 300);
        TestingTicker ticker = new TestingTicker();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, ticker);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        assertThat(spill.getAvailableBytes()).isEqualTo(700);

        device.setUnreadable(true);
        tick(ticker);
        assertThat(spill.getAvailableBytes()).isEqualTo(0);

        device.setUnreadable(false);
        device.setForeign(500);
        tick(ticker);
        assertThat(spill.getAvailableBytes()).isEqualTo(500);
    }

    @Test
    void testCacheAccountRefreshReadsDevice()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, new TestingTicker());
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, new TestingReclaimer());
        assertThat(cache.getAllowedBytes()).isEqualTo(1000);

        device.setForeign(100);
        assertThat(cache.getAllowedBytes()).isEqualTo(1000);
        assertThat(cache.refresh()).isCompleted();
        assertThat(cache.getAllowedBytes()).isEqualTo(900);
    }

    @Test
    void testCacheAccountRefreshFailsWhenDeviceIsUnreadable()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        TestingTicker ticker = new TestingTicker();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, ticker);
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, new TestingReclaimer());

        device.setUnreadable(true);
        assertFailedOnDeviceRead(cache.refresh());

        // the failed reading answers refreshes until it is stale
        device.setUnreadable(false);
        long readCount = device.readCount();
        assertFailedOnDeviceRead(cache.refresh());
        assertThat(device.readCount()).isEqualTo(readCount);

        tick(ticker);
        assertThat(cache.refresh()).isCompleted();
        assertThat(device.readCount()).isEqualTo(readCount + 1);
    }

    @Test
    void testCacheAccountRefreshFailsOnFailedReadingOfAnotherCaller()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        TestingTicker ticker = new TestingTicker();
        QueuedExecutor executor = new QueuedExecutor();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, ticker, new Duration(1, TimeUnit.MINUTES), executor);
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, new TestingReclaimer());
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);

        CompletableFuture<Void> refresh = cache.refresh();
        assertThat(refresh).isNotDone();

        // the reservation account takes the reading that the refresh waits for
        device.setUnreadable(true);
        tick(ticker);
        assertThat(spill.getAvailableBytes()).isEqualTo(0);
        device.setUnreadable(false);
        long readCount = device.readCount();
        executor.runAll();
        assertFailedOnDeviceRead(refresh);
        assertThat(device.readCount()).isEqualTo(readCount);
    }

    @Test
    void testUnreadableCacheKeepsLastKnownBytes()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        TestingTicker ticker = new TestingTicker();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, ticker);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, new TestingReclaimer());
        cache.setUsedBytes(400);
        tick(ticker);
        assertThat(cache.getAllowedBytes()).isEqualTo(1000);

        cache.setUnreadable();
        device.setForeign(100);
        tick(ticker);
        assertThat(spill.getAvailableBytes()).isEqualTo(900);
        assertThat(cache.getAllowedBytes()).isEqualTo(900);
    }

    @Test
    void testCachesShareLeftoverAndBorrow()
    {
        TestingDiskDevice device = new TestingDiskDevice(10_000, 0);
        LocalDiskSpaceManager manager = manager(device);
        TestingReclaimer reclaimerA = new TestingReclaimer();
        TestingReclaimer reclaimerB = new TestingReclaimer();
        // the cache that stays smaller registers first
        TestingCache cacheB = new TestingCache(manager, device, "b", 10_000, reclaimerB);
        TestingCache cacheA = new TestingCache(manager, device, "a", 10_000, reclaimerA);
        manager.createReservationAccount("spill", DISK_A, 0.8);

        assertThat(cacheA.getAllowedBytes()).isEqualTo(4000);
        cacheA.setUsedBytes(6000);
        // both caches may grow by half of the free 2000 bytes
        assertThat(cacheA.getAllowedBytes()).isEqualTo(7000);
        // the cache under its share keeps its share as allowance
        assertThat(cacheB.getAllowedBytes()).isEqualTo(4000);

        // the cache over its share shrinks when the other one grows into its share
        cacheB.setUsedBytes(3000);
        assertThat(reclaimerA.requests).containsExactly(1000L);
        assertThat(cacheA.getAllowedBytes()).isEqualTo(5000);
        cacheA.setUsedBytes(5000);
        reclaimerA.complete();

        cacheB.setUsedBytes(4000);
        assertThat(reclaimerA.requests).containsExactly(1000L, 1000L);
        assertThat(reclaimerB.requests).isEmpty();
        assertThat(cacheA.getAllowedBytes()).isEqualTo(4000);
        assertThat(cacheB.getAllowedBytes()).isEqualTo(4000);
    }

    @Test
    void testCachesOverTheirShareShrinkToACommonLevel()
    {
        TestingDiskDevice device = new TestingDiskDevice(2000, 0);
        LocalDiskSpaceManager manager = manager(device);
        TestingReclaimer reclaimerA = new TestingReclaimer();
        TestingReclaimer reclaimerB = new TestingReclaimer();
        TestingCache cacheA = new TestingCache(manager, device, "a", 2000, reclaimerA);
        TestingCache cacheB = new TestingCache(manager, device, "b", 2000, reclaimerB);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        cacheA.setUsedBytes(1000);
        cacheB.setUsedBytes(700);

        assertThat(spill.reserve(1300)).isNotDone();
        assertThat(reclaimerA.requests).containsExactly(650L);
        assertThat(reclaimerB.requests).containsExactly(350L);
        assertThat(cacheA.getAllowedBytes()).isEqualTo(350);
        assertThat(cacheB.getAllowedBytes()).isEqualTo(350);
    }

    @Test
    void testCacheAllowanceIsAtLeastItsShareOfWhatReservationsLeave()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(device);
        DiskSpaceReservationAccount account = manager.createReservationAccount("reservation", DISK_A, 1.0);
        TestingCache cacheA = new TestingCache(manager, device, "a", 1000, new TestingReclaimer());
        TestingCache cacheB = new TestingCache(manager, device, "b", 1000, new TestingReclaimer());

        assertThat(account.reserve(400)).isCompletedWithValue(true);
        cacheA.setUsedBytes(500);
        assertThat(cacheB.getAllowedBytes()).isEqualTo(300);
        assertThat(cacheA.getAllowedBytes()).isEqualTo(550);

        // a cache limit below the share caps the allowance
        TestingCache cacheC = new TestingCache(manager, device, "c", 100, new TestingReclaimer());
        assertThat(cacheC.getAllowedBytes()).isEqualTo(100);
        assertThat(cacheB.getAllowedBytes()).isEqualTo(200);
    }

    @Test
    void testCacheAllowanceDoesNotReadDeviceOnCallingThread()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        TestingTicker ticker = new TestingTicker();
        QueuedExecutor executor = new QueuedExecutor();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, ticker, new Duration(1, TimeUnit.MINUTES), executor);
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, new TestingReclaimer());

        device.setForeign(400);
        tick(ticker);
        assertThat(cache.getAllowedBytes()).isEqualTo(1000);
        assertThat(cache.getAllowedBytes()).isEqualTo(1000);
        assertThat(executor.tasks).hasSize(1);

        executor.runAll();
        assertThat(cache.getAllowedBytes()).isEqualTo(600);
    }

    @Test
    void testReservationWaitsForCacheReclaim()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(device);
        TestingReclaimer reclaimer = new TestingReclaimer();
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, reclaimer);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);

        cache.setUsedBytes(900);
        assertThat(spill.getAvailableBytes()).isEqualTo(1000);
        CompletableFuture<Boolean> first = spill.reserve(300);
        CompletableFuture<Boolean> second = spill.reserve(200);
        assertThat(first).isNotDone();
        assertThat(reclaimer.requests).containsExactly(200L);
        assertThat(cache.getAllowedBytes()).isEqualTo(500);

        cache.setUsedBytes(700);
        assertThat(first).isCompletedWithValue(true);
        assertThat(second).isNotDone();

        reclaimer.complete();
        assertThat(reclaimer.requests).containsExactly(200L, 200L);
        cache.setUsedBytes(500);
        assertThat(second).isCompletedWithValue(true);
        assertThat(spill.getAvailableBytes()).isEqualTo(500);
    }

    @Test
    void testReservationLeavesCacheItsMinimum()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(device);
        FreeingReclaimer keptReclaimer = new FreeingReclaimer();
        TestingCache kept = new TestingCache(manager, device, "kept", 1000, keptReclaimer, 600, 500);
        keptReclaimer.setCache(kept);
        FreeingReclaimer otherReclaimer = new FreeingReclaimer();
        TestingCache other = new TestingCache(manager, device, "other", 1000, otherReclaimer, 300, 0);
        otherReclaimer.setCache(other);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);

        assertThat(spill.getAvailableBytes()).isEqualTo(500);
        assertThat(spill.reserve(501)).isCompletedWithValue(false);
        assertThat(keptReclaimer.requests).isEmpty();
        // every cache is asked only for what it can give back
        assertThat(spill.reserve(500)).isCompletedWithValue(true);
        assertThat(keptReclaimer.requests).containsExactly(100L);
        assertThat(otherReclaimer.requests).containsExactly(300L);
        assertThat(kept.getAllowedBytes()).isEqualTo(500);
        // the other cache must not grow into space that the minimum never makes room for
        assertThat(other.getAllowedBytes()).isZero();
        assertThat(spill.getAvailableBytes()).isZero();
        assertThat(spill.reserve(1)).isCompletedWithValue(false);

        // the minimum is not set aside for a cache that holds less
        kept.setUsedBytes(0);
        assertThat(spill.reserve(500)).isCompletedWithValue(true);
    }

    @Test
    void testReserveReadsCacheGrowthSinceLastRead()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, new TestingTicker());
        TestingReclaimer reclaimer = new TestingReclaimer();
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, reclaimer);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        assertThat(spill.getAvailableBytes()).isEqualTo(1000);

        // the cache grows and the last read of the device is not stale yet
        cache.setUsedBytes(900);
        assertThat(spill.reserve(300)).isNotDone();
        assertThat(reclaimer.requests).containsExactly(200L);
    }

    @Test
    void testReclaimCountsBytesCachedSinceLastRead()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, new TestingTicker());
        TestingReclaimer reclaimer = new TestingReclaimer();
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, reclaimer, 600);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        cache.setUsedBytes(900);

        CompletableFuture<Boolean> reservation = spill.reserve(500);
        assertThat(reservation).isNotDone();
        assertThat(reclaimer.requests).containsExactly(400L);

        cache.setUsedBytes(500);
        reclaimer.complete();
        assertThat(reservation).isCompletedWithValue(true);
    }

    @Test
    void testPendingReservationSettlesAgainstFreshDeviceReading()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        TestingTicker ticker = new TestingTicker();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, ticker);
        DiskSpaceReservationAccount writer = manager.createReservationAccount("writer", DISK_A, 1.0);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        AtomicLong fileBytes = new AtomicLong();
        device.track(fileBytes::get);
        assertThat(writer.reserve(300)).isCompletedWithValue(true);
        fileBytes.set(300);
        writer.addWrittenBytes(300);
        new TestingCache(manager, device, "cache", 1000, new TestingReclaimer(), 700);

        CompletableFuture<Boolean> pending = spill.reserve(200);
        assertThat(pending).isNotDone();
        // the released file is still on disk
        writer.releaseWritten(300);
        assertThat(pending).isNotDone();

        fileBytes.set(0);
        tick(ticker);
        writer.getAvailableBytes();
        assertThat(pending).isCompletedWithValue(true);
    }

    @Test
    void testCancelledReservationGivesUpItsPlace()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(device);
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, new TestingReclaimer());
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        cache.setUsedBytes(900);

        CompletableFuture<Boolean> first = spill.reserve(300);
        CompletableFuture<Boolean> second = spill.reserve(100);
        assertThat(second).isNotDone();
        assertThat(spill.getAvailableBytes()).isEqualTo(600);

        first.cancel(false);
        assertThat(second).isCompletedWithValue(true);
        assertThat(spill.getAvailableBytes()).isEqualTo(900);
    }

    @Test
    void testPendingFailsWhenReclaimFreesNothing()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(device);
        TestingReclaimer reclaimer = new TestingReclaimer();
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, reclaimer);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);

        cache.setUsedBytes(900);
        CompletableFuture<Boolean> pending = spill.reserve(300);
        assertThat(cache.getAllowedBytes()).isEqualTo(700);
        reclaimer.complete();
        assertThat(pending).isCompletedWithValue(false);
        assertThat(spill.getAvailableBytes()).isEqualTo(1000);
        assertThat(cache.getAllowedBytes()).isEqualTo(1000);
    }

    @Test
    void testPendingFailsWhenReclaimerThrows()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(device);
        TestingCache throwing = new TestingCache(manager, device, "throwing", 1000, _ -> {
            throw new IllegalStateException("reclaim failed");
        });
        TestingCache failing = new TestingCache(manager, device, "failing", 1000, _ -> failedFuture(new IllegalStateException("reclaim failed")));
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);

        throwing.setUsedBytes(450);
        failing.setUsedBytes(450);
        assertThat(spill.reserve(300)).isCompletedWithValue(false);
        assertThat(spill.getAvailableBytes()).isEqualTo(1000);
    }

    // a broken reclaimer does not stop later reclaims
    @Test
    void testReclaimContinuesAfterBrokenReclaimer()
    {
        List<Reclaimer> brokenReclaimers = ImmutableList.of(
                _ -> {
                    throw new AssertionError("reclaim failed");
                },
                _ -> null);
        for (Reclaimer brokenReclaimer : brokenReclaimers) {
            TestingDiskDevice device = new TestingDiskDevice(1000, 0);
            LocalDiskSpaceManager manager = manager(device);
            TestingCache broken = new TestingCache(manager, device, "broken", 1000, brokenReclaimer);
            DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);

            broken.setUsedBytes(900);
            assertThat(spill.reserve(300)).isCompletedWithValue(false);
            broken.close();

            TestingReclaimer reclaimer = new TestingReclaimer();
            TestingCache cache = new TestingCache(manager, device, "cache", 1000, reclaimer);
            cache.setUsedBytes(900);
            CompletableFuture<Boolean> pending = spill.reserve(300);
            assertThat(reclaimer.requests).containsExactly(200L);
            cache.setUsedBytes(700);
            assertThat(pending).isCompletedWithValue(true);
        }
    }

    @Test
    void testReservationJoiningFailedReclaimGetsItsOwnReclaim()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(device);
        TestingReclaimer reclaimer = new TestingReclaimer();
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, reclaimer);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        DiskSpaceReservationAccount writer = manager.createReservationAccount("writer", DISK_A, 1.0);

        cache.setUsedBytes(900);
        CompletableFuture<Boolean> first = spill.reserve(300);
        CompletableFuture<Boolean> joined = writer.reserve(200);
        reclaimer.complete();
        assertThat(first).isCompletedWithValue(false);
        assertThat(joined).isNotDone();
        assertThat(reclaimer.requests).containsExactly(200L, 100L);

        cache.setUsedBytes(800);
        assertThat(joined).isCompletedWithValue(true);
    }

    @Test
    void testReservationJoiningFailedReclaimIsGrantedWhenItFits()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(device);
        TestingReclaimer reclaimer = new TestingReclaimer();
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, reclaimer);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        DiskSpaceReservationAccount writer = manager.createReservationAccount("writer", DISK_A, 1.0);

        cache.setUsedBytes(800);
        CompletableFuture<Boolean> first = spill.reserve(500);
        // waits behind the first reservation
        CompletableFuture<Boolean> joined = writer.reserve(100);
        assertThat(joined).isNotDone();

        reclaimer.complete();
        assertThat(first).isCompletedWithValue(false);
        assertThat(joined).isCompletedWithValue(true);
    }

    @Test
    void testOtherCachesCoverForStalledReclaim()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = managerWithReclaimTimeout(device);
        TestingReclaimer stalled = new TestingReclaimer();
        FreeingReclaimer freeing = new FreeingReclaimer();
        new TestingCache(manager, device, "a", 1000, stalled, 500);
        freeing.setCache(new TestingCache(manager, device, "b", 1000, freeing, 400));
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);

        // one cache frees its part at once and the other one never answers
        assertThat(spill.reserve(300)).succeedsWithin(10, SECONDS).isEqualTo(false);
        assertThat(spill.getAvailableBytes()).isEqualTo(1000);
        assertThat(stalled.requests).containsExactly(150L);
        assertThat(freeing.requests).containsExactly(50L);

        // the request to the first cache still runs, so the second cache frees all the missing bytes
        assertThat(spill.reserve(300)).isCompletedWithValue(true);
        assertThat(stalled.requests).containsExactly(150L);
        assertThat(freeing.requests).containsExactly(50L, 150L);

        // the first cache is asked again once its request completes
        stalled.complete();
        CompletableFuture<Boolean> pending = spill.reserve(300);
        assertThat(stalled.requests).containsExactly(150L, 300L);
        assertThat(freeing.requests).containsExactly(50L, 150L);
        assertThat(pending).succeedsWithin(10, SECONDS).isEqualTo(false);
    }

    @Test
    void testWaiterThatFitsIsGrantedWhenNoCacheCanBeAsked()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = managerWithReclaimTimeout(device, new Duration(1, SECONDS));
        new TestingCache(manager, device, "cache", 1000, new TestingReclaimer(), 900);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        CompletableFuture<Boolean> first = spill.reserve(300);
        CompletableFuture<Boolean> large = spill.reserve(400);
        CompletableFuture<Boolean> small = spill.reserve(50);
        assertThat(first).isNotDone();
        assertThat(large).isNotDone();
        assertThat(small).isNotDone();

        // the request to the cache still runs after the timeout, so no reclaim starts for the later reservations
        assertThat(first).succeedsWithin(10, SECONDS).isEqualTo(false);
        assertThat(large).succeedsWithin(10, SECONDS).isEqualTo(false);
        assertThat(small).succeedsWithin(10, SECONDS).isEqualTo(true);
    }

    @Test
    void testTimedOutReclaimGrantsWaitersThatFit()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = managerWithReclaimTimeout(device, new Duration(1, SECONDS));
        TestingReclaimer reclaimer = new TestingReclaimer();
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, reclaimer, 900);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        CompletableFuture<Boolean> first = spill.reserve(300);
        CompletableFuture<Boolean> large = spill.reserve(400);
        CompletableFuture<Boolean> small = spill.reserve(50);

        cache.free(200);
        reclaimer.complete();
        assertThat(first).isCompletedWithValue(true);
        assertThat(reclaimer.requests).containsExactly(200L, 450L);
        assertThat(large).isNotDone();
        assertThat(small).isNotDone();

        // the second reclaim frees 100 bytes and times out
        cache.free(100);
        assertThat(large).succeedsWithin(10, SECONDS).isEqualTo(false);
        assertThat(small).succeedsWithin(10, SECONDS).isEqualTo(true);
    }

    @Test
    void testOtherCachesCoverForUnreadableCache()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(device);
        TestingReclaimer reclaimerA = new TestingReclaimer();
        TestingReclaimer reclaimerB = new TestingReclaimer();
        TestingCache cacheA = new TestingCache(manager, device, "a", 1000, reclaimerA);
        TestingCache cacheB = new TestingCache(manager, device, "b", 1000, reclaimerB);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        cacheA.setUsedBytes(500);
        cacheB.setUsedBytes(400);
        cacheA.setUnreadable();

        CompletableFuture<Boolean> pending = spill.reserve(300);
        assertThat(reclaimerA.requests).isEmpty();
        assertThat(reclaimerB.requests).containsExactly(200L);
        cacheB.setUsedBytes(200);
        assertThat(pending).isCompletedWithValue(true);
    }

    @Test
    void testUnreadableDeviceFailsReservations()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(device);
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, new TestingReclaimer());
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        cache.setUsedBytes(900);
        CompletableFuture<Boolean> pending = spill.reserve(300);
        assertThat(pending).isNotDone();

        device.setUnreadable(true);
        assertFailedOnDeviceRead(spill.reserve(10));
        assertFailedOnDeviceRead(pending);

        device.setUnreadable(false);
        assertThat(spill.reserve(10)).isCompletedWithValue(true);
    }

    @Test
    void testDeviceReadFailureAfterReclaimFailsWaiters()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(device);
        TestingReclaimer reclaimer = new TestingReclaimer();
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, reclaimer);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        cache.setUsedBytes(900);
        CompletableFuture<Boolean> pending = spill.reserve(300);
        assertThat(pending).isNotDone();

        device.afterNextRead(() -> {
            throw new IllegalStateException("device read failed");
        });
        reclaimer.complete();
        assertFailedOnDeviceRead(pending);

        CompletableFuture<Boolean> next = spill.reserve(300);
        assertThat(next).isNotDone();
        cache.setUsedBytes(600);
        assertThat(next).isCompletedWithValue(true);
    }

    @Test
    void testBytesReportedDuringDeviceReadAreNotForeign()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 100);
        TestingTicker ticker = new TestingTicker();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, ticker);
        DiskSpaceReservationAccount writer = manager.createReservationAccount("writer", DISK_A, 1.0);
        AtomicLong fileBytes = new AtomicLong();
        device.track(fileBytes::get);
        assertThat(writer.reserve(400)).isCompletedWithValue(true);

        fileBytes.set(300);
        device.afterNextRead(() -> writer.addWrittenBytes(300));
        tick(ticker);
        assertThat(writer.getAvailableBytes()).isEqualTo(500);
    }

    @Test
    void testBytesReleasedDuringDeviceReadAreNotForeign()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 100);
        TestingTicker ticker = new TestingTicker();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, ticker);
        DiskSpaceReservationAccount writer = manager.createReservationAccount("writer", DISK_A, 1.0);
        AtomicLong fileBytes = new AtomicLong();
        device.track(fileBytes::get);
        assertThat(writer.reserve(400)).isCompletedWithValue(true);
        fileBytes.set(300);
        writer.addWrittenBytes(300);

        device.afterNextRead(() -> {
            fileBytes.set(0);
            writer.releaseWritten(300);
        });
        tick(ticker);
        assertThat(writer.getAvailableBytes()).isEqualTo(800);
    }

    @Test
    void testBytesReleasedAndReportedDuringDeviceReadAreNotForeign()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 100);
        TestingTicker ticker = new TestingTicker();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, ticker);
        DiskSpaceReservationAccount writer = manager.createReservationAccount("writer", DISK_A, 1.0);
        AtomicLong fileBytes = new AtomicLong();
        device.track(fileBytes::get);
        assertThat(writer.reserve(600)).isCompletedWithValue(true);
        fileBytes.set(300);
        writer.addWrittenBytes(300);

        // the device is sampled between the delete of one file and the write of another of the same size
        fileBytes.set(0);
        device.afterNextRead(() -> {
            writer.releaseWritten(300);
            fileBytes.set(300);
            writer.addWrittenBytes(300);
        });
        long readCount = device.readCount();
        tick(ticker);
        assertThat(writer.getAvailableBytes()).isEqualTo(600);
        assertThat(device.readCount()).isEqualTo(readCount + 2);
    }

    @Test
    void testBytesReportedAndReleasedDuringDeviceReadAreNotForeign()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 100);
        TestingTicker ticker = new TestingTicker();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, ticker);
        DiskSpaceReservationAccount writer = manager.createReservationAccount("writer", DISK_A, 1.0);
        AtomicLong fileBytes = new AtomicLong();
        device.track(fileBytes::get);
        assertThat(writer.reserve(600)).isCompletedWithValue(true);

        // the device is sampled between the write of a file and its report and delete
        fileBytes.set(300);
        device.afterNextRead(() -> {
            writer.addWrittenBytes(300);
            fileBytes.set(0);
            writer.releaseWritten(300);
        });
        long readCount = device.readCount();
        tick(ticker);
        assertThat(writer.getAvailableBytes()).isEqualTo(600);
        assertThat(device.readCount()).isEqualTo(readCount + 2);
    }

    @Test
    void testReservationAfterReleaseReadsDevice()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, new TestingTicker());
        DiskSpaceReservationAccount writer = manager.createReservationAccount("writer", DISK_A, 1.0);
        AtomicLong fileBytes = new AtomicLong();
        device.track(fileBytes::get);
        assertThat(writer.reserve(300)).isCompletedWithValue(true);
        fileBytes.set(300);
        writer.addWrittenBytes(300);

        // the released file is still on disk
        writer.releaseWritten(300);
        long readCount = device.readCount();
        assertThat(writer.reserve(800)).isCompletedWithValue(false);
        assertThat(device.readCount()).isEqualTo(readCount + 1);
        assertThat(writer.reserve(700)).isCompletedWithValue(true);
        assertThat(device.readCount()).isEqualTo(readCount + 1);
    }

    @Test
    void testClosesBeforeReadingShareOneReading()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, new TestingTicker());
        new TestingCache(manager, device, "cache", 1000, new TestingReclaimer(), 900);
        DiskSpaceReservationAccount first = manager.createReservationAccount("first", DISK_A, 1.0);
        DiskSpaceReservationAccount second = manager.createReservationAccount("second", DISK_A, 1.0);
        CompletableFuture<Boolean> waiting = first.reserve(300);
        assertThat(waiting).isNotDone();

        // the second account closes before the close of the first one reads the device
        CompletableFuture<Void> secondClosed = waiting.thenRun(second::close);
        long readCount = device.readCount();
        first.close();
        assertThat(waiting).isCompletedWithValue(false);
        assertThat(secondClosed).isCompleted();
        assertThat(device.readCount()).isEqualTo(readCount + 1);
    }

    @Test
    void testReservationRetryWaitsForReadingAfterRelease()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, new TestingTicker());
        TestingReclaimer reclaimer = new TestingReclaimer();
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, reclaimer);
        DiskSpaceReservationAccount writer = manager.createReservationAccount("writer", DISK_A, 1.0);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        AtomicLong fileBytes = new AtomicLong();
        device.track(fileBytes::get);
        assertThat(writer.reserve(100)).isCompletedWithValue(true);
        fileBytes.set(100);
        writer.addWrittenBytes(100);
        cache.setUsedBytes(800);
        CompletableFuture<Boolean> waiting = spill.reserve(300);
        assertThat(waiting).isNotDone();

        // the release lands between the refresh of the next reservation and its retry, and the file is still on disk
        waiting.thenRun(() -> writer.releaseWritten(100));
        cache.free(200);
        long readCount = device.readCount();
        CompletableFuture<Boolean> reservation = spill.reserve(100);
        assertThat(waiting).isCompletedWithValue(true);
        assertThat(reservation).isNotDone();
        assertThat(device.readCount()).isEqualTo(readCount + 2);

        fileBytes.set(0);
        reclaimer.complete();
        assertThat(reservation).isCompletedWithValue(true);
    }

    @Test
    void testReservationRetryAfterReleaseRunsOnExecutor()
    {
        QueuedRetry retry = QueuedRetry.afterRelease();

        retry.executor().runAll();
        assertThat(retry.reservation()).isNotDone();
        assertThat(retry.device().readCount()).isEqualTo(retry.readCount() + 2);

        retry.fileBytes().set(0);
        retry.reclaimer().complete();
        retry.executor().runAll();
        assertThat(retry.reservation()).isCompletedWithValue(true);
    }

    @Test
    void testCancelledReservationStopsRetryingOnExecutor()
    {
        QueuedRetry retry = QueuedRetry.afterRelease();

        retry.reservation().cancel(false);
        retry.executor().runAll();
        assertThat(retry.device().readCount()).isEqualTo(retry.readCount() + 1);

        retry.fileBytes().set(0);
        retry.reclaimer().complete();
        retry.executor().runAll();
        assertThat(retry.spill().getAvailableBytes()).isEqualTo(700);
    }

    @Test
    void testCancelAfterRetryOnExecutorGivesUpItsPlace()
    {
        QueuedRetry retry = QueuedRetry.afterRelease();

        retry.executor().runAll();
        assertThat(retry.reservation()).isNotDone();
        assertThat(retry.spill().getAvailableBytes()).isEqualTo(500);

        retry.reservation().cancel(false);
        assertThat(retry.spill().getAvailableBytes()).isEqualTo(600);
    }

    @Test
    void testStaleCallersShareOneReading()
            throws Exception
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        TestingTicker ticker = new TestingTicker();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, ticker);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        assertThat(spill.getAvailableBytes()).isEqualTo(1000);
        tick(ticker);

        CountDownLatch reading = new CountDownLatch(1);
        CountDownLatch finishReading = new CountDownLatch(1);
        device.afterNextRead(() -> {
            reading.countDown();
            awaitUninterruptibly(finishReading);
        });
        long readCount = device.readCount();
        CompletableFuture<Long> first = new CompletableFuture<>();
        CompletableFuture<Long> second = new CompletableFuture<>();
        Thread firstCaller = new Thread(() -> first.complete(spill.getAvailableBytes()), "first-stale-caller");
        Thread secondCaller = new Thread(() -> second.complete(spill.getAvailableBytes()), "second-stale-caller");
        firstCaller.setDaemon(true);
        secondCaller.setDaemon(true);
        try {
            firstCaller.start();
            assertThat(reading.await(10, SECONDS)).isTrue();
            secondCaller.start();
            assertEventually(() -> assertThat(secondCaller.getState()).isEqualTo(Thread.State.BLOCKED));
        }
        finally {
            finishReading.countDown();
        }
        assertThat(first).succeedsWithin(10, SECONDS).isEqualTo(1000L);
        assertThat(second).succeedsWithin(10, SECONDS).isEqualTo(1000L);
        assertThat(device.readCount()).isEqualTo(readCount + 1);
    }

    @Test
    void testCancelledGrantDoesNotHoldUpLaterGrants()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        QueuedExecutor executor = new QueuedExecutor();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, new StaleTicker(), new Duration(1, TimeUnit.MINUTES), executor);
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, new TestingReclaimer(), 900);
        DiskSpaceReservationAccount first = manager.createReservationAccount("first", DISK_A, 1.0);
        DiskSpaceReservationAccount second = manager.createReservationAccount("second", DISK_A, 1.0);
        CompletableFuture<Boolean> cancelled = first.reserve(300);
        CompletableFuture<Boolean> granted = second.reserve(200);
        executor.runAll();
        assertThat(cancelled).isNotDone();
        assertThat(granted).isNotDone();

        // both grants happen on this thread and their completions wait on the executor
        cache.setUsedBytes(400);
        assertThat(second.getAvailableBytes()).isEqualTo(500);

        // the first account writes part of its granted bytes and then gives up on the reservation
        first.addWrittenBytes(100);
        cancelled.cancel(false);
        executor.runAll();
        assertThat(granted).isCompletedWithValue(true);
        assertThat(second.getAvailableBytes()).isEqualTo(700);
    }

    @Test
    void testDirectoryIsResolvedAgainAfterItsLastAccountCloses()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        AtomicLong resolved = new AtomicLong();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(
                _ -> {
                    resolved.incrementAndGet();
                    return device;
                },
                new StaleTicker());
        DiskSpaceReservationAccount other = manager.createReservationAccount("other", DISK_A.resolveSibling("other"), 1.0);
        DiskSpaceReservationAccount first = manager.createReservationAccount("first", DISK_A, 1.0);
        DiskSpaceReservationAccount second = manager.createReservationAccount("second", DISK_A, 1.0);
        assertThat(resolved).hasValue(2);

        first.close();
        manager.createReservationAccount("third", DISK_A, 1.0).close();
        assertThat(resolved).hasValue(2);

        // the other directory keeps the pool of the device open
        second.close();
        manager.createReservationAccount("fourth", DISK_A, 1.0).close();
        assertThat(resolved).hasValue(3);
        other.close();
    }

    @Test
    void testReservationNeverWaitsForReservationsOrForeignBytes()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 300);
        LocalDiskSpaceManager manager = manager(device);
        TestingReclaimer reclaimer = new TestingReclaimer();
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, reclaimer);
        DiskSpaceReservationAccount buffer = manager.createReservationAccount("buffer", DISK_A, 1.0);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);

        cache.setUsedBytes(200);
        assertThat(buffer.reserve(400)).isCompletedWithValue(true);
        assertThat(spill.reserve(400)).isCompletedWithValue(false);
        assertThat(reclaimer.requests).isEmpty();

        CompletableFuture<Boolean> pending = spill.reserve(300);
        assertThat(pending).isNotDone();
        assertThat(reclaimer.requests).containsExactly(200L);
    }

    @Test
    void testForeignBytesShrinkCachesOnTheNextRead()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        TestingTicker ticker = new TestingTicker();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, ticker);
        TestingReclaimer reclaimer = new TestingReclaimer();
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, reclaimer);
        manager.createReservationAccount("spill", DISK_A, 0.8);

        cache.setUsedBytes(800);
        device.setForeign(200);
        tick(ticker);
        cache.setUsedBytes(800);
        assertThat(reclaimer.requests).containsExactly(200L);
        assertThat(cache.getAllowedBytes()).isEqualTo(600);
    }

    @Test
    void testCancelAfterGrantReturnsTheBytes()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        QueuedExecutor executor = new QueuedExecutor();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, new StaleTicker(), new Duration(1, TimeUnit.MINUTES), executor);
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, new TestingReclaimer(), 900);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);

        CompletableFuture<Boolean> reservation = spill.reserve(300);
        executor.runAll();
        assertThat(reservation).isNotDone();

        // the grant happens on this thread and its completion waits on the executor
        cache.setUsedBytes(600);
        assertThat(spill.getAvailableBytes()).isEqualTo(700);
        assertThat(reservation).isNotDone();

        reservation.cancel(false);
        executor.runAll();
        assertThat(spill.getAvailableBytes()).isEqualTo(1000);
    }

    @Test
    void testDestroyWithReclaimInFlight()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(device);
        TestingReclaimer reclaimer = new TestingReclaimer();
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, reclaimer);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);

        cache.setUsedBytes(900);
        CompletableFuture<Boolean> first = spill.reserve(300);
        CompletableFuture<Boolean> second = spill.reserve(200);
        assertThat(reclaimer.requests).containsExactly(200L);

        // a completed reclaim still refreshes the pool after shutdown
        manager.destroy();
        cache.setUsedBytes(700);
        assertThat(first).isNotDone();

        reclaimer.complete();
        assertThat(first).isCompletedWithValue(true);
        assertThat(second).isNotDone();
        assertThat(reclaimer.requests).containsExactly(200L, 200L);

        cache.setUsedBytes(500);
        reclaimer.complete();
        assertThat(second).isCompletedWithValue(true);
        assertThat(spill.getAvailableBytes()).isEqualTo(500);
    }

    @Test
    void testCacheAccountRefreshFailsAfterDestroy()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(device);
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, new TestingReclaimer());
        manager.destroy();

        long readCount = device.readCount();
        assertThat(cache.refresh()).failsWithin(10, SECONDS)
                .withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(IOException.class)
                .withMessageContaining("Disk space manager is shut down");
        // the allowed bytes come from the last reading after shutdown
        cache.getAllowedBytes();
        assertThat(device.readCount()).isEqualTo(readCount);
    }

    @Test
    void testClosedAccountsRejectReservationsAndReportNothing()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(device);
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, new TestingReclaimer());
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);

        spill.close();
        spill.close();
        assertThatThrownBy(() -> spill.reserve(0))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("closed");
        assertThat(spill.getAvailableBytes()).isZero();

        cache.close();
        cache.close();
        assertThat(cache.getAllowedBytes()).isZero();
    }

    @Test
    void testZeroByteCallsChangeNothing()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        TestingTicker ticker = new TestingTicker();
        QueuedExecutor executor = new QueuedExecutor();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, ticker, new Duration(1, TimeUnit.MINUTES), executor);
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, new TestingReclaimer(), 900);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);

        CompletableFuture<Boolean> waiting = spill.reserve(300);
        executor.runAll();
        assertThat(waiting).isNotDone();

        // a new reading of the smaller cache would grant the waiting reservation
        cache.setUsedBytes(600);
        spill.addWrittenBytes(0);
        spill.releaseReserved(0);
        spill.releaseWritten(0);
        executor.runAll();
        assertThat(waiting).isNotDone();

        // an unreadable device fails every other reservation
        device.setUnreadable(true);
        tick(ticker);
        assertFailedOnDeviceRead(spill.reserve(1));
        assertThat(spill.reserve(0)).isCompletedWithValue(true);
    }

    @Test
    void testCacheCallbacksRunWithCacheClassLoader()
            throws IOException
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        QueuedExecutor executor = new QueuedExecutor();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, new StaleTicker(), new Duration(1, TimeUnit.MINUTES), executor);
        List<ClassLoader> usageClassLoaders = new ArrayList<>();
        List<ClassLoader> reclaimClassLoaders = new ArrayList<>();
        ReclaimableDiskCache cache = new ReclaimableDiskCache()
        {
            @Override
            public long getUsedBytes()
            {
                usageClassLoaders.add(Thread.currentThread().getContextClassLoader());
                return 900;
            }

            @Override
            public CompletableFuture<Void> reclaim(long bytes)
            {
                reclaimClassLoaders.add(Thread.currentThread().getContextClassLoader());
                return new CompletableFuture<>();
            }
        };
        device.track(() -> 900);
        Thread thread = Thread.currentThread();
        ClassLoader originalClassLoader = thread.getContextClassLoader();
        try (URLClassLoader callerClassLoader = new URLClassLoader(new URL[0])) {
            thread.setContextClassLoader(callerClassLoader);
            try (DiskSpaceCacheAccount _ = manager.createCacheAccount("cache", DISK_A, 1000, cache);
                    DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0)) {
                assertThat(spill.reserve(300)).isNotDone();
                // the reclaim waits on the executor
                assertThat(reclaimClassLoaders).isEmpty();
                executor.runAll();
                assertThat(thread.getContextClassLoader()).isSameAs(callerClassLoader);
            }
        }
        finally {
            thread.setContextClassLoader(originalClassLoader);
        }
        ClassLoader cacheClassLoader = cache.getClass().getClassLoader();
        assertThat(usageClassLoaders).isNotEmpty().allMatch(classLoader -> classLoader == cacheClassLoader);
        assertThat(reclaimClassLoaders).isNotEmpty().allMatch(classLoader -> classLoader == cacheClassLoader);
    }

    @Test
    @Timeout(120)
    void testConcurrentReserveCancelReleaseAndClose()
            throws Exception
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        AtomicLong cachedBytes = new AtomicLong(1000);
        device.track(cachedBytes::get);
        ReclaimableDiskCache cache = new ReclaimableDiskCache()
        {
            @Override
            public long getUsedBytes()
            {
                return cachedBytes.get();
            }

            @Override
            public CompletableFuture<Void> reclaim(long bytes)
            {
                cachedBytes.updateAndGet(used -> max(0, used - bytes));
                return completedFuture(null);
            }
        };
        ExecutorService managerExecutor = newCachedThreadPool(daemonThreadsNamed("test-disk-space-manager-%s"));
        ExecutorService callers = newFixedThreadPool(8, daemonThreadsNamed("test-disk-space-caller-%s"));
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, new StaleTicker(), new Duration(1, TimeUnit.MINUTES), managerExecutor);
        try {
            DiskSpaceCacheAccount cacheAccount = manager.createCacheAccount("cache", DISK_A, 1000, cache);
            List<Future<?>> results = new ArrayList<>();
            for (int caller = 0; caller < 8; caller++) {
                String name = "caller-" + caller;
                Random random = new Random(caller);
                results.add(callers.submit(() -> {
                    DiskSpaceReservationAccount account = manager.createReservationAccount(name, DISK_A, 1.0);
                    for (int iteration = 0; iteration < 500; iteration++) {
                        long bytes = 1 + random.nextInt(200);
                        CompletableFuture<Boolean> reservation = account.reserve(bytes);
                        switch (random.nextInt(4)) {
                            case 0 -> {
                                if (!reservation.cancel(false) && reservation.join()) {
                                    account.releaseReserved(bytes);
                                }
                            }
                            case 1 -> {
                                account.close();
                                account = manager.createReservationAccount(name, DISK_A, 1.0);
                            }
                            case 2 -> {
                                if (reservation.get(30, SECONDS)) {
                                    account.addWrittenBytes(bytes);
                                    account.releaseWritten(bytes);
                                }
                            }
                            default -> {
                                if (reservation.get(30, SECONDS)) {
                                    account.releaseReserved(bytes);
                                }
                            }
                        }
                        // the cache fills back up to its allowance
                        cachedBytes.set(cacheAccount.getAllowedBytes());
                    }
                    account.close();
                    return null;
                }));
            }
            for (Future<?> result : results) {
                result.get(60, SECONDS);
            }

            DiskSpaceReservationAccount observer = manager.createReservationAccount("observer", DISK_A, 1.0);
            assertEventually(new Duration(30, SECONDS), () -> assertThat(observer.getAvailableBytes()).isEqualTo(1000));
        }
        finally {
            callers.shutdownNow();
            manager.destroy();
        }
    }

    @Test
    void testCloseSettlesPendingReservations()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(device);
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, new TestingReclaimer());
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        DiskSpaceReservationAccount buffer = manager.createReservationAccount("buffer", DISK_A, 1.0);

        cache.setUsedBytes(1000);
        CompletableFuture<Boolean> spillPending = spill.reserve(300);
        CompletableFuture<Boolean> bufferPending = buffer.reserve(300);

        spill.close();
        assertThat(spillPending).isCompletedWithValue(false);
        assertThat(bufferPending).isNotDone();

        cache.close();
        assertThat(bufferPending).isCompletedWithValue(true);
        assertThat(buffer.getAvailableBytes()).isEqualTo(700);
        assertThat(spill.getAvailableBytes()).isEqualTo(0);
        assertThatThrownBy(() -> spill.reserve(1))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("closed");
    }

    @Test
    void testCloseReleasesEveryByteAndIgnoresLaterCalls()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(device);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        DiskSpaceReservationAccount buffer = manager.createReservationAccount("buffer", DISK_A, 1.0);
        AtomicLong fileBytes = new AtomicLong();
        device.track(fileBytes::get);

        assertThat(spill.reserve(300)).isCompletedWithValue(true);
        fileBytes.set(100);
        spill.addWrittenBytes(100);
        spill.close();
        spill.releaseReserved(200);
        spill.releaseWritten(100);
        spill.addWrittenBytes(100);

        // the file left behind counts as foreign
        assertThat(buffer.getAvailableBytes()).isEqualTo(900);
        fileBytes.set(0);
        assertThat(buffer.getAvailableBytes()).isEqualTo(1000);
    }

    @Test
    void testCacheBytesAreNotForeign()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 400);
        LocalDiskSpaceManager manager = manager(device);
        TestingCache cache = new TestingCache(manager, device, "cache", 1000, new TestingReclaimer());

        assertThat(cache.getAllowedBytes()).isEqualTo(600);
        device.setForeign(0);
        cache.setUsedBytes(400);
        assertThat(cache.getAllowedBytes()).isEqualTo(1000);
    }

    @Test
    void testCacheGrowthReclaimsTheOverrun()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(device);
        TestingReclaimer firstReclaimer = new TestingReclaimer();
        TestingCache first = new TestingCache(manager, device, "first", 1000, firstReclaimer);
        TestingCache second = new TestingCache(manager, device, "second", 1000, new TestingReclaimer());
        manager.createReservationAccount("spill", DISK_A, 0.8);

        first.setUsedBytes(600);
        device.setForeign(50);
        second.setUsedBytes(300);
        assertThat(firstReclaimer.requests).containsExactly(150L);
    }

    @Test
    void testBudgetFollowsDiskSize()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        TestingTicker ticker = new TestingTicker();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, ticker);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);

        assertThat(spill.getAvailableBytes()).isEqualTo(1000);
        device.setTotal(2000);
        tick(ticker);
        assertThat(spill.getAvailableBytes()).isEqualTo(2000);
    }

    @Test
    void testReclaimProgressIsMeasuredOnAskedCaches()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(device);
        TestingReclaimer reclaimerA = new TestingReclaimer();
        TestingReclaimer reclaimerB = new TestingReclaimer();
        TestingCache cacheA = new TestingCache(manager, device, "cache-a", 1000, reclaimerA);
        TestingCache cacheB = new TestingCache(manager, device, "cache-b", 1000, reclaimerB);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);

        cacheA.setUsedBytes(800);
        CompletableFuture<Boolean> pending = spill.reserve(300);
        assertThat(reclaimerA.requests).containsExactly(100L);

        // the other cache grows by what the asked cache frees
        cacheB.setUsedBytes(100);
        cacheA.setUsedBytes(700);
        reclaimerA.complete();
        assertThat(pending).isNotDone();
        assertThat(reclaimerA.requests).containsExactly(100L, 100L);
        assertThat(reclaimerB.requests).isEmpty();

        cacheA.setUsedBytes(600);
        assertThat(pending).isCompletedWithValue(true);
    }

    @Test
    void testFailedCacheReclaimHandsOverToWaitingReservation()
    {
        TestingDiskDevice device = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(device);
        TestingReclaimer reclaimerA = new TestingReclaimer();
        TestingCache cacheA = new TestingCache(manager, device, "cache-a", 1000, reclaimerA);
        TestingCache cacheB = new TestingCache(manager, device, "cache-b", 1000, new TestingReclaimer());
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 0.8);

        cacheA.setUsedBytes(800);
        cacheB.setUsedBytes(100);
        assertThat(reclaimerA.requests).containsExactly(100L);

        // the reclaim for the cache ends without freeing anything
        CompletableFuture<Boolean> pending = spill.reserve(200);
        reclaimerA.complete();
        assertThat(pending).isNotDone();
        assertThat(reclaimerA.requests).containsExactly(100L, 300L);

        cacheA.setUsedBytes(500);
        assertThat(pending).isCompletedWithValue(true);
    }

    @Test
    void testDevicesAreIndependent()
    {
        TestingDiskDevice deviceA = new TestingDiskDevice(1000, 0);
        TestingDiskDevice deviceB = new TestingDiskDevice(500, 0);
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(ImmutableMap.of(DISK_A, deviceA, DISK_B, deviceB)::get, new TestingTicker());
        DiskSpaceReservationAccount spillA = manager.createReservationAccount("spill", DISK_A, 1.0);
        DiskSpaceReservationAccount spillB = manager.createReservationAccount("spill", DISK_B, 1.0);

        assertThat(spillA.reserve(1000)).isCompletedWithValue(true);
        assertThat(spillB.getAvailableBytes()).isEqualTo(500);
        assertThat(spillB.reserve(500)).isCompletedWithValue(true);
    }

    @Test
    void testDirectoriesOfOneDeviceShareBudget()
    {
        TestingDiskDevice mountA = new TestingDiskDevice(new DeviceKey(1), 1000, 0);
        TestingDiskDevice mountB = new TestingDiskDevice(new DeviceKey(1), 1000, 0);
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(ImmutableMap.of(DISK_A, mountA, DISK_B, mountB)::get, new StaleTicker());
        TestingReclaimer reclaimer = new TestingReclaimer();
        TestingCache cache = new TestingCache(manager, mountA, "cache", 1000, reclaimer);
        DiskSpaceReservationAccount first = manager.createReservationAccount("first", DISK_A, 1.0);
        DiskSpaceReservationAccount second = manager.createReservationAccount("second", DISK_B, 1.0);

        assertThat(first.reserve(100)).isCompletedWithValue(true);
        assertThat(second.getAvailableBytes()).isEqualTo(900);
        cache.setUsedBytes(900);
        CompletableFuture<Boolean> pending = second.reserve(300);
        assertThat(pending).isNotDone();
        assertThat(reclaimer.requests).containsExactly(300L);

        cache.setUsedBytes(600);
        assertThat(pending).isCompletedWithValue(true);
    }

    private static LocalDiskSpaceManager manager(TestingDiskDevice device)
    {
        return new LocalDiskSpaceManager(_ -> device, new StaleTicker());
    }

    private static LocalDiskSpaceManager managerWithReclaimTimeout(TestingDiskDevice device)
    {
        return managerWithReclaimTimeout(device, new Duration(10, TimeUnit.MILLISECONDS));
    }

    private static LocalDiskSpaceManager managerWithReclaimTimeout(TestingDiskDevice device, Duration reclaimTimeout)
    {
        return new LocalDiskSpaceManager(_ -> device, new StaleTicker(), reclaimTimeout, newDirectExecutorService());
    }

    private static void tick(TestingTicker ticker)
    {
        ticker.increment(LocalDiskSpaceManager.REFRESH_INTERVAL.toMillis(), TimeUnit.MILLISECONDS);
    }

    // A reservation whose retry after a release is queued on the executor, with the released file still on disk.
    private record QueuedRetry(
            TestingDiskDevice device,
            QueuedExecutor executor,
            TestingReclaimer reclaimer,
            DiskSpaceReservationAccount spill,
            AtomicLong fileBytes,
            CompletableFuture<Boolean> reservation,
            long readCount)
    {
        static QueuedRetry afterRelease()
        {
            TestingDiskDevice device = new TestingDiskDevice(1000, 0);
            QueuedExecutor executor = new QueuedExecutor();
            executor.setInline(true);
            LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> device, new TestingTicker(), new Duration(1, TimeUnit.MINUTES), executor);
            TestingReclaimer reclaimer = new TestingReclaimer();
            TestingCache cache = new TestingCache(manager, device, "cache", 1000, reclaimer);
            DiskSpaceReservationAccount writer = manager.createReservationAccount("writer", DISK_A, 1.0);
            DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
            AtomicLong fileBytes = new AtomicLong();
            device.track(fileBytes::get);
            assertThat(writer.reserve(100)).isCompletedWithValue(true);
            fileBytes.set(100);
            writer.addWrittenBytes(100);
            cache.setUsedBytes(800);
            CompletableFuture<Boolean> waiting = spill.reserve(300);
            assertThat(waiting).isNotDone();

            // the release lands between the refresh of the next reservation and its retry, and the file is still on disk
            waiting.thenRun(() -> {
                writer.releaseWritten(100);
                executor.setInline(false);
            });
            cache.free(200);
            long readCount = device.readCount();
            CompletableFuture<Boolean> reservation = spill.reserve(100);
            assertThat(waiting).isCompletedWithValue(true);
            assertThat(reservation).isNotDone();
            assertThat(device.readCount()).isEqualTo(readCount + 1);
            return new QueuedRetry(device, executor, reclaimer, spill, fileBytes, reservation, readCount);
        }
    }

    private record DeviceKey(int number) {}

    private static void assertFailedOnDeviceRead(CompletableFuture<?> future)
    {
        assertThat(future).failsWithin(10, SECONDS)
                .withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(IOException.class)
                .withMessageContaining("Cannot read space of device");
    }

    /**
     * Ticker that makes every read of the device stale.
     */
    private static final class StaleTicker
            extends Ticker
    {
        private long nanos;

        @Override
        public synchronized long read()
        {
            nanos += LocalDiskSpaceManager.REFRESH_INTERVAL.roundTo(TimeUnit.NANOSECONDS);
            return nanos;
        }
    }

    /**
     * Executor that runs tasks only when asked to.
     */
    private static final class QueuedExecutor
            extends AbstractExecutorService
    {
        private final Queue<Runnable> tasks = new ArrayDeque<>();
        private boolean inline;

        public void setInline(boolean inline)
        {
            this.inline = inline;
        }

        @Override
        public void execute(Runnable task)
        {
            if (inline) {
                task.run();
            }
            else {
                tasks.add(task);
            }
        }

        public void runAll()
        {
            while (!tasks.isEmpty()) {
                tasks.remove().run();
            }
        }

        @Override
        public void shutdown() {}

        @Override
        public List<Runnable> shutdownNow()
        {
            return ImmutableList.of();
        }

        @Override
        public boolean isShutdown()
        {
            return false;
        }

        @Override
        public boolean isTerminated()
        {
            return false;
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit)
        {
            return true;
        }
    }

    private interface Reclaimer
    {
        CompletableFuture<Void> reclaim(long bytes);
    }

    /**
     * Cache on the first disk whose bytes show up on its device.
     */
    private static final class TestingCache
            implements ReclaimableDiskCache
    {
        private final Reclaimer reclaimer;
        private final DiskSpaceCacheAccount account;
        private final long minimumBytes;
        private volatile long usedBytes;
        private volatile boolean unreadable;

        public TestingCache(LocalDiskSpaceManager manager, TestingDiskDevice device, String name, long maxBytes, Reclaimer reclaimer)
        {
            this(manager, device, name, maxBytes, reclaimer, 0);
        }

        public TestingCache(LocalDiskSpaceManager manager, TestingDiskDevice device, String name, long maxBytes, Reclaimer reclaimer, long usedBytes)
        {
            this(manager, device, name, maxBytes, reclaimer, usedBytes, 0);
        }

        public TestingCache(LocalDiskSpaceManager manager, TestingDiskDevice device, String name, long maxBytes, Reclaimer reclaimer, long usedBytes, long minimumBytes)
        {
            this.minimumBytes = minimumBytes;
            this.reclaimer = reclaimer;
            this.usedBytes = usedBytes;
            device.track(() -> this.usedBytes);
            account = manager.createCacheAccount(name, DISK_A, maxBytes, this);
        }

        @Override
        public long getUsedBytes()
        {
            if (unreadable) {
                throw new IllegalStateException("Unreadable cache");
            }
            return usedBytes;
        }

        @Override
        public long getMinimumBytes()
        {
            return minimumBytes;
        }

        @Override
        public CompletableFuture<Void> reclaim(long bytes)
        {
            return reclaimer.reclaim(bytes);
        }

        // the manager reads the new size on its next read of the device
        public void setUsedBytes(long bytes)
        {
            usedBytes = bytes;
            account.getAllowedBytes();
        }

        // the manager reads the new size on its next read of the device
        public void free(long bytes)
        {
            usedBytes = max(0, usedBytes - bytes);
        }

        public void setUnreadable()
        {
            unreadable = true;
        }

        public long getAllowedBytes()
        {
            return account.getAllowedBytes();
        }

        public CompletableFuture<Void> refresh()
        {
            return account.refresh();
        }

        public void close()
        {
            usedBytes = 0;
            account.close();
        }
    }

    /**
     * Reclaimer whose cache frees the requested bytes before the request returns.
     */
    private static final class FreeingReclaimer
            implements Reclaimer
    {
        private final List<Long> requests = new ArrayList<>();
        private TestingCache cache;

        public void setCache(TestingCache cache)
        {
            this.cache = cache;
        }

        @Override
        public CompletableFuture<Void> reclaim(long bytes)
        {
            requests.add(bytes);
            cache.free(bytes);
            return completedFuture(null);
        }
    }

    private static final class TestingReclaimer
            implements Reclaimer
    {
        private final List<Long> requests = new ArrayList<>();
        private final List<CompletableFuture<Void>> futures = new ArrayList<>();

        @Override
        public CompletableFuture<Void> reclaim(long bytes)
        {
            requests.add(bytes);
            CompletableFuture<Void> future = new CompletableFuture<>();
            futures.add(future);
            return future;
        }

        public void complete()
        {
            List<CompletableFuture<Void>> pending = new ArrayList<>(futures);
            futures.clear();
            pending.forEach(future -> future.complete(null));
        }
    }
}
