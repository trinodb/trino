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
import com.google.common.collect.ImmutableMap;
import io.airlift.testing.TestingTicker;
import io.airlift.units.Duration;
import io.trino.spi.disk.DiskSpaceCacheAccount;
import io.trino.spi.disk.DiskSpaceReservationAccount;
import io.trino.spi.disk.ReclaimableDiskSpace;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static java.util.concurrent.CompletableFuture.failedFuture;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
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
        TestingDiskDevice store = new TestingDiskDevice(1000, 100);
        LocalDiskSpaceManager manager = manager(store);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 0.8);
        store.track(spill);

        assertThat(spill.getAllowedBytes()).isEqualTo(700);
        assertThat(spill.reserve(700)).isCompletedWithValue(true);
        assertThat(spill.reserve(1)).isCompletedWithValue(false);
        assertThat(spill.getAllowedBytes()).isEqualTo(700);

        spill.release(200);
        assertThat(spill.getReservedBytes()).isEqualTo(500);
        assertThat(spill.reserve(200)).isCompletedWithValue(true);
    }

    @Test
    void testCacheLimitIgnoresForeignBytes()
    {
        TestingDiskDevice store = new TestingDiskDevice(1000, 600);
        LocalDiskSpaceManager manager = manager(store);
        TestingCache cache = new TestingCache(manager, store, "cache", 300, new FakeReclaimer());

        assertThat(cache.getAllowedBytes()).isEqualTo(300);
        cache.setUsedBytes(300);
        assertThat(cache.getAllowedBytes()).isEqualTo(300);
    }

    @Test
    void testLowestUsedFractionBoundsEveryAccount()
    {
        TestingDiskDevice store = new TestingDiskDevice(1000, 100);
        LocalDiskSpaceManager manager = manager(store);
        TestingCache cache = new TestingCache(manager, store, "cache", 1000, new FakeReclaimer());
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 0.8);
        store.track(spill);

        assertThat(cache.getAllowedBytes()).isEqualTo(700);
        cache.setUsedBytes(700);
        assertThat(cache.getAllowedBytes()).isEqualTo(700);
        assertThat(spill.getAllowedBytes()).isEqualTo(700);
        spill.close();
        assertThat(cache.getAllowedBytes()).isEqualTo(900);
    }

    @Test
    void testForeignBytesRefreshLazilyAndBeforeDeny()
    {
        TestingDiskDevice store = new TestingDiskDevice(1000, 0);
        TestingTicker ticker = new TestingTicker();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> store, ticker);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);

        // bytes already on disk are reserved by the account that wrote them
        store.setForeign(400);
        assertThat(spill.reserve(400)).isCompletedWithValue(true);
        assertThat(spill.reserve(600)).isCompletedWithValue(true);
        assertThat(spill.getAllowedBytes()).isEqualTo(1000);

        // bytes nobody reserved are read only when stale
        store.setForeign(1000);
        spill.release(500);
        assertThat(spill.getAllowedBytes()).isEqualTo(1000);
        ticker.increment(1, SECONDS);
        assertThat(spill.getAllowedBytes()).isEqualTo(500);
        assertThat(spill.reserve(1)).isCompletedWithValue(false);

        // a deny reads the disk again first
        store.setForeign(500);
        assertThat(spill.reserve(400)).isCompletedWithValue(true);
        assertThat(spill.getReservedBytes()).isEqualTo(900);
    }

    @Test
    void testUnwrittenBytesDoNotHideForeignBytes()
    {
        TestingDiskDevice store = new TestingDiskDevice(1000, 600);
        TestingTicker ticker = new TestingTicker();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> store, ticker);
        DiskSpaceReservationAccount buffer = manager.createReservationAccount("buffer", DISK_A, 1.0);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);

        assertThat(buffer.reserve(400)).isCompletedWithValue(true);
        buffer.setUnwrittenBytes(400);
        assertThat(spill.getAllowedBytes()).isEqualTo(0);
        assertThat(spill.reserve(100)).isCompletedWithValue(false);

        // written bytes move from unwritten to used
        store.setForeign(900);
        buffer.setUnwrittenBytes(100);
        ticker.increment(1, SECONDS);
        assertThat(spill.reserve(100)).isCompletedWithValue(false);

        // foreign bytes that leave the disk are free again
        store.setForeign(800);
        assertThat(spill.reserve(100)).isCompletedWithValue(true);
        spill.setUnwrittenBytes(100);
        assertThat(spill.reserve(1)).isCompletedWithValue(false);
    }

    @Test
    void testFailedRefreshKeepsLastKnownSpace()
    {
        TestingDiskDevice store = new TestingDiskDevice(1000, 300);
        TestingTicker ticker = new TestingTicker();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> store, ticker);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        store.track(spill);

        store.setUnreadable(true);
        ticker.increment(1, SECONDS);
        assertThat(spill.getAllowedBytes()).isEqualTo(700);
        // the lower fraction of a new account applies without reading the disk
        manager.createReservationAccount("writer", DISK_A, 0.8);
        assertThat(spill.getAllowedBytes()).isEqualTo(500);

        store.setUnreadable(false);
        store.setForeign(100);
        ticker.increment(1, SECONDS);
        assertThat(spill.getAllowedBytes()).isEqualTo(700);
    }

    @Test
    void testCachesShareLeftoverAndBorrow()
    {
        TestingDiskDevice store = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(store);
        FakeReclaimer reclaimerA = new FakeReclaimer();
        FakeReclaimer reclaimerB = new FakeReclaimer();
        TestingCache cacheA = new TestingCache(manager, store, "a", 1000, reclaimerA);
        TestingCache cacheB = new TestingCache(manager, store, "b", 1000, reclaimerB);

        assertThat(cacheA.getAllowedBytes()).isEqualTo(500);
        cacheA.setUsedBytes(700);
        // both caches may grow by half of the free 300 bytes
        assertThat(cacheA.getAllowedBytes()).isEqualTo(850);
        // the cache under its share keeps its share as allowance
        assertThat(cacheB.getAllowedBytes()).isEqualTo(500);

        // the cache over its share shrinks when the other one grows into its share
        cacheB.setUsedBytes(400);
        assertThat(reclaimerA.requests).containsExactly(100L);
        assertThat(cacheA.getAllowedBytes()).isEqualTo(600);
        cacheA.setUsedBytes(600);
        reclaimerA.complete();

        cacheB.setUsedBytes(500);
        assertThat(reclaimerA.requests).containsExactly(100L, 100L);
        assertThat(reclaimerB.requests).isEmpty();
        assertThat(cacheA.getAllowedBytes()).isEqualTo(500);
        assertThat(cacheB.getAllowedBytes()).isEqualTo(500);
    }

    @Test
    void testCachesOverTheirShareShrinkToACommonLevel()
    {
        TestingDiskDevice store = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(store);
        FakeReclaimer reclaimerA = new FakeReclaimer();
        FakeReclaimer reclaimerB = new FakeReclaimer();
        TestingCache cacheA = new TestingCache(manager, store, "a", 1000, reclaimerA);
        TestingCache cacheB = new TestingCache(manager, store, "b", 1000, reclaimerB);

        cacheA.setUsedBytes(1000);
        cacheB.setUsedBytes(700);
        assertThat(reclaimerA.requests).containsExactly(500L);
        assertThat(reclaimerB.requests).containsExactly(200L);
    }

    @Test
    void testCacheAllowanceIsAtLeastItsShareOfWhatReservationsLeave()
    {
        TestingDiskDevice store = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(store);
        DiskSpaceReservationAccount account = manager.createReservationAccount("reservation", DISK_A, 1.0);
        store.track(account);
        TestingCache cacheA = new TestingCache(manager, store, "a", 1000, new FakeReclaimer());
        TestingCache cacheB = new TestingCache(manager, store, "b", 1000, new FakeReclaimer());

        assertThat(account.reserve(400)).isCompletedWithValue(true);
        cacheA.setUsedBytes(500);
        assertThat(cacheB.getAllowedBytes()).isEqualTo(300);
        assertThat(cacheA.getAllowedBytes()).isEqualTo(550);

        // a cache limit below the share caps the allowance
        TestingCache cacheC = new TestingCache(manager, store, "c", 100, new FakeReclaimer());
        assertThat(cacheC.getAllowedBytes()).isEqualTo(100);
        assertThat(cacheB.getAllowedBytes()).isEqualTo(200);
    }

    @Test
    void testReservationWaitsForCacheReclaim()
    {
        TestingDiskDevice store = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(store);
        FakeReclaimer reclaimer = new FakeReclaimer();
        TestingCache cache = new TestingCache(manager, store, "cache", 1000, reclaimer);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        store.track(spill);

        cache.setUsedBytes(900);
        assertThat(spill.getAllowedBytes()).isEqualTo(1000);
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
        assertThat(spill.getReservedBytes()).isEqualTo(500);
    }

    @Test
    void testPendingFailsWhenReclaimFreesNothing()
    {
        TestingDiskDevice store = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(store);
        FakeReclaimer reclaimer = new FakeReclaimer();
        TestingCache cache = new TestingCache(manager, store, "cache", 1000, reclaimer);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        store.track(spill);

        cache.setUsedBytes(900);
        CompletableFuture<Boolean> pending = spill.reserve(300);
        assertThat(cache.getAllowedBytes()).isEqualTo(700);
        reclaimer.complete();
        assertThat(pending).isCompletedWithValue(false);
        assertThat(spill.getReservedBytes()).isEqualTo(0);
        assertThat(cache.getAllowedBytes()).isEqualTo(1000);
    }

    @Test
    void testPendingFailsWhenReclaimerThrows()
    {
        TestingDiskDevice store = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(store);
        TestingCache throwing = new TestingCache(manager, store, "throwing", 1000, _ -> {
            throw new IllegalStateException("reclaim failed");
        });
        TestingCache failing = new TestingCache(manager, store, "failing", 1000, _ -> failedFuture(new IllegalStateException("reclaim failed")));
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        store.track(spill);

        throwing.setUsedBytes(450);
        failing.setUsedBytes(450);
        assertThat(spill.reserve(300)).isCompletedWithValue(false);
        assertThat(spill.getReservedBytes()).isEqualTo(0);
    }

    // a broken reclaimer does not stop later reclaims
    @Test
    void testReclaimContinuesAfterBrokenReclaimer()
    {
        TestingDiskDevice store = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(store);
        TestingCache throwing = new TestingCache(manager, store, "throwing", 1000, _ -> {
            throw new AssertionError("reclaim failed");
        });
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        store.track(spill);

        throwing.setUsedBytes(900);
        assertThat(spill.reserve(300)).isCompletedWithValue(false);
        throwing.close();

        TestingCache returningNull = new TestingCache(manager, store, "returning-null", 1000, _ -> null);
        returningNull.setUsedBytes(900);
        assertThat(spill.reserve(300)).isCompletedWithValue(false);
        returningNull.close();

        FakeReclaimer reclaimer = new FakeReclaimer();
        TestingCache cache = new TestingCache(manager, store, "cache", 1000, reclaimer);
        cache.setUsedBytes(900);
        CompletableFuture<Boolean> pending = spill.reserve(300);
        assertThat(reclaimer.requests).containsExactly(200L);
        cache.setUsedBytes(700);
        assertThat(pending).isCompletedWithValue(true);
    }

    @Test
    void testReservationJoiningFailedReclaimGetsItsOwnReclaim()
    {
        TestingDiskDevice store = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(store);
        FakeReclaimer reclaimer = new FakeReclaimer();
        TestingCache cache = new TestingCache(manager, store, "cache", 1000, reclaimer);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        DiskSpaceReservationAccount writer = manager.createReservationAccount("writer", DISK_A, 1.0);
        store.track(spill, writer);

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
        TestingDiskDevice store = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(store);
        FakeReclaimer reclaimer = new FakeReclaimer();
        TestingCache cache = new TestingCache(manager, store, "cache", 1000, reclaimer);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        DiskSpaceReservationAccount writer = manager.createReservationAccount("writer", DISK_A, 1.0);
        store.track(spill, writer);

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
    void testReclaimTimesOut()
    {
        TestingDiskDevice store = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> store, new StaleTicker(), new Duration(500, MILLISECONDS));
        FakeReclaimer reclaimer = new FakeReclaimer();
        TestingCache cache = new TestingCache(manager, store, "cache", 1000, reclaimer);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        store.track(spill);

        cache.setUsedBytes(900);
        CompletableFuture<Boolean> first = spill.reserve(300);
        CompletableFuture<Boolean> second = spill.reserve(200);
        cache.setUsedBytes(700);
        assertThat(first).isCompletedWithValue(true);
        assertThat(second).succeedsWithin(10, SECONDS).isEqualTo(false);
        assertThat(spill.getReservedBytes()).isEqualTo(300);
        assertThat(cache.getAllowedBytes()).isEqualTo(700);

        // the second reservation joined during the first reclaim and got a reclaim of its own
        assertThat(reclaimer.requests).containsExactly(200L, 200L);
        CompletableFuture<Boolean> third = spill.reserve(200);
        assertThat(reclaimer.requests).containsExactly(200L, 200L, 200L);
        cache.setUsedBytes(500);
        assertThat(third).isCompletedWithValue(true);
    }

    @Test
    void testReservationNeverWaitsForReservationsOrForeignBytes()
    {
        TestingDiskDevice store = new TestingDiskDevice(1000, 300);
        LocalDiskSpaceManager manager = manager(store);
        FakeReclaimer reclaimer = new FakeReclaimer();
        TestingCache cache = new TestingCache(manager, store, "cache", 1000, reclaimer);
        DiskSpaceReservationAccount buffer = manager.createReservationAccount("buffer", DISK_A, 1.0);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        store.track(buffer, spill);

        cache.setUsedBytes(200);
        assertThat(buffer.reserve(400)).isCompletedWithValue(true);
        assertThat(spill.reserve(400)).isCompletedWithValue(false);
        assertThat(reclaimer.requests).isEmpty();

        CompletableFuture<Boolean> pending = spill.reserve(300);
        assertThat(pending).isNotDone();
        assertThat(reclaimer.requests).containsExactly(200L);
    }

    @Test
    void testReclaimShrinksLargestCachesFirst()
    {
        TestingDiskDevice store = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(store);
        FakeReclaimer reclaimerA = new FakeReclaimer();
        FakeReclaimer reclaimerB = new FakeReclaimer();
        TestingCache cacheA = new TestingCache(manager, store, "a", 1000, reclaimerA);
        TestingCache cacheB = new TestingCache(manager, store, "b", 1000, reclaimerB);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        store.track(spill);

        cacheA.setUsedBytes(600);
        cacheB.setUsedBytes(300);
        CompletableFuture<Boolean> pending = spill.reserve(500);
        assertThat(pending).isNotDone();
        assertThat(reclaimerA.requests).containsExactly(350L);
        assertThat(reclaimerB.requests).containsExactly(50L);
        assertThat(cacheA.getAllowedBytes()).isEqualTo(250);
        assertThat(cacheB.getAllowedBytes()).isEqualTo(250);
    }

    @Test
    void testForeignBytesShrinkCachesOnTheNextRead()
    {
        TestingDiskDevice store = new TestingDiskDevice(1000, 0);
        TestingTicker ticker = new TestingTicker();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> store, ticker);
        FakeReclaimer reclaimer = new FakeReclaimer();
        TestingCache cache = new TestingCache(manager, store, "cache", 1000, reclaimer);

        cache.setUsedBytes(800);
        store.setForeign(400);
        ticker.increment(1, SECONDS);
        cache.setUsedBytes(800);
        assertThat(reclaimer.requests).containsExactly(200L);
        assertThat(cache.getAllowedBytes()).isEqualTo(600);
    }

    @Test
    void testCloseReleasesBytesAndFailsItsPending()
    {
        TestingDiskDevice store = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(store);
        FakeReclaimer reclaimer = new FakeReclaimer();
        TestingCache cache = new TestingCache(manager, store, "cache", 1000, reclaimer);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        DiskSpaceReservationAccount buffer = manager.createReservationAccount("buffer", DISK_A, 1.0);
        store.track(spill, buffer);

        cache.setUsedBytes(1000);
        CompletableFuture<Boolean> spillPending = spill.reserve(300);
        CompletableFuture<Boolean> bufferPending = buffer.reserve(300);

        spill.close();
        assertThat(spillPending).isCompletedWithValue(false);
        assertThat(bufferPending).isNotDone();

        cache.close();
        assertThat(bufferPending).isCompletedWithValue(true);
        assertThat(buffer.getAllowedBytes()).isEqualTo(1000);
        assertThatThrownBy(() -> spill.reserve(1)).hasMessageContaining("closed");
    }

    @Test
    void testCacheBytesAreNotForeign()
    {
        TestingDiskDevice store = new TestingDiskDevice(1000, 400);
        LocalDiskSpaceManager manager = manager(store);
        TestingCache cache = new TestingCache(manager, store, "cache", 1000, new FakeReclaimer());

        assertThat(cache.getAllowedBytes()).isEqualTo(600);
        store.setForeign(0);
        cache.setUsedBytes(400);
        assertThat(cache.getAllowedBytes()).isEqualTo(1000);
    }

    @Test
    void testCacheGrowthReclaimsTheOverrun()
    {
        TestingDiskDevice store = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(store);
        FakeReclaimer firstReclaimer = new FakeReclaimer();
        TestingCache first = new TestingCache(manager, store, "first", 1000, firstReclaimer);
        TestingCache second = new TestingCache(manager, store, "second", 1000, new FakeReclaimer());

        first.setUsedBytes(800);
        store.setForeign(50);
        second.setUsedBytes(300);
        assertThat(firstReclaimer.requests).containsExactly(150L);
    }

    @Test
    void testReleaseAfterCloseIsIgnored()
    {
        TestingDiskDevice store = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(store);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        DiskSpaceReservationAccount buffer = manager.createReservationAccount("buffer", DISK_A, 1.0);
        store.track(spill, buffer);

        assertThat(spill.reserve(300)).isCompletedWithValue(true);
        spill.close();
        spill.release(300);
        assertThat(spill.getReservedBytes()).isEqualTo(0);
        assertThat(buffer.getAllowedBytes()).isEqualTo(1000);
    }

    @Test
    void testBudgetFollowsDiskSize()
    {
        TestingDiskDevice store = new TestingDiskDevice(1000, 0);
        TestingTicker ticker = new TestingTicker();
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(_ -> store, ticker);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        store.track(spill);

        assertThat(spill.getAllowedBytes()).isEqualTo(1000);
        store.setTotal(2000);
        ticker.increment(1, SECONDS);
        assertThat(spill.getAllowedBytes()).isEqualTo(2000);
    }

    @Test
    void testReclaimProgressIsMeasuredOnAskedCaches()
    {
        TestingDiskDevice store = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(store);
        FakeReclaimer reclaimerA = new FakeReclaimer();
        FakeReclaimer reclaimerB = new FakeReclaimer();
        TestingCache cacheA = new TestingCache(manager, store, "cache-a", 1000, reclaimerA);
        TestingCache cacheB = new TestingCache(manager, store, "cache-b", 1000, reclaimerB);
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        store.track(spill);

        cacheA.setUsedBytes(900);
        CompletableFuture<Boolean> pending = spill.reserve(300);
        assertThat(reclaimerA.requests).containsExactly(200L);

        // the other cache grows by what the asked cache frees
        cacheB.setUsedBytes(200);
        cacheA.setUsedBytes(700);
        reclaimerA.complete();
        assertThat(pending).isNotDone();
        assertThat(reclaimerA.requests).containsExactly(200L, 200L);
        assertThat(reclaimerB.requests).isEmpty();

        cacheA.setUsedBytes(500);
        assertThat(pending).isCompletedWithValue(true);
    }

    @Test
    void testFailedCacheReclaimHandsOverToWaitingReservation()
    {
        TestingDiskDevice store = new TestingDiskDevice(1000, 0);
        LocalDiskSpaceManager manager = manager(store);
        FakeReclaimer reclaimerA = new FakeReclaimer();
        TestingCache cacheA = new TestingCache(manager, store, "cache-a", 1000, reclaimerA);
        TestingCache cacheB = new TestingCache(manager, store, "cache-b", 1000, new FakeReclaimer());
        DiskSpaceReservationAccount spill = manager.createReservationAccount("spill", DISK_A, 1.0);
        store.track(spill);

        cacheA.setUsedBytes(1000);
        cacheB.setUsedBytes(100);
        assertThat(reclaimerA.requests).containsExactly(100L);

        // the reclaim for the cache ends without freeing anything
        CompletableFuture<Boolean> pending = spill.reserve(200);
        reclaimerA.complete();
        assertThat(pending).isNotDone();
        assertThat(reclaimerA.requests).containsExactly(100L, 300L);

        cacheA.setUsedBytes(700);
        assertThat(pending).isCompletedWithValue(true);
    }

    @Test
    void testDevicesAreIndependent()
    {
        TestingDiskDevice storeA = new TestingDiskDevice(1000, 0);
        TestingDiskDevice storeB = new TestingDiskDevice(500, 0);
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(ImmutableMap.of(DISK_A, storeA, DISK_B, storeB)::get, new TestingTicker());
        DiskSpaceReservationAccount spillA = manager.createReservationAccount("spill", DISK_A, 1.0);
        DiskSpaceReservationAccount spillB = manager.createReservationAccount("spill", DISK_B, 1.0);
        storeA.track(spillA);
        storeB.track(spillB);

        assertThat(spillA.reserve(1000)).isCompletedWithValue(true);
        assertThat(spillB.getAllowedBytes()).isEqualTo(500);
        assertThat(spillB.reserve(500)).isCompletedWithValue(true);
    }

    @Test
    void testMountsOfOneDeviceShareBudget()
    {
        TestingDiskDevice mountA = new TestingDiskDevice("device", 1000, 0);
        TestingDiskDevice mountB = new TestingDiskDevice("device", 1000, 0);
        LocalDiskSpaceManager manager = new LocalDiskSpaceManager(ImmutableMap.of(DISK_A, mountA, DISK_B, mountB)::get, new StaleTicker());
        FakeReclaimer reclaimer = new FakeReclaimer();
        TestingCache cache = new TestingCache(manager, mountA, "cache", 1000, reclaimer);
        DiskSpaceReservationAccount account = manager.createReservationAccount("reservation", DISK_B, 1.0);
        mountA.track(account);
        mountB.track(cache::getUsedBytes);
        mountB.track(account);

        cache.setUsedBytes(1000);
        assertThat(account.getAllowedBytes()).isEqualTo(1000);
        CompletableFuture<Boolean> pending = account.reserve(300);
        assertThat(pending).isNotDone();
        assertThat(reclaimer.requests).containsExactly(300L);

        cache.setUsedBytes(700);
        assertThat(pending).isCompletedWithValue(true);
    }

    private static LocalDiskSpaceManager manager(TestingDiskDevice store)
    {
        return new LocalDiskSpaceManager(_ -> store, new StaleTicker());
    }

    /**
     * Ticker that makes every read of the device stale.
     */
    private static final class StaleTicker
            extends Ticker
    {
        private long nanos;

        @Override
        public long read()
        {
            nanos += SECONDS.toNanos(1);
            return nanos;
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
            implements ReclaimableDiskSpace
    {
        private final Reclaimer reclaimer;
        private final DiskSpaceCacheAccount account;
        private long usedBytes;

        public TestingCache(LocalDiskSpaceManager manager, TestingDiskDevice store, String name, long maxBytes, Reclaimer reclaimer)
        {
            this.reclaimer = reclaimer;
            store.track(this::getUsedBytes);
            account = manager.createCacheAccount(name, DISK_A, maxBytes, 1.0, this);
        }

        @Override
        public long getUsedBytes()
        {
            return usedBytes;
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

        public long getAllowedBytes()
        {
            return account.getAllowedBytes();
        }

        public void close()
        {
            usedBytes = 0;
            account.close();
        }
    }

    private static final class FakeReclaimer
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
