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
package io.trino.execution.v2.spill;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.testing.TestingTicker;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.disk.DiskDevice;
import io.trino.disk.LocalDiskSpaceManager;
import io.trino.disk.TestingDiskDevice;
import io.trino.spiller.NodeSpillConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledExecutorService;

import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.trino.execution.v2.spill.DiskTier.MULTI_CONSUMER_BUFFER;
import static io.trino.execution.v2.spill.DiskTier.SPILL_HOT;
import static io.trino.execution.v2.spill.ReclaimUrgency.EMERGENCY;
import static io.trino.execution.v2.spill.ReclaimUrgency.EVICT;
import static io.trino.execution.v2.spill.ReclaimUrgency.ROUTINE;
import static io.trino.spi.StandardErrorCode.OUT_OF_SPILL_SPACE;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.lang.Math.min;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

@Timeout(30)
final class TestNodeDiskManager
{
    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-disk-manager-%s"));
    private final TestingTicker ticker = new TestingTicker();
    private volatile long headroomBytes = Long.MAX_VALUE;
    // Evicts above 800 bytes down to 600, prepares above 650, and is in an emergency above 900.
    private final NodeDiskManager manager = createManager();

    @AfterEach
    void tearDown()
    {
        manager.stop();
        executor.shutdownNow();
    }

    @Test
    void testAsksEachTierOnlyForWhatLowerTiersCouldNotFree()
    {
        TestingConsumer spill = register(SPILL_HOT, 550);
        TestingConsumer buffer = register(MULTI_CONSUMER_BUFFER, 200);
        TestingConsumer otherBuffer = register(MULTI_CONSUMER_BUFFER, 100);

        // The buffers cover the 250 bytes to free.
        manager.reconcile();
        assertThat(buffer.reclaims).containsExactly(new Reclaim(250, EVICT));
        assertThat(otherBuffer.reclaims).containsExactly(new Reclaim(50, EVICT));
        assertThat(spill.reclaims).isEmpty();

        // The next consumers also make up for one that fails.
        buffer.usedBytes = 250;
        buffer.onReclaim = () -> {
            throw new IllegalStateException("Failed to reclaim");
        };
        manager.reconcile();
        assertThat(otherBuffer.reclaims.getLast()).isEqualTo(new Reclaim(250, EVICT));
        assertThat(spill.reclaims).containsExactly(new Reclaim(200, EVICT));
    }

    @Test
    void testEvictionContinuesToLowWatermark()
    {
        TestingConsumer spill = register(SPILL_HOT, 700);
        manager.reconcile();
        assertThat(spill.reclaims).containsExactly(new Reclaim(50, ROUTINE));

        // Only part of the data can go at first.
        spill.usedBytes = 810;
        spill.pinnedBytes = 700;
        manager.reconcile();
        assertThat(spill.reclaims.getLast()).isEqualTo(new Reclaim(210, EVICT));
        assertThat(spill.usedBytes).isEqualTo(700);

        // Below the high watermark, eviction still runs down to the low one.
        spill.pinnedBytes = 0;
        manager.reconcile();
        assertThat(spill.reclaims.getLast()).isEqualTo(new Reclaim(100, EVICT));
        assertThat(spill.usedBytes).isEqualTo(600);

        // Once there, nothing happens until usage passes the routine watermark again.
        manager.reconcile();
        spill.usedBytes = 640;
        manager.reconcile();
        assertThat(spill.reclaims).hasSize(3);

        spill.usedBytes = 910;
        manager.reconcile();
        assertThat(spill.reclaims.getLast()).isEqualTo(new Reclaim(310, EMERGENCY));
    }

    @Test
    void testCountsBytesAlreadyBeingReclaimed()
    {
        TestingConsumer spill = register(SPILL_HOT, 850);
        spill.reclaimsInBackground = true;
        manager.reconcile();
        assertThat(spill.reclaims).containsExactly(new Reclaim(250, EVICT));

        // The space is still used, but enough of it is on its way out.
        TestingConsumer buffer = register(MULTI_CONSUMER_BUFFER, 0);
        manager.reconcile();
        assertThat(spill.reclaims).hasSize(1);

        // Growth is reclaimed on top, from the lower tier first.
        buffer.usedBytes = 30;
        spill.usedBytes += 10;
        manager.reconcile();
        assertThat(buffer.reclaims).containsExactly(new Reclaim(40, EVICT));
        assertThat(spill.reclaims.getLast()).isEqualTo(new Reclaim(10, EVICT));

        // When the background work fails, its bytes are asked for again.
        spill.reclaimingBytes = 0;
        manager.reconcile();
        assertThat(spill.reclaims.getLast()).isEqualTo(new Reclaim(260, EVICT));
    }

    @Test
    void testGrowthStartsOnePassAtATime()
            throws Exception
    {
        TestingConsumer spill = register(SPILL_HOT, 850);
        CountDownLatch reclaimStarted = new CountDownLatch(1);
        CountDownLatch reclaimReleased = new CountDownLatch(1);
        spill.onReclaim = () -> {
            reclaimStarted.countDown();
            awaitUninterruptibly(reclaimReleased);
            // A consumer may call back in the middle of a pass.
            manager.usageIncreased();
        };

        try {
            manager.usageIncreased();
            assertThat(reclaimStarted.await(10, SECONDS)).isTrue();

            // A pass does not hold up drivers.
            assertThat(manager.admitLocalSpill()).isTrue();

            // Neither the timer nor more growth starts a second pass meanwhile.
            ticker.increment(100, MILLISECONDS);
            manager.reconcile();
            manager.usageIncreased();
        }
        finally {
            reclaimReleased.countDown();
        }
        // The executor has one thread, so any other pass would have run before this.
        executor.submit(() -> {}).get(10, SECONDS);
        assertThat(spill.reclaims).containsExactly(new Reclaim(250, EVICT));

        // The next growth starts the next pass.
        spill.onReclaim = () -> {};
        spill.usedBytes = 850;
        manager.usageIncreased();
        executor.submit(() -> {}).get(10, SECONDS);
        assertThat(spill.reclaims).hasSize(2);

        // Growth is only looked at every 25 ms.
        spill.usedBytes = 850;
        ticker.increment(24, MILLISECONDS);
        manager.usageIncreased();
        executor.submit(() -> {}).get(10, SECONDS);
        assertThat(spill.reclaims).hasSize(2);
        ticker.increment(1, MILLISECONDS);
        manager.usageIncreased();
        executor.submit(() -> {}).get(10, SECONDS);
        assertThat(spill.reclaims).hasSize(3);
    }

    @Test
    void testTimerReclaimsWhenOtherDataFillsDisk()
            throws Exception
    {
        TestingConsumer spill = register(SPILL_HOT, 500);
        headroomBytes = 500;
        manager.reconcile();
        assertThat(spill.reclaims).isEmpty();
        assertThat(manager.admitLocalSpill()).isTrue();

        CountDownLatch reclaimStarted = new CountDownLatch(1);
        CountDownLatch reclaimReleased = new CountDownLatch(1);
        spill.onReclaim = () -> {
            reclaimStarted.countDown();
            awaitUninterruptibly(reclaimReleased);
        };
        headroomBytes = 0;
        manager.start();
        try {
            assertThat(reclaimStarted.await(10, SECONDS)).isTrue();
            assertThat(manager.admitLocalSpill()).isFalse();
            // What the spill frees is free on the disk.
            headroomBytes = 200;
        }
        finally {
            reclaimReleased.countDown();
        }
        executor.submit(manager::reconcile).get(10, SECONDS);
        assertThat(spill.reclaims).containsExactly(new Reclaim(200, EMERGENCY));
        assertThat(manager.admitLocalSpill()).isTrue();
    }

    @Test
    void testStartsOnFullDisk()
    {
        headroomBytes = 0;
        NodeDiskManager onFullDisk = createManager();
        assertThat(onFullDisk.admitLocalSpill()).isFalse();
        headroomBytes = 1;
        onFullDisk.start();
        try {
            // The timer finds the space.
            assertEventually(new Duration(10, SECONDS), () -> assertThat(onFullDisk.admitLocalSpill()).isTrue());
        }
        finally {
            onFullDisk.stop();
        }
    }

    @Test
    void testBudgetCountsEachDiskOnce(@TempDir Path directory)
    {
        Path first = directory.resolve("missing").resolve("first");
        Path second = directory.resolve("second");
        Path other = directory.resolve("other");
        // Half of each disk may be in use.
        TestingDiskDevice shared = new TestingDiskDevice(20_000);
        TestingDiskDevice small = new TestingDiskDevice(4_000);
        DiskDevice.Resolver resolver = path -> path.equals(other) ? small : shared;
        LocalDiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(resolver, ticker);
        try (SpillDisks disks = new SpillDisks(diskSpaceManager, resolver, ImmutableList.of(first, second, other, first), 0.5, DataSize.ofBytes(Long.MAX_VALUE))) {
            assertThat(disks.headroomBytes()).isEqualTo(12_000);

            TestingConsumer spill = new TestingConsumer(SPILL_HOT, 0);
            NodeDiskManager limitedByDisks = new NodeDiskManager(executor, disks, new NodeSpillConfig().setMaxSpillPerNode(DataSize.ofBytes(Long.MAX_VALUE)));
            limitedByDisks.register(spill);
            spill.usedBytes = 10_000;
            assertThat(limitedByDisks.admitLocalSpill()).isTrue();
            spill.usedBytes = 11_000;
            assertThat(limitedByDisks.admitLocalSpill()).isFalse();
            NodeDiskManager limitedByConfig = new NodeDiskManager(executor, disks, new NodeSpillConfig().setMaxSpillPerNode(DataSize.ofBytes(1000)));
            limitedByConfig.register(spill);
            spill.usedBytes = 900;
            assertThat(limitedByConfig.admitLocalSpill()).isTrue();
            spill.usedBytes = 901;
            assertThat(limitedByConfig.admitLocalSpill()).isFalse();
        }
    }

    @Test
    void testFilesGoToDisksWithRoom(@TempDir Path directory)
            throws Exception
    {
        Path first = directory.resolve("first");
        Path second = directory.resolve("second");
        Path other = directory.resolve("other");
        TestingDiskDevice shared = new TestingDiskDevice(1000);
        TestingDiskDevice small = new TestingDiskDevice(200);
        DiskDevice.Resolver resolver = path -> path.equals(other) ? small : shared;
        LocalDiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(resolver, ticker);
        try (SpillDisks disks = new SpillDisks(diskSpaceManager, resolver, ImmutableList.of(first, second, other), 1.0, DataSize.ofBytes(Long.MAX_VALUE))) {
            // Paths take turns, but a disk with much less room than the other gets no files yet.
            assertThat(ImmutableList.of(disks.nextPath(), disks.nextPath(), disks.nextPath())).containsExactly(first, second, first);

            // It has enough room when the node may not spill more than that.
            try (SpillDisks limited = new SpillDisks(diskSpaceManager, resolver, ImmutableList.of(first, other), 1.0, DataSize.ofBytes(200))) {
                assertThat(ImmutableList.of(limited.nextPath(), limited.nextPath(), limited.nextPath())).containsExactly(first, other, first);
            }

            // A disk with only a few bytes left still gets files when no other has any.
            shared.setForeign(1000);
            small.setForeign(199);
            ticker.increment(1, SECONDS);
            assertThat(ImmutableList.of(disks.nextPath(), disks.nextPath())).containsExactly(other, other);
            small.setForeign(200);
            ticker.increment(1, SECONDS);
            assertTrinoExceptionThrownBy(disks::nextPath).hasErrorCode(OUT_OF_SPILL_SPACE);

            // When the disk with the most room cannot be used, the other one gets the files.
            shared.setForeign(0);
            small.setForeign(0);
            ticker.increment(1, SECONDS);
            Files.delete(first);
            Files.delete(second);
            assertThat(disks.nextPath()).isEqualTo(other);
        }

        // That does not send files to a disk that is nearly full.
        Path broken = directory.resolve("broken");
        Path nearlyFull = directory.resolve("nearlyFull");
        Path usable = directory.resolve("usable");
        Map<Path, DiskDevice> devices = ImmutableMap.of(
                broken, new TestingDiskDevice(DataSize.of(500, GIGABYTE).toBytes()),
                nearlyFull, new TestingDiskDevice(1000),
                usable, new TestingDiskDevice(DataSize.of(40, GIGABYTE).toBytes()));
        try (SpillDisks disks = new SpillDisks(new LocalDiskSpaceManager(devices::get, ticker), devices::get, ImmutableList.of(broken, nearlyFull, usable), 1.0, DataSize.ofBytes(Long.MAX_VALUE))) {
            Files.delete(broken);
            assertThat(ImmutableList.of(disks.nextPath(), disks.nextPath())).containsExactly(usable, usable);
        }
    }

    private NodeDiskManager createManager()
    {
        return new NodeDiskManager(executor, ticker, 1000, () -> headroomBytes);
    }

    private TestingConsumer register(DiskTier tier, long usedBytes)
    {
        TestingConsumer consumer = new TestingConsumer(tier, usedBytes);
        manager.register(consumer);
        return consumer;
    }

    private record Reclaim(long targetBytes, ReclaimUrgency urgency) {}

    private static final class TestingConsumer
            implements DiskConsumer
    {
        private final DiskTier tier;
        private final List<Reclaim> reclaims = new ArrayList<>();
        private volatile long usedBytes;
        private volatile Runnable onReclaim = () -> {};
        private long pinnedBytes;
        private long reclaimingBytes;
        private boolean reclaimsInBackground;

        private TestingConsumer(DiskTier tier, long usedBytes)
        {
            this.tier = tier;
            this.usedBytes = usedBytes;
        }

        @Override
        public DiskTier tier()
        {
            return tier;
        }

        @Override
        public long usedBytes()
        {
            return usedBytes;
        }

        @Override
        public long reclaimingBytes(ReclaimUrgency urgency)
        {
            return reclaimingBytes;
        }

        @Override
        public long reclaim(long targetBytes, ReclaimUrgency urgency)
        {
            reclaims.add(new Reclaim(targetBytes, urgency));
            onReclaim.run();
            long reclaimedBytes = min(targetBytes, usedBytes - pinnedBytes - reclaimingBytes);
            if (reclaimsInBackground) {
                reclaimingBytes += reclaimedBytes;
            }
            else {
                usedBytes -= reclaimedBytes;
            }
            return reclaimedBytes;
        }
    }
}
