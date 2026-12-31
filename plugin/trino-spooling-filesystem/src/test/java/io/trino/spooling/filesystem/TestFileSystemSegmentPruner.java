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
package io.trino.spooling.filesystem;

import io.trino.filesystem.FileEntry;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.memory.MemoryFileSystem;
import io.trino.spi.QueryId;
import io.trino.spi.spool.SpoolingContext;
import io.trino.spooling.filesystem.AbstractFileSystemSegmentPrunerTest.PrunerFixture;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

class TestFileSystemSegmentPruner
{
    private static final Location ROOT = Location.of("memory:///pruner/");
    private static final Instant FIXED_NOW = Instant.parse("2026-01-01T00:00:00Z");

    @Test
    void testUnorderedListingDetectedAndSubsequentOrderedRunRestoresEarlyTermination()
            throws Exception
    {
        FileSystemLayout layout = new SimpleFileSystemLayout();
        SpoolingContext context = new SpoolingContext("json", QueryId.valueOf("q_order"), 0, 0);
        Random random = new Random(7);

        Location expired2 = layout.location(ROOT, FileSystemSpooledSegmentHandle.random(random, "node1", context, FIXED_NOW.minusSeconds(10)));
        Location expired1 = layout.location(ROOT, FileSystemSpooledSegmentHandle.random(random, "node1", context, FIXED_NOW.minusSeconds(20)));
        Location live = layout.location(ROOT, FileSystemSpooledSegmentHandle.random(random, "node1", context, FIXED_NOW.plusSeconds(60)));
        Location expired0 = layout.location(ROOT, FileSystemSpooledSegmentHandle.random(random, "node1", context, FIXED_NOW.minusSeconds(30)));

        List<Location> orderedListing = new ArrayList<>();
        Location orderedExpired = layout.location(ROOT, FileSystemSpooledSegmentHandle.random(random, "node1", context, FIXED_NOW.minusSeconds(5)));
        orderedListing.add(orderedExpired);
        for (int i = 1; i <= 50; i++) {
            orderedListing.add(layout.location(ROOT, FileSystemSpooledSegmentHandle.random(random, "node1", context, FIXED_NOW.plusSeconds(i * 10L))));
        }

        AtomicReference<List<Location>> currentListing = new AtomicReference<>(List.of(expired2, expired1, live, expired0));
        AtomicInteger itemsRead = new AtomicInteger();
        Set<Location> deleted = ConcurrentHashMap.newKeySet();

        MemoryFileSystem fileSystem = new MemoryFileSystem()
        {
            @Override
            public FileIterator listFiles(Location location)
            {
                var iterator = currentListing.get().iterator();
                return new FileIterator()
                {
                    @Override
                    public boolean hasNext()
                    {
                        return iterator.hasNext();
                    }

                    @Override
                    public FileEntry next()
                    {
                        itemsRead.incrementAndGet();
                        return new FileEntry(iterator.next(), 1, Instant.EPOCH, Optional.empty());
                    }
                };
            }

            @Override
            public void deleteFiles(Collection<Location> locations)
            {
                deleted.addAll(locations);
            }
        };

        FileSystemSpoolingConfig config = new FileSystemSpoolingConfig()
                .setLocation(ROOT.toString())
                .setPruningBatchSize(10)
                .setPruningThreads(2);

        try (PrunerFixture fixture = PrunerFixture.create(config, fileSystem, layout)) {
            FileSystemSegmentPruner pruner = fixture.pruner();
            // Run 1: unordered listing must detect out-of-order entries and prune expired0 after live
            long firstRunPruned = pruner.pruneExpiredBefore(FIXED_NOW);
            assertThat(firstRunPruned).isEqualTo(3);
            assertThat(deleted).containsExactlyInAnyOrder(expired2, expired1, expired0);
            assertThat(itemsRead.get()).isEqualTo(4);

            // Run 2: subsequent ordered listing on the SAME pruner instance must restore early termination
            deleted.clear();
            itemsRead.set(0);
            currentListing.set(orderedListing);

            long secondRunPruned = pruner.pruneExpiredBefore(FIXED_NOW);
            assertThat(secondRunPruned).isEqualTo(1);
            assertThat(deleted).containsExactly(orderedExpired);
            // Only read orderedExpired + first live segment before stopping early
            assertThat(itemsRead.get()).isEqualTo(2);
        }
    }

    @Test
    void testParallelPartitionPruningAndPipelinedDeletes()
            throws Exception
    {
        FileSystemLayout layout = new PartitionedFileSystemLayout(new PartitionedLayoutConfig().setPartitions(32));
        int expectedSearchPaths = layout.searchPaths(ROOT).size();
        int pruningThreads = 8;

        AtomicInteger activeListings = new AtomicInteger();
        AtomicInteger maxConcurrentListings = new AtomicInteger();
        AtomicInteger activeDeletes = new AtomicInteger();
        AtomicInteger maxConcurrentDeletes = new AtomicInteger();
        AtomicInteger listCalls = new AtomicInteger();
        AtomicInteger deleteCalls = new AtomicInteger();
        CountDownLatch listingOverlap = new CountDownLatch(2);
        CountDownLatch firstDeleteStarted = new CountDownLatch(1);
        CountDownLatch listingContinuedWhileDeleteBlocked = new CountDownLatch(1);
        CountDownLatch releaseDeletes = new CountDownLatch(1);
        ConcurrentHashMap<Location, CountDownLatch> deleteBlockedForPartition = new ConcurrentHashMap<>();
        ConcurrentHashMap<Location, AtomicInteger> entriesReadPerPartition = new ConcurrentHashMap<>();
        int batchSize = 10;

        MemoryFileSystem fileSystem = new MemoryFileSystem()
        {
            @Override
            public FileIterator listFiles(Location location)
                    throws IOException
            {
                if (location.equals(ROOT)) {
                    return super.listFiles(location);
                }
                listCalls.incrementAndGet();
                int active = activeListings.incrementAndGet();
                maxConcurrentListings.accumulateAndGet(active, Math::max);
                listingOverlap.countDown();
                try {
                    listingOverlap.await(5, SECONDS);
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted", e);
                }
                finally {
                    activeListings.decrementAndGet();
                }
                FileIterator delegate = super.listFiles(location);
                return new FileIterator()
                {
                    @Override
                    public boolean hasNext()
                            throws IOException
                    {
                        return delegate.hasNext();
                    }

                    @Override
                    public FileEntry next()
                            throws IOException
                    {
                        FileEntry entry = delegate.next();
                        int index = entriesReadPerPartition.computeIfAbsent(location, _ -> new AtomicInteger()).incrementAndGet();
                        if (index == batchSize + 1) {
                            // Wait until this partition's first delete batch is blocked in deleteFiles() to prove listing advances before delete finishes
                            try {
                                if (deleteBlockedForPartition.computeIfAbsent(location, _ -> new CountDownLatch(1)).await(5, SECONDS)
                                        && releaseDeletes.getCount() > 0) {
                                    listingContinuedWhileDeleteBlocked.countDown();
                                }
                            }
                            catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new IOException("Interrupted", e);
                            }
                        }
                        return entry;
                    }
                };
            }

            @Override
            public void deleteFiles(Collection<Location> locations)
                    throws IOException
            {
                deleteCalls.incrementAndGet();
                int active = activeDeletes.incrementAndGet();
                maxConcurrentDeletes.accumulateAndGet(active, Math::max);
                for (Location location : locations) {
                    deleteBlockedForPartition.computeIfAbsent(location.parentDirectory(), _ -> new CountDownLatch(1)).countDown();
                }
                firstDeleteStarted.countDown();
                try {
                    if (!releaseDeletes.await(5, SECONDS)) {
                        throw new IOException("Timed out waiting to release deletes");
                    }
                    super.deleteFiles(locations);
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted", e);
                }
                finally {
                    activeDeletes.decrementAndGet();
                }
            }
        };

        SpoolingContext context = new SpoolingContext("json", QueryId.valueOf("q_parallel"), 0, 0);
        Random random = new Random(42);
        int expiredCount = 1_500;
        int liveCount = 200;

        for (int i = 0; i < expiredCount; i++) {
            writeSegment(fileSystem, layout, random, context, FIXED_NOW.minusSeconds(10 + (i % 60)), "e");
        }
        for (int i = 0; i < liveCount; i++) {
            writeSegment(fileSystem, layout, random, context, FIXED_NOW.plusSeconds(60 + (i % 60)), "l");
        }

        FileSystemSpoolingConfig config = new FileSystemSpoolingConfig()
                .setLocation(ROOT.toString())
                .setPruningBatchSize(batchSize)
                .setPruningThreads(pruningThreads);

        try (PrunerFixture fixture = PrunerFixture.create(config, fileSystem, layout);
                ExecutorService runner = Executors.newSingleThreadExecutor()) {
            try {
                Future<Long> pruneFuture = runner.submit(() -> fixture.pruner().pruneExpiredBefore(FIXED_NOW));
                // Prove pipelining: the same partition continues listing while its delete batch is blocked
                assertThat(firstDeleteStarted.await(5, SECONDS)).isTrue();
                assertThat(listingContinuedWhileDeleteBlocked.await(5, SECONDS)).isTrue();
                releaseDeletes.countDown();

                long pruned = pruneFuture.get(5, SECONDS);
                assertThat(pruned).isEqualTo(expiredCount);
                assertThat(listCalls.get()).isEqualTo(expectedSearchPaths);
                assertThat(maxConcurrentListings.get()).isBetween(2, pruningThreads);
                assertThat(maxConcurrentDeletes.get()).isBetween(1, pruningThreads);
                assertThat(deleteCalls.get()).isGreaterThan(0);
                assertThat(countSegments(fileSystem, ROOT)).isEqualTo(liveCount);
            }
            finally {
                releaseDeletes.countDown();
            }
        }
    }

    @Test
    void testDeleteFailureInOnePartitionDoesNotAbortOtherPartitions()
            throws Exception
    {
        FileSystemLayout layout = new PartitionedFileSystemLayout(new PartitionedLayoutConfig().setPartitions(7));
        Location failingPrefix = ROOT.appendPath("000-spooled");
        AtomicInteger failingPartitionAttempts = new AtomicInteger();
        MemoryFileSystem fileSystem = new MemoryFileSystem()
        {
            @Override
            public void deleteFiles(Collection<Location> locations)
                    throws IOException
            {
                if (locations.stream().anyMatch(location -> location.parentDirectory().equals(failingPrefix))) {
                    failingPartitionAttempts.incrementAndGet();
                    throw new IOException("Simulated partition delete error");
                }
                super.deleteFiles(locations);
            }
        };

        SpoolingContext context = new SpoolingContext("json", QueryId.valueOf("q_error"), 0, 0);
        Random random = new Random(99);
        int expectedInFailing = 0;
        int expectedInHealthy = 0;
        for (int i = 0; i < 70; i++) {
            Location location = writeSegment(fileSystem, layout, random, context, FIXED_NOW.minusSeconds(10), "x");
            if (location.parentDirectory().equals(failingPrefix)) {
                expectedInFailing++;
            }
            else {
                expectedInHealthy++;
            }
        }
        assertThat(expectedInFailing).isGreaterThan(0);
        assertThat(expectedInHealthy).isGreaterThan(0);

        FileSystemSpoolingConfig config = new FileSystemSpoolingConfig()
                .setLocation(ROOT.toString())
                .setPruningBatchSize(100)
                .setPruningThreads(4);

        try (PrunerFixture fixture = PrunerFixture.create(config, fileSystem, layout)) {
            long pruned = fixture.pruner().pruneExpiredBefore(FIXED_NOW);
            assertThat(pruned).isEqualTo(expectedInHealthy);
            assertThat(failingPartitionAttempts.get()).isEqualTo(1);
            assertThat(countSegments(fileSystem, ROOT)).isEqualTo(expectedInFailing);
        }
    }

    private static Location writeSegment(
            MemoryFileSystem fileSystem,
            FileSystemLayout layout,
            Random random,
            SpoolingContext context,
            Instant expiration,
            String payload)
            throws IOException
    {
        Location location = layout.location(ROOT, FileSystemSpooledSegmentHandle.random(random, "node1", context, expiration));
        try (OutputStream out = fileSystem.newOutputFile(location).create()) {
            out.write(payload.getBytes(UTF_8));
        }
        return location;
    }

    private static int countSegments(MemoryFileSystem fileSystem, Location root)
            throws IOException
    {
        int count = 0;
        FileIterator iterator = fileSystem.listFiles(root);
        while (iterator.hasNext()) {
            iterator.next();
            count++;
        }
        return count;
    }
}
