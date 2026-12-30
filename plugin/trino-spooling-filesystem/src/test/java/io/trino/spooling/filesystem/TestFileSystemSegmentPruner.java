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
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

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
                .setPruningBatchSize(10);

        try (ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor()) {
            FileSystemSegmentPruner pruner = new FileSystemSegmentPruner(config, _ -> fileSystem, layout, scheduler);
            try {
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
            finally {
                pruner.shutdown();
            }
        }
    }
}
