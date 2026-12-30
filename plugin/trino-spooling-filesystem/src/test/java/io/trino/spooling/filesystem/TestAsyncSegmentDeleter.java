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

import io.trino.filesystem.Location;
import io.trino.filesystem.memory.MemoryFileSystem;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

class TestAsyncSegmentDeleter
{
    private static final Location ROOT = Location.of("memory:///segments/");

    @Test
    void testBatchesDeletesUnderLoad()
            throws Exception
    {
        CountDownLatch firstBatchStarted = new CountDownLatch(1);
        CountDownLatch releaseFirstBatch = new CountDownLatch(1);
        List<Integer> batchSizes = new CopyOnWriteArrayList<>();
        MemoryFileSystem fileSystem = new MemoryFileSystem()
        {
            @Override
            public void deleteFiles(Collection<Location> locations)
                    throws IOException
            {
                batchSizes.add(locations.size());
                if (firstBatchStarted.getCount() > 0) {
                    firstBatchStarted.countDown();
                    await(releaseFirstBatch);
                }
                super.deleteFiles(locations);
            }
        };

        AsyncSegmentDeleter deleter = new AsyncSegmentDeleter(fileSystem, 100, 1000, 1);
        try {
            int segmentCount = 250;
            List<Location> locations = writeSegments(fileSystem, "batch", segmentCount);
            deleter.start();

            // Trigger first delete so subsequent enqueues accumulate in the queue
            deleter.enqueue(locations.getFirst());
            assertThat(firstBatchStarted.await(5, SECONDS)).isTrue();

            for (int i = 1; i < segmentCount; i++) {
                deleter.enqueue(locations.get(i));
            }
            releaseFirstBatch.countDown();
            deleter.shutdown();

            assertThat(fileSystem.isEmpty()).isTrue();
            assertThat(batchSizes).containsExactly(1, 100, 100, 49);
            assertThat(deleter.getDeletedCount()).isEqualTo(segmentCount);
            assertThat(deleter.getDroppedCount()).isZero();
            assertThat(deleter.getFailedBatchCount()).isZero();
        }
        finally {
            releaseFirstBatch.countDown();
            deleter.shutdown();
        }
    }

    @Test
    void testDeletesImmediatelyWhenIdle()
            throws Exception
    {
        CountDownLatch deleted = new CountDownLatch(1);
        MemoryFileSystem fileSystem = new MemoryFileSystem()
        {
            @Override
            public void deleteFiles(Collection<Location> locations)
                    throws IOException
            {
                super.deleteFiles(locations);
                deleted.countDown();
            }
        };

        AsyncSegmentDeleter deleter = new AsyncSegmentDeleter(fileSystem, 1000, 64, 1);
        try {
            Location location = writeSegment(fileSystem, "idle_0");
            deleter.start();
            deleter.enqueue(location);

            assertThat(deleted.await(5, SECONDS)).isTrue();
            deleter.shutdown();

            assertThat(fileSystem.isEmpty()).isTrue();
            assertThat(deleter.getDeletedCount()).isEqualTo(1);
        }
        finally {
            deleter.shutdown();
        }
    }

    @Test
    void testFlushesQueuedDeletesOnShutdownRepeatedly()
            throws Exception
    {
        for (int iteration = 0; iteration < 50; iteration++) {
            MemoryFileSystem fileSystem = new MemoryFileSystem();
            AsyncSegmentDeleter deleter = new AsyncSegmentDeleter(fileSystem, 10, 128, 2);
            List<Location> locations = writeSegments(fileSystem, "shutdown_" + iteration, 50);
            deleter.start();
            for (Location location : locations) {
                deleter.enqueue(location);
            }
            deleter.shutdown();

            assertThat(fileSystem.isEmpty())
                    .as("iteration %s left segments behind", iteration)
                    .isTrue();
            assertThat(deleter.getDeletedCount()).isEqualTo(locations.size());
            assertThat(deleter.getDroppedCount()).isZero();
        }
    }

    @Test
    void testQueueOverflowDropsSafelyAndDeletesAccepted()
            throws Exception
    {
        CountDownLatch blockDeletes = new CountDownLatch(1);
        CountDownLatch firstDeleteStarted = new CountDownLatch(1);
        Set<Location> deletedLocations = ConcurrentHashMap.newKeySet();
        MemoryFileSystem fileSystem = new MemoryFileSystem()
        {
            @Override
            public void deleteFiles(Collection<Location> locations)
                    throws IOException
            {
                firstDeleteStarted.countDown();
                await(blockDeletes);
                deletedLocations.addAll(locations);
                super.deleteFiles(locations);
            }
        };

        AsyncSegmentDeleter deleter = new AsyncSegmentDeleter(fileSystem, 4, 8, 1);
        try {
            deleter.start();
            Location initial = ROOT.appendPath("initial");
            deleter.enqueue(initial);
            assertThat(firstDeleteStarted.await(5, SECONDS)).isTrue();

            int overflowAttempts = 100;
            for (int i = 0; i < overflowAttempts; i++) {
                deleter.enqueue(ROOT.appendPath("overflow_" + i));
            }
            assertThat(deleter.getDroppedCount()).isGreaterThan(0);

            blockDeletes.countDown();
            deleter.shutdown();

            assertThat(deletedLocations).contains(initial);
            assertThat(deletedLocations.size() + deleter.getDroppedCount()).isEqualTo(overflowAttempts + 1);
            assertThat(deleter.getDeletedCount()).isEqualTo(deletedLocations.size());
        }
        finally {
            blockDeletes.countDown();
            deleter.shutdown();
        }
    }

    @Test
    void testTransientErrorsDoNotKillWorkers()
            throws Exception
    {
        AtomicBoolean failDeletes = new AtomicBoolean(true);
        CountDownLatch failureObserved = new CountDownLatch(1);
        MemoryFileSystem fileSystem = new MemoryFileSystem()
        {
            @Override
            public void deleteFiles(Collection<Location> locations)
                    throws IOException
            {
                if (failDeletes.get()) {
                    failureObserved.countDown();
                    throw new IOException("Simulated transient storage outage");
                }
                super.deleteFiles(locations);
            }
        };

        AsyncSegmentDeleter deleter = new AsyncSegmentDeleter(fileSystem, 5, 64, 1);
        try {
            List<Location> failingLocations = writeSegments(fileSystem, "fail", 5);
            deleter.start();
            for (Location location : failingLocations) {
                deleter.enqueue(location);
            }

            assertThat(failureObserved.await(5, SECONDS)).isTrue();

            failDeletes.set(false);
            List<Location> recoveryLocations = writeSegments(fileSystem, "recover", 5);
            for (Location location : recoveryLocations) {
                deleter.enqueue(location);
            }

            deleter.shutdown();

            assertThat(deleter.getFailedBatchCount()).isGreaterThanOrEqualTo(1);
            for (Location location : recoveryLocations) {
                assertThat(fileSystem.newInputFile(location).exists()).isFalse();
            }
        }
        finally {
            deleter.shutdown();
        }
    }

    private static List<Location> writeSegments(MemoryFileSystem fileSystem, String prefix, int count)
            throws IOException
    {
        List<Location> locations = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            locations.add(writeSegment(fileSystem, prefix + "_" + i));
        }
        return locations;
    }

    private static Location writeSegment(MemoryFileSystem fileSystem, String name)
            throws IOException
    {
        Location location = ROOT.appendPath(name);
        try (OutputStream out = fileSystem.newOutputFile(location).create()) {
            out.write("payload".getBytes(UTF_8));
        }
        return location;
    }

    private static void await(CountDownLatch latch)
            throws IOException
    {
        try {
            if (!latch.await(5, SECONDS)) {
                throw new IOException("Timed out waiting on latch");
            }
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted", e);
        }
    }
}
