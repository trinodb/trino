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

import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableList;
import io.airlift.units.DataSize;
import io.trino.execution.v2.ExecutionContext;
import io.trino.execution.v2.spill.SpillStorage.AttachMode;
import io.trino.execution.v2.spill.TestingSpillObjectStore.Hold;
import io.trino.execution.v2.spill.TestingSpillObjectStore.Operation;
import io.trino.spi.Page;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Future;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.io.MoreFiles.listFiles;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.execution.v2.spill.SpillRunHints.DurabilityMode.EAGER_REMOTE;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.lang.Math.ceilDiv;
import static java.lang.Math.toIntExact;
import static java.util.stream.Collectors.groupingBy;
import static org.assertj.core.api.Assertions.assertThat;

final class TestTieredSpillBundling
        extends AbstractTestTieredSpill
{
    @Test
    void testRetriedBundleKeepsItsRoom()
    {
        config.setMaxRemoteSpillPerNode(DataSize.of(100, KILOBYTE));
        TieredSpillStorage storage = storage();
        ExecutionContext context = context(task());
        SpillRunHandle local = writeRun(storage, context, 3, 40 * KB);
        spillSpace.reserve(DISK_BUDGET);
        store.fail(Operation.COMMIT, 1);
        try (Hold commit = store.hold(Operation.COMMIT)) {
            // Together these fill an object, and nothing else has their bytes.
            List<SpillRunHandle> runs = ImmutableList.of(writeRun(storage, context, 1, 40 * KB), writeRun(storage, context, 2, 40 * KB));
            commit.awaitReached();
            try (Hold retry = store.holdNext(Operation.WRITE)) {
                commit.release();
                retry.awaitReached();
                // The local run would fit next to one of the others, but not next to both.
                diskManager.reconcile();
            }
            assertRunPages(readRun(storage, runs.get(0), context), runs.get(0), 1);
            assertRunPages(readRun(storage, runs.get(1), context), runs.get(1), 2);
        }
        spillSpace.free(DISK_BUDGET);
        assertThat(storage.isRemote(local)).isFalse();
        storage.deleteTaskRuns(context.taskId());
    }

    private enum BundleStage
    {
        OPEN,
        COPYING_FIRST,
        COPYING_LAST,
        COMMITTING,
        COMMITTED,
        DONE,
    }

    /// The first two members are in memory, and the last one is on local disk.
    @ParameterizedTest
    @CsvSource({"0", "2", "0 1", "1 2", "0 1 2"})
    void testDeleteMembersOfBundleAtEachStage(String deletedMembers)
            throws Exception
    {
        List<Integer> deleted = Splitter.on(' ').splitToStream(deletedMembers).map(Integer::valueOf).collect(toImmutableList());
        for (BundleStage stage : BundleStage.values()) {
            TieredSpillStorage storage = storage();
            ExecutionContext context = context(task());
            List<SpillRunHandle> members = writeMembers(storage, context);
            // The runs in memory are written in the pieces that their writer handed over.
            long pieceBytes = 4 * KB;
            int memoryPieces = members.subList(0, 2).stream().mapToInt(member -> toIntExact(ceilDiv(member.diskBytes(), pieceBytes))).sum();
            long memoryBytes = members.get(0).diskBytes() + members.get(1).diskBytes();
            try (Hold hold = switch (stage) {
                case OPEN, DONE -> null;
                case COPYING_FIRST -> store.hold(Operation.WRITE);
                case COPYING_LAST -> store.holdAfter(Operation.WRITE, memoryPieces);
                case COMMITTING -> store.hold(Operation.COMMIT);
                case COMMITTED -> store.hold(Operation.COMMITTED);
            }) {
                if (stage != BundleStage.OPEN) {
                    startBundle();
                }
                if (hold != null) {
                    hold.awaitReached();
                }
                else if (stage == BundleStage.DONE) {
                    remoteIo.awaitIdle();
                    memoryBytes = 0;
                }
                deleted.forEach(member -> storage.deleteRun(members.get(member)));

                // Disk space is back at once, and so is memory that is not being written.
                assertThat(spillSpace.getCurrentBytes()).isEqualTo(deleted.contains(2) ? 0 : members.get(2).diskBytes());
                for (int member : deleted) {
                    if (member < 2 && stage != BundleStage.DONE && !(member == 0 && stage == BundleStage.COPYING_FIRST)) {
                        memoryBytes -= members.get(member).diskBytes();
                    }
                }
                assertThat(storage.getWriteBufferBytes()).isEqualTo(memoryBytes);
            }
            remoteIo.awaitIdle();
            List<Integer> kept = IntStream.range(0, 3).filter(member -> !deleted.contains(member)).boxed().collect(toImmutableList());
            if (stage == BundleStage.OPEN) {
                startBundle();
                // Nothing pushes out runs in memory when no local run is left to do it.
                kept.stream().findFirst().ifPresent(member -> readRun(storage, members.get(member), context));
                remoteIo.awaitIdle();
            }
            assertThat(storage.getWriteBufferBytes()).isZero();
            assertThat(store.objects()).hasSize(kept.isEmpty() ? 0 : 1);
            assertThat(storage.getRemoteSpillSpace().getCurrentBytes()).isEqualTo(store.objects().values().stream().mapToLong(object -> object.length).sum());
            for (int member : kept) {
                assertRunPages(readRun(storage, members.get(member), context), members.get(member), member);
            }
            if (!kept.isEmpty()) {
                // Bytes that were not written yet are left out of the object, and others stay in it.
                long expectedBytes = members.stream().mapToLong(SpillRunHandle::diskBytes).sum();
                if (stage.compareTo(BundleStage.COPYING_FIRST) <= 0) {
                    expectedBytes = kept.stream().mapToLong(member -> members.get(member).diskBytes()).sum();
                    if (stage == BundleStage.COPYING_FIRST && deleted.contains(0)) {
                        expectedBytes += pieceBytes;
                    }
                }
                assertThat(getOnlyElement(store.objects().values())).hasSize(toIntExact(expectedBytes));

                // A run that is alone by the time of the commit owns the object like any other.
                boolean bundled = kept.size() > 1 || stage.compareTo(BundleStage.COMMITTING) >= 0;
                List<SpillRunDescriptor> descriptors = storage.publishRuns(kept.stream().map(members::get).collect(toImmutableList()), context);
                assertThat(descriptors).allMatch(descriptor -> descriptor.bundled() == bundled);
                storage.deleteTaskRuns(context.taskId());
                TieredSpillStorage other = storage();
                SpillRunHandle attached = other.attachRun(descriptors.getFirst(), LONGS, context.taskId(), AttachMode.EXCLUSIVE);
                assertRunPages(readRun(other, attached, context), attached, kept.getFirst());
                other.deleteRun(attached);
                remoteIo.awaitIdle();
                assertThat(store.objects()).hasSize(bundled ? 1 : 0);
                storage.deleteQueryRuns(QUERY_ID, store.objects().keySet());
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"CREATE, 1", "WRITE, 1", "COMMITTED, 1", "ABORT, 1", "WRITE, 3", "COMMITTED, 3"})
    void testFailedBundle(Operation failed, int failures)
    {
        TieredSpillStorage storage = storage();
        ExecutionContext context = context(task());
        List<SpillRunHandle> members = writeMembers(storage, context);
        fail(failed, failures);
        if (failures == 1) {
            startBundle();
        }
        else {
            assertTrinoExceptionThrownBy(() -> readRun(storage, members.get(0), context))
                    .hasErrorCode(GENERIC_INTERNAL_ERROR)
                    .hasRootCauseMessage("Injected failure of " + failed);
            assertTrinoExceptionThrownBy(() -> storage.publishRun(members.get(1), context))
                    .hasErrorCode(GENERIC_INTERNAL_ERROR)
                    .hasRootCauseMessage("Injected failure of " + failed);
        }
        remoteIo.awaitIdle();
        assertThat(storage.getWriteBufferBytes()).isZero();

        // The upload is tried again for the runs in memory only. The local run can wait.
        assertThat(storage.isRemote(members.get(2))).isFalse();
        assertRunPages(readRun(storage, members.get(2), context), members.get(2), 2);
        for (int member = 0; member < 2; member++) {
            SpillRunHandle run = members.get(member);
            if (failures == 1) {
                assertRunPages(readRun(storage, run, context), run, member);
            }
            else {
                assertTrinoExceptionThrownBy(() -> readRun(storage, run, context))
                        .hasErrorCode(GENERIC_INTERNAL_ERROR)
                        .hasMessageContaining("was lost")
                        .hasRootCauseMessage("Injected failure of " + failed);
            }
        }
        long memberBytes = members.get(0).diskBytes() + members.get(1).diskBytes();
        assertThat(storage.getRemoteSpillSpace().getCurrentBytes()).isEqualTo(failures == 1 ? memberBytes : 0);
        storage.deleteTaskRuns(context.taskId());
    }

    @Test
    void testUnreadableFileDoesNotFailItsBundle()
            throws Exception
    {
        TieredSpillStorage storage = storage();
        ExecutionContext context = context(task());
        List<SpillRunHandle> members = writeMembers(storage, context);
        Files.delete(getOnlyElement(listFiles(spillPath)));
        startBundle();
        remoteIo.awaitIdle();
        for (int member = 0; member < 2; member++) {
            assertRunPages(readRun(storage, members.get(member), context), members.get(member), member);
        }
        assertTrinoExceptionThrownBy(() -> readRun(storage, members.get(2), context)).hasErrorCode(GENERIC_INTERNAL_ERROR);
        assertThat(store.usedKeys()).hasSize(1);
        storage.deleteTaskRuns(context.taskId());
    }

    @Test
    void testPublishRunsSharesObjects()
            throws Exception
    {
        TieredSpillStorage storage = storage();
        ExecutionContext context = context(task());
        ExecutionContext otherContext = context(task());
        List<SpillRunHandle> runs = new ArrayList<>();
        for (int i = 0; i < 11; i++) {
            runs.add(writeRun(storage, context, i, (i == 3 ? 100 : 60) * KB));
        }
        SpillRunHandle otherTask = writeRun(storage, otherContext, 11, 20 * KB);
        runs.add(otherTask);
        spillSpace.reserve(DISK_BUDGET);
        runs.add(writeRun(storage, context, 12, 10 * KB));
        spillSpace.free(DISK_BUDGET);

        List<SpillRunDescriptor> descriptors = storage.publishRuns(runs, context);
        assertThat(storage.getRemoteSpillSpace().getCurrentBytes()).isZero();
        Map<String, List<SpillRunDescriptor>> objects = descriptors.stream().collect(groupingBy(SpillRunDescriptor::remoteKey));
        // The large run, the other task's run, and two bundles, because one would be larger than eight times the floor.
        assertThat(store.objects().keySet()).isEqualTo(objects.keySet());
        assertThat(objects.values().stream().map(List::size)).containsExactlyInAnyOrder(1, 1, 2, 9);
        objects.values().forEach(object -> assertThat(object).allMatch(descriptor -> descriptor.bundled() == (object.size() > 1)));
        assertThat(store.objects().values()).allMatch(object -> object.length <= 8 * SIZE_FLOOR);
        assertThat(storage.publishRuns(runs, context)).isEqualTo(descriptors);
        assertThat(store.usedKeys()).hasSize(4);

        storage.deleteTaskRuns(context.taskId());
        storage.deleteTaskRuns(otherContext.taskId());
        TieredSpillStorage other = storage();
        for (int i = 0; i < runs.size(); i++) {
            SpillRunHandle attached = other.attachRun(descriptors.get(i), LONGS, context.taskId(), AttachMode.SHARED);
            assertRunPages(readRun(other, attached, context), attached, i);
        }
        other.deleteTaskRuns(context.taskId());
        storage.deleteQueryRuns(QUERY_ID, objects.keySet());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testPublishedMemberHandsOverBundle(boolean deleteFirst)
    {
        TieredSpillStorage storage = storage();
        ExecutionContext context = context(task());
        List<SpillRunHandle> members = writeMembers(storage, context);
        startBundle();
        remoteIo.awaitIdle();
        SpillRunHandle published = members.get(0);
        SpillRunHandle deleted = members.get(1);
        SpillRunHandle kept = members.get(2);
        if (deleteFirst) {
            storage.deleteRun(deleted);
            // The others still pay for the whole object.
            assertThat(storage.getRemoteSpillSpace().getCurrentBytes()).isEqualTo(getOnlyElement(store.objects().values()).length);
        }
        SpillRunDescriptor descriptor = storage.publishRun(published, context);
        assertThat(storage.getRemoteSpillSpace().getCurrentBytes()).isZero();
        storage.deleteRun(deleted);
        storage.deleteRun(published);
        fillDisk();
        assertRunPages(readRun(storage, kept, context), kept, 2);
        storage.deleteRun(kept);
        remoteIo.awaitIdle();
        assertThat(store.objects()).containsOnlyKeys(descriptor.remoteKey());
        storage.deleteQueryRuns(QUERY_ID, ImmutableList.of(descriptor.remoteKey()));
    }

    @Test
    void testFullOrEagerBundleIsUploaded()
    {
        TieredSpillStorage storage = storage(noDisk, NONE);
        ExecutionContext context = context(task());
        // A deleted run does not count.
        storage.deleteRun(writeRun(storage, context, 1, 40 * KB));
        writeRun(storage, context, 2, 40 * KB);
        remoteIo.awaitIdle();
        assertThat(store.usedKeys()).isEmpty();
        writeRun(storage, context, 3, 30 * KB);
        remoteIo.awaitIdle();
        assertThat(store.objects()).hasSize(1);

        // An eager run does not wait, and takes along those that do.
        writeRun(storage, context, 4, 10 * KB);
        writeRun(storage, context, 5, 10 * KB, EAGER_REMOTE);
        remoteIo.awaitIdle();
        assertThat(store.objects()).hasSize(2);
        assertThat(storage.getWriteBufferBytes()).isZero();
        storage.deleteTaskRuns(context.taskId());
    }

    /// Runs in memory give way to a writer that needs their memory, whichever comes first.
    @Test
    void testWaitingWriterStartsBundles()
            throws Exception
    {
        config.setWriteBufferPoolSize(DataSize.ofBytes(SIZE_FLOOR));
        config.setMaxConcurrentUploads(1);
        TieredSpillStorage storage = storage(noDisk, NONE);
        ExecutionContext context = context(task());
        // A task that has nothing left in memory does not get in the way.
        storage.deleteRun(writeRun(storage, context(task()), 1, 10 * KB));
        SpillRunHandle first = writeRun(storage, context, 1, 10 * KB);
        assertThat(store.usedKeys()).isEmpty();
        SpillRunWriter second = storage.createRun(LONGS, SMALL_BUFFERS, context);
        assertThat(store.usedKeys()).hasSize(1);
        second.append(page(2, 0));

        BlockingControl control = new BlockingControl();
        Future<SpillRunHandle> third = drivers.submit(() -> writeRun(storage, context(task(), control), 3, 10 * KB));
        control.awaitBlocked();
        SpillRunHandle secondRun = second.seal();
        SpillRunHandle thirdRun = third.get();
        assertRunPages(readRun(storage, first, context), first, 1);
        assertRunPages(readRun(storage, secondRun, context), secondRun, 2);
        assertRunPages(readRun(storage, thirdRun, context), thirdRun, 3);
        ImmutableList.of(first, secondRun, thirdRun).forEach(storage::deleteRun);
    }

    /// Everything that starts or shrinks an open bundle, at the same moment.
    @Test
    void testBundleStartsOnce()
            throws Exception
    {
        TieredSpillStorage storage = storage(noDisk, NONE);
        long expectedBytes = 0;
        for (int i = 0; i < 200; i++) {
            ExecutionContext context = context(task());
            SpillRunHandle read = writeRun(storage, context, 1, 20 * KB);
            // Of different sizes, so that no run can be written twice in place of the deleted one.
            SpillRunHandle published = writeRun(storage, context, 2, 15 * KB);
            SpillRunHandle deleted = writeRun(storage, context, 3, 5 * KB);
            SpillRunWriter filling = storage.createRun(LONGS, SMALL_BUFFERS, context);
            for (int page = 0; filling.writtenDiskBytes() < 30 * KB; page++) {
                filling.append(page(4, page));
            }
            CyclicBarrier start = new CyclicBarrier(4);
            Future<List<Page>> reader = drivers.submit(() -> {
                start.await();
                return readRun(storage, read, context);
            });
            Future<SpillRunDescriptor> publisher = drivers.submit(() -> {
                start.await();
                return storage.publishRun(published, context);
            });
            Future<?> deleter = drivers.submit(() -> {
                start.await();
                storage.deleteRun(deleted);
                return null;
            });
            start.await();
            SpillRunHandle filled = filling.seal();
            assertRunPages(reader.get(), read, 1);
            String publishedKey = publisher.get().remoteKey();
            deleter.get();
            assertRunPages(readRun(storage, filled, context), filled, 4);
            storage.deleteTaskRuns(context.taskId());
            storage.deleteQueryRuns(QUERY_ID, ImmutableList.of(publishedKey));
            remoteIo.awaitIdle();
            assertThat(store.objects()).isEmpty();

            // No run is ever written twice.
            expectedBytes += read.diskBytes() + published.diskBytes() + filled.diskBytes();
            long writtenBytes = storage.getStats().getRemoteWrittenBytes().getTotalCount();
            assertThat(writtenBytes).isBetween(expectedBytes, expectedBytes + deleted.diskBytes());
            expectedBytes = writtenBytes;
        }
    }

    /// Two small runs in memory with seeds 0 and 1, and one on local disk with seed 2.
    private List<SpillRunHandle> writeMembers(TieredSpillStorage storage, ExecutionContext context)
    {
        SpillRunHandle local = writeRun(storage, context, 2, 30 * KB);
        spillSpace.reserve(DISK_BUDGET);
        SpillRunHandle first = writeRun(storage, context, 0, 20 * KB);
        SpillRunHandle second = writeRun(storage, context, 1, 10 * KB);
        spillSpace.free(DISK_BUDGET);
        return ImmutableList.of(first, second, local);
    }

    /// Have an emergency push the small local runs out, and with them the runs in memory.
    private void startBundle()
    {
        spillSpace.reserve(DISK_BUDGET);
        diskManager.reconcile();
        spillSpace.free(DISK_BUDGET);
    }
}
