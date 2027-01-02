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
package io.trino.execution.buffer;

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ListMultimap;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.exchange.CheckpointExchangeDataSource;
import io.trino.exchange.CheckpointExchangeInput;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.memory.context.MemoryReservationHandler;
import io.trino.plugin.base.util.Lazy;
import io.trino.spi.QueryId;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.trino.execution.buffer.BufferTestUtils.createPage;
import static io.trino.execution.buffer.BufferTestUtils.serializePage;
import static io.trino.memory.context.AggregatedMemoryContext.newRootAggregatedMemoryContext;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestCheckpointOutputBuffer
{
    private static final TaskId TASK_ID = new TaskId(new StageId(new QueryId("query"), 1), 0, 0);
    private static final int PARTITIONS = 10;

    private final TestingSpillSegmentStore store = new TestingSpillSegmentStore();
    private final AggregatedMemoryContext memory = newSimpleAggregatedMemoryContext();

    @Test
    void testReadPartitions()
    {
        CheckpointOutputBuffer buffer = createBuffer(40);
        ListMultimap<Integer, Slice> expected = ArrayListMultimap.create();
        for (int i = 0; i < 200; i++) {
            // the last partition has no rows
            int partition = i % (PARTITIONS - 1);
            Slice page = serializePage(createPage(i));
            buffer.enqueue(partition, ImmutableList.of(page));
            expected.put(partition, page);
        }
        assertThat(buffer.getInfo().checkpointSegments()).isEmpty();
        buffer.setNoMorePages();

        assertThat(buffer.getState()).isEqualTo(BufferState.FINISHED);
        List<CheckpointSegment> segments = buffer.getInfo().checkpointSegments().orElseThrow();
        // one for each time that half of the buffer is full, no matter how many partitions there are
        assertThat(segments).hasSize(10);
        // neither disk nor memory of the writer
        assertThat(store.segments()).isZero();
        assertThat(memory.getBytes()).isZero();

        for (int partition = 0; partition < PARTITIONS; partition++) {
            LocalMemoryContext readerMemory = memory.newLocalMemoryContext("reader");
            CheckpointExchangeDataSource reader = new CheckpointExchangeDataSource(store, readerMemory);
            reader.addInput(readPartition(segments, partition));
            reader.noMoreInputs();
            List<Slice> pages = new ArrayList<>();
            while (!reader.isFinished()) {
                pages.add(reader.pollPage());
            }
            assertThat(pages).isEqualTo(expected.get(partition));
            assertThat(readerMemory.getBytes()).isZero();
            reader.close();
        }
        assertThat(store.objects()).isEqualTo(segments.size());
        assertThat(store.segments()).isZero();
    }

    @Test
    void testAbort()
    {
        CheckpointOutputBuffer buffer = createBuffer(4);
        buffer.enqueue(0, ImmutableList.of(serializePage(createPage(0)), serializePage(createPage(1))));
        assertThat(store.objects()).isEqualTo(1);

        store.holdWrites();
        buffer.enqueue(0, ImmutableList.of(serializePage(createPage(2)), serializePage(createPage(3)), serializePage(createPage(4)), serializePage(createPage(5))));
        ListenableFuture<Void> isFull = buffer.isFull();
        assertThat(isFull).isNotDone();

        buffer.abort();
        assertThat(isFull).isDone();
        store.releaseWrite();
        assertThat(buffer.getInfo().checkpointSegments()).isEmpty();
        assertThat(store.objects()).isZero();
        assertThat(store.segments()).isZero();
        assertThat(memory.getBytes()).isZero();
    }

    @Test
    void testReaderPassesMemoryLimit()
    {
        CheckpointOutputBuffer buffer = createBuffer(4);
        buffer.enqueue(0, ImmutableList.of(serializePage(createPage(0))));
        buffer.setNoMorePages();

        store.holdReads();
        LimitedMemory limitedMemory = new LimitedMemory();
        CheckpointExchangeDataSource reader = new CheckpointExchangeDataSource(store, newRootAggregatedMemoryContext(limitedMemory, 0).newLocalMemoryContext("reader"));
        reader.addInput(readPartition(buffer.getInfo().checkpointSegments().orElseThrow(), 0));
        ListenableFuture<Void> blocked = reader.isBlocked();
        assertThat(blocked).isNotDone();

        // no driver sees the failure unless the reader keeps it
        limitedMemory.exceeded = true;
        store.releaseRead();
        assertThat(blocked).isDone();
        assertThatThrownBy(reader::pollPage).hasMessage("Memory limit exceeded");
    }

    private static CheckpointExchangeInput readPartition(List<CheckpointSegment> segments, int partition)
    {
        return new CheckpointExchangeInput(
                TASK_ID,
                segments.stream()
                        .map(segment -> segment.partition(partition))
                        .toList());
    }

    private CheckpointOutputBuffer createBuffer(long maxPages)
    {
        return new CheckpointOutputBuffer(
                TASK_ID,
                new OutputBufferStateMachine(TASK_ID, directExecutor()),
                new CheckpointOutputBuffers(PARTITIONS),
                DataSize.ofBytes(maxPages * serializePage(createPage(0)).length()),
                store,
                _ -> {},
                Lazy.from(() -> memory.newLocalMemoryContext("buffer")),
                directExecutor());
    }

    private static class LimitedMemory
            implements MemoryReservationHandler
    {
        private boolean exceeded;

        @Override
        public ListenableFuture<Void> reserveMemory(String allocationTag, long delta)
        {
            if (exceeded) {
                throw new IllegalStateException("Memory limit exceeded");
            }
            return immediateVoidFuture();
        }

        @Override
        public boolean tryReserveMemory(String allocationTag, long delta)
        {
            return !exceeded;
        }
    }
}
