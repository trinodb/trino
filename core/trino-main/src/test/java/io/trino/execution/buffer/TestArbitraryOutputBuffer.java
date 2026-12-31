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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.memory.context.SimpleLocalMemoryContext;
import io.trino.plugin.base.util.Lazy;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.execution.buffer.BufferResult.emptyResults;
import static io.trino.execution.buffer.BufferState.ABORTED;
import static io.trino.execution.buffer.BufferState.FINISHED;
import static io.trino.execution.buffer.BufferState.FLUSHING;
import static io.trino.execution.buffer.BufferState.NO_MORE_BUFFERS;
import static io.trino.execution.buffer.BufferState.NO_MORE_PAGES;
import static io.trino.execution.buffer.BufferState.OPEN;
import static io.trino.execution.buffer.BufferTestUtils.MAX_WAIT;
import static io.trino.execution.buffer.BufferTestUtils.NO_WAIT;
import static io.trino.execution.buffer.BufferTestUtils.acknowledgeBufferResult;
import static io.trino.execution.buffer.BufferTestUtils.assertBufferResultEquals;
import static io.trino.execution.buffer.BufferTestUtils.assertFinished;
import static io.trino.execution.buffer.BufferTestUtils.assertFutureIsDone;
import static io.trino.execution.buffer.BufferTestUtils.createBufferResult;
import static io.trino.execution.buffer.BufferTestUtils.createPage;
import static io.trino.execution.buffer.BufferTestUtils.getFuture;
import static io.trino.execution.buffer.BufferTestUtils.serializePage;
import static io.trino.execution.buffer.BufferTestUtils.sizeOfPages;
import static io.trino.execution.buffer.OutputBufferInfo.BUFFER_FULL_TIME_METRIC_NAME;
import static io.trino.execution.buffer.OutputBufferInfo.MEMORY_BLOCKED_TIME_METRIC_NAME;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BROADCAST_PARTITION_ID;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.ARBITRARY;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.Collectors.toList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestArbitraryOutputBuffer
{
    private static final long TASK_INSTANCE_ID = 0x1337;

    private static final List<Type> TYPES = ImmutableList.of(BIGINT);
    private static final OutputBufferId FIRST = new OutputBufferId(0);
    private static final OutputBufferId SECOND = new OutputBufferId(1);
    private static final long READER = 0;

    private ScheduledExecutorService stateNotificationExecutor;

    @BeforeAll
    public void setUp()
    {
        stateNotificationExecutor = newScheduledThreadPool(5, daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
    }

    @AfterAll
    public void tearDown()
    {
        if (stateNotificationExecutor != null) {
            stateNotificationExecutor.shutdownNow();
            stateNotificationExecutor = null;
        }
    }

    @Test
    public void testInvalidConstructorArg()
    {
        assertThatThrownBy(() -> createArbitraryBuffer(PipelinedOutputBuffers.createInitial(ARBITRARY).withBuffer(FIRST, BROADCAST_PARTITION_ID).withNoMoreBufferIds(), DataSize.ofBytes(0)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("maxBufferSize must be at least 1");

        assertThatThrownBy(() -> createArbitraryBuffer(PipelinedOutputBuffers.createInitial(ARBITRARY), DataSize.ofBytes(0)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("maxBufferSize must be at least 1");
    }

    @Test
    public void testSummarizedInfoParity()
    {
        PipelinedOutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(ARBITRARY)
                .withBuffer(FIRST, BROADCAST_PARTITION_ID)
                .withBuffer(SECOND, BROADCAST_PARTITION_ID);
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(outputBuffers, sizeOfPages(10));

        addPage(buffer, createPage(0));
        addPage(buffer, createPage(1));
        addPage(buffer, createPage(2));

        // Read one page into FIRST's client buffer without acknowledging yet so both master and client buffers hold pages
        BufferResult result = getBufferResult(buffer, FIRST, 0, sizeOfPages(1), MAX_WAIT);
        OutputBufferInfo withAssignedPage = buffer.getSummarizedInfo();
        assertThat(withAssignedPage).isEqualTo(buffer.getInfo().summarize());
        assertThat(withAssignedPage.totalBufferedPages()).isEqualTo(3);

        acknowledgeBufferResult(buffer, FIRST, result.nextToken());
        OutputBufferInfo afterAcknowledge = buffer.getSummarizedInfo();
        assertThat(afterAcknowledge).isEqualTo(buffer.getInfo().summarize());
        assertThat(afterAcknowledge.totalBufferedPages()).isEqualTo(2);
    }

    @Test
    public void testSimple()
    {
        PipelinedOutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(ARBITRARY);
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(outputBuffers, sizeOfPages(10));

        // add three items
        for (int i = 0; i < 3; i++) {
            addPage(buffer, createPage(i));
        }

        outputBuffers = PipelinedOutputBuffers.createInitial(ARBITRARY).withBuffer(FIRST, BROADCAST_PARTITION_ID);

        // add a queue
        buffer.setOutputBuffers(outputBuffers);
        assertQueueState(buffer, 3, FIRST, 0, 0);

        // get the three elements
        assertBufferResultEquals(TYPES, getBufferResult(buffer, FIRST, 0, sizeOfPages(10), NO_WAIT), bufferResult(0, createPage(0), createPage(1), createPage(2)));
        // pages not acknowledged yet so state is the same
        assertQueueState(buffer, 0, FIRST, 3, 0);

        // acknowledge first three pages
        buffer.get(FIRST, 3, sizeOfPages(1)).cancel(true);
        // pages now acknowledged
        assertQueueState(buffer, 0, FIRST, 0, 3);

        // fill the buffer, so that it has 10 buffered pages
        for (int i = 3; i < 13; i++) {
            addPage(buffer, createPage(i));
        }
        // there is a pending read from above so one page will be assigned to the first buffer
        assertQueueState(buffer, 9, FIRST, 1, 3);

        // try to add one more page, which should block
        ListenableFuture<Void> future = enqueuePage(buffer, createPage(13));
        assertThat(future.isDone()).isFalse();
        assertQueueState(buffer, 10, FIRST, 1, 3);

        // remove a page
        assertBufferResultEquals(TYPES, getBufferResult(buffer, FIRST, 3, sizeOfPages(1), NO_WAIT), bufferResult(3, createPage(3)));
        // page not acknowledged yet so sent count is the same
        assertQueueState(buffer, 10, FIRST, 1, 3);

        // we should still be blocked
        assertThat(future.isDone()).isFalse();

        //
        // add another buffer and verify it sees buffered pages
        outputBuffers = outputBuffers.withBuffer(SECOND, BROADCAST_PARTITION_ID);
        buffer.setOutputBuffers(outputBuffers);
        assertQueueState(buffer, 10, SECOND, 0, 0);
        assertBufferResultEquals(TYPES, getBufferResult(buffer, SECOND, 0, sizeOfPages(10), NO_WAIT), bufferResult(
                0,
                createPage(4),
                createPage(5),
                createPage(6),
                createPage(7),
                createPage(8),
                createPage(9),
                createPage(10),
                createPage(11),
                createPage(12),
                createPage(13)));
        // page not acknowledged yet so sent count is still zero
        assertQueueState(buffer, 0, SECOND, 10, 0);
        // acknowledge the 10 pages
        buffer.get(SECOND, 10, sizeOfPages(10)).cancel(true);
        assertQueueState(buffer, 0, SECOND, 0, 10);

        //
        // tell shared buffer there will be no more queues
        outputBuffers = outputBuffers.withNoMoreBufferIds();
        buffer.setOutputBuffers(outputBuffers);

        // buffers should see the same stats and the blocked page future from above should be done
        assertQueueState(buffer, 0, FIRST, 1, 3);
        assertQueueState(buffer, 0, SECOND, 0, 10);
        assertFutureIsDone(future);

        // add 3 more pages, buffers always show the same stats
        addPage(buffer, createPage(14));
        addPage(buffer, createPage(15));
        addPage(buffer, createPage(16));
        assertQueueState(buffer, 2, FIRST, 1, 3);
        assertQueueState(buffer, 2, SECOND, 1, 10);

        // pull one page from the second buffer
        assertBufferResultEquals(TYPES, getBufferResult(buffer, SECOND, 10, sizeOfPages(1), NO_WAIT), bufferResult(10, createPage(14)));
        assertQueueState(buffer, 2, FIRST, 1, 3);
        assertQueueState(buffer, 2, SECOND, 1, 10);

        // acknowledge the page in the first buffer and pull remaining ones
        assertBufferResultEquals(TYPES, getBufferResult(buffer, FIRST, 4, sizeOfPages(10), NO_WAIT), bufferResult(4, createPage(15), createPage(16)));
        assertQueueState(buffer, 0, FIRST, 2, 4);
        assertQueueState(buffer, 0, SECOND, 1, 10);

        //
        // finish the buffer
        assertThat(buffer.getState()).isEqualTo(NO_MORE_BUFFERS);
        buffer.setNoMorePages();
        assertQueueState(buffer, 0, FIRST, 2, 4);
        assertQueueState(buffer, 0, SECOND, 1, 10);

        // not fully finished until all pages are consumed
        assertThat(buffer.getState()).isEqualTo(FLUSHING);

        // acknowledge the pages from the first buffer; buffer should not close automatically
        assertBufferResultEquals(TYPES, getBufferResult(buffer, FIRST, 6, sizeOfPages(10), NO_WAIT), emptyResults(TASK_INSTANCE_ID, 6, true));
        assertQueueState(buffer, 0, FIRST, 0, 6);
        assertQueueState(buffer, 0, SECOND, 1, 10);
        assertThat(buffer.getState()).isEqualTo(FLUSHING);

        // finish first queue
        buffer.destroy(FIRST);
        assertQueueClosed(buffer, 0, FIRST, 6);
        assertQueueState(buffer, 0, SECOND, 1, 10);
        assertThat(buffer.getState()).isEqualTo(FLUSHING);

        // acknowledge a page from the second queue; queue should not close automatically
        assertBufferResultEquals(TYPES, getBufferResult(buffer, SECOND, 11, sizeOfPages(1), NO_WAIT), emptyResults(TASK_INSTANCE_ID, 11, true));
        assertQueueState(buffer, 0, SECOND, 0, 11);
        assertThat(buffer.getState()).isEqualTo(FLUSHING);

        // finish second queue
        buffer.destroy(SECOND);
        assertQueueClosed(buffer, 0, FIRST, 6);
        assertQueueClosed(buffer, 0, SECOND, 11);
        assertFinished(buffer);

        assertBufferResultEquals(TYPES, getBufferResult(buffer, FIRST, 6, sizeOfPages(10), NO_WAIT), emptyResults(TASK_INSTANCE_ID, 6, true));
        assertBufferResultEquals(TYPES, getBufferResult(buffer, SECOND, 11, sizeOfPages(10), NO_WAIT), emptyResults(TASK_INSTANCE_ID, 11, true));
    }

    // TODO: remove this after PR is landed: https://github.com/prestodb/presto/pull/7987
    @Test
    public void testAcknowledge()
    {
        OutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(ARBITRARY);
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(outputBuffers, sizeOfPages(10));

        // add three items
        for (int i = 0; i < 3; i++) {
            addPage(buffer, createPage(i));
        }

        outputBuffers = PipelinedOutputBuffers.createInitial(ARBITRARY).withBuffer(FIRST, BROADCAST_PARTITION_ID);

        // add a queue
        buffer.setOutputBuffers(outputBuffers);
        assertQueueState(buffer, 3, FIRST, 0, 0);

        // get the three elements
        assertBufferResultEquals(TYPES, getBufferResult(buffer, FIRST, 0, sizeOfPages(10), NO_WAIT), bufferResult(0, createPage(0), createPage(1), createPage(2)));
        // acknowledge pages 0 and 1
        acknowledgeBufferResult(buffer, FIRST, 2);
        // only page 2 is not removed
        assertQueueState(buffer, 0, FIRST, 1, 2);
        // acknowledge page 2
        acknowledgeBufferResult(buffer, FIRST, 3);
        // nothing left
        assertQueueState(buffer, 0, FIRST, 0, 3);
        // acknowledge more pages will fail
        try {
            acknowledgeBufferResult(buffer, FIRST, 4);
        }
        catch (IllegalArgumentException e) {
            assertThat(e.getMessage()).isEqualTo("Invalid sequence id");
        }

        // fill the buffer
        for (int i = 3; i < 6; i++) {
            addPage(buffer, createPage(i));
        }
        assertQueueState(buffer, 3, FIRST, 0, 3);

        // getting new pages will again acknowledge the previously acknowledged pages but this is ok
        buffer.get(FIRST, 3, sizeOfPages(1)).cancel(true);
        assertQueueState(buffer, 2, FIRST, 1, 3);
    }

    @Test
    public void testBufferFull()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(PipelinedOutputBuffers.createInitial(ARBITRARY), sizeOfPages(2));

        // Add two pages, buffer is full
        addPage(buffer, createPage(1));
        addPage(buffer, createPage(2));

        // third page is blocked
        enqueuePage(buffer, createPage(3));

        // the blocked time metrics are reported with the buffer info
        assertThat(buffer.getInfo().metrics().orElseThrow().getMetrics()).containsOnlyKeys(BUFFER_FULL_TIME_METRIC_NAME, MEMORY_BLOCKED_TIME_METRIC_NAME);
    }

    @Test
    public void testDuplicateRequests()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(
                PipelinedOutputBuffers.createInitial(ARBITRARY)
                        .withBuffer(FIRST, BROADCAST_PARTITION_ID)
                        .withNoMoreBufferIds(),
                sizeOfPages(10));

        // add three items
        for (int i = 0; i < 3; i++) {
            addPage(buffer, createPage(i));
        }

        // add a queue
        assertQueueState(buffer, 3, FIRST, 0, 0);

        // get the three elements
        assertBufferResultEquals(TYPES, getBufferResult(buffer, FIRST, 0, sizeOfPages(10), NO_WAIT), bufferResult(0, createPage(0), createPage(1), createPage(2)));
        // pages not acknowledged yet so state is the same
        assertQueueState(buffer, 0, FIRST, 3, 0);

        // get the three elements again
        assertBufferResultEquals(TYPES, getBufferResult(buffer, FIRST, 0, sizeOfPages(10), NO_WAIT), bufferResult(0, createPage(0), createPage(1), createPage(2)));
        // pages not acknowledged yet so state is the same
        assertQueueState(buffer, 0, FIRST, 3, 0);

        // acknowledge the pages
        buffer.get(FIRST, 3, sizeOfPages(10)).cancel(true);

        // attempt to get the three elements again
        assertBufferResultEquals(TYPES, getBufferResult(buffer, FIRST, 0, sizeOfPages(10), NO_WAIT), emptyResults(TASK_INSTANCE_ID, 0, false));
        // pages are acknowledged
        assertQueueState(buffer, 0, FIRST, 0, 3);
    }

    @Test
    public void testAddQueueAfterCreation()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(
                PipelinedOutputBuffers.createInitial(ARBITRARY)
                        .withBuffer(FIRST, BROADCAST_PARTITION_ID)
                        .withNoMoreBufferIds(),
                sizeOfPages(10));

        assertThat(buffer.getState()).isEqualTo(NO_MORE_BUFFERS);

        assertThatThrownBy(() -> buffer.setOutputBuffers(PipelinedOutputBuffers.createInitial(ARBITRARY)
                .withBuffer(FIRST, BROADCAST_PARTITION_ID)
                .withBuffer(SECOND, BROADCAST_PARTITION_ID)
                .withNoMoreBufferIds()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Expected buffer to not change after no more buffers is set");
    }

    @Test
    public void testAddAfterFinish()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(
                PipelinedOutputBuffers.createInitial(ARBITRARY)
                        .withBuffer(FIRST, BROADCAST_PARTITION_ID)
                        .withNoMoreBufferIds(),
                sizeOfPages(10));
        buffer.setNoMorePages();
        addPage(buffer, createPage(0));
        addPage(buffer, createPage(1));
        assertThat(buffer.getInfo().totalPagesSent()).isEqualTo(0);
    }

    @Test
    public void testAddQueueAfterNoMoreQueues()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(PipelinedOutputBuffers.createInitial(ARBITRARY), sizeOfPages(10));
        assertThat(buffer.getState()).isEqualTo(OPEN);

        // tell buffer no more queues will be added
        buffer.setOutputBuffers(PipelinedOutputBuffers.createInitial(ARBITRARY).withNoMoreBufferIds());
        assertThat(buffer.getState()).isEqualTo(NO_MORE_BUFFERS);

        // set no more queues a second time to assure that we don't get an exception or such
        buffer.setOutputBuffers(PipelinedOutputBuffers.createInitial(ARBITRARY).withNoMoreBufferIds());
        assertThat(buffer.getState()).isEqualTo(NO_MORE_BUFFERS);

        // set no more queues a third time to assure that we don't get an exception or such
        buffer.setOutputBuffers(PipelinedOutputBuffers.createInitial(ARBITRARY).withNoMoreBufferIds());
        assertThat(buffer.getState()).isEqualTo(NO_MORE_BUFFERS);

        OutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(ARBITRARY)
                .withBuffer(FIRST, BROADCAST_PARTITION_ID)
                .withNoMoreBufferIds();
        assertThatThrownBy(() -> buffer.setOutputBuffers(outputBuffers))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Expected buffer to not change after no more buffers is set");
    }

    @Test
    public void testAddAfterDestroy()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(
                PipelinedOutputBuffers.createInitial(ARBITRARY)
                        .withBuffer(FIRST, BROADCAST_PARTITION_ID)
                        .withNoMoreBufferIds(),
                sizeOfPages(10));
        buffer.destroy();
        addPage(buffer, createPage(0));
        addPage(buffer, createPage(1));
        assertThat(buffer.getInfo().totalPagesSent()).isEqualTo(0);
    }

    @Test
    public void testGetBeforeCreate()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(PipelinedOutputBuffers.createInitial(ARBITRARY), sizeOfPages(10));
        assertThat(buffer.getState()).isEqualTo(OPEN);

        // get a page from a buffer that doesn't exist yet
        ListenableFuture<BufferResult> future = buffer.get(FIRST, 0L, sizeOfPages(1));
        assertThat(future.isDone()).isFalse();

        // add a page and verify the future is complete
        addPage(buffer, createPage(33));
        assertThat(future.isDone()).isTrue();
        assertBufferResultEquals(TYPES, getFuture(future, NO_WAIT), bufferResult(0, createPage(33)));
    }

    @Test
    public void testResumeFromPreviousPosition()
    {
        PipelinedOutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(ARBITRARY);
        OutputBufferId[] ids = new OutputBufferId[5];
        for (int i = 0; i < ids.length; i++) {
            ids[i] = new OutputBufferId(i);
            outputBuffers = outputBuffers.withBuffer(ids[i], i);
        }

        ArbitraryOutputBuffer buffer = createArbitraryBuffer(outputBuffers, sizeOfPages(5));
        assertThat(buffer.getState()).isEqualTo(OPEN);

        Map<OutputBufferId, ListenableFuture<BufferResult>> firstReads = new HashMap<>();
        for (OutputBufferId id : ids) {
            firstReads.put(id, buffer.get(id, 0L, sizeOfPages(1)));
        }
        // All must be blocked initially
        assertThat(firstReads.values()).noneMatch(Future::isDone);

        List<ListenableFuture<BufferResult>> secondReads = new ArrayList<>();

        for (int i = 0; i < ids.length; i++) {
            // add one page
            addPage(buffer, createPage(33));
            assertThat(secondReads).allMatch(future -> !future.isDone(), "No secondary reads should complete until after all first reads");
            List<OutputBufferId> completedIds = firstReads.entrySet().stream()
                    .filter(entry -> entry.getValue().isDone())
                    .map(Map.Entry::getKey)
                    .collect(toList());
            assertThat(completedIds.size())
                    .describedAs("One completed buffer read per page addition")
                    .isEqualTo(1);
            OutputBufferId completed = completedIds.get(0);

            BufferResult result = getFuture(firstReads.remove(completed), NO_WAIT);
            // Store completion order of first for follow up sequence
            secondReads.add(buffer.get(completed, result.nextToken(), sizeOfPages(1)));
        }
        // Test sanity
        assertThat(secondReads).hasSize(ids.length);

        // Completion order should be identical to the first iteration at this point
        for (int i = 0; i < ids.length; i++) {
            // add one page
            addPage(buffer, createPage(33));
            assertThat(secondReads.get(i).isDone())
                    .describedAs("Invalid second read completion order at index: " + i)
                    .isTrue();
        }
    }

    @Test
    public void testConsumerWithoutCreditClaimsOnePage()
    {
        OutputBufferId slow = new OutputBufferId(0);
        List<OutputBufferId> fast = ImmutableList.of(new OutputBufferId(1), new OutputBufferId(2), new OutputBufferId(3));
        PipelinedOutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(ARBITRARY).withBuffer(slow, 0);
        for (int i = 0; i < fast.size(); i++) {
            outputBuffers = outputBuffers.withBuffer(fast.get(i), i + 1);
        }
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(outputBuffers.withNoMoreBufferIds(), sizeOfPages(10));

        // a consumer without credit reads one byte, which claims a single page; the others read as much as their credit allows
        long credit = sizeOfPages(3).toBytes();
        ListenableFuture<BufferResult> slowRead = buffer.readAhead(slow, READER, 0, 1);
        Map<OutputBufferId, ListenableFuture<BufferResult>> fastReads = new HashMap<>();
        for (OutputBufferId id : fast) {
            fastReads.put(id, buffer.readAhead(id, READER, 0, credit));
        }

        // the consumers with credit receive every other page, acknowledging each and reading on
        int fastPages = 0;
        for (int i = 0; i < 30; i++) {
            addPage(buffer, createPage(i));
            boolean progress = true;
            while (progress) {
                progress = false;
                for (OutputBufferId id : fast) {
                    if (fastReads.get(id).isDone()) {
                        BufferResult result = getFuture(fastReads.get(id), NO_WAIT);
                        fastPages += result.serializedPages().size();
                        buffer.acknowledge(id, result.nextToken());
                        fastReads.put(id, buffer.readAhead(id, READER, result.nextToken(), credit));
                        progress = true;
                    }
                }
            }
        }

        assertThat(getFuture(slowRead, NO_WAIT).serializedPages()).hasSize(1);
        assertThat(fastPages).isEqualTo(29);
        assertQueueState(buffer, 0, slow, 1, 0);
    }

    @Test
    public void testReadAheadLoadsPagesPastUnacknowledgedPages()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(
                PipelinedOutputBuffers.createInitial(ARBITRARY).withBuffer(FIRST, 0).withNoMoreBufferIds(),
                sizeOfPages(10));
        long credit = sizeOfPages(10).toBytes();

        addPage(buffer, createPage(0));
        assertBufferResultEquals(TYPES, getFuture(buffer.readAhead(FIRST, READER, 0, credit), NO_WAIT), bufferResult(0, createPage(0)));

        // a read past the page not acknowledged yet takes the next page from the shared queue
        ListenableFuture<BufferResult> read = buffer.readAhead(FIRST, READER, 1, credit);
        assertThat(read.isDone()).isFalse();
        addPage(buffer, createPage(1));
        assertBufferResultEquals(TYPES, getFuture(read, NO_WAIT), bufferResult(1, createPage(1)));
        assertQueueState(buffer, 0, FIRST, 2, 0);
    }

    @Test
    public void testAnsweredReadAheadClaimsNoMorePages()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(
                PipelinedOutputBuffers.createInitial(ARBITRARY).withBuffer(FIRST, 0).withBuffer(SECOND, 1).withNoMoreBufferIds(),
                sizeOfPages(10));
        long credit = sizeOfPages(10).toBytes();

        // the first consumer's read takes the next page, which the consumer acknowledges before it reads again
        ListenableFuture<BufferResult> read = buffer.readAhead(FIRST, READER, 0, credit);
        addPage(buffer, createPage(0));
        assertBufferResultEquals(TYPES, getFuture(read, NO_WAIT), bufferResult(0, createPage(0)));
        buffer.acknowledge(FIRST, 1);

        // the answered read claims none of the pages that arrive next, so the other consumer gets them
        for (int i = 1; i < 4; i++) {
            addPage(buffer, createPage(i));
        }
        assertQueueState(buffer, 3, FIRST, 0, 1);
        assertBufferResultEquals(TYPES, getFuture(buffer.readAhead(SECOND, READER, 0, credit), NO_WAIT), bufferResult(0, createPage(1), createPage(2), createPage(3)));
    }

    @Test
    public void testUseUndeclaredBufferAfterFinalBuffersSet()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(
                PipelinedOutputBuffers.createInitial(ARBITRARY)
                        .withBuffer(FIRST, BROADCAST_PARTITION_ID)
                        .withNoMoreBufferIds(),
                sizeOfPages(10));
        assertThat(buffer.getState()).isEqualTo(NO_MORE_BUFFERS);

        // get a page from a buffer that was not declared, which will fail
        assertThatThrownBy(() -> buffer.get(SECOND, 0L, sizeOfPages(1)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("No more buffers already set");
    }

    @Test
    public void testAbortBeforeCreate()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(PipelinedOutputBuffers.createInitial(ARBITRARY), sizeOfPages(10));
        assertThat(buffer.getState()).isEqualTo(OPEN);

        // get a page from a buffer that doesn't exist yet
        ListenableFuture<BufferResult> future = buffer.get(FIRST, 0L, sizeOfPages(1));
        assertThat(future.isDone()).isFalse();

        // destroy that buffer, and verify the future is finished
        buffer.destroy(FIRST);
        assertBufferResultEquals(TYPES, getFuture(future, NO_WAIT), emptyResults(TASK_INSTANCE_ID, 0, false));
        assertBufferResultEquals(TYPES, getBufferResult(buffer, FIRST, 0, sizeOfPages(10), NO_WAIT), emptyResults(TASK_INSTANCE_ID, 0, true));

        // add a page and verify the future is not complete
        addPage(buffer, createPage(33));

        // add the buffer and verify we did not get the page
        buffer.setOutputBuffers(PipelinedOutputBuffers.createInitial(ARBITRARY).withBuffer(FIRST, 0));
        assertBufferResultEquals(TYPES, getBufferResult(buffer, FIRST, 0, sizeOfPages(10), NO_WAIT), emptyResults(TASK_INSTANCE_ID, 0, true));
    }

    @Test
    public void testFullBufferBlocksWriter()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(
                PipelinedOutputBuffers.createInitial(ARBITRARY)
                        .withBuffer(FIRST, BROADCAST_PARTITION_ID)
                        .withBuffer(SECOND, BROADCAST_PARTITION_ID)
                        .withNoMoreBufferIds(),
                sizeOfPages(2));

        // Add two pages, buffer is full
        addPage(buffer, createPage(1));
        addPage(buffer, createPage(2));

        // third page is blocked
        enqueuePage(buffer, createPage(3));
    }

    @Test
    public void testAbort()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(PipelinedOutputBuffers.createInitial(ARBITRARY), sizeOfPages(10));

        // fill the buffer
        for (int i = 0; i < 10; i++) {
            addPage(buffer, createPage(i));
        }
        buffer.setNoMorePages();

        // add one output buffer
        PipelinedOutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(ARBITRARY).withBuffer(FIRST, 0);
        buffer.setOutputBuffers(outputBuffers);

        // read a page from the first buffer
        assertBufferResultEquals(TYPES, getBufferResult(buffer, FIRST, 0, sizeOfPages(1), NO_WAIT), bufferResult(0, createPage(0)));

        // destroy buffer, and verify page cannot be acknowledged
        buffer.destroy(FIRST);
        assertQueueClosed(buffer, 9, FIRST, 0);
        assertBufferResultEquals(TYPES, getBufferResult(buffer, FIRST, 1, sizeOfPages(1), NO_WAIT), emptyResults(TASK_INSTANCE_ID, 0, true));

        outputBuffers = outputBuffers.withBuffer(SECOND, 0).withNoMoreBufferIds();
        buffer.setOutputBuffers(outputBuffers);

        // first page is lost because the first buffer was destroyed
        assertBufferResultEquals(TYPES, getBufferResult(buffer, SECOND, 0, sizeOfPages(1), NO_WAIT), bufferResult(0, createPage(1)));
        buffer.destroy(SECOND);
        assertQueueClosed(buffer, 0, SECOND, 0);
        assertFinished(buffer);
        assertBufferResultEquals(TYPES, getBufferResult(buffer, SECOND, 1, sizeOfPages(1), NO_WAIT), emptyResults(TASK_INSTANCE_ID, 0, true));
    }

    @Test
    public void testFinishClosesEmptyQueues()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(
                PipelinedOutputBuffers.createInitial(ARBITRARY)
                        .withBuffer(FIRST, BROADCAST_PARTITION_ID)
                        .withBuffer(SECOND, BROADCAST_PARTITION_ID)
                        .withNoMoreBufferIds(),
                sizeOfPages(10));

        // finish while queues are empty
        buffer.setNoMorePages();

        assertQueueState(buffer, 0, FIRST, 0, 0);
        assertQueueState(buffer, 0, SECOND, 0, 0);

        buffer.destroy(FIRST);
        buffer.destroy(SECOND);

        assertQueueClosed(buffer, 0, FIRST, 0);
        assertQueueClosed(buffer, 0, SECOND, 0);
    }

    @Test
    public void testAbortFreesReader()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(PipelinedOutputBuffers.createInitial(ARBITRARY), sizeOfPages(10));
        buffer.setOutputBuffers(PipelinedOutputBuffers.createInitial(ARBITRARY).withBuffer(FIRST, 0));
        assertThat(buffer.getState()).isEqualTo(OPEN);

        // attempt to get a page
        ListenableFuture<BufferResult> future = buffer.get(FIRST, 0, sizeOfPages(10));

        // verify we are waiting for a page
        assertThat(future.isDone()).isFalse();

        // add one item
        addPage(buffer, createPage(0));

        // verify we got one page
        assertBufferResultEquals(TYPES, getFuture(future, NO_WAIT), bufferResult(0, createPage(0)));

        // attempt to get another page, and verify we are blocked
        future = buffer.get(FIRST, 1, sizeOfPages(10));
        assertThat(future.isDone()).isFalse();

        // destroy the buffer
        buffer.destroy(FIRST);
        assertQueueClosed(buffer, 0, FIRST, 1);

        // verify the future completed
        assertBufferResultEquals(TYPES, getFuture(future, NO_WAIT), emptyResults(TASK_INSTANCE_ID, 1, false));
    }

    @Test
    public void testFinishFreesReader()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(PipelinedOutputBuffers.createInitial(ARBITRARY), sizeOfPages(10));
        buffer.setOutputBuffers(PipelinedOutputBuffers.createInitial(ARBITRARY).withBuffer(FIRST, 0));
        assertThat(buffer.getState()).isEqualTo(OPEN);

        // attempt to get a page
        ListenableFuture<BufferResult> future = buffer.get(FIRST, 0, sizeOfPages(10));

        // verify we are waiting for a page
        assertThat(future.isDone()).isFalse();

        // add one item
        addPage(buffer, createPage(0));

        // verify we got one page
        assertBufferResultEquals(TYPES, getFuture(future, NO_WAIT), bufferResult(0, createPage(0)));

        // attempt to get another page, and verify we are blocked
        future = buffer.get(FIRST, 1, sizeOfPages(10));
        assertThat(future.isDone()).isFalse();

        // finish the buffer
        assertQueueState(buffer, 0, FIRST, 0, 1);
        buffer.destroy(FIRST);
        assertQueueClosed(buffer, 0, FIRST, 1);

        // verify the future completed
        assertBufferResultEquals(TYPES, getFuture(future, NO_WAIT), emptyResults(TASK_INSTANCE_ID, 1, false));
    }

    @Test
    public void testFinishFreesWriter()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(PipelinedOutputBuffers.createInitial(ARBITRARY), sizeOfPages(5));
        buffer.setOutputBuffers(PipelinedOutputBuffers.createInitial(ARBITRARY)
                .withBuffer(FIRST, 0)
                .withNoMoreBufferIds());
        assertThat(buffer.getState()).isEqualTo(NO_MORE_BUFFERS);

        // fill the buffer
        for (int i = 0; i < 5; i++) {
            addPage(buffer, createPage(i));
        }

        // enqueue the addition two pages more pages
        ListenableFuture<Void> firstEnqueuePage = enqueuePage(buffer, createPage(5));
        ListenableFuture<Void> secondEnqueuePage = enqueuePage(buffer, createPage(6));

        // get and acknowledge one page
        assertBufferResultEquals(TYPES, getBufferResult(buffer, FIRST, 0, sizeOfPages(1), MAX_WAIT), bufferResult(0, createPage(0)));
        buffer.get(FIRST, 1, sizeOfPages(100)).cancel(true);

        // verify we are still blocked because the buffer is full
        assertThat(firstEnqueuePage.isDone()).isFalse();
        assertThat(secondEnqueuePage.isDone()).isFalse();

        // finish the query
        buffer.setNoMorePages();
        assertThat(buffer.getState()).isEqualTo(FLUSHING);

        // verify futures are complete
        assertFutureIsDone(firstEnqueuePage);
        assertFutureIsDone(secondEnqueuePage);

        // get and acknowledge the last 5 pages
        assertBufferResultEquals(
                TYPES,
                getBufferResult(buffer, FIRST, 1, sizeOfPages(100), NO_WAIT),
                bufferResult(1, createPage(1), createPage(2), createPage(3), createPage(4), createPage(5), createPage(6)));
        assertBufferResultEquals(TYPES, getBufferResult(buffer, FIRST, 7, sizeOfPages(100), NO_WAIT), emptyResults(TASK_INSTANCE_ID, 7, true));

        // verify not finished
        assertThat(buffer.getState()).isEqualTo(FLUSHING);

        // finish the queue
        buffer.destroy(FIRST);

        // verify finished
        assertFinished(buffer);
    }

    @Test
    public void testDestroyFreesReader()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(PipelinedOutputBuffers.createInitial(ARBITRARY), sizeOfPages(5));
        buffer.setOutputBuffers(PipelinedOutputBuffers.createInitial(ARBITRARY)
                .withBuffer(FIRST, 0)
                .withNoMoreBufferIds());
        assertThat(buffer.getState()).isEqualTo(NO_MORE_BUFFERS);

        // attempt to get a page
        ListenableFuture<BufferResult> future = buffer.get(FIRST, 0, sizeOfPages(10));

        // verify we are waiting for a page
        assertThat(future.isDone()).isFalse();

        // add one page
        addPage(buffer, createPage(0));

        // verify we got one page
        assertBufferResultEquals(TYPES, getFuture(future, NO_WAIT), bufferResult(0, createPage(0)));

        // attempt to get another page, and verify we are blocked
        future = buffer.get(FIRST, 1, sizeOfPages(10));
        assertThat(future.isDone()).isFalse();

        // destroy the buffer
        buffer.destroy();
        assertQueueClosed(buffer, 0, FIRST, 1);

        // verify the future completed
        assertBufferResultEquals(TYPES, getFuture(future, NO_WAIT), emptyResults(TASK_INSTANCE_ID, 1, false));
    }

    @Test
    public void testDestroyFreesWriter()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(PipelinedOutputBuffers.createInitial(ARBITRARY), sizeOfPages(5));
        buffer.setOutputBuffers(PipelinedOutputBuffers.createInitial(ARBITRARY)
                .withBuffer(FIRST, 0)
                .withNoMoreBufferIds());
        assertThat(buffer.getState()).isEqualTo(NO_MORE_BUFFERS);

        // fill the buffer
        for (int i = 0; i < 5; i++) {
            addPage(buffer, createPage(i));
        }

        // add two pages to the buffer queue
        ListenableFuture<Void> firstEnqueuePage = enqueuePage(buffer, createPage(5));
        ListenableFuture<Void> secondEnqueuePage = enqueuePage(buffer, createPage(6));

        // get and acknowledge one page
        assertBufferResultEquals(TYPES, getBufferResult(buffer, FIRST, 0, sizeOfPages(1), MAX_WAIT), bufferResult(0, createPage(0)));
        buffer.get(FIRST, 1, sizeOfPages(1)).cancel(true);

        // verify we are still blocked because the buffer is full
        assertThat(firstEnqueuePage.isDone()).isFalse();
        assertThat(secondEnqueuePage.isDone()).isFalse();

        // destroy the buffer (i.e., cancel the query)
        buffer.destroy();
        assertFinished(buffer);

        // verify the futures are completed
        assertFutureIsDone(firstEnqueuePage);
        assertFutureIsDone(secondEnqueuePage);
    }

    @Test
    public void testFailDoesNotFreeReader()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(
                PipelinedOutputBuffers.createInitial(ARBITRARY)
                        .withBuffer(FIRST, BROADCAST_PARTITION_ID)
                        .withNoMoreBufferIds(),
                sizeOfPages(5));
        assertThat(buffer.getState()).isEqualTo(NO_MORE_BUFFERS);

        // attempt to get a page
        ListenableFuture<BufferResult> future = buffer.get(FIRST, 0, sizeOfPages(10));

        // verify we are waiting for a page
        assertThat(future.isDone()).isFalse();

        // add one page
        addPage(buffer, createPage(0));

        // verify we got one page
        assertBufferResultEquals(TYPES, getFuture(future, NO_WAIT), bufferResult(0, createPage(0)));

        // attempt to get another page, and verify we are blocked
        future = buffer.get(FIRST, 1, sizeOfPages(10));
        assertThat(future.isDone()).isFalse();

        // abort the buffer
        buffer.abort();

        // future should have not finished
        assertThat(future.isDone()).isFalse();

        // attempt to get another page, and verify we are blocked
        future = buffer.get(FIRST, 1, sizeOfPages(10));
        assertThat(future.isDone()).isFalse();
    }

    @Test
    public void testFailFreesWriter()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(
                PipelinedOutputBuffers.createInitial(ARBITRARY)
                        .withBuffer(FIRST, BROADCAST_PARTITION_ID)
                        .withNoMoreBufferIds(),
                sizeOfPages(5));
        assertThat(buffer.getState()).isEqualTo(NO_MORE_BUFFERS);

        // fill the buffer
        for (int i = 0; i < 5; i++) {
            addPage(buffer, createPage(i));
        }

        // add two pages to the buffer queue
        ListenableFuture<Void> firstEnqueuePage = enqueuePage(buffer, createPage(5));
        ListenableFuture<Void> secondEnqueuePage = enqueuePage(buffer, createPage(6));

        // get and acknowledge one page
        assertBufferResultEquals(TYPES, getBufferResult(buffer, FIRST, 0, sizeOfPages(1), MAX_WAIT), bufferResult(0, createPage(0)));
        buffer.get(FIRST, 1, sizeOfPages(1)).cancel(true);

        // verify we are still blocked because the buffer is full
        assertThat(firstEnqueuePage.isDone()).isFalse();
        assertThat(secondEnqueuePage.isDone()).isFalse();

        // abort the buffer (i.e., fail the query)
        buffer.abort();
        assertThat(buffer.getState()).isEqualTo(ABORTED);

        // verify the futures are completed
        assertFutureIsDone(firstEnqueuePage);
        assertFutureIsDone(secondEnqueuePage);
    }

    @Test
    public void testAddBufferAfterFail()
    {
        PipelinedOutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(ARBITRARY)
                .withBuffer(FIRST, BROADCAST_PARTITION_ID);
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(outputBuffers, sizeOfPages(5));
        assertThat(buffer.getState()).isEqualTo(OPEN);

        // attempt to get a page
        ListenableFuture<BufferResult> future = buffer.get(FIRST, 0, sizeOfPages(10));

        // verify we are waiting for a page
        assertThat(future.isDone()).isFalse();

        // add one page
        addPage(buffer, createPage(0));

        // verify we got one page
        assertBufferResultEquals(TYPES, getFuture(future, NO_WAIT), bufferResult(0, createPage(0)));

        // abort the buffer
        buffer.abort();

        // add a buffer
        outputBuffers = outputBuffers.withBuffer(SECOND, BROADCAST_PARTITION_ID);
        buffer.setOutputBuffers(outputBuffers);

        // attempt to get page, and verify we are blocked
        future = buffer.get(FIRST, 1, sizeOfPages(10));
        assertThat(future.isDone()).isFalse();
        future = buffer.get(SECOND, 0, sizeOfPages(10));
        assertThat(future.isDone()).isFalse();

        // set no more buffers
        outputBuffers = outputBuffers.withNoMoreBufferIds();
        buffer.setOutputBuffers(outputBuffers);

        // attempt to get page, and verify we are blocked
        future = buffer.get(FIRST, 1, sizeOfPages(10));
        assertThat(future.isDone()).isFalse();
        future = buffer.get(SECOND, 0, sizeOfPages(10));
        assertThat(future.isDone()).isFalse();
    }

    @Test
    public void testBufferCompletion()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(PipelinedOutputBuffers.createInitial(ARBITRARY), sizeOfPages(5));
        buffer.setOutputBuffers(PipelinedOutputBuffers.createInitial(ARBITRARY)
                .withBuffer(FIRST, 0)
                .withNoMoreBufferIds());

        assertThat(buffer.getState()).isEqualTo(NO_MORE_BUFFERS);

        // fill the buffer
        List<Page> pages = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            Page page = createPage(i);
            addPage(buffer, page);
            pages.add(page);
        }

        buffer.setNoMorePages();

        // get and acknowledge 5 pages
        assertBufferResultEquals(TYPES, getBufferResult(buffer, FIRST, 0, sizeOfPages(5), MAX_WAIT), createBufferResult(TASK_INSTANCE_ID, 0, pages));

        // there are no more pages and no more buffers, but buffer is not finished because it didn't receive an acknowledgement yet
        assertThat(buffer.getState()).isEqualTo(FLUSHING);

        // ask the buffer to finish
        buffer.destroy(FIRST);

        // verify that the buffer is finished
        assertThat(buffer.getState()).isEqualTo(FINISHED);
    }

    @Test
    public void testNoMorePagesFreesReader()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(PipelinedOutputBuffers.createInitial(ARBITRARY), sizeOfPages(10));
        buffer.setOutputBuffers(PipelinedOutputBuffers.createInitial(ARBITRARY).withBuffer(FIRST, 0));
        assertThat(buffer.getState()).isEqualTo(OPEN);

        ListenableFuture<BufferResult> future = buffer.get(FIRST, 0, sizeOfPages(10));
        assertThat(future.isDone()).isFalse();

        buffer.setNoMorePages();

        assertThat(future.isDone()).isTrue();
        assertThat(buffer.get(FIRST, 0, sizeOfPages(10)).isDone()).isTrue();
    }

    @Test
    public void testFinishBeforeNoMoreBuffers()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(PipelinedOutputBuffers.createInitial(ARBITRARY), sizeOfPages(10));

        // fill the buffer
        for (int i = 0; i < 3; i++) {
            addPage(buffer, createPage(i));
        }
        buffer.setNoMorePages();
        assertThat(buffer.getState()).isEqualTo(NO_MORE_PAGES);

        // add one output buffer
        PipelinedOutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(ARBITRARY).withBuffer(FIRST, 0);
        buffer.setOutputBuffers(outputBuffers);
        assertThat(buffer.getState()).isEqualTo(NO_MORE_PAGES);

        // read a page from the first buffer
        assertBufferResultEquals(TYPES, getBufferResult(buffer, FIRST, 0, sizeOfPages(1), NO_WAIT), bufferResult(0, createPage(0)));
        assertThat(buffer.getState()).isEqualTo(NO_MORE_PAGES);

        // read remaining pages from the first buffer and acknowledge
        assertBufferResultEquals(TYPES, getBufferResult(buffer, FIRST, 1, sizeOfPages(10), NO_WAIT), bufferResult(1, createPage(1), createPage(2)));
        assertBufferResultEquals(TYPES, getBufferResult(buffer, FIRST, 3, sizeOfPages(1), NO_WAIT), emptyResults(TASK_INSTANCE_ID, 3, true));
        assertThat(buffer.getState()).isEqualTo(NO_MORE_PAGES);

        // finish first queue
        buffer.destroy(FIRST);
        assertQueueClosed(buffer, 0, FIRST, 3);
        assertFinished(buffer);

        // add another buffer after finish
        outputBuffers = outputBuffers.withBuffer(SECOND, 0);
        buffer.setOutputBuffers(outputBuffers);

        // verify second buffer has no results
        assertBufferResultEquals(TYPES, getBufferResult(buffer, SECOND, 0, sizeOfPages(1), NO_WAIT), emptyResults(TASK_INSTANCE_ID, 0, true));
    }

    @Test
    public void testFirstReadRacesDeclarationAndEnqueue()
            throws Exception
    {
        PipelinedOutputBuffers undeclared = PipelinedOutputBuffers.createInitial(ARBITRARY);
        ExecutorService executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-concurrent-%s"));
        try {
            for (int iteration = 0; iteration < 20_000; iteration++) {
                ArbitraryOutputBuffer buffer = createArbitraryBuffer(undeclared, sizeOfPages(10));
                CyclicBarrier start = new CyclicBarrier(3);
                Future<?> producer = executor.submit(() -> {
                    start.await();
                    addPage(buffer, createPage(0));
                    return null;
                });
                Future<?> declarer = executor.submit(() -> {
                    start.await();
                    buffer.setOutputBuffers(undeclared.withBuffer(FIRST, BROADCAST_PARTITION_ID));
                    return null;
                });
                start.await();
                ListenableFuture<BufferResult> read = buffer.get(FIRST, 0, sizeOfPages(1));
                producer.get(10, SECONDS);
                declarer.get(10, SECONDS);
                // the read is complete once the page is enqueued, without another request
                assertThat(read.isDone()).isTrue();
            }
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testConcurrentEnqueueWhileAddingBuffers()
            throws Exception
    {
        List<Slice> pages = IntStream.range(0, 120)
                .mapToObj(i -> serializePage(createPage(i)))
                .collect(toImmutableList());
        List<List<Slice>> producerPages = Lists.partition(pages, 60);
        List<OutputBufferId> bufferIds = IntStream.range(0, 32)
                .mapToObj(OutputBufferId::new)
                .collect(toImmutableList());
        ExecutorService executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-concurrent-%s"));
        try {
            for (int iteration = 0; iteration < 20; iteration++) {
                ArbitraryOutputBuffer buffer = createArbitraryBuffer(PipelinedOutputBuffers.createInitial(ARBITRARY), sizeOfPages(pages.size()));
                CyclicBarrier start = new CyclicBarrier(producerPages.size() + 1 + bufferIds.size());

                List<Future<?>> producers = new ArrayList<>();
                for (List<Slice> partition : producerPages) {
                    producers.add(executor.submit(() -> {
                        start.await();
                        for (Slice page : partition) {
                            buffer.enqueue(ImmutableList.of(page));
                        }
                        return null;
                    }));
                }
                Future<?> declarer = executor.submit(() -> {
                    start.await();
                    PipelinedOutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(ARBITRARY);
                    for (List<OutputBufferId> wave : Lists.partition(bufferIds, 8)) {
                        ImmutableMap.Builder<OutputBufferId, Integer> waveMap = ImmutableMap.builderWithExpectedSize(wave.size());
                        for (OutputBufferId bufferId : wave) {
                            waveMap.put(bufferId, BROADCAST_PARTITION_ID);
                        }
                        outputBuffers = outputBuffers.withBuffers(waveMap.buildOrThrow());
                        buffer.setOutputBuffers(outputBuffers);
                    }
                    buffer.setOutputBuffers(outputBuffers.withNoMoreBufferIds());
                    return null;
                });
                List<Future<List<Slice>>> consumers = new ArrayList<>();
                for (OutputBufferId bufferId : bufferIds) {
                    consumers.add(executor.submit(() -> {
                        start.await();
                        return readAllPages(buffer, bufferId);
                    }));
                }

                for (Future<?> producer : producers) {
                    producer.get(10, SECONDS);
                }
                buffer.setNoMorePages();
                declarer.get(10, SECONDS);

                List<Slice> received = new ArrayList<>();
                for (Future<List<Slice>> consumer : consumers) {
                    received.addAll(consumer.get(30, SECONDS));
                }
                assertEqualsIgnoreOrder(received, pages);
                assertThat(buffer.getMemoryManager().getBufferedBytes()).isZero();

                bufferIds.forEach(buffer::destroy);
                assertThat(buffer.getState()).isEqualTo(FINISHED);
            }
        }
        finally {
            executor.shutdownNow();
        }
    }

    private static List<Slice> readAllPages(ArbitraryOutputBuffer buffer, OutputBufferId bufferId)
    {
        ImmutableList.Builder<Slice> pages = ImmutableList.builder();
        long token = 0;
        while (true) {
            BufferResult result = getBufferResult(buffer, bufferId, token, sizeOfPages(3), new Duration(10, SECONDS));
            if (result.bufferComplete()) {
                return pages.build();
            }
            pages.addAll(result.serializedPages());
            token = result.nextToken();
            buffer.acknowledge(bufferId, token);
        }
    }

    @Test
    public void testForceFreeMemory()
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer(PipelinedOutputBuffers.createInitial(ARBITRARY), sizeOfPages(10));
        for (int i = 0; i < 3; i++) {
            addPage(buffer, createPage(i));
        }
        OutputBufferMemoryManager memoryManager = buffer.getMemoryManager();
        assertThat(memoryManager.getBufferedBytes() > 0).isTrue();
        buffer.forceFreeMemory();
        assertThat(memoryManager.getBufferedBytes()).isEqualTo(0);
        // adding a page after forceFreeMemory() should be NOOP
        addPage(buffer, createPage(1));
        assertThat(memoryManager.getBufferedBytes()).isEqualTo(0);
    }

    private static BufferResult getBufferResult(OutputBuffer buffer, OutputBufferId bufferId, long sequenceId, DataSize maxSize, Duration maxWait)
    {
        ListenableFuture<BufferResult> future = buffer.get(bufferId, sequenceId, maxSize);
        return getFuture(future, maxWait);
    }

    private static ListenableFuture<Void> enqueuePage(OutputBuffer buffer, Page page)
    {
        buffer.enqueue(ImmutableList.of(serializePage(page)));
        ListenableFuture<Void> future = buffer.isFull();
        assertThat(future.isDone()).isFalse();
        return future;
    }

    private static void addPage(OutputBuffer buffer, Page page)
    {
        buffer.enqueue(ImmutableList.of(serializePage(page)));
        assertThat(buffer.isFull().isDone())
                .describedAs("Expected add page to not block")
                .isTrue();
    }

    private static void assertQueueState(
            OutputBuffer buffer,
            int unassignedPages,
            OutputBufferId bufferId,
            int bufferedPages,
            int pagesSent)
    {
        OutputBufferInfo outputBufferInfo = buffer.getInfo();

        long assignedPages = outputBufferInfo.pipelinedBufferStates().orElse(ImmutableList.of()).stream().mapToInt(PipelinedBufferInfo::bufferedPages).sum();

        assertThat(outputBufferInfo.totalBufferedPages() - assignedPages)
                .describedAs("unassignedPages")
                .isEqualTo(unassignedPages);

        PipelinedBufferInfo bufferInfo = outputBufferInfo.pipelinedBufferStates().orElse(ImmutableList.of()).stream()
                .filter(info -> info.bufferId().equals(bufferId))
                .findAny()
                .orElse(null);

        assertThat(bufferInfo).isEqualTo(new PipelinedBufferInfo(
                bufferId,
                // every page has one row
                bufferedPages + pagesSent,
                bufferedPages + pagesSent,
                bufferedPages,
                sizeOfPages(bufferedPages).toBytes(),
                pagesSent,
                false));
    }

    @SuppressWarnings("ConstantConditions")
    private static void assertQueueClosed(OutputBuffer buffer, int unassignedPages, OutputBufferId bufferId, int pagesSent)
    {
        OutputBufferInfo outputBufferInfo = buffer.getInfo();

        long assignedPages = outputBufferInfo.pipelinedBufferStates().orElse(ImmutableList.of()).stream().mapToInt(PipelinedBufferInfo::bufferedPages).sum();
        assertThat(outputBufferInfo.totalBufferedPages() - assignedPages)
                .describedAs("unassignedPages")
                .isEqualTo(unassignedPages);

        PipelinedBufferInfo bufferInfo = outputBufferInfo.pipelinedBufferStates().orElse(ImmutableList.of()).stream()
                .filter(info -> info.bufferId().equals(bufferId))
                .findAny()
                .orElse(null);

        assertThat(bufferInfo.bufferedPages()).isEqualTo(0);
        assertThat(bufferInfo.pagesSent()).isEqualTo(pagesSent);
        assertThat(bufferInfo.finished()).isTrue();
    }

    private ArbitraryOutputBuffer createArbitraryBuffer(OutputBuffers buffers, DataSize dataSize)
    {
        ArbitraryOutputBuffer buffer = new ArbitraryOutputBuffer(
                TASK_INSTANCE_ID,
                new OutputBufferStateMachine(new TaskId(new StageId(new QueryId("query"), 0), 0, 0), stateNotificationExecutor),
                dataSize,
                Lazy.from(() -> new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test")),
                stateNotificationExecutor);
        buffer.setOutputBuffers(buffers);
        return buffer;
    }

    private static BufferResult bufferResult(long token, Page firstPage, Page... otherPages)
    {
        List<Page> pages = ImmutableList.<Page>builder().add(firstPage).add(otherPages).build();
        return createBufferResult(TASK_INSTANCE_ID, token, pages);
    }
}
