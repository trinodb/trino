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
package io.trino.operator;

import com.google.common.collect.ImmutableList;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.operator.ExchangeCreditController.CreditListener;
import io.trino.operator.ExchangeCreditController.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.MoreExecutors.newSequentialExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static java.lang.Math.max;
import static java.util.Comparator.comparingLong;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestExchangeCreditController
{
    private static final int KB = 1024;
    private static final int MB = 1024 * KB;

    private ExecutorService executor;

    @BeforeAll
    public void setUp()
    {
        executor = newFixedThreadPool(8, daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
    }

    @AfterAll
    public void tearDown()
    {
        if (executor != null) {
            executor.shutdownNow();
            executor = null;
        }
    }

    @Test
    public void testEagerCreditSwitchesToSizeNotify()
    {
        // starting paused lets the streams register before any credit is granted
        ExchangeCreditController controller = ExchangeCreditController.createUnordered(0);
        List<RecordingListener> listeners = recordingListeners(16);
        List<Stream> streams = new ArrayList<>();
        Stream first = controller.createStream(listeners.get(0));
        first.pageReady(128 * KB);
        first.start();
        streams.add(first);
        listeners.subList(1, 4).forEach(listener -> streams.add(startStream(controller, listener)));

        // four streams sharing 4 MB each get a window of half their share; an announced page and its top-up go out as one grant
        controller.setMemoryBudget(4 * MB);
        assertThat(listeners.subList(0, 4)).extracting(RecordingListener::grantedBytes).containsOnly(512L * KB);
        assertThat(listeners.get(0).grants()).containsExactly(512L * KB);

        // sixteen streams leave too small a share for eager credit, but the first four keep what they hold
        listeners.subList(4, 16).forEach(listener -> streams.add(startStream(controller, listener)));
        streams.get(0).pagesReceived(512 * KB);
        assertThat(listeners.subList(4, 16)).extracting(RecordingListener::grantedBytes).containsOnly(0L);
        assertThat(listeners.get(0).grantedBytes()).isEqualTo(512 * KB);

        // a stream is granted exactly the page it announces
        streams.get(4).pageReady(100 * KB);
        assertThat(listeners.get(4).grants()).containsExactly(100L * KB);

        // once the extra streams finish, eager credit resumes
        streams.subList(4, 16).forEach(Stream::finished);
        assertThat(listeners.get(0).grantedBytes()).isEqualTo(MB);
        assertThat(controller.getReservedBytes()).isEqualTo(4 * 512 * KB);
    }

    @Test
    public void testEagerCreditFillsAtMostHalfTheBudget()
    {
        // each stream added is offered a window sized for the streams present then, so the windows of the first streams,
        // which idle streams never give back, would fill nearly the whole budget; they fill at most half of it
        ExchangeCreditController controller = ExchangeCreditController.createUnordered(32 * MB);
        List<RecordingListener> listeners = recordingListeners(12);
        for (RecordingListener listener : listeners) {
            startStream(controller, listener);
            assertThat(controller.getReservedBytes()).isLessThanOrEqualTo(16 * MB);
        }
        assertThat(listeners.subList(0, 4)).extracting(RecordingListener::grantedBytes).containsOnly(4L * MB);
        assertThat(listeners.subList(4, 12)).extracting(RecordingListener::grantedBytes).containsOnly(0L);
    }

    @Test
    public void testWaitingPageIsAdmittedOnceNothingIsOnItsWay()
    {
        // four idle streams hold half the budget as eager credit
        ExchangeCreditController controller = ExchangeCreditController.createUnordered(0);
        List<RecordingListener> listeners = recordingListeners(4);
        List<Stream> streams = listeners.stream().map(listener -> startStream(controller, listener)).toList();
        controller.setMemoryBudget(4 * MB);

        // a page larger than the free memory waits while anything is buffered
        streams.get(0).pagesReceived(512 * KB);
        streams.get(1).pageReady(3 * MB);
        assertThat(listeners.get(1).grantedBytes()).isEqualTo(512 * KB);

        // once nothing is buffered or on its way, the page is granted even though the idle streams' credit pushes past the budget
        controller.pagesConsumed(512 * KB);
        assertThat(listeners.get(1).grantedBytes()).isEqualTo(3 * MB);
        assertThat(controller.getPeakBytes()).isEqualTo(4 * MB + 512 * KB);

        // a page larger than the whole budget waits for that one, and is admitted when its stream finishes without sending it
        streams.get(2).pageReady(5 * MB);
        assertThat(listeners.get(2).grantedBytes()).isEqualTo(512 * KB);
        streams.get(1).finished();
        assertThat(listeners.get(2).grantedBytes()).isEqualTo(5 * MB);

        // the next one is admitted once that page arrives and is consumed
        streams.get(2).pagesReceived(5 * MB);
        streams.get(3).pageReady(5 * MB);
        assertThat(listeners.get(3).grantedBytes()).isEqualTo(512 * KB);
        controller.pagesConsumed(5 * MB);
        assertThat(listeners.get(3).grantedBytes()).isEqualTo(5 * MB);
    }

    @Test
    public void testWaitingPageHoldsBackLaterPages()
    {
        // three streams leave too small a share of 1 MB for eager credit
        ExchangeCreditController controller = ExchangeCreditController.createUnordered(0);
        List<RecordingListener> listeners = recordingListeners(3);
        List<Stream> streams = listeners.stream().map(listener -> startStream(controller, listener)).toList();
        controller.setMemoryBudget(MB);
        streams.get(0).pageReady(512 * KB);
        streams.get(0).pagesReceived(512 * KB);

        // a smaller page that would fit waits behind a larger one that does not, so the larger one is not starved
        streams.get(1).pageReady(768 * KB);
        streams.get(2).pageReady(64 * KB);
        assertThat(listeners.get(1).grants()).isEmpty();
        assertThat(listeners.get(2).grants()).isEmpty();

        // a page larger than any page can be is rejected without disturbing the streams that wait
        assertThatThrownBy(() -> streams.get(0).pageReady(Integer.MAX_VALUE + 1L))
                .isInstanceOf(IllegalArgumentException.class);

        controller.pagesConsumed(512 * KB);
        assertThat(listeners.get(1).grants()).containsExactly(768L * KB);
        assertThat(listeners.get(2).grants()).containsExactly(64L * KB);
    }

    @Test
    public void testFinishedStreamIgnoresLateEvents()
    {
        ExchangeCreditController controller = ExchangeCreditController.createUnordered(MB);
        RecordingListener listener = new RecordingListener();
        Stream stream = startStream(controller, listener);
        stream.pagesReceived(128 * KB);

        // unused credit is released, while a page already received stays charged until it is consumed
        stream.finished();
        assertThat(controller.getReservedBytes()).isZero();
        assertThat(controller.getUsedBytes()).isEqualTo(128 * KB);

        // a late announcement gets no credit, and a late page is rejected
        stream.pageReady(512 * KB);
        assertThat(stream.pagesReceived(64 * KB)).isFalse();
        assertThat(listener.grants()).containsExactly(512L * KB);
        assertThat(controller.getUsedBytes()).isEqualTo(128 * KB);

        // a stream that finishes before it starts never gets credit
        RecordingListener unstartedListener = new RecordingListener();
        Stream unstarted = controller.createStream(unstartedListener);
        unstarted.finished();
        unstarted.pageReady(64 * KB);
        unstarted.start();
        assertThat(unstartedListener.grants()).isEmpty();
        assertThat(controller.getReservedBytes()).isZero();
    }

    @Test
    public void testReplacedProducerReleasesCredit()
    {
        // four streams leave too small a share of 1 MB for eager credit, so a stream is granted the page it announces
        ExchangeCreditController controller = ExchangeCreditController.createUnordered(0);
        List<RecordingListener> listeners = recordingListeners(4);
        List<Stream> streams = listeners.stream().map(listener -> startStream(controller, listener)).toList();
        controller.setMemoryBudget(MB);

        // a page larger than the budget is admitted while nothing else is buffered or on its way, and the next one waits for it
        streams.get(0).pageReady(4 * MB);
        streams.get(1).pageReady(4 * MB);
        assertThat(listeners.get(0).grants()).containsExactly(4L * MB);
        assertThat(listeners.get(1).grants()).isEmpty();

        // the node restarts before the page arrives, so its credit is released, and the waiting page takes its place
        assertThat(streams.get(0).producerReplaced()).isEqualTo(4 * MB);
        assertThat(listeners.get(1).grants()).containsExactly(4L * MB);
        assertThat(controller.getReservedBytes()).isEqualTo(4 * MB);

        // the task there announces its own page, which waits its turn, and is granted on top of the released credit
        streams.get(0).pageReady(4 * MB);
        assertThat(streams.get(1).pagesReceived(4 * MB)).isTrue();
        controller.pagesConsumed(4 * MB);
        assertThat(listeners.get(0).grants()).containsExactly(4L * MB, 8L * MB);
        assertThat(controller.getPeakBytes()).isEqualTo(4 * MB);
    }

    @Test
    public void testFailingListenerDoesNotWithholdOtherGrants()
    {
        ExchangeCreditController controller = ExchangeCreditController.createUnordered(0);
        RuntimeException firstFailure = new RuntimeException("first");
        RuntimeException secondFailure = new RuntimeException("second");
        startStream(controller, _ -> {
            throw firstFailure;
        });
        startStream(controller, _ -> {
            throw secondFailure;
        });
        RecordingListener listener = new RecordingListener();
        startStream(controller, listener);

        // all three streams are granted in one pass; the last still hears about its credit, and the failures are reported
        assertThatThrownBy(() -> controller.setMemoryBudget(3 * MB))
                .isSameAs(firstFailure)
                .satisfies(failure -> assertThat(failure.getSuppressed()).containsExactly(secondFailure));
        assertThat(listener.grants()).containsExactly(512L * KB);
    }

    @Test
    public void testMergeAlwaysAdmitsHeadPage()
    {
        ExchangeCreditController controller = ExchangeCreditController.createOrdered(MB);
        RecordingListener fastListener = new RecordingListener();
        RecordingListener slowListener = new RecordingListener();
        Stream fast = startStream(controller, fastListener);

        // the transport may report the slow stream's first page before the stream starts
        Stream slow = controller.createStream(slowListener);
        slow.pageReady(512 * KB);
        assertThat(slowListener.grantedBytes()).isZero();

        // the fast stream fills the budget, and announces a third page
        fast.pageReady(512 * KB);
        fast.pagesReceived(512 * KB);
        fast.pageReady(512 * KB);
        fast.pagesReceived(512 * KB);
        fast.pageReady(256 * KB);
        assertThat(fastListener.grantedBytes()).isEqualTo(MB);

        // the merge cannot proceed without the slow stream's head page, so it is granted beyond the budget
        slow.start();
        assertThat(slowListener.grantedBytes()).isEqualTo(512 * KB);
        assertThat(controller.getPeakBytes()).isEqualTo(MB + 512 * KB);

        // prefetching the fast stream waits until it fits within the budget again
        fast.pagesConsumed(512 * KB);
        assertThat(fastListener.grantedBytes()).isEqualTo(MB);
        slow.pagesReceived(512 * KB);
        slow.pagesConsumed(512 * KB);
        assertThat(fastListener.grantedBytes()).isEqualTo(MB + 256 * KB);

        // the merge holds the page it took as the slow stream's head, so the next page is prefetch and waits for the budget
        slow.pageReady(512 * KB);
        assertThat(slowListener.grantedBytes()).isEqualTo(512 * KB);

        // once the merge is done with that head and finds the stream empty, the next page is admitted beyond the budget
        slow.headNeeded();
        assertThat(slowListener.grantedBytes()).isEqualTo(MB);
    }

    @Test
    public void testMergePrefetchesLastConsumedStreamFirst()
    {
        ExchangeCreditController controller = ExchangeCreditController.createOrdered(MB);
        RecordingListener winningListener = new RecordingListener();
        RecordingListener otherListener = new RecordingListener();
        Stream other = startStream(controller, otherListener);
        Stream winning = startStream(controller, winningListener);

        // the merge takes a head page from each stream, and each stream buffers one more page, which fills the budget
        for (Stream stream : ImmutableList.of(winning, other)) {
            stream.pageReady(512 * KB);
            stream.pagesReceived(512 * KB);
            stream.pagesConsumed(512 * KB);
            stream.pageReady(512 * KB);
            stream.pagesReceived(512 * KB);
        }

        // the other stream announces its next page first, and both wait for memory
        other.pageReady(512 * KB);
        winning.pageReady(512 * KB);
        assertThat(otherListener.grantedBytes()).isEqualTo(MB);
        assertThat(winningListener.grantedBytes()).isEqualTo(MB);

        // the merge takes the winning stream's buffered page, so the memory it frees prefetches that stream ahead of the earlier announcement
        winning.pagesConsumed(512 * KB);
        assertThat(winningListener.grantedBytes()).isEqualTo(MB + 512 * KB);
        assertThat(otherListener.grantedBytes()).isEqualTo(MB);
    }

    @Test
    public void testMergeGrantsWinningStreamEagerCredit()
    {
        // a budget that gives each of two streams a window of 4 MB
        ExchangeCreditController controller = ExchangeCreditController.createOrdered(16 * MB);
        RecordingListener winningListener = new RecordingListener();
        RecordingListener otherListener = new RecordingListener();
        Stream other = startStream(controller, otherListener);
        Stream winning = startStream(controller, winningListener);

        // the merge takes a head page from each stream, and each stream is topped up to a window while the merge consumed from it last
        for (Stream stream : ImmutableList.of(other, winning)) {
            stream.pageReady(256 * KB);
            stream.pagesReceived(256 * KB);
            stream.pagesConsumed(256 * KB);
        }
        assertThat(otherListener.grantedBytes()).isEqualTo(256 * KB + 4 * MB);
        assertThat(winningListener.grantedBytes()).isEqualTo(256 * KB + 4 * MB);

        // the merge consumes from the winning stream, which sends several pages without announcing them,
        // and is topped up once it used half its window, while the other stream is not
        for (int i = 0; i < 8; i++) {
            winning.pagesReceived(256 * KB);
            winning.pagesConsumed(256 * KB);
        }
        assertThat(winningListener.grantedBytes()).isEqualTo(256 * KB + 6 * MB);
        assertThat(otherListener.grantedBytes()).isEqualTo(256 * KB + 4 * MB);
    }

    @Test
    public void testMergePrefetchContinuesPastStreamWaitingForMemory()
    {
        ExchangeCreditController controller = ExchangeCreditController.createOrdered(MB);
        RecordingListener winningListener = new RecordingListener();
        RecordingListener waitingListener = new RecordingListener();
        Stream winning = startStream(controller, winningListener);
        Stream holding = startStream(controller, new RecordingListener());
        Stream waiting = startStream(controller, waitingListener);

        // the merge takes a head page from each stream, one stream buffers a page the merge takes much later,
        // and another announces a page that does not fit in the memory left
        for (Stream stream : ImmutableList.of(waiting, holding, winning)) {
            stream.pageReady(256 * KB);
            stream.pagesReceived(256 * KB);
            stream.pagesConsumed(256 * KB);
        }
        holding.pageReady(512 * KB);
        holding.pagesReceived(512 * KB);
        waiting.pageReady(768 * KB);

        // the merge consumes from the winning stream, which is still prefetched in the memory left, however often the waiting stream is passed over
        for (int i = 0; i < 6; i++) {
            winning.pageReady(256 * KB);
            assertThat(winningListener.grantedBytes()).isEqualTo((i + 2) * 256L * KB);
            winning.pagesReceived(256 * KB);
            winning.pagesConsumed(256 * KB);
        }
        assertThat(waitingListener.grantedBytes()).isEqualTo(256 * KB);
    }

    @Test
    @Timeout(60)
    public void testSizeNotifyStaysWithinBudgetUnderHighFanIn()
            throws Exception
    {
        // registering every stream while paused keeps all credit exact, so the budget is never exceeded
        ExchangeCreditController controller = ExchangeCreditController.createUnordered(0);
        Ledger ledger = new Ledger();
        BlockingQueue<FakePage> buffer = new LinkedBlockingQueue<>();
        List<FakeUpstream> upstreams = startUpstreams(controller, ledger, 128, 8, MB, buffer::add);
        quiesce(upstreams, ledger);
        controller.setMemoryBudget(4 * MB);

        List<FakePage> consumed = consume(controller, ledger, buffer, 128 * 8);

        assertCompleted(controller, ledger, upstreams, consumed);
        assertPeakAtMost(controller, ledger, 4 * MB);
    }

    @Test
    @Timeout(60)
    public void testSkewedMergeDoesNotStall()
            throws Exception
    {
        int streamCount = 64;
        int pageBytes = 64 * KB;
        // the head pages alone need twice the budget
        ExchangeCreditController controller = ExchangeCreditController.createOrdered(2 * MB);
        Ledger ledger = new Ledger();
        List<BlockingQueue<FakePage>> buffers = new ArrayList<>();
        List<FakeUpstream> upstreams = new ArrayList<>();
        // one stream holds the 1,000 smallest keys, and each other stream holds a single larger key
        for (int i = 0; i < streamCount; i++) {
            BlockingQueue<FakePage> buffer = new LinkedBlockingQueue<>();
            buffers.add(buffer);
            List<FakePage> pages = i == 0 ? pages(0, 1000, pageBytes) : pages(1000 + i, 1, pageBytes);
            upstreams.add(startUpstream(controller, ledger, pages, buffer::add));
        }

        // the merge releases a page from the controller when it takes the page as a head, and the ledger counts the head until it is emitted
        List<FakePage> merged = new ArrayList<>();
        FakePage[] heads = new FakePage[streamCount];
        int[] remaining = upstreams.stream().mapToInt(FakeUpstream::pageCount).toArray();
        while (merged.size() < 1000 + streamCount - 1) {
            int next = -1;
            for (int i = 0; i < streamCount; i++) {
                if (heads[i] == null && remaining[i] > 0) {
                    Stream stream = upstreams.get(i).stream();
                    FakePage head = buffers.get(i).poll();
                    if (head == null) {
                        stream.headNeeded();
                        head = poll(ledger, buffers.get(i), "head page of stream " + i);
                    }
                    stream.pagesConsumed(head.bytes());
                    heads[i] = head;
                }
                if (heads[i] != null && (next == -1 || heads[i].key() < heads[next].key())) {
                    next = i;
                }
            }
            FakePage page = heads[next];
            heads[next] = null;
            remaining[next]--;
            ledger.consumed(page.bytes());
            merged.add(page);
        }

        assertCompleted(controller, ledger, upstreams, merged);
        assertThat(merged).isSortedAccordingTo(comparingLong(FakePage::key));
        assertThat(ledger.peakBytes()).isGreaterThan(2 * MB);
        assertPeakAtMost(controller, ledger, 2 * MB + streamCount * pageBytes);
    }

    @Test
    @Timeout(60)
    public void testZeroBudgetPausesUntilRestored()
            throws Exception
    {
        ExchangeCreditController controller = ExchangeCreditController.createUnordered(32 * MB);
        Ledger ledger = new Ledger();
        BlockingQueue<FakePage> buffer = new LinkedBlockingQueue<>();
        List<FakeUpstream> upstreams = startUpstreams(controller, ledger, 32, 64, 128 * KB, buffer::add);
        List<FakePage> consumed = new ArrayList<>(consume(controller, ledger, buffer, 512));

        // pages already granted still arrive; once they are consumed, the producers stay blocked
        controller.setMemoryBudget(0);
        quiesce(upstreams, ledger, () -> {
            FakePage page;
            while ((page = buffer.poll()) != null) {
                ledger.consumed(page.bytes());
                controller.pagesConsumed(page.bytes());
                consumed.add(page);
            }
        });
        assertThat(consumed).hasSizeLessThan(32 * 64);
        assertThat(controller.getUsedBytes()).isZero();

        controller.setMemoryBudget(32 * MB);
        consumed.addAll(consume(controller, ledger, buffer, 32 * 64 - consumed.size()));

        assertCompleted(controller, ledger, upstreams, consumed);
        assertPeakAtMost(controller, ledger, 32 * MB + 128 * KB);
    }

    @Test
    @Timeout(60)
    public void testStalledConsumerHoldsBackProducers()
            throws Exception
    {
        ExchangeCreditController controller = ExchangeCreditController.createUnordered(4 * MB);
        Ledger ledger = new Ledger();
        BlockingQueue<FakePage> buffer = new LinkedBlockingQueue<>();
        List<FakeUpstream> upstreams = startUpstreams(controller, ledger, 4, 64, 128 * KB, buffer::add);

        // with nothing consumed, the producers stop once the budget is full
        quiesce(upstreams, ledger);
        assertThat(buffer).hasSizeLessThan(4 * 64);
        assertThat(ledger.bytes()).isBetween(4L * MB - 128 * KB, 4L * MB + 128 * KB);

        List<FakePage> consumed = consume(controller, ledger, buffer, 4 * 64);

        assertCompleted(controller, ledger, upstreams, consumed);
        assertPeakAtMost(controller, ledger, 4 * MB + 128 * KB);
    }

    private static Stream startStream(ExchangeCreditController controller, CreditListener listener)
    {
        Stream stream = controller.createStream(listener);
        stream.start();
        return stream;
    }

    private static List<RecordingListener> recordingListeners(int count)
    {
        return IntStream.range(0, count)
                .mapToObj(_ -> new RecordingListener())
                .toList();
    }

    private List<FakeUpstream> startUpstreams(ExchangeCreditController controller, Ledger ledger, int upstreamCount, int pageCount, int pageBytes, Consumer<FakePage> buffer)
    {
        return IntStream.range(0, upstreamCount)
                .mapToObj(i -> startUpstream(controller, ledger, pages((long) i * pageCount, pageCount, pageBytes), buffer))
                .toList();
    }

    private FakeUpstream startUpstream(ExchangeCreditController controller, Ledger ledger, List<FakePage> pages, Consumer<FakePage> buffer)
    {
        FakeUpstream upstream = new FakeUpstream(newSequentialExecutor(executor), ledger, pages, buffer);
        upstream.start(controller);
        return upstream;
    }

    private static List<FakePage> pages(long firstKey, int count, int bytes)
    {
        return IntStream.range(0, count)
                .mapToObj(i -> new FakePage(firstKey + i, bytes))
                .toList();
    }

    private static List<FakePage> consume(ExchangeCreditController controller, Ledger ledger, BlockingQueue<FakePage> buffer, int pageCount)
            throws InterruptedException
    {
        List<FakePage> consumed = new ArrayList<>();
        while (consumed.size() < pageCount) {
            FakePage page = poll(ledger, buffer, "page " + consumed.size() + " of " + pageCount);
            ledger.consumed(page.bytes());
            controller.pagesConsumed(page.bytes());
            consumed.add(page);
        }
        return consumed;
    }

    private static FakePage poll(Ledger ledger, BlockingQueue<FakePage> buffer, String description)
            throws InterruptedException
    {
        FakePage page = buffer.poll(10, SECONDS);
        if (page == null) {
            ledger.assertNoFailure();
        }
        assertThat(page).describedAs(description).isNotNull();
        return page;
    }

    private static void quiesce(List<FakeUpstream> upstreams, Ledger ledger)
            throws Exception
    {
        quiesce(upstreams, ledger, () -> {});
    }

    /**
     * Waits until every upstream has run all its events, and none of them, nor the
     * consumer action, submitted new ones.
     */
    private static void quiesce(List<FakeUpstream> upstreams, Ledger ledger, Runnable consumer)
            throws Exception
    {
        long events;
        do {
            events = ledger.events();
            for (FakeUpstream upstream : upstreams) {
                upstream.awaitIdle();
            }
            consumer.run();
        }
        while (ledger.events() != events);
        ledger.assertNoFailure();
    }

    private static void assertCompleted(ExchangeCreditController controller, Ledger ledger, List<FakeUpstream> upstreams, List<FakePage> consumed)
            throws InterruptedException
    {
        ledger.assertNoFailure();
        for (FakeUpstream upstream : upstreams) {
            boolean finished = upstream.awaitFinished();
            ledger.assertNoFailure();
            assertThat(finished).isTrue();
        }
        long expectedKeySum = upstreams.stream().mapToLong(FakeUpstream::keySum).sum();
        assertThat(consumed.stream().mapToLong(FakePage::key).sum()).isEqualTo(expectedKeySum);
        assertThat(consumed).hasSize(upstreams.stream().mapToInt(FakeUpstream::pageCount).sum());
        assertThat(controller.getUsedBytes()).isZero();
        assertThat(controller.getReservedBytes()).isZero();
        assertThat(ledger.bytes()).isZero();
    }

    private static void assertPeakAtMost(ExchangeCreditController controller, Ledger ledger, long maxBytes)
    {
        assertThat(ledger.peakBytes()).isLessThanOrEqualTo(maxBytes);
        assertThat(controller.getPeakBytes()).isLessThanOrEqualTo(maxBytes);
    }

    private record FakePage(long key, int bytes) {}

    private static class RecordingListener
            implements CreditListener
    {
        private final List<Long> grants = new ArrayList<>();

        @Override
        public void grant(long grantedBytes)
        {
            grants.add(grantedBytes);
        }

        public List<Long> grants()
        {
            return grants;
        }

        public long grantedBytes()
        {
            return grants.isEmpty() ? 0 : grants.getLast();
        }
    }

    /**
     * Tracks, independently of the controller, the bytes the producers have been told
     * they may send plus the bytes delivered and not yet consumed. Also counts the
     * events submitted to the upstreams, and keeps the first failure one of them hit.
     */
    private static class Ledger
    {
        private final AtomicLong events = new AtomicLong();
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        @GuardedBy("this")
        private final Map<FakeUpstream, Long> grantedBytes = new HashMap<>();
        @GuardedBy("this")
        private final Set<FakeUpstream> finished = new HashSet<>();
        @GuardedBy("this")
        private long bytes;
        @GuardedBy("this")
        private long peakBytes;

        public synchronized void granted(FakeUpstream upstream, long grantedBytes)
        {
            long previousBytes = this.grantedBytes.getOrDefault(upstream, 0L);
            if (finished.contains(upstream) || grantedBytes <= previousBytes) {
                return;
            }
            this.grantedBytes.put(upstream, grantedBytes);
            bytes += grantedBytes - previousBytes;
            peakBytes = max(peakBytes, bytes);
        }

        public synchronized void consumed(long consumedBytes)
        {
            bytes -= consumedBytes;
        }

        public synchronized void finished(FakeUpstream upstream, long sentBytes)
        {
            // credit the producer never used is released
            finished.add(upstream);
            bytes -= grantedBytes.getOrDefault(upstream, 0L) - sentBytes;
        }

        public synchronized long bytes()
        {
            return bytes;
        }

        public synchronized long peakBytes()
        {
            return peakBytes;
        }

        public void eventSubmitted()
        {
            events.incrementAndGet();
        }

        public long events()
        {
            return events.get();
        }

        public void failed(Throwable throwable)
        {
            failure.compareAndSet(null, throwable);
        }

        public void assertNoFailure()
        {
            assertThat(failure.get()).describedAs("upstream failure").isNull();
        }
    }

    /**
     * A producer and the network between it and the consumer. Each upstream runs its events
     * in order on its own sequential executor, as one transport stream would.
     */
    private static class FakeUpstream
            implements CreditListener
    {
        private final Executor executor;
        private final Ledger ledger;
        private final Deque<FakePage> pages;
        private final int pageCount;
        private final long keySum;
        private final Consumer<FakePage> buffer;
        private final CountDownLatch finished = new CountDownLatch(1);

        private Stream stream;
        // confined to the executor
        private long grantedBytes;
        private long sentBytes;
        private boolean announced;

        private FakeUpstream(Executor executor, Ledger ledger, List<FakePage> pages, Consumer<FakePage> buffer)
        {
            this.executor = executor;
            this.ledger = ledger;
            this.pages = new ArrayDeque<>(pages);
            this.pageCount = pages.size();
            this.keySum = pages.stream().mapToLong(FakePage::key).sum();
            this.buffer = buffer;
        }

        public void start(ExchangeCreditController controller)
        {
            // created on the consumer's thread, so the consumer can use the stream at once
            stream = controller.createStream(this);
            run(() -> {
                // the first page is announced before the stream starts, as a transport may report it
                send();
                stream.start();
            });
        }

        public Stream stream()
        {
            return stream;
        }

        public int pageCount()
        {
            return pageCount;
        }

        public long keySum()
        {
            return keySum;
        }

        public boolean awaitFinished()
                throws InterruptedException
        {
            return finished.await(10, SECONDS);
        }

        /**
         * Waits for every event submitted so far to run.
         */
        public void awaitIdle()
                throws Exception
        {
            CompletableFuture.runAsync(() -> {}, executor).get(10, SECONDS);
        }

        @Override
        public void grant(long grantedBytes)
        {
            ledger.granted(this, grantedBytes);
            run(() -> {
                this.grantedBytes = max(this.grantedBytes, grantedBytes);
                send();
            });
        }

        private void send()
        {
            while (!pages.isEmpty() && pages.peek().bytes() <= grantedBytes - sentBytes) {
                FakePage page = pages.poll();
                sentBytes += page.bytes();
                announced = false;
                checkState(stream.pagesReceived(page.bytes()), "stream finished before its last page");
                buffer.accept(page);
            }
            if (!pages.isEmpty()) {
                if (!announced) {
                    announced = true;
                    stream.pageReady(pages.peek().bytes());
                }
            }
            else if (finished.getCount() > 0) {
                ledger.finished(this, sentBytes);
                stream.finished();
                finished.countDown();
            }
        }

        private void run(Runnable task)
        {
            executor.execute(() -> {
                try {
                    task.run();
                }
                catch (Throwable t) {
                    ledger.failed(t);
                    finished.countDown();
                }
            });
            // counted after the task is queued, so quiesce cannot miss a task it has not yet flushed
            ledger.eventSubmitted();
        }
    }
}
