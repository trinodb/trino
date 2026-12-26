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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.units.DataSize;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.v2.scheduler.DriverGate;
import io.trino.execution.v2.scheduler.DriverScheduler;
import io.trino.execution.v2.scheduler.DriverScheduler.DownstreamFinishedException;
import io.trino.operator.PageOrdering;
import io.trino.spi.Page;
import io.trino.spi.block.LongArrayBlock;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicReference;

import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.execution.v2.V2DriverHarness.operator;
import static io.trino.execution.v2.V2DriverHarness.sink;
import static io.trino.execution.v2.V2DriverHarness.source;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(30)
public class TestV2DriverBackpressure
{
    private enum Outcome
    {
        RESUME,
        CANCEL,
        FAIL,
    }

    @ParameterizedTest
    @EnumSource(Outcome.class)
    public void testBlockedFlush(Outcome outcome)
            throws Exception
    {
        try (var harness = V2DriverHarness.create()) {
            var topN = TopNOperator.createOperatorFactory(
                    1,
                    new PlanNodeId("top"),
                    ImmutableList.of(BIGINT),
                    ImmutableList.of(0),
                    2,
                    PageOrdering.comparatorOnly((left, leftPosition, right, rightPosition) ->
                            Long.compare(BIGINT.getLong(left.getBlock(0), leftPosition), BIGINT.getLong(right.getBlock(0), rightPosition))));
            var events = new ArrayList<String>();
            var credit = SettableFuture.<Void>create();
            var run = harness.submit(
                    ImmutableList.of(new Page(new LongArrayBlock(3, Optional.empty(), new long[] {3, 1, 2}))),
                    ImmutableList.of(topN, passThrough(events)),
                    endpoint -> batch -> {
                        events.add("waiting");
                        endpoint.await(credit, OUTPUT);
                        assertThat(batch.positionCount()).isEqualTo(2);
                        assertThat(BIGINT.getLong(batch.block(0), 0)).isOne();
                        assertThat(BIGINT.getLong(batch.block(0), 1)).isEqualTo(2);
                        events.add("published");
                        return true;
                    });

            run.assertBlocked(OUTPUT);
            // Only one slot exists. Require another driver to run while the result
            // page is still live and the consumer has granted no credit.
            harness.runPeer(() -> {
                assertThat(credit.isDone()).isFalse();
                assertThat(run.driver().isFullyBlocked()).isTrue();
                assertThat(run.localOperatorBytes(1)).isPositive();
            });

            switch (outcome) {
                case RESUME -> {
                    assertThat(credit.set(null)).isTrue();
                    run.awaitSuccess();
                    assertThat(events).containsExactly("waiting", "published", "finish", "close");
                }
                case CANCEL -> {
                    run.cancel();
                    assertThat(credit.set(null)).isTrue();
                    assertThat(events).containsExactly("waiting", "close");
                }
                case FAIL -> {
                    var failure = new IllegalStateException("output failed");
                    assertThat(credit.setException(failure)).isTrue();
                    run.assertFailedWith(failure);
                    assertThat(events).containsExactly("waiting", "close");
                }
            }
            assertThat(run.driver().getMemoryUsage()).isZero();
            assertThat(run.driver().isFullyBlocked()).isFalse();
        }
    }

    @ParameterizedTest
    @EnumSource(Outcome.class)
    public void testOwnedOutputRestoresLiveStateAfterMemoryWait(Outcome outcome)
            throws Exception
    {
        Page page = new Page(new LongArrayBlock(2, Optional.empty(), new long[] {1, 2}));
        long stateBytes = 37;
        long totalBytes = stateBytes + page.getRetainedSizeInBytes();
        try (var harness = V2DriverHarness.create(DataSize.ofBytes(totalBytes + 1));
                var pressure = MemoryPressureFixture.on(harness.task())) {
            var driver = harness.newDriver();
            pressure.hold(1);
            var pending = SettableFuture.<Void>create();
            var blocked = SettableFuture.<BlockedReason>create();
            var owner = new AtomicReference<DriverScheduler>();
            List<Page> emitted = new ArrayList<>();
            var result = harness.scheduler().submit(harness.scheduler().createGroup("producer"), 0, slot -> {
                try (var control = new DriverScheduler(driver, slot, reason -> {
                    blocked.set(reason);
                    return () -> {};
                }, _ -> {});
                        var lease = harness.task().getV2TaskMemory().newDriverLease(control::isHoldingHeadroom)) {
                    var accounting = new V2DriverAccounting(driver, lease);
                    driver.setV2Accounting(accounting);
                    control.bindMemoryLease(lease);
                    var stats = accounting.addOperator(0, new PlanNodeId("producer"), Optional.empty(), "producer");
                    owner.set(control);
                    var context = new ExecutionContext(driver, stats, control);
                    var memory = context.localMemoryContext();
                    memory.setBytes(stateBytes);
                    context.observe(pending);
                    try {
                        boolean more = context.emitOwned(output -> {
                            emitted.add(output.stablePage());
                            return false;
                        }, page, page.getRetainedSizeInBytes());
                        assertThat(more).isFalse();
                    }
                    finally {
                        // Check before lease close, which would otherwise mask a leaked
                        // output reservation or a premature release of the live state.
                        assertThat(memory.getBytes()).isEqualTo(stateBytes);
                        assertThat(driver.getMemoryUsage()).isEqualTo(stateBytes);
                        assertThat(harness.task().getMemoryReservation().toBytes()).isEqualTo(stateBytes + pressure.held());
                        assertThat(harness.memoryPool().getReservedBytes()).isEqualTo(stateBytes + pressure.held());
                    }
                }
            });

            assertThat(blocked.get(10, SECONDS)).isEqualTo(MEMORY);
            harness.runPeer(() -> {
                assertThat(driver.isFullyBlocked()).isTrue();
                assertThat(driver.getV2Accounting().operators().getFirst().operatorMemory().primarySlotBytesOpaque()).isEqualTo(totalBytes);
                assertThat(harness.memoryPool().getFreeBytes()).isZero();
                assertThat(emitted).isEmpty();
            });
            switch (outcome) {
                case RESUME -> {
                    pressure.relieve();
                    result.get(10, SECONDS);
                    assertThat(emitted).containsExactly(page);
                }
                case CANCEL -> {
                    owner.get().cancel();
                    assertThatThrownBy(() -> result.get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                }
                case FAIL -> {
                    var failure = new IllegalStateException("pending operation failed");
                    pending.setException(failure);
                    assertThatThrownBy(() -> result.get(10, SECONDS)).cause().isSameAs(failure);
                }
            }
            if (outcome != Outcome.RESUME) {
                assertThat(emitted).isEmpty();
            }
            assertThat(driver.getMemoryUsage()).isZero();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testOneReservationThroughMemoryAndOutputWait(boolean limit)
            throws Exception
    {
        Page page = new Page(new LongArrayBlock(3, Optional.empty(), new long[] {1, 2, 3}));
        long bytes = page.getRetainedSizeInBytes();
        try (var harness = V2DriverHarness.create(DataSize.ofBytes(bytes + 1));
                var pressure = MemoryPressureFixture.on(harness.task())) {
            pressure.hold(1);
            List<OperatorFactory> operators = limit
                    ? ImmutableList.of(operator(1, _ -> new LimitOperator(1)))
                    : ImmutableList.of();
            var credit = SettableFuture.<Void>create();
            var run = harness.submit(ImmutableList.of(page), operators, context -> borrowed -> {
                assertThat(borrowed.positionCount()).isEqualTo(limit ? 1 : 3);
                context.await(credit, OUTPUT);
                assertThat(BIGINT.getLong(borrowed.block(0), 0)).isOne();
                return true;
            });

            run.assertBlocked(MEMORY);
            harness.runPeer(() -> {
                // setBytes has already charged the page. A refused trySetBytes
                // creates neither an extra charge nor a reason to resume.
                assertThat(run.driver().isFullyBlocked()).isTrue();
                assertThat(run.driver().getMemoryUsage()).isEqualTo(bytes);
                assertThat(pressure.tryHold(2)).isFalse();
                assertThat(pressure.held()).isOne();
                assertThat(harness.memoryPool().getReservedBytes()).isEqualTo(bytes + 1);
                assertThat(harness.task().getMemoryReservation().toBytes()).isEqualTo(bytes + 1);
                assertThat(run.blocked().get()).isEqualTo(MEMORY);
                pressure.close();
            });

            run.assertBlocked(OUTPUT);
            harness.runPeer(() -> {
                // A bare page and a LIMIT region borrow the same backing storage.
                assertThat(run.driver().isFullyBlocked()).isTrue();
                assertThat(run.localOperatorBytes(0)).isEqualTo(bytes);
                assertThat(run.driver().getV2Accounting().operators().getLast().operatorMemory().primarySlotBytesOpaque()).isZero();
                assertThat(run.driver().getMemoryUsage()).isEqualTo(bytes);
                harness.assertReservation(bytes);
                credit.set(null);
            });

            run.awaitSuccess();
            harness.assertReservation(0);
        }
    }

    @Test
    public void testValuesReservesEachPageAgainAfterConsumerReturns()
            throws Exception
    {
        Page first = new Page(new LongArrayBlock(3, Optional.empty(), new long[] {1, 2, 3}));
        Page second = new Page(new LongArrayBlock(3, Optional.empty(), new long[] {4, 5, 6}));
        long bytes = first.getRetainedSizeInBytes();
        assertThat(second.getRetainedSizeInBytes()).isEqualTo(bytes);
        try (var harness = V2DriverHarness.create(DataSize.ofBytes(3 * bytes));
                var pressure = MemoryPressureFixture.on(harness.task())) {
            pressure.hold(2 * bytes - 1);
            List<Long> rows = new ArrayList<>();
            // Like a build, the sink keeps each page and charges it without waiting.
            var writer = harness.submit(ImmutableList.of(first, second), ImmutableList.of(), context -> batch -> {
                Page page = batch.stablePage();
                context.localMemoryContext().addBytes(page.getRetainedSizeInBytes());
                for (int position = 0; position < page.getPositionCount(); position++) {
                    rows.add(BIGINT.getLong(page.getBlock(0), position));
                }
                return true;
            });

            // VALUES dropped the first page's charge when the sink took it over, so the second
            // page is a new reservation that waits while the kept page fills the pool.
            writer.assertBlocked(MEMORY);
            assertThat(rows).containsExactly(1L, 2L, 3L);
            assertThat(writer.driver().getMemoryUsage()).isEqualTo(2 * bytes);
            pressure.close();
            writer.awaitSuccess();
            assertThat(rows).containsExactly(1L, 2L, 3L, 4L, 5L, 6L);
            harness.assertReservation(0);
        }
    }

    @ParameterizedTest
    @EnumSource(BlockedReason.class)
    public void testLastReaderStopsBlockedProducer(BlockedReason reason)
            throws Exception
    {
        try (var harness = V2DriverHarness.create(DataSize.ofBytes(1024))) {
            var driver = harness.newDriver();
            var dependency = SettableFuture.<Void>create();
            var lastReader = SettableFuture.<Void>create();
            var blocked = SettableFuture.<BlockedReason>create();
            var events = new ArrayList<String>();
            var input = source(context -> new Source()
            {
                @Override
                public void produce(OperatorOutput output)
                {
                    context.localMemoryContext().setBytes(1);
                    if (reason == SOURCE) {
                        context.await(dependency, SOURCE);
                    }
                    output.emitPage(new Page(1));
                }

                @Override
                public void close()
                {
                    events.add("close source");
                }
            });
            var transform = operator(1, context -> (page, output) -> {
                if (reason == OPERATOR) {
                    context.await(dependency, OPERATOR);
                }
                if (reason == MEMORY) {
                    context.localMemoryContext().setBytes(1023);
                    context.waitForMemory();
                }
                return output.emit(page);
            });
            var output = sink(3, context -> new Sink()
            {
                @Override
                public void start()
                {
                    context.control().stopWhen(lastReader);
                }

                @Override
                public boolean emit(Batch batch)
                {
                    if (reason == OUTPUT) {
                        context.await(dependency, OUTPUT);
                    }
                    throw new AssertionError("unexpected output");
                }

                @Override
                public void finish()
                {
                    throw new AssertionError("unexpected finish");
                }

                @Override
                public void close()
                {
                    events.add("close sink");
                }
            });
            var result = harness.scheduler().submit(harness.scheduler().createGroup("writer"), 0, schedulerContext -> {
                try (var control = new DriverScheduler(driver, schedulerContext, wait -> {
                    blocked.set(wait);
                    return () -> {};
                }, _ -> {})) {
                    Driver.run(driver, new DriverGate().bind(control), input, ImmutableList.of(transform, passThrough(events)), output, Optional.empty(), () -> {});
                }
            });

            assertThat(blocked.get(10, SECONDS)).isEqualTo(reason);
            harness.runPeer(() -> {
                assertThat(driver.isFullyBlocked()).isTrue();
                assertThat(driver.getMemoryUsage()).isEqualTo(reason == MEMORY ? 1024 : 1);
                assertThat(lastReader.set(null)).isTrue();
            });
            assertThatThrownBy(() -> result.get(10, SECONDS)).cause()
                    .isInstanceOf(DownstreamFinishedException.class)
                    .satisfies(stop -> assertThat(stop.getSuppressed()).isEmpty());

            // The interrupted driver cannot cancel the shared operation or
            // publish a result when it eventually completes.
            assertThat(dependency.set(null)).isTrue();
            assertThat(events).containsExactly("close source", "close sink", "close");
            assertThat(driver.isFullyBlocked()).isFalse();
            assertThat(driver.getMemoryUsage()).isZero();
        }
    }

    private static OperatorFactory passThrough(List<String> events)
    {
        return operator(2, _ -> new Operator()
        {
            @Override
            public boolean process(Batch input, OperatorOutput output)
            {
                return output.emit(input);
            }

            @Override
            public void finish(OperatorOutput output)
            {
                events.add("finish");
            }

            @Override
            public void close()
            {
                events.add("close");
            }
        });
    }
}
