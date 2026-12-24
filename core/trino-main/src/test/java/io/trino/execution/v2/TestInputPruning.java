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
import com.google.common.util.concurrent.AbstractFuture;
import com.google.common.util.concurrent.ForwardingListenableFuture.SimpleForwardingListenableFuture;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.units.DataSize;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.scheduler.DriverScheduler.DownstreamFinishedException;
import io.trino.metadata.Split;
import io.trino.operator.DriverContext;
import io.trino.plugin.base.util.UncheckedCloseable;
import io.trino.spi.Page;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.execution.v2.TestingBatches.batchOf;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@Timeout(30)
@TestInstance(PER_METHOD)
final class TestInputPruning
{
    private static final long POOL = 1024 * 1024;

    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-input-pruning-%s"));
    private final FairScheduler scheduler = FairScheduler.newInstance(1);
    private final DriverContext driver = V2DriverHarness.v2TaskContext(directExecutor(), executor, TEST_SESSION, DataSize.ofBytes(POOL))
            .addPipelineContext(0, true, true, false)
            .addDriverContext();
    private final List<String> events = new CopyOnWriteArrayList<>();
    private final SettableFuture<Void> proof = SettableFuture.create();

    @AfterEach
    void tearDown()
    {
        scheduler.close();
        executor.shutdownNow();
        assertThat(driver.getMemoryUsage()).isZero();
        assertThat(driver.isFullyBlocked()).isFalse();
    }

    private enum Binding
    {
        READY,
        DURING_BIND,
        STORED_FAILURE,
        FAILED_FACTORY,
    }

    @ParameterizedTest
    @EnumSource(Binding.class)
    void testBinding(Binding binding)
            throws Exception
    {
        var failure = new IllegalStateException("failure");
        if (binding != Binding.DURING_BIND) {
            proof.set(null);
        }
        var source = source(_ -> new Source()
        {
            @Override
            public void start(Optional<Split> split)
            {
                throw new AssertionError("unexpected start");
            }

            @Override
            public void produce(OperatorOutput output)
            {
                throw new AssertionError("unexpected read");
            }

            @Override
            public void checkForFailure()
            {
                events.add("check");
                if (binding == Binding.STORED_FAILURE) {
                    throw failure;
                }
            }

            @Override
            public void close()
            {
                events.add("close source");
            }
        });
        var first = operator(1, context -> {
            context.pruneInputWhen(proof);
            if (binding == Binding.DURING_BIND) {
                proof.set(null);
            }
            context.checkpoint();
            events.add("retain");
            return tracking(1);
        });
        var second = operator(2, context -> {
            context.localMemoryContext().setBytes(15);
            if (binding == Binding.FAILED_FACTORY) {
                throw failure;
            }
            return tracking(2);
        });

        var run = submit(source, first, second);
        switch (binding) {
            case READY, DURING_BIND -> {
                run.awaitSuccess();
                assertThat(events).containsExactly("retain", "bound", "check", "close source", "close 1", "finish 2", "close 2", "finish sink");
                assertThat(driver.getOperatorStats().getFirst().getGetOutputCalls()).isZero();
            }
            case STORED_FAILURE -> {
                assertFailure(run, failure);
                assertThat(events).containsExactly("retain", "bound", "check", "close source", "close 2", "close 1");
            }
            case FAILED_FACTORY -> {
                assertFailure(run, failure);
                assertThat(events).containsExactly("retain", "close source", "close 1");
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCompletedProofNeedsNoListener(boolean failed)
            throws Exception
    {
        var failure = new IllegalStateException("proof");
        if (failed) {
            proof.setException(failure);
        }
        else {
            proof.set(null);
        }
        var completed = new SimpleForwardingListenableFuture<>(proof)
        {
            @Override
            public void addListener(Runnable listener, Executor executor)
            {
                throw new AssertionError("listener for completed proof");
            }
        };
        var run = submit(source(_ -> _ -> {
            throw new AssertionError("unexpected read");
        }), proofOperator(1, completed));
        if (failed) {
            assertFailure(run, failure);
            assertThat(events).containsExactly("bound", "close 1");
        }
        else {
            run.awaitSuccess();
            assertThat(events).containsExactly("bound", "close 1", "finish sink");
        }
    }

    private enum Ordinary
    {
        EOF,
        LIMIT,
        PENDING,
    }

    @ParameterizedTest
    @EnumSource(Ordinary.class)
    void testOrdinaryCloseDoesNotCheckForAbandonment(Ordinary ordinary)
            throws Exception
    {
        var source = source(_ -> new Source()
        {
            @Override
            public void produce(OperatorOutput output)
            {
                if (ordinary == Ordinary.LIMIT) {
                    output.emitPage(new Page(2));
                }
            }

            @Override
            public void checkForFailure()
            {
                throw new AssertionError("ordinary close");
            }
        });
        var first = operator(1, context -> {
            if (ordinary == Ordinary.PENDING) {
                context.pruneInputWhen(proof);
            }
            return new Operator()
            {
                @Override
                public boolean process(Batch input, OperatorOutput output)
                {
                    events.add("limit");
                    return false;
                }

                @Override
                public void finish(OperatorOutput output)
                {
                    events.add("finish");
                }
            };
        });
        submit(source, first).awaitSuccess();
        assertThat(events).containsExactly("bound", ordinary == Ordinary.LIMIT ? "limit" : "finish", "finish sink");
        assertThat(proof.isDone()).isFalse();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPendingProofChecksDuringDelivery(boolean page)
            throws Exception
    {
        var checks = new AtomicInteger();
        var pending = new SimpleForwardingListenableFuture<>(proof)
        {
            @Override
            public boolean isDone()
            {
                checks.incrementAndGet();
                return super.isDone();
            }
        };
        var source = source(_ -> output -> {
            int before = checks.get();
            if (page) {
                assertThat(output.emitPage(new Page(4))).isTrue();
            }
            else {
                assertThat(output.emitFinal(batchOf(4))).isTrue();
            }
            // Check before and after acquire and on return to the producer.
            assertThat(checks.get() - before).isEqualTo(3);
        });
        var first = operator(1, context -> {
            context.pruneInputWhen(pending);
            return (input, _) -> {
                assertThat(input.positionCount()).isEqualTo(4);
                return true;
            };
        });
        submit(source, first).awaitSuccess();
        assertThat(driver.getOperatorStats().getFirst().getOutputPositions()).isEqualTo(4);
        assertThat(driver.getOperatorStats().get(1).getInputPositions()).isEqualTo(4);
    }

    private enum Retry
    {
        EMIT,
        CHECKPOINT,
        WAIT,
        RETURN,
    }

    @ParameterizedTest
    @EnumSource(Retry.class)
    void testSwallowedStop(Retry retry)
            throws Exception
    {
        var wait = SettableFuture.<Void>create();
        var source = source(_ -> output -> {
            output.emitFinal(batchOf(4));
            throw new AssertionError("returned to source");
        });
        var first = operator(1, context -> {
            context.pruneInputWhen(proof);
            return new Operator()
            {
                private Batch borrowed;

                @Override
                public boolean process(Batch input, OperatorOutput output)
                {
                    borrowed = input;
                    proof.set(null);
                    try {
                        context.checkpoint();
                        throw new AssertionError("missed proof");
                    }
                    catch (RuntimeException stop) {
                        assertThat(stop.getStackTrace()).isEmpty();
                        switch (retry) {
                            case EMIT -> assertThatThrownBy(() -> output.emit(input)).isSameAs(stop);
                            case CHECKPOINT -> assertThatThrownBy(context::checkpoint).isSameAs(stop);
                            case WAIT -> assertThatThrownBy(() -> context.await(wait, OPERATOR)).isSameAs(stop);
                            case RETURN -> {}
                        }
                        return true;
                    }
                    finally {
                        assertThat(input.positionCount()).isEqualTo(4);
                        events.add("unwind");
                    }
                }

                @Override
                public void finish(OperatorOutput output)
                {
                    throw new AssertionError("pruned finish");
                }

                @Override
                public void close()
                {
                    assertThatThrownBy(borrowed::positionCount).hasMessage("Batch used outside its call");
                    events.add("close");
                }
            };
        });
        submit(source, first, operator(2, _ -> tracking(2))).awaitSuccess();
        assertThat(wait.isDone()).isFalse();
        assertThat(events).containsExactly("bound", "unwind", "close", "finish 2", "close 2", "finish sink");
    }

    @Test
    void testSwallowedStopAfterConsumerReturnsFalse()
            throws Exception
    {
        var source = source(_ -> output -> {
            try {
                output.emitPage(new Page(4));
                throw new AssertionError("missed proof");
            }
            catch (RuntimeException stop) {
                assertThatThrownBy(() -> output.emitPage(new Page(5))).isSameAs(stop);
            }
        });
        var first = operator(1, context -> {
            context.pruneInputWhen(proof);
            return (_, _) -> {
                proof.set(null);
                return false;
            };
        });
        submit(source, first).awaitSuccess();
        assertThat(driver.getOperatorStats().getFirst().getOutputPositions()).isEqualTo(4);
        assertThat(events).containsExactly("bound", "finish sink");
    }

    private enum Race
    {
        PRUNE,
        FAILED_WAIT,
        FAILED_PROOF,
        FAILED_DURING_UNWIND,
        OBSERVED_DURING_UNWIND,
        WHOLE_DRIVER,
        CANCEL,
    }

    @ParameterizedTest
    @EnumSource(Race.class)
    void testBlockedSource(Race race)
            throws Exception
    {
        var read = SettableFuture.<Void>create();
        var observed = SettableFuture.<Void>create();
        var downstream = SettableFuture.<Void>create();
        var failure = new IllegalStateException("operation");
        var source = source(context -> new Source()
        {
            @Override
            public void produce(OperatorOutput output)
            {
                context.control().stopWhen(downstream);
                context.observe(observed);
                try {
                    context.await(read, SOURCE);
                    throw new AssertionError("read granted");
                }
                finally {
                    if (race == Race.FAILED_DURING_UNWIND) {
                        read.setException(failure);
                    }
                    if (race == Race.OBSERVED_DURING_UNWIND) {
                        observed.setException(failure);
                    }
                }
            }

            @Override
            public void checkForFailure()
            {
                events.add("check");
            }
        });
        var run = submit(source, proofOperator(1, proof), operator(2, _ -> tracking(2)));
        run.assertBlocked(SOURCE);
        var owner = run.owner().get(10, SECONDS);
        // Hold the only slot until both outcomes are visible to the driver.
        scheduler.submit(scheduler.createGroup("proof"), 0, _ -> {
            if (race == Race.FAILED_PROOF) {
                proof.setException(failure);
                return;
            }
            proof.set(null);
            switch (race) {
                case FAILED_WAIT -> read.setException(failure);
                case WHOLE_DRIVER -> downstream.set(null);
                case CANCEL -> owner.cancel();
                default -> {}
            }
            assertThat(events).containsExactly("bound");
        }).get(10, SECONDS);

        switch (race) {
            case PRUNE -> {
                run.awaitSuccess();
                assertThat(events).containsExactly("bound", "check", "close 1", "finish 2", "close 2", "finish sink");
            }
            case WHOLE_DRIVER -> assertThatThrownBy(() -> run.done().get(10, SECONDS)).hasCauseInstanceOf(DownstreamFinishedException.class);
            case CANCEL -> assertThatThrownBy(() -> run.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
            default -> assertFailure(run, failure);
        }
        if (race != Race.PRUNE) {
            assertThat(events).containsExactly("bound", "close 2", "close 1");
        }
        assertThat(read.isDone()).isEqualTo(race == Race.FAILED_WAIT || race == Race.FAILED_DURING_UNWIND);
    }

    @Test
    void testProofPublishedInsideWaitBeforeListenerDelivery()
            throws Exception
    {
        var delayed = new AtomicReference<Runnable>();
        var signal = new SimpleForwardingListenableFuture<>(proof)
        {
            @Override
            public void addListener(Runnable listener, Executor executor)
            {
                super.addListener(listener, delayed::set);
            }
        };
        var grant = SettableFuture.<Void>create();
        var reads = new AtomicInteger();
        var work = new SimpleForwardingListenableFuture<>(grant)
        {
            @Override
            public Void get()
                    throws InterruptedException, ExecutionException
            {
                super.get();
                reads.incrementAndGet();
                proof.set(null);
                return null;
            }
        };
        var source = source(context -> _ -> {
            context.await(work, MEMORY);
            throw new AssertionError("resumed source after proof");
        });
        var credit = SettableFuture.<Void>create();
        var suffix = operator(2, context -> finishOnly(output -> {
            context.await(credit, OPERATOR);
            output.emitPage(new Page(7));
        }));
        var run = submit(source, proofOperator(1, signal), suffix, proofOperator(3, SettableFuture.create()));
        run.assertBlocked(MEMORY);
        grant.set(null);
        run.assertBlocked(OPERATOR);
        assertThat(events).containsExactly("bound", "close 1");
        assertThat(reads.get()).isOne();
        scheduler.submit(scheduler.createGroup("late callback"), 0, _ -> {
            delayed.get().run();
            assertThat(run.blocked().get()).isEqualTo(OPERATOR);
            assertThat(driver.isFullyBlocked()).isTrue();
            credit.set(null);
        }).get(10, SECONDS);
        run.awaitSuccess();
        assertThat(events).containsExactly("bound", "close 1", "rows 7", "finish 3", "close 3", "finish sink");
    }

    @Test
    void testOnlyDeadInputIsInterrupted()
            throws Exception
    {
        var grant = SettableFuture.<Void>create();
        var source = source(_ -> output -> {
            output.emitPage(new Page(5));
            throw new AssertionError("source resumed");
        });
        var live = operator(2, context -> new Operator()
        {
            private Page retained;

            @Override
            public boolean process(Batch input, OperatorOutput output)
            {
                context.await(grant, OPERATOR);
                retained = input.stablePage();
                context.localMemoryContext().setBytes(retained.getRetainedSizeInBytes());
                context.waitForMemory();
                events.add("accepted");
                return true;
            }

            @Override
            public void finish(OperatorOutput output)
            {
                output.emitPage(retained);
            }
        });
        var run = submit(source, proofOperator(1, proof), live);
        run.assertBlocked(OPERATOR);
        scheduler.submit(scheduler.createGroup("proof"), 0, _ -> {
            proof.set(null);
            // With a direct executor a false wake would already have
            // retired the scheduler's blocked accounting.
            assertThat(run.blocked().get()).isEqualTo(OPERATOR);
            assertThat(driver.isFullyBlocked()).isTrue();
            assertThat(grant.isDone()).isFalse();
            grant.set(null);
        }).get(10, SECONDS);
        run.awaitSuccess();
        assertThat(events).containsExactly("bound", "accepted", "close 1", "rows 5", "finish sink");
    }

    @Test
    void testNestedPruningDuringFinish()
            throws Exception
    {
        var pendingListener = new AtomicReference<Runnable>();
        ListenableFuture<Void> pending = new AbstractFuture<>()
        {
            @Override
            public void addListener(Runnable listener, Executor executor)
            {
                assertThat(pendingListener.compareAndSet(null, listener)).isTrue();
                super.addListener(listener, executor);
            }
        };
        var later = SettableFuture.<Void>create();
        var work = SettableFuture.<Void>create();
        var credit = SettableFuture.<Void>create();
        var first = operator(1, context -> {
            context.pruneInputWhen(pending);
            return new Operator()
            {
                @Override
                public boolean process(Batch input, OperatorOutput output)
                {
                    throw new AssertionError("unexpected input");
                }

                @Override
                public void finish(OperatorOutput output)
                {
                    context.localMemoryContext().setBytes(POOL);
                    context.waitForMemory();
                    throw new AssertionError("memory granted");
                }

                @Override
                public void close()
                {
                    assertThat(context.memoryBlockedFuture().isDone()).isFalse();
                    events.add("close 1");
                }
            };
        });
        var middle = operator(3, context -> new Operator()
        {
            @Override
            public boolean process(Batch input, OperatorOutput output)
            {
                throw new AssertionError("unexpected input");
            }

            @Override
            public void finish(OperatorOutput output)
            {
                context.localMemoryContext().setBytes(23);
                context.await(work, OPERATOR);
                throw new AssertionError("work granted");
            }

            @Override
            public void close()
            {
                events.add("close 3");
            }
        });
        var last = operator(5, context -> finishOnly(output -> {
            // Inspect the live chain directly. A cleared memory counter
            // alone cannot establish that it dropped the operators.
            assertThat(context).extracting("chain.pruning").isNull();
            assertThat(context).extracting("chain.operators").isInstanceOfSatisfying(Object[].class, slots -> {
                assertThat(slots).hasSize(5);
                for (int i = 0; i < 4; i++) {
                    assertThat(slots[i]).isNull();
                }
                assertThat(slots[4]).isNotNull();
            });
            context.await(credit, OUTPUT);
            output.emitPage(new Page(7));
        }));

        var run = submit(source(_ -> _ -> {}), first, proofOperator(2, proof), middle, proofOperator(4, later), last);
        run.assertBlocked(MEMORY);
        assertThat(driver.getMemoryUsage()).isEqualTo(POOL);
        assertThat(pendingListener.get()).extracting("wakeup").isNotNull();
        proof.set(null);
        run.assertBlocked(OPERATOR);
        assertThat(driver.getMemoryUsage()).isEqualTo(23);
        assertThat(events).containsExactly("bound", "close 2", "close 1");
        assertThat(pendingListener.get()).extracting("wakeup").isNull();
        later.set(null);
        run.assertBlocked(OUTPUT);
        assertThat(events).containsExactly("bound", "close 2", "close 1", "close 4", "close 3");
        assertThat(driver.getMemoryUsage()).isZero();
        assertThat(work.isDone()).isFalse();
        assertThat(pending.isDone()).isFalse();
        credit.set(null);
        run.awaitSuccess();
        assertThat(events).containsExactly("bound", "close 2", "close 1", "close 4", "close 3", "rows 7", "finish sink");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCleanupFailureOnUnwind(boolean swallow)
    {
        var failure = new IllegalStateException("cleanup");
        var operation = new IllegalStateException("operation");
        var observed = SettableFuture.<Void>create();
        var source = source(context -> _ -> {
            context.observe(observed);
            UncheckedCloseable cleanup = () -> {
                if (swallow) {
                    observed.setException(operation);
                }
                throw failure;
            };
            try (cleanup) {
                proof.set(null);
                context.checkpoint();
            }
            catch (RuntimeException stop) {
                if (!swallow) {
                    throw stop;
                }
            }
        });
        var run = submit(source, proofOperator(1, proof));
        var cause = assertThatThrownBy(() -> run.done().get(10, SECONDS)).cause();
        if (swallow) {
            cause.isSameAs(operation);
        }
        cause.hasSuppressedException(failure);
        assertThat(events).containsExactly("bound", "close 1");
    }

    @Test
    void testReplacementFailureKeepsCleanupFaults()
    {
        var operation = new IllegalStateException("operation");
        var first = new IllegalStateException("first cleanup");
        var last = new IllegalStateException("last cleanup");
        var source = source(context -> _ -> {
            UncheckedCloseable closeLast = () -> {
                throw last;
            };
            UncheckedCloseable sameFailure = () -> {
                throw operation;
            };
            UncheckedCloseable closeFirst = () -> {
                throw first;
            };
            try (closeLast; sameFailure; closeFirst) {
                proof.set(null);
                context.checkpoint();
                throw new AssertionError("missed proof");
            }
            catch (RuntimeException _) {
                throw operation;
            }
        });
        var run = submit(source, proofOperator(1, proof));
        assertFailure(run, operation);
        assertThat(operation.getSuppressed()).containsExactly(first, last);
        assertThat(events).containsExactly("bound", "close 1");
    }

    @Test
    void testCloseFailureDoesNotRetryOrFinish()
    {
        var failure = new IllegalStateException("close");
        var first = operator(1, context -> {
            context.localMemoryContext().setBytes(23);
            return new Operator()
            {
                @Override
                public boolean process(Batch input, OperatorOutput output)
                {
                    throw new AssertionError("unexpected input");
                }

                @Override
                public void close()
                {
                    events.add("close 1");
                    throw failure;
                }
            };
        });
        proof.set(null);
        var run = submit(source(_ -> _ -> {}), first, proofOperator(2, proof), operator(3, _ -> tracking(3)));
        assertFailure(run, failure);
        assertThat(events).containsExactly("bound", "close 2", "close 1", "close 3");
    }

    @Test
    void testSwallowedStopAtSourceReturn()
    {
        var failure = new IllegalStateException("stored");
        var source = source(context -> new Source()
        {
            @Override
            public void produce(OperatorOutput output)
            {
                proof.set(null);
                try {
                    context.checkpoint();
                    throw new AssertionError("expected stop");
                }
                catch (RuntimeException _) {
                    return;
                }
            }

            @Override
            public void checkForFailure()
            {
                throw failure;
            }
        });
        var run = submit(source, proofOperator(1, proof));
        assertFailure(run, failure);
        assertThat(events).containsExactly("bound", "close 1");
    }

    @Test
    void testOnlyOwnerConsumesUnwind()
    {
        var outer = new InputPruning(() -> 0, () -> {});
        var inner = new InputPruning(() -> 0, () -> {});
        outer.register(0, proof);
        inner.register(0, SettableFuture.create());
        boolean pruned = outer.run(() -> {
            inner.run(() -> {
                proof.set(null);
                outer.checkProducer(0);
            });
            throw new AssertionError("inner boundary swallowed foreign stop");
        });
        assertThat(pruned).isTrue();
    }

    @Test
    void testObservedFailureAtFinalReturn()
    {
        var failure = new IllegalStateException("observed");
        var observed = SettableFuture.<Void>create();
        var sink = new EndpointFactory<Sink>(2, new PlanNodeId("sink"), "sink", context -> new Sink()
        {
            @Override
            public boolean emit(Batch batch)
            {
                throw new AssertionError("unexpected output");
            }

            @Override
            public void finish()
            {
                context.observe(observed);
                observed.setException(failure);
            }
        });
        proof.set(null);
        var run = TestingExchangeDriver.submit(scheduler, driver, source(_ -> _ -> {}), ImmutableList.of(proofOperator(1, proof)), sink, () -> {});
        assertFailure(run, failure);
        assertThat(events).containsExactly("close 1");
    }

    private TestingExchangeDriver submit(EndpointFactory<Source> source, OperatorFactory... operators)
    {
        var sink = new EndpointFactory<Sink>(operators.length + 1, new PlanNodeId("sink"), "sink", _ -> new Sink()
        {
            @Override
            public boolean emit(Batch batch)
            {
                events.add("rows " + batch.positionCount());
                return true;
            }

            @Override
            public void finish()
            {
                events.add("finish sink");
            }
        });
        return TestingExchangeDriver.submit(scheduler, driver, source, ImmutableList.copyOf(operators), sink, () -> events.add("bound"));
    }

    private static EndpointFactory<Source> source(Function<ExecutionContext, Source> factory)
    {
        return new EndpointFactory<>(0, new PlanNodeId("source"), "source", factory);
    }

    private static OperatorFactory operator(int index, Function<ExecutionContext, Operator> factory)
    {
        return new OperatorFactory(index, new PlanNodeId("op" + index), "op" + index, factory);
    }

    private OperatorFactory proofOperator(int index, ListenableFuture<Void> signal)
    {
        return operator(index, context -> {
            context.pruneInputWhen(signal);
            return tracking(index);
        });
    }

    // An operator that receives no input and only produces from finish
    private static Operator finishOnly(Consumer<OperatorOutput> finish)
    {
        return new Operator()
        {
            @Override
            public boolean process(Batch input, OperatorOutput output)
            {
                throw new AssertionError("unexpected input");
            }

            @Override
            public void finish(OperatorOutput output)
            {
                finish.accept(output);
            }
        };
    }

    private Operator tracking(int index)
    {
        return new Operator()
        {
            @Override
            public boolean process(Batch input, OperatorOutput output)
            {
                return output.emit(input);
            }

            @Override
            public void finish(OperatorOutput output)
            {
                events.add("finish " + index);
            }

            @Override
            public void close()
            {
                events.add("close " + index);
            }
        };
    }

    private static void assertFailure(TestingExchangeDriver run, RuntimeException failure)
    {
        assertThatThrownBy(() -> run.done().get(10, SECONDS)).cause().isSameAs(failure);
    }
}
