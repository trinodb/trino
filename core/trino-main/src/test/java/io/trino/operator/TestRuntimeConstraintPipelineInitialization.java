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
import com.google.common.collect.ImmutableMap;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.configuration.secrets.SecretsResolver;
import io.airlift.tracing.Tracing;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.OpenTelemetry;
import io.trino.connector.CatalogServiceProvider;
import io.trino.exchange.ExchangeManagerConfig;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.operator.ExchangeOperator.ExchangeOperatorFactory;
import io.trino.operator.exchange.LocalExchange;
import io.trino.operator.exchange.LocalExchangeSinkOperator.LocalExchangeSinkOperatorFactory;
import io.trino.operator.exchange.LocalExchangeSourceOperator.LocalExchangeSourceOperatorFactory;
import io.trino.operator.project.PageProcessor;
import io.trino.spi.QueryId;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintHub;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.CollectedConstraint;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.RemoteRequest;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.Source;
import io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilterBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.CountDownLatch;
import java.util.function.Consumer;
import java.util.function.Function;

import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.RuntimeConstraintRequest.bloomFilter;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilter.BLOCK_BYTES;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestRuntimeConstraintPipelineInitialization
{
    private static final PlanNodeId JOIN = new PlanNodeId("join");
    private static final PlanNodeId OTHER_JOIN = new PlanNodeId("other");
    private static final PlanFragmentId FIRST_FRAGMENT = new PlanFragmentId("2");
    private static final PlanFragmentId SECOND_FRAGMENT = new PlanFragmentId("3");

    @Test
    void testRequestReachesProducingFragmentsAcrossProjectionAndLocalExchange()
    {
        TaskRuntimeConstraintManager manager = createManager();
        List<RuntimeConstraintRequest> stoppedRequests = new ArrayList<>();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager, TEST_SESSION, stoppedRequests::add);
        LocalExchange localExchange = localExchange();
        // the first input swaps the exchange's columns through plain references, and the second feeds them unchanged
        DriverFactory firstInput = new DriverFactory(
                0,
                true,
                false,
                ImmutableList.of(
                        exchange(FIRST_FRAGMENT),
                        projection(OptionalInt.of(1), OptionalInt.of(0)),
                        new LocalExchangeSinkOperatorFactory(localExchange.createSinkFactory(), 2, new PlanNodeId("sink"), Function.identity(), ImmutableList.of(0, 1))),
                OptionalInt.empty());
        DriverFactory secondInput = new DriverFactory(
                1,
                true,
                false,
                ImmutableList.of(
                        exchange(SECOND_FRAGMENT),
                        new LocalExchangeSinkOperatorFactory(localExchange.createSinkFactory(), 1, new PlanNodeId("sink"), Function.identity(), ImmutableList.of(0, 1))),
                OptionalInt.empty());
        DriverFactory probe = new DriverFactory(
                2,
                false,
                true,
                ImmutableList.of(
                        new LocalExchangeSourceOperatorFactory(0, new PlanNodeId("source"), localExchange),
                        new OriginFactory(bloomFilter(JOIN, ImmutableList.of(0, 1)))),
                OptionalInt.empty());

        // a pipeline feeding the local exchange receives the request whether it is wired before or after the probe
        firstInput.initializeRuntimeConstraints(context);
        probe.initializeRuntimeConstraints(context);
        secondInput.initializeRuntimeConstraints(context);

        // the tuple's lanes stay together, in the order of each producing fragment's rows
        assertThat(manager.getWiringReport().remoteRequests()).containsExactlyInAnyOrder(
                new RemoteRequest(ImmutableList.of(FIRST_FRAGMENT), bloomFilter(JOIN, ImmutableList.of(1, 0))),
                new RemoteRequest(ImmutableList.of(SECOND_FRAGMENT), bloomFilter(JOIN, ImmutableList.of(0, 1))));
        assertThat(stoppedRequests).isEmpty();
    }

    @Test
    void testTupleStopsWhereALaneIsComputed()
    {
        TaskRuntimeConstraintManager manager = createManager();
        List<RuntimeConstraintRequest> stoppedRequests = new ArrayList<>();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager, TEST_SESSION, stoppedRequests::add);
        RuntimeConstraintRequest request = bloomFilter(JOIN, ImmutableList.of(0, 1));
        DriverFactory probe = new DriverFactory(
                0,
                true,
                true,
                ImmutableList.of(exchange(FIRST_FRAGMENT), projection(OptionalInt.of(0), OptionalInt.empty()), new OriginFactory(request)),
                OptionalInt.empty());

        probe.initializeRuntimeConstraints(context);

        // the computed lane stops the whole tuple, so not even the plain lane reaches the exchange
        assertThat(manager.getWiringReport().remoteRequests()).isEmpty();
        assertThat(stoppedRequests).containsExactly(request);
    }

    @Test
    void testOutputAppliesOnlyRequestsItSubscribesTo()
    {
        TaskRuntimeConstraintManager manager = createManager();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager, TEST_SESSION);
        RuntimeConstraintRequest consumed = bloomFilter(JOIN, ImmutableList.of(0));
        RuntimeConstraintRequest stopped = bloomFilter(OTHER_JOIN, ImmutableList.of(0));
        DriverFactory output = new DriverFactory(0, true, true, ImmutableList.of(new SubscribingOutputFactory(consumed)), OptionalInt.empty());
        output.initializeRuntimeConstraints(context);
        context.registerOutput(ImmutableList.of(output));
        // the coordinator sends requests as other tasks report them, after the output creates its last operator, and
        // then the driver factory holds no operator factory; only the wiring holds the output's
        output.noMoreDrivers();
        assertThatThrownBy(() -> output.initializeRuntimeConstraints(context))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("runtime constraints are wired only while the task is planned");

        // a request for the subscribed join's constraint on other channels is not the request the output applies
        RuntimeConstraintRequest otherChannels = bloomFilter(JOIN, ImmutableList.of(1));
        manager.addWiringRequests(ImmutableList.of(consumed, otherChannels, stopped));
        manager.addWiringRequests(ImmutableList.of(consumed));

        assertThat(manager.getWiringReport().appliedOutputRequests()).containsExactly(consumed);
        assertThat(manager.getWiringReport().rejectedOutputRequests()).containsExactly(otherChannels, stopped);
        assertThat(manager.getSnapshot(consumed.constraintId())).isPresent();
        assertThat(manager.getSnapshot(stopped.constraintId())).isEmpty();
    }

    @Test
    @Timeout(10)
    void testResentRequestWaitsForTheSubscription()
            throws InterruptedException
    {
        // the coordinator resends a request while the output still subscribes to it, and the resent request waits for the
        // subscription rather than finding the request bound and being rejected
        TaskRuntimeConstraintManager manager = createManager();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager, TEST_SESSION);
        RuntimeConstraintRequest consumed = bloomFilter(JOIN, ImmutableList.of(0));
        CountDownLatch subscribing = new CountDownLatch(1);
        CountDownLatch resent = new CountDownLatch(1);
        SubscribingOutputFactory pausingOutput = new SubscribingOutputFactory(consumed, () -> {
            subscribing.countDown();
            awaitUninterruptibly(resent);
        });
        context.registerOutput(ImmutableList.of(new DriverFactory(0, true, true, ImmutableList.of(pausingOutput), OptionalInt.empty())));
        Thread first = new Thread(() -> manager.addWiringRequests(ImmutableList.of(consumed)));
        first.start();
        subscribing.await();
        Thread second = new Thread(() -> manager.addWiringRequests(ImmutableList.of(consumed)));
        second.start();
        assertEventually(new Duration(10, SECONDS), () -> assertThat(second.getState()).isEqualTo(Thread.State.BLOCKED));
        resent.countDown();
        first.join();
        second.join();
        assertThat(manager.getWiringReport().appliedOutputRequests()).containsExactly(consumed);
        assertThat(manager.getWiringReport().rejectedOutputRequests()).isEmpty();
    }

    @Test
    void testOperatorRegistersSourceWhileTaskIsPlanned()
    {
        TaskRuntimeConstraintManager manager = createManager();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager, TEST_SESSION);
        Source source = new Source(
                JOIN,
                ImmutableList.of(new CollectedConstraint(RuntimeConstraintRequest.bloomFilterConstraintId(JOIN))),
                Optional.of("bloom"),
                OptionalLong.of(1024));
        DriverFactory build = new DriverFactory(0, true, false, ImmutableList.of(new SourceRegisteringFactory(source)), OptionalInt.empty());

        build.initializeRuntimeConstraints(context);
        build.completeRuntimeConstraintWiring(context);
        SplitBlockBloomFilterBuilder filter = new SplitBlockBloomFilterBuilder(BLOCK_BYTES);
        filter.insert(new long[] {42}, 1);
        context.addContribution(source, PartitionedBloomPayload.ofPartition(1, ImmutableList.of(BIGINT), context.taskId().partitionId(), filter.build()));

        // the contribution is grouped under the source the hub registers, and bounded by its budget
        assertThat(manager.getWiringReport().sources()).containsExactly(source);
        assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions()).singleElement().satisfies(contribution -> {
            assertThat(contribution.bindingId()).isEqualTo(RuntimeConstraintHub.dynamicBindingId(JOIN, Optional.of("bloom")));
            assertThat(contribution.maxRetainedBytes()).isEqualTo(source.maxRetainedBytes());
        });
    }

    private static TaskRuntimeConstraintManager createManager()
    {
        return new TaskRuntimeConstraintManager(
                new TaskId(new StageId(new QueryId("query"), 1), 0, 0),
                0,
                newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"),
                () -> {});
    }

    static OperatorFactory exchange(PlanFragmentId sourceFragmentId)
    {
        return new ExchangeOperatorFactory(
                0,
                new PlanNodeId("exchange"),
                (_, _, _, _, _, _) -> {
                    throw new UnsupportedOperationException();
                },
                createTestingPagesSerdeFactory(NONE),
                RetryPolicy.NONE,
                new ExchangeManagerRegistry(OpenTelemetry.noop(), Tracing.noopTracer(), new SecretsResolver(ImmutableMap.of()), new ExchangeManagerConfig()),
                ImmutableList.of(BIGINT, BIGINT),
                ImmutableList.of(sourceFragmentId));
    }

    private static OperatorFactory projection(OptionalInt firstInputChannel, OptionalInt secondInputChannel)
    {
        return FilterAndProjectOperator.createOperatorFactory(
                1,
                new PlanNodeId("projection"),
                () -> new PageProcessor(Optional.empty(), ImmutableList.of()),
                ImmutableList.of(BIGINT, BIGINT),
                ImmutableList.of(firstInputChannel, secondInputChannel),
                DataSize.ofBytes(0),
                0,
                OptionalLong.empty());
    }

    private static LocalExchange localExchange()
    {
        NullSafeHashCompiler hashCompiler = new NullSafeHashCompiler(new TypeOperators());
        return new LocalExchange(
                new PartitionFunctionProvider(hashCompiler, CatalogServiceProvider.fail()),
                TEST_SESSION,
                1,
                SINGLE_DISTRIBUTION,
                OptionalInt.empty(),
                ImmutableList.of(),
                ImmutableList.of(),
                DataSize.of(1, MEGABYTE),
                newSimpleAggregatedMemoryContext(),
                hashCompiler,
                DataSize.of(32, MEGABYTE),
                () -> 0L);
    }

    static final class OriginFactory
            extends TestingOperatorFactory
    {
        private final RuntimeConstraintRequest request;

        OriginFactory(RuntimeConstraintRequest request)
        {
            this.request = request;
        }

        @Override
        public List<RuntimeConstraintRequest> getInputRuntimeConstraints()
        {
            return ImmutableList.of(request);
        }
    }

    private static final class SubscribingOutputFactory
            extends TestingOperatorFactory
    {
        private final RuntimeConstraintRequest request;
        private final Runnable beforeSubscribe;
        @GuardedBy("this")
        private boolean bound;

        private SubscribingOutputFactory(RuntimeConstraintRequest request)
        {
            this(request, () -> {});
        }

        private SubscribingOutputFactory(RuntimeConstraintRequest request, Runnable beforeSubscribe)
        {
            this.request = request;
            this.beforeSubscribe = beforeSubscribe;
        }

        /// Like the partitioned output, binds the request once, and leaves a repeated one to the first subscription.
        @Override
        public void propagateRuntimeConstraint(RuntimeConstraintRequest request, Consumer<RuntimeConstraintRequest> input, RuntimeConstraintWiringContext context)
        {
            if (!request.equals(this.request)) {
                context.stop(request);
                return;
            }
            synchronized (this) {
                if (bound) {
                    return;
                }
                bound = true;
            }
            beforeSubscribe.run();
            context.subscribe(request);
        }
    }

    private static final class SourceRegisteringFactory
            extends TestingOperatorFactory
    {
        private final Source source;

        private SourceRegisteringFactory(Source source)
        {
            this.source = source;
        }

        @Override
        public void completeRuntimeConstraintWiring(RuntimeConstraintWiringContext context)
        {
            context.registerSource(source);
        }
    }

    abstract static class TestingOperatorFactory
            implements OperatorFactory
    {
        @Override
        public Operator createOperator(DriverContext driverContext)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void noMoreOperators() {}

        @Override
        public OperatorFactory duplicate()
        {
            return this;
        }
    }
}
