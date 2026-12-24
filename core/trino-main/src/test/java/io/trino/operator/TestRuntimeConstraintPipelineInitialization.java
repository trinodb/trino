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
import com.google.common.util.concurrent.Uninterruptibles;
import io.airlift.json.JsonCodec;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.connector.TestingColumnHandle;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.SetBuilderOperator.SetBuilderOperatorFactory;
import io.trino.operator.SetBuilderOperator.SetSupplier;
import io.trino.operator.join.JoinBridgeManager;
import io.trino.operator.join.spilling.HashBuilderOperator.HashBuilderOperatorFactory;
import io.trino.operator.join.spilling.PartitionedLookupSourceFactory;
import io.trino.operator.project.PageProcessor;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.predicate.Domain;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.JoinCompiler;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Logical;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintContribution;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSubscription;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.CollectedConstraint;
import io.trino.sql.planner.runtimeconstraint.RuntimeMembershipPayload;
import io.trino.testing.NullOutputOperator.NullOutputOperatorFactory;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.function.Consumer;

import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.HashArraySizeSupplier.defaultHashArraySizeSupplier;
import static io.trino.operator.JoinOperatorType.innerJoin;
import static io.trino.operator.OperatorFactories.spillingJoin;
import static io.trino.operator.RuntimeConstraintRequest.ConsumptionScope.PRODUCER_OUTPUT;
import static io.trino.spi.predicate.Domain.all;
import static io.trino.spi.predicate.Domain.none;
import static io.trino.spi.predicate.Domain.singleValue;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spiller.PartitioningSpillerFactory.unsupportedPartitioningSpillerFactory;
import static io.trino.spiller.SingleStreamSpillerFactory.unsupportedSingleStreamSpillerFactory;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.runtimeconstraint.DistributedCompletionPolicy.UNION_ALL_PARTITIONS;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestRuntimeConstraintPipelineInitialization
{
    private static final RuntimeConstraintId CONSTRAINT_ID = new RuntimeConstraintId("join_7_key_0");

    @Test
    void testCapturesScanBindingAfterAllFactoriesAreConstructed()
    {
        TestingColumnHandle column = new TestingColumnHandle("orderkey");
        OperatorFactory scan = new ScanFactory(new PlanNodeId("scan"), ImmutableList.of(new TestingColumnHandle("ignored"), column));
        OperatorFactory projection = new ChannelMappingFactory(0, 1);
        OperatorFactory join = new OriginFactory(new RuntimeConstraintRequest(CONSTRAINT_ID, 0));

        DriverFactory driverFactory = new DriverFactory(0, true, false, ImmutableList.of(scan, projection, join), OptionalInt.empty());
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext();

        driverFactory.initializeRuntimeConstraints(context);

        assertThat(context.getScanBindings())
                .containsExactly(new RuntimeConstraintWiringContext.ScanBinding(
                        new PlanNodeId("scan"),
                        column,
                        new RuntimeConstraintRequest(CONSTRAINT_ID, 1)));
        assertThat(context.getStoppedRequests()).isEmpty();
        assertThat(context.getReport().scans())
                .containsExactly(new RuntimeConstraintWiringReport.ScanWiring(
                        new PlanNodeId("scan"),
                        ImmutableList.of(new RuntimeConstraintWiringReport.Binding(new RuntimeConstraintRequest(CONSTRAINT_ID, 1), column))));
    }

    @Test
    void testProjectionMapsBothComparisonChannels()
    {
        OperatorFactory projection = FilterAndProjectOperator.createOperatorFactory(
                0,
                new PlanNodeId("projection"),
                () -> new PageProcessor(Optional.empty(), ImmutableList.of()),
                ImmutableList.of(BIGINT, BIGINT, BIGINT),
                ImmutableList.of(OptionalInt.of(0), OptionalInt.of(2), OptionalInt.of(1)),
                DataSize.ofBytes(0),
                0);
        ImmutableList.Builder<RuntimeConstraintRequest> input = ImmutableList.builder();

        projection.propagateRuntimeConstraint(
                RuntimeConstraintRequest.comparisonDemand(0, 1, LESS_THAN, false),
                input::add,
                new RuntimeConstraintWiringContext());

        assertThat(input.build()).containsExactly(RuntimeConstraintRequest.comparisonDemand(0, 2, LESS_THAN, false));
    }

    @Test
    void testLateRequestStopsAfterDriverFactoryIsClosed()
    {
        DriverFactory driverFactory = new DriverFactory(
                0,
                false,
                true,
                ImmutableList.of(new TestingOperatorFactory() {}),
                OptionalInt.empty());
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext();
        RuntimeConstraintRequest request = new RuntimeConstraintRequest(CONSTRAINT_ID, 0);
        driverFactory.noMoreDrivers();

        driverFactory.propagateRuntimeConstraints(ImmutableList.of(request), context);

        assertThat(context.getStoppedRequests())
                .extracting(RuntimeConstraintWiringContext.StoppedRequest::request)
                .containsExactly(request);
    }

    @Test
    void testLateCollectionRequestIsNotAppliedAfterDriverFactoryIsClosed()
    {
        DriverFactory driverFactory = new DriverFactory(
                0,
                false,
                true,
                ImmutableList.of(new TestingOperatorFactory() {}),
                OptionalInt.empty());
        TaskRuntimeConstraintManager manager = createManager();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager);
        RuntimeConstraintRequest request = RuntimeConstraintRequest.collection(
                CONSTRAINT_ID,
                0,
                EQUAL,
                false,
                BIGINT,
                true);
        driverFactory.initializeRuntimeConstraints(context);
        context.registerOutput(ImmutableList.of(driverFactory));
        driverFactory.noMoreDrivers();

        manager.addRuntimeConstraintWiringRequests(ImmutableList.of(request));

        assertThat(context.getStoppedRequests())
                .extracting(RuntimeConstraintWiringContext.StoppedRequest::request)
                .containsExactly(request);
        assertThat(context.getReport().sources()).isEmpty();
        assertThat(context.getReport().appliedOutputRequests()).isEmpty();
        assertThat(context.getReport().rejectedOutputRequests()).containsExactly(request);
    }

    @Test
    void testCollectionWithMultipleOutputDriversIsRejected()
    {
        TaskRuntimeConstraintManager manager = createManager();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager);
        RuntimeConstraintOutputOperatorFactory output = new RuntimeConstraintOutputOperatorFactory(
                new NullOutputOperatorFactory(1, new PlanNodeId("output")),
                ImmutableList.of(0),
                new RuntimeConstraintCollectionLimits(10, DataSize.ofBytes(1_024), 10, DataSize.ofBytes(1_024)),
                new TypeOperators());
        DriverFactory unmatched = new DriverFactory(0, false, true, ImmutableList.of(output.duplicate()), OptionalInt.of(1));
        DriverFactory matched = new DriverFactory(1, true, true, ImmutableList.of(output), OptionalInt.empty());
        List<DriverFactory> drivers = ImmutableList.of(unmatched, matched);
        drivers.forEach(driver -> driver.initializeRuntimeConstraints(context));
        RuntimeConstraintRequest request = RuntimeConstraintRequest.collection(CONSTRAINT_ID, 0, EQUAL, false, BIGINT, false);
        manager.addRuntimeConstraintWiringRequests(ImmutableList.of(request));

        context.registerOutput(drivers);
        drivers.forEach(DriverFactory::noMoreDrivers);

        assertThat(context.getReport().rejectedOutputRequests()).containsExactly(request);
        assertThat(context.getReport().appliedOutputRequests()).isEmpty();
        assertThat(context.getReport().sources()).isEmpty();
        assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions()).isEmpty();
    }

    @Test
    void testConstraintReachesEveryOutputDriver()
    {
        TaskRuntimeConstraintManager manager = createManager();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager);
        TestingColumnHandle column = new TestingColumnHandle("key");
        PlanNodeId firstScan = new PlanNodeId("first");
        PlanNodeId secondScan = new PlanNodeId("second");
        List<DriverFactory> drivers = ImmutableList.of(
                new DriverFactory(0, true, true, ImmutableList.of(new ScanFactory(firstScan, ImmutableList.of(column))), OptionalInt.empty()),
                new DriverFactory(1, true, true, ImmutableList.of(new ScanFactory(secondScan, ImmutableList.of(column))), OptionalInt.empty()));
        drivers.forEach(driver -> driver.initializeRuntimeConstraints(context));
        context.registerOutput(drivers);
        RuntimeConstraintRequest request = new RuntimeConstraintRequest(CONSTRAINT_ID, 0);

        manager.addRuntimeConstraintWiringRequests(ImmutableList.of(request));

        assertThat(context.getScanBindings()).extracting(RuntimeConstraintWiringContext.ScanBinding::scanId).containsExactly(firstScan, secondScan);
        assertThat(context.getScanBindings()).allSatisfy(binding -> {
            assertThat(binding.column()).isEqualTo(column);
            assertThat(binding.request().constraintId()).isEqualTo(CONSTRAINT_ID);
            assertThat(binding.request().channel()).isZero();
            assertThat(binding.request().subscriptionId()).isPresent();
        });
        assertThat(context.getReport().appliedOutputRequests()).containsExactly(request);
        assertThat(context.getReport().rejectedOutputRequests()).isEmpty();
    }

    @Test
    void testLateConstraintRequestTraversesClosedDriverFactory()
    {
        DriverFactory driverFactory = new DriverFactory(
                0,
                false,
                true,
                ImmutableList.of(new ChannelMappingFactory(0, 1)),
                OptionalInt.empty());
        TaskRuntimeConstraintManager manager = createManager();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager);
        RuntimeConstraintRequest constraint = new RuntimeConstraintRequest(CONSTRAINT_ID, 0);
        RuntimeConstraintRequest collection = RuntimeConstraintRequest.collection(
                new RuntimeConstraintId("collection"),
                0,
                EQUAL,
                false,
                BIGINT,
                true);
        driverFactory.initializeRuntimeConstraints(context);
        context.registerOutput(ImmutableList.of(driverFactory));
        driverFactory.noMoreDrivers();

        manager.addRuntimeConstraintWiringRequests(ImmutableList.of(constraint, collection));

        assertThat(context.getStoppedRequests())
                .extracting(RuntimeConstraintWiringContext.StoppedRequest::request)
                .satisfiesExactlyInAnyOrder(
                        request -> {
                            assertThat(request.constraintId()).isEqualTo(CONSTRAINT_ID);
                            assertThat(request.channel()).isEqualTo(1);
                            assertThat(request.isConstraint()).isTrue();
                            assertThat(request.subscriptionId()).isPresent();
                        },
                        request -> assertThat(request).isEqualTo(collection));
        assertThat(context.getReport().appliedOutputRequests()).containsExactly(constraint);
        assertThat(context.getReport().rejectedOutputRequests()).containsExactly(collection);
    }

    @Test
    void testLateRequestIsAcknowledgedAfterPropagationCompletes()
    {
        BlockingFactory output = new BlockingFactory();
        DriverFactory driverFactory = new DriverFactory(
                0,
                false,
                true,
                ImmutableList.of(output),
                OptionalInt.empty());
        TaskRuntimeConstraintManager manager = createManager();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager);
        RuntimeConstraintRequest request = new RuntimeConstraintRequest(CONSTRAINT_ID, 0);
        driverFactory.initializeRuntimeConstraints(context);
        context.registerOutput(ImmutableList.of(driverFactory));

        CompletableFuture<Void> propagation = CompletableFuture.runAsync(() -> manager.addRuntimeConstraintWiringRequests(ImmutableList.of(request)));
        assertThat(Uninterruptibles.awaitUninterruptibly(output.propagationStarted, 10, SECONDS)).isTrue();
        assertThat(context.getReport().appliedOutputRequests()).isEmpty();

        output.allowPropagation.countDown();
        propagation.join();
        assertThat(context.getReport().appliedOutputRequests()).containsExactly(request);
    }

    @Test
    void testReportSnapshotConcurrentWithRemoteSourceBinding()
    {
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext();
        PlanFragmentId sourceFragment = new PlanFragmentId("source");
        CountDownLatch start = new CountDownLatch(1);
        int bindings = 10_000;

        CompletableFuture<Void> writer = CompletableFuture.runAsync(() -> {
            Uninterruptibles.awaitUninterruptibly(start);
            for (int index = 0; index < bindings; index++) {
                context.bindRemoteSource(
                        ImmutableList.of(sourceFragment),
                        new RuntimeConstraintRequest(new RuntimeConstraintId("constraint_" + index), 0));
            }
        });
        CompletableFuture<Void> reader = CompletableFuture.runAsync(() -> {
            Uninterruptibles.awaitUninterruptibly(start);
            for (int index = 0; index < bindings; index++) {
                context.getReport();
            }
        });

        start.countDown();
        CompletableFuture.allOf(writer, reader).join();

        assertThat(context.getReport().remoteRequests()).hasSize(bindings);
    }

    private static TaskRuntimeConstraintManager createManager()
    {
        LocalMemoryContext memoryContext = newSimpleAggregatedMemoryContext().newLocalMemoryContext("test");
        return new TaskRuntimeConstraintManager(
                new TaskId(new StageId(new QueryId("query"), 0), 0, 0),
                0,
                memoryContext,
                () -> {});
    }

    @Test
    void testCollectionStoppedAtBarrierIsRejected()
    {
        RuntimeConstraintRequest request = RuntimeConstraintRequest.collection(CONSTRAINT_ID, 0, EQUAL, false, BIGINT, false);
        OperatorFactory barrier = new TestingOperatorFactory() {};
        DriverFactory driverFactory = new DriverFactory(0, false, true, ImmutableList.of(barrier, new OriginFactory(request)), OptionalInt.empty());
        TaskRuntimeConstraintManager manager = createManager();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager);
        driverFactory.initializeRuntimeConstraints(context);
        context.registerOutput(ImmutableList.of(driverFactory));

        assertThat(context.getReport().rejectedOutputRequests()).containsExactly(request);
        manager.addRuntimeConstraintWiringRequests(ImmutableList.of(request));
        assertThat(context.getReport().rejectedOutputRequests()).containsExactly(request);
        assertThat(context.getReport().sources()).isEmpty();
    }

    @Test
    void testUnknownOperatorStopsRequest()
    {
        OperatorFactory scan = new ScanFactory(new PlanNodeId("scan"), ImmutableList.of(new TestingColumnHandle("orderkey")));
        OperatorFactory barrier = new TestingOperatorFactory() {};
        OperatorFactory join = new OriginFactory(new RuntimeConstraintRequest(CONSTRAINT_ID, 0));

        DriverFactory driverFactory = new DriverFactory(0, true, false, ImmutableList.of(scan, barrier, join), OptionalInt.empty());
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext();

        driverFactory.initializeRuntimeConstraints(context);

        assertThat(context.getScanBindings()).isEmpty();
        assertThat(context.getStoppedRequests())
                .extracting(RuntimeConstraintWiringContext.StoppedRequest::request)
                .containsExactly(new RuntimeConstraintRequest(CONSTRAINT_ID, 0));
        assertThat(context.getReport().scans())
                .containsExactly(new RuntimeConstraintWiringReport.ScanWiring(new PlanNodeId("scan"), ImmutableList.of()));
    }

    @Test
    void testFilteringSemiJoinDemandActivatesPhysicalSetProducer()
    {
        PlanNodeId semiJoinId = new PlanNodeId("semi_join");
        TestingColumnHandle column = new TestingColumnHandle("orderkey");
        TypeOperators typeOperators = new TypeOperators();
        SetBuilderOperatorFactory setBuilder = new SetBuilderOperatorFactory(
                0,
                semiJoinId,
                BIGINT,
                0,
                10,
                new JoinCompiler(typeOperators),
                typeOperators);
        SetSupplier setSupplier = setBuilder.getSetProvider();
        OperatorFactory semiJoin = HashSemiJoinOperator.createOperatorFactory(1, semiJoinId, setSupplier, ImmutableList.of(BIGINT), 0);
        OperatorFactory filter = new OriginFactory(RuntimeConstraintRequest.requireTrue(1));
        OperatorFactory scan = new ScanFactory(new PlanNodeId("scan"), ImmutableList.of(column));

        DriverFactory buildDriver = new DriverFactory(0, false, false, ImmutableList.of(setBuilder), OptionalInt.of(1));
        DriverFactory probeDriver = new DriverFactory(1, true, false, ImmutableList.of(scan, semiJoin, filter), OptionalInt.empty());
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext();

        buildDriver.initializeRuntimeConstraints(context);
        probeDriver.initializeRuntimeConstraints(context);
        context.finish();

        RuntimeConstraintId constraintId = RuntimeConstraintRequest.semiJoinConstraintId(semiJoinId);
        assertThat(context.getReport().sources())
                .containsExactly(new RuntimeConstraintWiringReport.Source(
                        semiJoinId,
                        ImmutableList.of(new CollectedConstraint(constraintId, 0)),
                        ImmutableList.of(BIGINT),
                        UNION_ALL_PARTITIONS,
                        false,
                        true));
        assertThat(context.getReport().scans())
                .containsExactly(new RuntimeConstraintWiringReport.ScanWiring(
                        new PlanNodeId("scan"),
                        ImmutableList.of(new RuntimeConstraintWiringReport.Binding(constraintId, column))));
    }

    @Test
    void testLateSemiJoinDemandRequestsNoBloomFilter()
    {
        // a filter on the semi join's output in a fragment above it reaches the semi join after its build completed its wiring
        PlanNodeId semiJoinId = new PlanNodeId("semi_join");
        TypeOperators typeOperators = new TypeOperators();
        SetBuilderOperatorFactory setBuilder = new SetBuilderOperatorFactory(
                0,
                semiJoinId,
                BIGINT,
                0,
                10,
                new JoinCompiler(typeOperators),
                typeOperators,
                new RuntimeConstraintCollectionLimits(10, DataSize.ofBytes(1_024), 10, DataSize.ofBytes(1_024)),
                UNION_ALL_PARTITIONS,
                Optional.of(new BloomFilterBuildSource(semiJoinId, ImmutableList.of(BIGINT), ImmutableList.of(0), 2, 1_024, 1, new NullSafeHashCompiler(typeOperators))));
        OperatorFactory semiJoin = HashSemiJoinOperator.createOperatorFactory(1, semiJoinId, setBuilder.getSetProvider(), ImmutableList.of(BIGINT), 0, true);
        OperatorFactory scan = new ScanFactory(new PlanNodeId("scan"), ImmutableList.of(new TestingColumnHandle("partkey")));
        DriverFactory buildDriver = new DriverFactory(0, false, false, ImmutableList.of(setBuilder), OptionalInt.of(1));
        DriverFactory probeDriver = new DriverFactory(1, true, true, ImmutableList.of(scan, semiJoin), OptionalInt.empty());
        TaskRuntimeConstraintManager manager = createManager();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager);
        buildDriver.initializeRuntimeConstraints(context);
        probeDriver.initializeRuntimeConstraints(context);
        context.finish();
        context.registerOutput(ImmutableList.of(probeDriver));

        manager.addRuntimeConstraintWiringRequests(ImmutableList.of(RuntimeConstraintRequest.requireTrue(1)));

        // the build registered no Bloom filter source, so the semi join requests no filter the probe side would wait for
        assertThat(context.getReport().sources()).isEmpty();
        assertThat(context.getStoppedRequests())
                .extracting(RuntimeConstraintWiringContext.StoppedRequest::request)
                .noneMatch(RuntimeConstraintRequest::isProducerOutputScoped);
    }

    @Test
    void testFilterDerivesRequiredTrueDemandFromConjunct()
    {
        Symbol semiJoinOutput = new Symbol(BOOLEAN, "semi_join_output");
        OperatorFactory filter = FilterAndProjectOperator.createOperatorFactory(
                0,
                new PlanNodeId("filter"),
                () -> new PageProcessor(Optional.empty(), ImmutableList.of()),
                ImmutableList.of(),
                ImmutableList.of(),
                ImmutableList.of(),
                Optional.of(new Logical(Logical.Operator.AND, ImmutableList.of(
                        semiJoinOutput.toSymbolReference(),
                        new Constant(BOOLEAN, true)))),
                ImmutableMap.of(semiJoinOutput, 3),
                DataSize.ofBytes(0),
                0);

        assertThat(filter.getInputRuntimeConstraints())
                .containsExactly(RuntimeConstraintRequest.requireTrue(3));
    }

    @Test
    void testFilterSkipsNullSafeDemandOfValuesUnequalToThemselves()
    {
        // IS NOT DISTINCT FROM matches NaN and structural values containing nulls, which = based runtime constraints do not
        for (Type type : List.of(DOUBLE, RowType.anonymousRow(INTEGER), new ArrayType(INTEGER), BIGINT)) {
            Symbol left = new Symbol(type, "left");
            Symbol right = new Symbol(type, "right");
            OperatorFactory filter = FilterAndProjectOperator.createOperatorFactory(
                    0,
                    new PlanNodeId("filter"),
                    () -> new PageProcessor(Optional.empty(), ImmutableList.of()),
                    ImmutableList.of(),
                    ImmutableList.of(),
                    ImmutableList.of(),
                    Optional.of(comparison(IDENTICAL, left.toSymbolReference(), right.toSymbolReference())),
                    ImmutableMap.of(left, 0, right, 1),
                    DataSize.ofBytes(0),
                    0);

            if (type.equals(BIGINT)) {
                assertThat(filter.getInputRuntimeConstraints())
                        .containsExactly(RuntimeConstraintRequest.comparisonDemand(0, 1, EQUAL, true));
            }
            else {
                assertThat(filter.getInputRuntimeConstraints()).as("%s", type).isEmpty();
            }
        }
    }

    @Test
    void testTupleMapsEveryLaneAsAUnit()
    {
        TestingColumnHandle first = new TestingColumnHandle("first");
        TestingColumnHandle second = new TestingColumnHandle("second");
        OperatorFactory scan = new ScanFactory(new PlanNodeId("scan"), ImmutableList.of(second, new TestingColumnHandle("ignored"), first));
        // the projection outputs scan channels 2 and 0 as plain references, which the planner gives their own type
        OperatorFactory projection = FilterAndProjectOperator.createOperatorFactory(
                0,
                new PlanNodeId("projection"),
                () -> new PageProcessor(Optional.empty(), ImmutableList.of()),
                ImmutableList.of(BIGINT, BIGINT),
                ImmutableList.of(OptionalInt.of(2), OptionalInt.of(0)),
                ImmutableList.of(Optional.of(BIGINT), Optional.of(BIGINT)),
                ImmutableList.of(),
                DataSize.ofBytes(0),
                0);
        RuntimeConstraintRequest tuple = RuntimeConstraintRequest.tuple(CONSTRAINT_ID, ImmutableList.of(0, 1), false);
        DriverFactory driverFactory = new DriverFactory(0, true, false, ImmutableList.of(scan, projection, new OriginFactory(tuple)), OptionalInt.empty());
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext();

        driverFactory.initializeRuntimeConstraints(context);

        assertThat(context.getStoppedRequests()).isEmpty();
        assertThat(context.getReport().scans())
                .containsExactly(new RuntimeConstraintWiringReport.ScanWiring(
                        new PlanNodeId("scan"),
                        ImmutableList.of(new RuntimeConstraintWiringReport.Binding(
                                RuntimeConstraintRequest.tuple(CONSTRAINT_ID, ImmutableList.of(2, 0), false),
                                first,
                                ImmutableList.of(second)))));
    }

    @Test
    void testTupleStopsWhereALaneIsConverted()
    {
        OperatorFactory scan = new ScanFactory(new PlanNodeId("scan"), ImmutableList.of(new TestingColumnHandle("first"), new TestingColumnHandle("second")));
        // the second lane is a cast of its INTEGER scan column, which a tuple cannot carry
        OperatorFactory projection = FilterAndProjectOperator.createOperatorFactory(
                0,
                new PlanNodeId("projection"),
                () -> new PageProcessor(Optional.empty(), ImmutableList.of()),
                ImmutableList.of(BIGINT, BIGINT),
                ImmutableList.of(OptionalInt.of(0), OptionalInt.of(1)),
                ImmutableList.of(Optional.of(BIGINT), Optional.of(INTEGER)),
                ImmutableList.of(),
                DataSize.ofBytes(0),
                0);
        RuntimeConstraintRequest tuple = RuntimeConstraintRequest.tuple(CONSTRAINT_ID, ImmutableList.of(0, 1), false);
        DriverFactory driverFactory = new DriverFactory(0, true, false, ImmutableList.of(scan, projection, new OriginFactory(tuple)), OptionalInt.empty());
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext();

        driverFactory.initializeRuntimeConstraints(context);

        assertThat(context.getReport().scans()).allSatisfy(wiring -> assertThat(wiring.bindings()).isEmpty());
        assertThat(context.getStoppedRequests()).extracting(RuntimeConstraintWiringContext.StoppedRequest::request).containsExactly(tuple);
    }

    @Test
    void testTupleRequestKeepsItsLanesTogether()
    {
        RuntimeConstraintRequest tuple = RuntimeConstraintRequest.tuple(CONSTRAINT_ID, ImmutableList.of(3, 5), true);
        assertThat(tuple.isTuple()).isTrue();
        assertThat(tuple.mapChannels(channel -> channel + 10).channels()).containsExactly(13, 15);
        assertThat(tuple.channelsMatch(channel -> channel == 3)).isFalse();
        assertThatThrownBy(() -> tuple.withChannel(0)).hasMessage("tuple requires every lane to be mapped");
        assertThatThrownBy(() -> tuple.withChannelAndTargetType(0, BIGINT)).hasMessage("a tuple lane cannot be cast");

        JsonCodec<RuntimeConstraintRequest> codec = JsonCodec.jsonCodec(RuntimeConstraintRequest.class);
        assertThat(codec.fromJson(codec.toJson(tuple.withSubscription(new RuntimeConstraintId("endpoint"))))).isEqualTo(tuple.withSubscription(new RuntimeConstraintId("endpoint")));
    }

    @Test
    void testScanStopsProducerOutputRequestWithoutSubscribing()
    {
        TestingColumnHandle column = new TestingColumnHandle("orderkey");
        OperatorFactory scan = new ScanFactory(new PlanNodeId("scan"), ImmutableList.of(new TestingColumnHandle("ignored"), column));
        RuntimeConstraintRequest request = new RuntimeConstraintRequest(CONSTRAINT_ID, 0).withConsumptionScope(PRODUCER_OUTPUT);
        DriverFactory driverFactory = new DriverFactory(0, true, false, ImmutableList.of(scan, new ChannelMappingFactory(0, 1), new OriginFactory(request)), OptionalInt.empty());
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(createManager());

        driverFactory.initializeRuntimeConstraints(context);

        // the scope survives routing and transport, and no operator it crosses subscribes to it
        assertThat(context.getStoppedRequests()).containsExactly(new RuntimeConstraintWiringContext.StoppedRequest("scan", request.withChannel(1)));
        assertThat(context.getScanBindings()).isEmpty();
        assertThat(context.getReport().subscriptionInputs()).isEmpty();
        assertThat(context.getReport().subscriptions()).isEmpty();
        JsonCodec<RuntimeConstraintRequest> codec = JsonCodec.jsonCodec(RuntimeConstraintRequest.class);
        assertThat(codec.fromJson(codec.toJson(request))).isEqualTo(request);
    }

    @Test
    void testFragmentOutputHandsProducerOutputRequestToItsOutputOperator()
    {
        List<RuntimeConstraintRequest> consumed = new ArrayList<>();
        OperatorFactory outputOperator = new TestingOperatorFactory()
        {
            @Override
            public void propagateRuntimeConstraint(RuntimeConstraintRequest request, Consumer<RuntimeConstraintRequest> input, RuntimeConstraintWiringContext context)
            {
                consumed.add(request);
                context.subscribe(request);
                input.accept(request);
            }
        };
        // the pipeline's channels are in the reverse of the output layout
        RuntimeConstraintOutputOperatorFactory output = new RuntimeConstraintOutputOperatorFactory(
                outputOperator,
                ImmutableList.of(1, 0),
                new RuntimeConstraintCollectionLimits(10, DataSize.ofBytes(1_024), 10, DataSize.ofBytes(1_024)),
                new TypeOperators());
        RuntimeConstraintRequest request = new RuntimeConstraintRequest(CONSTRAINT_ID, 0).withConsumptionScope(PRODUCER_OUTPUT);
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(createManager());
        ImmutableList.Builder<RuntimeConstraintRequest> upstream = ImmutableList.builder();

        output.propagateRuntimeConstraint(request, upstream::add, context);

        // the output operator gets the request in the output layout and subscribes, but cannot pass it below the output
        assertThat(consumed).containsExactly(request);
        assertThat(context.getReport().subscriptionInputs()).extracting(RuntimeConstraintSubscription.Input::constraintId).containsExactly(CONSTRAINT_ID);
        assertThat(upstream.build()).isEmpty();
        assertThat(context.getStoppedRequests()).extracting(RuntimeConstraintWiringContext.StoppedRequest::request).containsExactly(request);
    }

    @Test
    void testLocalExchangeFansOutLateRequestToEveryInputPipeline()
    {
        Object exchange = new Object();
        TestingColumnHandle first = new TestingColumnHandle("first");
        TestingColumnHandle second = new TestingColumnHandle("second");
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext();
        DriverFactory firstInput = new DriverFactory(
                0,
                true,
                false,
                ImmutableList.of(new ScanFactory(new PlanNodeId("first_scan"), ImmutableList.of(first)), new LocalSinkFactory(exchange, 0)),
                OptionalInt.empty());
        DriverFactory secondInput = new DriverFactory(
                1,
                true,
                false,
                ImmutableList.of(new ScanFactory(new PlanNodeId("second_scan"), ImmutableList.of(second)), new LocalSinkFactory(exchange, 0)),
                OptionalInt.empty());
        firstInput.initializeRuntimeConstraints(context);
        secondInput.initializeRuntimeConstraints(context);

        DriverFactory output = new DriverFactory(
                2,
                false,
                true,
                ImmutableList.of(new LocalSourceFactory(exchange), new OriginFactory(new RuntimeConstraintRequest(CONSTRAINT_ID, 0))),
                OptionalInt.empty());
        output.initializeRuntimeConstraints(context);

        assertThat(context.getScanBindings())
                .containsExactlyInAnyOrder(
                        new RuntimeConstraintWiringContext.ScanBinding(new PlanNodeId("first_scan"), first, new RuntimeConstraintRequest(CONSTRAINT_ID, 0)),
                        new RuntimeConstraintWiringContext.ScanBinding(new PlanNodeId("second_scan"), second, new RuntimeConstraintRequest(CONSTRAINT_ID, 0)));
    }

    @Test
    void testReplicatedCollectionIsCollectedAtFragmentOutput()
    {
        TypeOperators typeOperators = new TypeOperators();
        RuntimeConstraintOutputOperatorFactory output = new RuntimeConstraintOutputOperatorFactory(
                new TestingOperatorFactory() {},
                ImmutableList.of(0),
                new RuntimeConstraintCollectionLimits(10, DataSize.ofBytes(1_024), 10, DataSize.ofBytes(1_024)),
                typeOperators);
        RuntimeConstraintRequest request = RuntimeConstraintRequest.collection(
                CONSTRAINT_ID,
                0,
                EQUAL,
                false,
                BIGINT,
                true);
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext();
        ImmutableList.Builder<RuntimeConstraintRequest> upstream = ImmutableList.builder();

        output.propagateRuntimeConstraint(request, upstream::add, context);

        assertThat(upstream.build()).isEmpty();
        assertThat(context.getReport().sources())
                .containsExactly(new RuntimeConstraintWiringReport.Source(
                        request.collectionSourceId(),
                        ImmutableList.of(new CollectedConstraint(CONSTRAINT_ID, EQUAL, false, 0)),
                        ImmutableList.of(BIGINT),
                        UNION_ALL_PARTITIONS,
                        true));
    }

    @Test
    void testCollectionWithoutDriversReportsEmptyInput()
    {
        TaskRuntimeConstraintManager manager = createManager();
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager);
        RuntimeConstraintOutputOperatorFactory output = new RuntimeConstraintOutputOperatorFactory(
                new NullOutputOperatorFactory(1, new PlanNodeId("output")),
                ImmutableList.of(0),
                new RuntimeConstraintCollectionLimits(10, DataSize.ofBytes(1_024), 10, DataSize.ofBytes(1_024)),
                new TypeOperators());
        RuntimeConstraintRequest request = RuntimeConstraintRequest.collection(CONSTRAINT_ID, 0, EQUAL, false, BIGINT, false);
        output.propagateRuntimeConstraint(request, _ -> {}, context);

        output.noMoreOperators();

        assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions())
                .singleElement().satisfies(contribution -> assertThat(((RuntimeMembershipPayload) contribution.payload()).scalarDomains())
                        .containsExactly(none(BIGINT)));
    }

    @Test
    void testPartialLateCollectionCannotReplaceUnrestrictedContribution()
    {
        try (var executor = newCachedThreadPool();
                var scheduledExecutor = newScheduledThreadPool(1)) {
            TaskContext taskContext = createTaskContext(executor, scheduledExecutor, testSessionBuilder().build());
            PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
            TaskRuntimeConstraintManager manager = taskContext.getRuntimeConstraintManager();
            RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager);
            RuntimeConstraintOutputOperatorFactory output = new RuntimeConstraintOutputOperatorFactory(
                    new NullOutputOperatorFactory(1, new PlanNodeId("output")),
                    ImmutableList.of(0),
                    new RuntimeConstraintCollectionLimits(10, DataSize.ofBytes(1_024), 10, DataSize.ofBytes(1_024)),
                    new TypeOperators());
            Operator first = output.createOperator(pipelineContext.addDriverContext());
            first.addInput(new Page(createLongsBlock(11L)));
            first.finish();
            RuntimeConstraintRequest request = RuntimeConstraintRequest.collection(CONSTRAINT_ID, 0, EQUAL, false, BIGINT, false);

            output.propagateRuntimeConstraint(request, _ -> {}, context);
            long disabledSequence = manager.getContributionSequence();
            Operator second = output.createOperator(pipelineContext.addDriverContext());
            second.finish();
            output.noMoreOperators();

            assertThat(manager.getContributionSequence()).isEqualTo(disabledSequence);
            assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions())
                    .singleElement().satisfies(contribution -> assertThat(((RuntimeMembershipPayload) contribution.payload()).scalarDomains())
                            .containsExactly(all(BIGINT)));
        }
    }

    @Test
    void testCollectionInstalledAfterFactoryClosesBeforeInput()
    {
        try (var executor = newCachedThreadPool();
                var scheduledExecutor = newScheduledThreadPool(1)) {
            TaskContext taskContext = createTaskContext(executor, scheduledExecutor, testSessionBuilder().build());
            DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
            TaskRuntimeConstraintManager manager = taskContext.getRuntimeConstraintManager();
            RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager);
            RuntimeConstraintOutputOperatorFactory output = new RuntimeConstraintOutputOperatorFactory(
                    new NullOutputOperatorFactory(1, new PlanNodeId("output")),
                    ImmutableList.of(0),
                    new RuntimeConstraintCollectionLimits(10, DataSize.ofBytes(1_024), 10, DataSize.ofBytes(1_024)),
                    new TypeOperators());
            DriverFactory factory = new DriverFactory(
                    0,
                    true,
                    true,
                    ImmutableList.of(
                            new ValuesOperator.ValuesOperatorFactory(0, new PlanNodeId("values"), ImmutableList.of(new Page(createLongsBlock(11L)))),
                            output),
                    OptionalInt.empty());
            factory.initializeRuntimeConstraints(context);
            context.registerOutput(ImmutableList.of(factory));
            try (Driver driver = factory.createDriver(driverContext)) {
                factory.noMoreDrivers();
                RuntimeConstraintRequest request = RuntimeConstraintRequest.collection(CONSTRAINT_ID, 0, EQUAL, false, BIGINT, false);
                manager.addRuntimeConstraintWiringRequests(ImmutableList.of(request));
                assertThat(context.getReport().appliedOutputRequests()).containsExactly(request);
                assertThat(context.getStoppedRequests()).isEmpty();
                driver.processForNumberOfIterations(10);
                assertThat(driver.isFinished()).isTrue();
                assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions())
                        .singleElement().satisfies(contribution -> assertThat(((RuntimeMembershipPayload) contribution.payload()).scalarDomains())
                                .containsExactly(singleValue(BIGINT, 11L)));
            }
        }
    }

    @Test
    void testSpillingHashJoinWiresJoinKeyConstraints()
    {
        PlanNodeId joinId = new PlanNodeId("join");
        PlanNodeId buildScan = new PlanNodeId("build_scan");
        PlanNodeId probeScan = new PlanNodeId("probe_scan");
        TestingColumnHandle buildKey = new TestingColumnHandle("build_key");
        TestingColumnHandle probeKey = new TestingColumnHandle("probe_key");
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = spillingLookupSourceFactory();
        DriverFactory buildDriver = new DriverFactory(
                0,
                true,
                false,
                ImmutableList.of(
                        new ScanFactory(buildScan, ImmutableList.of(new TestingColumnHandle("build_value"), buildKey)),
                        spillingHashBuilder(joinId, lookupSourceFactory)),
                OptionalInt.of(1));
        // the join outputs the probe value, the probe key and the build value
        DriverFactory probeDriver = new DriverFactory(
                1,
                true,
                true,
                ImmutableList.of(
                        new ScanFactory(probeScan, ImmutableList.of(new TestingColumnHandle("probe_value"), probeKey)),
                        spillingLookupJoin(joinId, lookupSourceFactory),
                        new OriginFactory(new RuntimeConstraintRequest(CONSTRAINT_ID, 1))),
                OptionalInt.empty());
        RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext();

        buildDriver.initializeRuntimeConstraints(context);
        probeDriver.initializeRuntimeConstraints(context);

        RuntimeConstraintId joinKeyConstraint = RuntimeConstraintRequest.joinConstraintId(joinId, 0);
        assertThat(context.getReport().sources())
                .containsExactly(new RuntimeConstraintWiringReport.Source(
                        joinId,
                        ImmutableList.of(new CollectedConstraint(joinKeyConstraint, EQUAL, false, 0)),
                        ImmutableList.of(BIGINT),
                        UNION_ALL_PARTITIONS,
                        false,
                        true));
        assertThat(context.getScanBindings())
                .containsExactlyInAnyOrder(
                        // the join originates the equality with its build key on the probe key
                        new RuntimeConstraintWiringContext.ScanBinding(probeScan, probeKey, new RuntimeConstraintRequest(joinKeyConstraint, 1, EQUAL, false, BIGINT)),
                        // a constraint on the probe key output passes to the probe input and, for an inner join, to the build key
                        new RuntimeConstraintWiringContext.ScanBinding(probeScan, probeKey, new RuntimeConstraintRequest(CONSTRAINT_ID, 1)),
                        new RuntimeConstraintWiringContext.ScanBinding(buildScan, buildKey, new RuntimeConstraintRequest(CONSTRAINT_ID, 1)));
        assertThat(context.getStoppedRequests()).isEmpty();
    }

    @Test
    void testSpillingHashBuildCollectsJoinKeyValues()
    {
        try (var executor = newCachedThreadPool();
                var scheduledExecutor = newScheduledThreadPool(1)) {
            TaskContext taskContext = createTaskContext(executor, scheduledExecutor, testSessionBuilder().build());
            DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
            TaskRuntimeConstraintManager manager = taskContext.getRuntimeConstraintManager();
            RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager);
            HashBuilderOperatorFactory build = spillingHashBuilder(new PlanNodeId("join"), spillingLookupSourceFactory());

            assertThat(build.getInputRuntimeConstraints(context)).isEmpty();
            build.completeRuntimeConstraintWiring(context);
            Operator operator = build.createOperator(driverContext);
            build.noMoreOperators();
            operator.addInput(new Page(createLongsBlock(3L), createLongsBlock(7L)));
            operator.finish();

            // only the join key channel is collected
            assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions())
                    .singleElement().satisfies(contribution -> assertThat(((RuntimeMembershipPayload) contribution.payload()).scalarDomains())
                            .containsExactly(singleValue(BIGINT, 7L)));
        }
    }

    @Test
    void testSpillingHashBuildRelocatesCollectionUnderTaskRetry()
    {
        Session session = testSessionBuilder()
                .setSystemProperty("retry_policy", "TASK")
                .build();
        try (var executor = newCachedThreadPool();
                var scheduledExecutor = newScheduledThreadPool(1)) {
            TaskContext taskContext = createTaskContext(executor, scheduledExecutor, session);
            DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
            TaskRuntimeConstraintManager manager = taskContext.getRuntimeConstraintManager();
            RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager, true, null, null, null, session);
            PlanNodeId joinId = new PlanNodeId("join");
            HashBuilderOperatorFactory build = spillingHashBuilder(joinId, spillingLookupSourceFactory());

            assertThat(context.isTaskRetry()).isTrue();
            // the build input collects the join key instead of the build
            assertThat(build.getInputRuntimeConstraints(context))
                    .containsExactly(RuntimeConstraintRequest.collection(RuntimeConstraintRequest.joinConstraintId(joinId, 0), 1, EQUAL, false, BIGINT, false));
            build.completeRuntimeConstraintWiring(context);
            assertThat(context.getReport().sources()).isEmpty();

            Operator operator = build.createOperator(driverContext);
            build.noMoreOperators();
            operator.addInput(new Page(createLongsBlock(3L), createLongsBlock(7L)));
            operator.finish();

            assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions()).isEmpty();
        }
    }

    @Test
    void testCollectionRejectedByOperatorWithInputCompletesUnrestricted()
    {
        try (var executor = newCachedThreadPool();
                var scheduledExecutor = newScheduledThreadPool(1)) {
            TaskContext taskContext = createTaskContext(executor, scheduledExecutor, testSessionBuilder().build());
            PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
            TaskRuntimeConstraintManager manager = taskContext.getRuntimeConstraintManager();
            RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager);
            RuntimeConstraintOutputOperatorFactory output = new RuntimeConstraintOutputOperatorFactory(
                    new NullOutputOperatorFactory(1, new PlanNodeId("output")),
                    ImmutableList.of(0),
                    new RuntimeConstraintCollectionLimits(10, DataSize.ofBytes(1_024), 10, DataSize.ofBytes(1_024)),
                    new TypeOperators());
            Operator started = output.createOperator(pipelineContext.addDriverContext());
            Operator idle = output.createOperator(pipelineContext.addDriverContext());
            started.addInput(new Page(createLongsBlock(11L)));
            RuntimeConstraintRequest request = RuntimeConstraintRequest.collection(CONSTRAINT_ID, 0, EQUAL, false, BIGINT, false);

            output.propagateRuntimeConstraint(request, _ -> {}, context);

            // the operator that already consumed input cannot install the collection
            assertThat(context.getStoppedRequests())
                    .extracting(RuntimeConstraintWiringContext.StoppedRequest::request)
                    .containsExactly(request);
            assertThat(context.getReport().rejectedOutputRequests()).containsExactly(request);
            long disabledSequence = manager.getContributionSequence();

            // the collector installed on the idle operator cannot replace the unrestricted contribution
            idle.addInput(new Page(createLongsBlock(13L)));
            idle.finish();
            started.finish();
            output.noMoreOperators();

            assertThat(manager.getContributionSequence()).isEqualTo(disabledSequence);
            assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions())
                    .singleElement().satisfies(contribution -> assertThat(((RuntimeMembershipPayload) contribution.payload()).scalarDomains())
                            .containsExactly(all(BIGINT)));
        }
    }

    @Test
    void testCollectionExceedingDistinctValuesIsUnrestricted()
    {
        RuntimeConstraintCollectionLimits limits = new RuntimeConstraintCollectionLimits(1, DataSize.ofBytes(1_024), 0, DataSize.ofBytes(1_024));

        assertThat(collectOutput(limits, new Page(createLongsBlock(5L, 5L))))
                .containsExactly(singleValue(BIGINT, 5L));
        assertThat(collectOutput(limits, new Page(createLongsBlock(5L, 6L))))
                .containsExactly(all(BIGINT));
    }

    @Test
    void testCollectionExceedingSizePerOperatorIsUnrestricted()
    {
        RuntimeConstraintCollectionLimits limits = new RuntimeConstraintCollectionLimits(10, DataSize.ofBytes(1_024), 10, DataSize.ofBytes(1));

        assertThat(collectOutput(limits, new Page(createLongsBlock(11L))))
                .containsExactly(all(BIGINT));
    }

    @Test
    void testClosedCollectingOperatorWithoutFinishContributesNothing()
            throws Exception
    {
        try (var executor = newCachedThreadPool();
                var scheduledExecutor = newScheduledThreadPool(1)) {
            TaskContext taskContext = createTaskContext(executor, scheduledExecutor, testSessionBuilder().build());
            DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
            TaskRuntimeConstraintManager manager = taskContext.getRuntimeConstraintManager();
            RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager);
            RuntimeConstraintOutputOperatorFactory output = new RuntimeConstraintOutputOperatorFactory(
                    new NullOutputOperatorFactory(1, new PlanNodeId("output")),
                    ImmutableList.of(0),
                    new RuntimeConstraintCollectionLimits(10, DataSize.ofBytes(1_024), 10, DataSize.ofBytes(1_024)),
                    new TypeOperators());
            output.propagateRuntimeConstraint(RuntimeConstraintRequest.collection(CONSTRAINT_ID, 0, EQUAL, false, BIGINT, false), _ -> {}, context);
            Operator operator = output.createOperator(driverContext);
            output.noMoreOperators();
            operator.addInput(new Page(createLongsBlock(11L)));
            assertThat(operator.getOperatorContext().getOperatorMemoryContext().getUserMemory()).isPositive();

            // a cancelled driver closes its operators without finishing them
            operator.close();

            assertThat(operator.getOperatorContext().getOperatorMemoryContext().getUserMemory()).isZero();
            assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions()).isEmpty();
        }
    }

    @Test
    void testCollectionAddedAfterOperatorFinishedIsFinishedImmediately()
    {
        try (var executor = newCachedThreadPool();
                var scheduledExecutor = newScheduledThreadPool(1)) {
            TaskContext taskContext = createTaskContext(executor, scheduledExecutor, testSessionBuilder().build());
            DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
            TaskRuntimeConstraintManager manager = taskContext.getRuntimeConstraintManager();
            RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager);
            RuntimeConstraintOutputOperatorFactory output = new RuntimeConstraintOutputOperatorFactory(
                    new NullOutputOperatorFactory(1, new PlanNodeId("output")),
                    ImmutableList.of(0),
                    new RuntimeConstraintCollectionLimits(10, DataSize.ofBytes(1_024), 10, DataSize.ofBytes(1_024)),
                    new TypeOperators());
            Operator operator = output.createOperator(driverContext);
            operator.finish();
            assertThat(operator.isFinished()).isTrue();
            output.noMoreOperators();
            RuntimeConstraintRequest request = RuntimeConstraintRequest.collection(CONSTRAINT_ID, 0, EQUAL, false, BIGINT, false);

            output.propagateRuntimeConstraint(request, _ -> {}, context);

            // the only collector completes without input, so the collection completes without waiting for the operator
            assertThat(context.getStoppedRequests()).isEmpty();
            assertThat(manager.acknowledgeContributionsAndGetBatch(0).contributions())
                    .singleElement().satisfies(contribution -> assertThat(((RuntimeMembershipPayload) contribution.payload()).scalarDomains())
                            .containsExactly(none(BIGINT)));
        }
    }

    private static List<Domain> collectOutput(RuntimeConstraintCollectionLimits limits, Page page)
    {
        try (var executor = newCachedThreadPool();
                var scheduledExecutor = newScheduledThreadPool(1)) {
            TaskContext taskContext = createTaskContext(executor, scheduledExecutor, testSessionBuilder().build());
            DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
            TaskRuntimeConstraintManager manager = taskContext.getRuntimeConstraintManager();
            RuntimeConstraintWiringContext context = new RuntimeConstraintWiringContext(manager);
            RuntimeConstraintOutputOperatorFactory output = new RuntimeConstraintOutputOperatorFactory(
                    new NullOutputOperatorFactory(1, new PlanNodeId("output")),
                    ImmutableList.of(0),
                    limits,
                    new TypeOperators());
            output.propagateRuntimeConstraint(RuntimeConstraintRequest.collection(CONSTRAINT_ID, 0, EQUAL, false, BIGINT, false), _ -> {}, context);
            Operator operator = output.createOperator(driverContext);
            output.noMoreOperators();
            operator.addInput(page);
            operator.finish();

            List<RuntimeConstraintContribution> contributions = manager.acknowledgeContributionsAndGetBatch(0).contributions();
            assertThat(contributions).hasSize(1);
            return ((RuntimeMembershipPayload) contributions.getFirst().payload()).scalarDomains();
        }
    }

    private static JoinBridgeManager<PartitionedLookupSourceFactory> spillingLookupSourceFactory()
    {
        // the build has a value and a key channel, and outputs the value
        return new JoinBridgeManager<>(
                false,
                false,
                new PartitionedLookupSourceFactory(
                        ImmutableList.of(BIGINT, BIGINT),
                        ImmutableList.of(BIGINT),
                        ImmutableList.of(BIGINT),
                        1,
                        false,
                        new NullSafeHashCompiler(new TypeOperators())),
                ImmutableList.of(BIGINT));
    }

    private static HashBuilderOperatorFactory spillingHashBuilder(PlanNodeId joinId, JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory)
    {
        return new HashBuilderOperatorFactory(
                1,
                joinId,
                lookupSourceFactory,
                ImmutableList.of(0),
                ImmutableList.of(1),
                Optional.empty(),
                OptionalInt.empty(),
                ImmutableList.of(),
                100,
                new PagesIndex.TestingFactory(false),
                false,
                unsupportedSingleStreamSpillerFactory(),
                defaultHashArraySizeSupplier());
    }

    private static OperatorFactory spillingLookupJoin(PlanNodeId joinId, JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory)
    {
        // the probe has a value and a key channel, and outputs both
        return spillingJoin(
                innerJoin(false, false),
                false,
                2,
                joinId,
                lookupSourceFactory,
                ImmutableList.of(BIGINT, BIGINT),
                ImmutableList.of(1),
                Optional.empty(),
                OptionalInt.of(1),
                unsupportedPartitioningSpillerFactory(),
                new NullSafeHashCompiler(new TypeOperators()));
    }

    private static final class OriginFactory
            extends TestingOperatorFactory
    {
        private final RuntimeConstraintRequest request;

        private OriginFactory(RuntimeConstraintRequest request)
        {
            this.request = request;
        }

        @Override
        public List<RuntimeConstraintRequest> getInputRuntimeConstraints()
        {
            return ImmutableList.of(request);
        }
    }

    private static final class ChannelMappingFactory
            extends TestingOperatorFactory
    {
        private final int outputChannel;
        private final int inputChannel;

        private ChannelMappingFactory(int outputChannel, int inputChannel)
        {
            this.outputChannel = outputChannel;
            this.inputChannel = inputChannel;
        }

        @Override
        public void propagateRuntimeConstraint(
                RuntimeConstraintRequest request,
                Consumer<RuntimeConstraintRequest> input,
                RuntimeConstraintWiringContext context)
        {
            if (request.channel() != outputChannel) {
                context.stop(this, request);
                return;
            }
            input.accept(request.withChannel(inputChannel));
        }
    }

    private static final class BlockingFactory
            extends TestingOperatorFactory
    {
        private final CountDownLatch propagationStarted = new CountDownLatch(1);
        private final CountDownLatch allowPropagation = new CountDownLatch(1);

        @Override
        public void propagateRuntimeConstraint(
                RuntimeConstraintRequest request,
                Consumer<RuntimeConstraintRequest> input,
                RuntimeConstraintWiringContext context)
        {
            propagationStarted.countDown();
            assertThat(Uninterruptibles.awaitUninterruptibly(allowPropagation, 10, SECONDS)).isTrue();
            context.stop(this, request);
        }
    }

    private static final class ScanFactory
            extends TestingOperatorFactory
    {
        private final PlanNodeId scanId;
        private final List<TestingColumnHandle> columns;

        private ScanFactory(PlanNodeId scanId, List<TestingColumnHandle> columns)
        {
            this.scanId = scanId;
            this.columns = columns;
        }

        @Override
        public void propagateRuntimeConstraint(
                RuntimeConstraintRequest request,
                Consumer<RuntimeConstraintRequest> input,
                RuntimeConstraintWiringContext context)
        {
            context.bindScan(scanId, request.channels().stream().<ColumnHandle>map(columns::get).toList(), request);
        }

        @Override
        public void completeRuntimeConstraintWiring(RuntimeConstraintWiringContext context)
        {
            context.completeScan(scanId);
        }
    }

    private static final class LocalSourceFactory
            extends TestingOperatorFactory
    {
        private final Object exchange;

        private LocalSourceFactory(Object exchange)
        {
            this.exchange = exchange;
        }

        @Override
        public void propagateRuntimeConstraint(
                RuntimeConstraintRequest request,
                Consumer<RuntimeConstraintRequest> input,
                RuntimeConstraintWiringContext context)
        {
            context.bindLocalSource(exchange, request);
        }
    }

    private static final class LocalSinkFactory
            extends TestingOperatorFactory
    {
        private final Object exchange;
        private final int inputChannel;

        private LocalSinkFactory(Object exchange, int inputChannel)
        {
            this.exchange = exchange;
            this.inputChannel = inputChannel;
        }

        @Override
        public void propagateRuntimeConstraint(
                RuntimeConstraintRequest request,
                Consumer<RuntimeConstraintRequest> input,
                RuntimeConstraintWiringContext context)
        {
            input.accept(request.withChannel(inputChannel));
        }

        @Override
        public void registerRuntimeConstraintInput(Consumer<List<RuntimeConstraintRequest>> requests, RuntimeConstraintWiringContext context)
        {
            context.registerLocalConsumer(exchange, requests);
        }
    }

    private abstract static class TestingOperatorFactory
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
