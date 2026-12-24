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
package io.trino.operator.join.nonspilling;

import com.google.common.collect.ImmutableList;
import io.airlift.units.DataSize;
import io.trino.RowPagesBuilder;
import io.trino.operator.Driver;
import io.trino.operator.DriverContext;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.OperatorFactory;
import io.trino.operator.PagesIndex;
import io.trino.operator.PipelineContext;
import io.trino.operator.TaskContext;
import io.trino.operator.ValuesOperator;
import io.trino.operator.exchange.LocalExchange;
import io.trino.operator.exchange.LocalExchange.HashCarry;
import io.trino.operator.exchange.LocalExchangeSinkOperator;
import io.trino.operator.exchange.LocalExchangeSourceOperator.LocalExchangeSourceOperatorFactory;
import io.trino.operator.join.InternalJoinFilterFunction;
import io.trino.operator.join.JoinBridgeManager;
import io.trino.operator.join.LookupSource;
import io.trino.operator.join.StandardJoinFilterFunction;
import io.trino.operator.join.nonspilling.HashBuilderOperator.HashBuilderOperatorFactory;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.JoinFilterFunctionCompiler;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.function.Function;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.HashArraySizeSupplier.incrementalLoadFactorHashArraySizeSupplier;
import static io.trino.operator.JoinOperatorType.innerJoin;
import static io.trino.operator.OperatorFactories.join;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static java.util.Objects.requireNonNull;

public final class JoinTestUtils
{
    private static final int PARTITION_COUNT = 4;
    private static final NullSafeHashCompiler HASH_COMPILER = new NullSafeHashCompiler(new TypeOperators());

    private JoinTestUtils() {}

    public static OperatorFactory innerJoinOperatorFactory(
            JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager,
            RowPagesBuilder probePages,
            List<Integer> hashChannels,
            boolean hasFilter)
    {
        return innerJoinOperatorFactory(lookupSourceFactoryManager, probePages, hashChannels, false, hasFilter);
    }

    public static OperatorFactory innerJoinOperatorFactory(
            JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager,
            RowPagesBuilder probePages,
            List<Integer> hashChannels,
            boolean outputSingleMatch,
            boolean hasFilter)
    {
        return join(
                innerJoin(outputSingleMatch, false),
                true,
                0,
                new PlanNodeId("test"),
                lookupSourceFactoryManager,
                hasFilter,
                probePages.getTypes(),
                hashChannels,
                Optional.empty(),
                HASH_COMPILER);
    }

    public static void instantiateBuildDrivers(BuildSideSetup buildSideSetup, TaskContext taskContext)
    {
        PipelineContext buildPipeline = taskContext.addPipelineContext(1, true, true, false);
        List<Driver> buildDrivers = new ArrayList<>();
        for (int i = 0; i < buildSideSetup.getPartitionCount(); i++) {
            DriverContext buildDriverContext = buildPipeline.addDriverContext();
            HashBuilderOperator buildOperator = buildSideSetup.getBuildOperatorFactory().createOperator(buildDriverContext);
            Driver driver = Driver.createDriver(
                    buildDriverContext,
                    buildSideSetup.getBuildSideSourceOperatorFactory().createOperator(buildDriverContext),
                    buildOperator);
            buildDrivers.add(driver);
        }

        buildSideSetup.setDrivers(buildDrivers);
    }

    public static BuildSideSetup setupBuildSide(
            PartitionFunctionProvider partitionFunctionProvider,
            boolean parallelBuild,
            TaskContext taskContext,
            RowPagesBuilder buildPages,
            List<Integer> hashChannels,
            Optional<InternalJoinFilterFunction> filterFunction)
    {
        return setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, hashChannels, filterFunction, true);
    }

    public static BuildSideSetup setupBuildSide(
            PartitionFunctionProvider partitionFunctionProvider,
            boolean parallelBuild,
            TaskContext taskContext,
            RowPagesBuilder buildPages,
            List<Integer> hashChannels,
            Optional<InternalJoinFilterFunction> filterFunction,
            boolean enableSingleChannelBigintLookupSource)
    {
        return setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, hashChannels, filterFunction, enableSingleChannelBigintLookupSource, false);
    }

    public static BuildSideSetup setupBuildSide(
            PartitionFunctionProvider partitionFunctionProvider,
            boolean parallelBuild,
            TaskContext taskContext,
            RowPagesBuilder buildPages,
            List<Integer> hashChannels,
            Optional<InternalJoinFilterFunction> filterFunction,
            boolean enableSingleChannelBigintLookupSource,
            boolean carryHashes)
    {
        Optional<JoinFilterFunctionCompiler.JoinFilterFunctionFactory> filterFunctionFactory = filterFunction
                .map(function -> (_, addresses, pages) -> new StandardJoinFilterFunction(function, addresses, pages));

        int partitionCount = parallelBuild ? PARTITION_COUNT : 1;
        List<Type> types = buildPages.getTypes();
        List<Type> hashChannelTypes = hashChannels.stream()
                .map(types::get)
                .collect(toImmutableList());
        LocalExchange localExchange = new LocalExchange(
                partitionFunctionProvider,
                taskContext.getSession(),
                partitionCount,
                FIXED_HASH_DISTRIBUTION,
                OptionalInt.empty(),
                hashChannels,
                hashChannelTypes,
                carryHashes ? HashCarry.JOIN_BUILD : HashCarry.NONE,
                DataSize.of(32, DataSize.Unit.MEGABYTE),
                newSimpleAggregatedMemoryContext(),
                HASH_COMPILER,
                DataSize.of(32, DataSize.Unit.MEGABYTE),
                () -> 0L);

        // collect input data into the partitioned exchange
        DriverContext collectDriverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
        ValuesOperator.ValuesOperatorFactory valuesOperatorFactory = new ValuesOperator.ValuesOperatorFactory(0, new PlanNodeId("values"), buildPages.build());
        LocalExchangeSinkOperator.LocalExchangeSinkOperatorFactory sinkOperatorFactory = new LocalExchangeSinkOperator.LocalExchangeSinkOperatorFactory(localExchange.createSinkFactory(), 1, new PlanNodeId("sink"), Function.identity());
        Driver sourceDriver = Driver.createDriver(
                collectDriverContext,
                valuesOperatorFactory.createOperator(collectDriverContext),
                sinkOperatorFactory.createOperator(collectDriverContext));
        valuesOperatorFactory.noMoreOperators();
        sinkOperatorFactory.noMoreOperators();

        while (!sourceDriver.isFinished()) {
            sourceDriver.processUntilBlocked();
        }

        // build side operator factories
        LocalExchangeSourceOperatorFactory sourceOperatorFactory = new LocalExchangeSourceOperatorFactory(0, new PlanNodeId("source"), localExchange);
        PartitionedLookupSourceFactory factory = new PartitionedLookupSourceFactory(
                buildPages.getTypes(),
                rangeList(buildPages.getTypes().size()).stream()
                        .map(buildPages.getTypes()::get)
                        .collect(toImmutableList()),
                hashChannels.stream()
                        .map(buildPages.getTypes()::get)
                        .collect(toImmutableList()),
                partitionCount,
                false,
                HASH_COMPILER);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager = new JoinBridgeManager<PartitionedLookupSourceFactory>(
                false,
                true,
                factory,
                factory.getOutputTypes());

        HashBuilderOperatorFactory buildOperatorFactory = new HashBuilderOperatorFactory(
                1,
                new PlanNodeId("build"),
                lookupSourceFactoryManager,
                rangeList(buildPages.getTypes().size()),
                hashChannels,
                carryHashes ? OptionalInt.of(types.size()) : OptionalInt.empty(),
                filterFunctionFactory,
                OptionalInt.empty(),
                ImmutableList.of(),
                100,
                new PagesIndex.TestingFactory(false, enableSingleChannelBigintLookupSource),
                incrementalLoadFactorHashArraySizeSupplier(taskContext.getSession()));
        return new BuildSideSetup(lookupSourceFactoryManager, buildOperatorFactory, sourceOperatorFactory, partitionCount);
    }

    public static void buildLookupSource(ExecutorService executor, BuildSideSetup buildSideSetup)
    {
        requireNonNull(buildSideSetup, "buildSideSetup is null");

        PartitionedLookupSourceFactory lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager().getJoinBridge();
        Future<LookupSource> lookupSource = lookupSourceFactory.createLookupSource();
        List<Driver> buildDrivers = buildSideSetup.getBuildDrivers();

        while (!lookupSource.isDone()) {
            for (Driver buildDriver : buildDrivers) {
                buildDriver.processForNumberOfIterations(1);
            }
        }
        getFutureValue(lookupSource).close();

        for (Driver buildDriver : buildDrivers) {
            runDriverInThread(executor, buildDriver);
        }
    }

    /**
     * Runs Driver in another thread until it is finished or the thread is interrupted
     */
    public static void runDriverInThread(ExecutorService executor, Driver driver)
    {
        executor.execute(() -> {
            try {
                while (!driver.isFinished() && !Thread.currentThread().isInterrupted()) {
                    getFutureValue(driver.processUntilBlocked());
                }
            }
            catch (TrinoException e) {
                driver.getDriverContext().failed(e);
            }
        });
    }

    private static List<Integer> rangeList(int endExclusive)
    {
        return IntStream.range(0, endExclusive)
                .boxed()
                .collect(toImmutableList());
    }

    public static class BuildSideSetup
    {
        private final JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager;
        private final HashBuilderOperatorFactory buildOperatorFactory;
        private final LocalExchangeSourceOperatorFactory buildSideSourceOperatorFactory;
        private final int partitionCount;
        private List<Driver> buildDrivers;

        public BuildSideSetup(JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager, HashBuilderOperatorFactory buildOperatorFactory, LocalExchangeSourceOperatorFactory buildSideSourceOperatorFactory, int partitionCount)
        {
            this.lookupSourceFactoryManager = requireNonNull(lookupSourceFactoryManager, "lookupSourceFactoryManager is null");
            this.buildOperatorFactory = requireNonNull(buildOperatorFactory, "buildOperatorFactory is null");
            this.buildSideSourceOperatorFactory = buildSideSourceOperatorFactory;
            this.partitionCount = partitionCount;
        }

        public void setDrivers(List<Driver> buildDrivers)
        {
            this.buildDrivers = ImmutableList.copyOf(buildDrivers);
        }

        public JoinBridgeManager<PartitionedLookupSourceFactory> getLookupSourceFactoryManager()
        {
            return lookupSourceFactoryManager;
        }

        public HashBuilderOperatorFactory getBuildOperatorFactory()
        {
            return buildOperatorFactory;
        }

        public LocalExchangeSourceOperatorFactory getBuildSideSourceOperatorFactory()
        {
            return buildSideSourceOperatorFactory;
        }

        public int getPartitionCount()
        {
            return partitionCount;
        }

        public List<Driver> getBuildDrivers()
        {
            checkState(buildDrivers != null, "buildDrivers is not initialized yet");
            return buildDrivers;
        }
    }

    public static class TestInternalJoinFilterFunction
            implements InternalJoinFilterFunction
    {
        public interface Lambda
        {
            boolean filter(int leftPosition, Page leftPage, int rightPosition, Page rightPage);
        }

        private final Lambda lambda;

        public TestInternalJoinFilterFunction(Lambda lambda)
        {
            this.lambda = lambda;
        }

        @Override
        public boolean filter(int leftPosition, Page leftPage, int rightPosition, Page rightPage)
        {
            return lambda.filter(leftPosition, leftPage, rightPosition, rightPage);
        }
    }
}
