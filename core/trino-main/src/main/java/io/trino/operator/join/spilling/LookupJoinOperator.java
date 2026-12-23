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
package io.trino.operator.join.spilling;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import io.trino.operator.HashGenerator;
import io.trino.operator.OperatorContext;
import io.trino.operator.OperatorInfo;
import io.trino.operator.SpillMetrics;
import io.trino.operator.WorkProcessor;
import io.trino.operator.WorkProcessorOperator;
import io.trino.operator.join.DefaultPageJoiner;
import io.trino.operator.join.JoinStatisticsCounter;
import io.trino.operator.join.JoinType;
import io.trino.operator.join.LookupSourceFactory;
import io.trino.operator.join.LookupSourceProvider;
import io.trino.operator.join.PageJoiner.PageJoinerFactory;
import io.trino.operator.join.spilling.JoinProbe.JoinProbeFactory;
import io.trino.spi.Page;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.type.Type;
import io.trino.spiller.PartitioningSpillerFactory;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.function.Supplier;

import static com.google.common.base.Suppliers.memoize;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.Futures.transform;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getDone;
import static io.airlift.concurrent.MoreFutures.whenAnyComplete;
import static io.trino.operator.Operator.NOT_BLOCKED;
import static io.trino.operator.WorkProcessor.flatten;
import static io.trino.operator.join.JoinType.INNER;
import static io.trino.operator.join.JoinType.LOOKUP_OUTER;

public class LookupJoinOperator
        implements WorkProcessorOperator
{
    private final ListenableFuture<LookupSourceProvider> lookupSourceProviderFuture;
    private final WorkProcessor<Page> pages;
    private final ListenableFuture<Void> stateChange;
    private final SpillingJoinProcessor joinProcessor;
    private final JoinStatisticsCounter statisticsCounter;
    private final SpillMetrics spillMetrics = new SpillMetrics("Probe");

    LookupJoinOperator(
            List<Type> probeTypes,
            List<Type> buildOutputTypes,
            JoinType joinType,
            boolean outputSingleMatch,
            boolean waitForBuild,
            boolean finishOnEmptyBuild,
            LookupSourceFactory lookupSourceFactory,
            JoinProbeFactory joinProbeFactory,
            Runnable afterClose,
            OptionalInt lookupJoinsCount,
            HashGenerator hashGenerator,
            PartitioningSpillerFactory partitioningSpillerFactory,
            OperatorContext operatorContext,
            WorkProcessor<Page> sourcePages,
            ListenableFuture<Void> sourcePagesFinished)
    {
        this.statisticsCounter = new JoinStatisticsCounter(joinType);
        lookupSourceProviderFuture = lookupSourceFactory.createLookupSourceProvider();
        WorkProcessor<Page> probePages = sourcePages;
        if (finishOnEmptyBuild && (joinType == INNER || joinType == LOOKUP_OUTER)) {
            // No probe row matches an empty build, so stop reading the probe input. A build with spilled
            // partitions is never empty, and the operator still completes the partitioned consumption protocol.
            Supplier<Boolean> buildEmpty = memoize(() -> getDone(lookupSourceProviderFuture).withLease(lease -> lease.getLookupSource().isEmpty()));
            probePages = sourcePages.finishWhen(() -> lookupSourceProviderFuture.isDone() && buildEmpty.get());
            // wake up the driver, which may be blocked on the probe input, once the build is ready
            stateChange = transform(lookupSourceProviderFuture, _ -> null, directExecutor());
        }
        else {
            stateChange = NOT_BLOCKED;
        }
        PageJoinerFactory pageJoinerFactory = (lookupSourceProvider, joinerPartitioningSpillerFactory, savedRows) ->
                new DefaultPageJoiner(
                        operatorContext,
                        probeTypes,
                        buildOutputTypes,
                        joinType,
                        outputSingleMatch,
                        spillMetrics,
                        hashGenerator,
                        joinProbeFactory,
                        lookupSourceFactory,
                        lookupSourceProvider,
                        joinerPartitioningSpillerFactory,
                        statisticsCounter,
                        savedRows);
        // wait for build side before fetching any probe pages, unless there are none and the join may short-circuit
        ListenableFuture<Void> buildReady = transform(lookupSourceProviderFuture, _ -> null, directExecutor());
        ListenableFuture<Void> probeReady;
        if (!waitForBuild) {
            probeReady = immediateVoidFuture();
        }
        else if (finishOnEmptyBuild) {
            probeReady = whenAnyComplete(ImmutableList.of(buildReady, sourcePagesFinished));
        }
        else {
            probeReady = buildReady;
        }
        joinProcessor = new SpillingJoinProcessor(
                afterClose,
                lookupJoinsCount,
                probeReady,
                lookupSourceFactory,
                lookupSourceProviderFuture,
                partitioningSpillerFactory,
                spillMetrics,
                pageJoinerFactory,
                probePages);
        this.pages = flatten(WorkProcessor.create(joinProcessor))
                .blocking(() -> probeReady);
    }

    @Override
    public WorkProcessor<Page> getOutputPages()
    {
        return pages;
    }

    @Override
    public ListenableFuture<Void> stateChange()
    {
        return stateChange;
    }

    @Override
    public Optional<OperatorInfo> getOperatorInfo()
    {
        return Optional.of(statisticsCounter.get());
    }

    @Override
    public Metrics getMetrics()
    {
        return spillMetrics.getMetrics();
    }

    @Override
    public void close()
    {
        joinProcessor.close();
    }
}
