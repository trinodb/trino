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
import com.google.common.io.Closer;
import com.google.common.util.concurrent.ListenableFuture;
import io.trino.operator.OperatorContext;
import io.trino.operator.OperatorInfo;
import io.trino.operator.WorkProcessor;
import io.trino.operator.WorkProcessorOperator;
import io.trino.operator.join.JoinStatisticsCounter;
import io.trino.operator.join.JoinType;
import io.trino.operator.join.LookupSource;
import io.trino.operator.join.nonspilling.JoinProbe.JoinProbeFactory;
import io.trino.spi.Page;
import io.trino.spi.type.Type;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

import static com.google.common.util.concurrent.Futures.transform;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getDone;
import static io.airlift.concurrent.MoreFutures.whenAnyComplete;
import static io.trino.operator.Operator.NOT_BLOCKED;
import static io.trino.operator.join.JoinType.INNER;
import static io.trino.operator.join.JoinType.LOOKUP_OUTER;
import static java.util.Objects.requireNonNull;

/**
 * Like {@link io.trino.operator.join.spilling.LookupJoinOperator} but simplified,
 * without spill support.
 */
public class LookupJoinOperator
        implements WorkProcessorOperator
{
    private final ListenableFuture<LookupSource> lookupSourceFuture;
    private final WorkProcessor<Page> pages;
    private final ListenableFuture<Void> stateChange;
    private final JoinStatisticsCounter statisticsCounter;
    private final Runnable afterClose;
    private final PageJoiner sourcePagesJoiner;

    private boolean closed;

    LookupJoinOperator(
            List<Type> buildOutputTypes,
            JoinType joinType,
            boolean outputSingleMatch,
            boolean waitForBuild,
            boolean finishOnEmptyBuild,
            PartitionedLookupSourceFactory lookupSourceFactory,
            JoinProbeFactory joinProbeFactory,
            Runnable afterClose,
            OperatorContext operatorContext,
            WorkProcessor<Page> sourcePages,
            ListenableFuture<Void> sourcePagesFinished)
    {
        this.statisticsCounter = new JoinStatisticsCounter(joinType);
        lookupSourceFuture = lookupSourceFactory.createLookupSource();
        this.afterClose = requireNonNull(afterClose, "afterClose is null");
        sourcePagesJoiner = new PageJoiner(
                operatorContext,
                buildOutputTypes,
                joinType,
                outputSingleMatch,
                joinProbeFactory,
                lookupSourceFuture,
                statisticsCounter);
        WorkProcessor<Page> probePages = sourcePages;
        if (finishOnEmptyBuild && (joinType == INNER || joinType == LOOKUP_OUTER)) {
            // no probe row matches an empty build, so stop reading the probe input
            probePages = sourcePages.finishWhen(() -> lookupSourceFuture.isDone() && getDone(lookupSourceFuture).isEmpty());
            // wake up the driver, which may be blocked on the probe input, once the build is ready
            stateChange = transform(lookupSourceFuture, _ -> null, directExecutor());
        }
        else {
            stateChange = NOT_BLOCKED;
        }
        WorkProcessor<Page> pages = probePages.transform(sourcePagesJoiner);
        if (waitForBuild) {
            // wait for build side before fetching any probe pages, unless there are none and the join may short-circuit
            ListenableFuture<Void> buildReady = transform(lookupSourceFuture, _ -> null, directExecutor());
            ListenableFuture<Void> probeReady = finishOnEmptyBuild ? whenAnyComplete(ImmutableList.of(buildReady, sourcePagesFinished)) : buildReady;
            pages = pages.blocking(() -> probeReady);
        }
        this.pages = pages;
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
    public void close()
    {
        if (closed) {
            return;
        }
        closed = true;

        try (Closer closer = Closer.create()) {
            // `afterClose` must be run last.
            // Closer is documented to mimic try-with-resource, which implies close will happen in reverse order.
            closer.register(afterClose::run);

            closer.register(sourcePagesJoiner);
        }
        catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}
