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

import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.trino.metadata.Split;
import io.trino.spi.Page;
import io.trino.spi.metrics.Metrics;
import io.trino.split.EmptySplit;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.ArrayDeque;
import java.util.Deque;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.SystemSessionProperties.isJoinShortCircuitEnabled;
import static io.trino.operator.WorkProcessor.ProcessState.blocked;
import static io.trino.operator.WorkProcessor.ProcessState.finished;
import static io.trino.operator.WorkProcessor.ProcessState.ofResult;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

public class WorkProcessorSourceOperatorAdapter
        implements SourceOperator
{
    private final OperatorContext operatorContext;
    private final PlanNodeId sourceId;
    private final WorkProcessorSourceOperator sourceOperator;
    private final SplitBuffer splitBuffer;
    private final boolean finishWithoutSplits;

    // the regular and masked streams share one source, so only one of them is ever built
    private WorkProcessor<Page> pages;
    private WorkProcessor<MaskedPage> maskedPages;

    private boolean operatorFinishing;

    private long previousPhysicalInputBytes;
    private long previousPhysicalInputPositions;
    private long previousInternalNetworkInputBytes;
    private long previousInternalNetworkPositions;
    private long previousInputBytes;
    private long previousInputPositions;
    private long previousReadTimeNanos;
    private long previousDynamicFilterSplitsProcessed;

    public WorkProcessorSourceOperatorAdapter(OperatorContext operatorContext, WorkProcessorSourceOperatorFactory sourceOperatorFactory)
    {
        this.operatorContext = requireNonNull(operatorContext, "operatorContext is null");
        this.sourceId = sourceOperatorFactory.getSourceId();
        this.splitBuffer = new SplitBuffer();
        this.finishWithoutSplits = isJoinShortCircuitEnabled(operatorContext.getSession());
        this.sourceOperator = sourceOperatorFactory
                .create(
                        operatorContext,
                        operatorContext.getDriverContext().getYieldSignal(),
                        WorkProcessor.create(splitBuffer));
        operatorContext.setInfoSupplier(() -> sourceOperator.getOperatorInfo().orElse(null));
    }

    @Override
    public PlanNodeId getSourceId()
    {
        return sourceId;
    }

    @Override
    public void addSplit(Split split)
    {
        if (operatorFinishing) {
            return;
        }
        if (finishWithoutSplits && split.getConnectorSplit() instanceof EmptySplit) {
            // only makes the scheduler create the driver; produces no pages
            return;
        }

        splitBuffer.add(split);
    }

    @Override
    public void noMoreSplits()
    {
        splitBuffer.noMoreSplits();
        if (finishWithoutSplits && splitBuffer.isFinishedWithoutSplits()) {
            // nothing to read, so finish without waiting for the next operator to pull pages
            WorkProcessor<?> activePages = activePages();
            if (activePages != null) {
                activePages.process();
            }
        }
    }

    @Override
    public OperatorContext getOperatorContext()
    {
        return operatorContext;
    }

    @Override
    public ListenableFuture<Void> isBlocked()
    {
        WorkProcessor<?> activePages = activePages();
        if (activePages == null || !activePages.isBlocked()) {
            return NOT_BLOCKED;
        }

        return activePages.getBlockedFuture();
    }

    @Override
    public boolean needsInput()
    {
        return false;
    }

    @Override
    public void addInput(Page page)
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public Page getOutput()
    {
        checkState(maskedPages == null, "masked output is already requested");
        if (pages == null) {
            pages = sourceOperator.getOutputPages()
                    .withProcessStateMonitor(_ -> updateOperatorStats())
                    .finishWhen(() -> operatorFinishing);
        }
        return nextResult(pages);
    }

    @Override
    public boolean producesMaskedOutput()
    {
        return sourceOperator.producesMaskedOutput();
    }

    @Override
    public MaskedPage getMaskedOutput()
    {
        checkState(pages == null, "regular output is already requested");
        if (maskedPages == null) {
            maskedPages = sourceOperator.getMaskedOutputPages()
                    .withProcessStateMonitor(_ -> updateOperatorStats())
                    .finishWhen(() -> operatorFinishing);
        }
        return nextResult(maskedPages);
    }

    private static <T> T nextResult(WorkProcessor<T> processor)
    {
        if (!processor.process()) {
            return null;
        }

        if (processor.isFinished()) {
            return null;
        }

        return processor.getResult();
    }

    private WorkProcessor<?> activePages()
    {
        if (maskedPages != null) {
            return maskedPages;
        }
        return pages;
    }

    @Override
    public void finish()
    {
        operatorFinishing = true;
        noMoreSplits();
    }

    @Override
    public boolean isFinished()
    {
        WorkProcessor<?> activePages = activePages();
        if (activePages == null) {
            // no stream is built until the driver pulls, so a scan without splits finishes on its own
            return finishWithoutSplits && splitBuffer.isFinishedWithoutSplits();
        }
        return activePages.isFinished();
    }

    @Override
    public void close()
            throws Exception
    {
        sourceOperator.close();
        updateOperatorStats();
    }

    private void updateOperatorStats()
    {
        long currentPhysicalInputBytes = sourceOperator.getPhysicalInputDataSize().toBytes();
        long currentPhysicalInputPositions = sourceOperator.getPhysicalInputPositions();
        long currentReadTimeNanos = sourceOperator.getReadTime().roundTo(NANOSECONDS);

        long currentInternalNetworkInputBytes = sourceOperator.getInternalNetworkInputDataSize().toBytes();
        long currentInternalNetworkPositions = sourceOperator.getInternalNetworkPositions();

        long currentInputBytes = sourceOperator.getInputDataSize().toBytes();
        long currentInputPositions = sourceOperator.getInputPositions();

        long currentDynamicFilterSplitsProcessed = sourceOperator.getDynamicFilterSplitsProcessed();
        Metrics currentMetrics = sourceOperator.getMetrics();
        Metrics currentConnectorMetrics = sourceOperator.getConnectorMetrics();

        if (currentPhysicalInputBytes != previousPhysicalInputBytes
                || currentPhysicalInputPositions != previousPhysicalInputPositions
                || currentReadTimeNanos != previousReadTimeNanos) {
            operatorContext.recordPhysicalInputWithTiming(
                    currentPhysicalInputBytes - previousPhysicalInputBytes,
                    currentPhysicalInputPositions - previousPhysicalInputPositions,
                    currentReadTimeNanos - previousReadTimeNanos);

            previousPhysicalInputBytes = currentPhysicalInputBytes;
            previousPhysicalInputPositions = currentPhysicalInputPositions;
            previousReadTimeNanos = currentReadTimeNanos;
        }

        if (currentInternalNetworkInputBytes != previousInternalNetworkInputBytes
                || currentInternalNetworkPositions != previousInternalNetworkPositions) {
            operatorContext.recordNetworkInput(
                    currentInternalNetworkInputBytes - previousInternalNetworkInputBytes,
                    currentInternalNetworkPositions - previousInternalNetworkPositions);

            previousInternalNetworkInputBytes = currentInternalNetworkInputBytes;
            previousInternalNetworkPositions = currentInternalNetworkPositions;
        }

        if (currentInputBytes != previousInputBytes
                || currentInputPositions != previousInputPositions) {
            operatorContext.recordProcessedInput(
                    currentInputBytes - previousInputBytes,
                    currentInputPositions - previousInputPositions);

            previousInputBytes = currentInputBytes;
            previousInputPositions = currentInputPositions;
        }

        if (currentDynamicFilterSplitsProcessed != previousDynamicFilterSplitsProcessed) {
            operatorContext.recordDynamicFilterSplitProcessed(currentDynamicFilterSplitsProcessed - previousDynamicFilterSplitsProcessed);
            previousDynamicFilterSplitsProcessed = currentDynamicFilterSplitsProcessed;
        }

        operatorContext.setLatestMetrics(currentMetrics);
        operatorContext.setLatestConnectorMetrics(currentConnectorMetrics);
    }

    private static class SplitBuffer
            implements WorkProcessor.Process<Split>
    {
        private final Deque<Split> pendingSplits = new ArrayDeque<>();

        private SettableFuture<Void> blockedOnSplits = SettableFuture.create();
        private boolean noMoreSplits;
        private boolean anySplitAdded;

        @Override
        public WorkProcessor.ProcessState<Split> process()
        {
            if (pendingSplits.isEmpty()) {
                if (noMoreSplits) {
                    return finished();
                }

                blockedOnSplits = SettableFuture.create();
                return blocked(blockedOnSplits);
            }

            return ofResult(pendingSplits.remove());
        }

        void add(Split split)
        {
            anySplitAdded = true;
            pendingSplits.add(split);
            blockedOnSplits.set(null);
        }

        void noMoreSplits()
        {
            noMoreSplits = true;
            blockedOnSplits.set(null);
        }

        boolean isFinishedWithoutSplits()
        {
            return noMoreSplits && !anySplitAdded;
        }
    }
}
