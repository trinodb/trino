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
package io.trino.execution.scheduler.faulttolerant;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSetMultimap;
import com.google.common.collect.ListMultimap;
import com.google.common.collect.SetMultimap;
import com.google.common.io.Closer;
import com.google.common.util.concurrent.ForwardingListenableFuture;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.connector.CatalogHandle;
import io.trino.exchange.SpoolingExchangeInput;
import io.trino.execution.TableExecuteContext;
import io.trino.execution.TableExecuteContextManager;
import io.trino.execution.scheduler.ExchangeSplitSource;
import io.trino.execution.scheduler.faulttolerant.SplitAssigner.AssignmentResult;
import io.trino.metadata.Split;
import io.trino.spi.QueryId;
import io.trino.spi.exchange.Exchange;
import io.trino.spi.exchange.ExchangeSourceHandle;
import io.trino.spi.exchange.ExchangeSourceHandleSource;
import io.trino.split.EmptySplit;
import io.trino.split.RemoteSplit;
import io.trino.split.SplitSource;
import io.trino.split.SplitSource.SplitBatch;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;

import java.io.Closeable;
import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.function.Function;
import java.util.function.Supplier;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableListMultimap.toImmutableListMultimap;
import static com.google.common.collect.Maps.transformValues;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.whenAnyCompleteCancelOthers;
import static java.util.Objects.requireNonNull;

@ThreadSafe
class EventDrivenTaskSource
        implements Closeable
{
    private final QueryId queryId;
    private final boolean runtimeConstraintWiring;
    private final TableExecuteContextManager tableExecuteContextManager;
    private final Map<PlanFragmentId, Exchange> sourceExchanges;
    private final SetMultimap<PlanNodeId, PlanFragmentId> remoteSources;
    private final Supplier<Map<PlanNodeId, SplitSource>> splitSourceSupplier;
    private final SplitAssigner assigner;
    private final Executor executor;
    private final int splitBatchSize;
    private final long targetExchangeSplitSizeInBytes;
    private final FaultTolerantPartitioningScheme sourcePartitioningScheme;
    private final SplitSourceMetricsRecorder metricsRecorder;

    @GuardedBy("this")
    private boolean initialized;
    @GuardedBy("this")
    private List<IdempotentSplitSource> splitSources;
    private Optional<PlanNodeId> deferredSplitSource = Optional.empty();
    private boolean wiringStarted;
    @GuardedBy("this")
    private final Set<PlanFragmentId> completedFragments = new HashSet<>();

    @GuardedBy("this")
    private ListenableFuture<AssignmentResult> future;
    @GuardedBy("this")
    private boolean finished;
    @GuardedBy("this")
    private boolean closed;
    @GuardedBy("this")
    private final Closer closer = Closer.create();

    EventDrivenTaskSource(
            QueryId queryId,
            TableExecuteContextManager tableExecuteContextManager,
            Map<PlanFragmentId, Exchange> sourceExchanges,
            SetMultimap<PlanNodeId, PlanFragmentId> remoteSources,
            Supplier<Map<PlanNodeId, SplitSource>> splitSourceSupplier,
            SplitAssigner assigner,
            Executor executor,
            int splitBatchSize,
            long targetExchangeSplitSizeInBytes,
            FaultTolerantPartitioningScheme sourcePartitioningScheme,
            SplitSourceMetricsRecorder metricsRecorder)
    {
        this(queryId, tableExecuteContextManager, sourceExchanges, remoteSources, splitSourceSupplier, assigner, executor, splitBatchSize, targetExchangeSplitSizeInBytes, sourcePartitioningScheme, metricsRecorder, false);
    }

    EventDrivenTaskSource(
            QueryId queryId,
            TableExecuteContextManager tableExecuteContextManager,
            Map<PlanFragmentId, Exchange> sourceExchanges,
            SetMultimap<PlanNodeId, PlanFragmentId> remoteSources,
            Supplier<Map<PlanNodeId, SplitSource>> splitSourceSupplier,
            SplitAssigner assigner,
            Executor executor,
            int splitBatchSize,
            long targetExchangeSplitSizeInBytes,
            FaultTolerantPartitioningScheme sourcePartitioningScheme,
            SplitSourceMetricsRecorder metricsRecorder,
            boolean runtimeConstraintWiring)
    {
        this.runtimeConstraintWiring = runtimeConstraintWiring;
        this.queryId = requireNonNull(queryId, "queryId is null");
        this.tableExecuteContextManager = requireNonNull(tableExecuteContextManager, "tableExecuteContextManager is null");
        this.sourceExchanges = ImmutableMap.copyOf(requireNonNull(sourceExchanges, "sourceExchanges is null"));
        this.remoteSources = ImmutableSetMultimap.copyOf(requireNonNull(remoteSources, "remoteSources is null"));
        this.splitSourceSupplier = requireNonNull(splitSourceSupplier, "splitSourceSupplier is null");
        this.assigner = requireNonNull(assigner, "assigner is null");
        this.executor = requireNonNull(executor, "executor is null");
        this.splitBatchSize = splitBatchSize;
        this.targetExchangeSplitSizeInBytes = targetExchangeSplitSizeInBytes;
        this.sourcePartitioningScheme = requireNonNull(sourcePartitioningScheme, "sourcePartitioningScheme is null");
        this.metricsRecorder = requireNonNull(metricsRecorder, "metricsRecorder is null");
    }

    public synchronized Optional<ListenableFuture<AssignmentResult>> process()
    {
        checkState(!closed, "closed");
        checkState(future == null || future.isDone(), "still in process");

        if (finished) {
            return Optional.empty();
        }

        if (!initialized) {
            initialize();
            initialized = true;
        }

        future = processNext();
        return Optional.of(future);
    }

    @GuardedBy("this")
    private void initialize()
    {
        Map<PlanFragmentId, PlanNodeId> remoteSourceNodeIds = new HashMap<>();
        remoteSources.forEach((planNodeId, planFragmentId) -> remoteSourceNodeIds.put(planFragmentId, planNodeId));
        ImmutableList.Builder<IdempotentSplitSource> splitSources = ImmutableList.builder();
        for (Entry<PlanFragmentId, Exchange> entry : sourceExchanges.entrySet()) {
            PlanFragmentId sourceFragmentId = entry.getKey();
            PlanNodeId remoteSourceNodeId = remoteSourceNodeIds.get(sourceFragmentId);
            verify(remoteSourceNodeId != null, "remote source not found for fragment: %s", sourceFragmentId);
            if (runtimeConstraintWiring && deferredSplitSource.isEmpty()) {
                deferredSplitSource = Optional.of(remoteSourceNodeId);
            }
            ExchangeSourceHandleSource handleSource = closer.register(entry.getValue().getSourceHandles());
            ExchangeSplitSource splitSource = closer.register(new ExchangeSplitSource(handleSource, targetExchangeSplitSizeInBytes));
            splitSources.add(closer.register(new IdempotentSplitSource(queryId, tableExecuteContextManager, remoteSourceNodeId, Optional.of(sourceFragmentId), splitSource, splitBatchSize, metricsRecorder)));
        }
        for (Entry<PlanNodeId, SplitSource> entry : splitSourceSupplier.get().entrySet()) {
            if (deferredSplitSource.isEmpty() && entry.getValue().isSplitSourceCreationDeferred()) {
                deferredSplitSource = Optional.of(entry.getKey());
            }
            splitSources.add(closer.register(new IdempotentSplitSource(queryId, tableExecuteContextManager, entry.getKey(), Optional.empty(), closer.register(entry.getValue()), splitBatchSize, metricsRecorder)));
        }
        this.splitSources = splitSources.build();
    }

    @GuardedBy("this")
    private ListenableFuture<AssignmentResult> processNext()
    {
        if (!wiringStarted && deferredSplitSource.isPresent()) {
            wiringStarted = true;
            AssignmentResult result = assigner.startWiring(deferredSplitSource.orElseThrow());
            return immediateFuture(result);
        }
        List<ListenableFuture<IdempotentSplitSource.SplitBatchReference>> futures = splitSources.stream()
                .map(IdempotentSplitSource::getNext)
                .filter(Optional::isPresent)
                .map(Optional::get)
                .collect(toImmutableList());

        if (futures.isEmpty()) {
            finished = true;
            return immediateFuture(assigner.finish());
        }

        ListenableFuture<IdempotentSplitSource.SplitBatchReference> firstCompleted = whenAnyCompleteCancelOthers(futures);
        return Futures.transform(firstCompleted, this::process, executor);
    }

    private synchronized AssignmentResult process(IdempotentSplitSource.SplitBatchReference batchReference)
    {
        PlanNodeId sourceNodeId = batchReference.getPlanNodeId();
        Optional<PlanFragmentId> sourceFragmentId = batchReference.getSourceFragmentId();
        SplitBatch splitBatch = batchReference.getSplitBatchAndAdvance();

        boolean noMoreSplits = false;
        if (splitBatch.isLastBatch()) {
            if (sourceFragmentId.isPresent()) {
                completedFragments.add(sourceFragmentId.get());
                noMoreSplits = completedFragments.containsAll(remoteSources.get(sourceNodeId));
            }
            else {
                noMoreSplits = true;
            }
        }

        ListMultimap<Integer, Split> splits = splitBatch.getSplits().stream()
                .collect(toImmutableListMultimap(this::getSplitPartition, Function.identity()));
        return assigner.assign(sourceNodeId, splits, noMoreSplits);
    }

    private int getSplitPartition(Split split)
    {
        if (split.getConnectorSplit() instanceof RemoteSplit remoteSplit) {
            SpoolingExchangeInput exchangeInput = (SpoolingExchangeInput) remoteSplit.getExchangeInput();
            List<ExchangeSourceHandle> handles = exchangeInput.getExchangeSourceHandles();
            return handles.get(0).getPartitionId();
        }
        return sourcePartitioningScheme.getPartition(split);
    }

    @Override
    public synchronized void close()
    {
        if (closed) {
            return;
        }
        closed = true;
        try {
            closer.close();
        }
        catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    public String getDebugInfo()
    {
        return toStringHelper(this)
                .add("sourceExchanges", transformValues(sourceExchanges, Exchange::getId))
                .add("remoteSources", remoteSources)
                .add("assigner", assigner)
                .add("splitBatchSize", splitBatchSize)
                .add("targetExchangeSplitSizeInBytes", targetExchangeSplitSizeInBytes)
                .add("sourcePartitioningScheme", sourcePartitioningScheme)
                .add("initialized", initialized)
                .add("splitSources", splitSources)
                .add("completedFragments", completedFragments)
                .add("future", future)
                .add("closed", closed)
                .toString();
    }

    private static class IdempotentSplitSource
            implements Closeable
    {
        private final QueryId queryId;
        private final TableExecuteContextManager tableExecuteContextManager;
        private final PlanNodeId planNodeId;
        private final Optional<PlanFragmentId> sourceFragmentId;
        private final SplitSource splitSource;
        private final int splitBatchSize;
        private final SplitSourceMetricsRecorder metricsRecorder;

        @GuardedBy("this")
        private Optional<CallbackProxyFuture<SplitBatchReference>> future = Optional.empty();
        @GuardedBy("this")
        private boolean closed;
        @GuardedBy("this")
        private boolean finished;
        @GuardedBy("this")
        private boolean splitsProduced;

        private IdempotentSplitSource(
                QueryId queryId,
                TableExecuteContextManager tableExecuteContextManager,
                PlanNodeId planNodeId,
                Optional<PlanFragmentId> sourceFragmentId,
                SplitSource splitSource,
                int splitBatchSize,
                SplitSourceMetricsRecorder metricsRecorder)
        {
            this.queryId = requireNonNull(queryId, "queryId is null");
            this.tableExecuteContextManager = requireNonNull(tableExecuteContextManager, "tableExecuteContextManager is null");
            this.planNodeId = requireNonNull(planNodeId, "planNodeId is null");
            this.sourceFragmentId = requireNonNull(sourceFragmentId, "sourceFragmentId is null");
            this.splitSource = requireNonNull(splitSource, "splitSource is null");
            this.splitBatchSize = splitBatchSize;
            this.metricsRecorder = requireNonNull(metricsRecorder, "metricsRecorder is null");
        }

        public synchronized Optional<ListenableFuture<SplitBatchReference>> getNext()
        {
            if (future.isEmpty() && !finished) {
                long start = System.nanoTime();
                future = Optional.of(new CallbackProxyFuture<>(Futures.transform(splitSource.getNextBatch(splitBatchSize), batch -> {
                    metricsRecorder.record(planNodeId, splitSource.getMetrics(), start);
                    if (batch.isLastBatch()) {
                        Optional<List<Object>> tableExecuteSplitsInfo = splitSource.getTableExecuteSplitsInfo();
                        // Here we assume that we can get non-empty tableExecuteSplitsInfo only for queries which facilitate single split source.
                        tableExecuteSplitsInfo.ifPresent(info -> {
                            TableExecuteContext tableExecuteContext = tableExecuteContextManager.getTableExecuteContextForQuery(queryId);
                            tableExecuteContext.setSplitsInfo(info);
                        });
                    }
                    return new SplitBatchReference(batch);
                }, directExecutor())));
            }
            return future.map(CallbackProxyFuture::addListener);
        }

        @Override
        public synchronized void close()
        {
            if (closed) {
                return;
            }
            closed = true;
            if (future.isPresent() && !future.get().isDone()) {
                future.get().cancel(true);
            }
            splitSource.close();
        }

        private synchronized SplitBatch advance(SplitBatch splitBatch)
        {
            checkState(!finished, "split source is already finished");
            finished = splitBatch.isLastBatch();
            future = Optional.empty();
            if (!splitBatch.getSplits().isEmpty()) {
                splitsProduced = true;
                return splitBatch;
            }
            if (splitBatch.isLastBatch() && !splitsProduced && sourceFragmentId.isEmpty()) {
                // Run a driver so a () grouping set still emits its default row
                CatalogHandle catalogHandle = splitSource.getCatalogHandle();
                return new SplitBatch(ImmutableList.of(new Split(catalogHandle, new EmptySplit(catalogHandle))), true);
            }
            return splitBatch;
        }

        @Override
        public synchronized String toString()
        {
            return toStringHelper(this)
                    .add("planNodeId", planNodeId)
                    .add("sourceFragmentId", sourceFragmentId)
                    .add("splitSource", splitSource)
                    .add("splitBatchSize", splitBatchSize)
                    .add("closed", closed)
                    .add("finished", finished)
                    .toString();
        }

        public class SplitBatchReference
        {
            private final SplitBatch splitBatch;

            public SplitBatchReference(SplitBatch splitBatch)
            {
                this.splitBatch = requireNonNull(splitBatch, "splitBatch is null");
            }

            public PlanNodeId getPlanNodeId()
            {
                return planNodeId;
            }

            public Optional<PlanFragmentId> getSourceFragmentId()
            {
                return sourceFragmentId;
            }

            public SplitBatch getSplitBatchAndAdvance()
            {
                return advance(splitBatch);
            }
        }
    }

    /**
     * This proxy is necessary to solve the "accumulating callbacks" problem
     */
    private static class CallbackProxyFuture<T>
            extends ForwardingListenableFuture<T>
    {
        private final ListenableFuture<T> delegate;

        @GuardedBy("listeners")
        private final Set<FutureRef<T>> listeners = new HashSet<>();

        private CallbackProxyFuture(ListenableFuture<T> delegate)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
            delegate.addListener(this::propagateIfNecessary, directExecutor());
        }

        @Override
        protected ListenableFuture<T> delegate()
        {
            return delegate;
        }

        @Override
        public void addListener(Runnable listener, Executor executor)
        {
            throw new UnsupportedOperationException();
        }

        public ListenableFuture<T> addListener()
        {
            SettableFuture<T> listener = SettableFuture.create();
            synchronized (listeners) {
                listeners.add(new FutureRef<>(listener));
            }

            listener.addListener(
                    () -> {
                        if (listener.isCancelled()) {
                            synchronized (listeners) {
                                listeners.remove(new FutureRef<>(listener));
                            }
                        }
                    },
                    directExecutor());

            propagateIfNecessary();

            return listener;
        }

        private void propagateIfNecessary()
        {
            if (!delegate.isDone()) {
                return;
            }

            List<SettableFuture<T>> futures;
            synchronized (listeners) {
                futures = ImmutableList.copyOf(listeners).stream()
                        .map(FutureRef::future)
                        .collect(toImmutableList());
                listeners.clear();
            }

            for (SettableFuture<T> future : futures) {
                future.setFuture(delegate);
            }
        }
    }

    private record FutureRef<V>(SettableFuture<V> future)
    {
        private FutureRef(SettableFuture<V> future)
        {
            this.future = requireNonNull(future, "future is null");
        }

        @Override
        public boolean equals(Object o)
        {
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            FutureRef<?> futureRef = (FutureRef<?>) o;
            return future == futureRef.future;
        }

        @Override
        public int hashCode()
        {
            return Objects.hashCode(future);
        }
    }
}
