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
package io.trino.split;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Stopwatch;
import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import io.trino.annotation.NotThreadSafe;
import io.trino.connector.CatalogHandle;
import io.trino.metadata.Split;
import io.trino.server.AdaptiveDynamicFilter;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.DynamicFilterSnapshot;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.predicate.TupleDomain;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.toListenableFuture;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

/**
 * Adapts {@link ConnectorSplitSource} to {@link SplitSource} interface.
 * <p>
 * Thread-safety: the implementations is not thread-safe
 *
 * Note: The implementation is internally not thread-safe but also {@link ConnectorSplitSource} is
 * not required to be thread-safe, except the close() method which may be called concurrently.
 */
@NotThreadSafe
public class ConnectorAwareSplitSource
        implements SplitSource
{
    private final CatalogHandle catalogHandle;
    private final String sourceToString;
    private final DynamicFilter dynamicFilter;
    private final long dynamicFilteringWaitTimeoutMillis;
    @Nullable
    private final Stopwatch dynamicFilterWaitStopwatch;
    @Nullable
    private final AdaptiveDynamicFilterWait adaptiveDynamicFilterWait;

    @Nullable
    private volatile ConnectorSplitSource source;
    private boolean finished;
    private Optional<Optional<List<Object>>> tableExecuteSplitsInfo = Optional.empty();
    private Metrics metrics = Metrics.EMPTY;

    public ConnectorAwareSplitSource(CatalogHandle catalogHandle, ConnectorSplitSource source, DynamicFilter dynamicFilter)
    {
        this(catalogHandle, source, dynamicFilter, Ticker.systemTicker());
    }

    @VisibleForTesting
    ConnectorAwareSplitSource(CatalogHandle catalogHandle, ConnectorSplitSource source, DynamicFilter dynamicFilter, Ticker ticker)
    {
        this.catalogHandle = requireNonNull(catalogHandle, "catalogHandle is null");
        this.source = requireNonNull(source, "source is null");
        this.sourceToString = source.toString();
        this.dynamicFilter = requireNonNull(dynamicFilter, "dynamicFilter is null");
        this.dynamicFilteringWaitTimeoutMillis = source.getRequestedDynamicFilterWaitTimeoutMillis();
        if (dynamicFilter instanceof AdaptiveDynamicFilter adaptiveDynamicFilter) {
            this.dynamicFilterWaitStopwatch = null;
            this.adaptiveDynamicFilterWait = new AdaptiveDynamicFilterWait(adaptiveDynamicFilter, dynamicFilteringWaitTimeoutMillis, ticker, catalogHandle + ":" + sourceToString);
        }
        else {
            this.dynamicFilterWaitStopwatch = Stopwatch.createStarted(ticker);
            this.adaptiveDynamicFilterWait = null;
        }
    }

    @Override
    public CatalogHandle getCatalogHandle()
    {
        return catalogHandle;
    }

    @Override
    public ListenableFuture<SplitBatch> getNextBatch(int maxSize)
    {
        checkState(source != null, "Already finished or closed");
        if (adaptiveDynamicFilterWait != null) {
            Optional<CompletableFuture<Void>> wait = adaptiveDynamicFilterWait.nextWait();
            if (wait.isPresent()) {
                // canceling the batch cancels the wait, and with it the wait's timeout
                return Futures.transform(toListenableFuture(wait.get()), _ -> new SplitBatch(ImmutableList.of(), false), directExecutor());
            }
        }
        else {
            long timeLeft = dynamicFilteringWaitTimeoutMillis - dynamicFilterWaitStopwatch.elapsed(MILLISECONDS);
            if (dynamicFilter.isAwaitable() && timeLeft > 0) {
                CompletableFuture<SplitBatch> emptyBatch = dynamicFilter.isBlocked()
                        .thenApply(_ -> new SplitBatch(ImmutableList.of(), false))
                        .completeOnTimeout(new SplitBatch(ImmutableList.of(), false), timeLeft, MILLISECONDS);
                return toListenableFuture(emptyBatch);
            }
        }
        // read the source once, as close() may run concurrently and clear it
        ConnectorSplitSource connectorSource = source;
        checkState(connectorSource != null, "Already finished or closed");
        boolean isComplete = dynamicFilter.isComplete();
        TupleDomain<ColumnHandle> currentPredicate = dynamicFilter.getCurrentPredicate();
        ListenableFuture<List<ConnectorSplit>> nextBatch = toListenableFuture(
                connectorSource.getNextBatch(maxSize, new DynamicFilterSnapshot(currentPredicate, isComplete)));
        return Futures.transform(nextBatch, connectorSplits -> {
            ImmutableList.Builder<Split> result = ImmutableList.builderWithExpectedSize(connectorSplits.size());
            for (ConnectorSplit connectorSplit : connectorSplits) {
                result.add(new Split(catalogHandle, connectorSplit));
            }
            boolean noMoreSplits = connectorSource.isFinished();
            if (noMoreSplits) {
                finished = true;
                tableExecuteSplitsInfo = Optional.of(connectorSource.getTableExecuteSplitsInfo());
                closeSource();
            }
            return new SplitBatch(result.build(), noMoreSplits);
        }, directExecutor());
    }

    @Override
    public void close()
    {
        closeSource();
    }

    private synchronized void closeSource()
    {
        if (source != null) {
            try {
                source.close();
                metrics = source.getMetrics();
            }
            finally {
                source = null;
                // after the source is gone, so that a split request racing the close finds it gone
                if (adaptiveDynamicFilterWait != null) {
                    adaptiveDynamicFilterWait.close();
                }
            }
        }
    }

    @Override
    public boolean isFinished()
    {
        if (!finished) {
            checkState(source != null, "Already closed");
            if (source.isFinished()) {
                finished = true;
                tableExecuteSplitsInfo = Optional.of(source.getTableExecuteSplitsInfo());
                closeSource();
            }
        }
        return finished;
    }

    @Override
    public Optional<List<Object>> getTableExecuteSplitsInfo()
    {
        return tableExecuteSplitsInfo.orElseThrow(() -> new IllegalStateException("Not finished yet"));
    }

    @Override
    public Metrics getMetrics()
    {
        Metrics connectorMetrics = getConnectorMetrics();
        if (adaptiveDynamicFilterWait == null) {
            return connectorMetrics;
        }
        Metrics waitMetrics = adaptiveDynamicFilterWait.getMetrics();
        if (waitMetrics.getMetrics().isEmpty()) {
            return connectorMetrics;
        }
        return connectorMetrics.mergeWith(waitMetrics);
    }

    private Metrics getConnectorMetrics()
    {
        if (source == null) {
            return metrics;
        }
        return source.getMetrics();
    }

    @Override
    public String toString()
    {
        return catalogHandle + ":" + requireNonNullElse(source, sourceToString);
    }
}
