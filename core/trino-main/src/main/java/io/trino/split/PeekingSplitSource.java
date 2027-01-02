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

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.units.Duration;
import io.trino.connector.CatalogHandle;
import io.trino.metadata.Split;
import io.trino.spi.metrics.Metrics;

import java.util.ArrayDeque;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Thread.currentThread;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * A split source that can look at its first splits before it returns them.
 */
public class PeekingSplitSource
        implements SplitSource
{
    private final SplitSource source;

    @GuardedBy("this")
    private final Queue<Split> peekedSplits = new ArrayDeque<>();
    // the batch that ended the peek because it was late or failed
    @GuardedBy("this")
    private ListenableFuture<SplitBatch> pendingBatch;
    @GuardedBy("this")
    private boolean lastBatchPeeked;

    public PeekingSplitSource(SplitSource source)
    {
        this.source = requireNonNull(source, "source is null");
    }

    /**
     * Returns all splits of the source, or empty when it has more than {@code maxSplits}, or when it fails or takes longer than
     * {@code maxWait} to list them. In each case {@link #getNextBatch} still returns every split and every failure.
     */
    public synchronized Optional<List<Split>> peekAll(int maxSplits, Duration maxWait)
    {
        long deadline = System.nanoTime() + maxWait.roundTo(NANOSECONDS);
        while (peekedSplits.size() <= maxSplits) {
            if (lastBatchPeeked) {
                return Optional.of(ImmutableList.copyOf(peekedSplits));
            }
            if (pendingBatch == null) {
                int batchSize = maxSplits + 1 - peekedSplits.size();
                pendingBatch = Futures.submitAsync(() -> source.getNextBatch(batchSize), directExecutor());
            }
            try {
                addPeekedBatch(pendingBatch.get(max(0, deadline - System.nanoTime()), NANOSECONDS));
                pendingBatch = null;
            }
            catch (TimeoutException | ExecutionException e) {
                return Optional.empty();
            }
            catch (InterruptedException e) {
                currentThread().interrupt();
                throw new RuntimeException("Interrupted while listing splits", e);
            }
        }
        return Optional.empty();
    }

    private synchronized void addPeekedBatch(SplitBatch batch)
    {
        peekedSplits.addAll(batch.getSplits());
        lastBatchPeeked = batch.isLastBatch();
    }

    @Override
    public synchronized ListenableFuture<SplitBatch> getNextBatch(int maxSize)
    {
        if (!peekedSplits.isEmpty() || lastBatchPeeked) {
            return immediateFuture(takePeekedSplits(maxSize));
        }
        if (pendingBatch != null) {
            ListenableFuture<SplitBatch> batch = pendingBatch;
            pendingBatch = null;
            return Futures.transform(
                    batch,
                    splits -> {
                        addPeekedBatch(splits);
                        return takePeekedSplits(maxSize);
                    },
                    directExecutor());
        }
        return source.getNextBatch(maxSize);
    }

    private synchronized SplitBatch takePeekedSplits(int maxSize)
    {
        int size = min(maxSize, peekedSplits.size());
        ImmutableList.Builder<Split> splits = ImmutableList.builderWithExpectedSize(size);
        for (int i = 0; i < size; i++) {
            splits.add(peekedSplits.remove());
        }
        return new SplitBatch(splits.build(), lastBatchPeeked && peekedSplits.isEmpty());
    }

    @Override
    public CatalogHandle getCatalogHandle()
    {
        return source.getCatalogHandle();
    }

    @Override
    public void close()
    {
        source.close();
    }

    @Override
    public synchronized boolean isFinished()
    {
        return peekedSplits.isEmpty() && pendingBatch == null && source.isFinished();
    }

    @Override
    public Optional<List<Object>> getTableExecuteSplitsInfo()
    {
        return source.getTableExecuteSplitsInfo();
    }

    @Override
    public Metrics getMetrics()
    {
        return source.getMetrics();
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("source", source)
                .toString();
    }
}
