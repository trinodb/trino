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
package io.trino.operator.output;

import com.google.common.util.concurrent.ListenableFuture;
import io.trino.operator.output.PagePartitioner.OutputRecorder;
import io.trino.spi.Page;
import io.trino.spi.UncheckedCloseable;
import io.trino.spi.metrics.Metrics;

import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Consumer;

import static java.util.Objects.requireNonNull;

/// One driver's use of the Bloom filter its task's partitioned output applies, for a driver that blocks while it waits. The
/// driver waits in the task's window before it loads a batch, so unlike [PartitionedOutputOperator] it keeps no pending page.
///
/// The output creates it with the driver, and closes it with the driver.
public final class DriverBloomFilter
        implements UncheckedCloseable
{
    private final PartitionedOutputBloomFilter bloomFilter;
    private final BloomFilterStats stats = new BloomFilterStats();
    private boolean closed;

    DriverBloomFilter(PartitionedOutputBloomFilter bloomFilter)
    {
        this.bloomFilter = requireNonNull(bloomFilter, "bloomFilter is null");
        bloomFilter.operatorCreated();
    }

    /// Blocks the driver, by `block`, while the task's window for the filter is open. The first driver with rows opens the
    /// window, and once it ended no driver waits again.
    public void await(ScheduledExecutorService executor, Consumer<ListenableFuture<Void>> block)
    {
        if (!bloomFilter.isActive() || bloomFilter.filter() != null) {
            return;
        }
        BloomWait wait = bloomFilter.openWait(executor);
        if (wait == null) {
            return;
        }
        long startNanos = System.nanoTime();
        try {
            block.accept(wait.future());
        }
        finally {
            stats.recordWait(System.nanoTime() - startNanos, wait.claimTimeout());
        }
    }

    /// Partitions the rows of the page that pass the filter, and every row while no filter is active.
    public void partitionPage(PagePartitioner partitioner, Page page, OutputRecorder outputRecorder)
    {
        AppliedBloomFilter filter = activeFilter();
        if (filter == null) {
            partitioner.partitionPage(page, outputRecorder);
            return;
        }
        partitioner.partitionPage(page, bloomFilter.binding(), filter, stats, outputRecorder);
    }

    // the filter is installed after the binding, so a driver that sees the filter sees the binding
    private AppliedBloomFilter activeFilter()
    {
        return bloomFilter.isActive() ? bloomFilter.filter() : null;
    }

    /// Adds the rows the driver tested to the task's counts. Call it before the partitioner returns to its pool.
    public void finish(PagePartitioner partitioner)
    {
        partitioner.publishBloomCounts(stats);
    }

    /// Adds what the filter did for the driver to the output's metrics, once the driver finished.
    public Metrics addMetrics(Metrics metrics)
    {
        return bloomFilter.addMetrics(metrics, stats);
    }

    @Override
    public void close()
    {
        if (closed) {
            return;
        }
        closed = true;
        bloomFilter.operatorClosed();
    }
}
