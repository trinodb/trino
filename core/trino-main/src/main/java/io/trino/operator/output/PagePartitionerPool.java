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

import com.google.common.collect.ImmutableList;
import com.google.common.io.Closer;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.operator.OperatorContext;
import io.trino.operator.output.PagePartitioner.OutputRecorder;
import io.trino.spi.metrics.Metrics;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.List;
import java.util.Queue;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.plugin.base.util.Closables.closeAllSuppress;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElseGet;

public class PagePartitionerPool
{
    private final Supplier<PagePartitioner> pagePartitionerSupplier;
    /**
     * Maximum number of free {@link PagePartitioner}s.
     * In normal conditions, in the steady state,
     * the number of free {@link PagePartitioner}s is going to be close to 0.
     * There is a possible case though, where initially big number of concurrent drivers, say 128,
     * drops to a small number e.g., 32 in a steady state. This could cause a lot of memory
     * to be retained by the unused buffers.
     * To defend against that, {@link #maxFree} limits the number of free buffers,
     * thus limiting unused memory.
     */
    private final int maxFree;
    @GuardedBy("this")
    private final Queue<PagePartitioner> free = new ArrayDeque<>();
    @GuardedBy("this")
    private boolean closed;
    // polled and not yet returned to free or closed
    @GuardedBy("this")
    private int outstanding;
    // serializer metrics of the pages close() writes, which no operator reports; read by pipeline stats
    private volatile Metrics closeMetrics = Metrics.EMPTY;

    public PagePartitionerPool(int maxFree, Supplier<PagePartitioner> pagePartitionerSupplier)
    {
        this.maxFree = maxFree;
        this.pagePartitionerSupplier = requireNonNull(pagePartitionerSupplier, "pagePartitionerSupplier is null");
    }

    public synchronized PagePartitioner poll()
    {
        checkArgument(!closed, "The pool is already closed");
        PagePartitioner pagePartitioner = requireNonNullElseGet(free.poll(), pagePartitionerSupplier);
        outstanding++;
        return pagePartitioner;
    }

    /**
     * Returns the {@link PagePartitioner} to the pool. When the pool is closed or already holds {@code maxFree} free
     * partitioners, its buffered rows move into a free partitioner. After {@link #close()}, rows of returned partitioners
     * stay buffered until the last outstanding partitioner is returned and flushes them. It is closed if preparing it
     * for release fails. The returned serializer metrics include the pages this call serializes by merging or closing
     * partitioners.
     */
    public Metrics release(PagePartitioner pagePartitioner, OperatorContext operatorContext)
    {
        return release(pagePartitioner, () -> pagePartitioner.prepareForRelease(operatorContext));
    }

    public Metrics release(PagePartitioner pagePartitioner, OutputRecorder outputRecorder)
    {
        return release(pagePartitioner, () -> pagePartitioner.prepareForRelease(outputRecorder));
    }

    private Metrics release(PagePartitioner pagePartitioner, Supplier<Metrics> prepareForRelease)
    {
        Metrics metrics;
        try {
            metrics = prepareForRelease.get();
        }
        catch (Throwable e) {
            closeAfterFailure(e, pagePartitioner);
            throw e;
        }

        PagePartitioner mergeTarget;
        synchronized (this) {
            if (free.size() < maxFree && (!closed || (free.isEmpty() && outstanding > 1))) {
                free.add(pagePartitioner);
                checkState(outstanding > 0, "No partitioner is outstanding");
                outstanding--;
                return metrics;
            }
            mergeTarget = free.poll();
        }

        // merging and closing can take a long time (flush->serialization), we want to keep them out of the synchronized block
        Metrics.Accumulator metricsAccumulator = Metrics.accumulator().add(metrics);
        try {
            if (mergeTarget != null) {
                metricsAccumulator.add(mergeTarget.mergeFrom(pagePartitioner));
            }
            metricsAccumulator.add(pagePartitioner.flushAndClose());
        }
        catch (Throwable e) {
            closeAfterFailure(e, mergeTarget, pagePartitioner);
            throw e;
        }
        Collection<PagePartitioner> toClose;
        synchronized (this) {
            // other releases may have filled the free partitioners during the merge
            if (mergeTarget != null && free.size() < maxFree) {
                free.add(mergeTarget);
                mergeTarget = null;
            }
            toClose = markReleased();
        }
        closeSafely(Stream.concat(Stream.ofNullable(mergeTarget), toClose.stream()).collect(toImmutableList()), metricsAccumulator);
        return metricsAccumulator.get();
    }

    /**
     * Closes the pool. When every partitioner has been released, it flushes and closes the free partitioners, and
     * {@link #getCloseMetrics()} reports the serializer metrics of the pages it writes.
     */
    public void close()
    {
        // pagePartitioner.close can take a long time (flush->serialization), we want to keep it out of the synchronized block
        Collection<PagePartitioner> toClose = markClosed();
        if (toClose.isEmpty()) {
            return;
        }
        Metrics.Accumulator metricsAccumulator = Metrics.accumulator();
        closeSafely(toClose, metricsAccumulator);
        closeMetrics = metricsAccumulator.get();
    }

    /**
     * Returns the serializer metrics of the pages {@link #close()} writes, which are empty if it writes none.
     */
    public Metrics getCloseMetrics()
    {
        return closeMetrics;
    }

    private static void closeSafely(Collection<PagePartitioner> toClose, Metrics.Accumulator metricsAccumulator)
    {
        try (Closer closer = Closer.create()) {
            toClose.forEach(pagePartitioner -> closer.register(() -> metricsAccumulator.add(pagePartitioner.flushAndClose())));
        }
        catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private void closeAfterFailure(Throwable failure, PagePartitioner... pagePartitioners)
    {
        closeAllSuppress(failure, pagePartitioners);
        closeAllSuppress(failure, markReleased().toArray(new AutoCloseable[0]));
    }

    private synchronized Collection<PagePartitioner> markClosed()
    {
        closed = true;
        return drainFreeIfAllReleased();
    }

    private synchronized Collection<PagePartitioner> markReleased()
    {
        checkState(outstanding > 0, "No partitioner is outstanding");
        outstanding--;
        return drainFreeIfAllReleased();
    }

    @GuardedBy("this")
    private List<PagePartitioner> drainFreeIfAllReleased()
    {
        if (!closed || outstanding > 0) {
            return ImmutableList.of();
        }
        List<PagePartitioner> toClose = ImmutableList.copyOf(free);
        free.clear();
        return toClose;
    }
}
