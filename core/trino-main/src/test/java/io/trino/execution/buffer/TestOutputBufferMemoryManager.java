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
package io.trino.execution.buffer;

import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.stats.TDigest;
import io.airlift.testing.TestingTicker;
import io.airlift.units.Duration;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.MemoryReservationHandler;
import io.trino.plugin.base.metrics.DurationTiming;
import io.trino.plugin.base.util.Lazy;
import io.trino.spi.metrics.Metrics;
import org.junit.jupiter.api.Test;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.trino.execution.buffer.OutputBufferInfo.BUFFER_FULL_TIME_METRIC_NAME;
import static io.trino.execution.buffer.OutputBufferInfo.MEMORY_BLOCKED_TIME_METRIC_NAME;
import static io.trino.memory.context.AggregatedMemoryContext.newRootAggregatedMemoryContext;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.assertj.core.api.Assertions.assertThat;

final class TestOutputBufferMemoryManager
{
    private static final long MAX_BUFFERED_BYTES = 1024;

    @Test
    void testUtilizationHistogramWithStalledTicker()
    {
        // a ticker that never advances yields zero-duration samples, which must not reach the TDigest
        OutputBufferMemoryManager memoryManager = createMemoryManager(new TestingTicker());

        memoryManager.updateMemoryUsage(512);
        memoryManager.updateMemoryUsage(-512);
        memoryManager.close();

        assertThat(memoryManager.getUtilizationHistogram().getCount()).isEqualTo(0);
    }

    @Test
    void testUtilizationHistogramWithAdvancingTicker()
    {
        TestingTicker ticker = new TestingTicker();
        OutputBufferMemoryManager memoryManager = createMemoryManager(ticker);

        ticker.increment(1, NANOSECONDS);
        memoryManager.updateMemoryUsage(MAX_BUFFERED_BYTES);
        ticker.increment(1, NANOSECONDS);
        memoryManager.updateMemoryUsage(-MAX_BUFFERED_BYTES);
        ticker.increment(1, NANOSECONDS);

        // one sample per recording: the initial empty buffer, the full buffer, and the empty buffer again
        TDigest histogram = memoryManager.getUtilizationHistogram();
        assertThat(histogram.getCount()).isEqualTo(3);
        assertThat(histogram.getMin()).isEqualTo(0.0);
        assertThat(histogram.getMax()).isEqualTo(1.0);
    }

    @Test
    void testBufferFullTime()
    {
        TestingTicker ticker = new TestingTicker();
        OutputBufferMemoryManager memoryManager = createMemoryManager(ticker);

        // time spent with room in the buffer is not full time
        ticker.increment(1, NANOSECONDS);
        memoryManager.updateMemoryUsage(MAX_BUFFERED_BYTES + 1);
        ticker.increment(5, NANOSECONDS);
        assertThat(memoryManager.getMetrics()).isEqualTo(blockedTimeMetrics(5, 0));
        memoryManager.updateMemoryUsage(-(MAX_BUFFERED_BYTES + 1));
        ticker.increment(1, NANOSECONDS);

        assertThat(memoryManager.getMetrics()).isEqualTo(blockedTimeMetrics(5, 0));
    }

    @Test
    void testMemoryBlockedTime()
    {
        TestingTicker ticker = new TestingTicker();
        SettableFuture<Void> memoryFuture = SettableFuture.create();
        OutputBufferMemoryManager memoryManager = createMemoryManager(ticker, newRootAggregatedMemoryContext(new BlockingMemoryReservationHandler(memoryFuture), 0));

        // the pool has no room, so the wait starts before the buffer is full
        memoryManager.updateMemoryUsage(1);
        ticker.increment(3, NANOSECONDS);
        // the buffer becomes full while the wait continues
        memoryManager.updateMemoryUsage(MAX_BUFFERED_BYTES);
        ticker.increment(5, NANOSECONDS);
        // the memory wait ends when the pool frees memory, even though the buffer stays full
        memoryFuture.set(null);
        ticker.increment(2, NANOSECONDS);
        // the buffer stops blocking on full once no more pages will be added
        memoryManager.setNoBlockOnFull();
        ticker.increment(1, NANOSECONDS);

        assertThat(memoryManager.getMetrics()).isEqualTo(blockedTimeMetrics(7, 8));
    }

    private static Metrics blockedTimeMetrics(long bufferFullNanos, long memoryBlockedNanos)
    {
        return new Metrics(ImmutableMap.of(
                BUFFER_FULL_TIME_METRIC_NAME, new DurationTiming(new Duration(bufferFullNanos, NANOSECONDS)),
                MEMORY_BLOCKED_TIME_METRIC_NAME, new DurationTiming(new Duration(memoryBlockedNanos, NANOSECONDS))));
    }

    private static OutputBufferMemoryManager createMemoryManager(Ticker ticker)
    {
        return createMemoryManager(ticker, newSimpleAggregatedMemoryContext());
    }

    private static OutputBufferMemoryManager createMemoryManager(Ticker ticker, AggregatedMemoryContext memoryContext)
    {
        return new OutputBufferMemoryManager(
                MAX_BUFFERED_BYTES,
                Lazy.from(() -> memoryContext.newLocalMemoryContext(TestOutputBufferMemoryManager.class.getSimpleName())),
                directExecutor(),
                ticker);
    }

    private record BlockingMemoryReservationHandler(ListenableFuture<Void> blockedFuture)
            implements MemoryReservationHandler
    {
        @Override
        public ListenableFuture<Void> reserveMemory(String allocationTag, long delta)
        {
            return blockedFuture;
        }

        @Override
        public boolean tryReserveMemory(String allocationTag, long delta)
        {
            return true;
        }
    }
}
