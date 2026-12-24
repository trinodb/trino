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

import com.google.common.collect.ImmutableMap;
import io.airlift.units.Duration;
import io.trino.operator.output.PartitionedOutputBloomFilter.State;
import io.trino.plugin.base.metrics.DurationTiming;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.spi.metrics.Metric;
import io.trino.spi.metrics.Metrics;

import java.util.Locale;
import java.util.Map;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/// What one partitioned output operator's Bloom filter did, reported as operator metrics. Every metric name starts with
/// [#METRIC_PREFIX].
final class BloomFilterStats
{
    static final String METRIC_PREFIX = "Bloom ";
    static final String ROWS_TESTED = METRIC_PREFIX + "rows tested";
    static final String ROWS_DROPPED = METRIC_PREFIX + "rows dropped";
    static final String BYTES_DROPPED = METRIC_PREFIX + "bytes dropped";
    static final String REHASHED_ROWS = METRIC_PREFIX + "rehashed rows";
    static final String PARTITIONS_SHORT_CIRCUITED = METRIC_PREFIX + "partitions short-circuited";
    static final String FILTER_BYTES = METRIC_PREFIX + "filter bytes";
    static final String WAIT_TIME = METRIC_PREFIX + "wait time";
    static final String WAIT_TIMEOUTS = METRIC_PREFIX + "wait timeouts";
    static final String WAITING_DRIVERS = METRIC_PREFIX + "waiting drivers";
    static final String STATE_PREFIX = METRIC_PREFIX + "state ";

    private long rowsTested;
    private long rowsDropped;
    private long bytesDropped;
    private long rehashedRows;
    private long partitionsShortCircuited;
    private long waitNanos;
    private long waitingDrivers;
    private long waitTimeouts;

    /// Records the rows of a page the filter tested and dropped, and the share of the page's bytes the dropped rows hold.
    void recordTested(long tested, long dropped, long droppedBytes)
    {
        rowsTested += tested;
        rowsDropped += dropped;
        bytesDropped += droppedBytes;
    }

    void recordRehashed(long rows)
    {
        rehashedRows += rows;
    }

    void recordShortCircuit()
    {
        partitionsShortCircuited++;
    }

    /// Records that the operator waited in the task's window. `timedOut` is true for only one operator of a window that
    /// ended before the filter arrived, so the timeouts summed over the task's operators count its windows, while the
    /// waiting drivers count every operator that waited in them.
    void recordWait(long nanos, boolean timedOut)
    {
        waitNanos += nanos;
        waitingDrivers++;
        if (timedOut) {
            waitTimeouts++;
        }
    }

    Metrics getMetrics(State state, long filterBytes)
    {
        ImmutableMap.Builder<String, Metric<?>> metrics = ImmutableMap.<String, Metric<?>>builder()
                .put(STATE_PREFIX + state.name().toLowerCase(Locale.ENGLISH), new LongCount(1));
        if (state == State.UNBOUND) {
            return new Metrics(metrics.buildOrThrow());
        }
        metrics.put(ROWS_TESTED, new LongCount(rowsTested))
                .put(ROWS_DROPPED, new LongCount(rowsDropped))
                .put(BYTES_DROPPED, new LongCount(bytesDropped))
                .put(REHASHED_ROWS, new LongCount(rehashedRows))
                .put(PARTITIONS_SHORT_CIRCUITED, new LongCount(partitionsShortCircuited))
                .put(WAIT_TIME, new DurationTiming(new Duration(waitNanos, NANOSECONDS)))
                .put(WAIT_TIMEOUTS, new LongCount(waitTimeouts))
                .put(WAITING_DRIVERS, new LongCount(waitingDrivers));
        if (state == State.APPLIED) {
            metrics.put(FILTER_BYTES, TDigestHistogram.fromValue(filterBytes));
        }
        return new Metrics(metrics.buildOrThrow());
    }

    /// The Bloom filter metrics among an output operator's metrics.
    static Metrics filterMetrics(Metrics metrics)
    {
        Map<String, Metric<?>> bloomMetrics = metrics.getMetrics().entrySet().stream()
                .filter(entry -> entry.getKey().startsWith(METRIC_PREFIX))
                .collect(toImmutableMap(Map.Entry::getKey, Map.Entry::getValue));
        return bloomMetrics.isEmpty() ? Metrics.EMPTY : new Metrics(bloomMetrics);
    }
}
