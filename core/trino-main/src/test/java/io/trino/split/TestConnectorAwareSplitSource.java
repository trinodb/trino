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
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.testing.TestingTicker;
import io.airlift.units.Duration;
import io.trino.plugin.base.metrics.DurationTiming;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.server.AdaptiveDynamicFilter;
import io.trino.server.AdaptiveDynamicFilter.LazyDynamicFilter;
import io.trino.server.AdaptiveDynamicFilter.Resolution;
import io.trino.server.DynamicFilterWaitTier;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.DynamicFilterSnapshot;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.predicate.TupleDomain;
import io.trino.split.AdaptiveDynamicFilterWait.ReleaseReason;
import io.trino.split.SplitSource.SplitBatch;
import io.trino.sql.planner.plan.DynamicFilterId;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.trino.server.AdaptiveDynamicFilter.Resolution.COLLECTED;
import static io.trino.server.DynamicFilterWaitTier.BENEFICIAL_BREAKER;
import static io.trino.server.DynamicFilterWaitTier.BREAKER;
import static io.trino.server.DynamicFilterWaitTier.CONDITIONAL_BREAKER;
import static io.trino.server.DynamicFilterWaitTier.GATING_BREAKER;
import static io.trino.server.DynamicFilterWaitTier.STREAMING;
import static io.trino.split.AdaptiveDynamicFilterWait.DECIDED_BENEFICIAL;
import static io.trino.split.AdaptiveDynamicFilterWait.DECIDED_NOT_BENEFICIAL;
import static io.trino.split.AdaptiveDynamicFilterWait.ReleaseReason.CAP;
import static io.trino.split.AdaptiveDynamicFilterWait.ReleaseReason.DEADLINE;
import static io.trino.split.AdaptiveDynamicFilterWait.ReleaseReason.DEMOTED;
import static io.trino.split.AdaptiveDynamicFilterWait.WAIT_TIME;
import static io.trino.split.AdaptiveDynamicFilterWait.releasedMetricName;
import static io.trino.split.AdaptiveDynamicFilterWait.waitedMetricName;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestConnectorAwareSplitSource
{
    private static final DynamicFilterId FILTER = new DynamicFilterId("df");
    private static final Duration MAX_WAIT = new Duration(60, SECONDS);
    private static final Duration BREAKER_MAX_WAIT = new Duration(10, SECONDS);

    private final TestingTicker ticker = new TestingTicker();

    @Test
    public void testStreamingWaitsPastConnectorBudgetUntilResolved()
    {
        SettableFuture<Resolution> resolved = SettableFuture.create();
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(1000);
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, adaptiveDynamicFilter(STREAMING, resolved), ticker);

        // the stage asks for splits only after the connector budget has passed
        ticker.increment(5, SECONDS);
        ListenableFuture<SplitBatch> batch = source.getNextBatch(10);
        assertThat(batch).isNotDone();

        ticker.increment(2, SECONDS);
        resolved.set(COLLECTED);
        assertThat(getFutureValue(batch).getSplits()).isEmpty();
        assertThat(connectorSource.requests()).isEqualTo(0);

        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        // the wait starts with the first split request, not with the split source
        assertThat(source.getMetrics().getMetrics())
                .containsEntry(waitedMetricName(STREAMING), new LongCount(1))
                .containsEntry(releasedMetricName(ReleaseReason.COLLECTED), new LongCount(1))
                .containsEntry(WAIT_TIME, new DurationTiming(new Duration(2, SECONDS)));
    }

    @Test
    public void testStreamingWaitEndsAtCapOrConnectorBudget()
    {
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(1000);
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, adaptiveDynamicFilter(STREAMING, SettableFuture.create()), ticker);

        assertWaiting(source);
        ticker.increment(59, SECONDS);
        assertWaiting(source);

        ticker.increment(1, SECONDS);
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        assertThat(source.getMetrics().getMetrics())
                .containsEntry(releasedMetricName(CAP), new LongCount(1))
                .doesNotContainKey(releasedMetricName(DEADLINE));

        // a connector budget beyond the maximum wait still applies, and its end is not a cap hit
        connectorSource = new TestingConnectorSplitSource(90_000);
        source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, adaptiveDynamicFilter(STREAMING, SettableFuture.create()), ticker);

        assertWaiting(source);
        ticker.increment(89, SECONDS);
        assertWaiting(source);

        ticker.increment(1, SECONDS);
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        assertThat(source.getMetrics().getMetrics())
                .containsEntry(releasedMetricName(DEADLINE), new LongCount(1))
                .doesNotContainKey(releasedMetricName(CAP));
    }

    @Test
    public void testWaitsForEachFilterInItsTier()
    {
        SettableFuture<Resolution> streamingResolved = SettableFuture.create();
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(1000);
        AdaptiveDynamicFilter dynamicFilter = adaptiveDynamicFilter(ImmutableList.of(
                new LazyDynamicFilter(new DynamicFilterId("breaker"), BREAKER, SettableFuture.create()),
                new LazyDynamicFilter(new DynamicFilterId("streaming"), STREAMING, streamingResolved)));
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, dynamicFilter, ticker);

        assertWaiting(source);

        // the breaker filter is released with the connector budget, while the streaming filter still has time left
        ticker.increment(1, SECONDS);
        ListenableFuture<SplitBatch> batch = source.getNextBatch(10);
        assertThat(batch).isNotDone();

        streamingResolved.set(COLLECTED);
        assertThat(getFutureValue(batch).getSplits()).isEmpty();
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        assertThat(source.getMetrics().getMetrics())
                .containsEntry(waitedMetricName(BREAKER), new LongCount(1))
                .containsEntry(waitedMetricName(STREAMING), new LongCount(1))
                .containsEntry(releasedMetricName(DEADLINE), new LongCount(1))
                .containsEntry(releasedMetricName(ReleaseReason.COLLECTED), new LongCount(1));
    }

    @Test
    public void testCloseCancelsWait()
    {
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(1000);
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, adaptiveDynamicFilter(STREAMING, SettableFuture.create()), ticker);
        // the split manager buffers the split source, which requests the next batch as soon as one completes
        SplitSource bufferingSource = new BufferingSplitSource(source, directExecutor(), 100);

        ListenableFuture<SplitBatch> batch = bufferingSource.getNextBatch(100);
        ticker.increment(2, SECONDS);
        // the query ends while the scan waits
        bufferingSource.close();
        assertThatThrownBy(() -> getFutureValue(batch)).isInstanceOf(CancellationException.class);
        assertThat(connectorSource.requests()).isEqualTo(0);
        Metrics metrics = source.getMetrics();
        assertThat(metrics.getMetrics()).containsEntry(WAIT_TIME, new DurationTiming(new Duration(2, SECONDS)));

        ticker.increment(1, HOURS);
        assertThat(source.getMetrics()).isEqualTo(metrics);
    }

    @Test
    public void testBreakerTiersWaitUntilBreakerMaxWait()
    {
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(1000);
        AdaptiveDynamicFilter dynamicFilter = adaptiveDynamicFilter(ImmutableList.of(
                new LazyDynamicFilter(new DynamicFilterId("beneficial"), BENEFICIAL_BREAKER, SettableFuture.create()),
                new LazyDynamicFilter(new DynamicFilterId("gating"), GATING_BREAKER, SettableFuture.create()),
                new LazyDynamicFilter(new DynamicFilterId("conditional"), CONDITIONAL_BREAKER, SettableFuture.create(), SettableFuture.create())));
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, dynamicFilter, ticker);

        // the deadline is set from split source creation, not from the first split request, and an undecided
        // conditional filter waits like a gating one, past the connector budget
        ticker.increment(9, SECONDS);
        assertWaiting(source);

        ticker.increment(1, SECONDS);
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        assertThat(source.getMetrics().getMetrics())
                .containsEntry(waitedMetricName(BENEFICIAL_BREAKER), new LongCount(1))
                .containsEntry(waitedMetricName(GATING_BREAKER), new LongCount(1))
                .containsEntry(waitedMetricName(CONDITIONAL_BREAKER), new LongCount(1))
                .containsEntry(releasedMetricName(DEADLINE), new LongCount(3));

        // a connector budget beyond the breaker maximum wait still applies
        connectorSource = new TestingConnectorSplitSource(20_000);
        source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, adaptiveDynamicFilter(BENEFICIAL_BREAKER, SettableFuture.create()), ticker);

        ticker.increment(19, SECONDS);
        assertWaiting(source);

        ticker.increment(1, SECONDS);
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
    }

    @Test
    public void testConditionalBreakerWaitsInDecidedTier()
    {
        // decided not beneficial after the connector budget, the scan stops waiting at once
        SettableFuture<DynamicFilterWaitTier> decided = SettableFuture.create();
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(1000);
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, conditionalDynamicFilter(SettableFuture.create(), decided), ticker);

        ticker.increment(5, SECONDS);
        ListenableFuture<SplitBatch> batch = source.getNextBatch(10);
        assertThat(batch).isNotDone();
        decided.set(BREAKER);
        assertThat(getFutureValue(batch).getSplits()).isEmpty();
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        assertThat(source.getMetrics().getMetrics())
                .containsEntry(waitedMetricName(CONDITIONAL_BREAKER), new LongCount(1))
                .containsEntry(releasedMetricName(DEMOTED), new LongCount(1))
                .containsEntry(DECIDED_NOT_BENEFICIAL, new LongCount(1))
                .doesNotContainKey(DECIDED_BENEFICIAL);

        // decided not beneficial before the connector budget, the scan still waits for the budget, as under the fixed policy
        decided = SettableFuture.create();
        connectorSource = new TestingConnectorSplitSource(1000);
        source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, conditionalDynamicFilter(SettableFuture.create(), decided), ticker);

        ticker.increment(200, MILLISECONDS);
        batch = source.getNextBatch(10);
        decided.set(BREAKER);
        assertThat(getFutureValue(batch).getSplits()).isEmpty();
        assertWaiting(source);
        ticker.increment(800, MILLISECONDS);
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        assertThat(source.getMetrics().getMetrics())
                .containsEntry(releasedMetricName(DEMOTED), new LongCount(1))
                .containsEntry(DECIDED_NOT_BENEFICIAL, new LongCount(1));

        // decided beneficial, the scan waits until the filter resolves
        SettableFuture<Resolution> resolved = SettableFuture.create();
        decided = SettableFuture.create();
        connectorSource = new TestingConnectorSplitSource(1000);
        source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, conditionalDynamicFilter(resolved, decided), ticker);

        ticker.increment(5, SECONDS);
        batch = source.getNextBatch(10);
        decided.set(BENEFICIAL_BREAKER);
        assertThat(getFutureValue(batch).getSplits()).isEmpty();
        batch = source.getNextBatch(10);
        assertThat(batch).isNotDone();
        resolved.set(COLLECTED);
        assertThat(getFutureValue(batch).getSplits()).isEmpty();
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        assertThat(source.getMetrics().getMetrics())
                .containsEntry(releasedMetricName(ReleaseReason.COLLECTED), new LongCount(1))
                .containsEntry(DECIDED_BENEFICIAL, new LongCount(1))
                .doesNotContainKey(DECIDED_NOT_BENEFICIAL);
    }

    @Test
    public void testBreakerWaitsForConnectorBudget()
    {
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(1000);
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, adaptiveDynamicFilter(BREAKER, SettableFuture.create()), ticker);

        ticker.increment(500, MILLISECONDS);
        assertWaiting(source);

        ticker.increment(500, MILLISECONDS);
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        assertThat(source.getMetrics().getMetrics())
                .containsEntry(waitedMetricName(BREAKER), new LongCount(1))
                .containsEntry(releasedMetricName(DEADLINE), new LongCount(1));
    }

    @Test
    public void testZeroBudgetOptsOut()
    {
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(0);
        AdaptiveDynamicFilter dynamicFilter = adaptiveDynamicFilter(ImmutableList.of(
                new LazyDynamicFilter(new DynamicFilterId("streaming"), STREAMING, SettableFuture.create()),
                new LazyDynamicFilter(new DynamicFilterId("conditional"), CONDITIONAL_BREAKER, SettableFuture.create(), SettableFuture.create())));
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, dynamicFilter, ticker);

        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        assertThat(source.getMetrics()).isEqualTo(Metrics.EMPTY);
    }

    @Test
    public void testUnlimitedBudgetWaitsUntilResolved()
    {
        SettableFuture<Resolution> resolved = SettableFuture.create();
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(Long.MAX_VALUE);
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, adaptiveDynamicFilter(BREAKER, resolved), ticker);

        ticker.increment(1, HOURS);
        ListenableFuture<SplitBatch> batch = source.getNextBatch(10);
        assertThat(batch).isNotDone();

        resolved.set(Resolution.UNBLOCKED);
        assertThat(batch).isDone();
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        assertThat(source.getMetrics().getMetrics())
                .containsEntry(releasedMetricName(ReleaseReason.UNBLOCKED), new LongCount(1));
    }

    @Test
    public void testFixedPolicyWaitsForConnectorBudgetOnly()
    {
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(1000);
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, new PendingDynamicFilter(), ticker);

        ticker.increment(500, MILLISECONDS);
        assertWaiting(source);

        // unlike a streaming filter under the adaptive policy, the wait ends with the connector budget
        ticker.increment(500, MILLISECONDS);
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        assertThat(source.getMetrics()).isEqualTo(Metrics.EMPTY);
    }

    /**
     * Asserts that the source waits before its next split request. The wait's timeout runs on the system clock,
     * which the testing ticker does not advance, so the request is canceled to make way for the next one.
     */
    private static void assertWaiting(ConnectorAwareSplitSource source)
    {
        ListenableFuture<SplitBatch> batch = source.getNextBatch(10);
        assertThat(batch).isNotDone();
        batch.cancel(false);
    }

    private static AdaptiveDynamicFilter adaptiveDynamicFilter(DynamicFilterWaitTier tier, ListenableFuture<Resolution> resolved)
    {
        return adaptiveDynamicFilter(ImmutableList.of(new LazyDynamicFilter(FILTER, tier, resolved)));
    }

    private static AdaptiveDynamicFilter conditionalDynamicFilter(ListenableFuture<Resolution> resolved, ListenableFuture<DynamicFilterWaitTier> decided)
    {
        return adaptiveDynamicFilter(ImmutableList.of(new LazyDynamicFilter(FILTER, CONDITIONAL_BREAKER, resolved, decided)));
    }

    private static AdaptiveDynamicFilter adaptiveDynamicFilter(List<LazyDynamicFilter> lazyDynamicFilters)
    {
        return new AdaptiveDynamicFilter(new PendingDynamicFilter(), lazyDynamicFilters, MAX_WAIT, BREAKER_MAX_WAIT);
    }

    private static class PendingDynamicFilter
            implements DynamicFilter
    {
        @Override
        public Set<ColumnHandle> getColumnsCovered()
        {
            return ImmutableSet.of();
        }

        @Override
        public CompletableFuture<?> isBlocked()
        {
            return new CompletableFuture<>();
        }

        @Override
        public boolean isComplete()
        {
            return false;
        }

        @Override
        public boolean isAwaitable()
        {
            return true;
        }

        @Override
        public TupleDomain<ColumnHandle> getCurrentPredicate()
        {
            return TupleDomain.all();
        }
    }

    private static class TestingConnectorSplitSource
            implements ConnectorSplitSource
    {
        private final long dynamicFilterWaitTimeoutMillis;
        private int requests;

        public TestingConnectorSplitSource(long dynamicFilterWaitTimeoutMillis)
        {
            this.dynamicFilterWaitTimeoutMillis = dynamicFilterWaitTimeoutMillis;
        }

        public int requests()
        {
            return requests;
        }

        @Override
        public long getRequestedDynamicFilterWaitTimeoutMillis()
        {
            return dynamicFilterWaitTimeoutMillis;
        }

        @Override
        public CompletableFuture<List<ConnectorSplit>> getNextBatch(int maxSize, DynamicFilterSnapshot dynamicFilterSnapshot)
        {
            requests++;
            return completedFuture(ImmutableList.of());
        }

        @Override
        public void close() {}

        @Override
        public boolean isFinished()
        {
            return false;
        }
    }
}
