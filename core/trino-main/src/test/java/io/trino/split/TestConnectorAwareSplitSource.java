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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.testing.TestingTicker;
import io.airlift.units.Duration;
import io.trino.plugin.base.metrics.DurationTiming;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.DynamicFilterSnapshot;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.predicate.TupleDomain;
import io.trino.split.AdaptiveDynamicFilter.LazyDynamicFilter;
import io.trino.split.AdaptiveDynamicFilter.Resolution;
import io.trino.split.AdaptiveDynamicFilterWait.ReleaseReason;
import io.trino.split.SplitSource.SplitBatch;
import io.trino.sql.planner.plan.DynamicFilterId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.google.common.util.concurrent.Futures.immediateFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.trino.split.AdaptiveDynamicFilter.Resolution.COLLECTED;
import static io.trino.split.AdaptiveDynamicFilterWait.DECIDED_BENEFICIAL;
import static io.trino.split.AdaptiveDynamicFilterWait.DECIDED_NOT_BENEFICIAL;
import static io.trino.split.AdaptiveDynamicFilterWait.ReleaseReason.DEADLINE;
import static io.trino.split.AdaptiveDynamicFilterWait.ReleaseReason.DEMOTED;
import static io.trino.split.AdaptiveDynamicFilterWait.WAIT_TIME;
import static io.trino.split.AdaptiveDynamicFilterWait.releasedMetricName;
import static io.trino.split.AdaptiveDynamicFilterWait.waitedMetricName;
import static io.trino.split.DynamicFilterWaitTier.BENEFICIAL;
import static io.trino.split.DynamicFilterWaitTier.CONDITIONAL;
import static io.trino.split.DynamicFilterWaitTier.CONNECTOR_BUDGET;
import static io.trino.split.DynamicFilterWaitTier.GATING;
import static io.trino.split.DynamicFilterWaitTier.STREAMING;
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
    private static final Duration BLOCKING_MAX_WAIT = new Duration(10, SECONDS);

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
    public void testStreamingWaitEndsAtMaxWaitOrConnectorBudget()
    {
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(1000);
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, adaptiveDynamicFilter(STREAMING, SettableFuture.create()), ticker);

        // the maximum wait is timed from the first split request, not from split source creation
        ticker.increment(5, SECONDS);
        assertWaiting(source);
        ticker.increment(59, SECONDS);
        assertWaiting(source);

        ticker.increment(1, SECONDS);
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        assertThat(source.getMetrics().getMetrics())
                .containsEntry(releasedMetricName(ReleaseReason.MAX_WAIT), new LongCount(1))
                .doesNotContainKey(releasedMetricName(DEADLINE));

        // a connector budget beyond the maximum wait still applies, and its end is not a release by the maximum wait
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
                .doesNotContainKey(releasedMetricName(ReleaseReason.MAX_WAIT));
    }

    @Test
    public void testWaitsForEachFilterInItsTier()
    {
        SettableFuture<Resolution> streamingResolved = SettableFuture.create();
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(1000);
        AdaptiveDynamicFilter dynamicFilter = adaptiveDynamicFilter(ImmutableList.of(
                new LazyDynamicFilter(new DynamicFilterId("connector_budget"), CONNECTOR_BUDGET, SettableFuture.create(), () -> false),
                new LazyDynamicFilter(new DynamicFilterId("streaming"), STREAMING, streamingResolved, () -> false)));
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, dynamicFilter, ticker);

        assertWaiting(source);

        // the connector budget filter is released with the connector budget, while the streaming filter still has time left
        ticker.increment(1, SECONDS);
        ListenableFuture<SplitBatch> batch = source.getNextBatch(10);
        assertThat(batch).isNotDone();

        streamingResolved.set(COLLECTED);
        assertThat(getFutureValue(batch).getSplits()).isEmpty();
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        assertThat(source.getMetrics().getMetrics())
                .containsEntry(waitedMetricName(CONNECTOR_BUDGET), new LongCount(1))
                .containsEntry(waitedMetricName(STREAMING), new LongCount(1))
                .containsEntry(releasedMetricName(DEADLINE), new LongCount(1))
                .containsEntry(releasedMetricName(ReleaseReason.COLLECTED), new LongCount(1));
    }

    @Test
    public void testCloseCancelsWait()
    {
        SettableFuture<Resolution> resolved = SettableFuture.create();
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(1000);
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, adaptiveDynamicFilter(STREAMING, resolved), ticker);
        // the split manager buffers the split source, which requests the next batch as soon as one completes
        SplitSource bufferingSource = new BufferingSplitSource(source, directExecutor(), 100);

        ListenableFuture<SplitBatch> batch = bufferingSource.getNextBatch(100);
        ticker.increment(2, SECONDS);
        // the query ends while the scan waits
        bufferingSource.close();
        assertThatThrownBy(() -> getFutureValue(batch)).isInstanceOf(CancellationException.class);
        // the resolution of the filter is shared with the other scans that wait for it
        assertThat(resolved).isNotCancelled();
        assertThat(connectorSource.requests()).isEqualTo(0);
        Metrics metrics = source.getMetrics();
        assertThat(metrics.getMetrics()).containsEntry(WAIT_TIME, new DurationTiming(new Duration(2, SECONDS)));

        ticker.increment(1, HOURS);
        assertThat(source.getMetrics()).isEqualTo(metrics);
    }

    @Test
    public void testSplitRequestDuringWaitFails()
    {
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, new TestingConnectorSplitSource(1000), adaptiveDynamicFilter(STREAMING, SettableFuture.create()), ticker);

        ListenableFuture<SplitBatch> batch = source.getNextBatch(10);
        assertThat(batch).isNotDone();
        // the caller must wait for one batch before it requests the next
        assertThatThrownBy(() -> source.getNextBatch(10))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("requested splits while it waits for dynamic filters");
        batch.cancel(false);
    }

    @Test
    public void testBlockingTiersWaitUntilBlockingMaxWait()
    {
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(1000);
        AdaptiveDynamicFilter dynamicFilter = adaptiveDynamicFilter(ImmutableList.of(
                new LazyDynamicFilter(new DynamicFilterId("beneficial"), BENEFICIAL, SettableFuture.create(), () -> false),
                new LazyDynamicFilter(new DynamicFilterId("gating"), GATING, SettableFuture.create(), () -> false),
                new LazyDynamicFilter(new DynamicFilterId("conditional"), CONDITIONAL, SettableFuture.create(), SettableFuture.create(), () -> false)));
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, dynamicFilter, ticker);

        // the deadline is set from split source creation, not from the first split request, and an undecided
        // conditional filter waits like a gating one, past the connector budget
        ticker.increment(9, SECONDS);
        assertWaiting(source);

        ticker.increment(1, SECONDS);
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        assertThat(source.getMetrics().getMetrics())
                .containsEntry(waitedMetricName(BENEFICIAL), new LongCount(1))
                .containsEntry(waitedMetricName(GATING), new LongCount(1))
                .containsEntry(waitedMetricName(CONDITIONAL), new LongCount(1))
                .containsEntry(releasedMetricName(DEADLINE), new LongCount(3));

        // a connector budget beyond the blocking maximum wait still applies
        connectorSource = new TestingConnectorSplitSource(20_000);
        source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, adaptiveDynamicFilter(BENEFICIAL, SettableFuture.create()), ticker);

        ticker.increment(19, SECONDS);
        assertWaiting(source);

        ticker.increment(1, SECONDS);
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
    }

    @Test
    public void testBeneficialWaitsWhileBuildIsCutDown()
    {
        // the scan waits until the maximum wait from split source creation
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(1000);
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, adaptiveDynamicFilter(ImmutableList.of(new LazyDynamicFilter(FILTER, BENEFICIAL, SettableFuture.create(), () -> true))), ticker);
        ticker.increment(10, SECONDS);
        assertWaiting(source);
        ticker.increment(49, SECONDS);
        assertWaiting(source);
        ticker.increment(1, SECONDS);
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        assertThat(source.getMetrics().getMetrics()).containsEntry(releasedMetricName(ReleaseReason.MAX_WAIT), new LongCount(1));

        // or until the next check once a filter that should cut down the build turns out to remove few rows
        AtomicBoolean buildCutDown = new AtomicBoolean(true);
        connectorSource = new TestingConnectorSplitSource(1000);
        source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, adaptiveDynamicFilter(ImmutableList.of(new LazyDynamicFilter(FILTER, CONDITIONAL, SettableFuture.create(), immediateFuture(BENEFICIAL), buildCutDown::get))), ticker);
        ticker.increment(10, SECONDS);
        assertWaiting(source);
        buildCutDown.set(false);
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        assertThat(source.getMetrics().getMetrics()).containsEntry(releasedMetricName(DEADLINE), new LongCount(1));

        // a blocking maximum wait of zero leaves only the connector budget
        connectorSource = new TestingConnectorSplitSource(1000);
        AdaptiveDynamicFilter noBlockingWait = new AdaptiveDynamicFilter(
                new PendingDynamicFilter(),
                ImmutableList.of(new LazyDynamicFilter(FILTER, BENEFICIAL, SettableFuture.create(), () -> true)),
                MAX_WAIT,
                new Duration(0, SECONDS));
        source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, noBlockingWait, ticker);
        ticker.increment(1, SECONDS);
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
    }

    @Test
    public void testConditionalDecidedNotBeneficialAfterBudget()
    {
        SettableFuture<DynamicFilterWaitTier> decided = SettableFuture.create();
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(1000);
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, conditionalDynamicFilter(SettableFuture.create(), decided), ticker);

        ticker.increment(5, SECONDS);
        ListenableFuture<SplitBatch> batch = source.getNextBatch(10);
        assertThat(batch).isNotDone();

        // the connector budget has passed, so the scan stops waiting at once
        decided.set(CONNECTOR_BUDGET);
        assertThat(getFutureValue(batch).getSplits()).isEmpty();
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        assertThat(source.getMetrics().getMetrics())
                .containsEntry(waitedMetricName(CONDITIONAL), new LongCount(1))
                .containsEntry(releasedMetricName(DEMOTED), new LongCount(1))
                .containsEntry(DECIDED_NOT_BENEFICIAL, new LongCount(1))
                .doesNotContainKey(DECIDED_BENEFICIAL);
    }

    @Test
    public void testConditionalDecidedNotBeneficialWithinBudget()
    {
        SettableFuture<DynamicFilterWaitTier> decided = SettableFuture.create();
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(1000);
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, conditionalDynamicFilter(SettableFuture.create(), decided), ticker);

        ticker.increment(200, MILLISECONDS);
        ListenableFuture<SplitBatch> batch = source.getNextBatch(10);
        decided.set(CONNECTOR_BUDGET);
        assertThat(getFutureValue(batch).getSplits()).isEmpty();

        // the scan still waits for the connector budget, as under the fixed policy
        assertWaiting(source);
        ticker.increment(800, MILLISECONDS);
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        assertThat(source.getMetrics().getMetrics())
                .containsEntry(releasedMetricName(DEMOTED), new LongCount(1))
                .containsEntry(DECIDED_NOT_BENEFICIAL, new LongCount(1));
    }

    @Test
    public void testConditionalDecidedBeneficial()
    {
        SettableFuture<Resolution> resolved = SettableFuture.create();
        SettableFuture<DynamicFilterWaitTier> decided = SettableFuture.create();
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(1000);
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, conditionalDynamicFilter(resolved, decided), ticker);

        ticker.increment(5, SECONDS);
        ListenableFuture<SplitBatch> batch = source.getNextBatch(10);
        decided.set(BENEFICIAL);
        assertThat(getFutureValue(batch).getSplits()).isEmpty();

        // the scan waits until the filter resolves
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
    public void testConditionalDecidedBeneficialUntilBlockingMaxWait()
    {
        SettableFuture<DynamicFilterWaitTier> decided = SettableFuture.create();
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(1000);
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, conditionalDynamicFilter(SettableFuture.create(), decided), ticker);

        assertWaiting(source);
        decided.set(BENEFICIAL);

        // a filter decided beneficial waits no longer than the blocking maximum wait when nothing cuts down its build
        ticker.increment(9, SECONDS);
        assertWaiting(source);
        ticker.increment(1, SECONDS);
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        assertThat(source.getMetrics().getMetrics())
                .containsEntry(releasedMetricName(DEADLINE), new LongCount(1))
                .containsEntry(DECIDED_BENEFICIAL, new LongCount(1));
    }

    @Test
    public void testConditionalDecidedBeforeFirstRequestWithinBudget()
    {
        SettableFuture<DynamicFilterWaitTier> decided = SettableFuture.create();
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(1000);
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, conditionalDynamicFilter(SettableFuture.create(), decided), ticker);

        ticker.increment(200, MILLISECONDS);
        decided.set(CONNECTOR_BUDGET);

        // the scan waits in the decided tier from its first request
        assertWaiting(source);
        ticker.increment(800, MILLISECONDS);
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        assertThat(source.getMetrics().getMetrics())
                .containsEntry(waitedMetricName(CONDITIONAL), new LongCount(1))
                .containsEntry(releasedMetricName(DEMOTED), new LongCount(1))
                .containsEntry(DECIDED_NOT_BENEFICIAL, new LongCount(1));
    }

    @Test
    public void testConditionalDecidedBeforeFirstRequestAfterBudget()
    {
        SettableFuture<DynamicFilterWaitTier> decided = SettableFuture.create();
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(1000);
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, conditionalDynamicFilter(SettableFuture.create(), decided), ticker);

        ticker.increment(5, SECONDS);
        decided.set(CONNECTOR_BUDGET);

        // the scan does not wait, so neither the filter nor its decision counts
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        assertThat(source.getMetrics()).isEqualTo(Metrics.EMPTY);
    }

    @Test
    public void testConditionalResolvedBeforeDecision()
    {
        SettableFuture<Resolution> resolved = SettableFuture.create();
        SettableFuture<DynamicFilterWaitTier> decided = SettableFuture.create();
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(1000);
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, conditionalDynamicFilter(resolved, decided), ticker);

        ticker.increment(5, SECONDS);
        ListenableFuture<SplitBatch> batch = source.getNextBatch(10);
        resolved.set(COLLECTED);
        assertThat(getFutureValue(batch).getSplits()).isEmpty();
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);

        // a decision after the scan proceeded changes nothing
        decided.set(BENEFICIAL);
        assertThat(source.getMetrics().getMetrics())
                .containsEntry(releasedMetricName(ReleaseReason.COLLECTED), new LongCount(1))
                .doesNotContainKey(DECIDED_BENEFICIAL)
                .doesNotContainKey(DECIDED_NOT_BENEFICIAL);
    }

    @Test
    public void testConnectorBudgetWait()
    {
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(1000);
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, adaptiveDynamicFilter(CONNECTOR_BUDGET, SettableFuture.create()), ticker);

        ticker.increment(500, MILLISECONDS);
        assertWaiting(source);

        ticker.increment(500, MILLISECONDS);
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        Metrics metrics = source.getMetrics();
        assertThat(metrics.getMetrics())
                .containsEntry(waitedMetricName(CONNECTOR_BUDGET), new LongCount(1))
                .containsEntry(releasedMetricName(DEADLINE), new LongCount(1));

        // once the scan requests splits, it no longer waits for the filter, which is still pending
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(2);
        assertThat(source.getMetrics()).isEqualTo(metrics);
    }

    @Test
    public void testFiltersResolvedOrExpiredBeforeFirstRequest()
    {
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(1000);
        AdaptiveDynamicFilter dynamicFilter = adaptiveDynamicFilter(ImmutableList.of(
                new LazyDynamicFilter(new DynamicFilterId("collected"), STREAMING, immediateFuture(COLLECTED), () -> false),
                new LazyDynamicFilter(new DynamicFilterId("expired"), CONNECTOR_BUDGET, SettableFuture.create(), () -> false)));
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, dynamicFilter, ticker);

        // the stage asks for splits only after the connector budget has passed and the other filter resolved
        ticker.increment(1, SECONDS);
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        // only the filters the scan waited for count
        assertThat(source.getMetrics()).isEqualTo(Metrics.EMPTY);
    }

    @Test
    public void testMergesConnectorMetrics()
    {
        Metrics connectorMetrics = new Metrics(ImmutableMap.of("connector metric", new LongCount(5)));
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(1000, connectorMetrics);
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, adaptiveDynamicFilter(CONNECTOR_BUDGET, SettableFuture.create()), ticker);
        assertThat(source.getMetrics()).isEqualTo(connectorMetrics);

        assertWaiting(source);
        ticker.increment(1, SECONDS);
        getFutureValue(source.getNextBatch(10));
        assertThat(source.getMetrics().getMetrics())
                .containsEntry("connector metric", new LongCount(5))
                .containsEntry(waitedMetricName(CONNECTOR_BUDGET), new LongCount(1));
    }

    @Test
    public void testZeroBudgetOptsOut()
    {
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(0);
        AdaptiveDynamicFilter dynamicFilter = adaptiveDynamicFilter(ImmutableList.of(
                new LazyDynamicFilter(new DynamicFilterId("streaming"), STREAMING, SettableFuture.create(), () -> false),
                new LazyDynamicFilter(new DynamicFilterId("conditional"), CONDITIONAL, SettableFuture.create(), SettableFuture.create(), () -> false)));
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, dynamicFilter, ticker);

        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        assertThat(source.getMetrics()).isEqualTo(Metrics.EMPTY);
    }

    @ParameterizedTest
    @EnumSource(Resolution.class)
    public void testUnlimitedBudgetWaitsUntilResolved(Resolution resolution)
    {
        SettableFuture<Resolution> resolved = SettableFuture.create();
        TestingConnectorSplitSource connectorSource = new TestingConnectorSplitSource(Long.MAX_VALUE);
        ConnectorAwareSplitSource source = new ConnectorAwareSplitSource(TEST_CATALOG_HANDLE, connectorSource, adaptiveDynamicFilter(CONNECTOR_BUDGET, resolved), ticker);

        ticker.increment(1, HOURS);
        ListenableFuture<SplitBatch> batch = source.getNextBatch(10);
        assertThat(batch).isNotDone();

        resolved.set(resolution);
        assertThat(batch).isDone();
        getFutureValue(source.getNextBatch(10));
        assertThat(connectorSource.requests()).isEqualTo(1);
        assertThat(source.getMetrics().getMetrics())
                .containsEntry(releasedMetricName(ReleaseReason.valueOf(resolution.name())), new LongCount(1));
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
        return adaptiveDynamicFilter(ImmutableList.of(new LazyDynamicFilter(FILTER, tier, resolved, () -> false)));
    }

    private static AdaptiveDynamicFilter conditionalDynamicFilter(ListenableFuture<Resolution> resolved, ListenableFuture<DynamicFilterWaitTier> decided)
    {
        return adaptiveDynamicFilter(ImmutableList.of(new LazyDynamicFilter(FILTER, CONDITIONAL, resolved, decided, () -> false)));
    }

    private static AdaptiveDynamicFilter adaptiveDynamicFilter(List<LazyDynamicFilter> lazyDynamicFilters)
    {
        return new AdaptiveDynamicFilter(new PendingDynamicFilter(), lazyDynamicFilters, MAX_WAIT, BLOCKING_MAX_WAIT);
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
        private final Metrics metrics;
        private int requests;

        public TestingConnectorSplitSource(long dynamicFilterWaitTimeoutMillis)
        {
            this(dynamicFilterWaitTimeoutMillis, Metrics.EMPTY);
        }

        public TestingConnectorSplitSource(long dynamicFilterWaitTimeoutMillis, Metrics metrics)
        {
            this.dynamicFilterWaitTimeoutMillis = dynamicFilterWaitTimeoutMillis;
            this.metrics = metrics;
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

        @Override
        public Metrics getMetrics()
        {
            return metrics;
        }
    }
}
