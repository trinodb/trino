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
import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.log.Logger;
import io.airlift.units.Duration;
import io.trino.plugin.base.metrics.DurationTiming;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.spi.metrics.Metric;
import io.trino.spi.metrics.Metrics;
import io.trino.split.AdaptiveDynamicFilter.LazyDynamicFilter;
import io.trino.sql.planner.plan.DynamicFilterId;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.Maps.toImmutableEnumMap;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * Decides how long a table scan waits for its lazy dynamic filters under the adaptive wait policy.
 * <p>
 * The scan waits while any pending filter has time left in its tier:
 * <ul>
 * <li>{@link DynamicFilterWaitTier#STREAMING}: the connector budget from split source creation, or the maximum
 * wait from the first split request, whichever ends later.</li>
 * <li>{@link DynamicFilterWaitTier#BENEFICIAL} and {@link DynamicFilterWaitTier#GATING}: the connector budget or the
 * blocking maximum wait, whichever is longer, from split source creation. In a chain of selective joins, each build
 * starts only once the filter of the join before it arrived. The scan therefore goes on waiting for a beneficial filter
 * while other filters {@linkplain LazyDynamicFilter#buildCutDown() cut down} its build, up to the maximum wait from split
 * source creation. A blocking maximum wait of zero turns this off.</li>
 * <li>{@link DynamicFilterWaitTier#CONNECTOR_BUDGET}: the connector budget from split source creation, as under the fixed policy.</li>
 * <li>{@link DynamicFilterWaitTier#CONDITIONAL}: like a gating filter until the coordinator decides the tier, and in the
 * decided tier from then on. A filter decided not beneficial is released as {@linkplain ReleaseReason#DEMOTED demoted}
 * once the connector budget has passed, at once if it already has.</li>
 * </ul>
 * A connector budget of zero opts out of waiting, and a budget of {@link Long#MAX_VALUE} waits until every filter resolves.
 * Under these rules the scan never waits less than under the fixed policy.
 */
@ThreadSafe
final class AdaptiveDynamicFilterWait
        implements DynamicFilterWait
{
    private static final Logger log = Logger.get(AdaptiveDynamicFilterWait.class);

    // how often a scan that waits past the blocking maximum wait checks that the build is still cut down
    private static final long BUILD_CHECK_MILLIS = 1000;

    @VisibleForTesting
    static final String WAIT_TIME = "Dynamic filter wait time";
    private static final Map<DynamicFilterWaitTier, String> WAITED_METRIC_NAMES = Stream.of(DynamicFilterWaitTier.values())
            .collect(toImmutableEnumMap(tier -> tier, tier -> "Dynamic filters waited (" + tier.name().toLowerCase(ENGLISH).replace('_', ' ') + ")"));
    private static final Map<ReleaseReason, String> RELEASED_METRIC_NAMES = Stream.of(ReleaseReason.values())
            .collect(toImmutableEnumMap(reason -> reason, reason -> "Dynamic filters released (" + reason.name().toLowerCase(ENGLISH).replace('_', ' ') + ")"));
    @VisibleForTesting
    static final String DECIDED_BENEFICIAL = "Dynamic filters decided (beneficial)";
    @VisibleForTesting
    static final String DECIDED_NOT_BENEFICIAL = "Dynamic filters decided (not beneficial)";

    private final List<LazyDynamicFilter> lazyDynamicFilters;
    private final long budgetMillis;
    private final long maxWaitMillis;
    private final long blockingMaxWaitMillis;
    private final Ticker ticker;
    private final long createdNanos;
    private final String sourceDescription;

    @GuardedBy("this")
    private boolean started;
    @GuardedBy("this")
    private long firstRequestNanos;
    @GuardedBy("this")
    private boolean proceeded;
    @GuardedBy("this")
    private boolean closed;
    @GuardedBy("this")
    private boolean waiting;
    @GuardedBy("this")
    private long waitStartNanos;
    @GuardedBy("this")
    private long waitNanos;
    @GuardedBy("this")
    @Nullable
    private CompletableFuture<Void> activeWait;
    @GuardedBy("this")
    private final Set<DynamicFilterId> waitedFilters = new HashSet<>();
    @GuardedBy("this")
    private final Set<DynamicFilterId> releasedFilters = new HashSet<>();
    @GuardedBy("this")
    private final Map<DynamicFilterWaitTier, Long> waitedByTier = new EnumMap<>(DynamicFilterWaitTier.class);
    @GuardedBy("this")
    private final Map<ReleaseReason, Long> releasedByReason = new EnumMap<>(ReleaseReason.class);
    @GuardedBy("this")
    private final Set<DynamicFilterId> decidedFilters = new HashSet<>();
    @GuardedBy("this")
    private long decidedBeneficial;
    @GuardedBy("this")
    private long decidedNotBeneficial;
    // the metrics once the scan proceeded or the split source closed, after which they no longer change
    @Nullable
    private volatile Metrics finalMetrics;

    AdaptiveDynamicFilterWait(AdaptiveDynamicFilter dynamicFilter, long budgetMillis, Ticker ticker, String sourceDescription)
    {
        requireNonNull(dynamicFilter, "dynamicFilter is null");
        this.lazyDynamicFilters = ImmutableList.copyOf(dynamicFilter.lazyDynamicFilters());
        this.budgetMillis = budgetMillis;
        this.maxWaitMillis = dynamicFilter.maxWait().toMillis();
        this.blockingMaxWaitMillis = dynamicFilter.blockingMaxWait().toMillis();
        this.ticker = requireNonNull(ticker, "ticker is null");
        this.createdNanos = ticker.read();
        this.sourceDescription = requireNonNull(sourceDescription, "sourceDescription is null");
    }

    /**
     * The future completes when a pending filter resolves, its tier is decided, or the nearest deadline or the
     * next check of a cut down build passes, and is canceled once the split source closes.
     */
    @Override
    public synchronized Optional<CompletableFuture<Void>> nextWait()
    {
        if (closed) {
            // the split source closed, so the scan must not request splits
            CompletableFuture<Void> canceled = new CompletableFuture<>();
            canceled.cancel(false);
            return Optional.of(canceled);
        }
        if (proceeded) {
            return Optional.empty();
        }
        // the split source requests one batch at a time, so a wait that is still pending would escape close()
        checkState(activeWait == null || activeWait.isDone(), "Table scan %s requested splits while it waits for dynamic filters", sourceDescription);
        long now = ticker.read();
        if (!started) {
            started = true;
            firstRequestNanos = now;
        }
        if (budgetMillis <= 0) {
            // the connector opted out of waiting for dynamic filters
            proceeded = true;
            return Optional.empty();
        }

        List<ListenableFuture<?>> pendingFutures = new ArrayList<>();
        long minRemainingMillis = Long.MAX_VALUE;
        for (LazyDynamicFilter filter : lazyDynamicFilters) {
            if (releasedFilters.contains(filter.id())) {
                continue;
            }
            // read the decision once, so that a decision made after this read still wakes the wait below
            Optional<DynamicFilterWaitTier> decidedTier = decidedTier(filter);
            DynamicFilterWaitTier effectiveTier = decidedTier.orElse(filter.tier());
            RemainingWait remaining = remainingWait(filter, effectiveTier, now);
            if (filter.resolved().isDone()) {
                release(filter, switch (getFutureValue(filter.resolved())) {
                    case COLLECTED -> ReleaseReason.COLLECTED;
                    case UNBLOCKED -> ReleaseReason.UNBLOCKED;
                    case ABANDONED -> ReleaseReason.ABANDONED;
                });
            }
            else if (remaining.millis() <= 0) {
                release(filter, deadlineReason(filter, effectiveTier, remaining));
            }
            else {
                if (waitedFilters.add(filter.id())) {
                    waitedByTier.merge(filter.tier(), 1L, Long::sum);
                }
                pendingFutures.add(filter.resolved());
                if (decidedTier.isEmpty()) {
                    // the decision can move the deadline before the filter resolves
                    pendingFutures.add(filter.decided());
                }
                minRemainingMillis = min(minRemainingMillis, remaining.millis());
            }
            recordDecision(filter, decidedTier);
        }

        if (pendingFutures.isEmpty()) {
            if (waiting) {
                waitNanos += now - waitStartNanos;
                waiting = false;
            }
            proceeded = true;
            activeWait = null;
            return Optional.empty();
        }
        if (!waiting) {
            waiting = true;
            waitStartNanos = now;
        }

        CompletableFuture<Void> wait = new CompletableFuture<>();
        // listen instead of combining the futures, so that canceling the wait cannot cancel a filter's resolution
        for (ListenableFuture<?> future : pendingFutures) {
            future.addListener(() -> wait.complete(null), directExecutor());
        }
        if (minRemainingMillis != Long.MAX_VALUE) {
            wait.completeOnTimeout(null, minRemainingMillis, MILLISECONDS);
        }
        activeWait = wait;
        return Optional.of(wait);
    }

    /**
     * Stops waiting once the split source closes, as when the query ends: the wait time stops growing and the
     * active wait is canceled, which also cancels its timeout. Canceling, unlike completing, cannot send the
     * scan on to request splits.
     */
    @Override
    public void close()
    {
        CompletableFuture<Void> wait;
        synchronized (this) {
            if (waiting) {
                waitNanos += ticker.read() - waitStartNanos;
                waiting = false;
            }
            closed = true;
            wait = activeWait;
            activeWait = null;
        }
        if (wait != null) {
            wait.cancel(false);
        }
    }

    @Override
    public Metrics getMetrics()
    {
        Metrics metrics = finalMetrics;
        if (metrics != null) {
            return metrics;
        }
        synchronized (this) {
            metrics = currentMetrics();
            if (proceeded || closed) {
                finalMetrics = metrics;
            }
            return metrics;
        }
    }

    @GuardedBy("this")
    private Metrics currentMetrics()
    {
        if (waitedFilters.isEmpty()) {
            return Metrics.EMPTY;
        }
        long totalWaitNanos = waitNanos;
        if (waiting) {
            totalWaitNanos += ticker.read() - waitStartNanos;
        }
        ImmutableMap.Builder<String, Metric<?>> metrics = ImmutableMap.builder();
        metrics.put(WAIT_TIME, new DurationTiming(new Duration(totalWaitNanos, NANOSECONDS)));
        waitedByTier.forEach((tier, count) -> metrics.put(waitedMetricName(tier), new LongCount(count)));
        releasedByReason.forEach((reason, count) -> metrics.put(releasedMetricName(reason), new LongCount(count)));
        if (decidedBeneficial > 0) {
            metrics.put(DECIDED_BENEFICIAL, new LongCount(decidedBeneficial));
        }
        if (decidedNotBeneficial > 0) {
            metrics.put(DECIDED_NOT_BENEFICIAL, new LongCount(decidedNotBeneficial));
        }
        return new Metrics(metrics.buildOrThrow());
    }

    @VisibleForTesting
    static String waitedMetricName(DynamicFilterWaitTier tier)
    {
        return WAITED_METRIC_NAMES.get(tier);
    }

    @VisibleForTesting
    static String releasedMetricName(ReleaseReason reason)
    {
        return RELEASED_METRIC_NAMES.get(reason);
    }

    /**
     * The tier the coordinator decided for the filter, or empty until it decides.
     */
    private static Optional<DynamicFilterWaitTier> decidedTier(LazyDynamicFilter filter)
    {
        return filter.decided().isDone() ? Optional.of(getFutureValue(filter.decided())) : Optional.empty();
    }

    @GuardedBy("this")
    private RemainingWait remainingWait(LazyDynamicFilter filter, DynamicFilterWaitTier tier, long now)
    {
        if (budgetMillis == Long.MAX_VALUE) {
            return new RemainingWait(Long.MAX_VALUE, false);
        }
        // the budget and the maximum waits are non-negative and the elapsed times are non-negative, so nothing overflows
        long sinceCreationMillis = NANOSECONDS.toMillis(now - createdNanos);
        long budgetRemainingMillis = budgetMillis - sinceCreationMillis;
        return switch (tier) {
            case STREAMING -> {
                long maxWaitRemainingMillis = maxWaitMillis - NANOSECONDS.toMillis(now - firstRequestNanos);
                // the maximum wait, not the connector budget, limits a streaming filter when it ends later
                yield new RemainingWait(max(budgetRemainingMillis, maxWaitRemainingMillis), maxWaitRemainingMillis > budgetRemainingMillis);
            }
            // a conditional filter waits in this tier only until the coordinator decides its tier
            case GATING, CONDITIONAL -> new RemainingWait(max(budgetMillis, blockingMaxWaitMillis) - sinceCreationMillis, false);
            case BENEFICIAL -> beneficialRemainingWait(filter, sinceCreationMillis);
            case CONNECTOR_BUDGET -> new RemainingWait(budgetRemainingMillis, false);
        };
    }

    private RemainingWait beneficialRemainingWait(LazyDynamicFilter filter, long sinceCreationMillis)
    {
        long blockingWaitMillis = max(budgetMillis, blockingMaxWaitMillis);
        RemainingWait remaining = new RemainingWait(blockingWaitMillis - sinceCreationMillis, false);
        if (remaining.millis() > 0 || blockingMaxWaitMillis == 0 || maxWaitMillis <= blockingWaitMillis) {
            return remaining;
        }
        long maxWaitRemainingMillis = maxWaitMillis - sinceCreationMillis;
        if (maxWaitRemainingMillis <= 0) {
            return new RemainingWait(maxWaitRemainingMillis, true);
        }
        if (!filter.buildCutDown().getAsBoolean()) {
            return remaining;
        }
        return new RemainingWait(min(maxWaitRemainingMillis, BUILD_CHECK_MILLIS), true);
    }

    private static ReleaseReason deadlineReason(LazyDynamicFilter filter, DynamicFilterWaitTier effectiveTier, RemainingWait remaining)
    {
        if (remaining.limitedByMaxWait()) {
            return ReleaseReason.MAX_WAIT;
        }
        if (filter.tier() == DynamicFilterWaitTier.CONDITIONAL && effectiveTier == DynamicFilterWaitTier.CONNECTOR_BUDGET) {
            return ReleaseReason.DEMOTED;
        }
        return ReleaseReason.DEADLINE;
    }

    /**
     * Counts the decision of a conditional filter the scan waited for, once the scan sees it. The coordinator decides
     * a conditional filter {@link DynamicFilterWaitTier#BENEFICIAL} or {@link DynamicFilterWaitTier#CONNECTOR_BUDGET}.
     */
    @GuardedBy("this")
    private void recordDecision(LazyDynamicFilter filter, Optional<DynamicFilterWaitTier> decidedTier)
    {
        if (filter.tier() != DynamicFilterWaitTier.CONDITIONAL || decidedTier.isEmpty() || !waitedFilters.contains(filter.id()) || !decidedFilters.add(filter.id())) {
            return;
        }
        switch (decidedTier.orElseThrow()) {
            case BENEFICIAL -> decidedBeneficial++;
            case CONNECTOR_BUDGET -> decidedNotBeneficial++;
            case STREAMING, GATING, CONDITIONAL -> throw new IllegalStateException("Dynamic filter %s of table scan %s was decided %s".formatted(filter.id(), sourceDescription, decidedTier.orElseThrow()));
        }
    }

    @GuardedBy("this")
    private void release(LazyDynamicFilter filter, ReleaseReason reason)
    {
        releasedFilters.add(filter.id());
        if (!waitedFilters.contains(filter.id())) {
            // only filters the scan waited for count
            return;
        }
        releasedByReason.merge(reason, 1L, Long::sum);
        if (reason == ReleaseReason.MAX_WAIT) {
            log.debug("Table scan %s stopped waiting for dynamic filter %s after the maximum wait of %s ms", sourceDescription, filter.id(), maxWaitMillis);
        }
    }

    @VisibleForTesting
    enum ReleaseReason
    {
        COLLECTED,
        UNBLOCKED,
        ABANDONED,
        DEADLINE,
        MAX_WAIT,
        /**
         * The connector budget of a conditional filter passed, and the coordinator decided that the filter is not beneficial.
         */
        DEMOTED,
    }

    /**
     * The time a filter has left to wait, or the time until the next check that its build is still cut down, and whether the
     * maximum wait, not the connector budget, limits the wait.
     */
    private record RemainingWait(long millis, boolean limitedByMaxWait) {}
}
