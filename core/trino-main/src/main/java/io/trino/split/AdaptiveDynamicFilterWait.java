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
import io.trino.server.AdaptiveDynamicFilter;
import io.trino.server.AdaptiveDynamicFilter.LazyDynamicFilter;
import io.trino.server.DynamicFilterWaitTier;
import io.trino.spi.metrics.Metric;
import io.trino.spi.metrics.Metrics;
import io.trino.sql.planner.plan.DynamicFilterId;
import jakarta.annotation.Nullable;

import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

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
 * wait from the first split request, whichever ends later. Reaching the maximum wait is a cap hit.</li>
 * <li>{@link DynamicFilterWaitTier#BENEFICIAL_BREAKER} and {@link DynamicFilterWaitTier#GATING_BREAKER}: the connector
 * budget or the breaker maximum wait, whichever is longer, from split source creation.</li>
 * <li>{@link DynamicFilterWaitTier#BREAKER}: the connector budget from split source creation, as under the fixed policy.</li>
 * <li>{@link DynamicFilterWaitTier#CONDITIONAL_BREAKER}: like a beneficial breaker filter until the coordinator decides
 * the tier, and in the decided tier from then on. A filter decided not beneficial is released as
 * {@linkplain ReleaseReason#DEMOTED demoted} once the connector budget has passed, at once if it already has.</li>
 * </ul>
 * A connector budget of zero opts out of waiting, and a budget of {@link Long#MAX_VALUE} waits until every filter resolves.
 * Under these rules the scan never waits less than under the fixed policy.
 */
@ThreadSafe
final class AdaptiveDynamicFilterWait
{
    private static final Logger log = Logger.get(AdaptiveDynamicFilterWait.class);

    static final String WAIT_TIME = "Dynamic filter wait time";
    private static final String WAITED_PREFIX = "Dynamic filters waited ";
    private static final String RELEASED_PREFIX = "Dynamic filters released ";
    static final String DECIDED_BENEFICIAL = "Dynamic filters decided (beneficial)";
    static final String DECIDED_NOT_BENEFICIAL = "Dynamic filters decided (not beneficial)";

    private final List<LazyDynamicFilter> lazyDynamicFilters;
    private final long budgetMillis;
    private final long maxWaitMillis;
    private final long breakerMaxWaitMillis;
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

    AdaptiveDynamicFilterWait(AdaptiveDynamicFilter dynamicFilter, long budgetMillis, Ticker ticker, String sourceDescription)
    {
        requireNonNull(dynamicFilter, "dynamicFilter is null");
        this.lazyDynamicFilters = ImmutableList.copyOf(dynamicFilter.lazyDynamicFilters());
        this.budgetMillis = budgetMillis;
        this.maxWaitMillis = dynamicFilter.maxWait().toMillis();
        this.breakerMaxWaitMillis = dynamicFilter.breakerMaxWait().toMillis();
        this.ticker = requireNonNull(ticker, "ticker is null");
        this.createdNanos = ticker.read();
        this.sourceDescription = requireNonNull(sourceDescription, "sourceDescription is null");
    }

    /**
     * Returns the future to wait for before the next split request, or empty once the scan should request splits.
     * The future completes when a pending filter resolves, its tier is decided, or the nearest deadline passes, and is
     * canceled once the split source closes.
     */
    synchronized Optional<CompletableFuture<Void>> nextWait()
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

        ImmutableList.Builder<ListenableFuture<?>> pendingFutures = ImmutableList.builder();
        long nearestDeadlineMillis = Long.MAX_VALUE;
        boolean pending = false;
        for (LazyDynamicFilter filter : lazyDynamicFilters) {
            if (releasedFilters.contains(filter.id())) {
                continue;
            }
            // read the decision once, so that a decision made after this read still wakes the wait below
            Optional<DynamicFilterWaitTier> decidedTier = decidedTier(filter);
            recordDecision(filter, decidedTier);
            if (filter.resolved().isDone()) {
                release(filter, switch (getFutureValue(filter.resolved())) {
                    case COLLECTED -> ReleaseReason.COLLECTED;
                    case UNBLOCKED -> ReleaseReason.UNBLOCKED;
                    case ABANDONED -> ReleaseReason.ABANDONED;
                });
                continue;
            }
            DynamicFilterWaitTier tier = decidedTier.orElse(filter.tier());
            long remainingMillis = remainingMillis(tier, now);
            if (remainingMillis <= 0) {
                release(filter, deadlineReason(filter, tier, now));
                continue;
            }
            if (waitedFilters.add(filter.id())) {
                waitedByTier.merge(filter.tier(), 1L, Long::sum);
                recordDecision(filter, decidedTier);
            }
            pending = true;
            pendingFutures.add(filter.resolved());
            if (decidedTier.isEmpty()) {
                // the decision can move the deadline before the filter resolves
                pendingFutures.add(filter.decided());
            }
            nearestDeadlineMillis = min(nearestDeadlineMillis, remainingMillis);
        }

        if (!pending) {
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
        for (ListenableFuture<?> future : pendingFutures.build()) {
            future.addListener(() -> wait.complete(null), directExecutor());
        }
        if (nearestDeadlineMillis != Long.MAX_VALUE) {
            wait.completeOnTimeout(null, nearestDeadlineMillis, MILLISECONDS);
        }
        activeWait = wait;
        return Optional.of(wait);
    }

    /**
     * Stops waiting once the split source closes, as when the query ends: the wait time stops growing and the
     * active wait is canceled, which also cancels its timeout. Canceling, unlike completing, cannot send the
     * scan on to request splits.
     */
    void close()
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

    synchronized Metrics getMetrics()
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

    static String waitedMetricName(DynamicFilterWaitTier tier)
    {
        return WAITED_PREFIX + "(" + tier.name().toLowerCase(ENGLISH).replace('_', ' ') + ")";
    }

    static String releasedMetricName(ReleaseReason reason)
    {
        return RELEASED_PREFIX + "(" + reason.name().toLowerCase(ENGLISH) + ")";
    }

    /**
     * The tier the coordinator decided for the filter, or empty until it decides.
     */
    private static Optional<DynamicFilterWaitTier> decidedTier(LazyDynamicFilter filter)
    {
        return filter.decided().isDone() ? Optional.of(getFutureValue(filter.decided())) : Optional.empty();
    }

    @GuardedBy("this")
    private long remainingMillis(DynamicFilterWaitTier tier, long now)
    {
        if (budgetMillis == Long.MAX_VALUE) {
            return Long.MAX_VALUE;
        }
        // the budget and the maximum waits are non-negative and the elapsed times are non-negative, so nothing overflows
        long sinceCreationMillis = NANOSECONDS.toMillis(now - createdNanos);
        return switch (tier) {
            case STREAMING -> max(budgetMillis - sinceCreationMillis, maxWaitMillis - NANOSECONDS.toMillis(now - firstRequestNanos));
            // a conditional filter waits in this tier only until the coordinator decides its tier
            case BENEFICIAL_BREAKER, GATING_BREAKER, CONDITIONAL_BREAKER -> max(budgetMillis, breakerMaxWaitMillis) - sinceCreationMillis;
            case BREAKER -> budgetMillis - sinceCreationMillis;
        };
    }

    @GuardedBy("this")
    private ReleaseReason deadlineReason(LazyDynamicFilter filter, DynamicFilterWaitTier tier, long now)
    {
        if (isCapReached(tier, now)) {
            return ReleaseReason.CAP;
        }
        if (filter.tier() == DynamicFilterWaitTier.CONDITIONAL_BREAKER && tier == DynamicFilterWaitTier.BREAKER) {
            return ReleaseReason.DEMOTED;
        }
        return ReleaseReason.DEADLINE;
    }

    /**
     * Counts the decision of a conditional filter the scan waited for, once the scan sees it.
     */
    @GuardedBy("this")
    private void recordDecision(LazyDynamicFilter filter, Optional<DynamicFilterWaitTier> decidedTier)
    {
        if (filter.tier() != DynamicFilterWaitTier.CONDITIONAL_BREAKER || decidedTier.isEmpty() || !waitedFilters.contains(filter.id()) || !decidedFilters.add(filter.id())) {
            return;
        }
        if (decidedTier.get() == DynamicFilterWaitTier.BENEFICIAL_BREAKER) {
            decidedBeneficial++;
        }
        else {
            decidedNotBeneficial++;
        }
    }

    @GuardedBy("this")
    private boolean isCapReached(DynamicFilterWaitTier tier, long now)
    {
        // a streaming filter hits the cap when the maximum wait, not the connector budget, set its deadline
        return tier == DynamicFilterWaitTier.STREAMING &&
                maxWaitMillis - NANOSECONDS.toMillis(now - firstRequestNanos) > budgetMillis - NANOSECONDS.toMillis(now - createdNanos);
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
        if (reason == ReleaseReason.CAP) {
            log.debug("Table scan %s stopped waiting for dynamic filter %s after the maximum wait of %s ms", sourceDescription, filter.id(), maxWaitMillis);
        }
    }

    enum ReleaseReason
    {
        COLLECTED,
        UNBLOCKED,
        ABANDONED,
        DEADLINE,
        CAP,
        /**
         * The connector budget of a conditional filter passed, and the coordinator decided that the filter is not beneficial.
         */
        DEMOTED,
    }
}
