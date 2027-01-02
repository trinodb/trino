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
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.units.Duration;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.planner.plan.DynamicFilterId;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.BooleanSupplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static java.util.Objects.requireNonNull;

/**
 * The coordinator dynamic filter of a table scan under the adaptive wait policy.
 * Beyond the SPI view it exposes, for each lazy dynamic filter of the scan, the wait tier and a future
 * that completes once the filter resolves, so the split source can decide how long to wait.
 */
public final class AdaptiveDynamicFilter
        implements DynamicFilter
{
    private final DynamicFilter delegate;
    private final List<LazyDynamicFilter> lazyDynamicFilters;
    private final Duration maxWait;
    private final Duration blockingMaxWait;

    public AdaptiveDynamicFilter(DynamicFilter delegate, List<LazyDynamicFilter> lazyDynamicFilters, Duration maxWait, Duration blockingMaxWait)
    {
        this.delegate = requireNonNull(delegate, "delegate is null");
        this.lazyDynamicFilters = ImmutableList.copyOf(requireNonNull(lazyDynamicFilters, "lazyDynamicFilters is null"));
        checkArgument(
                this.lazyDynamicFilters.stream().map(LazyDynamicFilter::id).distinct().count() == this.lazyDynamicFilters.size(),
                "lazyDynamicFilters has duplicate dynamic filters: %s",
                this.lazyDynamicFilters);
        this.maxWait = requireNonNull(maxWait, "maxWait is null");
        this.blockingMaxWait = requireNonNull(blockingMaxWait, "blockingMaxWait is null");
    }

    public List<LazyDynamicFilter> lazyDynamicFilters()
    {
        return lazyDynamicFilters;
    }

    /**
     * Maximum wait for a {@link DynamicFilterWaitTier#STREAMING} filter, measured from the first split request, and for a
     * {@link DynamicFilterWaitTier#BENEFICIAL} filter whose build is {@linkplain LazyDynamicFilter#buildCutDown() cut down},
     * measured from split source creation.
     */
    public Duration maxWait()
    {
        return maxWait;
    }

    /**
     * Maximum wait for a {@link DynamicFilterWaitTier#BENEFICIAL} or {@link DynamicFilterWaitTier#GATING} filter, and for
     * a {@link DynamicFilterWaitTier#CONDITIONAL} filter until its tier is decided, measured from split source creation.
     * The scan waits for a beneficial filter whose build is {@linkplain LazyDynamicFilter#buildCutDown() cut down} up to
     * {@link #maxWait()} instead, unless this is zero.
     */
    public Duration blockingMaxWait()
    {
        return blockingMaxWait;
    }

    @Override
    public Set<ColumnHandle> getColumnsCovered()
    {
        return delegate.getColumnsCovered();
    }

    @Override
    public CompletableFuture<?> isBlocked()
    {
        return delegate.isBlocked();
    }

    @Override
    public boolean isComplete()
    {
        return delegate.isComplete();
    }

    @Override
    public boolean isAwaitable()
    {
        return delegate.isAwaitable();
    }

    @Override
    public TupleDomain<ColumnHandle> getCurrentPredicate()
    {
        return delegate.getCurrentPredicate();
    }

    /**
     * How a lazy dynamic filter stopped being pending.
     */
    public enum Resolution
    {
        /**
         * The coordinator collected the filter, including a filter that became all or none.
         */
        COLLECTED,
        /**
         * The scheduler unblocked the filter so that the stage producing it can make progress.
         */
        UNBLOCKED,
        /**
         * The stage producing the filter finished without tasks, so the filter resolved as all.
         */
        ABANDONED,
    }

    /**
     * A lazy dynamic filter of the scan. The {@code resolved} future completes once the filter is collected,
     * unblocked or abandoned, and only after the collected domain has reached every consumer. The {@code decided}
     * future completes with the tier the scan waits in once the coordinator decides it at runtime; until then the
     * scan waits in {@code tier}. It is pending only for a {@link DynamicFilterWaitTier#CONDITIONAL} filter.
     *
     * @param buildCutDown whether other dynamic filters currently cut down the build that collects the filter, so that it
     *         takes long only because its scans waited for them, and is worth waiting for longer
     */
    public record LazyDynamicFilter(
            DynamicFilterId id,
            DynamicFilterWaitTier tier,
            ListenableFuture<Resolution> resolved,
            ListenableFuture<DynamicFilterWaitTier> decided,
            BooleanSupplier buildCutDown)
    {
        public LazyDynamicFilter
        {
            requireNonNull(id, "id is null");
            requireNonNull(tier, "tier is null");
            requireNonNull(resolved, "resolved is null");
            requireNonNull(decided, "decided is null");
            requireNonNull(buildCutDown, "buildCutDown is null");
            checkArgument(tier == DynamicFilterWaitTier.CONDITIONAL || decided.isDone(), "the tier of dynamic filter %s is decided by the plan, but its decision is pending", id);
        }

        /**
         * A lazy dynamic filter whose tier the plan decides.
         */
        public LazyDynamicFilter(DynamicFilterId id, DynamicFilterWaitTier tier, ListenableFuture<Resolution> resolved, BooleanSupplier buildCutDown)
        {
            this(id, tier, resolved, immediateFuture(requireNonNull(tier, "tier is null")), buildCutDown);
            checkArgument(tier != DynamicFilterWaitTier.CONDITIONAL, "the tier of conditional dynamic filter %s is decided at runtime", id);
        }
    }
}
