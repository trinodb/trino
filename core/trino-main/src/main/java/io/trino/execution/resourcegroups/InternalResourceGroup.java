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
package io.trino.execution.resourcegroups;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.stats.CounterStat;
import io.trino.execution.ManagedQueryExecution;
import io.trino.execution.resourcegroups.WeightedFairQueue.Usage;
import io.trino.server.QueryStateInfo;
import io.trino.server.ResourceGroupInfo;
import io.trino.spi.QueryId;
import io.trino.spi.TrinoException;
import io.trino.spi.resourcegroups.ResourceGroup;
import io.trino.spi.resourcegroups.ResourceGroupId;
import io.trino.spi.resourcegroups.ResourceGroupState;
import io.trino.spi.resourcegroups.SchedulingPolicy;
import it.unimi.dsi.fastutil.objects.Object2IntMap;
import it.unimi.dsi.fastutil.objects.Object2IntOpenHashMap;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.math.LongMath.saturatedMultiply;
import static com.google.common.math.LongMath.saturatedSubtract;
import static io.airlift.units.DataSize.succinctBytes;
import static io.airlift.units.Duration.succinctDuration;
import static io.trino.SystemSessionProperties.getQueryPriority;
import static io.trino.execution.resourcegroups.ResourceUsage.ZERO;
import static io.trino.server.QueryStateInfo.createQueryStateInfo;
import static io.trino.spi.StandardErrorCode.INVALID_RESOURCE_GROUP;
import static io.trino.spi.resourcegroups.ResourceGroupState.CAN_QUEUE;
import static io.trino.spi.resourcegroups.ResourceGroupState.CAN_RUN;
import static io.trino.spi.resourcegroups.ResourceGroupState.FULL;
import static io.trino.spi.resourcegroups.SchedulingPolicy.FAIR;
import static io.trino.spi.resourcegroups.SchedulingPolicy.QUERY_PRIORITY;
import static io.trino.spi.resourcegroups.SchedulingPolicy.WEIGHTED;
import static io.trino.spi.resourcegroups.SchedulingPolicy.WEIGHTED_FAIR;
import static java.lang.Math.min;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

/**
 * Resource groups form a tree, and all access to a group is guarded by the root of the tree.
 * A group is considered a leaf if it has no subgroups, or all of its subgroups are disabled
 * and have no queued queries. Queries are submitted to leaf groups. Never to intermediate
 * groups. Intermediate groups aggregate resource consumption from their children, and may have
 * their own limitations that are enforced.
 */
@ThreadSafe
public class InternalResourceGroup
        implements ResourceGroup
{
    public static final int DEFAULT_WEIGHT = 1;
    private static final long QUEUE_POSITION_REFRESH_INTERVAL_NANOS = Duration.ofSeconds(1).toNanos();

    private final InternalResourceGroup root;
    private final Optional<InternalResourceGroup> parent;
    private final ResourceGroupId id;
    private final BiConsumer<InternalResourceGroup, Boolean> jmxExportListener;
    private final Executor executor;
    private final Ticker ticker;
    private final AtomicBoolean resourceUsageStagingInProgress;

    // Configuration
    // =============
    @GuardedBy("root")
    private long softMemoryLimitBytes = Long.MAX_VALUE;
    @GuardedBy("root")
    private int softConcurrencyLimit;
    @GuardedBy("root")
    private int hardConcurrencyLimit;
    @GuardedBy("root")
    private int maxQueuedQueries;
    @GuardedBy("root")
    private long softCpuLimitMillis = Long.MAX_VALUE;
    @GuardedBy("root")
    private long hardCpuLimitMillis = Long.MAX_VALUE;
    @GuardedBy("root")
    private long cpuQuotaGenerationMillisPerSecond = Long.MAX_VALUE;
    @GuardedBy("root")
    private long hardPhysicalDataScanLimitBytes = Long.MAX_VALUE;
    @GuardedBy("root")
    private long physicalDataScanQuotaGenerationBytesPerSecond = Long.MAX_VALUE;
    @GuardedBy("root")
    private int schedulingWeight = DEFAULT_WEIGHT;
    @GuardedBy("root")
    private SchedulingPolicy schedulingPolicy = FAIR;
    @GuardedBy("root")
    private boolean jmxExport;
    private volatile boolean disabled;

    // Live data structures
    // ====================
    @GuardedBy("root")
    private final Map<String, InternalResourceGroup> subGroups = new HashMap<>();
    // Sub groups with queued queries, that have capacity to run them
    // That is, they must return true when internalStartNext() is called on them
    @GuardedBy("root")
    private Queue<InternalResourceGroup> eligibleSubGroups = new FifoQueue<>();
    // Sub groups with running queries, directly or in descendants
    private final Set<InternalResourceGroup> dirtySubGroups = ConcurrentHashMap.newKeySet();
    // Sub groups with non-zero CPU or physical input data usage (directly or in descendants)
    // that require periodic quota regeneration.
    @GuardedBy("root")
    private final Set<InternalResourceGroup> subGroupsWithQuotaUsage = new HashSet<>();
    @GuardedBy("root")
    private UpdateablePriorityQueue<ManagedQueryExecution> queuedQueries = new FifoQueue<>();
    @GuardedBy("root")
    private final Object2IntMap<QueryId> queuePositions = new Object2IntOpenHashMap<>();
    @GuardedBy("root")
    private boolean queuePositionsStale = true;
    @GuardedBy("root")
    private long lastQueuePositionsRebuildNanos;
    private final Map<ManagedQueryExecution, StagedResourceUsage> runningQueries = new ConcurrentHashMap<>();
    @GuardedBy("root")
    private int descendantRunningQueries;
    @GuardedBy("root")
    private int descendantQueuedQueries;
    // CPU, memory and physical data input usage is cached because it changes very rapidly while queries are running, and would be expensive to track continuously
    @GuardedBy("root")
    private ResourceUsage cachedResourceUsage = ZERO;
    @GuardedBy("root")
    private long lastStartNanos;
    private final CounterStat timeBetweenStartsSec = new CounterStat();
    private final CounterStat startedQueries = new CounterStat();

    public InternalResourceGroup(String name, BiConsumer<InternalResourceGroup, Boolean> jmxExportListener, Executor executor)
    {
        this(Optional.empty(), name, jmxExportListener, executor, Ticker.systemTicker());
    }

    @VisibleForTesting
    InternalResourceGroup(String name, BiConsumer<InternalResourceGroup, Boolean> jmxExportListener, Executor executor, Ticker ticker)
    {
        this(Optional.empty(), name, jmxExportListener, executor, ticker);
    }

    private InternalResourceGroup(Optional<InternalResourceGroup> parent, String name, BiConsumer<InternalResourceGroup, Boolean> jmxExportListener, Executor executor, Ticker ticker)
    {
        this.parent = requireNonNull(parent, "parent is null");
        this.jmxExportListener = requireNonNull(jmxExportListener, "jmxExportListener is null");
        this.executor = requireNonNull(executor, "executor is null");
        this.ticker = requireNonNull(ticker, "ticker is null");
        this.lastQueuePositionsRebuildNanos = ticker.read() - QUEUE_POSITION_REFRESH_INTERVAL_NANOS;
        requireNonNull(name, "name is null");
        if (parent.isPresent()) {
            id = new ResourceGroupId(parent.get().id, name);
            root = parent.get().root;
            resourceUsageStagingInProgress = root.resourceUsageStagingInProgress;
        }
        else {
            id = new ResourceGroupId(name);
            root = this;
            resourceUsageStagingInProgress = new AtomicBoolean();
        }
    }

    public ResourceGroupInfo getFullInfo()
    {
        synchronized (root) {
            return new ResourceGroupInfo(
                    id,
                    getState(),
                    schedulingPolicy,
                    schedulingWeight,
                    succinctBytes(softMemoryLimitBytes),
                    softConcurrencyLimit,
                    hardConcurrencyLimit,
                    succinctBytes(hardPhysicalDataScanLimitBytes),
                    maxQueuedQueries,
                    succinctBytes(cachedResourceUsage.memoryUsageBytes()),
                    succinctDuration(cachedResourceUsage.cpuUsageMillis(), MILLISECONDS),
                    succinctBytes(cachedResourceUsage.physicalInputDataUsageBytes()),
                    getQueuedQueries(),
                    getRunningQueries(),
                    eligibleSubGroups.size(),
                    Optional.of(subGroups.values().stream()
                            .filter(group -> group.getRunningQueries() + group.getQueuedQueries() > 0)
                            .map(InternalResourceGroup::getSummaryInfo)
                            .collect(toImmutableList())),
                    Optional.of(getAggregatedRunningQueriesInfo()));
        }
    }

    private ResourceGroupInfo getSummaryInfo()
    {
        synchronized (root) {
            return new ResourceGroupInfo(
                    id,
                    getState(),
                    schedulingPolicy,
                    schedulingWeight,
                    succinctBytes(softMemoryLimitBytes),
                    softConcurrencyLimit,
                    hardConcurrencyLimit,
                    succinctBytes(hardPhysicalDataScanLimitBytes),
                    maxQueuedQueries,
                    succinctBytes(cachedResourceUsage.memoryUsageBytes()),
                    succinctDuration(cachedResourceUsage.cpuUsageMillis(), MILLISECONDS),
                    succinctBytes(cachedResourceUsage.physicalInputDataUsageBytes()),
                    getQueuedQueries(),
                    getRunningQueries(),
                    eligibleSubGroups.size(),
                    Optional.empty(),
                    Optional.empty());
        }
    }

    private ResourceGroupState getState()
    {
        synchronized (root) {
            if (canRunMore()) {
                return CAN_RUN;
            }
            if (canQueueMore()) {
                return CAN_QUEUE;
            }
            return FULL;
        }
    }

    private List<QueryStateInfo> getAggregatedRunningQueriesInfo()
    {
        synchronized (root) {
            List<QueryStateInfo> thisGroupRunningQueries = runningQueries.keySet().stream()
                    .map(ManagedQueryExecution::getBasicQueryInfo)
                    .map(queryInfo -> createQueryStateInfo(queryInfo, Optional.of(id)))
                    .collect(toImmutableList());
            List<QueryStateInfo> subGroupsRunningQueries = subGroups.values().stream()
                    .map(InternalResourceGroup::getAggregatedRunningQueriesInfo)
                    .flatMap(List::stream)
                    .collect(toImmutableList());
            return ImmutableList.copyOf(Iterables.concat(thisGroupRunningQueries, subGroupsRunningQueries));
        }
    }

    @Override
    public ResourceGroupId getId()
    {
        return id;
    }

    @Managed
    public int getRunningQueries()
    {
        synchronized (root) {
            return runningQueries.size() + descendantRunningQueries;
        }
    }

    @Managed
    public int getQueuedQueries()
    {
        synchronized (root) {
            return queuedQueries.size() + descendantQueuedQueries;
        }
    }

    public OptionalInt getQueryPosition(QueryId queryId)
    {
        requireNonNull(queryId, "queryId is null");
        synchronized (root) {
            if (isQueryPositionSupported(schedulingPolicy)) {
                if (queuePositionsStale && shouldRebuildQueuePositions()) {
                    rebuildQueuePositions();
                }
                // Positions are 1-based, so 0 means the query is not queued
                int position = queuePositions.getInt(queryId);
                if (position != 0) {
                    return OptionalInt.of(position);
                }
            }
            return OptionalInt.empty();
        }
    }

    private static boolean isQueryPositionSupported(SchedulingPolicy schedulingPolicy)
    {
        // Under WEIGHTED scheduling, queued queries are dequeued randomly, so their queue position is not deterministic
        return schedulingPolicy != WEIGHTED;
    }

    private boolean shouldRebuildQueuePositions()
    {
        checkState(Thread.holdsLock(root), "Must hold lock to check queue positions");
        return ticker.read() - lastQueuePositionsRebuildNanos >= QUEUE_POSITION_REFRESH_INTERVAL_NANOS;
    }

    private void rebuildQueuePositions()
    {
        checkState(Thread.holdsLock(root), "Must hold lock to rebuild queue positions");
        queuePositions.clear();
        int position = 1;
        for (ManagedQueryExecution query : queuedQueries) {
            queuePositions.put(query.getSession().getQueryId(), position);
            position++;
        }
        queuePositionsStale = false;
        lastQueuePositionsRebuildNanos = ticker.read();
    }

    private void invalidateQueuePositions()
    {
        checkState(Thread.holdsLock(root), "Must hold lock to invalidate queue positions");
        queuePositionsStale = true;
    }

    @Managed
    public int getWaitingQueuedQueries()
    {
        synchronized (root) {
            // For leaf group, when no queries can run, all queued queries are waiting for resources on this resource group.
            if (isLeafGroup()) {
                return queuedQueries.size();
            }

            // For internal groups, when no queries can run, only queries that could run on its subgroups are waiting for resources on this group.
            int waitingQueuedQueries = 0;
            for (InternalResourceGroup subGroup : subGroups.values()) {
                if (subGroup.canRunMore()) {
                    waitingQueuedQueries += min(subGroup.getQueuedQueries(), subGroup.getHardConcurrencyLimit() - subGroup.getRunningQueries());
                }
            }

            return waitingQueuedQueries;
        }
    }

    public int getQueriesQueuedOnInternal()
    {
        synchronized (root) {
            if (isLeafGroup()) {
                return min(getQueuedQueries(), softConcurrencyLimit - getRunningQueries());
            }

            int queriesQueuedInternal = 0;
            for (InternalResourceGroup subGroup : subGroups.values()) {
                queriesQueuedInternal += subGroup.getQueriesQueuedOnInternal();
            }

            return queriesQueuedInternal;
        }
    }

    @Managed
    public long getCpuUsageMillis()
    {
        return getResourceUsageSnapshot().cpuUsageMillis();
    }

    @Managed
    public long getMemoryUsageBytes()
    {
        return getResourceUsageSnapshot().memoryUsageBytes();
    }

    @Managed
    public long getPhysicalInputDataUsageBytes()
    {
        return getResourceUsageSnapshot().physicalInputDataUsageBytes();
    }

    @Managed
    @Override
    public long getSoftMemoryLimitBytes()
    {
        synchronized (root) {
            return softMemoryLimitBytes;
        }
    }

    @Override
    public void setSoftMemoryLimitBytes(long limit)
    {
        synchronized (root) {
            boolean oldCanRun = canRunMore();
            this.softMemoryLimitBytes = limit;
            if (canRunMore() != oldCanRun) {
                updateEligibility();
            }
        }
    }

    @Managed
    public long getSoftCpuLimitMillis()
    {
        synchronized (root) {
            return softCpuLimitMillis;
        }
    }

    @Override
    public Duration getSoftCpuLimit()
    {
        synchronized (root) {
            return Duration.ofMillis(softCpuLimitMillis);
        }
    }

    @Override
    public void setSoftCpuLimit(Duration limit)
    {
        synchronized (root) {
            if (limit.toMillis() > hardCpuLimitMillis) {
                setHardCpuLimit(limit);
            }
            boolean oldCanRun = canRunMore();
            this.softCpuLimitMillis = limit.toMillis();
            if (canRunMore() != oldCanRun) {
                updateEligibility();
            }
        }
    }

    @Managed
    public long getHardCpuLimitMillis()
    {
        synchronized (root) {
            return hardCpuLimitMillis;
        }
    }

    @Override
    public Duration getHardCpuLimit()
    {
        synchronized (root) {
            return Duration.ofMillis(hardCpuLimitMillis);
        }
    }

    @Override
    public void setHardCpuLimit(Duration limit)
    {
        synchronized (root) {
            if (limit.toMillis() < softCpuLimitMillis) {
                setSoftCpuLimit(limit);
            }
            boolean oldCanRun = canRunMore();
            this.hardCpuLimitMillis = limit.toMillis();
            if (canRunMore() != oldCanRun) {
                updateEligibility();
            }
        }
    }

    @Managed
    @Override
    public long getCpuQuotaGenerationMillisPerSecond()
    {
        synchronized (root) {
            return cpuQuotaGenerationMillisPerSecond;
        }
    }

    @Override
    public void setCpuQuotaGenerationMillisPerSecond(long rate)
    {
        checkArgument(rate > 0, "Cpu quota generation must be positive");
        synchronized (root) {
            cpuQuotaGenerationMillisPerSecond = rate;
        }
    }

    @Managed
    @Override
    public long getHardPhysicalDataScanLimitBytes()
    {
        synchronized (root) {
            return hardPhysicalDataScanLimitBytes;
        }
    }

    @Override
    public void setHardPhysicalDataScanLimitBytes(long limit)
    {
        synchronized (root) {
            boolean oldCanRun = canRunMore();
            this.hardPhysicalDataScanLimitBytes = limit;
            if (canRunMore() != oldCanRun) {
                updateEligibility();
            }
        }
    }

    @Managed
    @Override
    public long getPhysicalDataScanQuotaGenerationBytesPerSecond()
    {
        synchronized (root) {
            return physicalDataScanQuotaGenerationBytesPerSecond;
        }
    }

    @Override
    public void setPhysicalDataScanQuotaGenerationBytesPerSecond(long rate)
    {
        checkArgument(rate > 0, "Physical data scan quota generation must be positive");
        synchronized (root) {
            physicalDataScanQuotaGenerationBytesPerSecond = rate;
        }
    }

    @Managed
    @Override
    public int getSoftConcurrencyLimit()
    {
        synchronized (root) {
            return softConcurrencyLimit;
        }
    }

    @Override
    public void setSoftConcurrencyLimit(int softConcurrencyLimit)
    {
        checkArgument(softConcurrencyLimit >= 0, "softConcurrencyLimit is negative");
        synchronized (root) {
            boolean oldCanRun = canRunMore();
            this.softConcurrencyLimit = softConcurrencyLimit;
            if (canRunMore() != oldCanRun) {
                updateEligibility();
            }
        }
    }

    @Managed
    @Override
    public int getHardConcurrencyLimit()
    {
        synchronized (root) {
            return hardConcurrencyLimit;
        }
    }

    @Managed
    @Override
    public void setHardConcurrencyLimit(int hardConcurrencyLimit)
    {
        checkArgument(hardConcurrencyLimit >= 0, "hardConcurrencyLimit is negative");
        synchronized (root) {
            boolean oldCanRun = canRunMore();
            this.hardConcurrencyLimit = hardConcurrencyLimit;
            if (canRunMore() != oldCanRun) {
                updateEligibility();
            }
        }
    }

    @Managed
    @Override
    public int getMaxQueuedQueries()
    {
        synchronized (root) {
            return maxQueuedQueries;
        }
    }

    @Managed
    @Override
    public void setMaxQueuedQueries(int maxQueuedQueries)
    {
        checkArgument(maxQueuedQueries >= 0, "maxQueuedQueries is negative");
        synchronized (root) {
            this.maxQueuedQueries = maxQueuedQueries;
        }
    }

    @Managed
    @Nested
    public CounterStat getTimeBetweenStartsSec()
    {
        return timeBetweenStartsSec;
    }

    @Managed
    @Nested
    public CounterStat getStartedQueries()
    {
        return startedQueries;
    }

    @Managed
    @Override
    public int getSchedulingWeight()
    {
        synchronized (root) {
            return schedulingWeight;
        }
    }

    @Override
    public void setSchedulingWeight(int weight)
    {
        checkArgument(weight > 0, "weight must be positive");
        synchronized (root) {
            this.schedulingWeight = weight;
            if (parent.isPresent() && (parent.get().schedulingPolicy == WEIGHTED || parent.get().schedulingPolicy == WEIGHTED_FAIR) && parent.get().eligibleSubGroups.contains(this)) {
                parent.get().addOrUpdateSubGroup(this);
            }
        }
    }

    @Managed
    @Override
    public SchedulingPolicy getSchedulingPolicy()
    {
        synchronized (root) {
            return schedulingPolicy;
        }
    }

    @Override
    public void setSchedulingPolicy(SchedulingPolicy policy)
    {
        synchronized (root) {
            if (policy == schedulingPolicy) {
                return;
            }

            if (parent.isPresent() && parent.get().schedulingPolicy == QUERY_PRIORITY) {
                checkArgument(policy == QUERY_PRIORITY, "Parent of %s uses query priority scheduling, so %s must also", id, id);
            }

            // Switch to the appropriate queue implementation to implement the desired policy
            Queue<InternalResourceGroup> queue;
            UpdateablePriorityQueue<ManagedQueryExecution> queryQueue;
            switch (policy) {
                case FAIR -> {
                    queue = new FifoQueue<>();
                    queryQueue = new FifoQueue<>();
                }
                case WEIGHTED -> {
                    queue = new StochasticPriorityQueue<>();
                    queryQueue = new StochasticPriorityQueue<>();
                }
                case WEIGHTED_FAIR -> {
                    queue = new WeightedFairQueue<>();
                    queryQueue = new IndexedPriorityQueue<>();
                }
                case QUERY_PRIORITY -> {
                    // Sub groups must use query priority to ensure ordering
                    for (InternalResourceGroup group : subGroups.values()) {
                        group.setSchedulingPolicy(QUERY_PRIORITY);
                    }
                    queue = new IndexedPriorityQueue<>();
                    queryQueue = new IndexedPriorityQueue<>();
                }
                default -> throw new UnsupportedOperationException("Unsupported scheduling policy: " + policy);
            }
            schedulingPolicy = policy;
            while (!eligibleSubGroups.isEmpty()) {
                InternalResourceGroup group = eligibleSubGroups.poll();
                addOrUpdateSubGroup(queue, group);
            }
            eligibleSubGroups = queue;
            while (!queuedQueries.isEmpty()) {
                ManagedQueryExecution query = queuedQueries.poll();
                queryQueue.addOrUpdate(query, getQueryPriority(query.getSession()));
            }
            queuedQueries = queryQueue;
            invalidateQueuePositions();
        }
    }

    @Override
    public boolean getJmxExport()
    {
        synchronized (root) {
            return jmxExport;
        }
    }

    @Override
    public void setJmxExport(boolean export)
    {
        synchronized (root) {
            jmxExport = export;
        }
        jmxExportListener.accept(this, export);
    }

    @Override
    public boolean isDisabled()
    {
        return disabled;
    }

    @Override
    public void setDisabled(boolean disabled)
    {
        synchronized (root) {
            this.disabled = disabled;
        }
    }

    public InternalResourceGroup getOrCreateSubGroup(String name)
    {
        requireNonNull(name, "name is null");
        synchronized (root) {
            checkArgument(queuedQueries.isEmpty(), "Cannot add sub group to '%s' while queries are queued", id);
            if (subGroups.containsKey(name)) {
                return subGroups.get(name);
            }
            InternalResourceGroup subGroup = new InternalResourceGroup(Optional.of(this), name, jmxExportListener, executor, ticker);
            // Sub group must use query priority to ensure ordering
            if (schedulingPolicy == QUERY_PRIORITY) {
                subGroup.setSchedulingPolicy(QUERY_PRIORITY);
            }
            subGroups.put(name, subGroup);
            return subGroup;
        }
    }

    public void run(ManagedQueryExecution query)
    {
        synchronized (root) {
            if (!isLeafGroup()) {
                throw new TrinoException(INVALID_RESOURCE_GROUP, format("Cannot add queries to '%s'. It is not a leaf group.", id));
            }
            // Check all ancestors for capacity
            InternalResourceGroup group = this;
            boolean canQueue = true;
            boolean canRun = true;
            while (true) {
                canQueue = canQueue && group.canQueueMore();
                canRun = canRun && group.canRunMore();
                if (group.parent.isEmpty()) {
                    break;
                }
                group = group.parent.get();
            }
            if (!canQueue && !canRun) {
                query.fail(new QueryQueueFullException(id));
                return;
            }
            if (canRun) {
                startInBackground(query);
            }
            else {
                enqueueQuery(query);
            }
            query.addStateChangeListener(state -> {
                if (state.isDone()) {
                    queryFinished(query);
                }
            });
        }
    }

    private void enqueueQuery(ManagedQueryExecution query)
    {
        checkState(Thread.holdsLock(root), "Must hold lock to enqueue a query");
        synchronized (root) {
            queuedQueries.addOrUpdate(query, getQueryPriority(query.getSession()));
            invalidateQueuePositions();
            InternalResourceGroup group = this;
            while (group.parent.isPresent()) {
                group.parent.get().descendantQueuedQueries++;
                group = group.parent.get();
            }
            updateEligibility();
        }
    }

    /**
     * Updates eligibility to run more queries for all groups on the path starting from this group up to the root.
     * This method must be called whenever the eligibility may have changed for this group.
     */
    private void updateEligibility()
    {
        checkState(Thread.holdsLock(root), "Must hold lock to update eligibility");
        synchronized (root) {
            if (parent.isEmpty()) {
                return;
            }
            if (isEligibleToStartNext()) {
                parent.get().addOrUpdateSubGroup(this);
            }
            else {
                parent.get().eligibleSubGroups.remove(this);
                lastStartNanos = 0;
            }
            parent.get().updateEligibility();
        }
    }

    private void startInBackground(ManagedQueryExecution query)
    {
        checkState(Thread.holdsLock(root), "Must hold lock to start a query");
        synchronized (root) {
            runningQueries.put(query, StagedResourceUsage.zero());
            InternalResourceGroup group = this;
            group.getStartedQueries().update(1);
            while (group.parent.isPresent()) {
                InternalResourceGroup parent = group.parent.get();
                parent.descendantRunningQueries++;
                parent.dirtySubGroups.add(group);
                parent.getStartedQueries().update(1);
                group = parent;
            }
            updateEligibility();
            executor.execute(query::startWaitingForResources);
        }
    }

    public void updateGroupsAndProcessQueuedQueries()
    {
        boolean acquired = acquireResourceUsageStaging();
        if (acquired) {
            try {
                // Resource usage updates use a two-phase algorithm to keep stats consistent across the
                // entire resource group tree while minimizing lock contention:
                //
                // 1. Staging (without root lock): Read current usage from queries into "staged" slot.
                //    This step is expensive as it aggregates stats across stages and tasks.
                //
                // 2. Applying deltas (with root lock): Compute delta = staged - current, update current,
                //    and propagate deltas up the group hierarchy to root.
                stageResourceUsage();
                synchronized (root) {
                    updateResourceUsageAndGetDelta();
                }
            }
            finally {
                releaseResourceUsageStaging();
            }
        }

        synchronized (root) {
            while (internalStartNext()) {
                // start all the queries we can
            }
        }
    }

    private void stageResourceUsage()
    {
        for (Entry<ManagedQueryExecution, StagedResourceUsage> entry : runningQueries.entrySet()) {
            ManagedQueryExecution query = entry.getKey();
            StagedResourceUsage resourceUsage = entry.getValue();

            ResourceUsage newResourceUsage = new ResourceUsage(
                    query.getTotalCpuTime().toMillis(),
                    query.getTotalMemoryReservation().toBytes(),
                    query.getBasicQueryInfo().getQueryStats().getPhysicalInputDataSize().toBytes());
            // Update resource usage only if the query is still running.
            // We cannot use entry.setValue(...) because we don’t want to restore the query
            // in case it was removed on completion.
            StagedResourceUsage staged = resourceUsage.stage(newResourceUsage);
            runningQueries.computeIfPresent(query, (_, _) -> staged);
        }

        for (InternalResourceGroup subGroup : dirtySubGroups) {
            subGroup.stageResourceUsage();
        }
    }

    private boolean acquireResourceUsageStaging()
    {
        if (resourceUsageStagingInProgress.get()) {
            return false;
        }
        return resourceUsageStagingInProgress.compareAndSet(false, true);
    }

    private void releaseResourceUsageStaging()
    {
        resourceUsageStagingInProgress.set(false);
    }

    public void generateQuotas(long elapsedSeconds)
    {
        synchronized (root) {
            if (elapsedSeconds > 0) {
                internalGenerateQuotas(elapsedSeconds);
            }
        }
    }

    @VisibleForTesting
    public void triggerProcessQueuedQueries()
    {
        updateGroupsAndProcessQueuedQueries();
    }

    private void queryFinished(ManagedQueryExecution query)
    {
        // CPU and data scan are measured cumulatively (i.e. total CPU & physical input data used until this moment by the query).
        // Memory is measured instantaneously (how much memory the query is using at this moment). At query completion, memory usage drops to zero.
        ResourceUsage finalUsage = new ResourceUsage(
                query.getTotalCpuTime().toMillis(),
                0L,
                query.getBasicQueryInfo().getQueryStats().getPhysicalInputDataSize().toBytes());

        synchronized (root) {
            if (!runningQueries.containsKey(query) && !queuedQueries.contains(query)) {
                // Query has already been cleaned up
                return;
            }

            StagedResourceUsage lastUsage = runningQueries.get(query);

            // The query is present in runningQueries
            if (lastUsage != null) {
                ResourceUsage delta = finalUsage.subtract(lastUsage.current());

                runningQueries.remove(query);

                // Update usage statistics up to the root
                InternalResourceGroup group = this;
                while (group != null) {
                    group.cachedResourceUsage = group.cachedResourceUsage.add(delta);
                    InternalResourceGroup parent = group.parent.orElse(null);
                    if (parent != null) {
                        parent.descendantRunningQueries--;
                        if (group.getRunningQueries() == 0) {
                            parent.dirtySubGroups.remove(group);
                        }
                        if (group.hasQuotaUsage()) {
                            parent.subGroupsWithQuotaUsage.add(group);
                        }
                    }
                    group = parent;
                }
            }
            else {
                // The query must be queued
                queuedQueries.remove(query);
                invalidateQueuePositions();
                InternalResourceGroup group = this;
                while (group.parent.isPresent()) {
                    group.parent.get().descendantQueuedQueries--;
                    group = group.parent.get();
                }
            }

            updateEligibility();
        }

        // Processing queued queries may recalculate resource usage for running queries, but only if no other thread
        // is already doing so. If skipped due to contention, processing will use slightly stale stats, which is acceptable
        // because updates are incremental and deltas are small. The more important effect of updating resource usage
        // on query finish — freeing resources for queued queries — is already handled above.
        root.triggerProcessQueuedQueries();
    }

    private ResourceUsage updateResourceUsageAndGetDelta()
    {
        checkState(Thread.holdsLock(root), "Must hold lock to refresh stats");
        synchronized (root) {
            ResourceUsage groupUsageDelta = ZERO;

            for (Entry<ManagedQueryExecution, StagedResourceUsage> entry : runningQueries.entrySet()) {
                StagedResourceUsage resourceUsage = entry.getValue();
                ResourceUsage oldResourceUsage = resourceUsage.current();
                ResourceUsage newResourceUsage = resourceUsage.staged();

                // Compute delta and update usage
                ResourceUsage queryUsageDelta = newResourceUsage.subtract(oldResourceUsage);
                entry.setValue(resourceUsage.promoteStagedToCurrent());
                groupUsageDelta = groupUsageDelta.add(queryUsageDelta);
            }

            cachedResourceUsage = cachedResourceUsage.add(groupUsageDelta);

            for (InternalResourceGroup subGroup : dirtySubGroups) {
                ResourceUsage subGroupUsageDelta = subGroup.updateResourceUsageAndGetDelta();
                groupUsageDelta = groupUsageDelta.add(subGroupUsageDelta);
                cachedResourceUsage = cachedResourceUsage.add(subGroupUsageDelta);

                if (subGroup.hasQuotaUsage()) {
                    subGroupsWithQuotaUsage.add(subGroup);
                }

                if (!subGroupUsageDelta.equals(ZERO)) {
                    subGroup.updateEligibility();
                }
            }

            return groupUsageDelta;
        }
    }

    private void internalGenerateQuotas(long elapsedSeconds)
    {
        checkState(Thread.holdsLock(root), "Must hold lock to generate quotas");
        synchronized (root) {
            long oldCpuUsageMillis = cachedResourceUsage.cpuUsageMillis();
            long oldDataScanBytes = cachedResourceUsage.physicalInputDataUsageBytes();

            if (oldCpuUsageMillis != 0 || oldDataScanBytes != 0) {
                long newCpuUsageMillis = computeNewUsage(oldCpuUsageMillis, elapsedSeconds, cpuQuotaGenerationMillisPerSecond);
                long newDataScanBytes = computeNewUsage(oldDataScanBytes, elapsedSeconds, physicalDataScanQuotaGenerationBytesPerSecond);
                cachedResourceUsage = new ResourceUsage(newCpuUsageMillis, cachedResourceUsage.memoryUsageBytes(), newDataScanBytes);

                if ((newCpuUsageMillis < hardCpuLimitMillis && oldCpuUsageMillis >= hardCpuLimitMillis) ||
                        (newCpuUsageMillis < softCpuLimitMillis && oldCpuUsageMillis >= softCpuLimitMillis) ||
                        (newDataScanBytes < hardPhysicalDataScanLimitBytes && oldDataScanBytes >= hardPhysicalDataScanLimitBytes)) {
                    updateEligibility();
                }
            }

            if (!subGroupsWithQuotaUsage.isEmpty()) {
                for (Iterator<InternalResourceGroup> iterator = subGroupsWithQuotaUsage.iterator(); iterator.hasNext(); ) {
                    InternalResourceGroup group = iterator.next();
                    group.internalGenerateQuotas(elapsedSeconds);
                    if (!group.hasQuotaUsage()) {
                        iterator.remove();
                    }
                }
            }
        }
    }

    private boolean hasQuotaUsage()
    {
        checkState(Thread.holdsLock(root), "Must hold lock");
        synchronized (root) {
            return cachedResourceUsage.cpuUsageMillis() != 0 ||
                    cachedResourceUsage.physicalInputDataUsageBytes() != 0 ||
                    !subGroupsWithQuotaUsage.isEmpty();
        }
    }

    private static long computeNewUsage(long currentUsage, long elapsedSeconds, long generationRate)
    {
        long quotaToRegenerate = saturatedMultiply(elapsedSeconds, generationRate);
        long newUsage = saturatedSubtract(currentUsage, quotaToRegenerate);

        if (newUsage < 0 || newUsage == Long.MAX_VALUE) {
            newUsage = 0;
        }
        return newUsage;
    }

    private boolean internalStartNext()
    {
        checkState(Thread.holdsLock(root), "Must hold lock to find next query");
        synchronized (root) {
            if (!canRunMore()) {
                return false;
            }
            ManagedQueryExecution query = queuedQueries.poll();
            if (query != null) {
                invalidateQueuePositions();
                startInBackground(query);
                return true;
            }

            // Remove even if the sub group still has queued queries, so that it goes to the back of the queue
            InternalResourceGroup subGroup = eligibleSubGroups.poll();
            if (subGroup == null) {
                return false;
            }
            boolean started = subGroup.internalStartNext();
            checkState(started, "Eligible sub group had no queries to run");

            long currentTime = System.nanoTime();
            if (lastStartNanos != 0) {
                timeBetweenStartsSec.update(Math.max(0, (currentTime - lastStartNanos) / 1_000_000));
            }
            lastStartNanos = currentTime;

            descendantQueuedQueries--;
            // Don't call updateEligibility here, as we're in a recursive call, and don't want to repeatedly update our ancestors.
            if (subGroup.isEligibleToStartNext()) {
                addOrUpdateSubGroup(subGroup);
            }
            return true;
        }
    }

    private void addOrUpdateSubGroup(Queue<InternalResourceGroup> queue, InternalResourceGroup group)
    {
        synchronized (root) {
            if (schedulingPolicy == WEIGHTED_FAIR) {
                ((WeightedFairQueue<InternalResourceGroup>) queue).addOrUpdate(group, new Usage(group.getSchedulingWeight(), group.getRunningQueries()));
            }
            else {
                ((UpdateablePriorityQueue<InternalResourceGroup>) queue).addOrUpdate(group, getSubGroupSchedulingPriority(schedulingPolicy, group));
            }
        }
    }

    private void addOrUpdateSubGroup(InternalResourceGroup group)
    {
        synchronized (root) {
            addOrUpdateSubGroup(eligibleSubGroups, group);
        }
    }

    private static long getSubGroupSchedulingPriority(SchedulingPolicy policy, InternalResourceGroup group)
    {
        if (policy == QUERY_PRIORITY) {
            return group.getHighestQueryPriority();
        }
        return group.computeSchedulingWeight();
    }

    private long computeSchedulingWeight()
    {
        synchronized (root) {
            if (runningQueries.size() + descendantRunningQueries >= softConcurrencyLimit) {
                return schedulingWeight;
            }

            return (long) Integer.MAX_VALUE * schedulingWeight;
        }
    }

    private boolean isEligibleToStartNext()
    {
        checkState(Thread.holdsLock(root), "Must hold lock");
        synchronized (root) {
            if (!canRunMore()) {
                return false;
            }
            return !queuedQueries.isEmpty() || !eligibleSubGroups.isEmpty();
        }
    }

    private int getHighestQueryPriority()
    {
        checkState(Thread.holdsLock(root), "Must hold lock");
        synchronized (root) {
            checkState(queuedQueries instanceof IndexedPriorityQueue, "Queued queries not ordered");
            if (queuedQueries.isEmpty()) {
                return 0;
            }
            return getQueryPriority(queuedQueries.peek().getSession());
        }
    }

    private boolean canQueueMore()
    {
        checkState(Thread.holdsLock(root), "Must hold lock");
        synchronized (root) {
            return descendantQueuedQueries + queuedQueries.size() < maxQueuedQueries;
        }
    }

    private boolean canRunMore()
    {
        checkState(Thread.holdsLock(root), "Must hold lock");
        synchronized (root) {
            long cpuUsageMillis = cachedResourceUsage.cpuUsageMillis();
            long memoryUsageBytes = cachedResourceUsage.memoryUsageBytes();
            long physicalInputDataUsageBytes = cachedResourceUsage.physicalInputDataUsageBytes();
            if ((cpuUsageMillis >= hardCpuLimitMillis) || (memoryUsageBytes > softMemoryLimitBytes) || (physicalInputDataUsageBytes >= hardPhysicalDataScanLimitBytes)) {
                return false;
            }

            int hardConcurrencyLimit = this.hardConcurrencyLimit;
            if (cpuUsageMillis >= softCpuLimitMillis) {
                // TODO: Consider whether CPU limit math should be performed on softConcurrency or hardConcurrency
                // Linear penalty between soft and hard limit
                double penalty = (cpuUsageMillis - softCpuLimitMillis) / (double) (hardCpuLimitMillis - softCpuLimitMillis);
                hardConcurrencyLimit = (int) Math.floor(hardConcurrencyLimit * (1 - penalty));
                // Always penalize by at least one
                hardConcurrencyLimit = min(this.hardConcurrencyLimit - 1, hardConcurrencyLimit);
                // Always allow at least one running query
                hardConcurrencyLimit = Math.max(1, hardConcurrencyLimit);
            }
            return runningQueries.size() + descendantRunningQueries < hardConcurrencyLimit;
        }
    }

    private boolean isLeafGroup()
    {
        synchronized (root) {
            return subGroups.values().stream()
                    .allMatch(subGroup -> subGroup.isDisabled() && subGroup.getQueuedQueries() == 0);
        }
    }

    @VisibleForTesting
    ResourceUsage getResourceUsageSnapshot()
    {
        synchronized (root) {
            return cachedResourceUsage;
        }
    }

    @VisibleForTesting
    int getDirtySubGroupsCount()
    {
        return dirtySubGroups.size();
    }

    @VisibleForTesting
    int getSubGroupsWithQuotaUsageCount()
    {
        synchronized (root) {
            return subGroupsWithQuotaUsage.size();
        }
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("id", id)
                .toString();
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        // FIXME: InternalResourceGroup should be final. Supports subclassing for test purposes.
        if (!(o instanceof InternalResourceGroup that)) {
            return false;
        }
        return Objects.equals(id, that.id);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(id);
    }

    private record StagedResourceUsage(ResourceUsage current, ResourceUsage staged)
    {
        private StagedResourceUsage
        {
            requireNonNull(current, "current is null");
            requireNonNull(staged, "staged is null");
        }

        public static StagedResourceUsage zero()
        {
            return new StagedResourceUsage(ZERO, ZERO);
        }

        public StagedResourceUsage promoteStagedToCurrent()
        {
            return new StagedResourceUsage(staged, staged);
        }

        public StagedResourceUsage stage(ResourceUsage resourceUsage)
        {
            return new StagedResourceUsage(current, resourceUsage);
        }
    }
}
