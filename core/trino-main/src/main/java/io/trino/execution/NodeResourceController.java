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
package io.trino.execution;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode;
import io.trino.execution.v2.memory.ReclaimPriority;
import io.trino.memory.LocalMemoryManager;
import io.trino.memory.MemoryPool;
import io.trino.memory.MemoryPoolListener;
import io.trino.memory.NodeMemoryConfig;
import io.trino.memory.NodeMemoryConfig.V2PressureAction;
import io.trino.memory.QueryContext;
import io.trino.spi.QueryId;
import io.trino.spi.TrinoException;
import jakarta.annotation.Nullable;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.units.DataSize.succinctBytes;
import static io.trino.spi.StandardErrorCode.CLUSTER_OUT_OF_MEMORY;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Worker-level memory policy controller for V2 queries. Drives each query's
 * {@link DynamicQueryBudget} directly under worker memory pool pressure and
 * restores controller-shrunk budgets once pressure clears.
 * <p>
 * {@link MemoryPoolListener} callbacks are rate-limited, skip work when no V2
 * query is active, and only enqueue a coalesced asynchronous pass without
 * calling {@link DynamicQueryBudget#setBudget} inline.
 */
public class NodeResourceController
{
    private static final Logger log = Logger.get(NodeResourceController.class);

    static final double DEFAULT_HIGH_WATERMARK = 0.85;
    static final double DEFAULT_LOW_WATERMARK = 0.65;
    private static final long RECONCILE_INTERVAL_MILLIS = 200;
    private static final long MIN_LISTENER_INTERVAL_NANOS = MILLISECONDS.toNanos(25);
    // Spilling frees memory within seconds. After this time without free memory, it does not help, and a query has to fail.
    static final long MAX_RECLAIM_NANOS = SECONDS.toNanos(30);

    private final MemoryPool memoryPool;
    private final Supplier<? extends Collection<ManagedQuery>> queriesSupplier;
    private final Consumer<Runnable> v2TaskBoundRegistrar;
    private final Consumer<BooleanSupplier> reclaimingMemoryRegistrar;
    private final ScheduledExecutorService executor;
    private final V2PressureAction pressureAction;
    private final long reconcileIntervalMillis;
    private final double highWatermark;
    private final double lowWatermark;

    private final MemoryPoolListener memoryPoolListener = MemoryPoolListener.onMemoryReserved(this::onMemoryReserved);
    private final AtomicBoolean checkPending = new AtomicBoolean();
    private final AtomicLong bindGeneration = new AtomicLong();
    private final AtomicLong lastListenerCheckNanos = new AtomicLong(System.nanoTime() - MIN_LISTENER_INTERVAL_NANOS);
    private volatile boolean stopped;
    private volatile boolean hasActiveV2Queries = true;

    @GuardedBy("this")
    @Nullable
    private ScheduledFuture<?> scheduledFuture;
    @GuardedBy("this")
    private final Map<QueryId, ManagedBudget> managedBudgets = new LinkedHashMap<>();
    @GuardedBy("this")
    @Nullable
    private QueryId lastKillTarget;
    @GuardedBy("this")
    private OptionalLong exhaustedSinceNanos = OptionalLong.empty();

    @Inject
    public NodeResourceController(
            LocalMemoryManager localMemoryManager,
            SqlTaskManager sqlTaskManager,
            TaskManagementExecutor taskManagementExecutor,
            NodeMemoryConfig nodeMemoryConfig)
    {
        this(localMemoryManager.getMemoryPool(),
                () -> activeV2Queries(sqlTaskManager.getAllTasks(), sqlTaskManager.getAllV2Tasks()),
                sqlTaskManager::setV2TaskBoundListener,
                localMemoryManager::setReclaimingMemorySupplier,
                taskManagementExecutor.getExecutor(),
                nodeMemoryConfig.getV2PressureAction(),
                RECONCILE_INTERVAL_MILLIS,
                DEFAULT_HIGH_WATERMARK,
                DEFAULT_LOW_WATERMARK);
    }

    @VisibleForTesting
    NodeResourceController(
            MemoryPool memoryPool,
            Supplier<? extends Collection<ManagedQuery>> queriesSupplier,
            Consumer<Runnable> v2TaskBoundRegistrar,
            Consumer<BooleanSupplier> reclaimingMemoryRegistrar,
            ScheduledExecutorService executor,
            V2PressureAction pressureAction,
            long reconcileIntervalMillis,
            double highWatermark,
            double lowWatermark)
    {
        this.memoryPool = requireNonNull(memoryPool, "memoryPool is null");
        this.queriesSupplier = requireNonNull(queriesSupplier, "queriesSupplier is null");
        this.v2TaskBoundRegistrar = requireNonNull(v2TaskBoundRegistrar, "v2TaskBoundRegistrar is null");
        this.reclaimingMemoryRegistrar = requireNonNull(reclaimingMemoryRegistrar, "reclaimingMemoryRegistrar is null");
        this.executor = requireNonNull(executor, "executor is null");
        this.pressureAction = requireNonNull(pressureAction, "pressureAction is null");
        checkArgument(reconcileIntervalMillis > 0, "reconcileIntervalMillis must be positive: %s", reconcileIntervalMillis);
        this.reconcileIntervalMillis = reconcileIntervalMillis;
        checkArgument(lowWatermark > 0 && lowWatermark <= 1.0, "lowWatermark must be in (0, 1], got %s", lowWatermark);
        checkArgument(highWatermark >= lowWatermark && highWatermark <= 1.0, "highWatermark must be in [%s, 1], got %s", lowWatermark, highWatermark);
        this.highWatermark = highWatermark;
        this.lowWatermark = lowWatermark;
    }

    @PostConstruct
    public synchronized void start()
    {
        v2TaskBoundRegistrar.accept(this::onV2TaskBound);
        reclaimingMemoryRegistrar.accept(() -> isReclaimingMemory(System.nanoTime()));
        memoryPool.addListener(memoryPoolListener);
        scheduledFuture = executor.scheduleWithFixedDelay(this::runTimerReconcile, reconcileIntervalMillis, reconcileIntervalMillis, MILLISECONDS);
    }

    @PreDestroy
    public void stop()
    {
        v2TaskBoundRegistrar.accept(() -> {});
        reclaimingMemoryRegistrar.accept(() -> false);
        ScheduledFuture<?> future;
        synchronized (this) {
            stopped = true;
            future = scheduledFuture;
            scheduledFuture = null;
            managedBudgets.clear();
            lastKillTarget = null;
        }
        if (future != null) {
            future.cancel(true);
        }
        memoryPool.removeListener(memoryPoolListener);
    }

    /// Whether queries that wait for memory of an exhausted pool will get some, because memory was freed just now or
    /// queries can still spill. The coordinator must not kill a query for this node then.
    @VisibleForTesting
    synchronized boolean isReclaimingMemory(long nowNanos)
    {
        if (memoryPool.getFreeBytes() > 0) {
            exhaustedSinceNanos = OptionalLong.empty();
            return true;
        }
        if (exhaustedSinceNanos.isEmpty()) {
            exhaustedSinceNanos = OptionalLong.of(nowNanos);
        }
        if (pressureAction != V2PressureAction.EVACUATE || nowNanos - exhaustedSinceNanos.orElseThrow() > MAX_RECLAIM_NANOS) {
            return false;
        }
        return queriesSupplier.get().stream()
                .map(ManagedQuery::budget)
                .anyMatch(budget -> budget.reclaimableBytes() > 0 || budget.hasOutstandingReclaim());
    }

    private void onV2TaskBound()
    {
        bindGeneration.incrementAndGet();
        hasActiveV2Queries = true;
    }

    private void onMemoryReserved(MemoryPool pool)
    {
        try {
            if (stopped || !hasActiveV2Queries || checkPending.get()) {
                return;
            }
            long now = System.nanoTime();
            long lastCheck = lastListenerCheckNanos.get();
            if (now - lastCheck < MIN_LISTENER_INTERVAL_NANOS || !lastListenerCheckNanos.compareAndSet(lastCheck, now)) {
                return;
            }
            if (!isUnderPressure(pool)) {
                return;
            }
            if (checkPending.compareAndSet(false, true)) {
                executor.execute(this::runListenerReconcile);
            }
        }
        catch (Throwable e) {
            log.error(e, "Error handling memory pool reservation in V2 node resource controller");
        }
    }

    private boolean isUnderPressure(MemoryPool pool)
    {
        long maxBytes = pool.getMaxBytes();
        if (maxBytes <= 0) {
            return false;
        }
        long freeBytes = pool.getFreeBytes();
        if (freeBytes <= 0) {
            return true;
        }
        if (pressureAction == V2PressureAction.KILL) {
            return false;
        }
        return (maxBytes - freeBytes) >= (long) (maxBytes * highWatermark);
    }

    private void runListenerReconcile()
    {
        try {
            if (!stopped) {
                reconcileNow();
            }
        }
        catch (Throwable e) {
            log.error(e, "Error running V2 node resource controller pass");
        }
        finally {
            checkPending.set(false);
        }
    }

    private void runTimerReconcile()
    {
        try {
            if (stopped || !hasActiveV2Queries) {
                return;
            }
            reconcileNow();
        }
        catch (Throwable e) {
            log.error(e, "Error running V2 node resource controller pass");
        }
    }

    @VisibleForTesting
    synchronized void reconcileNow()
    {
        if (stopped) {
            return;
        }
        if (memoryPool.getFreeBytes() > 0) {
            exhaustedSinceNanos = OptionalLong.empty();
        }
        long observedGeneration = bindGeneration.get();
        try {
            Collection<ManagedQuery> queries = requireNonNull(queriesSupplier.get(), "queries is null");
            Map<QueryId, ManagedQuery> activeById = new LinkedHashMap<>();
            for (ManagedQuery query : queries) {
                activeById.put(query.queryId(), query);
            }

            // Drop finished queries and entries whose budgets were modified externally.
            managedBudgets.entrySet().removeIf(entry -> {
                ManagedBudget managed = entry.getValue();
                ManagedQuery active = activeById.get(entry.getKey());
                if (active == null) {
                    // A later task of the query on this worker reuses the budget
                    restoreBaseBudget(entry.getKey(), managed);
                    return true;
                }
                return active.budget().budgetBytes() != managed.appliedBudget();
            });

            if (activeById.isEmpty() && managedBudgets.isEmpty()) {
                // Write false before re-checking bindGeneration so a concurrent bind's
                // increment-then-write-true can never be clobbered.
                hasActiveV2Queries = false;
                if (bindGeneration.get() != observedGeneration) {
                    hasActiveV2Queries = true;
                }
                lastKillTarget = null;
                return;
            }
            hasActiveV2Queries = true;

            long maxBytes = memoryPool.getMaxBytes();
            if (maxBytes <= 0) {
                return;
            }
            long freeBytes = memoryPool.getFreeBytes();
            long usedBytes = maxBytes - freeBytes;
            long highBytes = (long) (maxBytes * highWatermark);
            long targetBytes = (long) (maxBytes * lowWatermark);

            if (pressureAction == V2PressureAction.KILL) {
                if (freeBytes <= 0) {
                    killLargestVictim(activeById, usedBytes, maxBytes);
                }
                return;
            }

            resolveStuckManagedPauses(activeById);

            if (freeBytes <= 0 || usedBytes >= highBytes) {
                evacuateVictims(activeById, usedBytes, targetBytes);
            }
            else if (!managedBudgets.isEmpty()) {
                restoreBudgets(activeById, usedBytes, targetBytes);
            }
        }
        finally {
            lastListenerCheckNanos.set(System.nanoTime());
        }
    }

    private static void restoreBaseBudget(QueryId queryId, ManagedBudget managed)
    {
        DynamicQueryBudget budget = managed.budget();
        long baseBudget = Math.min(managed.baseBudget(), budget.hardCapBytes());
        if (budget.setBudgetIf(managed.appliedBudget(), baseBudget, ReclaimPriority.ROUTINE)) {
            log.debug("Restored budget of query %s with no active task from %s to %s", queryId, managed.appliedBudget(), baseBudget);
        }
    }

    // Never leave a controller-made budget-0 pause stuck once its reclaim round
    // ends, whether unreclaimable bytes remain or the query spilled everything.
    // External pauses are untouched, and this path never kills.
    @GuardedBy("this")
    private void resolveStuckManagedPauses(Map<QueryId, ManagedQuery> activeById)
    {
        List<QueryId> managedIds = ImmutableList.copyOf(managedBudgets.keySet());
        for (QueryId queryId : managedIds) {
            ManagedBudget managed = managedBudgets.get(queryId);
            ManagedQuery query = activeById.get(queryId);
            if (managed == null || query == null || managed.appliedBudget() != 0) {
                continue;
            }
            DynamicQueryBudget budget = query.budget();
            if (budget.hasOutstandingReclaim() || budget.budgetBytes() != 0) {
                continue;
            }
            if (budget.reclaimableBytes() > 0) {
                // An owner unpinned after the prior round ended; start a new round without escalating priority.
                long requested = Math.min(budget.usedBytes(), budget.reclaimableBytes());
                if (budget.setBudgetIf(0, 0, ReclaimPriority.ROUTINE)) {
                    managedBudgets.put(queryId, new ManagedBudget(budget, managed.baseBudget(), 0, requested));
                }
                else {
                    managedBudgets.remove(queryId);
                }
                continue;
            }

            long lifted = budget.liftPause();
            if (lifted > 0) {
                log.debug("Lifted pause of query %s to %s", queryId, lifted);
                if (lifted < managed.baseBudget()) {
                    managedBudgets.put(queryId, new ManagedBudget(budget, managed.baseBudget(), lifted, 0));
                }
                else {
                    managedBudgets.remove(queryId);
                }
            }
            else if (budget.budgetBytes() != 0) {
                managedBudgets.remove(queryId);
            }
        }
    }

    @GuardedBy("this")
    private void killLargestVictim(Map<QueryId, ManagedQuery> activeById, long poolUsedBytes, long poolMaxBytes)
    {
        if (lastKillTarget != null) {
            if (activeById.containsKey(lastKillTarget)) {
                return;
            }
            lastKillTarget = null;
        }

        long maxNodeBytes = 0;
        for (long reserved : memoryPool.getQueryMemoryReservations().values()) {
            if (reserved > maxNodeBytes) {
                maxNodeBytes = reserved;
            }
        }
        if (maxNodeBytes <= 0) {
            return;
        }

        ManagedQuery victim = null;
        long victimPoolUsed = 0;
        for (ManagedQuery query : activeById.values()) {
            long queryPoolUsed = query.budget().poolUsedBytes();
            if (queryPoolUsed <= 0) {
                continue;
            }
            if (victim == null
                    || queryPoolUsed > victimPoolUsed
                    || (queryPoolUsed == victimPoolUsed && query.createdTime().isBefore(victim.createdTime()))) {
                victim = query;
                victimPoolUsed = queryPoolUsed;
            }
        }
        // Leave stock-caused exhaustion to the coordinator's low-memory killer.
        if (victim == null || victimPoolUsed < maxNodeBytes) {
            return;
        }

        lastKillTarget = victim.queryId();
        log.info("Killing query %s: worker memory pool is exhausted (pool used %s / %s, query used %s)",
                victim.queryId(),
                succinctBytes(poolUsedBytes),
                succinctBytes(poolMaxBytes),
                succinctBytes(victimPoolUsed));
        TrinoException cause = new TrinoException(
                CLUSTER_OUT_OF_MEMORY,
                "Query killed because the worker is out of memory (pool used %s / %s, query used %s). Please try again in a few minutes.".formatted(
                        succinctBytes(poolUsedBytes),
                        succinctBytes(poolMaxBytes),
                        succinctBytes(victimPoolUsed)));
        victim.failQuery().accept(cause);
    }

    @GuardedBy("this")
    private void evacuateVictims(Map<QueryId, ManagedQuery> activeById, long poolUsedBytes, long targetBytes)
    {
        long bytesToFree = Math.max(1L, poolUsedBytes - targetBytes);
        Map<QueryId, Long> creditedByQuery = new HashMap<>();

        // Credit already-shrunk victims up to the reduction the controller requested
        // before shrinking more peers, so unspillable post-lift growth or self-started
        // rounds cannot starve peers.
        for (Map.Entry<QueryId, ManagedBudget> entry : managedBudgets.entrySet()) {
            ManagedQuery query = activeById.get(entry.getKey());
            if (query == null) {
                continue;
            }
            ManagedBudget managed = entry.getValue();
            if (managed.requestedReduction() <= 0) {
                continue;
            }
            DynamicQueryBudget budget = query.budget();
            if (!budget.hasOutstandingReclaim()) {
                long requested = Math.min(budget.reclaimableBytes(), budget.usedBytes() - managed.appliedBudget());
                // An owner became reclaimable after its round ended; ask again, because the credit below shields peers.
                if (requested > 0 && budget.setBudgetIf(managed.appliedBudget(), managed.appliedBudget(), ReclaimPriority.EVACUATION)) {
                    // Credit what the new round can free, not what the ended round was asked for.
                    managed = new ManagedBudget(budget, managed.baseBudget(), managed.appliedBudget(), requested);
                    entry.setValue(managed);
                }
            }
            long overApplied = Math.max(0L, budget.usedBytes() - managed.appliedBudget());
            long inFlight;
            if (budget.hasOutstandingReclaim()) {
                inFlight = Math.min(overApplied, managed.requestedReduction());
            }
            else {
                inFlight = Math.min(overApplied, Math.min(managed.requestedReduction(), budget.reclaimableBytes()));
            }
            if (inFlight > 0) {
                creditedByQuery.put(entry.getKey(), inFlight);
                bytesToFree -= inFlight;
                if (bytesToFree <= 0) {
                    return;
                }
            }
        }

        List<VictimCandidate> victims = new ArrayList<>();
        for (ManagedQuery query : activeById.values()) {
            DynamicQueryBudget budget = query.budget();
            ManagedBudget existing = managedBudgets.get(query.queryId());
            long expectedBudget = existing != null ? existing.appliedBudget() : budget.budgetBytes();
            if (budget.mode() != BudgetMode.SPILL_AT_BUDGET || expectedBudget <= 0) {
                continue;
            }
            long remainingReclaimable = Math.max(0L, budget.reclaimableBytes() - creditedByQuery.getOrDefault(query.queryId(), 0L));
            if (remainingReclaimable > 0) {
                victims.add(new VictimCandidate(query, remainingReclaimable, budget.usedBytes(), expectedBudget));
            }
        }
        if (victims.isEmpty()) {
            return;
        }

        victims.sort(Comparator
                .comparingLong(VictimCandidate::remainingReclaimable).reversed()
                .thenComparing(Comparator.comparingLong(VictimCandidate::usedBytes).reversed())
                .thenComparing(candidate -> candidate.query().createdTime()));

        for (VictimCandidate candidate : victims) {
            if (bytesToFree <= 0) {
                break;
            }
            ManagedQuery victim = candidate.query();
            DynamicQueryBudget budget = victim.budget();
            ManagedBudget existing = managedBudgets.get(victim.queryId());
            long expectedBudget = candidate.expectedBudget();
            long victimUsed = budget.usedBytes();
            long currentEffective = Math.min(expectedBudget, victimUsed);
            if (currentEffective <= 0) {
                continue;
            }

            long baseBudget = existing != null ? existing.baseBudget() : expectedBudget;
            long remainingReclaimable = candidate.remainingReclaimable();
            long reduction = Math.min(bytesToFree, Math.min(currentEffective, remainingReclaimable));
            long newBudget = Math.max(0L, currentEffective - reduction);
            if (newBudget < expectedBudget) {
                if (budget.setBudgetIf(expectedBudget, newBudget, ReclaimPriority.EVACUATION)) {
                    long appliedReduction = Math.min(currentEffective - newBudget, remainingReclaimable);
                    long totalRequested = creditedByQuery.getOrDefault(victim.queryId(), 0L) + appliedReduction;
                    log.debug("Shrank budget of query %s from %s to %s to free %s", victim.queryId(), expectedBudget, newBudget, appliedReduction);
                    managedBudgets.put(victim.queryId(), new ManagedBudget(budget, baseBudget, newBudget, totalRequested));
                    bytesToFree -= appliedReduction;
                }
                else {
                    managedBudgets.remove(victim.queryId());
                }
            }
        }
    }

    @GuardedBy("this")
    private void restoreBudgets(Map<QueryId, ManagedQuery> activeById, long poolUsedBytes, long targetBytes)
    {
        long managedUsed = 0;
        for (QueryId queryId : managedBudgets.keySet()) {
            ManagedQuery query = activeById.get(queryId);
            if (query != null) {
                managedUsed += query.budget().poolUsedBytes();
            }
        }
        long peerUsed = Math.max(0L, poolUsedBytes - managedUsed);
        // Managed queries are each other's peers, so several of them never regrow past the low watermark at once.
        boolean hasPeers = peerUsed > 0 || managedBudgets.size() > 1;
        if (hasPeers && poolUsedBytes >= targetBytes) {
            return;
        }
        long availableRoom = Math.max(0L, targetBytes - poolUsedBytes);

        List<QueryId> managedIds = ImmutableList.copyOf(managedBudgets.keySet());
        for (QueryId queryId : managedIds) {
            ManagedQuery query = activeById.get(queryId);
            ManagedBudget managed = managedBudgets.get(queryId);
            if (query == null || managed == null) {
                continue;
            }

            long currentBudget = managed.appliedBudget();
            long baseBudget = Math.min(managed.baseBudget(), query.budget().hardCapBytes());
            if (currentBudget >= baseBudget) {
                managedBudgets.remove(queryId);
                continue;
            }

            long newBudget;
            long grant = 0;
            if (!hasPeers) {
                newBudget = baseBudget;
            }
            else {
                if (availableRoom <= 0) {
                    break;
                }
                long desiredIncrease = baseBudget - currentBudget;
                grant = Math.min(desiredIncrease, availableRoom);
                newBudget = currentBudget + grant;
            }

            if (query.budget().setBudgetIf(currentBudget, newBudget, ReclaimPriority.ROUTINE)) {
                log.debug("Restored budget of query %s from %s to %s", queryId, currentBudget, newBudget);
                availableRoom -= grant;
                if (newBudget >= baseBudget) {
                    managedBudgets.remove(queryId);
                }
                else {
                    managedBudgets.put(queryId, new ManagedBudget(query.budget(), baseBudget, newBudget, 0));
                }
            }
            else {
                managedBudgets.remove(queryId);
            }
        }
    }

    /**
     * The queries with a dynamic budget, each with every task it has on this node, whichever engine runs the task.
     */
    @VisibleForTesting
    static Collection<ManagedQuery> activeV2Queries(Collection<SqlTask> allTasks, Collection<V2WorkerTask> v2Tasks)
    {
        Map<QueryId, ActiveQueryAccumulator> byQuery = new LinkedHashMap<>();
        for (SqlTask task : allTasks) {
            if (!task.getTaskState().isDone()) {
                accumulate(byQuery, task.getTaskId().queryId(), task.getQueryContext(), task.getTaskCreatedTime(), task::failed);
            }
        }
        for (V2WorkerTask task : v2Tasks) {
            if (!task.getTaskState().isDone()) {
                accumulate(byQuery, task.getTaskId().queryId(), task.getQueryContext(), task.getTaskCreatedTime(), task::fail);
            }
        }
        List<ManagedQuery> result = new ArrayList<>(byQuery.size());
        for (ActiveQueryAccumulator accumulator : byQuery.values()) {
            result.add(accumulator.toManagedQuery());
        }
        return result;
    }

    private static void accumulate(Map<QueryId, ActiveQueryAccumulator> byQuery, QueryId queryId, QueryContext queryContext, Instant createdTime, Consumer<Throwable> failTask)
    {
        Optional<DynamicQueryBudget> budget = queryContext.getDynamicQueryBudget();
        if (budget.isEmpty()) {
            return;
        }
        byQuery.computeIfAbsent(queryId, _ -> new ActiveQueryAccumulator(queryId, budget.orElseThrow(), createdTime))
                .addTask(createdTime, failTask);
    }

    private static final class ActiveQueryAccumulator
    {
        private final QueryId queryId;
        private final DynamicQueryBudget budget;
        private final List<Consumer<Throwable>> failTasks = new ArrayList<>();
        private Instant earliestCreatedTime;

        private ActiveQueryAccumulator(QueryId queryId, DynamicQueryBudget budget, Instant createdTime)
        {
            this.queryId = queryId;
            this.budget = budget;
            this.earliestCreatedTime = createdTime;
        }

        private void addTask(Instant created, Consumer<Throwable> failTask)
        {
            failTasks.add(failTask);
            if (created.isBefore(earliestCreatedTime)) {
                earliestCreatedTime = created;
            }
        }

        private ManagedQuery toManagedQuery()
        {
            List<Consumer<Throwable>> taskSnapshot = ImmutableList.copyOf(failTasks);
            return new ManagedQuery(queryId, budget, earliestCreatedTime, cause -> {
                for (Consumer<Throwable> failTask : taskSnapshot) {
                    failTask.accept(cause);
                }
            });
        }
    }

    private record ManagedBudget(DynamicQueryBudget budget, long baseBudget, long appliedBudget, long requestedReduction) {}

    private record VictimCandidate(ManagedQuery query, long remainingReclaimable, long usedBytes, long expectedBudget) {}

    @VisibleForTesting
    record ManagedQuery(
            QueryId queryId,
            DynamicQueryBudget budget,
            Instant createdTime,
            Consumer<Throwable> failQuery) {}
}
