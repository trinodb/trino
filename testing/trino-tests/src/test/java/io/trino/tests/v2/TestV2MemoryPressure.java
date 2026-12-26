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
package io.trino.tests.v2;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.log.Logger;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.dispatcher.DispatchManager;
import io.trino.execution.QueryInfo;
import io.trino.execution.QueryState;
import io.trino.execution.QueryStats;
import io.trino.execution.StageId;
import io.trino.execution.StageInfo;
import io.trino.execution.StagesInfo;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
import io.trino.execution.TaskStatus;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.memory.MemoryInfo;
import io.trino.memory.MemoryPool;
import io.trino.memory.MemoryPoolListener;
import io.trino.memory.QueryContext;
import io.trino.operator.BlockedReason;
import io.trino.operator.DriverStats;
import io.trino.operator.OperatorStats;
import io.trino.operator.PipelineStats;
import io.trino.operator.TaskStats;
import io.trino.plugin.resourcegroups.ResourceGroupManagerPlugin;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.server.BasicQueryInfo;
import io.trino.server.ResourceGroupInfo;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.spi.ErrorCode;
import io.trino.spi.QueryId;
import io.trino.spi.memory.MemoryPoolInfo;
import io.trino.spi.resourcegroups.ResourceGroupId;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedResult;
import jakarta.annotation.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;

import java.lang.management.LockInfo;
import java.lang.management.ManagementFactory;
import java.lang.management.MonitorInfo;
import java.lang.management.ThreadInfo;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.SystemSessionProperties.QUERY_MAX_MEMORY;
import static io.trino.SystemSessionProperties.QUERY_MAX_MEMORY_PER_NODE;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.execution.QueryState.QUEUED;
import static io.trino.execution.QueryState.RUNNING;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.operator.BlockedReason.WAITING_FOR_MEMORY;
import static io.trino.spi.StandardErrorCode.DIVISION_BY_ZERO;
import static io.trino.spi.StandardErrorCode.EXCEEDED_GLOBAL_MEMORY_LIMIT;
import static io.trino.spi.StandardErrorCode.EXCEEDED_LOCAL_MEMORY_LIMIT;
import static io.trino.spi.StandardErrorCode.USER_CANCELED;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.tests.v2.ExecutionEvidence.fromInventory;
import static io.trino.tests.v2.ExecutionEvidence.violations;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

/**
 * Holds a V2 query blocked on the memory pool of a single-node cluster and checks that every
 * layer that reports its memory agrees with the pool, that the held capacity is unavailable to
 * another query until the owner ends, and that every layer returns to zero.
 */
@TestInstance(PER_CLASS)
@Execution(SAME_THREAD)
public class TestV2MemoryPressure
{
    private static final Logger log = Logger.get(TestV2MemoryPressure.class);
    private static final Duration SETTLE = new Duration(60, SECONDS);
    // Nearly unique variable-width keys: the final aggregation needs far more than the budget.
    // The connector reports orders grouped on orderkey, which would plan a streaming aggregation that does not buffer all groups.
    private static final String OWNER = "SELECT count(*), sum(c) FROM (SELECT comment, count(*) c FROM orders GROUP BY comment)";
    // About 100,000 keys: fits in the budget, but needs more than a task's guaranteed memory
    private static final String OTHER = "SELECT count(*), sum(c) FROM (SELECT custkey, count(*) c FROM orders GROUP BY custkey)";
    // Fails on the first row the final aggregation emits, while it still holds every group
    private static final String FAILING = "SELECT count(*), sum(1 / (c - 1)) FROM (SELECT comment, count(*) c FROM orders GROUP BY comment)";
    private static final TaskId PRESSURE = new TaskId(new StageId("pressure", 0), 0, 0);
    private static final ResourceGroupId POOL_GROUP = new ResourceGroupId(new ResourceGroupId("global"), "pool");
    private static final ResourceGroupId GATED_GROUP = new ResourceGroupId(new ResourceGroupId("global"), "gated");

    private DistributedQueryRunner queryRunner;
    private ExecutorService executor;
    private Session session;
    private Session gated;
    private MemoryPool pool;
    // Reports sample their peaks; the pool sees every reservation
    private final Map<QueryId, Long> poolPeaks = new ConcurrentHashMap<>();
    private Set<String> soloOperators;
    private long budget;
    private long otherSoloPeak;
    private long ownerSoloPeak;
    private TaskId controlTask;

    @BeforeAll
    public void setUp()
            throws Exception
    {
        session = testSessionBuilder()
                .setCatalog("tpch")
                .setSchema("sf1")
                .setSystemProperty(V2_EXECUTION_ENABLED, "true")
                .setSystemProperty(TASK_CONCURRENCY, "1")
                .build();
        gated = Session.builder(session).setSource("gated").build();
        queryRunner = DistributedQueryRunner.builder(session)
                .setWorkerCount(0)
                .setExtraProperties(ImmutableMap.of(
                        "task.info.max-age", "5m",
                        // The checks own the pool; no killer may pick a victim
                        "query.low-memory-killer.policy", "none",
                        "task.low-memory-killer.policy", "none"))
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                .build();
        queryRunner.installPlugin(new TpchPlugin());
        queryRunner.createCatalog("tpch", "tpch");
        queryRunner.installPlugin(new ResourceGroupManagerPlugin());
        coordinator().getResourceGroupManager().orElseThrow()
                .setConfigurationManager("file", ImmutableMap.of("resource-groups.config-file", getResourceFilePath("resource_groups_v2_memory_pressure.json")));
        executor = newCachedThreadPool(daemonThreadsNamed("v2-memory-pressure-%s"));
        pool = coordinator().getLocalMemoryManager().getMemoryPool();
        pool.addListener(MemoryPoolListener.onMemoryReserved(reserved -> reserved.getQueryMemoryReservations()
                .forEach((queryId, bytes) -> poolPeaks.merge(queryId, bytes, Math::max))));

        // Each query alone proves its route and measures what it needs
        QueryId other = runSolo(OTHER);
        QueryId owner = runSolo(OWNER);
        soloOperators = dispatch().getFullQueryInfo(owner).orElseThrow().getQueryStats().getOperatorSummaries().stream()
                .map(OperatorStats::getOperatorType)
                .collect(toImmutableSet());
        otherSoloPeak = poolPeaks.get(other);
        ownerSoloPeak = poolPeaks.get(owner);
        budget = otherSoloPeak * 5 / 4;
        log.info("TestV2MemoryPressure setup: budget=%d otherSoloPeak=%d ownerSoloPeak=%d poolMaxBytes=%d",
                budget,
                otherSoloPeak,
                ownerSoloPeak,
                pool.getMaxBytes());
        assertThat(ownerSoloPeak)
                .describedAs("the owner must need far more than the budget the other query fits in")
                .isGreaterThan(2 * budget);
    }

    @AfterAll
    public void tearDown()
    {
        if (executor != null) {
            executor.shutdownNow();
        }
        if (queryRunner != null) {
            queryRunner.close();
        }
    }

    @AfterEach
    public void cleanUp()
    {
        // A failed check must not leave a query holding the pool for the next one
        for (BasicQueryInfo query : dispatch().getQueries()) {
            if (!query.getState().isDone()) {
                dispatch().cancelQuery(query.getQueryId());
            }
        }
        releasePressure();
        if (controlTask != null) {
            pool.getTaggedMemoryAllocations(controlTask.queryId()).forEach((tag, bytes) -> {
                if (List.of("bypass", "held").contains(tag) && bytes > 0) {
                    pool.free(controlTask, tag, bytes);
                }
            });
            controlTask = null;
        }
        assertEventually(SETTLE, () -> assertThat(pool.getReservedBytes()).isZero());
    }

    @Test
    @Timeout(300)
    public void testCancelledOwnerReleasesCapacity()
            throws Exception
    {
        applyPressure();
        Submitted owner = submit(session, OWNER);
        Layers held = awaitBlocked(owner.queryId());
        assertThat(held.poolQuery()).isGreaterThanOrEqualTo(budget);
        assertThat(held.operators()).isEqualTo(soloOperators);
        assertGroupUsage(POOL_GROUP, held.basicTotal());

        // Negative control: bytes charged to the owner's task outside its memory contexts reach
        // the pool and the polled node memory, but no report from the task, so the layers disagree
        controlTask = pool.getTaskMemoryReservations().keySet().stream()
                .filter(task -> task.queryId().equals(owner.queryId()))
                .findFirst()
                .orElseThrow();
        ListenableFuture<Void> bypass = pool.reserve(controlTask, "bypass", 1_000_000);
        Layers bypassed = awaitLayers(owner.queryId(), layers -> {
            assertThat(layers.poolViews()).containsExactly(held.poolQuery() + 1_000_000);
            assertThat(layers.taskViews()).containsExactly(held.poolQuery());
        });
        // which the convergence check rejects
        assertThat(bypassed.reservations()).hasSize(2);
        // The overcommitted pool counts the charge at once but holds back its grant
        assertThat(bypass).isNotDone();
        pool.free(controlTask, "bypass", 1_000_000);
        assertConverged(owner.queryId());

        Submitted other = submit(session, OTHER);
        Layers otherBlocked = awaitBlocked(other.queryId());
        // Count only what the other query reserves from here on
        poolPeaks.remove(other.queryId());
        assertThat(assertConverged(owner.queryId()).poolQuery()).isEqualTo(held.poolQuery());
        assertThat(other.result()).isNotDone();
        assertGroupUsage(POOL_GROUP, held.basicTotal() + otherBlocked.basicTotal());

        dispatch().cancelQuery(owner.queryId());
        assertThatThrownBy(() -> owner.result().get(60, SECONDS)).isInstanceOf(ExecutionException.class);
        assertThat(assertReleased(owner.queryId()).queryPeak()).isGreaterThanOrEqualTo(held.poolQuery());
        assertThat(errorCode(owner.queryId())).isEqualTo(USER_CANCELED.toErrorCode());

        // The other query grows past what it held while blocked, with the capacity the owner returned
        assertOtherAnswer(awaitOtherResult("testCancelledOwnerReleasesCapacity", owner.queryId(), other, bypass));
        assertReleased(other.queryId());
        assertThat(poolPeaks.get(other.queryId())).isGreaterThan(otherBlocked.poolQuery());
        // The same returned capacity granted the bypass charge
        assertThat(bypass).isDone();
        assertGroupUsage(POOL_GROUP, 0);

        // Negative control: bytes left behind in the pool after the owner ended show in the pool
        // and the polled node memory while every report from the task reads zero. The pool has
        // room again, so it grants the charge at once
        assertThat(pool.reserve(controlTask, "held", 1_000_000)).isDone();
        Layers leftover = awaitLayers(owner.queryId(), layers -> {
            assertThat(layers.poolViews()).containsExactly(1_000_000L);
            assertThat(layers.taskViews()).containsExactly(0L);
        });
        // which the release check rejects
        assertThat(leftover.reservations()).containsExactlyInAnyOrder(0L, 1_000_000L);
        pool.free(controlTask, "held", 1_000_000);
        assertReleased(owner.queryId());
        assertPoolHoldsOnlyPressure();
    }

    @Test
    @Timeout(300)
    public void testResourceGroupQueuesUntilOwnerCancelled()
            throws Exception
    {
        applyPressure();
        Submitted owner = submit(gated, OWNER);
        Layers held = awaitBlocked(owner.queryId());
        assertGroupUsage(GATED_GROUP, held.basicTotal());

        // The group is over its soft memory limit, so it queues the other query instead of starting it
        Submitted other = submit(gated, OTHER);
        assertEventually(SETTLE, () -> {
            ResourceGroupInfo group = groupInfo(GATED_GROUP);
            assertThat(group.memoryUsage().toBytes()).isEqualTo(held.basicTotal()).isGreaterThan(group.softMemoryLimit().toBytes());
            assertThat(group.numRunningQueries()).isEqualTo(1);
            assertThat(group.numQueuedQueries()).isEqualTo(1);
            Layers queued = layers(other.queryId());
            assertThat(queued.state()).isEqualTo(QUEUED);
            assertThat(queued.reservations()).containsExactly(0L);
        });

        dispatch().cancelQuery(owner.queryId());
        assertThatThrownBy(() -> owner.result().get(60, SECONDS)).isInstanceOf(ExecutionException.class);
        assertReleased(owner.queryId());
        assertThat(errorCode(owner.queryId())).isEqualTo(USER_CANCELED.toErrorCode());

        assertOtherAnswer(awaitOtherResult("testResourceGroupQueuesUntilOwnerCancelled", owner.queryId(), other, null));
        assertReleased(other.queryId());
        assertGroupUsage(GATED_GROUP, 0);
        assertPoolHoldsOnlyPressure();
    }

    @Test
    @Timeout(300)
    public void testCompletedOwnerReleases()
            throws Exception
    {
        applyPressure();
        Submitted owner = submit(session, OWNER);
        Layers held = awaitBlocked(owner.queryId());
        releasePressure();
        owner.result().get(120, SECONDS);
        assertThat(assertReleased(owner.queryId()).queryPeak()).isGreaterThanOrEqualTo(held.poolQuery());
        assertGroupUsage(POOL_GROUP, 0);
        assertThat(pool.getReservedBytes()).isZero();
    }

    @Test
    @Timeout(300)
    public void testLocalLimitFailureReleases()
    {
        Session limited = Session.builder(session).setSystemProperty(QUERY_MAX_MEMORY_PER_NODE, budget + "B").build();
        Submitted owner = submit(limited, OWNER);
        assertThatThrownBy(() -> owner.result().get(120, SECONDS)).hasMessageContaining("Query exceeded per-node memory limit");
        assertReleased(owner.queryId());
        assertThat(errorCode(owner.queryId())).isEqualTo(EXCEEDED_LOCAL_MEMORY_LIMIT.toErrorCode());
        // The limit refuses a reservation before the pool counts it
        assertThat(poolPeaks.get(owner.queryId())).isLessThanOrEqualTo(budget);
        assertThat(pool.getReservedBytes()).isZero();
    }

    @Test
    @Timeout(300)
    public void testGlobalLimitFailureReleases()
    {
        // The coordinator enforces this limit on what tasks last reported, so the owner must hold its memory
        applyPressure();
        Session limited = Session.builder(session).setSystemProperty(QUERY_MAX_MEMORY, budget / 2 + "B").build();
        Submitted owner = submit(limited, OWNER);
        assertThatThrownBy(() -> owner.result().get(120, SECONDS)).hasMessageContaining("Query exceeded distributed user memory limit");
        assertReleased(owner.queryId());
        assertThat(errorCode(owner.queryId())).isEqualTo(EXCEEDED_GLOBAL_MEMORY_LIMIT.toErrorCode());
        assertPoolHoldsOnlyPressure();
    }

    @Test
    @Timeout(300)
    public void testFailureWhileHoldingReleases()
    {
        Submitted owner = submit(session, FAILING);
        assertThatThrownBy(() -> owner.result().get(120, SECONDS)).hasMessageContaining("Division by zero");
        assertV2Route(owner.queryId());
        assertReleased(owner.queryId());
        assertThat(errorCode(owner.queryId())).isEqualTo(DIVISION_BY_ZERO.toErrorCode());
        assertThat(poolPeaks.get(owner.queryId())).isGreaterThan(budget);
        assertThat(pool.getReservedBytes()).isZero();
    }

    private QueryId runSolo(String sql)
    {
        QueryId queryId = queryRunner.executeWithPlan(session, sql).queryId();
        assertV2Route(queryId);
        assertReleased(queryId);
        return queryId;
    }

    /**
     * Every task of the query ran natively on V2, and the hash aggregation under test is among
     * the operators it bound. An empty route or a fallback fails.
     */
    private void assertV2Route(QueryId queryId)
    {
        assertEventually(SETTLE, () -> {
            QueryInfo info = dispatch().getFullQueryInfo(queryId).orElseThrow();
            assertThat(info.isFinalQueryInfo()).isTrue();
            ExecutionRoute route = ExecutionRoute.capture(info, queryRunner.getSpans());
            String description = EngineParity.describe(route);
            assertThat(route.missingSpans()).describedAs(description).isEmpty();
            assertThat(violations(route, fromInventory())).describedAs(description).isEmpty();
            assertThat(route.tasks()).describedAs(description)
                    .isNotEmpty()
                    .allSatisfy(task -> {
                        assertThat(task.engine()).contains("v2");
                        assertThat(task.fallback()).isEmpty();
                        assertThat(task.pipelines()).isNotEmpty();
                    });
            assertThat(route.tasks().stream()
                    .flatMap(task -> task.pipelines().stream())
                    .flatMap(pipeline -> pipeline.nativeOperators().orElse(List.of()).stream())
                    .map(label -> label.substring(label.indexOf(':') + 1)))
                    .describedAs(description)
                    .contains("TableScanBatchSource", "HashAggregationOperator");
        });
    }

    private record Submitted(QueryId queryId, Future<MaterializedResult> result) {}

    private Submitted submit(Session querySession, String sql)
    {
        Set<QueryId> before = dispatch().getQueries().stream().map(BasicQueryInfo::getQueryId).collect(toImmutableSet());
        Future<MaterializedResult> result = executor.submit(() -> queryRunner.execute(querySession, sql));
        AtomicReference<QueryId> queryId = new AtomicReference<>();
        assertEventually(SETTLE, () -> {
            List<QueryId> added = dispatch().getQueries().stream()
                    .map(BasicQueryInfo::getQueryId)
                    .filter(id -> !before.contains(id))
                    .toList();
            assertThat(added).hasSize(1);
            queryId.set(added.getFirst());
        });
        return new Submitted(queryId.get(), result);
    }

    private void applyPressure()
    {
        assertThat(pool.getReservedBytes()).isZero();
        assertThat(pool.tryReserve(PRESSURE, "pressure", pool.getMaxBytes() - budget)).isTrue();
    }

    private void releasePressure()
    {
        long pressure = pool.getTaskMemoryReservations().getOrDefault(PRESSURE, 0L);
        if (pressure > 0) {
            pool.free(PRESSURE, "pressure", pressure);
        }
    }

    /**
     * Waits until the query waits for memory in the overcommitted pool, with every layer agreeing.
     */
    private Layers awaitBlocked(QueryId queryId)
    {
        assertEventually(SETTLE, () -> {
            assertThat(pool.getFreeBytes()).isNotPositive();
            Layers layers = layers(queryId);
            assertThat(layers.poolQuery()).isPositive();
            assertThat(layers.blockedReasons()).contains(WAITING_FOR_MEMORY);
        });
        return assertConverged(queryId);
    }

    /**
     * Every layer reports the same reservation once the query stops changing it.
     */
    private Layers assertConverged(QueryId queryId)
    {
        AtomicReference<Layers> converged = new AtomicReference<>();
        assertEventually(SETTLE, () -> {
            Layers layers = layers(queryId);
            assertThat(layers.state()).isEqualTo(RUNNING);
            assertThat(layers.reservations()).describedAs("%s", layers).hasSize(1);
            converged.set(layers);
        });
        return converged.get();
    }

    private Layers awaitLayers(QueryId queryId, Consumer<Layers> check)
    {
        AtomicReference<Layers> matched = new AtomicReference<>();
        assertEventually(SETTLE, () -> {
            Layers layers = layers(queryId);
            check.accept(layers);
            matched.set(layers);
        });
        return matched.get();
    }

    /**
     * Every layer reports nothing for a query that ended.
     */
    private Layers assertReleased(QueryId queryId)
    {
        AtomicReference<Layers> released = new AtomicReference<>();
        assertEventually(SETTLE, () -> {
            Layers layers = layers(queryId);
            assertThat(layers.finalInfo()).describedAs("%s", layers).isTrue();
            assertThat(layers.tasksDone()).describedAs("%s", layers).isTrue();
            assertThat(layers.reservations()).describedAs("%s", layers).containsOnly(0L);
            released.set(layers);
        });
        return released.get();
    }

    private void assertGroupUsage(ResourceGroupId group, long expected)
    {
        assertEventually(SETTLE, () -> assertThat(groupInfo(group).memoryUsage().toBytes()).isEqualTo(expected));
    }

    private ResourceGroupInfo groupInfo(ResourceGroupId group)
    {
        return coordinator().getResourceGroupManager().orElseThrow().tryGetResourceGroupInfo(group).orElseThrow();
    }

    private MaterializedResult awaitOtherResult(String testName, QueryId ownerQueryId, Submitted other, @Nullable ListenableFuture<Void> bypass)
            throws Exception
    {
        try {
            return other.result().get(120, SECONDS);
        }
        catch (TimeoutException e) {
            dumpTimeoutDiagnostics(testName, ownerQueryId, other.queryId(), bypass);
            throw e;
        }
    }

    private void dumpTimeoutDiagnostics(String testName, QueryId ownerQueryId, QueryId otherQueryId, @Nullable ListenableFuture<Void> bypass)
    {
        // Log thread stacks first so a monitor deadlock on pool/query locks cannot suppress the dump
        logSection(testName, "All thread stacks", out -> {
            out.append("owner=").append(ownerQueryId)
                    .append(" other=").append(otherQueryId)
                    .append(" budget=").append(budget)
                    .append(" otherSoloPeak=").append(otherSoloPeak)
                    .append(" ownerSoloPeak=").append(ownerSoloPeak)
                    .append(" otherObservedPeak=").append(poolPeaks.get(otherQueryId))
                    .append('\n');
            for (ThreadInfo thread : ManagementFactory.getThreadMXBean().dumpAllThreads(true, true)) {
                out.append('"').append(thread.getThreadName()).append("\" #").append(thread.getThreadId())
                        .append(" state=").append(thread.getThreadState());
                if (thread.getLockName() != null) {
                    out.append(" lock=").append(thread.getLockName());
                }
                if (thread.getLockOwnerName() != null) {
                    out.append(" owner=\"").append(thread.getLockOwnerName()).append("\" #").append(thread.getLockOwnerId());
                }
                if (thread.isSuspended()) {
                    out.append(" (suspended)");
                }
                if (thread.isInNative()) {
                    out.append(" (in native)");
                }
                out.append('\n');
                for (StackTraceElement frame : thread.getStackTrace()) {
                    out.append("    at ").append(frame).append('\n');
                }
                for (MonitorInfo monitor : thread.getLockedMonitors()) {
                    out.append("    - locked monitor ").append(monitor)
                            .append(" at depth ").append(monitor.getLockedStackDepth())
                            .append('\n');
                }
                for (LockInfo synchronizer : thread.getLockedSynchronizers()) {
                    out.append("    - locked synchronizer ").append(synchronizer).append('\n');
                }
            }
        });

        logSection(testName, "OTHER QueryInfo, tasks & blocked reasons", out -> {
            for (ResourceGroupId group : List.of(POOL_GROUP, GATED_GROUP)) {
                ResourceGroupInfo groupInfo = groupInfo(group);
                out.append("  group ").append(group)
                        .append(" state=").append(groupInfo.state())
                        .append(" running=").append(groupInfo.numRunningQueries())
                        .append(" queued=").append(groupInfo.numQueuedQueries())
                        .append(" memory=").append(groupInfo.memoryUsage())
                        .append(" softLimit=").append(groupInfo.softMemoryLimit())
                        .append('\n');
            }
            Optional<QueryInfo> full = dispatch().getFullQueryInfo(otherQueryId);
            if (full.isEmpty()) {
                out.append("  fullQueryInfo=absent basic=").append(dispatch().getQueryInfo(otherQueryId)).append('\n');
            }
            else {
                QueryInfo info = full.get();
                QueryStats stats = info.getQueryStats();
                out.append("  queryId=").append(info.getQueryId())
                        .append(" state=").append(info.getState())
                        .append(" finalInfo=").append(info.isFinalQueryInfo())
                        .append(" errorCode=").append(info.getErrorCode())
                        .append(" failureInfo=").append(info.getFailureInfo())
                        .append('\n');
                out.append("  stats: queued=").append(stats.getQueuedTime())
                        .append(" elapsed=").append(stats.getElapsedTime())
                        .append(" execution=").append(stats.getExecutionTime())
                        .append(" userMem=").append(stats.getUserMemoryReservation())
                        .append(" peakUserMem=").append(stats.getPeakUserMemoryReservation())
                        .append(" totalMem=").append(stats.getTotalMemoryReservation())
                        .append(" fullyBlocked=").append(stats.isFullyBlocked())
                        .append(" blockedReasons=").append(stats.getBlockedReasons())
                        .append(" drivers(total/queued/running/blocked/completed)=")
                        .append(stats.getTotalDrivers()).append('/')
                        .append(stats.getQueuedDrivers()).append('/')
                        .append(stats.getRunningDrivers()).append('/')
                        .append(stats.getBlockedDrivers()).append('/')
                        .append(stats.getCompletedDrivers())
                        .append('\n');
                info.getStages().ifPresent(stages -> {
                    for (StageInfo stage : stages.getStages()) {
                        out.append("  stage ").append(stage.stageId())
                                .append(" state=").append(stage.state())
                                .append(" failure=").append(stage.failureCause())
                                .append('\n');
                        for (TaskInfo task : stage.tasks()) {
                            appendTaskInfo(out, "    ", task);
                        }
                    }
                });
            }
            out.append("  live node tasks for OTHER:\n");
            for (TaskInfo task : coordinator().getTaskManager().getAllTaskInfo()) {
                if (task.taskStatus().taskId().queryId().equals(otherQueryId)) {
                    appendTaskInfo(out, "    ", task);
                }
            }
        });

        logSection(testName, "Memory pool reservations & blocked futures", out -> {
            // MemoryPool.toString() reports maxBytes, freeBytes, reservedBytes, reservedRevocableBytes, and any pending future
            out.append("  pool=").append(pool).append('\n');
            MemoryPoolInfo info = pool.getInfo();
            out.append("  maxBytes=").append(info.getMaxBytes())
                    .append(" reservedBytes=").append(info.getReservedBytes())
                    .append(" reservedRevocableBytes=").append(info.getReservedRevocableBytes())
                    .append(" freeBytes=").append(pool.getFreeBytes())
                    .append('\n');
            out.append("  queryMemoryReservations=").append(info.getQueryMemoryReservations()).append('\n');
            out.append("  taskMemoryReservations=").append(info.getTaskMemoryReservations()).append('\n');
            out.append("  taskRevocableMemoryReservations=").append(info.getTaskMemoryRevocableReservations()).append('\n');
            out.append("  taggedMemoryAllocations=").append(info.getQueryMemoryAllocations()).append('\n');
            if (bypass != null) {
                out.append("  bypass=").append(bypass)
                        .append(" isDone=").append(bypass.isDone())
                        .append(" isCancelled=").append(bypass.isCancelled())
                        .append('\n');
            }
            appendQueryBudgetDetails(out, "owner", ownerQueryId);
            appendQueryBudgetDetails(out, "other", otherQueryId);
            out.append("  owner layers=").append(layers(ownerQueryId)).append('\n');
            out.append("  other layers=").append(layers(otherQueryId)).append('\n');
        });
    }

    private static void logSection(String testName, String title, Consumer<StringBuilder> body)
    {
        StringBuilder out = new StringBuilder(4096);
        out.append("=== TestV2MemoryPressure timeout [").append(testName).append("]: ").append(title).append(" ===\n");
        try {
            body.accept(out);
        }
        catch (Throwable t) {
            out.append("  <failed to capture ").append(title).append(": ").append(t).append(">\n");
        }
        log.error("%s", out);
    }

    private void appendQueryBudgetDetails(StringBuilder out, String label, QueryId queryId)
    {
        try {
            QueryContext context = coordinator().getTaskManager().getQueryContext(queryId);
            out.append("  queryContext(").append(label).append(") userMem=").append(context.getUserMemoryReservation())
                    .append(" maxUserMem=").append(context.getMaxUserMemory())
                    .append('\n');
            Optional<DynamicQueryBudget> budgetOpt = context.getDynamicQueryBudget();
            if (budgetOpt.isEmpty()) {
                out.append("  dynamicQueryBudget(").append(label).append(")=absent\n");
                return;
            }
            DynamicQueryBudget queryBudget = budgetOpt.get();
            ListenableFuture<Void> allowedToGrow = queryBudget.whenAllowedToGrow();
            out.append("  dynamicQueryBudget(").append(label).append(") mode=").append(queryBudget.mode())
                    .append(" budget=").append(queryBudget.budgetBytes())
                    .append(" hardCap=").append(queryBudget.hardCapBytes())
                    .append(" used=").append(queryBudget.usedBytes())
                    .append(" reclaimable=").append(queryBudget.reclaimableBytes())
                    .append(" paused=").append(queryBudget.isPaused())
                    .append(" pausedOrOver=").append(queryBudget.isPausedOrOverBudget())
                    .append(" outstandingReclaim=").append(queryBudget.hasOutstandingReclaim())
                    .append(" whenAllowedToGrow=").append(allowedToGrow)
                    .append(" isDone=").append(allowedToGrow.isDone())
                    .append('\n');
        }
        catch (Throwable t) {
            out.append("  queryContext(").append(label).append(")=unavailable (").append(t).append(")\n");
        }
    }

    private static void appendTaskInfo(StringBuilder out, String indent, TaskInfo task)
    {
        TaskStatus status = task.taskStatus();
        TaskStats stats = task.stats();
        out.append(indent).append("task ").append(status.taskId())
                .append(" state=").append(status.state())
                .append(" mem=").append(status.memoryReservation())
                .append(" revocable=").append(status.revocableMemoryReservation())
                .append(" queuedPart=").append(status.queuedPartitionedDrivers())
                .append(" runningPart=").append(status.runningPartitionedDrivers())
                .append(" buffer=").append(task.outputBuffers().state())
                .append(" sentRows=").append(task.outputBuffers().totalRowsSent())
                .append(" bufferedBytes=").append(task.outputBuffers().totalBufferedBytes())
                .append(" bufferedPages=").append(task.outputBuffers().totalBufferedPages())
                .append(" pipelinedBuffers=").append(task.outputBuffers().pipelinedBufferStates())
                .append(" noMoreSplits=").append(task.noMoreSplits())
                .append(" failures=").append(status.failures())
                .append('\n');
        out.append(indent).append("  stats: drivers(total/queued/running/blocked/completed)=")
                .append(stats.totalDrivers()).append('/')
                .append(stats.queuedDrivers()).append('/')
                .append(stats.runningDrivers()).append('/')
                .append(stats.blockedDrivers()).append('/')
                .append(stats.completedDrivers())
                .append(" fullyBlocked=").append(stats.fullyBlocked())
                .append(" blockedReasons=").append(stats.blockedReasons())
                .append(" userMem=").append(stats.userMemoryReservation())
                .append(" peakUserMem=").append(stats.peakUserMemoryReservation())
                .append('\n');
        for (PipelineStats pipeline : stats.pipelines()) {
            out.append(indent).append("  pipeline ").append(pipeline.getPipelineId())
                    .append(" drivers(total/queued/running/blocked/completed)=")
                    .append(pipeline.getTotalDrivers()).append('/')
                    .append(pipeline.getQueuedDrivers()).append('/')
                    .append(pipeline.getRunningDrivers()).append('/')
                    .append(pipeline.getBlockedDrivers()).append('/')
                    .append(pipeline.getCompletedDrivers())
                    .append(" fullyBlocked=").append(pipeline.isFullyBlocked())
                    .append(" blockedReasons=").append(pipeline.getBlockedReasons())
                    .append('\n');
            for (OperatorStats op : pipeline.getOperatorSummaries()) {
                out.append(indent).append("    op ").append(op.getOperatorId()).append(':').append(op.getOperatorType())
                        .append(" in=").append(op.getInputPositions())
                        .append(" out=").append(op.getOutputPositions())
                        .append(" blockedReason=").append(op.getBlockedReason())
                        .append(" blockedWall=").append(op.getBlockedWall())
                        .append(" userMem=").append(op.getUserMemoryReservation());
                if (op.getInfo() != null) {
                    out.append(" info=").append(op.getInfo());
                }
                out.append('\n');
            }
            List<DriverStats> drivers = pipeline.getDrivers();
            for (int i = 0; i < drivers.size(); i++) {
                DriverStats driver = drivers.get(i);
                out.append(indent).append("    driver[").append(i).append(']')
                        .append(" fullyBlocked=").append(driver.isFullyBlocked())
                        .append(" blockedReasons=").append(driver.getBlockedReasons())
                        .append(" userMem=").append(driver.getUserMemoryReservation())
                        .append(" endTime=").append(driver.getEndTime())
                        .append('\n');
                for (OperatorStats op : driver.getOperatorStats()) {
                    if (op.getBlockedReason().isPresent() || op.getInfo() != null) {
                        out.append(indent).append("      op ").append(op.getOperatorId()).append(':').append(op.getOperatorType())
                                .append(" blockedReason=").append(op.getBlockedReason())
                                .append(" userMem=").append(op.getUserMemoryReservation());
                        if (op.getInfo() != null) {
                            out.append(" info=").append(op.getInfo());
                        }
                        out.append('\n');
                    }
                }
            }
        }
    }

    private static void assertOtherAnswer(MaterializedResult result)
    {
        // Every customer with orders, and every order
        assertThat(getOnlyElement(result.getMaterializedRows()).getFields()).containsExactly(99996L, 1500000L);
    }

    private void assertPoolHoldsOnlyPressure()
    {
        assertThat(Maps.filterValues(pool.getQueryMemoryReservations(), bytes -> bytes != 0)).containsOnlyKeys(PRESSURE.queryId());
    }

    private ErrorCode errorCode(QueryId queryId)
    {
        return dispatch().getQueryInfo(queryId).getErrorCode();
    }

    /**
     * What each layer reports for the query.
     *
     * @param poolTasks the pool's reservations for the query's tasks
     * @param poolQuery the pool's reservation for the query
     * @param taskStatus the live task status on the node
     * @param taskStats the live task statistics on the node
     * @param fetchedStatus the task status the coordinator last fetched
     * @param queryStats the query statistics, summed from the task information the coordinator last fetched
     * @param basicUser the user reservation from task status, which resource groups and limits read
     * @param basicTotal the total reservation, user and revocable
     * @param polledNode the query's reservation in the node memory the coordinator last polled
     * @param queryPeak the peak the query reports, sampled from task status
     * @param tasksDone whether every task of the query on the node is done
     * @param blockedReasons why the query's drivers are blocked
     * @param operators the operator types the query's live tasks run
     */
    private record Layers(
            QueryState state,
            boolean finalInfo,
            long poolTasks,
            long poolQuery,
            long taskStatus,
            long taskStats,
            long fetchedStatus,
            long queryStats,
            long basicUser,
            long basicTotal,
            long polledNode,
            long queryPeak,
            boolean tasksDone,
            Set<BlockedReason> blockedReasons,
            Set<String> operators)
    {
        Set<Long> reservations()
        {
            return ImmutableSet.<Long>builder().addAll(poolViews()).addAll(taskViews()).build();
        }

        // What the pool holds, directly and as the coordinator last polled it
        Set<Long> poolViews()
        {
            return ImmutableSet.of(poolTasks, poolQuery, polledNode);
        }

        // What the query's memory contexts report, on the node and through the coordinator
        Set<Long> taskViews()
        {
            return ImmutableSet.of(taskStatus, taskStats, fetchedStatus, queryStats, basicUser, basicTotal);
        }
    }

    private Layers layers(QueryId queryId)
    {
        List<TaskInfo> tasks = coordinator().getTaskManager().getAllTaskInfo().stream()
                .filter(task -> task.taskStatus().taskId().queryId().equals(queryId))
                .toList();
        BasicQueryInfo basic = dispatch().getQueryInfo(queryId);
        Optional<QueryInfo> full = dispatch().getFullQueryInfo(queryId);
        return new Layers(
                basic.getState(),
                full.map(QueryInfo::isFinalQueryInfo).orElse(false),
                pool.getTaskMemoryReservations().entrySet().stream()
                        .filter(entry -> entry.getKey().queryId().equals(queryId))
                        .mapToLong(Map.Entry::getValue)
                        .sum(),
                pool.getQueryMemoryReservations().getOrDefault(queryId, 0L),
                tasks.stream().mapToLong(task -> reserved(task.taskStatus())).sum(),
                tasks.stream().mapToLong(task -> task.stats().userMemoryReservation().toBytes() + task.stats().revocableMemoryReservation().toBytes()).sum(),
                full.map(info -> info.getStages().map(StagesInfo::getStages).orElse(List.of()).stream()
                                .map(StageInfo::tasks)
                                .flatMap(List::stream)
                                .mapToLong(task -> reserved(task.taskStatus()))
                                .sum())
                        .orElse(0L),
                full.map(info -> info.getQueryStats().getUserMemoryReservation().toBytes()).orElse(0L),
                basic.getQueryStats().getUserMemoryReservation().toBytes(),
                basic.getQueryStats().getTotalMemoryReservation().toBytes(),
                coordinator().getClusterMemoryManager().getAllNodesMemoryInfo().values().stream()
                        .flatMap(Optional::stream)
                        .map(MemoryInfo::getPool)
                        .mapToLong(polled -> polled.getQueryMemoryReservations().getOrDefault(queryId, 0L))
                        .sum(),
                full.map(info -> info.getQueryStats().getPeakUserMemoryReservation().toBytes()).orElse(0L),
                tasks.stream().allMatch(task -> task.taskStatus().state().isDone()),
                basic.getQueryStats().getBlockedReasons(),
                tasks.stream()
                        .flatMap(task -> task.stats().pipelines().stream())
                        .flatMap(pipeline -> pipeline.getOperatorSummaries().stream())
                        .map(OperatorStats::getOperatorType)
                        .collect(toImmutableSet()));
    }

    private static long reserved(TaskStatus status)
    {
        return status.memoryReservation().toBytes() + status.revocableMemoryReservation().toBytes();
    }

    private TestingTrinoServer coordinator()
    {
        return queryRunner.getCoordinator();
    }

    private DispatchManager dispatch()
    {
        return coordinator().getDispatchManager();
    }

    private String getResourceFilePath(String fileName)
    {
        return getClass().getClassLoader().getResource(fileName).getPath();
    }
}
