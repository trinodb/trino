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
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.collect.Comparators;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.inject.Inject;
import io.airlift.concurrent.ThreadPoolExecutorMBean;
import io.airlift.log.Logger;
import io.airlift.node.NodeInfo;
import io.airlift.slice.Slice;
import io.airlift.stats.CounterStat;
import io.airlift.stats.GcMonitor;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.trino.FeaturesConfig;
import io.trino.Session;
import io.trino.cache.NonEvictableLoadingCache;
import io.trino.connector.CatalogHandle;
import io.trino.connector.ConnectorServicesProvider;
import io.trino.connector.ConnectorServicesProvider.PrunableState;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.execution.DynamicFiltersCollector.VersionedDynamicFilterDomains;
import io.trino.execution.JoinKeySalting.ExtractedKey;
import io.trino.execution.JoinKeySalting.ExtractionStatus;
import io.trino.execution.JoinKeySalting.InstallationStatus;
import io.trino.execution.StateMachine.StateChangeListener;
import io.trino.execution.buffer.BufferResult;
import io.trino.execution.buffer.ExchangeStreamProducer;
import io.trino.execution.buffer.OutputBufferSpill;
import io.trino.execution.buffer.OutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.SpillableOutputBufferConfig;
import io.trino.execution.executor.RunningSplitInfo;
import io.trino.execution.executor.TaskExecutor;
import io.trino.execution.executor.dedicated.ThreadPerDriverTaskExecutor;
import io.trino.execution.v2.V2LocalExecutionPlanner;
import io.trino.execution.v2.V2LocalExecutionPlanner.Preparation;
import io.trino.execution.v2.V2LocalExecutionPlanner.Prepared;
import io.trino.execution.v2.spill.SpillSegmentStore;
import io.trino.execution.v2.spill.TieredSpillConfig;
import io.trino.memory.LocalMemoryManager;
import io.trino.memory.NodeMemoryConfig;
import io.trino.memory.QueryContext;
import io.trino.metadata.LanguageFunctionProvider;
import io.trino.operator.DriverYieldScanner;
import io.trino.operator.RetryPolicy;
import io.trino.operator.RuntimeConstraintPayloadLoader;
import io.trino.operator.RuntimeConstraintRequest;
import io.trino.operator.scalar.JoniRegexpFunctions;
import io.trino.operator.scalar.JoniRegexpReplaceLambdaFunction;
import io.trino.spi.QueryId;
import io.trino.spi.TrinoException;
import io.trino.spi.UncheckedCloseable;
import io.trino.spi.VersionEmbedder;
import io.trino.spi.catalog.CatalogProperties;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.predicate.Domain;
import io.trino.spiller.LocalSpillManager;
import io.trino.spiller.NodeSpillConfig;
import io.trino.sql.planner.LocalExecutionPlanner;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintContributionBatch;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintUpdateBatch;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.weakref.jmx.Flatten;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.time.Instant;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.LongConsumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static io.airlift.concurrent.Threads.threadsNamed;
import static io.trino.SystemSessionProperties.getQueryMaxMemoryPerNode;
import static io.trino.SystemSessionProperties.getRetryPolicy;
import static io.trino.SystemSessionProperties.resourceOvercommit;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.connector.CatalogHandle.createRootCatalogHandle;
import static io.trino.execution.SqlTask.createSqlTask;
import static io.trino.execution.TaskState.FAILED;
import static io.trino.execution.executor.timesharing.PrioritizedSplitRunner.SPLIT_RUN_QUANTA;
import static io.trino.operator.RetryPolicy.TASK;
import static io.trino.spi.StandardErrorCode.ABANDONED_TASK;
import static io.trino.spi.StandardErrorCode.GENERIC_USER_ERROR;
import static io.trino.spi.StandardErrorCode.SERVER_SHUTTING_DOWN;
import static java.lang.Math.min;
import static java.lang.String.format;
import static java.lang.System.lineSeparator;
import static java.util.Arrays.asList;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.Collectors.joining;

public class SqlTaskManager
        implements UncheckedCloseable
{
    private static final Logger log = Logger.get(SqlTaskManager.class);
    private static final Set<String> JONI_REGEXP_FUNCTION_CLASS_NAMES = ImmutableSet.of(
            JoniRegexpFunctions.class.getName(),
            JoniRegexpReplaceLambdaFunction.class.getName());
    @VisibleForTesting
    static final Predicate<List<StackTraceElement>> STUCK_SPLIT_STACK_TRACE_PREDICATE =
            elements -> elements.stream().anyMatch(stackTraceElement -> JONI_REGEXP_FUNCTION_CLASS_NAMES.contains(stackTraceElement.getClassName()));

    private final VersionEmbedder versionEmbedder;
    private final ConnectorServicesProvider connectorServicesProvider;
    private final ExecutorService taskNotificationExecutor;
    private final ThreadPoolExecutorMBean taskNotificationExecutorMBean;

    private final ScheduledExecutorService taskManagementExecutor;
    private final DriverYieldScanner driverYieldScanner;
    private final ScheduledExecutorService driverTimeoutExecutor;

    private final Duration infoCacheTime;
    private final Duration clientTimeout;

    private final NonEvictableLoadingCache<QueryId, QueryContext> queryContexts;
    private final NonEvictableLoadingCache<TaskId, SqlTask> tasks;
    // tasks of the V2 control plane, which only it creates, so a lookup of an unknown task never creates one here
    private final ConcurrentMap<TaskId, V2WorkerTask> v2Tasks = new ConcurrentHashMap<>();
    private final LanguageFunctionProvider languageFunctionProvider;
    private final LocationFactory locationFactory;
    private final String nodeId;
    private final Tracer tracer;
    private final SqlTaskExecutionFactory sqlTaskExecutionFactory;
    private final DataSize maxBufferSize;
    private final DataSize maxBroadcastBufferSize;
    private final ExchangeManagerRegistry exchangeManagerRegistry;

    private final SqlTaskIoStats cachedStats = new SqlTaskIoStats();
    private final AtomicReference<SqlTaskIoTotals> finishedTaskTotals = new AtomicReference<>(SqlTaskIoTotals.EMPTY);

    private final long queryMaxMemoryPerNode;

    private volatile long activeTasks;
    private final CounterStat createdTasks = new CounterStat();
    private final CounterStat failedTasks = new CounterStat();
    private final Optional<StuckSplitTasksInterrupter> stuckSplitTasksInterrupter;
    private volatile Runnable v2TaskBoundListener = () -> {};

    @Inject
    public SqlTaskManager(
            VersionEmbedder versionEmbedder,
            ConnectorServicesProvider connectorServicesProvider,
            LocalExecutionPlanner planner,
            Optional<V2LocalExecutionPlanner> v2Planner,
            LanguageFunctionProvider languageFunctionProvider,
            LocationFactory locationFactory,
            TaskExecutor taskExecutor,
            NodeInfo nodeInfo,
            LocalMemoryManager localMemoryManager,
            TaskManagementExecutor taskManagementExecutor,
            TaskManagerConfig config,
            NodeMemoryConfig nodeMemoryConfig,
            LocalSpillManager localSpillManager,
            NodeSpillConfig nodeSpillConfig,
            FeaturesConfig featuresConfig,
            TieredSpillConfig tieredSpillConfig,
            SpillableOutputBufferConfig spillableOutputBufferConfig,
            Optional<SpillSegmentStore> spillSegmentStore,
            GcMonitor gcMonitor,
            Tracer tracer,
            ExchangeManagerRegistry exchangeManagerRegistry,
            RuntimeConstraintPayloadLoader runtimeConstraintPayloadLoader)
    {
        this(versionEmbedder,
                connectorServicesProvider,
                planner,
                v2Planner,
                languageFunctionProvider,
                locationFactory,
                taskExecutor,
                nodeInfo,
                localMemoryManager,
                taskManagementExecutor,
                config,
                nodeMemoryConfig,
                localSpillManager,
                nodeSpillConfig,
                !featuresConfig.getSpillerSpillPaths().isEmpty() || tieredSpillConfig.isEnabled(),
                spillableOutputBufferConfig,
                spillSegmentStore,
                gcMonitor,
                tracer,
                exchangeManagerRegistry,
                runtimeConstraintPayloadLoader,
                STUCK_SPLIT_STACK_TRACE_PREDICATE);
    }

    @VisibleForTesting
    public SqlTaskManager(
            VersionEmbedder versionEmbedder,
            ConnectorServicesProvider connectorServicesProvider,
            LocalExecutionPlanner planner,
            Optional<V2LocalExecutionPlanner> v2Planner,
            LanguageFunctionProvider languageFunctionProvider,
            LocationFactory locationFactory,
            TaskExecutor taskExecutor,
            NodeInfo nodeInfo,
            LocalMemoryManager localMemoryManager,
            TaskManagementExecutor taskManagementExecutor,
            TaskManagerConfig config,
            NodeMemoryConfig nodeMemoryConfig,
            LocalSpillManager localSpillManager,
            NodeSpillConfig nodeSpillConfig,
            boolean spillStorageConfigured,
            SpillableOutputBufferConfig spillableOutputBufferConfig,
            Optional<SpillSegmentStore> spillSegmentStore,
            GcMonitor gcMonitor,
            Tracer tracer,
            ExchangeManagerRegistry exchangeManagerRegistry,
            RuntimeConstraintPayloadLoader runtimeConstraintPayloadLoader,
            Predicate<List<StackTraceElement>> stuckSplitStackTracePredicate)
    {
        this.connectorServicesProvider = requireNonNull(connectorServicesProvider, "connectorServicesProvider is null");
        this.languageFunctionProvider = requireNonNull(languageFunctionProvider, "languageFunctionProvider is null");
        this.locationFactory = requireNonNull(locationFactory, "locationFactory is null");
        this.nodeId = requireNonNull(nodeInfo, "nodeInfo is null").getNodeId();
        this.tracer = requireNonNull(tracer, "tracer is null");
        this.exchangeManagerRegistry = requireNonNull(exchangeManagerRegistry, "exchangeManagerRegistry is null");
        requireNonNull(runtimeConstraintPayloadLoader, "runtimeConstraintPayloadLoader is null");
        infoCacheTime = config.getInfoMaxAge();
        clientTimeout = config.getClientTimeout();

        maxBufferSize = config.getSinkMaxBufferSize();
        maxBroadcastBufferSize = config.getSinkMaxBroadcastBufferSize();

        this.versionEmbedder = requireNonNull(versionEmbedder, "versionEmbedder is null");
        taskNotificationExecutor = newFixedThreadPool(config.getTaskNotificationThreads(), threadsNamed("task-notification-%s"));
        taskNotificationExecutorMBean = new ThreadPoolExecutorMBean((ThreadPoolExecutor) taskNotificationExecutor);

        this.taskManagementExecutor = taskManagementExecutor.getExecutor();
        this.driverYieldScanner = new DriverYieldScanner();
        this.driverTimeoutExecutor = newScheduledThreadPool(config.getDriverTimeoutThreads(), threadsNamed("task-driver-timeout-%s"));

        if (v2Planner.isPresent() && !(taskExecutor instanceof ThreadPerDriverTaskExecutor)) {
            log.warn("V2 execution is enabled, but every task runs on the stock engine, because V2 requires the thread-per-driver executor");
        }
        sqlTaskExecutionFactory = new SqlTaskExecutionFactory(
                taskNotificationExecutor,
                taskExecutor,
                planner,
                v2Planner,
                tracer,
                config,
                spillStorageConfigured,
                nodeMemoryConfig,
                () -> v2TaskBoundListener.run());

        // The headroom for spilling is not part of the pool, so a limit for the whole heap available to queries can be larger than the pool
        DataSize maxQueryMemoryPerNode = DataSize.ofBytes(min(nodeMemoryConfig.getMaxQueryMemoryPerNode().toBytes(), localMemoryManager.getMemoryPool().getMaxBytes()));
        DataSize maxQuerySpillPerNode = nodeSpillConfig.getQueryMaxSpillPerNode();

        queryMaxMemoryPerNode = maxQueryMemoryPerNode.toBytes();

        queryContexts = buildNonEvictableCache(CacheBuilder.newBuilder().weakValues(), CacheLoader.from(
                queryId -> createQueryContext(queryId, localMemoryManager, localSpillManager, gcMonitor, maxQueryMemoryPerNode, maxQuerySpillPerNode)));

        Optional<SpillSegmentStore> outputBufferSpillStore = spillSegmentStore.filter(_ -> spillableOutputBufferConfig.isEnabled());
        DataSize targetSegmentSize = spillableOutputBufferConfig.getTargetSegmentSize();
        DataSize maxInFlightSpillSize = spillableOutputBufferConfig.getMaxInFlightSpillSize();

        tasks = buildNonEvictableCache(CacheBuilder.newBuilder(), CacheLoader.from(
                taskId -> {
                    if (v2Tasks.containsKey(taskId)) {
                        // every lookup checks the tasks of the control plane first, so this one either raced the creation or misses that check
                        log.warn("Lookup of task %s, which runs on the V2 control plane, created an empty task", taskId);
                    }
                    createdTasks.update(1);
                    QueryContext queryContext = queryContexts.getUnchecked(taskId.queryId());
                    return createSqlTask(
                            taskId,
                            locationFactory.createLocalTaskLocation(taskId),
                            nodeId,
                            queryContext,
                            tracer,
                            sqlTaskExecutionFactory,
                            taskNotificationExecutor,
                            fragment -> languageFunctionProvider.registerTask(taskId, fragment.getLanguageFunctions()),
                            sqlTask -> {
                                // a stray task for a V2 task id must leave the V2 task's functions registered
                                if (!v2Tasks.containsKey(taskId)) {
                                    languageFunctionProvider.unregisterTask(taskId);
                                }
                                finishedTaskTotals.accumulateAndGet(sqlTask.getIoTotals(), SqlTaskIoTotals::add);
                            },
                            maxBufferSize,
                            maxBroadcastBufferSize,
                            exchangeManagerRegistry,
                            runtimeConstraintPayloadLoader,
                            outputBufferSpillStore.map(store -> new OutputBufferSpill(
                                    store,
                                    bytes -> updateSpill(queryContext, bytes),
                                    queryContext::getDynamicQueryBudget,
                                    queryContext.getMaintenanceHeadroom(),
                                    targetSegmentSize,
                                    maxInFlightSpillSize)),
                            failedTasks);
                }));

        stuckSplitTasksInterrupter = createStuckSplitTasksInterrupter(
                config.isInterruptStuckSplitTasksEnabled(),
                config.getInterruptStuckSplitTasksWarningThreshold(),
                config.getInterruptStuckSplitTasksTimeout(),
                config.getTaskTerminationTimeout(),
                config.getInterruptStuckSplitTasksDetectionInterval(),
                stuckSplitStackTracePredicate,
                taskExecutor);
    }

    private QueryContext createQueryContext(
            QueryId queryId,
            LocalMemoryManager localMemoryManager,
            LocalSpillManager localSpillManager,
            GcMonitor gcMonitor,
            DataSize maxQueryUserMemoryPerNode,
            DataSize maxQuerySpillPerNode)
    {
        return new QueryContext(
                queryId,
                maxQueryUserMemoryPerNode,
                localMemoryManager.getMemoryPool(),
                gcMonitor,
                taskNotificationExecutor,
                driverYieldScanner,
                driverTimeoutExecutor,
                maxQuerySpillPerNode,
                localSpillManager.getSpillSpaceTracker(),
                localMemoryManager.getMaintenanceHeadroom());
    }

    private static void updateSpill(QueryContext queryContext, long bytes)
    {
        if (bytes >= 0) {
            queryContext.reserveSpill(bytes);
        }
        else {
            queryContext.freeSpill(-bytes);
        }
    }

    @PostConstruct
    public void start()
    {
        taskManagementExecutor.scheduleWithFixedDelay(() -> {
            try {
                removeOldTasks();
            }
            catch (Throwable e) {
                log.warn(e, "Error removing old tasks");
            }
            try {
                failAbandonedTasks();
            }
            catch (Throwable e) {
                log.warn(e, "Error canceling abandoned tasks");
            }
        }, 200, 200, TimeUnit.MILLISECONDS);

        taskManagementExecutor.scheduleWithFixedDelay(() -> {
            try {
                updateStats();
            }
            catch (Throwable e) {
                log.warn(e, "Error updating stats");
            }
        }, 0, 1, SECONDS);

        stuckSplitTasksInterrupter.ifPresent(interrupter -> {
            long intervalSeconds = interrupter.getStuckSplitsDetectionInterval().roundTo(SECONDS);
            taskManagementExecutor.scheduleAtFixedRate(() -> {
                try {
                    failStuckSplitTasks();
                }
                catch (Throwable e) {
                    log.warn(e, "Error failing stuck split tasks");
                }
            }, 0, intervalSeconds, SECONDS);
        });

        taskManagementExecutor.scheduleWithFixedDelay(() -> activeTasks = tasks.asMap().values().stream().filter(task -> task.getTaskEndTime() == null).count() +
                v2Tasks.values().stream().filter(task -> task.getTaskEndTime() == null).count(), 0, 1, SECONDS);
    }

    @PreDestroy
    @Override
    public void close()
    {
        boolean taskCanceled = false;
        for (SqlTask task : tasks.asMap().values()) {
            if (task.getTaskState().isDone()) {
                continue;
            }
            task.failed(new TrinoException(SERVER_SHUTTING_DOWN, format("Server is shutting down. Task %s has been canceled", task.getTaskId())));
            taskCanceled = true;
        }
        for (V2WorkerTask task : v2Tasks.values()) {
            if (task.getTaskState().isDone()) {
                continue;
            }
            task.fail(new TrinoException(SERVER_SHUTTING_DOWN, format("Server is shutting down. Task %s has been canceled", task.getTaskId())));
            taskCanceled = true;
        }
        if (taskCanceled) {
            try {
                SECONDS.sleep(5);
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        taskNotificationExecutor.shutdownNow();
        driverYieldScanner.close();
        driverTimeoutExecutor.shutdownNow();
    }

    @Managed
    @Flatten
    public SqlTaskIoStats getIoStats()
    {
        return cachedStats;
    }

    @Managed(description = "Task notification executor")
    @Nested
    public ThreadPoolExecutorMBean getTaskNotificationExecutor()
    {
        return taskNotificationExecutorMBean;
    }

    @Managed(description = "Active tasks count")
    public long getActiveTasksCount()
    {
        return activeTasks;
    }

    @Managed(description = "Tracked tasks count")
    public long getTrackedTasksCount()
    {
        return tasks.size() + v2Tasks.size();
    }

    @Managed(description = "Created tasks counter")
    @Nested
    public CounterStat getCreatedTasks()
    {
        return createdTasks;
    }

    @Managed(description = "Failed tasks counter")
    @Nested
    public CounterStat getFailedTasks()
    {
        return failedTasks;
    }

    public List<SqlTask> getAllTasks()
    {
        return ImmutableList.copyOf(tasks.asMap().values());
    }

    /**
     * The tasks of the V2 control plane, which {@link #getAllTasks} does not include.
     */
    public List<V2WorkerTask> getAllV2Tasks()
    {
        return ImmutableList.copyOf(v2Tasks.values());
    }

    void setV2TaskBoundListener(Runnable listener)
    {
        this.v2TaskBoundListener = requireNonNull(listener, "listener is null");
    }

    public List<TaskInfo> getAllTaskInfo()
    {
        return getAllTaskInfo(false);
    }

    /**
     * Gets all of the currently tracked tasks.  This will included
     * uninitialized, running, and completed tasks.
     */
    public List<TaskInfo> getAllTaskInfo(boolean summarize)
    {
        return ImmutableList.<TaskInfo>builder()
                .addAll(tasks.asMap().values().stream()
                        .map(task -> task.getTaskInfo(summarize))
                        .iterator())
                .addAll(v2Tasks.values().stream()
                        .map(task -> task.getTaskInfo(summarize))
                        .iterator())
                .build();
    }

    public TaskInfo getTaskInfo(TaskId taskId)
    {
        return getTaskInfo(taskId, false);
    }

    /**
     * Gets the info for the specified task.  If the task has not been created
     * yet, an uninitialized task is created and the info is returned.
     * <p>
     * NOTE: this design assumes that only tasks that will eventually exist are
     * queried.
     */
    public TaskInfo getTaskInfo(TaskId taskId, boolean summarize)
    {
        requireNonNull(taskId, "taskId is null");
        V2WorkerTask v2Task = v2Tasks.get(taskId);
        if (v2Task != null) {
            return v2Task.getTaskInfo(summarize);
        }

        SqlTask sqlTask = tasks.getUnchecked(taskId);
        sqlTask.recordHeartbeat();
        return sqlTask.getTaskInfo(summarize);
    }

    /**
     * Gets the status for the specified task.
     */
    public TaskStatus getTaskStatus(TaskId taskId)
    {
        requireNonNull(taskId, "taskId is null");
        V2WorkerTask v2Task = v2Tasks.get(taskId);
        if (v2Task != null) {
            return v2Task.getTaskStatus();
        }

        SqlTask sqlTask = tasks.getUnchecked(taskId);
        sqlTask.recordHeartbeat();
        return sqlTask.getTaskStatus();
    }

    public ListenableFuture<TaskInfo> getTaskInfo(TaskId taskId, long currentVersion)
    {
        return getTaskInfo(taskId, currentVersion, false);
    }

    /**
     * Gets future info for the task after the state changes from
     * {@code current state}. If the task has not been created yet, an
     * uninitialized task is created and the future is returned.  If the task
     * is already in a final state, the info is returned immediately.
     * <p>
     * NOTE: this design assumes that only tasks that will eventually exist are
     * queried.
     */
    public ListenableFuture<TaskInfo> getTaskInfo(TaskId taskId, long currentVersion, boolean summarize)
    {
        requireNonNull(taskId, "taskId is null");
        V2WorkerTask v2Task = v2Tasks.get(taskId);
        if (v2Task != null) {
            // the control plane pushes the changes of its tasks, so nobody waits for them here
            return immediateFuture(v2Task.getTaskInfo(summarize));
        }

        SqlTask sqlTask = tasks.getUnchecked(taskId);
        sqlTask.recordHeartbeat();
        return sqlTask.getTaskInfo(currentVersion, summarize);
    }

    /**
     * Gets future status for the task after the state changes from
     * {@code current state}. If the task has not been created yet, an
     * uninitialized task is created and the future is returned.  If the task
     * is already in a final state, the status is returned immediately.
     * <p>
     * NOTE: this design assumes that only tasks that will eventually exist are
     * queried.
     */
    public ListenableFuture<TaskStatus> getTaskStatus(TaskId taskId, long currentVersion)
    {
        requireNonNull(taskId, "taskId is null");
        V2WorkerTask v2Task = v2Tasks.get(taskId);
        if (v2Task != null) {
            return immediateFuture(v2Task.getTaskStatus());
        }

        SqlTask sqlTask = tasks.getUnchecked(taskId);
        sqlTask.recordHeartbeat();
        return sqlTask.getTaskStatus(currentVersion);
    }

    public VersionedDynamicFilterDomains acknowledgeAndGetNewDynamicFilterDomains(TaskId taskId, long currentDynamicFiltersVersion)
    {
        requireNonNull(taskId, "taskId is null");
        V2WorkerTask v2Task = v2Tasks.get(taskId);
        if (v2Task != null) {
            return v2Task.acknowledgeAndGetNewDynamicFilterDomains(currentDynamicFiltersVersion);
        }

        SqlTask sqlTask = tasks.getUnchecked(taskId);
        sqlTask.recordHeartbeat();
        return sqlTask.acknowledgeAndGetNewDynamicFilterDomains(currentDynamicFiltersVersion);
    }

    public RuntimeConstraintContributionBatch acknowledgeAndGetRuntimeConstraintContributions(TaskId taskId, long currentRuntimeConstraintSequence)
    {
        requireNonNull(taskId, "taskId is null");
        if (v2Tasks.containsKey(taskId)) {
            // a task of the control plane exchanges no runtime constraints
            return RuntimeConstraintContributionBatch.empty(0);
        }

        SqlTask sqlTask = tasks.getUnchecked(taskId);
        sqlTask.recordHeartbeat();
        return sqlTask.acknowledgeAndGetRuntimeConstraintContributions(currentRuntimeConstraintSequence);
    }

    public void pruneCatalogs(Set<CatalogHandle> activeCatalogs)
    {
        Set<CatalogHandle> catalogsInUse = new HashSet<>(activeCatalogs);
        PrunableState prunableState = connectorServicesProvider.getPrunableState();
        for (SqlTask task : tasks.asMap().values()) {
            // add all catalogs being used by a non-done task
            if (!task.getTaskState().isDone()) {
                catalogsInUse.addAll(task.getCatalogs().orElse(ImmutableSet.of()));
            }
        }
        for (V2WorkerTask task : v2Tasks.values()) {
            if (!task.getTaskState().isDone()) {
                catalogsInUse.addAll(task.getCatalogs());
            }
        }
        connectorServicesProvider.pruneCatalogs(prunableState, catalogsInUse);
    }

    /**
     * Updates the splitAssignments and output buffers of a task. The first update of a task carries
     * its initialization, which creates the task. An update without it fails a task that was not created.
     */
    public TaskInfo updateTask(
            Optional<TaskInitialization> initialization,
            TaskId taskId,
            List<SplitAssignment> splitAssignments,
            Optional<OutputBuffers> outputBuffers,
            Map<DynamicFilterId, Domain> dynamicFilterDomains,
            Optional<SaltedKeys> saltedKeys,
            boolean speculative,
            List<RuntimeConstraintRequest> runtimeConstraintWiringRequests,
            Optional<RuntimeConstraintUpdateBatch> runtimeConstraintUpdates,
            long runtimeConstraintContributionAcknowledgement,
            boolean summarize)
    {
        try {
            return versionEmbedder.embedVersion(() -> doUpdateTask(initialization, taskId, splitAssignments, outputBuffers, dynamicFilterDomains, saltedKeys, speculative, runtimeConstraintWiringRequests, runtimeConstraintUpdates, runtimeConstraintContributionAcknowledgement, summarize)).call();
        }
        catch (Exception e) {
            throwIfUnchecked(e);
            // impossible, doUpdateTask does not throw checked exceptions
            throw new RuntimeException(e);
        }
    }

    private TaskInfo doUpdateTask(
            Optional<TaskInitialization> initialization,
            TaskId taskId,
            List<SplitAssignment> splitAssignments,
            Optional<OutputBuffers> outputBuffers,
            Map<DynamicFilterId, Domain> dynamicFilterDomains,
            Optional<SaltedKeys> saltedKeys,
            boolean speculative,
            List<RuntimeConstraintRequest> runtimeConstraintWiringRequests,
            Optional<RuntimeConstraintUpdateBatch> runtimeConstraintUpdates,
            long runtimeConstraintContributionAcknowledgement,
            boolean summarize)
    {
        requireNonNull(initialization, "initialization is null");
        requireNonNull(taskId, "taskId is null");
        requireNonNull(splitAssignments, "splitAssignments is null");
        requireNonNull(outputBuffers, "outputBuffers is null");
        requireNonNull(saltedKeys, "saltedKeys is null");

        checkState(!v2Tasks.containsKey(taskId), "Task %s runs on the V2 control plane", taskId);
        SqlTask sqlTask = tasks.getUnchecked(taskId);
        initialization.ifPresent(initial -> initializeMemoryLimits(initial.session(), sqlTask.getQueryContext()));

        initialization.map(initial -> initial.fragment().getActiveCatalogs())
                .ifPresent(activeCatalogs -> {
                    Set<CatalogHandle> catalogHandles = catalogHandles(activeCatalogs);
                    sqlTask.setCatalogs(catalogHandles);
                    if (!sqlTask.catalogsLoaded()) {
                        connectorServicesProvider.ensureCatalogsLoaded(activeCatalogs);
                        sqlTask.setCatalogsLoaded();
                    }
                });

        sqlTask.recordHeartbeat();
        return sqlTask.updateTask(initialization, splitAssignments, outputBuffers, dynamicFilterDomains, saltedKeys, speculative, runtimeConstraintWiringRequests, runtimeConstraintUpdates, runtimeConstraintContributionAcknowledgement, summarize);
    }

    private void initializeMemoryLimits(Session session, QueryContext queryContext)
    {
        if (queryContext.isMemoryLimitsInitialized()) {
            return;
        }
        RetryPolicy retryPolicy = getRetryPolicy(session);
        if (retryPolicy == TASK) {
            // Memory limit for fault tolerant queries should only be enforced by the MemoryPool.
            // LowMemoryKiller is responsible for freeing up the MemoryPool if necessary.
            queryContext.initializeMemoryLimits(false, /* unlimited */ Long.MAX_VALUE);
        }
        else {
            long sessionQueryMaxMemoryPerNode = getQueryMaxMemoryPerNode(session).toBytes();

            // Session properties are only allowed to decrease memory limits, not increase them
            queryContext.initializeMemoryLimits(
                    resourceOvercommit(session),
                    min(sessionQueryMaxMemoryPerNode, queryMaxMemoryPerNode));
        }
    }

    private static Set<CatalogHandle> catalogHandles(List<CatalogProperties> activeCatalogs)
    {
        return activeCatalogs.stream()
                .map(catalogProperties -> createRootCatalogHandle(catalogProperties.name(), catalogProperties.version()))
                .collect(toImmutableSet());
    }

    /**
     * Prepares a fragment of the V2 control plane to run on this worker, or tells why it cannot.
     */
    public Preparation prepareV2Task(Session session, PlanFragment fragment)
    {
        return sqlTaskExecutionFactory.preparation(session, fragment);
    }

    /**
     * Creates and starts a task of the V2 control plane. The task charges the memory pool of the node through
     * the query context it shares with the other tasks of its query on this node, V1 tasks included.
     */
    public V2WorkerTask createV2Task(
            Session session,
            TaskId taskId,
            Span stageSpan,
            PlanFragment fragment,
            Prepared prepared,
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
            List<SplitAssignment> splitAssignments,
            OutputBuffers outputBuffers,
            Map<DynamicFilterId, Domain> dynamicFilterDomains,
            V2WorkerTask.Listener listener)
    {
        requireNonNull(session, "session is null");
        requireNonNull(taskId, "taskId is null");
        requireNonNull(fragment, "fragment is null");
        requireNonNull(prepared, "prepared is null");
        requireNonNull(listener, "listener is null");
        try {
            return versionEmbedder.embedVersion(() -> doCreateV2Task(session, taskId, stageSpan, fragment, prepared, tableCredentials, splitAssignments, outputBuffers, dynamicFilterDomains, listener)).call();
        }
        catch (Exception e) {
            throwIfUnchecked(e);
            // impossible, doCreateV2Task does not throw checked exceptions
            throw new RuntimeException(e);
        }
    }

    private V2WorkerTask doCreateV2Task(
            Session session,
            TaskId taskId,
            Span stageSpan,
            PlanFragment fragment,
            Prepared prepared,
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
            List<SplitAssignment> splitAssignments,
            OutputBuffers outputBuffers,
            Map<DynamicFilterId, Domain> dynamicFilterDomains,
            V2WorkerTask.Listener listener)
    {
        // an empty task that a lookup created before this one does no harm, since every lookup finds this one first
        QueryContext queryContext = queryContexts.getUnchecked(taskId.queryId());
        initializeMemoryLimits(session, queryContext);

        V2WorkerTask task = V2WorkerTask.create(
                taskId,
                locationFactory.createLocalTaskLocation(taskId),
                nodeId,
                queryContext,
                tracer,
                sqlTaskExecutionFactory,
                taskNotificationExecutor,
                maxBufferSize,
                maxBroadcastBufferSize,
                exchangeManagerRegistry,
                catalogHandles(fragment.getActiveCatalogs()),
                listener,
                done -> {
                    languageFunctionProvider.unregisterTask(taskId);
                    finishedTaskTotals.accumulateAndGet(done.getIoTotals(), SqlTaskIoTotals::add);
                    if (done.getTaskState() == FAILED) {
                        failedTasks.update(1);
                    }
                });
        // as with the other tasks, the catalogs of the task are published before they load, so a prune in between keeps them
        checkState(v2Tasks.putIfAbsent(taskId, task) == null, "Task %s already exists", taskId);
        createdTasks.update(1);
        try {
            connectorServicesProvider.ensureCatalogsLoaded(fragment.getActiveCatalogs());
            task.start(
                    session,
                    stageSpan,
                    prepared,
                    tableCredentials,
                    splitAssignments,
                    outputBuffers,
                    dynamicFilterDomains,
                    () -> languageFunctionProvider.registerTask(taskId, fragment.getLanguageFunctions()));
        }
        catch (Throwable t) {
            // the task is registered, so it reports the failure rather than leave a task nobody controls
            task.fail(t);
        }
        return task;
    }

    /**
     * Gets results from a task either immediately or in the future.  If the
     * task or buffer has not been created yet, an uninitialized task is
     * created and a future is returned.
     * <p>
     * NOTE: this design assumes that only tasks and buffers that will
     * eventually exist are queried.
     */
    public SqlTaskWithResults getTaskResults(TaskId taskId, PipelinedOutputBuffers.OutputBufferId bufferId, long startingSequenceId, DataSize maxSize)
    {
        requireNonNull(taskId, "taskId is null");
        requireNonNull(bufferId, "bufferId is null");
        checkArgument(startingSequenceId >= 0, "startingSequenceId is negative");
        requireNonNull(maxSize, "maxSize is null");

        V2WorkerTask v2Task = v2Tasks.get(taskId);
        if (v2Task != null) {
            return new SqlTaskWithResults(v2Task.getTaskInstanceId(), v2Task::getTaskState, v2Task.getTaskResults(bufferId, startingSequenceId, maxSize));
        }
        SqlTask task = tasks.getUnchecked(taskId);
        return new SqlTaskWithResults(task.getTaskInstanceId(), task::getTaskState, task.getTaskResults(bufferId, startingSequenceId, maxSize));
    }

    /**
     * Gets a task output buffer for an exchange stream. If the task or buffer has not been created
     * yet, an uninitialized task is created, like for {@link #getTaskResults}.
     */
    public SqlTaskOutput getTaskOutputForStream(TaskId taskId, PipelinedOutputBuffers.OutputBufferId bufferId)
    {
        requireNonNull(taskId, "taskId is null");
        requireNonNull(bufferId, "bufferId is null");

        V2WorkerTask v2Task = v2Tasks.get(taskId);
        if (v2Task != null) {
            return new SqlTaskOutput(v2Task, bufferId);
        }
        return new SqlTaskOutput(tasks.getUnchecked(taskId), bufferId);
    }

    /**
     * Acknowledges previously received results.
     */
    public void acknowledgeTaskResults(TaskId taskId, PipelinedOutputBuffers.OutputBufferId bufferId, long sequenceId)
    {
        requireNonNull(taskId, "taskId is null");
        requireNonNull(bufferId, "bufferId is null");
        checkArgument(sequenceId >= 0, "sequenceId is negative");

        V2WorkerTask v2Task = v2Tasks.get(taskId);
        if (v2Task != null) {
            v2Task.acknowledgeTaskResults(bufferId, sequenceId);
            return;
        }
        tasks.getUnchecked(taskId).acknowledgeTaskResults(bufferId, sequenceId);
    }

    /**
     * Aborts a result buffer for a task.  If the task or buffer has not been
     * created yet, an uninitialized task is created and a the buffer is
     * aborted.
     * <p>
     * NOTE: this design assumes that only tasks and buffers that will
     * eventually exist are queried.
     */
    public void destroyTaskResults(TaskId taskId, PipelinedOutputBuffers.OutputBufferId bufferId)
    {
        requireNonNull(taskId, "taskId is null");
        requireNonNull(bufferId, "bufferId is null");

        V2WorkerTask v2Task = v2Tasks.get(taskId);
        if (v2Task != null) {
            v2Task.destroyTaskResults(bufferId);
            return;
        }
        tasks.getUnchecked(taskId).destroyTaskResults(bufferId);
    }

    public TaskInfo cancelTask(TaskId taskId)
    {
        return cancelTask(taskId, false);
    }

    /**
     * Cancels a task.  If the task does not already exist, it is created and then
     * canceled.
     */
    public TaskInfo cancelTask(TaskId taskId, boolean summarize)
    {
        requireNonNull(taskId, "taskId is null");

        V2WorkerTask v2Task = v2Tasks.get(taskId);
        if (v2Task != null) {
            v2Task.cancel();
            return v2Task.getTaskInfo(summarize);
        }
        return tasks.getUnchecked(taskId).cancel(summarize);
    }

    public TaskInfo abortTask(TaskId taskId)
    {
        return abortTask(taskId, false);
    }

    /**
     * Aborts a task.  If the task does not already exist, it is created and then
     * aborted.
     */
    public TaskInfo abortTask(TaskId taskId, boolean summarize)
    {
        requireNonNull(taskId, "taskId is null");

        V2WorkerTask v2Task = v2Tasks.get(taskId);
        if (v2Task != null) {
            v2Task.abort();
            return v2Task.getTaskInfo(summarize);
        }
        return tasks.getUnchecked(taskId).abort(summarize);
    }

    public TaskInfo failTask(TaskId taskId, Throwable failure)
    {
        return failTask(taskId, failure, false);
    }

    /**
     * Fail a task.  If the task does not already exist, it is created and then
     * failed.
     */
    public TaskInfo failTask(TaskId taskId, Throwable failure, boolean summarize)
    {
        requireNonNull(taskId, "taskId is null");
        requireNonNull(failure, "failure is null");

        V2WorkerTask v2Task = v2Tasks.get(taskId);
        if (v2Task != null) {
            v2Task.fail(failure);
            return v2Task.getTaskInfo(summarize);
        }
        return tasks.getUnchecked(taskId).failed(failure, summarize);
    }

    @VisibleForTesting
    void removeOldTasks()
    {
        Instant oldestAllowedTask = Instant.now().minusMillis(infoCacheTime.toMillis());
        tasks.asMap().values()
                .forEach(sqlTask -> {
                    TaskId taskId = sqlTask.getTaskId();
                    try {
                        Instant endTime = sqlTask.getTaskEndTime();
                        if (endTime != null && endTime.isBefore(oldestAllowedTask)) {
                            sqlTask.destroy();
                            // The removal here is concurrency safe with respect to any concurrent loads: the cache has no expiration,
                            // the taskId is in the cache, so there mustn't be an ongoing load.
                            tasks.unsafeInvalidate(taskId);
                        }
                    }
                    catch (RuntimeException e) {
                        log.warn(e, "Error while inspecting age of complete task %s", taskId);
                    }
                });
        // a late results request for a removed task would create an empty V1 task, so the task stays as long as a V1 one
        v2Tasks.values().removeIf(task -> {
            Instant endTime = task.getTaskEndTime();
            return endTime != null && endTime.isBefore(oldestAllowedTask);
        });
    }

    @VisibleForTesting
    void failAbandonedTasks()
    {
        Instant now = Instant.now();
        Instant oldestAllowedHeartbeat = now.minusMillis(clientTimeout.toMillis());
        for (SqlTask sqlTask : tasks.asMap().values()) {
            TaskId taskId = sqlTask.getTaskId();
            try {
                TaskState taskState = sqlTask.getTaskState();
                if (taskState.isTerminatingOrDone()) {
                    continue;
                }
                Instant lastHeartbeat = sqlTask.lastHeartbeat();
                if (lastHeartbeat != null && lastHeartbeat.isBefore(oldestAllowedHeartbeat)) {
                    log.info("Failing abandoned task %s", taskId);
                    sqlTask.failed(new TrinoException(ABANDONED_TASK, format("Task %s has had no coordinator heartbeat since %s: currentTime %s", taskId, lastHeartbeat, now)));
                }
            }
            catch (RuntimeException e) {
                log.warn(e, "Error while inspecting age of task %s", taskId);
            }
        }
        for (V2WorkerTask task : v2Tasks.values()) {
            if (task.getTaskState().isTerminatingOrDone()) {
                continue;
            }
            Instant lastHeartbeat = task.lastHeartbeat();
            if (lastHeartbeat.isBefore(oldestAllowedHeartbeat)) {
                log.info("Failing abandoned task %s", task.getTaskId());
                task.fail(new TrinoException(ABANDONED_TASK, format("Task %s has had no coordinator heartbeat since %s: currentTime %s", task.getTaskId(), lastHeartbeat, now)));
            }
        }
    }

    //
    // Jmxutils only calls nested getters once, so we are forced to maintain a single
    // instance and periodically recalculate the stats.
    //
    private void updateStats()
    {
        SqlTaskIoTotals finishedTotals = finishedTaskTotals.get();

        // there is a race here between task completion, which adds totals to
        // finishedTaskTotals, and getting the totals from the task.  Since we have
        // already read the finished totals, we could miss the totals from this task
        // which would result in an under-count, but we will not get an over-count.
        SqlTaskIoTotals totals = tasks.asMap().values().stream()
                .filter(task -> !task.getTaskState().isDone())
                .map(SqlTask::getIoTotals)
                .reduce(finishedTotals, SqlTaskIoTotals::add);
        totals = v2Tasks.values().stream()
                .filter(task -> !task.getTaskState().isDone())
                .map(V2WorkerTask::getIoTotals)
                .reduce(totals, SqlTaskIoTotals::add);

        cachedStats.update(totals);
    }

    /**
     * Adds a state change listener to the specified task.
     * Listener is always notified asynchronously using a dedicated notification thread pool so, care should
     * be taken to avoid leaking {@code this} when adding a listener in a constructor. Additionally, it is
     * possible notifications are observed out of order due to the asynchronous execution.
     */
    public void addStateChangeListener(TaskId taskId, StateChangeListener<TaskState> stateChangeListener)
    {
        requireNonNull(taskId, "taskId is null");
        V2WorkerTask v2Task = v2Tasks.get(taskId);
        if (v2Task != null) {
            v2Task.addStateChangeListener(stateChangeListener);
            return;
        }
        tasks.getUnchecked(taskId).addStateChangeListener(stateChangeListener);
    }

    /**
     * Add a listener that notifies about failures of any source tasks for a given task
     */
    public void addSourceTaskFailureListener(TaskId taskId, TaskFailureListener listener)
    {
        checkState(!v2Tasks.containsKey(taskId), "Task %s runs on the V2 control plane", taskId);
        tasks.getUnchecked(taskId).addSourceTaskFailureListener(listener);
    }

    /**
     * Gets the build rows of a key from a join of a task. Unlike other requests, this never creates the task.
     */
    public ListenableFuture<ExtractedKey> extractJoinKey(TaskId taskId, PlanNodeId joinId, Slice key, List<Integer> keyOrder, long maxBytes)
    {
        try {
            if (!isPlannedOrDone(taskId)) {
                return immediateFuture(ExtractedKey.withoutRows(ExtractionStatus.NOT_READY));
            }
            return findJoinKeySalting(taskId, joinId)
                    .map(salting -> salting.extractKey(key, keyOrder, maxBytes))
                    .orElseGet(() -> immediateFuture(ExtractedKey.withoutRows(ExtractionStatus.UNAVAILABLE)));
        }
        catch (RuntimeException e) {
            // Salting is optional. The query is right without it.
            log.warn(e, "Failed to extract a key from join %s of task %s", joinId, taskId);
            return immediateFuture(ExtractedKey.withoutRows(ExtractionStatus.UNAVAILABLE));
        }
    }

    /**
     * Installs the build rows of a key in a join of a task. Unlike other requests, this never creates the task.
     */
    public InstallationStatus installJoinKey(TaskId taskId, PlanNodeId joinId, Slice rows)
    {
        try {
            if (!isPlannedOrDone(taskId)) {
                return InstallationStatus.NOT_READY;
            }
            return findJoinKeySalting(taskId, joinId)
                    .map(salting -> salting.installKey(rows))
                    .orElse(InstallationStatus.REFUSED);
        }
        catch (RuntimeException e) {
            // Salting is optional. The query is right without it.
            log.warn(e, "Failed to install a key in join %s of task %s", joinId, taskId);
            return InstallationStatus.REFUSED;
        }
    }

    // A task registers its joins while it is planned. A task that is not known here may still be created.
    private boolean isPlannedOrDone(TaskId taskId)
    {
        if (v2Tasks.containsKey(taskId)) {
            // The V2 control plane salts no keys, so its tasks never answer a request for one
            return true;
        }
        SqlTask task = tasks.getIfPresent(taskId);
        return task != null && (task.getTaskContext().isPresent() || task.getTaskState().isTerminatingOrDone());
    }

    private Optional<JoinKeySalting> findJoinKeySalting(TaskId taskId, PlanNodeId joinId)
    {
        SqlTask task = tasks.getIfPresent(taskId);
        if (task == null) {
            return Optional.empty();
        }
        task.recordHeartbeat();
        return task.getTaskContext().flatMap(context -> context.getJoinKeySalting(joinId));
    }

    /**
     * Return the trace token of a task that already exists
     */
    public Optional<String> getExistingTaskTraceToken(TaskId taskId)
    {
        V2WorkerTask v2Task = v2Tasks.get(taskId);
        if (v2Task != null) {
            return v2Task.getTraceToken();
        }

        SqlTask task = tasks.getIfPresent(taskId);
        if (task == null) {
            return Optional.empty();
        }
        return task.getTraceToken();
    }

    /**
     * Return trace token for a given task (see Session#traceToken)
     */
    public Optional<String> getTraceToken(TaskId taskId)
    {
        V2WorkerTask v2Task = v2Tasks.get(taskId);
        if (v2Task != null) {
            return v2Task.getTraceToken();
        }
        return tasks.getUnchecked(taskId).getTraceToken();
    }

    @VisibleForTesting
    public QueryContext getQueryContext(QueryId queryId)
    {
        return queryContexts.getUnchecked(queryId);
    }

    @VisibleForTesting
    public void failStuckSplitTasks()
    {
        stuckSplitTasksInterrupter.ifPresent(StuckSplitTasksInterrupter::failStuckSplitTasks);
    }

    private Optional<StuckSplitTasksInterrupter> createStuckSplitTasksInterrupter(
            boolean enableInterruptStuckSplitTasks,
            Duration stuckSplitsWarningThreshold,
            Duration interruptStuckSplitTasksTimeout,
            Duration taskTerminationTimeout,
            Duration stuckSplitsDetectionInterval,
            Predicate<List<StackTraceElement>> stuckSplitStackTracePredicate,
            TaskExecutor taskExecutor)
    {
        if (!enableInterruptStuckSplitTasks) {
            return Optional.empty();
        }
        return Optional.of(
                new StuckSplitTasksInterrupter(
                        stuckSplitsWarningThreshold,
                        interruptStuckSplitTasksTimeout,
                        taskTerminationTimeout,
                        stuckSplitsDetectionInterval,
                        stuckSplitStackTracePredicate,
                        taskExecutor));
    }

    /**
     * Periodically inspects active splits across the configured {@link TaskExecutor} every {@link StuckSplitTasksInterrupter#stuckSplitsDetectionInterval}:
     * <ul>
     * <li>Logs a warning with the thread stack trace once continuous split processing exceeds {@link StuckSplitTasksInterrupter#stuckSplitsWarningThreshold}.</li>
     * <li>Fails running tasks whose split processing exceeds {@link StuckSplitTasksInterrupter#interruptStuckSplitTasksTimeout} and whose stack trace matches
     * {@link StuckSplitTasksInterrupter#stuckSplitStackTracePredicate}.</li>
     * <li>Re-interrupts splits of already-terminating tasks ({@code CANCELING}, {@code ABORTING}, {@code FAILING}) whose continuous processing exceeds
     * {@code min(taskTerminationTimeout, interruptStuckSplitTasksTimeout)} via {@link RunningSplitInfo#reinterruptSplit()}, regardless of stack trace.</li>
     * </ul>
     * <p>
     * There is a potential race condition for this {@link StuckSplitTasksInterrupter} class. The problematic flow is that we may
     * kill a task that is long-running, but not really stuck on the code that matches {@link StuckSplitTasksInterrupter#stuckSplitStackTracePredicate} (e.g. JONI code).
     * Consider the following example:
     * <ol>
     * <li>We find long-running splits; we get A, B, C.</li>
     * <li>None of those is actually running JONI code.</li>
     * <li>just before when we investigate stack trace for A, the underlying thread already switched to some other unrelated split D; and D is actually running JONI</li>
     * <li>we get the stacktrace for what we believe is A, but it is for D, and we decide we should kill the task that A belongs to</li>
     * <li>(clash!!!) wrong decision is made</li>
     * </ol>
     * A proposed fix and more details of this issue are at: <a href="https://github.com/trinodb/trino/pull/13272">pull/13272</a>.
     * We decided not to fix the race condition due to
     * <ol>
     * <li>its extremely low chance of occurring</li>
     * <li>potential low impact if it indeed happened</li>
     * <li>extra synchronization complexity the patch would add</li>
     * </ol>
     */
    private class StuckSplitTasksInterrupter
    {
        private final Duration stuckSplitsWarningThreshold;
        private final Duration interruptStuckSplitTasksTimeout;
        private final Duration terminatingSplitInterruptTimeout;
        private final Duration stuckSplitsDetectionInterval;
        private final Predicate<List<StackTraceElement>> stuckSplitStackTracePredicate;
        private final TaskExecutor taskExecutor;

        public StuckSplitTasksInterrupter(
                Duration stuckSplitsWarningThreshold,
                Duration interruptStuckSplitTasksTimeout,
                Duration taskTerminationTimeout,
                Duration stuckSplitDetectionInterval,
                Predicate<List<StackTraceElement>> stuckSplitStackTracePredicate,
                TaskExecutor taskExecutor)
        {
            requireNonNull(stuckSplitsWarningThreshold, "stuckSplitsWarningThreshold is null");
            requireNonNull(interruptStuckSplitTasksTimeout, "interruptStuckSplitTasksTimeout is null");
            requireNonNull(taskTerminationTimeout, "taskTerminationTimeout is null");
            checkArgument(interruptStuckSplitTasksTimeout.compareTo(SPLIT_RUN_QUANTA) >= 0, "interruptStuckSplitTasksTimeout must be at least %s", SPLIT_RUN_QUANTA);
            checkArgument(stuckSplitsWarningThreshold.compareTo(interruptStuckSplitTasksTimeout) <= 0, "interruptStuckSplitTasksTimeout cannot be less than stuckSplitsWarningThreshold");

            this.stuckSplitsWarningThreshold = stuckSplitsWarningThreshold;
            this.interruptStuckSplitTasksTimeout = interruptStuckSplitTasksTimeout;
            this.terminatingSplitInterruptTimeout = Comparators.min(taskTerminationTimeout, interruptStuckSplitTasksTimeout);
            this.stuckSplitsDetectionInterval = requireNonNull(stuckSplitDetectionInterval, "stuckSplitsDetectionInterval is null");
            this.stuckSplitStackTracePredicate = requireNonNull(stuckSplitStackTracePredicate, "stuckSplitStackTracePredicate is null");
            this.taskExecutor = requireNonNull(taskExecutor, "taskExecutor is null");
        }

        public Duration getStuckSplitsDetectionInterval()
        {
            return stuckSplitsDetectionInterval;
        }

        private void failStuckSplitTasks()
        {
            taskExecutor.getStuckSplitTaskIds(
                    stuckSplitsWarningThreshold,
                    (RunningSplitInfo splitInfo) -> {
                        if (!splitInfo.isPrinted()) {
                            List<StackTraceElement> stackTraceElements = asList(splitInfo.getThread().getStackTrace());
                            splitInfo.setPrinted();
                            log.warn("%s is long running with stackTrace:\n%s", splitInfo.getSplitInfo(), stackTraceElements.stream().map(Object::toString).collect(joining(lineSeparator())));
                        }
                        return false;
                    });

            Set<RunningSplitInfo> splitsToReinterrupt = new LinkedHashSet<>();

            taskExecutor.getStuckSplitTaskIds(
                    terminatingSplitInterruptTimeout,
                    (RunningSplitInfo splitInfo) -> {
                        SqlTask task = tasks.asMap().get(splitInfo.getTaskId());
                        if (task != null && task.getTaskState().isTerminating()) {
                            splitsToReinterrupt.add(splitInfo);
                        }
                        return false;
                    });

            Set<TaskId> stuckSplitTaskIds = taskExecutor.getStuckSplitTaskIds(
                    interruptStuckSplitTasksTimeout,
                    (RunningSplitInfo splitInfo) -> {
                        List<StackTraceElement> stackTraceElements = asList(splitInfo.getThread().getStackTrace());
                        if (!splitInfo.isPrinted()) {
                            splitInfo.setPrinted();
                            log.warn("%s is long running with stackTrace:\n%s", splitInfo.getSplitInfo(), stackTraceElements.stream().map(Object::toString).collect(joining(lineSeparator())));
                        }

                        if (!stuckSplitStackTracePredicate.test(stackTraceElements)) {
                            return false;
                        }

                        SqlTask task = tasks.asMap().get(splitInfo.getTaskId());
                        if (task != null && task.getTaskState().isTerminating()) {
                            splitsToReinterrupt.add(splitInfo);
                            return false;
                        }
                        return task == null || !task.getTaskState().isDone();
                    });

            for (TaskId stuckSplitTaskId : stuckSplitTaskIds) {
                failTask(stuckSplitTaskId, new TrinoException(GENERIC_USER_ERROR, format("Task %s is failed, due to containing long running stuck splits.", stuckSplitTaskId)));
            }

            for (RunningSplitInfo splitInfo : splitsToReinterrupt) {
                try {
                    splitInfo.reinterruptSplit();
                }
                catch (RuntimeException e) {
                    log.warn(e, "Error re-interrupting split for terminating task %s", splitInfo.getTaskId());
                }
            }
        }
    }

    public static final class SqlTaskWithResults
    {
        private final long taskInstanceId;
        private final Supplier<TaskState> taskState;
        private final ListenableFuture<BufferResult> resultsFuture;

        private SqlTaskWithResults(long taskInstanceId, Supplier<TaskState> taskState, ListenableFuture<BufferResult> resultsFuture)
        {
            this.taskInstanceId = taskInstanceId;
            this.taskState = requireNonNull(taskState, "taskState is null");
            this.resultsFuture = requireNonNull(resultsFuture, "resultsFuture is null");
        }

        public long getTaskInstanceId()
        {
            return taskInstanceId;
        }

        public boolean isTaskFailedOrFailing()
        {
            return isFailedOrFailing(taskState.get());
        }

        public ListenableFuture<BufferResult> getResultsFuture()
        {
            return resultsFuture;
        }
    }

    public static final class SqlTaskOutput
            implements ExchangeStreamProducer.TaskOutput
    {
        private final TaskId taskId;
        private final long taskInstanceId;
        private final PipelinedOutputBuffers.OutputBufferId bufferId;
        private final Supplier<TaskState> taskState;
        private final Consumer<StateChangeListener<TaskState>> stateChangeListeners;
        private final ReadAhead readAhead;
        private final LongConsumer acknowledge;
        private final Runnable destroy;

        public SqlTaskOutput(SqlTask task, PipelinedOutputBuffers.OutputBufferId bufferId)
        {
            this(task.getTaskId(),
                    task.getTaskInstanceId(),
                    bufferId,
                    task::getTaskState,
                    task::addStateChangeListener,
                    (readerId, sequenceId, maxBytes) -> task.readAheadTaskResults(bufferId, readerId, sequenceId, maxBytes),
                    sequenceId -> task.acknowledgeTaskResults(bufferId, sequenceId),
                    () -> task.destroyTaskResults(bufferId));
        }

        public SqlTaskOutput(V2WorkerTask task, PipelinedOutputBuffers.OutputBufferId bufferId)
        {
            this(task.getTaskId(),
                    task.getTaskInstanceId(),
                    bufferId,
                    task::getTaskState,
                    task::addStateChangeListener,
                    (readerId, sequenceId, maxBytes) -> task.readAheadTaskResults(bufferId, readerId, sequenceId, maxBytes),
                    sequenceId -> task.acknowledgeTaskResults(bufferId, sequenceId),
                    () -> task.destroyTaskResults(bufferId));
        }

        private SqlTaskOutput(
                TaskId taskId,
                long taskInstanceId,
                PipelinedOutputBuffers.OutputBufferId bufferId,
                Supplier<TaskState> taskState,
                Consumer<StateChangeListener<TaskState>> stateChangeListeners,
                ReadAhead readAhead,
                LongConsumer acknowledge,
                Runnable destroy)
        {
            this.taskId = requireNonNull(taskId, "taskId is null");
            this.taskInstanceId = taskInstanceId;
            this.bufferId = requireNonNull(bufferId, "bufferId is null");
            this.taskState = requireNonNull(taskState, "taskState is null");
            this.stateChangeListeners = requireNonNull(stateChangeListeners, "stateChangeListeners is null");
            this.readAhead = requireNonNull(readAhead, "readAhead is null");
            this.acknowledge = requireNonNull(acknowledge, "acknowledge is null");
            this.destroy = requireNonNull(destroy, "destroy is null");
        }

        public long getTaskInstanceId()
        {
            return taskInstanceId;
        }

        @Override
        public ListenableFuture<BufferResult> readAhead(long readerId, long sequenceId, long maxBytes)
        {
            return readAhead.readAhead(readerId, sequenceId, maxBytes);
        }

        @Override
        public void acknowledge(long sequenceId)
        {
            acknowledge.accept(sequenceId);
        }

        @Override
        public void destroy()
        {
            destroy.run();
        }

        @Override
        public boolean isTaskFailedOrFailing()
        {
            return isFailedOrFailing(taskState.get());
        }

        @Override
        public void addTaskStateChangeListener(Runnable listener)
        {
            requireNonNull(listener, "listener is null");
            stateChangeListeners.accept(_ -> listener.run());
        }

        @Override
        public String toString()
        {
            return "task %s buffer %s".formatted(taskId, bufferId);
        }

        @FunctionalInterface
        private interface ReadAhead
        {
            ListenableFuture<BufferResult> readAhead(long readerId, long sequenceId, long maxBytes);
        }
    }

    private static boolean isFailedOrFailing(TaskState state)
    {
        return switch (state) {
            case ABORTED, ABORTING, FAILED, FAILING -> true;
            case PLANNED, RUNNING, FLUSHING, FINISHED, CANCELING, CANCELED -> false;
        };
    }
}
