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

import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.configuration.DefunctConfig;
import io.airlift.configuration.LegacyConfig;
import io.airlift.units.DataSize;
import io.airlift.units.DataSize.Unit;
import io.airlift.units.Duration;
import io.airlift.units.MaxDuration;
import io.airlift.units.MinDuration;
import io.trino.plugin.base.configuration.ThreadCountParser;
import io.trino.util.PowerOfTwo;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

import java.math.BigDecimal;
import java.util.concurrent.TimeUnit;

import static io.trino.util.MachineInfo.getAvailablePhysicalProcessorCount;
import static it.unimi.dsi.fastutil.HashCommon.nextPowerOfTwo;
import static java.lang.Math.clamp;
import static java.math.BigDecimal.TWO;

@DefunctConfig({
        "experimental.big-query-max-task-memory",
        "sink.new-implementation",
        "task.http-notification-threads",
        "task.info-refresh-max-wait",
        "task.legacy-scheduling-behavior",
        "task.level-absolute-priority",
        "task.max-memory",
        "task.operator-pre-allocated-memory",
        "task.shard.max-threads",
        "task.task-yield-threads",
        "task.verbose-stats",
        "task.statistics-cpu-timer-enabled",
})
public class TaskManagerConfig
{
    public static final int MAX_WRITER_COUNT = 64;

    private boolean threadPerDriverSchedulerEnabled = true;
    private boolean v2ExecutionEnabled;
    private int v2SpillMaxMergeFanIn = 64;
    private boolean v2AdaptiveJoinEnabled;
    private DataSize v2AdaptiveJoinBroadcastPromotionMaxSize = DataSize.of(32, Unit.MEGABYTE);
    private boolean perOperatorCpuTimerEnabled = true;
    private boolean taskCpuTimerEnabled = true;
    private DataSize maxPartialAggregationMemoryUsage = DataSize.of(16, Unit.MEGABYTE);
    private DataSize maxPartialTopNMemory = DataSize.of(16, Unit.MEGABYTE);
    private DataSize maxLocalExchangeBufferSize = DataSize.of(128, Unit.MEGABYTE);
    private DataSize maxIndexMemoryUsage = DataSize.of(64, Unit.MEGABYTE);
    private boolean shareIndexLoading;
    private int maxWorkerThreads = Runtime.getRuntime().availableProcessors() * 2;
    private Integer minDrivers;
    private int initialSplitsPerNode = maxWorkerThreads;
    private int minDriversPerTask = 3;
    private int maxDriversPerTask = Integer.MAX_VALUE;
    private boolean idleLeafSplitAdmissionEnabled = true;
    // One full-sized read for each processor
    private DataSize storageReadSlotLendingMaxSize = DataSize.of(8L * Runtime.getRuntime().availableProcessors(), Unit.MEGABYTE);
    private Duration splitConcurrencyAdjustmentInterval = new Duration(100, TimeUnit.MILLISECONDS);

    private DataSize sinkMaxBufferSize = DataSize.of(32, Unit.MEGABYTE);
    private DataSize sinkMaxBroadcastBufferSize = DataSize.of(200, Unit.MEGABYTE);
    private DataSize maxPagePartitioningBufferSize = DataSize.of(32, Unit.MEGABYTE);
    private int pagePartitioningBufferPoolSize = 8;

    private Duration clientTimeout = new Duration(2, TimeUnit.MINUTES);
    private Duration infoMaxAge = new Duration(5, TimeUnit.MINUTES);

    private Duration statusRefreshMaxWait = new Duration(1, TimeUnit.SECONDS);
    private Duration infoUpdateInterval = new Duration(3, TimeUnit.SECONDS);
    private Duration taskTerminationTimeout = new Duration(1, TimeUnit.MINUTES);

    private boolean interruptStuckSplitTasksEnabled = true;
    private Duration interruptStuckSplitTasksWarningThreshold = new Duration(10, TimeUnit.MINUTES);
    private Duration interruptStuckSplitTasksTimeout = new Duration(15, TimeUnit.MINUTES);
    private Duration interruptStuckSplitTasksDetectionInterval = new Duration(2, TimeUnit.MINUTES);

    private boolean scaleWritersEnabled = true;
    private double scaleWritersMaxWriterMemoryPercentage = 70.0;
    private int minWriterCount = 1;
    // Set the value of default max writer count to the number of processors * 2 and cap it to 64. It should be
    // above 1, otherwise it can create a plan with a single gather exchange node on the coordinator due to a single
    // available processor. Whereas, on the worker nodes due to more available processors, the default value could
    // be above 1. Therefore, it can cause error due to config mismatch during execution. Additionally, cap
    // it to 64 in order to avoid small pages produced by local partitioning exchanges.
    private int maxWriterCount = clamp(nextPowerOfTwo(getAvailablePhysicalProcessorCount() * 2), 2, MAX_WRITER_COUNT);
    // Default value of task concurrency should be above 1, otherwise it can create a plan with a single gather
    // exchange node on the coordinator due to a single available processor. Whereas, on the worker nodes due to
    // more available processors, the default value could be above 1. Therefore, it can cause error due to config
    // mismatch during execution. Additionally, cap it to 32 in order to avoid small pages produced by local
    // partitioning exchanges.

    /**
     * default value is overwritten for fault tolerant execution in {@link #applyFaultTolerantExecutionDefaults()}}
     */
    private int taskConcurrency = clamp(nextPowerOfTwo(getAvailablePhysicalProcessorCount()), 2, 32);
    private int httpResponseThreads = 100;
    private int httpTimeoutThreads = 3;

    private int taskNotificationThreads = 5;
    private int driverTimeoutThreads = 5;

    private BigDecimal levelTimeMultiplier = TWO;

    @Config("experimental.thread-per-driver-scheduler-enabled")
    public TaskManagerConfig setThreadPerDriverSchedulerEnabled(boolean enabled)
    {
        this.threadPerDriverSchedulerEnabled = enabled;
        return this;
    }

    public boolean isThreadPerDriverSchedulerEnabled()
    {
        return threadPerDriverSchedulerEnabled;
    }

    @MinDuration("1ms")
    @MaxDuration("60s")
    @NotNull
    public Duration getStatusRefreshMaxWait()
    {
        return statusRefreshMaxWait;
    }

    @Config("task.status-refresh-max-wait")
    public TaskManagerConfig setStatusRefreshMaxWait(Duration statusRefreshMaxWait)
    {
        this.statusRefreshMaxWait = statusRefreshMaxWait;
        return this;
    }

    @MinDuration("1ms")
    @MaxDuration("10s")
    @NotNull
    public Duration getInfoUpdateInterval()
    {
        return infoUpdateInterval;
    }

    @Config("task.info-update-interval")
    @ConfigDescription("Interval between updating task data")
    public TaskManagerConfig setInfoUpdateInterval(Duration infoUpdateInterval)
    {
        this.infoUpdateInterval = infoUpdateInterval;
        return this;
    }

    @MinDuration("1ms")
    @NotNull
    public Duration getTaskTerminationTimeout()
    {
        return taskTerminationTimeout;
    }

    @Config("task.termination-timeout")
    @ConfigDescription("Maximum duration to wait for a task to complete termination before failing the task on the coordinator or re-interrupting its active splits on a worker")
    public TaskManagerConfig setTaskTerminationTimeout(Duration taskTerminationTimeout)
    {
        this.taskTerminationTimeout = taskTerminationTimeout;
        return this;
    }

    public boolean isV2ExecutionEnabled()
    {
        return v2ExecutionEnabled;
    }

    @Config("experimental.v2-execution-enabled")
    @ConfigDescription("Enable the experimental V2 execution engine and use it by default for supported tasks")
    public TaskManagerConfig setV2ExecutionEnabled(boolean v2ExecutionEnabled)
    {
        this.v2ExecutionEnabled = v2ExecutionEnabled;
        return this;
    }

    @Min(2)
    public int getV2SpillMaxMergeFanIn()
    {
        return v2SpillMaxMergeFanIn;
    }

    @Config("experimental.v2-spill-max-merge-fan-in")
    @ConfigDescription("Maximum number of spilled runs the V2 engine merges in one pass")
    public TaskManagerConfig setV2SpillMaxMergeFanIn(int v2SpillMaxMergeFanIn)
    {
        this.v2SpillMaxMergeFanIn = v2SpillMaxMergeFanIn;
        return this;
    }

    public boolean isV2AdaptiveJoinEnabled()
    {
        return v2AdaptiveJoinEnabled;
    }

    @Config("experimental.v2-adaptive-join-enabled")
    @ConfigDescription("Let a join choose between broadcasting and partitioning from the size its build side really has")
    public TaskManagerConfig setV2AdaptiveJoinEnabled(boolean v2AdaptiveJoinEnabled)
    {
        this.v2AdaptiveJoinEnabled = v2AdaptiveJoinEnabled;
        return this;
    }

    @NotNull
    public DataSize getV2AdaptiveJoinBroadcastPromotionMaxSize()
    {
        return v2AdaptiveJoinBroadcastPromotionMaxSize;
    }

    @Config("experimental.v2-adaptive-join-broadcast-promotion-max-size")
    @ConfigDescription("Maximum build size at which an adaptive join planned as partitioned broadcasts instead, never above join-max-broadcast-table-size")
    public TaskManagerConfig setV2AdaptiveJoinBroadcastPromotionMaxSize(DataSize v2AdaptiveJoinBroadcastPromotionMaxSize)
    {
        this.v2AdaptiveJoinBroadcastPromotionMaxSize = v2AdaptiveJoinBroadcastPromotionMaxSize;
        return this;
    }

    public boolean isPerOperatorCpuTimerEnabled()
    {
        return perOperatorCpuTimerEnabled;
    }

    @Config("task.per-operator-cpu-timer-enabled")
    public TaskManagerConfig setPerOperatorCpuTimerEnabled(boolean perOperatorCpuTimerEnabled)
    {
        this.perOperatorCpuTimerEnabled = perOperatorCpuTimerEnabled;
        return this;
    }

    public boolean isTaskCpuTimerEnabled()
    {
        return taskCpuTimerEnabled;
    }

    @Config("task.cpu-timer-enabled")
    public TaskManagerConfig setTaskCpuTimerEnabled(boolean taskCpuTimerEnabled)
    {
        this.taskCpuTimerEnabled = taskCpuTimerEnabled;
        return this;
    }

    @NotNull
    public DataSize getMaxPartialAggregationMemoryUsage()
    {
        return maxPartialAggregationMemoryUsage;
    }

    @Config("task.max-partial-aggregation-memory")
    public TaskManagerConfig setMaxPartialAggregationMemoryUsage(DataSize maxPartialAggregationMemoryUsage)
    {
        this.maxPartialAggregationMemoryUsage = maxPartialAggregationMemoryUsage;
        return this;
    }

    @NotNull
    public DataSize getMaxPartialTopNMemory()
    {
        return maxPartialTopNMemory;
    }

    @Config("task.max-partial-top-n-memory")
    public TaskManagerConfig setMaxPartialTopNMemory(DataSize maxPartialTopNMemory)
    {
        this.maxPartialTopNMemory = maxPartialTopNMemory;
        return this;
    }

    @NotNull
    public DataSize getMaxLocalExchangeBufferSize()
    {
        return maxLocalExchangeBufferSize;
    }

    @Config("task.max-local-exchange-buffer-size")
    public TaskManagerConfig setMaxLocalExchangeBufferSize(DataSize size)
    {
        this.maxLocalExchangeBufferSize = size;
        return this;
    }

    @NotNull
    public DataSize getMaxIndexMemoryUsage()
    {
        return maxIndexMemoryUsage;
    }

    @Config("task.max-index-memory")
    public TaskManagerConfig setMaxIndexMemoryUsage(DataSize maxIndexMemoryUsage)
    {
        this.maxIndexMemoryUsage = maxIndexMemoryUsage;
        return this;
    }

    public boolean isShareIndexLoading()
    {
        return shareIndexLoading;
    }

    @Config("task.share-index-loading")
    public TaskManagerConfig setShareIndexLoading(boolean shareIndexLoading)
    {
        this.shareIndexLoading = shareIndexLoading;
        return this;
    }

    @Min(0)
    public BigDecimal getLevelTimeMultiplier()
    {
        return levelTimeMultiplier;
    }

    @Config("task.level-time-multiplier")
    @ConfigDescription("Factor that determines the target scheduled time for a level relative to the next")
    public TaskManagerConfig setLevelTimeMultiplier(BigDecimal levelTimeMultiplier)
    {
        this.levelTimeMultiplier = levelTimeMultiplier;
        return this;
    }

    @Min(1)
    public int getMaxWorkerThreads()
    {
        return maxWorkerThreads;
    }

    @Config("task.max-worker-threads")
    public TaskManagerConfig setMaxWorkerThreads(String maxWorkerThreads)
    {
        this.maxWorkerThreads = ThreadCountParser.DEFAULT.parse(maxWorkerThreads);
        return this;
    }

    @Min(1)
    public int getInitialSplitsPerNode()
    {
        return initialSplitsPerNode;
    }

    @Config("task.initial-splits-per-node")
    public TaskManagerConfig setInitialSplitsPerNode(int initialSplitsPerNode)
    {
        this.initialSplitsPerNode = initialSplitsPerNode;
        return this;
    }

    @MinDuration("1ms")
    public Duration getSplitConcurrencyAdjustmentInterval()
    {
        return splitConcurrencyAdjustmentInterval;
    }

    @Config("task.split-concurrency-adjustment-interval")
    public TaskManagerConfig setSplitConcurrencyAdjustmentInterval(Duration splitConcurrencyAdjustmentInterval)
    {
        this.splitConcurrencyAdjustmentInterval = splitConcurrencyAdjustmentInterval;
        return this;
    }

    @Min(1)
    public int getMinDrivers()
    {
        if (minDrivers == null) {
            return 2 * maxWorkerThreads;
        }
        return minDrivers;
    }

    @Config("task.min-drivers")
    public TaskManagerConfig setMinDrivers(int minDrivers)
    {
        this.minDrivers = minDrivers;
        return this;
    }

    @Min(1)
    public int getMaxDriversPerTask()
    {
        return maxDriversPerTask;
    }

    @Config("task.max-drivers-per-task")
    @ConfigDescription("Maximum number of drivers a task can run")
    public TaskManagerConfig setMaxDriversPerTask(int maxDriversPerTask)
    {
        this.maxDriversPerTask = maxDriversPerTask;
        return this;
    }

    @Min(1)
    public int getMinDriversPerTask()
    {
        return minDriversPerTask;
    }

    @Config("task.min-drivers-per-task")
    @ConfigDescription("Minimum number of drivers guaranteed to run per task given there is sufficient work to do")
    public TaskManagerConfig setMinDriversPerTask(int minDriversPerTask)
    {
        this.minDriversPerTask = minDriversPerTask;
        return this;
    }

    public boolean isIdleLeafSplitAdmissionEnabled()
    {
        return idleLeafSplitAdmissionEnabled;
    }

    @Config("task.idle-leaf-split-admission.enabled")
    @ConfigDescription("Start leaf splits above the minimum drivers while worker threads are idle")
    public TaskManagerConfig setIdleLeafSplitAdmissionEnabled(boolean idleLeafSplitAdmissionEnabled)
    {
        this.idleLeafSplitAdmissionEnabled = idleLeafSplitAdmissionEnabled;
        return this;
    }

    @NotNull
    public DataSize getStorageReadSlotLendingMaxSize()
    {
        return storageReadSlotLendingMaxSize;
    }

    @Config("task.storage-read-slot-lending.max-size")
    @ConfigDescription("Size of the storage reads in flight up to which a waiting split lends its worker thread slot to another split")
    public TaskManagerConfig setStorageReadSlotLendingMaxSize(DataSize storageReadSlotLendingMaxSize)
    {
        this.storageReadSlotLendingMaxSize = storageReadSlotLendingMaxSize;
        return this;
    }

    @NotNull
    public DataSize getSinkMaxBufferSize()
    {
        return sinkMaxBufferSize;
    }

    @Config("sink.max-buffer-size")
    public TaskManagerConfig setSinkMaxBufferSize(DataSize sinkMaxBufferSize)
    {
        this.sinkMaxBufferSize = sinkMaxBufferSize;
        return this;
    }

    public DataSize getSinkMaxBroadcastBufferSize()
    {
        return sinkMaxBroadcastBufferSize;
    }

    @Config("sink.max-broadcast-buffer-size")
    public TaskManagerConfig setSinkMaxBroadcastBufferSize(DataSize sinkMaxBroadcastBufferSize)
    {
        this.sinkMaxBroadcastBufferSize = sinkMaxBroadcastBufferSize;
        return this;
    }

    @NotNull
    public DataSize getMaxPagePartitioningBufferSize()
    {
        return maxPagePartitioningBufferSize;
    }

    @Config("driver.max-page-partitioning-buffer-size")
    public TaskManagerConfig setMaxPagePartitioningBufferSize(DataSize size)
    {
        this.maxPagePartitioningBufferSize = size;
        return this;
    }

    @Min(0)
    public int getPagePartitioningBufferPoolSize()
    {
        return pagePartitioningBufferPoolSize;
    }

    @Config("driver.page-partitioning-buffer-pool-size")
    @ConfigDescription("Maximum number of free buffers in the per task partitioned page buffer pool. Setting this to zero effectively disables the pool")
    public TaskManagerConfig setPagePartitioningBufferPoolSize(int pagePartitioningBufferPoolSize)
    {
        this.pagePartitioningBufferPoolSize = pagePartitioningBufferPoolSize;
        return this;
    }

    @MinDuration("5s")
    @NotNull
    public Duration getClientTimeout()
    {
        return clientTimeout;
    }

    @Config("task.client.timeout")
    public TaskManagerConfig setClientTimeout(Duration clientTimeout)
    {
        this.clientTimeout = clientTimeout;
        return this;
    }

    @AssertTrue(message = "task.client.timeout must be at least twice task.status-refresh-max-wait and greater than task.info-update-interval")
    public boolean isClientTimeoutValid()
    {
        return clientTimeout.toMillis() >= 2 * statusRefreshMaxWait.toMillis() &&
                clientTimeout.compareTo(infoUpdateInterval) > 0;
    }

    @NotNull
    public Duration getInfoMaxAge()
    {
        return infoMaxAge;
    }

    @Config("task.info.max-age")
    public TaskManagerConfig setInfoMaxAge(Duration infoMaxAge)
    {
        this.infoMaxAge = infoMaxAge;
        return this;
    }

    public boolean isScaleWritersEnabled()
    {
        return scaleWritersEnabled;
    }

    @Config("task.scale-writers.enabled")
    @ConfigDescription("Scale the number of concurrent table writers per task based on throughput")
    public TaskManagerConfig setScaleWritersEnabled(boolean scaleWritersEnabled)
    {
        this.scaleWritersEnabled = scaleWritersEnabled;
        return this;
    }

    @DecimalMin("0.0")
    @DecimalMax("100.0")
    public double getScaleWritersMaxWriterMemoryPercentage()
    {
        return scaleWritersMaxWriterMemoryPercentage;
    }

    @Config("task.scale-writers.max-writer-memory-percentage")
    @ConfigDescription("Maximum percentage of memory per node that can be used by task scale writers before stopping writer scaling")
    public TaskManagerConfig setScaleWritersMaxWriterMemoryPercentage(double scaleWritersMaxWriterMemoryPercentage)
    {
        this.scaleWritersMaxWriterMemoryPercentage = scaleWritersMaxWriterMemoryPercentage;
        return this;
    }

    @Deprecated
    @LegacyConfig(value = "task.scale-writers.max-writer-count", replacedBy = "task.max-writer-count")
    @ConfigDescription("Maximum number of writers per task up to which scaling will happen if task.scale-writers.enabled is set")
    public TaskManagerConfig setScaleWritersMaxWriterCount(int scaleWritersMaxWriterCount)
    {
        this.maxWriterCount = scaleWritersMaxWriterCount;
        return this;
    }

    @Min(1)
    public int getMinWriterCount()
    {
        return minWriterCount;
    }

    @Config("task.min-writer-count")
    @ConfigDescription("Minimum number of local parallel table writers per task when preferred partitioning and task writer scaling are not used")
    public TaskManagerConfig setMinWriterCount(int minWriterCount)
    {
        this.minWriterCount = minWriterCount;
        return this;
    }

    @Min(1)
    @PowerOfTwo
    public int getMaxWriterCount()
    {
        return maxWriterCount;
    }

    @Config("task.max-writer-count")
    @ConfigDescription("Maximum number of local parallel table writers per task when either task writer scaling or preferred partitioning is used")
    public TaskManagerConfig setMaxWriterCount(int maxWriterCount)
    {
        this.maxWriterCount = maxWriterCount;
        return this;
    }

    @Deprecated
    @LegacyConfig(value = "task.partitioned-writer-count", replacedBy = "task.max-writer-count")
    @ConfigDescription("Number of local parallel table writers per task when prefer partitioning is used")
    public TaskManagerConfig setPartitionedWriterCount(int partitionedWriterCount)
    {
        this.maxWriterCount = partitionedWriterCount;
        return this;
    }

    @Min(1)
    @PowerOfTwo
    public int getTaskConcurrency()
    {
        return taskConcurrency;
    }

    @Config("task.concurrency")
    @ConfigDescription("Default number of local parallel jobs per worker")
    public TaskManagerConfig setTaskConcurrency(int taskConcurrency)
    {
        this.taskConcurrency = taskConcurrency;
        return this;
    }

    @Min(1)
    public int getHttpResponseThreads()
    {
        return httpResponseThreads;
    }

    @Config("task.http-response-threads")
    public TaskManagerConfig setHttpResponseThreads(String httpResponseThreads)
    {
        this.httpResponseThreads = ThreadCountParser.DEFAULT.parse(httpResponseThreads);
        return this;
    }

    @Min(1)
    public int getHttpTimeoutThreads()
    {
        return httpTimeoutThreads;
    }

    @Config("task.http-timeout-threads")
    public TaskManagerConfig setHttpTimeoutThreads(String httpTimeoutThreads)
    {
        this.httpTimeoutThreads = ThreadCountParser.DEFAULT.parse(httpTimeoutThreads);
        return this;
    }

    @Min(1)
    public int getTaskNotificationThreads()
    {
        return taskNotificationThreads;
    }

    @Config("task.task-notification-threads")
    @ConfigDescription("Number of threads used for internal task event notifications")
    public TaskManagerConfig setTaskNotificationThreads(String taskNotificationThreads)
    {
        this.taskNotificationThreads = ThreadCountParser.DEFAULT.parse(taskNotificationThreads);
        return this;
    }

    @Min(1)
    public int getDriverTimeoutThreads()
    {
        return driverTimeoutThreads;
    }

    @Config("task.driver-timeout-threads")
    @ConfigDescription("Number of threads used for timing out blocked drivers if the timeout is set")
    public TaskManagerConfig setDriverTimeoutThreads(String driverTimeoutThreads)
    {
        this.driverTimeoutThreads = ThreadCountParser.DEFAULT.parse(driverTimeoutThreads);
        return this;
    }

    public boolean isInterruptStuckSplitTasksEnabled()
    {
        return interruptStuckSplitTasksEnabled;
    }

    @Config("task.interrupt-stuck-split-tasks-enabled")
    public TaskManagerConfig setInterruptStuckSplitTasksEnabled(boolean interruptStuckSplitTasksEnabled)
    {
        this.interruptStuckSplitTasksEnabled = interruptStuckSplitTasksEnabled;
        return this;
    }

    @MinDuration("1m")
    public Duration getInterruptStuckSplitTasksWarningThreshold()
    {
        return interruptStuckSplitTasksWarningThreshold;
    }

    @Config("task.interrupt-stuck-split-tasks-warning-threshold")
    @ConfigDescription("Log long-running split call stacks, include them at /v1/maxActiveSplits, and generate JMX metrics after this threshold")
    public TaskManagerConfig setInterruptStuckSplitTasksWarningThreshold(Duration interruptStuckSplitTasksWarningThreshold)
    {
        this.interruptStuckSplitTasksWarningThreshold = interruptStuckSplitTasksWarningThreshold;
        return this;
    }

    @MinDuration("3m")
    public Duration getInterruptStuckSplitTasksTimeout()
    {
        return interruptStuckSplitTasksTimeout;
    }

    @Config("task.interrupt-stuck-split-tasks-timeout")
    @ConfigDescription("Interrupt task processing thread after this timeout if the thread is stuck in certain external libraries used by Trino functions")
    public TaskManagerConfig setInterruptStuckSplitTasksTimeout(Duration interruptStuckSplitTasksTimeout)
    {
        this.interruptStuckSplitTasksTimeout = interruptStuckSplitTasksTimeout;
        return this;
    }

    @MinDuration("1m")
    public Duration getInterruptStuckSplitTasksDetectionInterval()
    {
        return interruptStuckSplitTasksDetectionInterval;
    }

    @Config("task.interrupt-stuck-split-tasks-detection-interval")
    @ConfigDescription("Interval between detecting stuck split")
    public TaskManagerConfig setInterruptStuckSplitTasksDetectionInterval(Duration interruptStuckSplitTasksDetectionInterval)
    {
        this.interruptStuckSplitTasksDetectionInterval = interruptStuckSplitTasksDetectionInterval;
        return this;
    }

    public void applyFaultTolerantExecutionDefaults()
    {
        taskConcurrency = 8;
    }
}
