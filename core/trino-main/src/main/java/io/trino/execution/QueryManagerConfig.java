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

import com.google.common.collect.ImmutableSet;
import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.configuration.DefunctConfig;
import io.airlift.configuration.LegacyConfig;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.airlift.units.MaxRatio;
import io.airlift.units.MinDataSize;
import io.airlift.units.MinDuration;
import io.airlift.units.MinRatio;
import io.airlift.units.Ratio;
import io.trino.operator.RetryPolicy;
import io.trino.plugin.base.configuration.ThreadCountParser;
import io.trino.sql.planner.CheckpointMode;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

import java.util.EnumSet;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.lang.Math.max;
import static java.lang.Math.round;
import static java.lang.Runtime.getRuntime;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;

@DefunctConfig({
        "experimental.big-query-initial-hash-partitions",
        "experimental.fault-tolerant-execution-force-preferred-write-partitioning-enabled",
        "experimental.max-concurrent-big-queries",
        "experimental.max-queued-big-queries",
        "fault-tolerant-execution-target-task-input-size",
        "fault-tolerant-execution-target-task-split-count",
        "query-manager.initialization-required-workers",
        "query-manager.initialization-timeout",
        "query.initial-hash-partitions",
        "query.max-age",
        "query.max-pending-splits-per-node",
        "query.queue-config-file",
        "query.remote-task.max-consecutive-error-count",
        "query.remote-task.min-error-duration",
        "retry-attempts",
})
public class QueryManagerConfig
{
    public static final long AVAILABLE_HEAP_MEMORY = getRuntime().maxMemory();
    public static final int MAX_TASK_RETRY_ATTEMPTS = 126;
    public static final int FAULT_TOLERANT_EXECUTION_MAX_PARTITION_COUNT_LIMIT = 1000;
    public static final int DISPATCHER_THREADPOOL_MAX_SIZE = max(50, getRuntime().availableProcessors() * 10);
    public static final DataSize DEFAULT_TASK_DESCRIPTOR_STORAGE_MAX_MEMORY = DataSize.ofBytes(round(AVAILABLE_HEAP_MEMORY * 0.15));

    private int scheduleSplitBatchSize = 1000;
    private int minScheduleSplitBatchSize = 100;
    private int maxConcurrentQueries = 1000;
    private int maxQueuedQueries = 5000;

    private boolean determinePartitionCountForWriteEnabled;
    private boolean directTrinoClientFaultTolerantExecutionEnabled = true;
    private int maxHashPartitionCount = 100;
    private int minHashPartitionCount = 4;
    private int minHashPartitionCountForWrite = 50;
    private int maxWriterTaskCount = 100;
    private Duration minQueryExpireAge = new Duration(15, MINUTES);
    private int maxQueryHistory = 100;
    private int maxQueryLength = 1_000_000;
    private int maxStageCount = 150;
    // Repeated references to the same views or WITH queries are expanded in the plan, so its size can grow exponentially
    private int maxInitialPlanNodes = 100_000;
    private int stageCountWarningThreshold = 50;

    private Duration clientTimeout = new Duration(5, MINUTES);

    private int queryManagerExecutorPoolSize = 5;
    private int queryExecutorPoolSize = 1000;
    private boolean queryExecutorVirtualThreadsEnabled = true;
    private int maxStateMachineCallbackThreads = 1;
    private int maxSplitManagerCallbackThreads = 100;

    private Duration remoteTaskMaxErrorDuration = new Duration(1, MINUTES);
    private int remoteTaskMaxCallbackThreads = max(16, getRuntime().availableProcessors());

    private String queryExecutionPolicy = "phased";
    private Duration queryMaxRunTime = new Duration(100, TimeUnit.DAYS);
    private Duration queryMaxExecutionTime = new Duration(100, TimeUnit.DAYS);
    private Duration queryMaxPlanningTime = new Duration(10, MINUTES);
    private Duration queryMaxCpuTime = new Duration(1_000_000_000, TimeUnit.DAYS);
    private Optional<DataSize> queryMaxScanPhysicalBytes = Optional.empty();
    private Optional<DataSize> queryMaxWritePhysicalSize = Optional.empty();
    private Optional<DataSize> queryMaxOutputDataSize = Optional.empty();
    private int queryReportedRuleStatsLimit = 10;
    private int dispatcherQueryPoolSize = DISPATCHER_THREADPOOL_MAX_SIZE;

    private int requiredWorkers = 1;
    private Duration requiredWorkersMaxWait = new Duration(5, MINUTES);

    private RetryPolicy retryPolicy = RetryPolicy.NONE;
    private Set<RetryPolicy> allowedRetryPolicies = EnumSet.allOf(RetryPolicy.class);

    private int queryRetryAttempts = 4;
    private int taskRetryAttemptsPerTask = 4;
    private Duration retryInitialDelay = new Duration(10, SECONDS);
    private Duration retryMaxDelay = new Duration(1, MINUTES);
    private double retryDelayScaleFactor = 2.0;

    private CheckpointMode checkpointMode = CheckpointMode.OFF;
    private Optional<DataSize> checkpointMinWork = Optional.empty();
    private Optional<Double> checkpointMaxWriteRatio = Optional.empty();

    private int maxTasksWaitingForExecutionPerQuery = 10;
    private int maxTasksWaitingForNodePerQuery = 50;

    private boolean enabledAdaptiveTaskRequestSize = true;
    private DataSize maxRemoteTaskRequestSize = DataSize.of(8, MEGABYTE);
    private DataSize remoteTaskRequestSizeHeadroom = DataSize.of(2, MEGABYTE);
    private int remoteTaskGuaranteedSplitPerTask = 3;

    private int faultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeGrowthPeriod = 64;
    private double faultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeGrowthFactor = 1.26;
    private DataSize faultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeMin = DataSize.of(512, MEGABYTE);
    private DataSize faultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeMax = DataSize.of(50, GIGABYTE);

    private int faultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeGrowthPeriod = 64;
    private double faultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeGrowthFactor = 1.26;
    private DataSize faultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeMin = DataSize.of(4, GIGABYTE);
    private DataSize faultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeMax = DataSize.of(50, GIGABYTE);

    private DataSize faultTolerantExecutionHashDistributionComputeTaskTargetSize = DataSize.of(512, MEGABYTE);
    private Ratio faultTolerantExecutionHashDistributionComputeTasksToNodesMinRatio = Ratio.of(2.0);
    private DataSize faultTolerantExecutionHashDistributionWriteTaskTargetSize = DataSize.of(4, GIGABYTE);
    private Ratio faultTolerantExecutionHashDistributionWriteTasksToNodesMinRatio = Ratio.of(2.0);
    private int faultTolerantExecutionHashDistributionWriteTaskTargetMaxCount = 2000;

    private DataSize faultTolerantExecutionStandardSplitSize = DataSize.of(64, MEGABYTE);
    private int faultTolerantExecutionMaxTaskSplitCount = 2048;
    private DataSize faultTolerantExecutionTaskDescriptorStorageMaxMemory = DEFAULT_TASK_DESCRIPTOR_STORAGE_MAX_MEMORY;
    private DataSize faultTolerantExecutionTaskDescriptorStorageHighWaterMark = DataSize.ofBytes((long) (DEFAULT_TASK_DESCRIPTOR_STORAGE_MAX_MEMORY.toBytes() * 0.6));
    private DataSize faultTolerantExecutionTaskDescriptorStorageLowWaterMark = DataSize.ofBytes((long) (DEFAULT_TASK_DESCRIPTOR_STORAGE_MAX_MEMORY.toBytes() * 0.4));
    private int faultTolerantExecutionMaxPartitionCount = 50;
    private int faultTolerantExecutionMinPartitionCount = 4;
    private int faultTolerantExecutionMinPartitionCountForWrite = 50;
    private boolean faultTolerantExecutionRuntimeAdaptivePartitioningEnabled;
    private int faultTolerantExecutionRuntimeAdaptivePartitioningPartitionCount = FAULT_TOLERANT_EXECUTION_MAX_PARTITION_COUNT_LIMIT;
    // Currently, initial setup is 5GB of task memory processing 4GB data. Given that we triple the memory in case of
    // task OOM, max task size is set to 12GB such that tasks of stages below threshold will succeed within one retry.
    private DataSize faultTolerantExecutionRuntimeAdaptivePartitioningMaxTaskSize = DataSize.of(12, GIGABYTE);
    private Ratio faultTolerantExecutionMinSourceStageProgress = Ratio.of(0.2);

    private boolean faultTolerantExecutionSmallStageEstimationEnabled = true;
    private DataSize faultTolerantExecutionSmallStageEstimationThreshold = DataSize.of(20, GIGABYTE);
    private double faultTolerantExecutionSmallStageSourceSizeMultiplier = 1.2;
    private boolean faultTolerantExecutionSmallStageRequireNoMorePartitions;
    private boolean faultTolerantExecutionStageEstimationForEagerParentEnabled = true;
    private boolean faultTolerantExecutionAdaptiveQueryPlanningEnabled = true;
    private boolean faultTolerantExecutionAdaptiveJoinReorderingEnabled;
    // Use a smaller threshold to change the order since the cost of changing the order is lower here. Additionally,
    // the data size stats are more accurate compared to static planning since they are collected at run time from the
    // stage execution.
    private Ratio faultTolerantExecutionAdaptiveJoinReorderingSizeDifferenceRatio = Ratio.of(1.5);
    // With speculative execution, reordering small joins might cause unnecessary restarts of the
    // join stage and lead to performance degradation. Hence, we only reorder if the size of the right side is
    // above this threshold.
    // TODO: Consider the cost of restarting the stage as part of adaptive planning.
    private DataSize faultTolerantExecutionAdaptiveJoinReorderingMinSizeThreshold = DataSize.of(5, GIGABYTE);
    private boolean sourcePagesValidationEnabled = true;

    @Min(1)
    public int getScheduleSplitBatchSize()
    {
        return scheduleSplitBatchSize;
    }

    @Config("query.schedule-split-batch-size")
    public QueryManagerConfig setScheduleSplitBatchSize(int scheduleSplitBatchSize)
    {
        this.scheduleSplitBatchSize = scheduleSplitBatchSize;
        return this;
    }

    @Min(1)
    public int getMinScheduleSplitBatchSize()
    {
        return minScheduleSplitBatchSize;
    }

    @Config("query.min-schedule-split-batch-size")
    public QueryManagerConfig setMinScheduleSplitBatchSize(int minScheduleSplitBatchSize)
    {
        this.minScheduleSplitBatchSize = minScheduleSplitBatchSize;
        return this;
    }

    @Deprecated
    @Min(1)
    public int getMaxConcurrentQueries()
    {
        return maxConcurrentQueries;
    }

    @Deprecated
    @Config("query.max-concurrent-queries")
    public QueryManagerConfig setMaxConcurrentQueries(int maxConcurrentQueries)
    {
        this.maxConcurrentQueries = maxConcurrentQueries;
        return this;
    }

    @Deprecated
    @Min(1)
    public int getMaxQueuedQueries()
    {
        return maxQueuedQueries;
    }

    @Deprecated
    @Config("query.max-queued-queries")
    public QueryManagerConfig setMaxQueuedQueries(int maxQueuedQueries)
    {
        this.maxQueuedQueries = maxQueuedQueries;
        return this;
    }

    public boolean isDeterminePartitionCountForWriteEnabled()
    {
        return determinePartitionCountForWriteEnabled;
    }

    @Config("query.determine-partition-count-for-write-enabled")
    @ConfigDescription("Determine the number of partitions based on amount of data read and processed by the query for write queries")
    public QueryManagerConfig setDeterminePartitionCountForWriteEnabled(boolean determinePartitionCountForWriteEnabled)
    {
        this.determinePartitionCountForWriteEnabled = determinePartitionCountForWriteEnabled;
        return this;
    }

    public boolean isDirectTrinoClientFaultTolerantExecutionEnabled()
    {
        return directTrinoClientFaultTolerantExecutionEnabled;
    }

    @Config("direct-trino-client.fault-tolerant-execution-enabled")
    @ConfigDescription("Allow DirectTrinoClient to consume results of queries running under fault-tolerant execution; when disabled such queries are forced to retry_policy=NONE")
    public QueryManagerConfig setDirectTrinoClientFaultTolerantExecutionEnabled(boolean directTrinoClientFaultTolerantExecutionEnabled)
    {
        this.directTrinoClientFaultTolerantExecutionEnabled = directTrinoClientFaultTolerantExecutionEnabled;
        return this;
    }

    @Min(1)
    public int getMaxHashPartitionCount()
    {
        return maxHashPartitionCount;
    }

    @Config("query.max-hash-partition-count")
    @LegacyConfig("query.hash-partition-count")
    @ConfigDescription("Maximum number of partitions for distributed joins and aggregations")
    public QueryManagerConfig setMaxHashPartitionCount(int maxHashPartitionCount)
    {
        this.maxHashPartitionCount = maxHashPartitionCount;
        return this;
    }

    @Min(1)
    public int getMinHashPartitionCount()
    {
        return minHashPartitionCount;
    }

    @Config("query.min-hash-partition-count")
    @ConfigDescription("Minimum number of partitions for distributed joins and aggregations")
    public QueryManagerConfig setMinHashPartitionCount(int minHashPartitionCount)
    {
        this.minHashPartitionCount = minHashPartitionCount;
        return this;
    }

    @Min(1)
    public int getMinHashPartitionCountForWrite()
    {
        return minHashPartitionCountForWrite;
    }

    @Config("query.min-hash-partition-count-for-write")
    @ConfigDescription("Minimum number of partitions for distributed joins and aggregations in write queries")
    public QueryManagerConfig setMinHashPartitionCountForWrite(int minHashPartitionCountForWrite)
    {
        this.minHashPartitionCountForWrite = minHashPartitionCountForWrite;
        return this;
    }

    @Min(1)
    public int getMaxWriterTaskCount()
    {
        return maxWriterTaskCount;
    }

    @Config("query.max-writer-task-count")
    @ConfigDescription("Maximum number of tasks that will participate in writing data")
    public QueryManagerConfig setMaxWriterTaskCount(int maxWritersNodesCount)
    {
        this.maxWriterTaskCount = maxWritersNodesCount;
        return this;
    }

    @NotNull
    public Duration getMinQueryExpireAge()
    {
        return minQueryExpireAge;
    }

    @Config("query.min-expire-age")
    public QueryManagerConfig setMinQueryExpireAge(Duration minQueryExpireAge)
    {
        this.minQueryExpireAge = minQueryExpireAge;
        return this;
    }

    @Min(0)
    public int getMaxQueryHistory()
    {
        return maxQueryHistory;
    }

    @Config("query.max-history")
    public QueryManagerConfig setMaxQueryHistory(int maxQueryHistory)
    {
        this.maxQueryHistory = maxQueryHistory;
        return this;
    }

    @Min(0)
    @Max(1_000_000_000)
    public int getMaxQueryLength()
    {
        return maxQueryLength;
    }

    @Config("query.max-length")
    public QueryManagerConfig setMaxQueryLength(int maxQueryLength)
    {
        this.maxQueryLength = maxQueryLength;
        return this;
    }

    @Min(1)
    public int getMaxStageCount()
    {
        return maxStageCount;
    }

    @Config("query.max-stage-count")
    public QueryManagerConfig setMaxStageCount(int maxStageCount)
    {
        this.maxStageCount = maxStageCount;
        return this;
    }

    @Min(1)
    public int getMaxInitialPlanNodes()
    {
        return maxInitialPlanNodes;
    }

    @Config("query.max-initial-plan-nodes")
    @ConfigDescription("Maximum number of nodes in the query plan before optimization")
    public QueryManagerConfig setMaxInitialPlanNodes(int maxInitialPlanNodes)
    {
        this.maxInitialPlanNodes = maxInitialPlanNodes;
        return this;
    }

    @Min(1)
    public int getStageCountWarningThreshold()
    {
        return stageCountWarningThreshold;
    }

    @Config("query.stage-count-warning-threshold")
    @ConfigDescription("Emit a warning when stage count exceeds this threshold")
    public QueryManagerConfig setStageCountWarningThreshold(int stageCountWarningThreshold)
    {
        this.stageCountWarningThreshold = stageCountWarningThreshold;
        return this;
    }

    @MinDuration("1s")
    @NotNull
    public Duration getClientTimeout()
    {
        return clientTimeout;
    }

    @Config("query.client.timeout")
    public QueryManagerConfig setClientTimeout(Duration clientTimeout)
    {
        this.clientTimeout = clientTimeout;
        return this;
    }

    @Min(1)
    public int getQueryManagerExecutorPoolSize()
    {
        return queryManagerExecutorPoolSize;
    }

    @Config("query.manager-executor-pool-size")
    public QueryManagerConfig setQueryManagerExecutorPoolSize(String queryManagerExecutorPoolSize)
    {
        this.queryManagerExecutorPoolSize = ThreadCountParser.DEFAULT.parse(queryManagerExecutorPoolSize);
        return this;
    }

    @Min(1)
    public int getQueryExecutorPoolSize()
    {
        return queryExecutorPoolSize;
    }

    @Config("query.executor-pool-size")
    public QueryManagerConfig setQueryExecutorPoolSize(String queryExecutorPoolSize)
    {
        this.queryExecutorPoolSize = ThreadCountParser.DEFAULT.parse(queryExecutorPoolSize);
        return this;
    }

    public boolean isQueryExecutorVirtualThreadsEnabled()
    {
        return queryExecutorVirtualThreadsEnabled;
    }

    @Config("query.executor-virtual-threads-enabled")
    @ConfigDescription("Run query scheduling on virtual threads")
    public QueryManagerConfig setQueryExecutorVirtualThreadsEnabled(boolean queryExecutorVirtualThreadsEnabled)
    {
        this.queryExecutorVirtualThreadsEnabled = queryExecutorVirtualThreadsEnabled;
        return this;
    }

    @Min(1)
    public int getMaxStateMachineCallbackThreads()
    {
        return maxStateMachineCallbackThreads;
    }

    @Config("query.max-state-machine-callback-threads")
    @ConfigDescription("The maximum number of threads allowed to run query and stage state machine listener callbacks concurrently for each query")
    public QueryManagerConfig setMaxStateMachineCallbackThreads(String maxStateMachineCallbackThreads)
    {
        this.maxStateMachineCallbackThreads = ThreadCountParser.DEFAULT.parse(maxStateMachineCallbackThreads);
        return this;
    }

    @Min(1)
    public int getMaxSplitManagerCallbackThreads()
    {
        return maxSplitManagerCallbackThreads;
    }

    @Config("query.max-split-manager-callback-threads")
    @ConfigDescription("The maximum number of threads allowed to run splits generation callbacks concurrently")
    public QueryManagerConfig setMaxSplitManagerCallbackThreads(String maxSplitManagerCallbackThreads)
    {
        this.maxSplitManagerCallbackThreads = ThreadCountParser.DEFAULT.parse(maxSplitManagerCallbackThreads);
        return this;
    }

    @NotNull
    @MinDuration("1s")
    public Duration getRemoteTaskMaxErrorDuration()
    {
        return remoteTaskMaxErrorDuration;
    }

    @Config("query.remote-task.max-error-duration")
    public QueryManagerConfig setRemoteTaskMaxErrorDuration(Duration remoteTaskMaxErrorDuration)
    {
        this.remoteTaskMaxErrorDuration = remoteTaskMaxErrorDuration;
        return this;
    }

    @NotNull
    public Duration getQueryMaxRunTime()
    {
        return queryMaxRunTime;
    }

    @Config("query.max-run-time")
    public QueryManagerConfig setQueryMaxRunTime(Duration queryMaxRunTime)
    {
        this.queryMaxRunTime = queryMaxRunTime;
        return this;
    }

    @NotNull
    public Duration getQueryMaxExecutionTime()
    {
        return queryMaxExecutionTime;
    }

    @Config("query.max-execution-time")
    public QueryManagerConfig setQueryMaxExecutionTime(Duration queryMaxExecutionTime)
    {
        this.queryMaxExecutionTime = queryMaxExecutionTime;
        return this;
    }

    @NotNull
    public Duration getQueryMaxPlanningTime()
    {
        return queryMaxPlanningTime;
    }

    @Config("query.max-planning-time")
    public QueryManagerConfig setQueryMaxPlanningTime(Duration queryMaxPlanningTime)
    {
        this.queryMaxPlanningTime = queryMaxPlanningTime;
        return this;
    }

    @NotNull
    @MinDuration("1ns")
    public Duration getQueryMaxCpuTime()
    {
        return queryMaxCpuTime;
    }

    @Config("query.max-cpu-time")
    public QueryManagerConfig setQueryMaxCpuTime(Duration queryMaxCpuTime)
    {
        this.queryMaxCpuTime = queryMaxCpuTime;
        return this;
    }

    @NotNull
    public Optional<DataSize> getQueryMaxScanPhysicalBytes()
    {
        return queryMaxScanPhysicalBytes;
    }

    @Config("query.max-scan-physical-bytes")
    public QueryManagerConfig setQueryMaxScanPhysicalBytes(DataSize queryMaxScanPhysicalBytes)
    {
        this.queryMaxScanPhysicalBytes = Optional.ofNullable(queryMaxScanPhysicalBytes);
        return this;
    }

    @NotNull
    public Optional<DataSize> getQueryMaxWritePhysicalSize()
    {
        return queryMaxWritePhysicalSize;
    }

    @Config("query.max-write-physical-size")
    public QueryManagerConfig setQueryMaxWritePhysicalSize(DataSize queryMaxWritePhysicalSize)
    {
        this.queryMaxWritePhysicalSize = Optional.ofNullable(queryMaxWritePhysicalSize);
        return this;
    }

    @NotNull
    public Optional<@MinDataSize("1MB") DataSize> getQueryMaxOutputDataSize()
    {
        return queryMaxOutputDataSize;
    }

    @Config("query.max-output-data-size")
    public QueryManagerConfig setQueryMaxOutputDataSize(DataSize queryMaxOutputDataSize)
    {
        this.queryMaxOutputDataSize = Optional.ofNullable(queryMaxOutputDataSize);
        return this;
    }

    @Min(1)
    public int getQueryReportedRuleStatsLimit()
    {
        return queryReportedRuleStatsLimit;
    }

    @Config("query.reported-rule-stats-limit")
    public QueryManagerConfig setQueryReportedRuleStatsLimit(int queryReportedRuleStatsLimit)
    {
        this.queryReportedRuleStatsLimit = queryReportedRuleStatsLimit;
        return this;
    }

    @Min(1)
    public int getDispatcherQueryPoolSize()
    {
        return dispatcherQueryPoolSize;
    }

    @Config("query.dispatcher-query-pool-size")
    public QueryManagerConfig setDispatcherQueryPoolSize(String dispatcherQueryPoolSize)
    {
        this.dispatcherQueryPoolSize = ThreadCountParser.DEFAULT.parse(dispatcherQueryPoolSize);
        return this;
    }

    @Min(1)
    public int getRemoteTaskMaxCallbackThreads()
    {
        return remoteTaskMaxCallbackThreads;
    }

    @Config("query.remote-task.max-callback-threads")
    public QueryManagerConfig setRemoteTaskMaxCallbackThreads(String remoteTaskMaxCallbackThreads)
    {
        this.remoteTaskMaxCallbackThreads = ThreadCountParser.DEFAULT.parse(remoteTaskMaxCallbackThreads);
        return this;
    }

    @NotNull
    public String getQueryExecutionPolicy()
    {
        return queryExecutionPolicy;
    }

    @Config("query.execution-policy")
    public QueryManagerConfig setQueryExecutionPolicy(String queryExecutionPolicy)
    {
        this.queryExecutionPolicy = queryExecutionPolicy;
        return this;
    }

    @Min(1)
    public int getRequiredWorkers()
    {
        return requiredWorkers;
    }

    @Config("query-manager.required-workers")
    @ConfigDescription("Minimum number of active workers that must be available before a query will start")
    public QueryManagerConfig setRequiredWorkers(int requiredWorkers)
    {
        this.requiredWorkers = requiredWorkers;
        return this;
    }

    @NotNull
    public Duration getRequiredWorkersMaxWait()
    {
        return requiredWorkersMaxWait;
    }

    @Config("query-manager.required-workers-max-wait")
    @ConfigDescription("Maximum time to wait for minimum number of workers before the query is failed")
    public QueryManagerConfig setRequiredWorkersMaxWait(Duration requiredWorkersMaxWait)
    {
        this.requiredWorkersMaxWait = requiredWorkersMaxWait;
        return this;
    }

    @NotNull
    public RetryPolicy getRetryPolicy()
    {
        return retryPolicy;
    }

    @Config("retry-policy")
    public QueryManagerConfig setRetryPolicy(RetryPolicy retryPolicy)
    {
        this.retryPolicy = retryPolicy;
        return this;
    }

    public Set<RetryPolicy> getAllowedRetryPolicies()
    {
        return allowedRetryPolicies;
    }

    @Config("retry-policy.allowed")
    @ConfigDescription("Retry policies that are allowed to be used")
    public QueryManagerConfig setAllowedRetryPolicies(Set<RetryPolicy> allowedRetryPolicies)
    {
        this.allowedRetryPolicies = ImmutableSet.copyOf(allowedRetryPolicies);
        return this;
    }

    @AssertTrue(message = "Selected retry policy not present in retry-policy.allowed list")
    public boolean isRetryPolicyAllowed()
    {
        return allowedRetryPolicies.contains(retryPolicy);
    }

    @Min(0)
    public int getQueryRetryAttempts()
    {
        return queryRetryAttempts;
    }

    @Config("query-retry-attempts")
    public QueryManagerConfig setQueryRetryAttempts(int queryRetryAttempts)
    {
        this.queryRetryAttempts = queryRetryAttempts;
        return this;
    }

    @Min(0)
    @Max(MAX_TASK_RETRY_ATTEMPTS)
    public int getTaskRetryAttemptsPerTask()
    {
        return taskRetryAttemptsPerTask;
    }

    @Config("task-retry-attempts-per-task")
    public QueryManagerConfig setTaskRetryAttemptsPerTask(int taskRetryAttemptsPerTask)
    {
        this.taskRetryAttemptsPerTask = taskRetryAttemptsPerTask;
        return this;
    }

    @NotNull
    public Duration getRetryInitialDelay()
    {
        return retryInitialDelay;
    }

    @Config("retry-initial-delay")
    @ConfigDescription("Initial delay before initiating a retry attempt. Delay increases exponentially for each subsequent attempt up to 'retry_max_delay'")
    public QueryManagerConfig setRetryInitialDelay(Duration retryInitialDelay)
    {
        this.retryInitialDelay = retryInitialDelay;
        return this;
    }

    @NotNull
    public Duration getRetryMaxDelay()
    {
        return retryMaxDelay;
    }

    @Config("retry-max-delay")
    @ConfigDescription("Maximum delay before initiating a retry attempt. Delay increases exponentially for each subsequent attempt starting from 'retry_initial_delay'")
    public QueryManagerConfig setRetryMaxDelay(Duration retryMaxDelay)
    {
        this.retryMaxDelay = retryMaxDelay;
        return this;
    }

    public double getRetryDelayScaleFactor()
    {
        return retryDelayScaleFactor;
    }

    @Config("retry-delay-scale-factor")
    @ConfigDescription("Factor by which retry delay is scaled on subsequent failures")
    public QueryManagerConfig setRetryDelayScaleFactor(double retryDelayScaleFactor)
    {
        checkArgument(retryDelayScaleFactor >= 1.0, "retry-delay-scale-factor must be greater than or equal to 1");
        this.retryDelayScaleFactor = retryDelayScaleFactor;
        return this;
    }

    @NotNull
    public CheckpointMode getCheckpointMode()
    {
        return checkpointMode;
    }

    @Config("query.checkpoints.mode")
    @ConfigDescription("Which intermediate results of a query with retry policy QUERY to store, so that a failure only repeats the work after them")
    public QueryManagerConfig setCheckpointMode(CheckpointMode checkpointMode)
    {
        this.checkpointMode = checkpointMode;
        return this;
    }

    @NotNull
    public Optional<DataSize> getCheckpointMinWork()
    {
        return checkpointMinWork;
    }

    @Config("query.checkpoints.min-work")
    @ConfigDescription("Estimated amount of data that operators must process after one checkpoint before the next one is worthwhile. By default the mode decides")
    public QueryManagerConfig setCheckpointMinWork(DataSize checkpointMinWork)
    {
        this.checkpointMinWork = Optional.ofNullable(checkpointMinWork);
        return this;
    }

    @NotNull
    public Optional<@DecimalMin("0.0") Double> getCheckpointMaxWriteRatio()
    {
        return checkpointMaxWriteRatio;
    }

    @Config("query.checkpoints.max-write-ratio")
    @ConfigDescription("Largest estimated size of a checkpoint, relative to the work before it and to the work after it. By default the mode decides")
    public QueryManagerConfig setCheckpointMaxWriteRatio(Double checkpointMaxWriteRatio)
    {
        this.checkpointMaxWriteRatio = Optional.ofNullable(checkpointMaxWriteRatio);
        return this;
    }

    @Min(1)
    public int getMaxTasksWaitingForExecutionPerQuery()
    {
        return maxTasksWaitingForExecutionPerQuery;
    }

    @Config("max-tasks-waiting-for-execution-per-query")
    @ConfigDescription("Maximum number of tasks waiting to be scheduled per query. Split enumeration is paused by the scheduler when this threshold is crossed")
    public QueryManagerConfig setMaxTasksWaitingForExecutionPerQuery(int maxTasksWaitingForExecutionPerQuery)
    {
        this.maxTasksWaitingForExecutionPerQuery = maxTasksWaitingForExecutionPerQuery;
        return this;
    }

    @Min(1)
    public int getMaxTasksWaitingForNodePerQuery()
    {
        return maxTasksWaitingForNodePerQuery;
    }

    @Config("max-tasks-waiting-for-node-per-query")
    @LegacyConfig("max-tasks-waiting-for-node-per-stage") // TODO drop this alltogether in couple releases as name is misleading
    @ConfigDescription("Maximum possible number of tasks waiting for node allocation per query before scheduling of new tasks for query is paused")
    public QueryManagerConfig setMaxTasksWaitingForNodePerQuery(int maxTasksWaitingForNodePerQuery)
    {
        this.maxTasksWaitingForNodePerQuery = maxTasksWaitingForNodePerQuery;
        return this;
    }

    public boolean isEnabledAdaptiveTaskRequestSize()
    {
        return enabledAdaptiveTaskRequestSize;
    }

    @Config("query.remote-task.enable-adaptive-request-size")
    public QueryManagerConfig setEnabledAdaptiveTaskRequestSize(boolean enabledAdaptiveTaskRequestSize)
    {
        this.enabledAdaptiveTaskRequestSize = enabledAdaptiveTaskRequestSize;
        return this;
    }

    @NotNull
    public DataSize getMaxRemoteTaskRequestSize()
    {
        return maxRemoteTaskRequestSize;
    }

    @Config("query.remote-task.max-request-size")
    public QueryManagerConfig setMaxRemoteTaskRequestSize(DataSize maxRemoteTaskRequestSize)
    {
        this.maxRemoteTaskRequestSize = maxRemoteTaskRequestSize;
        return this;
    }

    @NotNull
    public DataSize getRemoteTaskRequestSizeHeadroom()
    {
        return remoteTaskRequestSizeHeadroom;
    }

    @Config("query.remote-task.request-size-headroom")
    public QueryManagerConfig setRemoteTaskRequestSizeHeadroom(DataSize remoteTaskRequestSizeHeadroom)
    {
        this.remoteTaskRequestSizeHeadroom = remoteTaskRequestSizeHeadroom;
        return this;
    }

    @Min(1)
    public int getRemoteTaskGuaranteedSplitPerTask()
    {
        return remoteTaskGuaranteedSplitPerTask;
    }

    @Config("query.remote-task.guaranteed-splits-per-task")
    public QueryManagerConfig setRemoteTaskGuaranteedSplitPerTask(int remoteTaskGuaranteedSplitPerTask)
    {
        this.remoteTaskGuaranteedSplitPerTask = remoteTaskGuaranteedSplitPerTask;
        return this;
    }

    public int getFaultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeGrowthPeriod()
    {
        return faultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeGrowthPeriod;
    }

    @Config("fault-tolerant-execution-arbitrary-distribution-compute-task-target-size-growth-period")
    @ConfigDescription("The number of tasks created for any given non-writer stage of arbitrary distribution before task size is increased")
    public QueryManagerConfig setFaultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeGrowthPeriod(int faultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeGrowthPeriod)
    {
        this.faultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeGrowthPeriod = faultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeGrowthPeriod;
        return this;
    }

    @Min(1)
    public double getFaultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeGrowthFactor()
    {
        return faultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeGrowthFactor;
    }

    @Config("fault-tolerant-execution-arbitrary-distribution-compute-task-target-size-growth-factor")
    @ConfigDescription("Growth factor for adaptive sizing of non-writer tasks of arbitrary distribution for fault-tolerant execution")
    public QueryManagerConfig setFaultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeGrowthFactor(double faultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeGrowthFactor)
    {
        this.faultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeGrowthFactor = faultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeGrowthFactor;
        return this;
    }

    @NotNull
    public DataSize getFaultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeMin()
    {
        return faultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeMin;
    }

    @Config("fault-tolerant-execution-arbitrary-distribution-compute-task-target-size-min")
    @ConfigDescription("Initial/min target input size for non-writer tasks of arbitrary distribution of fault-tolerant execution")
    public QueryManagerConfig setFaultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeMin(DataSize faultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeMin)
    {
        this.faultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeMin = faultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeMin;
        return this;
    }

    @NotNull
    public DataSize getFaultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeMax()
    {
        return faultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeMax;
    }

    @Config("fault-tolerant-execution-arbitrary-distribution-compute-task-target-size-max")
    @ConfigDescription("Max target input size for non-writer task of arbitrary distribution of fault-tolerant execution")
    public QueryManagerConfig setFaultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeMax(DataSize faultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeMax)
    {
        this.faultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeMax = faultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeMax;
        return this;
    }

    public int getFaultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeGrowthPeriod()
    {
        return faultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeGrowthPeriod;
    }

    @Config("fault-tolerant-execution-arbitrary-distribution-write-task-target-size-growth-period")
    @ConfigDescription("The number of tasks created for any given writer stage of arbitrary distribution before task size is increased")
    public QueryManagerConfig setFaultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeGrowthPeriod(int faultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeGrowthPeriod)
    {
        this.faultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeGrowthPeriod = faultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeGrowthPeriod;
        return this;
    }

    @Min(1)
    public double getFaultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeGrowthFactor()
    {
        return faultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeGrowthFactor;
    }

    @Config("fault-tolerant-execution-arbitrary-distribution-write-task-target-size-growth-factor")
    @ConfigDescription("Growth factor for adaptive sizing of writer tasks of arbitrary distribution for fault-tolerant execution")
    public QueryManagerConfig setFaultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeGrowthFactor(double faultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeGrowthFactor)
    {
        this.faultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeGrowthFactor = faultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeGrowthFactor;
        return this;
    }

    @NotNull
    public DataSize getFaultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeMin()
    {
        return faultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeMin;
    }

    @Config("fault-tolerant-execution-arbitrary-distribution-write-task-target-size-min")
    @ConfigDescription("Initial/min target input size for writer tasks of arbitrary distribution of fault-tolerant execution")
    public QueryManagerConfig setFaultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeMin(DataSize faultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeMin)
    {
        this.faultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeMin = faultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeMin;
        return this;
    }

    @NotNull
    public DataSize getFaultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeMax()
    {
        return faultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeMax;
    }

    @Config("fault-tolerant-execution-arbitrary-distribution-write-task-target-size-max")
    @ConfigDescription("Max target input size for writer tasks of arbitrary distribution of fault-tolerant execution")
    public QueryManagerConfig setFaultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeMax(DataSize faultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeMax)
    {
        this.faultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeMax = faultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeMax;
        return this;
    }

    @NotNull
    public DataSize getFaultTolerantExecutionHashDistributionComputeTaskTargetSize()
    {
        return faultTolerantExecutionHashDistributionComputeTaskTargetSize;
    }

    @Config("fault-tolerant-execution-hash-distribution-compute-task-target-size")
    @ConfigDescription("Target input size for non-writer tasks of hash distribution of fault-tolerant execution")
    public QueryManagerConfig setFaultTolerantExecutionHashDistributionComputeTaskTargetSize(DataSize faultTolerantExecutionHashDistributionComputeTaskTargetSize)
    {
        this.faultTolerantExecutionHashDistributionComputeTaskTargetSize = faultTolerantExecutionHashDistributionComputeTaskTargetSize;
        return this;
    }

    @NotNull
    public Ratio getFaultTolerantExecutionHashDistributionComputeTasksToNodesMinRatio()
    {
        return faultTolerantExecutionHashDistributionComputeTasksToNodesMinRatio;
    }

    @Config("fault-tolerant-execution-hash-distribution-compute-task-to-node-min-ratio")
    @ConfigDescription("Minimal ratio of tasks count vs cluster nodes count for hash distributed compute stage in fault-tolerant execution")
    public QueryManagerConfig setFaultTolerantExecutionHashDistributionComputeTasksToNodesMinRatio(Ratio faultTolerantExecutionHashDistributionComputeTasksToNodesMinRatio)
    {
        this.faultTolerantExecutionHashDistributionComputeTasksToNodesMinRatio = faultTolerantExecutionHashDistributionComputeTasksToNodesMinRatio;
        return this;
    }

    @NotNull
    public DataSize getFaultTolerantExecutionHashDistributionWriteTaskTargetSize()
    {
        return faultTolerantExecutionHashDistributionWriteTaskTargetSize;
    }

    @Config("fault-tolerant-execution-hash-distribution-write-task-target-size")
    @ConfigDescription("Target input size of writer tasks of hash distribution of fault-tolerant execution")
    public QueryManagerConfig setFaultTolerantExecutionHashDistributionWriteTaskTargetSize(DataSize faultTolerantExecutionHashDistributionWriteTaskTargetSize)
    {
        this.faultTolerantExecutionHashDistributionWriteTaskTargetSize = faultTolerantExecutionHashDistributionWriteTaskTargetSize;
        return this;
    }

    @NotNull
    public Ratio getFaultTolerantExecutionHashDistributionWriteTasksToNodesMinRatio()
    {
        return faultTolerantExecutionHashDistributionWriteTasksToNodesMinRatio;
    }

    @Config("fault-tolerant-execution-hash-distribution-write-task-to-node-min-ratio")
    @ConfigDescription("Minimal ratio of tasks count vs cluster nodes count for hash distributed writer stage in fault-tolerant execution")
    public QueryManagerConfig setFaultTolerantExecutionHashDistributionWriteTasksToNodesMinRatio(Ratio faultTolerantExecutionHashDistributionWriteTasksToNodesMinRatio)
    {
        this.faultTolerantExecutionHashDistributionWriteTasksToNodesMinRatio = faultTolerantExecutionHashDistributionWriteTasksToNodesMinRatio;
        return this;
    }

    @Min(1)
    public int getFaultTolerantExecutionHashDistributionWriteTaskTargetMaxCount()
    {
        return faultTolerantExecutionHashDistributionWriteTaskTargetMaxCount;
    }

    @Config("fault-tolerant-execution-hash-distribution-write-task-target-max-count")
    @ConfigDescription("Soft upper bound on number of writer tasks in a stage of hash distribution of fault-tolerant execution")
    public QueryManagerConfig setFaultTolerantExecutionHashDistributionWriteTaskTargetMaxCount(int faultTolerantExecutionHashDistributionWriteTaskTargetMaxCount)
    {
        this.faultTolerantExecutionHashDistributionWriteTaskTargetMaxCount = faultTolerantExecutionHashDistributionWriteTaskTargetMaxCount;
        return this;
    }

    @MinDataSize("1MB")
    public DataSize getFaultTolerantExecutionStandardSplitSize()
    {
        return faultTolerantExecutionStandardSplitSize;
    }

    @Config("fault-tolerant-execution-standard-split-size")
    @ConfigDescription("Standard split size for a single fault tolerant task (split weight aware)")
    public QueryManagerConfig setFaultTolerantExecutionStandardSplitSize(DataSize faultTolerantExecutionStandardSplitSize)
    {
        this.faultTolerantExecutionStandardSplitSize = faultTolerantExecutionStandardSplitSize;
        return this;
    }

    @Min(1)
    public int getFaultTolerantExecutionMaxTaskSplitCount()
    {
        return faultTolerantExecutionMaxTaskSplitCount;
    }

    @Config("fault-tolerant-execution-max-task-split-count")
    @ConfigDescription("Maximal number of splits for a single fault tolerant task (count based)")
    public QueryManagerConfig setFaultTolerantExecutionMaxTaskSplitCount(int faultTolerantExecutionMaxTaskSplitCount)
    {
        this.faultTolerantExecutionMaxTaskSplitCount = faultTolerantExecutionMaxTaskSplitCount;
        return this;
    }

    @NotNull
    public DataSize getFaultTolerantExecutionTaskDescriptorStorageMaxMemory()
    {
        return faultTolerantExecutionTaskDescriptorStorageMaxMemory;
    }

    @Config("fault-tolerant-execution-task-descriptor-storage-max-memory")
    @ConfigDescription("Maximum amount of memory to be used to store task descriptors for fault tolerant queries on coordinator")
    public QueryManagerConfig setFaultTolerantExecutionTaskDescriptorStorageMaxMemory(DataSize faultTolerantExecutionTaskDescriptorStorageMaxMemory)
    {
        this.faultTolerantExecutionTaskDescriptorStorageMaxMemory = faultTolerantExecutionTaskDescriptorStorageMaxMemory;
        return this;
    }

    public DataSize getFaultTolerantExecutionTaskDescriptorStorageHighWaterMark()
    {
        return faultTolerantExecutionTaskDescriptorStorageHighWaterMark;
    }

    @Config("fault-tolerant-execution-task-descriptor-storage-high-water-mark")
    @ConfigDescription("Compress the storage when task descriptors in memory are above given data size")
    public QueryManagerConfig setFaultTolerantExecutionTaskDescriptorStorageHighWaterMark(DataSize faultTolerantExecutionTaskDescriptorStorageHighWaterMark)
    {
        this.faultTolerantExecutionTaskDescriptorStorageHighWaterMark = faultTolerantExecutionTaskDescriptorStorageHighWaterMark;
        return this;
    }

    public DataSize getFaultTolerantExecutionTaskDescriptorStorageLowWaterMark()
    {
        return faultTolerantExecutionTaskDescriptorStorageLowWaterMark;
    }

    @Config("fault-tolerant-execution-task-descriptor-storage-low-water-mark")
    @ConfigDescription("Do not compress the storage when tasks descriptors in memory are below given data size")
    public QueryManagerConfig setFaultTolerantExecutionTaskDescriptorStorageLowWaterMark(DataSize faultTolerantExecutionTaskDescriptorStorageLowWaterMark)
    {
        this.faultTolerantExecutionTaskDescriptorStorageLowWaterMark = faultTolerantExecutionTaskDescriptorStorageLowWaterMark;
        return this;
    }

    @Min(1)
    @Max(FAULT_TOLERANT_EXECUTION_MAX_PARTITION_COUNT_LIMIT)
    public int getFaultTolerantExecutionMaxPartitionCount()
    {
        return faultTolerantExecutionMaxPartitionCount;
    }

    @Config("fault-tolerant-execution-max-partition-count")
    @LegacyConfig("fault-tolerant-execution-partition-count")
    @ConfigDescription("Maximum number of partitions for distributed joins and aggregations executed with fault tolerant execution enabled")
    public QueryManagerConfig setFaultTolerantExecutionMaxPartitionCount(int faultTolerantExecutionMaxPartitionCount)
    {
        this.faultTolerantExecutionMaxPartitionCount = faultTolerantExecutionMaxPartitionCount;
        return this;
    }

    @Min(1)
    @Max(FAULT_TOLERANT_EXECUTION_MAX_PARTITION_COUNT_LIMIT)
    public int getFaultTolerantExecutionMinPartitionCount()
    {
        return faultTolerantExecutionMinPartitionCount;
    }

    @Config("fault-tolerant-execution-min-partition-count")
    @ConfigDescription("Minimum number of partitions for distributed joins and aggregations executed with fault tolerant execution enabled")
    public QueryManagerConfig setFaultTolerantExecutionMinPartitionCount(int faultTolerantExecutionMinPartitionCount)
    {
        this.faultTolerantExecutionMinPartitionCount = faultTolerantExecutionMinPartitionCount;
        return this;
    }

    @Min(1)
    @Max(FAULT_TOLERANT_EXECUTION_MAX_PARTITION_COUNT_LIMIT)
    public int getFaultTolerantExecutionMinPartitionCountForWrite()
    {
        return faultTolerantExecutionMinPartitionCountForWrite;
    }

    @Config("fault-tolerant-execution-min-partition-count-for-write")
    @ConfigDescription("Minimum number of partitions for distributed joins and aggregations in write queries executed with fault tolerant execution enabled")
    public QueryManagerConfig setFaultTolerantExecutionMinPartitionCountForWrite(int faultTolerantExecutionMinPartitionCountForWrite)
    {
        this.faultTolerantExecutionMinPartitionCountForWrite = faultTolerantExecutionMinPartitionCountForWrite;
        return this;
    }

    public boolean isFaultTolerantExecutionRuntimeAdaptivePartitioningEnabled()
    {
        return faultTolerantExecutionRuntimeAdaptivePartitioningEnabled;
    }

    @Config("fault-tolerant-execution-runtime-adaptive-partitioning-enabled")
    public QueryManagerConfig setFaultTolerantExecutionRuntimeAdaptivePartitioningEnabled(boolean faultTolerantExecutionRuntimeAdaptivePartitioningEnabled)
    {
        this.faultTolerantExecutionRuntimeAdaptivePartitioningEnabled = faultTolerantExecutionRuntimeAdaptivePartitioningEnabled;
        return this;
    }

    @Min(1)
    @Max(FAULT_TOLERANT_EXECUTION_MAX_PARTITION_COUNT_LIMIT)
    public int getFaultTolerantExecutionRuntimeAdaptivePartitioningPartitionCount()
    {
        return faultTolerantExecutionRuntimeAdaptivePartitioningPartitionCount;
    }

    @Config("fault-tolerant-execution-runtime-adaptive-partitioning-partition-count")
    @ConfigDescription("The partition count to use for runtime adaptive partitioning when enabled")
    public QueryManagerConfig setFaultTolerantExecutionRuntimeAdaptivePartitioningPartitionCount(int faultTolerantExecutionRuntimeAdaptivePartitioningPartitionCount)
    {
        this.faultTolerantExecutionRuntimeAdaptivePartitioningPartitionCount = faultTolerantExecutionRuntimeAdaptivePartitioningPartitionCount;
        return this;
    }

    public DataSize getFaultTolerantExecutionRuntimeAdaptivePartitioningMaxTaskSize()
    {
        return faultTolerantExecutionRuntimeAdaptivePartitioningMaxTaskSize;
    }

    @Config("fault-tolerant-execution-runtime-adaptive-partitioning-max-task-size")
    @ConfigDescription("Max average task input size when deciding runtime adaptive partitioning")
    public QueryManagerConfig setFaultTolerantExecutionRuntimeAdaptivePartitioningMaxTaskSize(DataSize faultTolerantExecutionRuntimeAdaptivePartitioningMaxTaskSize)
    {
        this.faultTolerantExecutionRuntimeAdaptivePartitioningMaxTaskSize = faultTolerantExecutionRuntimeAdaptivePartitioningMaxTaskSize;
        return this;
    }

    @NotNull
    @MaxRatio("1")
    public Ratio getFaultTolerantExecutionMinSourceStageProgress()
    {
        return faultTolerantExecutionMinSourceStageProgress;
    }

    @Config("fault-tolerant-execution-min-source-stage-progress")
    @ConfigDescription("Minimal progress of source stage to consider scheduling of parent stage")
    public QueryManagerConfig setFaultTolerantExecutionMinSourceStageProgress(Ratio faultTolerantExecutionMinSourceStageProgress)
    {
        this.faultTolerantExecutionMinSourceStageProgress = faultTolerantExecutionMinSourceStageProgress;
        return this;
    }

    public boolean isFaultTolerantExecutionSmallStageEstimationEnabled()
    {
        return faultTolerantExecutionSmallStageEstimationEnabled;
    }

    @Config("fault-tolerant-execution-small-stage-estimation-enabled")
    @ConfigDescription("Enable small stage estimation heuristic, used for more aggresive speculative stage scheduling")
    public QueryManagerConfig setFaultTolerantExecutionSmallStageEstimationEnabled(boolean faultTolerantExecutionSmallStageEstimationEnabled)
    {
        this.faultTolerantExecutionSmallStageEstimationEnabled = faultTolerantExecutionSmallStageEstimationEnabled;
        return this;
    }

    public DataSize getFaultTolerantExecutionSmallStageEstimationThreshold()
    {
        return faultTolerantExecutionSmallStageEstimationThreshold;
    }

    @Config("fault-tolerant-execution-small-stage-estimation-threshold")
    @ConfigDescription("Threshold until which stage is considered small")
    public QueryManagerConfig setFaultTolerantExecutionSmallStageEstimationThreshold(DataSize faultTolerantExecutionSmallStageEstimationThreshold)
    {
        this.faultTolerantExecutionSmallStageEstimationThreshold = faultTolerantExecutionSmallStageEstimationThreshold;
        return this;
    }

    @DecimalMin("1.0")
    public double getFaultTolerantExecutionSmallStageSourceSizeMultiplier()
    {
        return faultTolerantExecutionSmallStageSourceSizeMultiplier;
    }

    @Config("fault-tolerant-execution-small-stage-source-size-multiplier")
    @ConfigDescription("Multiplier used for heuristic estimation is stage is small; the bigger the more conservative estimation is")
    public QueryManagerConfig setFaultTolerantExecutionSmallStageSourceSizeMultiplier(double faultTolerantExecutionSmallStageSourceSizeMultiplier)
    {
        this.faultTolerantExecutionSmallStageSourceSizeMultiplier = faultTolerantExecutionSmallStageSourceSizeMultiplier;
        return this;
    }

    public boolean isFaultTolerantExecutionSmallStageRequireNoMorePartitions()
    {
        return faultTolerantExecutionSmallStageRequireNoMorePartitions;
    }

    @Config("fault-tolerant-execution-small-stage-require-no-more-partitions")
    @ConfigDescription("Is it required for all stage partitions (tasks) to be enumerated for stage to be used in heuristic to determine if parent stage is small")
    public QueryManagerConfig setFaultTolerantExecutionSmallStageRequireNoMorePartitions(boolean faultTolerantExecutionSmallStageRequireNoMorePartitions)
    {
        this.faultTolerantExecutionSmallStageRequireNoMorePartitions = faultTolerantExecutionSmallStageRequireNoMorePartitions;
        return this;
    }

    public boolean isFaultTolerantExecutionStageEstimationForEagerParentEnabled()
    {
        return faultTolerantExecutionStageEstimationForEagerParentEnabled;
    }

    @Config("fault-tolerant-execution-stage-estimation-for-eager-parent-enabled")
    @ConfigDescription("Enable aggressive stage output size estimation heuristic for children of stages to be executed eagerly")
    public QueryManagerConfig setFaultTolerantExecutionStageEstimationForEagerParentEnabled(boolean faultTolerantExecutionStageEstimationForEagerParentEnabled)
    {
        this.faultTolerantExecutionStageEstimationForEagerParentEnabled = faultTolerantExecutionStageEstimationForEagerParentEnabled;
        return this;
    }

    public boolean isFaultTolerantExecutionAdaptiveQueryPlanningEnabled()
    {
        return faultTolerantExecutionAdaptiveQueryPlanningEnabled;
    }

    @Config("fault-tolerant-execution-adaptive-query-planning-enabled")
    @ConfigDescription("Enable adaptive query planning for the fault tolerant execution")
    public QueryManagerConfig setFaultTolerantExecutionAdaptiveQueryPlanningEnabled(boolean faultTolerantExecutionSmallStageEstimationEnabled)
    {
        this.faultTolerantExecutionAdaptiveQueryPlanningEnabled = faultTolerantExecutionSmallStageEstimationEnabled;
        return this;
    }

    public boolean isFaultTolerantExecutionAdaptiveJoinReorderingEnabled()
    {
        return faultTolerantExecutionAdaptiveJoinReorderingEnabled;
    }

    @Config("fault-tolerant-execution-adaptive-join-reordering-enabled")
    @ConfigDescription("Reorder partitioned join based on run time stats in fault tolerant execution")
    public QueryManagerConfig setFaultTolerantExecutionAdaptiveJoinReorderingEnabled(boolean faultTolerantExecutionAdaptiveJoinReorderingEnabled)
    {
        this.faultTolerantExecutionAdaptiveJoinReorderingEnabled = faultTolerantExecutionAdaptiveJoinReorderingEnabled;
        return this;
    }

    @NotNull
    @MinRatio("1")
    public Ratio getFaultTolerantExecutionAdaptiveJoinReorderingSizeDifferenceRatio()
    {
        return faultTolerantExecutionAdaptiveJoinReorderingSizeDifferenceRatio;
    }

    @Config("fault-tolerant-execution-adaptive-join-reordering-size-difference-ratio")
    @ConfigDescription("The ratio of difference in estimated size of right and left side of join to consider reordering")
    public QueryManagerConfig setFaultTolerantExecutionAdaptiveJoinReorderingSizeDifferenceRatio(Ratio faultTolerantExecutionAdaptiveJoinReorderingSizeDifferenceRatio)
    {
        this.faultTolerantExecutionAdaptiveJoinReorderingSizeDifferenceRatio = faultTolerantExecutionAdaptiveJoinReorderingSizeDifferenceRatio;
        return this;
    }

    @NotNull
    public DataSize getFaultTolerantExecutionAdaptiveJoinReorderingMinSizeThreshold()
    {
        return faultTolerantExecutionAdaptiveJoinReorderingMinSizeThreshold;
    }

    @Config("fault-tolerant-execution-adaptive-join-reordering-min-size-threshold")
    @ConfigDescription("The minimum size of the right side of join to consider reordering")
    public QueryManagerConfig setFaultTolerantExecutionAdaptiveJoinReorderingMinSizeThreshold(DataSize faultTolerantExecutionAdaptiveJoinReorderingMinSizeThreshold)
    {
        this.faultTolerantExecutionAdaptiveJoinReorderingMinSizeThreshold = faultTolerantExecutionAdaptiveJoinReorderingMinSizeThreshold;
        return this;
    }

    public boolean isSourcePagesValidationEnabled()
    {
        return sourcePagesValidationEnabled;
    }

    @Config("source-pages-validation-enabled")
    @ConfigDescription("Runtime validation of blocks in source pages")
    public QueryManagerConfig setSourcePagesValidationEnabled(boolean sourcePagesValidationEnabled)
    {
        this.sourcePagesValidationEnabled = sourcePagesValidationEnabled;
        return this;
    }
}
