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

import com.google.common.collect.ImmutableMap;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.airlift.units.MaxRatio;
import io.airlift.units.MinRatio;
import io.airlift.units.Ratio;
import io.trino.operator.RetryPolicy;
import io.trino.sql.planner.CheckpointMode;
import jakarta.validation.constraints.AssertTrue;
import org.junit.jupiter.api.Test;

import java.util.EnumSet;
import java.util.Map;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.airlift.testing.ValidationAssertions.assertFailsValidation;
import static io.airlift.testing.ValidationAssertions.assertValidates;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.airlift.units.DataSize.Unit.TERABYTE;
import static io.trino.execution.QueryManagerConfig.AVAILABLE_HEAP_MEMORY;
import static io.trino.execution.QueryManagerConfig.DEFAULT_TASK_DESCRIPTOR_STORAGE_MAX_MEMORY;
import static io.trino.execution.QueryManagerConfig.FAULT_TOLERANT_EXECUTION_MAX_PARTITION_COUNT_LIMIT;
import static java.lang.Math.max;
import static java.lang.Math.round;
import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;

public class TestQueryManagerConfig
{
    @Test
    public void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(QueryManagerConfig.class)
                .setMinQueryExpireAge(new Duration(15, MINUTES))
                .setMaxQueryHistory(100)
                .setMaxQueryLength(1_000_000)
                .setMaxStageCount(150)
                .setMaxInitialPlanNodes(100_000)
                .setStageCountWarningThreshold(50)
                .setClientTimeout(new Duration(5, MINUTES))
                .setScheduleSplitBatchSize(1000)
                .setMinScheduleSplitBatchSize(100)
                .setMaxConcurrentQueries(1000)
                .setMaxQueuedQueries(5000)
                .setDeterminePartitionCountForWriteEnabled(false)
                .setDirectTrinoClientFaultTolerantExecutionEnabled(true)
                .setMaxHashPartitionCount(100)
                .setMinHashPartitionCount(4)
                .setMinHashPartitionCountForWrite(50)
                .setQueryManagerExecutorPoolSize("5")
                .setQueryExecutorPoolSize("1000")
                .setQueryExecutorVirtualThreadsEnabled(true)
                .setMaxStateMachineCallbackThreads("1")
                .setMaxSplitManagerCallbackThreads("100")
                .setRemoteTaskMaxErrorDuration(new Duration(1, MINUTES))
                .setRemoteTaskMaxCallbackThreads(Integer.toString(max(16, Runtime.getRuntime().availableProcessors())))
                .setQueryExecutionPolicy("phased")
                .setQueryMaxRunTime(new Duration(100, DAYS))
                .setQueryMaxExecutionTime(new Duration(100, DAYS))
                .setQueryMaxPlanningTime(new Duration(10, MINUTES))
                .setQueryMaxCpuTime(new Duration(1_000_000_000, DAYS))
                .setQueryReportedRuleStatsLimit(10)
                .setDispatcherQueryPoolSize(Integer.toString(max(50, Runtime.getRuntime().availableProcessors() * 10)))
                .setQueryMaxScanPhysicalBytes(null)
                .setQueryMaxWritePhysicalSize(null)
                .setQueryMaxOutputDataSize(null)
                .setRequiredWorkers(1)
                .setRequiredWorkersMaxWait(new Duration(5, MINUTES))
                .setRetryPolicy(RetryPolicy.NONE)
                .setAllowedRetryPolicies(EnumSet.allOf(RetryPolicy.class))
                .setQueryRetryAttempts(4)
                .setTaskRetryAttemptsPerTask(4)
                .setRetryInitialDelay(new Duration(10, SECONDS))
                .setRetryMaxDelay(new Duration(1, MINUTES))
                .setRetryDelayScaleFactor(2.0)
                .setCheckpointMode(CheckpointMode.OFF)
                .setCheckpointMinWork(null)
                .setCheckpointMaxWriteRatio(null)
                .setMaxTasksWaitingForExecutionPerQuery(10)
                .setMaxTasksWaitingForNodePerQuery(50)
                .setEnabledAdaptiveTaskRequestSize(true)
                .setMaxRemoteTaskRequestSize(DataSize.of(8, MEGABYTE))
                .setRemoteTaskRequestSizeHeadroom(DataSize.of(2, MEGABYTE))
                .setRemoteTaskGuaranteedSplitPerTask(3)
                .setFaultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeGrowthPeriod(64)
                .setFaultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeGrowthFactor(1.26)
                .setFaultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeMin(DataSize.of(512, MEGABYTE))
                .setFaultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeMax(DataSize.of(50, GIGABYTE))
                .setFaultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeGrowthPeriod(64)
                .setFaultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeGrowthFactor(1.26)
                .setFaultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeMin(DataSize.of(4, GIGABYTE))
                .setFaultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeMax(DataSize.of(50, GIGABYTE))
                .setFaultTolerantExecutionHashDistributionComputeTaskTargetSize(DataSize.of(512, MEGABYTE))
                .setFaultTolerantExecutionHashDistributionComputeTasksToNodesMinRatio(Ratio.of(2.0))
                .setFaultTolerantExecutionHashDistributionWriteTaskTargetSize(DataSize.of(4, GIGABYTE))
                .setFaultTolerantExecutionHashDistributionWriteTasksToNodesMinRatio(Ratio.of(2.0))
                .setFaultTolerantExecutionHashDistributionWriteTaskTargetMaxCount(2000)
                .setFaultTolerantExecutionStandardSplitSize(DataSize.of(64, MEGABYTE))
                .setFaultTolerantExecutionMaxTaskSplitCount(2048)
                .setFaultTolerantExecutionTaskDescriptorStorageMaxMemory(DataSize.ofBytes(round(AVAILABLE_HEAP_MEMORY * 0.15)))
                .setFaultTolerantExecutionTaskDescriptorStorageHighWaterMark(DataSize.ofBytes((long) (DEFAULT_TASK_DESCRIPTOR_STORAGE_MAX_MEMORY.toBytes() * 0.6)))
                .setFaultTolerantExecutionTaskDescriptorStorageLowWaterMark(DataSize.ofBytes((long) (DEFAULT_TASK_DESCRIPTOR_STORAGE_MAX_MEMORY.toBytes() * 0.4)))
                .setFaultTolerantExecutionMaxPartitionCount(50)
                .setFaultTolerantExecutionMinPartitionCount(4)
                .setFaultTolerantExecutionMinPartitionCountForWrite(50)
                .setFaultTolerantExecutionRuntimeAdaptivePartitioningEnabled(false)
                .setFaultTolerantExecutionRuntimeAdaptivePartitioningMaxTaskSize(DataSize.of(12, GIGABYTE))
                .setFaultTolerantExecutionRuntimeAdaptivePartitioningPartitionCount(FAULT_TOLERANT_EXECUTION_MAX_PARTITION_COUNT_LIMIT)
                .setFaultTolerantExecutionMinSourceStageProgress(Ratio.of(0.2))
                .setFaultTolerantExecutionSmallStageEstimationEnabled(true)
                .setFaultTolerantExecutionSmallStageEstimationThreshold(DataSize.of(20, GIGABYTE))
                .setFaultTolerantExecutionSmallStageSourceSizeMultiplier(1.2)
                .setFaultTolerantExecutionSmallStageRequireNoMorePartitions(false)
                .setFaultTolerantExecutionStageEstimationForEagerParentEnabled(true)
                .setFaultTolerantExecutionAdaptiveQueryPlanningEnabled(true)
                .setFaultTolerantExecutionAdaptiveJoinReorderingEnabled(false)
                .setFaultTolerantExecutionAdaptiveJoinReorderingMinSizeThreshold(DataSize.of(5, GIGABYTE))
                .setFaultTolerantExecutionAdaptiveJoinReorderingSizeDifferenceRatio(Ratio.of(1.5))
                .setMaxWriterTaskCount(100)
                .setSourcePagesValidationEnabled(true));
    }

    @Test
    public void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("query.client.timeout", "10s")
                .put("query.min-expire-age", "30s")
                .put("query.max-history", "10")
                .put("query.max-length", "10000")
                .put("query.max-stage-count", "12345")
                .put("query.max-initial-plan-nodes", "5000")
                .put("query.stage-count-warning-threshold", "12300")
                .put("query.schedule-split-batch-size", "99")
                .put("query.min-schedule-split-batch-size", "9")
                .put("query.max-concurrent-queries", "10")
                .put("query.max-queued-queries", "15")
                .put("query.determine-partition-count-for-write-enabled", "true")
                .put("direct-trino-client.fault-tolerant-execution-enabled", "false")
                .put("query.max-hash-partition-count", "16")
                .put("query.min-hash-partition-count", "2")
                .put("query.min-hash-partition-count-for-write", "88")
                .put("query.manager-executor-pool-size", "11")
                .put("query.executor-pool-size", "111")
                .put("query.executor-virtual-threads-enabled", "false")
                .put("query.max-state-machine-callback-threads", "112")
                .put("query.max-split-manager-callback-threads", "113")
                .put("query.remote-task.max-error-duration", "37s")
                .put("query.remote-task.max-callback-threads", "10")
                .put("query.execution-policy", "foo-bar-execution-policy")
                .put("query.max-run-time", "2h")
                .put("query.max-execution-time", "3h")
                .put("query.max-planning-time", "1h")
                .put("query.max-cpu-time", "2d")
                .put("query.reported-rule-stats-limit", "50")
                .put("query.dispatcher-query-pool-size", "151")
                .put("query.max-scan-physical-bytes", "1kB")
                .put("query.max-write-physical-size", "1TB")
                .put("query.max-output-data-size", "1TB")
                .put("query-manager.required-workers", "333")
                .put("query-manager.required-workers-max-wait", "33m")
                .put("retry-policy", "QUERY")
                .put("retry-policy.allowed", "QUERY,TASK")
                .put("query-retry-attempts", "0")
                .put("task-retry-attempts-per-task", "9")
                .put("retry-initial-delay", "1m")
                .put("retry-max-delay", "1h")
                .put("retry-delay-scale-factor", "2.3")
                .put("query.checkpoints.mode", "LIGHT")
                .put("query.checkpoints.min-work", "5GB")
                .put("query.checkpoints.max-write-ratio", "0.5")
                .put("max-tasks-waiting-for-execution-per-query", "22")
                .put("max-tasks-waiting-for-node-per-query", "3")
                .put("query.remote-task.enable-adaptive-request-size", "false")
                .put("query.remote-task.max-request-size", "10MB")
                .put("query.remote-task.request-size-headroom", "1MB")
                .put("query.remote-task.guaranteed-splits-per-task", "5")
                .put("fault-tolerant-execution-arbitrary-distribution-compute-task-target-size-growth-period", "11")
                .put("fault-tolerant-execution-arbitrary-distribution-compute-task-target-size-growth-factor", "2.2")
                .put("fault-tolerant-execution-arbitrary-distribution-compute-task-target-size-min", "555MB")
                .put("fault-tolerant-execution-arbitrary-distribution-compute-task-target-size-max", "5GB")
                .put("fault-tolerant-execution-arbitrary-distribution-write-task-target-size-growth-period", "25")
                .put("fault-tolerant-execution-arbitrary-distribution-write-task-target-size-growth-factor", "2.5")
                .put("fault-tolerant-execution-arbitrary-distribution-write-task-target-size-min", "6GB")
                .put("fault-tolerant-execution-arbitrary-distribution-write-task-target-size-max", "10GB")
                .put("fault-tolerant-execution-hash-distribution-compute-task-target-size", "1GB")
                .put("fault-tolerant-execution-hash-distribution-compute-task-to-node-min-ratio", "1.1")
                .put("fault-tolerant-execution-hash-distribution-write-task-target-size", "7GB")
                .put("fault-tolerant-execution-hash-distribution-write-task-to-node-min-ratio", "1.2")
                .put("fault-tolerant-execution-hash-distribution-write-task-target-max-count", "5000")
                .put("fault-tolerant-execution-standard-split-size", "33MB")
                .put("fault-tolerant-execution-max-task-split-count", "22")
                .put("fault-tolerant-execution-task-descriptor-storage-max-memory", "3GB")
                .put("fault-tolerant-execution-task-descriptor-storage-high-water-mark", "2GB")
                .put("fault-tolerant-execution-task-descriptor-storage-low-water-mark", "1GB")
                .put("fault-tolerant-execution-max-partition-count", "123")
                .put("fault-tolerant-execution-min-partition-count", "12")
                .put("fault-tolerant-execution-min-partition-count-for-write", "99")
                .put("fault-tolerant-execution-runtime-adaptive-partitioning-enabled", "true")
                .put("fault-tolerant-execution-runtime-adaptive-partitioning-partition-count", "888")
                .put("fault-tolerant-execution-runtime-adaptive-partitioning-max-task-size", "18GB")
                .put("fault-tolerant-execution-min-source-stage-progress", "0.3")
                .put("query.max-writer-task-count", "101")
                .put("fault-tolerant-execution-small-stage-estimation-enabled", "false")
                .put("fault-tolerant-execution-small-stage-estimation-threshold", "6GB")
                .put("fault-tolerant-execution-small-stage-source-size-multiplier", "1.6")
                .put("fault-tolerant-execution-small-stage-require-no-more-partitions", "true")
                .put("fault-tolerant-execution-stage-estimation-for-eager-parent-enabled", "false")
                .put("fault-tolerant-execution-adaptive-query-planning-enabled", "false")
                .put("fault-tolerant-execution-adaptive-join-reordering-enabled", "true")
                .put("fault-tolerant-execution-adaptive-join-reordering-min-size-threshold", "1GB")
                .put("fault-tolerant-execution-adaptive-join-reordering-size-difference-ratio", "2")
                .put("source-pages-validation-enabled", "false")
                .buildOrThrow();

        QueryManagerConfig expected = new QueryManagerConfig()
                .setMinQueryExpireAge(new Duration(30, SECONDS))
                .setMaxQueryHistory(10)
                .setMaxQueryLength(10000)
                .setMaxStageCount(12345)
                .setMaxInitialPlanNodes(5000)
                .setStageCountWarningThreshold(12300)
                .setClientTimeout(new Duration(10, SECONDS))
                .setScheduleSplitBatchSize(99)
                .setMinScheduleSplitBatchSize(9)
                .setMaxConcurrentQueries(10)
                .setMaxQueuedQueries(15)
                .setDeterminePartitionCountForWriteEnabled(true)
                .setDirectTrinoClientFaultTolerantExecutionEnabled(false)
                .setMaxHashPartitionCount(16)
                .setMinHashPartitionCount(2)
                .setMinHashPartitionCountForWrite(88)
                .setQueryManagerExecutorPoolSize("11")
                .setQueryExecutorPoolSize("111")
                .setQueryExecutorVirtualThreadsEnabled(false)
                .setMaxStateMachineCallbackThreads("112")
                .setMaxSplitManagerCallbackThreads("113")
                .setRemoteTaskMaxErrorDuration(new Duration(37, SECONDS))
                .setRemoteTaskMaxCallbackThreads("10")
                .setQueryExecutionPolicy("foo-bar-execution-policy")
                .setQueryMaxRunTime(new Duration(2, HOURS))
                .setQueryMaxExecutionTime(new Duration(3, HOURS))
                .setQueryMaxPlanningTime(new Duration(1, HOURS))
                .setQueryMaxCpuTime(new Duration(2, DAYS))
                .setQueryReportedRuleStatsLimit(50)
                .setDispatcherQueryPoolSize("151")
                .setQueryMaxScanPhysicalBytes(DataSize.of(1, KILOBYTE))
                .setQueryMaxWritePhysicalSize(DataSize.of(1, TERABYTE))
                .setQueryMaxOutputDataSize(DataSize.of(1, TERABYTE))
                .setRequiredWorkers(333)
                .setRequiredWorkersMaxWait(new Duration(33, MINUTES))
                .setRetryPolicy(RetryPolicy.QUERY)
                .setAllowedRetryPolicies(EnumSet.of(RetryPolicy.QUERY, RetryPolicy.TASK))
                .setQueryRetryAttempts(0)
                .setTaskRetryAttemptsPerTask(9)
                .setRetryInitialDelay(new Duration(1, MINUTES))
                .setRetryMaxDelay(new Duration(1, HOURS))
                .setRetryDelayScaleFactor(2.3)
                .setCheckpointMode(CheckpointMode.LIGHT)
                .setCheckpointMinWork(DataSize.of(5, GIGABYTE))
                .setCheckpointMaxWriteRatio(0.5)
                .setMaxTasksWaitingForExecutionPerQuery(22)
                .setMaxTasksWaitingForNodePerQuery(3)
                .setEnabledAdaptiveTaskRequestSize(false)
                .setMaxRemoteTaskRequestSize(DataSize.of(10, MEGABYTE))
                .setRemoteTaskRequestSizeHeadroom(DataSize.of(1, MEGABYTE))
                .setRemoteTaskGuaranteedSplitPerTask(5)
                .setFaultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeGrowthPeriod(11)
                .setFaultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeGrowthFactor(2.2)
                .setFaultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeMin(DataSize.of(555, MEGABYTE))
                .setFaultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeMax(DataSize.of(5, GIGABYTE))
                .setFaultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeGrowthPeriod(25)
                .setFaultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeGrowthFactor(2.5)
                .setFaultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeMin(DataSize.of(6, GIGABYTE))
                .setFaultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeMax(DataSize.of(10, GIGABYTE))
                .setFaultTolerantExecutionHashDistributionComputeTaskTargetSize(DataSize.of(1, GIGABYTE))
                .setFaultTolerantExecutionHashDistributionComputeTasksToNodesMinRatio(Ratio.of(1.1))
                .setFaultTolerantExecutionHashDistributionWriteTaskTargetSize(DataSize.of(7, GIGABYTE))
                .setFaultTolerantExecutionHashDistributionWriteTasksToNodesMinRatio(Ratio.of(1.2))
                .setFaultTolerantExecutionHashDistributionWriteTaskTargetMaxCount(5000)
                .setFaultTolerantExecutionStandardSplitSize(DataSize.of(33, MEGABYTE))
                .setFaultTolerantExecutionMaxTaskSplitCount(22)
                .setFaultTolerantExecutionTaskDescriptorStorageMaxMemory(DataSize.of(3, GIGABYTE))
                .setFaultTolerantExecutionTaskDescriptorStorageHighWaterMark(DataSize.of(2, GIGABYTE))
                .setFaultTolerantExecutionTaskDescriptorStorageLowWaterMark(DataSize.of(1, GIGABYTE))
                .setFaultTolerantExecutionMaxPartitionCount(123)
                .setFaultTolerantExecutionMinPartitionCount(12)
                .setFaultTolerantExecutionMinPartitionCountForWrite(99)
                .setFaultTolerantExecutionRuntimeAdaptivePartitioningEnabled(true)
                .setFaultTolerantExecutionRuntimeAdaptivePartitioningPartitionCount(888)
                .setFaultTolerantExecutionRuntimeAdaptivePartitioningMaxTaskSize(DataSize.of(18, GIGABYTE))
                .setFaultTolerantExecutionMinSourceStageProgress(Ratio.of(0.3))
                .setFaultTolerantExecutionSmallStageEstimationEnabled(false)
                .setFaultTolerantExecutionSmallStageEstimationThreshold(DataSize.of(6, GIGABYTE))
                .setFaultTolerantExecutionSmallStageSourceSizeMultiplier(1.6)
                .setFaultTolerantExecutionSmallStageRequireNoMorePartitions(true)
                .setFaultTolerantExecutionStageEstimationForEagerParentEnabled(false)
                .setFaultTolerantExecutionAdaptiveQueryPlanningEnabled(false)
                .setFaultTolerantExecutionAdaptiveJoinReorderingEnabled(true)
                .setFaultTolerantExecutionAdaptiveJoinReorderingMinSizeThreshold(DataSize.of(1, GIGABYTE))
                .setFaultTolerantExecutionAdaptiveJoinReorderingSizeDifferenceRatio(Ratio.of(2.0))
                .setMaxWriterTaskCount(101)
                .setSourcePagesValidationEnabled(false);

        assertFullMapping(properties, expected);
    }

    @Test
    public void testAllowedRetryPoliciesValidation()
    {
        assertFailsValidation(
                new QueryManagerConfig()
                        .setAllowedRetryPolicies(EnumSet.of(RetryPolicy.NONE, RetryPolicy.TASK))
                        .setRetryPolicy(RetryPolicy.QUERY),
                "retryPolicyAllowed",
                "Selected retry policy not present in retry-policy.allowed list",
                AssertTrue.class);
    }

    @Test
    public void testRatioValidation()
    {
        assertValidates(new QueryManagerConfig()
                .setFaultTolerantExecutionHashDistributionComputeTasksToNodesMinRatio(Ratio.ZERO)
                .setFaultTolerantExecutionHashDistributionWriteTasksToNodesMinRatio(Ratio.ZERO)
                .setFaultTolerantExecutionMinSourceStageProgress(Ratio.ONE)
                .setFaultTolerantExecutionAdaptiveJoinReorderingSizeDifferenceRatio(Ratio.ONE));

        assertFailsValidation(
                new QueryManagerConfig().setFaultTolerantExecutionMinSourceStageProgress(Ratio.of(1.1)),
                "faultTolerantExecutionMinSourceStageProgress",
                "must be less than or equal to 1",
                MaxRatio.class);
        assertFailsValidation(
                new QueryManagerConfig().setFaultTolerantExecutionAdaptiveJoinReorderingSizeDifferenceRatio(Ratio.of(0.9)),
                "faultTolerantExecutionAdaptiveJoinReorderingSizeDifferenceRatio",
                "must be greater than or equal to 1",
                MinRatio.class);
    }
}
