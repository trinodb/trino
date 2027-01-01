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
import io.airlift.units.DataSize.Unit;
import io.airlift.units.Duration;
import jakarta.validation.constraints.AssertTrue;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.airlift.testing.ValidationAssertions.assertFailsValidation;
import static io.airlift.testing.ValidationAssertions.assertValidates;
import static io.trino.util.MachineInfo.getAvailablePhysicalProcessorCount;
import static it.unimi.dsi.fastutil.HashCommon.nextPowerOfTwo;
import static java.lang.Math.clamp;

public class TestTaskManagerConfig
{
    private static final int DEFAULT_PROCESSOR_COUNT = clamp(nextPowerOfTwo(getAvailablePhysicalProcessorCount()), 2, 32);
    private static final int DEFAULT_MAX_WRITER_COUNT = clamp(nextPowerOfTwo(getAvailablePhysicalProcessorCount() * 2), 2, 64);

    @Test
    public void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(TaskManagerConfig.class)
                .setThreadPerDriverSchedulerEnabled(true)
                .setInitialSplitsPerNode(Runtime.getRuntime().availableProcessors() * 2)
                .setSplitConcurrencyAdjustmentInterval(new Duration(100, TimeUnit.MILLISECONDS))
                .setStatusRefreshMaxWait(new Duration(1, TimeUnit.SECONDS))
                .setInfoUpdateInterval(new Duration(3, TimeUnit.SECONDS))
                .setTaskTerminationTimeout(new Duration(1, TimeUnit.MINUTES))
                .setV2ExecutionEnabled(false)
                .setV2SpillMaxMergeFanIn(64)
                .setV2AdaptiveJoinEnabled(false)
                .setV2AdaptiveJoinBroadcastPromotionMaxSize(DataSize.of(32, Unit.MEGABYTE))
                .setPerOperatorCpuTimerEnabled(true)
                .setTaskCpuTimerEnabled(true)
                .setMaxWorkerThreads("2C")
                .setMinDrivers(Runtime.getRuntime().availableProcessors() * 2 * 2)
                .setMinDriversPerTask(3)
                .setMaxDriversPerTask(Integer.MAX_VALUE)
                .setIdleLeafSplitAdmissionEnabled(true)
                .setStorageReadSlotLendingMaxSize(DataSize.of(8L * Runtime.getRuntime().availableProcessors(), Unit.MEGABYTE))
                .setInfoMaxAge(new Duration(5, TimeUnit.MINUTES))
                .setClientTimeout(new Duration(2, TimeUnit.MINUTES))
                .setMaxIndexMemoryUsage(DataSize.of(64, Unit.MEGABYTE))
                .setShareIndexLoading(false)
                .setMaxPartialAggregationMemoryUsage(DataSize.of(16, Unit.MEGABYTE))
                .setMaxPartialTopNMemory(DataSize.of(16, Unit.MEGABYTE))
                .setMaxLocalExchangeBufferSize(DataSize.of(128, Unit.MEGABYTE))
                .setSinkMaxBufferSize(DataSize.of(32, Unit.MEGABYTE))
                .setSinkMaxBroadcastBufferSize(DataSize.of(200, Unit.MEGABYTE))
                .setMaxPagePartitioningBufferSize(DataSize.of(32, Unit.MEGABYTE))
                .setPagePartitioningBufferPoolSize(8)
                .setScaleWritersEnabled(true)
                .setScaleWritersMaxWriterMemoryPercentage(70.0)
                .setMinWriterCount(1)
                .setMaxWriterCount(DEFAULT_MAX_WRITER_COUNT)
                .setTaskConcurrency(DEFAULT_PROCESSOR_COUNT)
                .setHttpResponseThreads("100")
                .setHttpTimeoutThreads("3")
                .setTaskNotificationThreads("5")
                .setDriverTimeoutThreads("5")
                .setLevelTimeMultiplier(new BigDecimal("2"))
                .setInterruptStuckSplitTasksEnabled(true)
                .setInterruptStuckSplitTasksWarningThreshold(new Duration(10, TimeUnit.MINUTES))
                .setInterruptStuckSplitTasksTimeout(new Duration(15, TimeUnit.MINUTES))
                .setInterruptStuckSplitTasksDetectionInterval(new Duration(2, TimeUnit.MINUTES)));
    }

    @Test
    public void testExplicitPropertyMappings()
    {
        int processorCount = DEFAULT_PROCESSOR_COUNT == 32 ? 16 : 32;
        int maxWriterCount = DEFAULT_MAX_WRITER_COUNT == 32 ? 16 : 32;
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("experimental.thread-per-driver-scheduler-enabled", "false")
                .put("task.initial-splits-per-node", "1")
                .put("task.split-concurrency-adjustment-interval", "3s")
                .put("task.status-refresh-max-wait", "2s")
                .put("task.info-update-interval", "2s")
                .put("task.termination-timeout", "15s")
                .put("experimental.v2-execution-enabled", "true")
                .put("experimental.v2-spill-max-merge-fan-in", "2")
                .put("experimental.v2-adaptive-join-enabled", "true")
                .put("experimental.v2-adaptive-join-broadcast-promotion-max-size", "8MB")
                .put("task.per-operator-cpu-timer-enabled", "false")
                .put("task.cpu-timer-enabled", "false")
                .put("task.max-index-memory", "512MB")
                .put("task.share-index-loading", "true")
                .put("task.max-partial-aggregation-memory", "32MB")
                .put("task.max-partial-top-n-memory", "32MB")
                .put("task.max-local-exchange-buffer-size", "33MB")
                .put("task.max-worker-threads", "3")
                .put("task.min-drivers", "2")
                .put("task.min-drivers-per-task", "5")
                .put("task.max-drivers-per-task", "13")
                .put("task.idle-leaf-split-admission.enabled", "false")
                .put("task.storage-read-slot-lending.max-size", "0MB")
                .put("task.info.max-age", "22m")
                .put("task.client.timeout", "10s")
                .put("sink.max-buffer-size", "42MB")
                .put("sink.max-broadcast-buffer-size", "128MB")
                .put("driver.max-page-partitioning-buffer-size", "40MB")
                .put("driver.page-partitioning-buffer-pool-size", "0")
                .put("task.scale-writers.enabled", "false")
                .put("task.scale-writers.max-writer-memory-percentage", "65")
                .put("task.min-writer-count", "4")
                .put("task.max-writer-count", Integer.toString(maxWriterCount))
                .put("task.concurrency", Integer.toString(processorCount))
                .put("task.http-response-threads", "4")
                .put("task.http-timeout-threads", "10")
                .put("task.task-notification-threads", "13")
                .put("task.driver-timeout-threads", "10")
                .put("task.level-time-multiplier", "2.1")
                .put("task.interrupt-stuck-split-tasks-enabled", "false")
                .put("task.interrupt-stuck-split-tasks-warning-threshold", "3m")
                .put("task.interrupt-stuck-split-tasks-timeout", "4m")
                .put("task.interrupt-stuck-split-tasks-detection-interval", "10m")
                .buildOrThrow();

        TaskManagerConfig expected = new TaskManagerConfig()
                .setThreadPerDriverSchedulerEnabled(false)
                .setInitialSplitsPerNode(1)
                .setSplitConcurrencyAdjustmentInterval(new Duration(3, TimeUnit.SECONDS))
                .setStatusRefreshMaxWait(new Duration(2, TimeUnit.SECONDS))
                .setInfoUpdateInterval(new Duration(2, TimeUnit.SECONDS))
                .setTaskTerminationTimeout(new Duration(15, TimeUnit.SECONDS))
                .setV2ExecutionEnabled(true)
                .setV2SpillMaxMergeFanIn(2)
                .setV2AdaptiveJoinEnabled(true)
                .setV2AdaptiveJoinBroadcastPromotionMaxSize(DataSize.of(8, Unit.MEGABYTE))
                .setPerOperatorCpuTimerEnabled(false)
                .setTaskCpuTimerEnabled(false)
                .setMaxIndexMemoryUsage(DataSize.of(512, Unit.MEGABYTE))
                .setShareIndexLoading(true)
                .setMaxPartialAggregationMemoryUsage(DataSize.of(32, Unit.MEGABYTE))
                .setMaxPartialTopNMemory(DataSize.of(32, Unit.MEGABYTE))
                .setMaxLocalExchangeBufferSize(DataSize.of(33, Unit.MEGABYTE))
                .setMaxWorkerThreads("3")
                .setMinDrivers(2)
                .setMinDriversPerTask(5)
                .setMaxDriversPerTask(13)
                .setIdleLeafSplitAdmissionEnabled(false)
                .setStorageReadSlotLendingMaxSize(DataSize.of(0, Unit.MEGABYTE))
                .setInfoMaxAge(new Duration(22, TimeUnit.MINUTES))
                .setClientTimeout(new Duration(10, TimeUnit.SECONDS))
                .setSinkMaxBufferSize(DataSize.of(42, Unit.MEGABYTE))
                .setSinkMaxBroadcastBufferSize(DataSize.of(128, Unit.MEGABYTE))
                .setMaxPagePartitioningBufferSize(DataSize.of(40, Unit.MEGABYTE))
                .setPagePartitioningBufferPoolSize(0)
                .setScaleWritersEnabled(false)
                .setScaleWritersMaxWriterMemoryPercentage(65.0)
                .setMinWriterCount(4)
                .setMaxWriterCount(maxWriterCount)
                .setTaskConcurrency(processorCount)
                .setHttpResponseThreads("4")
                .setHttpTimeoutThreads("10")
                .setTaskNotificationThreads("13")
                .setDriverTimeoutThreads("10")
                .setLevelTimeMultiplier(new BigDecimal("2.1"))
                .setInterruptStuckSplitTasksEnabled(false)
                .setInterruptStuckSplitTasksWarningThreshold(new Duration(3, TimeUnit.MINUTES))
                .setInterruptStuckSplitTasksTimeout(new Duration(4, TimeUnit.MINUTES))
                .setInterruptStuckSplitTasksDetectionInterval(new Duration(10, TimeUnit.MINUTES));

        assertFullMapping(properties, expected);
    }

    @Test
    public void testClientTimeoutValidation()
    {
        assertValidates(new TaskManagerConfig()
                .setClientTimeout(new Duration(5, TimeUnit.SECONDS))
                .setStatusRefreshMaxWait(new Duration(2, TimeUnit.SECONDS))
                .setInfoUpdateInterval(new Duration(3, TimeUnit.SECONDS)));

        assertFailsValidation(
                new TaskManagerConfig()
                        .setClientTimeout(new Duration(5, TimeUnit.SECONDS))
                        .setStatusRefreshMaxWait(new Duration(3, TimeUnit.SECONDS)),
                "clientTimeoutValid",
                "task.client.timeout must be at least twice task.status-refresh-max-wait and greater than task.info-update-interval",
                AssertTrue.class);

        assertFailsValidation(
                new TaskManagerConfig()
                        .setClientTimeout(new Duration(5, TimeUnit.SECONDS))
                        .setInfoUpdateInterval(new Duration(5, TimeUnit.SECONDS)),
                "clientTimeoutValid",
                "task.client.timeout must be at least twice task.status-refresh-max-wait and greater than task.info-update-interval",
                AssertTrue.class);
    }
}
