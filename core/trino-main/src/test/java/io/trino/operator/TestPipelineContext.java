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
package io.trino.operator;

import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStateMachine;
import io.trino.operator.ResourceUsageTimeSeriesRecorder.ResourceUsageTimeSeriesSnapshot;
import io.trino.operator.output.PartitionedOutputOperator.PartitionedOutputInfo;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.spi.metrics.Metrics;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.operator.OperatorContext.CPU_TIME_DISTRIBUTION_METRIC;
import static io.trino.operator.OperatorContext.INPUT_ROWS_DISTRIBUTION_METRIC;
import static io.trino.operator.OperatorContext.RESOURCE_USAGE_TIME_SERIES_METRIC;
import static io.trino.operator.OperatorContext.SCHEDULED_TIME_DISTRIBUTION_METRIC;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
final class TestPipelineContext
{
    private ExecutorService executor;
    private ScheduledExecutorService scheduledExecutor;

    @BeforeAll
    void setUp()
    {
        executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
        scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduled-%s"));
    }

    @AfterAll
    void tearDown()
    {
        executor.shutdownNow();
        scheduledExecutor.shutdownNow();
    }

    @Test
    void testDriverFinishedMatchesOperatorStatsMerge()
    {
        // Use directExecutor for notifications so BlockedMonitor completes deterministically before stats are read
        TaskContext taskContext = createTaskContext(directExecutor(), scheduledExecutor, TEST_SESSION);
        PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
        PlanNodeId sourceNode = new PlanNodeId("source");
        PlanNodeId sinkNode = new PlanNodeId("sink");

        Metrics sourcePipelineMetrics = new Metrics(ImmutableMap.of("pipelineMetric", new LongCount(7)));
        pipelineContext.setPipelineOperatorMetricsSupplier(0, () -> sourcePipelineMetrics);

        int driverCount = 10;
        List<OperatorStats> sourceDriverStats = new ArrayList<>(driverCount);
        List<OperatorStats> sinkDriverStats = new ArrayList<>(driverCount);
        long expectedScheduledNanos = 0;
        long expectedCpuNanos = 0;
        long expectedBlockedNanos = 0;
        for (int i = 1; i <= driverCount; i++) {
            DriverContext driverContext = pipelineContext.addDriverContext();
            driverContext.startProcessTimer();

            OperatorContext sourceOperatorContext = driverContext.addOperatorContext(0, sourceNode, Optional.of(sourceNode), "SourceOperator");
            sourceOperatorContext.recordPhysicalInputWithTiming(100L * i, i, 1_000_000L * i);
            sourceOperatorContext.recordNetworkInput(50L * i, 2L * i);
            sourceOperatorContext.recordProcessedInput(200L * i, 10L * i);
            sourceOperatorContext.recordOutput(150L * i, 8L * i);
            sourceOperatorContext.recordDynamicFilterSplitProcessed(i);
            sourceOperatorContext.recordPhysicalWrittenData(3L * i);
            sourceOperatorContext.localUserMemoryContext().setBytes(2_000L * i);
            sourceOperatorContext.localUserMemoryContext().setBytes(1_000L * i);
            sourceOperatorContext.localRevocableMemoryContext().setBytes(4_000L * i);
            sourceOperatorContext.localRevocableMemoryContext().setBytes(500L * i);
            sourceOperatorContext.getSpillContext().updateBytes(250L * i);
            SettableFuture<Void> sourceBlocked = SettableFuture.create();
            sourceOperatorContext.recordBlocked(sourceBlocked);
            sourceBlocked.set(null);
            sourceOperatorContext.setLatestMetrics(new Metrics(ImmutableMap.of("customCount", new LongCount(i))));
            sourceOperatorContext.setLatestConnectorMetrics(new Metrics(ImmutableMap.of("connectorCount", new LongCount(2L * i))));

            OperatorContext sinkOperatorContext = driverContext.addOperatorContext(1, sinkNode, "SinkOperator");
            sinkOperatorContext.recordProcessedInput(150L * i, 8L * i);
            sinkOperatorContext.recordOutput(300L * i, 5L * i);
            sinkOperatorContext.recordPhysicalWrittenData(10L * i);
            sinkOperatorContext.localUserMemoryContext().setBytes(3_000L * i);
            sinkOperatorContext.localUserMemoryContext().setBytes(700L * i);
            sinkOperatorContext.localRevocableMemoryContext().setBytes(6_000L * i);
            sinkOperatorContext.localRevocableMemoryContext().setBytes(900L * i);
            sinkOperatorContext.getSpillContext().updateBytes(400L * i);
            SettableFuture<Void> sinkBlocked = SettableFuture.create();
            sinkOperatorContext.recordBlocked(sinkBlocked);
            sinkBlocked.set(null);
            long peakBytes = 1024L * i;
            sinkOperatorContext.setInfoSupplier(() -> new PartitionedOutputInfo(peakBytes, 0, 0));

            SettableFuture<Void> driverBlocked = SettableFuture.create();
            driverContext.recordBlocked(driverBlocked);
            driverBlocked.set(null);

            OperationTimer timer = new OperationTimer(true, true);
            sourceOperatorContext.recordAddInput(timer, null);
            sourceOperatorContext.recordGetOutput(timer, null);
            sourceOperatorContext.recordFinish(timer);
            sinkOperatorContext.recordAddInput(timer, null);
            sinkOperatorContext.recordGetOutput(timer, null);
            sinkOperatorContext.recordFinish(timer);
            driverContext.recordProcessed(timer);

            DriverStats driverStats = driverContext.getDriverStats();
            expectedScheduledNanos += driverStats.getTotalScheduledTime().roundTo(NANOSECONDS);
            expectedCpuNanos += driverStats.getTotalCpuTime().roundTo(NANOSECONDS);
            expectedBlockedNanos += driverStats.getTotalBlockedTime().roundTo(NANOSECONDS);
            sourceDriverStats.add(driverStats.getOperatorStats().get(0));
            sinkDriverStats.add(driverStats.getOperatorStats().get(1));

            driverContext.finished();
        }

        OperatorStats expectedSourceStats = sourceDriverStats.getFirst()
                .addFillingPipelineMetrics(sourceDriverStats.subList(1, sourceDriverStats.size()), sourcePipelineMetrics);
        OperatorStats expectedSinkStats = sinkDriverStats.getFirst()
                .addFillingPipelineMetrics(sinkDriverStats.subList(1, sinkDriverStats.size()), Metrics.EMPTY);

        PipelineStats stats = pipelineContext.getPipelineStats();
        assertThat(stats.getCompletedDrivers()).isEqualTo(driverCount);
        assertThat(stats.getTotalDrivers()).isEqualTo(driverCount);
        assertThat(stats.getDrivers()).isEmpty();
        assertThat(stats.getTotalScheduledTime().roundTo(NANOSECONDS)).isCloseTo(expectedScheduledNanos, within(100L));
        assertThat(stats.getTotalCpuTime().roundTo(NANOSECONDS)).isCloseTo(expectedCpuNanos, within(100L));
        assertThat(stats.getTotalBlockedTime().roundTo(NANOSECONDS)).isCloseTo(expectedBlockedNanos, within(100L));
        assertThat(stats.getPhysicalInputDataSize()).isEqualTo(expectedSourceStats.getPhysicalInputDataSize());
        assertThat(stats.getPhysicalInputPositions()).isEqualTo(expectedSourceStats.getPhysicalInputPositions());
        assertThat(stats.getInternalNetworkInputDataSize()).isEqualTo(expectedSourceStats.getInternalNetworkInputDataSize());
        assertThat(stats.getInternalNetworkInputPositions()).isEqualTo(expectedSourceStats.getInternalNetworkInputPositions());
        assertThat(stats.getProcessedInputDataSize()).isEqualTo(expectedSourceStats.getInputDataSize());
        assertThat(stats.getProcessedInputPositions()).isEqualTo(expectedSourceStats.getInputPositions());
        assertThat(stats.getInputBlockedTime().roundTo(NANOSECONDS)).isEqualTo(expectedSourceStats.getBlockedWall().roundTo(NANOSECONDS));
        assertThat(stats.getOutputDataSize()).isEqualTo(expectedSinkStats.getOutputDataSize());
        assertThat(stats.getOutputPositions()).isEqualTo(expectedSinkStats.getOutputPositions());
        assertThat(stats.getOutputBlockedTime().roundTo(NANOSECONDS)).isEqualTo(expectedSinkStats.getBlockedWall().roundTo(NANOSECONDS));
        assertThat(stats.getSpilledDataSize()).isEqualTo(DataSize.ofBytes(
                expectedSourceStats.getSpilledDataSize().toBytes() + expectedSinkStats.getSpilledDataSize().toBytes()));
        assertThat(stats.getPhysicalWrittenDataSize()).isEqualTo(DataSize.ofBytes(
                expectedSourceStats.getPhysicalWrittenDataSize().toBytes() + expectedSinkStats.getPhysicalWrittenDataSize().toBytes()));

        assertThat(stats.getOperatorSummaries()).hasSize(2);
        assertOperatorStatsEquivalent(stats.getOperatorSummaries().get(0), expectedSourceStats);
        assertOperatorStatsEquivalent(stats.getOperatorSummaries().get(1), expectedSinkStats);
    }

    @Test
    void testNonMergeableOperatorInfoPreservedForSingleDriverClearedForMultiple()
    {
        TaskContext taskContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION);
        PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
        PlanNodeId nodeId = new PlanNodeId("finish");
        TableFinishInfo finishInfo = new TableFinishInfo(Optional.empty(), new Duration(1, SECONDS), new Duration(1, SECONDS));

        DriverContext firstDriver = pipelineContext.addDriverContext();
        OperatorContext firstOperatorContext = firstDriver.addOperatorContext(0, nodeId, "TableFinish");
        firstOperatorContext.setInfoSupplier(() -> finishInfo);
        firstDriver.finished();

        OperatorStats singleStats = getOnlyElement(pipelineContext.getPipelineStats().getOperatorSummaries());
        assertThat(singleStats.getTotalDrivers()).isEqualTo(1);
        assertThat(singleStats.getInfo()).isSameAs(finishInfo);

        DriverContext secondDriver = pipelineContext.addDriverContext();
        OperatorContext secondOperatorContext = secondDriver.addOperatorContext(0, nodeId, "TableFinish");
        secondOperatorContext.setInfoSupplier(() -> finishInfo);
        secondDriver.finished();

        OperatorStats mergedStats = getOnlyElement(pipelineContext.getPipelineStats().getOperatorSummaries());
        assertThat(mergedStats.getTotalDrivers()).isEqualTo(2);
        assertThat(mergedStats.getInfo()).isNull();
    }

    @Test
    void testCombineCompletedAndRunningDrivers()
    {
        TaskContext taskContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION);
        PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
        PlanNodeId nodeId = new PlanNodeId("scan");

        DriverContext finishedDriver = pipelineContext.addDriverContext();
        finishedDriver.startProcessTimer();
        OperatorContext finishedOperatorContext = finishedDriver.addOperatorContext(0, nodeId, "ScanOperator");
        finishedOperatorContext.recordProcessedInput(100, 10);
        finishedOperatorContext.setLatestMetrics(new Metrics(ImmutableMap.of("metric", new LongCount(5))));
        finishedDriver.finished();

        DriverContext runningDriver = pipelineContext.addDriverContext();
        runningDriver.startProcessTimer();
        OperatorContext runningOperatorContext = runningDriver.addOperatorContext(0, nodeId, "ScanOperator");
        runningOperatorContext.recordProcessedInput(200, 20);
        runningOperatorContext.setLatestMetrics(new Metrics(ImmutableMap.of("metric", new LongCount(8))));

        PipelineStats stats = pipelineContext.getPipelineStats();
        assertThat(stats.getCompletedDrivers()).isEqualTo(1);
        assertThat(stats.getTotalDrivers()).isEqualTo(2);
        assertThat(stats.getDrivers()).hasSize(1);
        assertThat(stats.getProcessedInputPositions()).isEqualTo(30);

        OperatorStats summary = getOnlyElement(stats.getOperatorSummaries());
        assertThat(summary.getTotalDrivers()).isEqualTo(2);
        assertThat(summary.getInputPositions()).isEqualTo(30);
        assertThat(summary.getMetrics().getMetrics()).containsEntry("metric", new LongCount(13));
        TDigestHistogram histogram = (TDigestHistogram) summary.getMetrics().getMetrics().get(INPUT_ROWS_DISTRIBUTION_METRIC);
        assertThat(histogram.getTotal()).isEqualTo(2);
        assertThat(histogram.getMin()).isEqualTo(10.0);
        assertThat(histogram.getMax()).isEqualTo(20.0);

        runningDriver.finished();
    }

    @Test
    void testPipelineOperatorSuppliersFrozenWhenTaskDone()
    {
        TaskStateMachine taskStateMachine = new TaskStateMachine(new TaskId(new StageId("query", 0), 0, 0), directExecutor());
        TaskContext taskContext = createTaskContext(directExecutor(), scheduledExecutor, TEST_SESSION, taskStateMachine);
        // the first pipeline reports stats before the task is done, the second one does not
        PipelineContext polledPipeline = taskContext.addPipelineContext(0, true, false, false);
        PipelineContext unpolledPipeline = taskContext.addPipelineContext(1, false, true, false);
        DriverContext polledDriver = addPipelineOperator(polledPipeline);
        DriverContext unpolledDriver = addPipelineOperator(unpolledPipeline);
        assertReportedCalls(polledPipeline, 1);

        polledDriver.finished();
        unpolledDriver.finished();
        taskStateMachine.finished();

        // the suppliers are called once when the task is done, and later polls report those values
        for (int i = 0; i < 2; i++) {
            assertReportedCalls(polledPipeline, 2);
            assertReportedCalls(unpolledPipeline, 1);
        }
    }

    @Test
    @Timeout(30)
    void testConcurrentDriverFinishedAndStatsPolling()
            throws Exception
    {
        TaskContext taskContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION);
        PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
        PlanNodeId nodeId = new PlanNodeId("operator");

        int driverCount = 64;
        List<DriverContext> drivers = new ArrayList<>(driverCount);
        for (int i = 1; i <= driverCount; i++) {
            DriverContext driverContext = pipelineContext.addDriverContext();
            OperatorContext operatorContext = driverContext.addOperatorContext(0, nodeId, "Operator");
            operatorContext.recordProcessedInput(10, 1);
            operatorContext.setLatestMetrics(new Metrics(ImmutableMap.of("custom", new LongCount(1))));
            operatorContext.setLatestConnectorMetrics(new Metrics(ImmutableMap.of("connector", new LongCount(2))));
            long peakBytes = 100L * i;
            operatorContext.setInfoSupplier(() -> new PartitionedOutputInfo(peakBytes, 0, 0));
            OperationTimer timer = new OperationTimer(true, true);
            operatorContext.recordGetOutput(timer, null);
            driverContext.recordProcessed(timer);
            drivers.add(driverContext);
        }

        List<Callable<Void>> tasks = new ArrayList<>();
        for (DriverContext driver : drivers) {
            tasks.add(() -> {
                driver.finished();
                return null;
            });
        }
        for (int i = 0; i < 16; i++) {
            tasks.add(() -> {
                pipelineContext.getPipelineStats();
                return null;
            });
        }

        List<Future<Void>> futures = executor.invokeAll(tasks);
        for (Future<Void> future : futures) {
            future.get();
        }

        PipelineStats finalStats = pipelineContext.getPipelineStats();
        assertThat(finalStats.getCompletedDrivers()).isEqualTo(driverCount);
        assertThat(finalStats.getProcessedInputPositions()).isEqualTo(driverCount);
        OperatorStats summary = getOnlyElement(finalStats.getOperatorSummaries());
        assertThat(summary.getTotalDrivers()).isEqualTo(driverCount);
        assertThat(summary.getInputPositions()).isEqualTo(driverCount);
        assertThat(summary.getMetrics().getMetrics()).containsEntry("custom", new LongCount(driverCount));
        assertThat(summary.getConnectorMetrics().getMetrics()).containsEntry("connector", new LongCount(2L * driverCount));
        assertThat(summary.getInfo()).isInstanceOf(PartitionedOutputInfo.class);
        assertThat(((PartitionedOutputInfo) summary.getInfo()).getOutputBufferPeakMemoryUsage()).isEqualTo(100L * driverCount);
        ResourceUsageTimeSeriesSnapshot timeSeries = (ResourceUsageTimeSeriesSnapshot) summary.getMetrics().getMetrics().get(RESOURCE_USAGE_TIME_SERIES_METRIC);
        assertThat(timeSeries.isEmpty()).isFalse();
    }

    private static void assertOperatorStatsEquivalent(OperatorStats actual, OperatorStats expected)
    {
        assertThat(actual.getStageId()).isEqualTo(expected.getStageId());
        assertThat(actual.getPipelineId()).isEqualTo(expected.getPipelineId());
        assertThat(actual.getOperatorId()).isEqualTo(expected.getOperatorId());
        assertThat(actual.getPlanNodeId()).isEqualTo(expected.getPlanNodeId());
        assertThat(actual.getSourceId()).isEqualTo(expected.getSourceId());
        assertThat(actual.getOperatorType()).isEqualTo(expected.getOperatorType());
        assertThat(actual.getTotalDrivers()).isEqualTo(expected.getTotalDrivers());

        assertThat(actual.getAddInputCalls()).isEqualTo(expected.getAddInputCalls());
        assertThat(actual.getAddInputWall().roundTo(NANOSECONDS)).isCloseTo(expected.getAddInputWall().roundTo(NANOSECONDS), within(100L));
        assertThat(actual.getAddInputCpu().roundTo(NANOSECONDS)).isCloseTo(expected.getAddInputCpu().roundTo(NANOSECONDS), within(100L));
        assertThat(actual.getPhysicalInputDataSize()).isEqualTo(expected.getPhysicalInputDataSize());
        assertThat(actual.getPhysicalInputPositions()).isEqualTo(expected.getPhysicalInputPositions());
        assertThat(actual.getPhysicalInputReadTime()).isEqualTo(expected.getPhysicalInputReadTime());
        assertThat(actual.getInternalNetworkInputDataSize()).isEqualTo(expected.getInternalNetworkInputDataSize());
        assertThat(actual.getInternalNetworkInputPositions()).isEqualTo(expected.getInternalNetworkInputPositions());
        assertThat(actual.getInputDataSize()).isEqualTo(expected.getInputDataSize());
        assertThat(actual.getInputPositions()).isEqualTo(expected.getInputPositions());
        assertThat(actual.getSumSquaredInputPositions()).isEqualTo(expected.getSumSquaredInputPositions());

        assertThat(actual.getGetOutputCalls()).isEqualTo(expected.getGetOutputCalls());
        assertThat(actual.getGetOutputWall().roundTo(NANOSECONDS)).isCloseTo(expected.getGetOutputWall().roundTo(NANOSECONDS), within(100L));
        assertThat(actual.getGetOutputCpu().roundTo(NANOSECONDS)).isCloseTo(expected.getGetOutputCpu().roundTo(NANOSECONDS), within(100L));
        assertThat(actual.getOutputDataSize()).isEqualTo(expected.getOutputDataSize());
        assertThat(actual.getOutputPositions()).isEqualTo(expected.getOutputPositions());

        assertThat(actual.getDynamicFilterSplitsProcessed()).isEqualTo(expected.getDynamicFilterSplitsProcessed());
        assertThat(actual.getConnectorMetrics()).isEqualTo(expected.getConnectorMetrics());
        assertThat(actual.getPipelineMetrics()).isEqualTo(expected.getPipelineMetrics());

        assertThat(actual.getMetrics().getMetrics().keySet())
                .contains(
                        INPUT_ROWS_DISTRIBUTION_METRIC,
                        CPU_TIME_DISTRIBUTION_METRIC,
                        SCHEDULED_TIME_DISTRIBUTION_METRIC,
                        RESOURCE_USAGE_TIME_SERIES_METRIC)
                .isEqualTo(expected.getMetrics().getMetrics().keySet());
        for (String key : expected.getMetrics().getMetrics().keySet()) {
            Object actualMetric = actual.getMetrics().getMetrics().get(key);
            Object expectedMetric = expected.getMetrics().getMetrics().get(key);
            if (expectedMetric instanceof TDigestHistogram expectedHistogram) {
                assertThat(actualMetric).isInstanceOf(TDigestHistogram.class);
                TDigestHistogram actualHistogram = (TDigestHistogram) actualMetric;
                assertThat(actualHistogram.getTotal()).isEqualTo(expectedHistogram.getTotal());
                assertThat(actualHistogram.getMin()).isEqualTo(expectedHistogram.getMin());
                assertThat(actualHistogram.getMax()).isEqualTo(expectedHistogram.getMax());
            }
            else {
                assertThat(actualMetric).isEqualTo(expectedMetric);
            }
        }

        assertThat(actual.getPhysicalWrittenDataSize()).isEqualTo(expected.getPhysicalWrittenDataSize());
        assertThat(actual.getBlockedWall().roundTo(NANOSECONDS)).isCloseTo(expected.getBlockedWall().roundTo(NANOSECONDS), within(100L));

        assertThat(actual.getFinishCalls()).isEqualTo(expected.getFinishCalls());
        assertThat(actual.getFinishWall().roundTo(NANOSECONDS)).isCloseTo(expected.getFinishWall().roundTo(NANOSECONDS), within(100L));
        assertThat(actual.getFinishCpu().roundTo(NANOSECONDS)).isCloseTo(expected.getFinishCpu().roundTo(NANOSECONDS), within(100L));

        assertThat(actual.getUserMemoryReservation()).isEqualTo(expected.getUserMemoryReservation());
        assertThat(actual.getRevocableMemoryReservation()).isEqualTo(expected.getRevocableMemoryReservation());
        assertThat(actual.getPeakUserMemoryReservation()).isEqualTo(expected.getPeakUserMemoryReservation());
        assertThat(actual.getPeakRevocableMemoryReservation()).isEqualTo(expected.getPeakRevocableMemoryReservation());
        assertThat(actual.getSpilledDataSize()).isEqualTo(expected.getSpilledDataSize());
        assertThat(actual.getBlockedReason()).isEqualTo(expected.getBlockedReason());

        if (expected.getInfo() instanceof PartitionedOutputInfo expectedInfo) {
            assertThat(actual.getInfo()).isInstanceOf(PartitionedOutputInfo.class);
            assertThat(((PartitionedOutputInfo) actual.getInfo()).getOutputBufferPeakMemoryUsage())
                    .isEqualTo(expectedInfo.getOutputBufferPeakMemoryUsage());
        }
        else {
            assertThat(actual.getInfo()).isEqualTo(expected.getInfo());
        }
    }

    private static DriverContext addPipelineOperator(PipelineContext pipelineContext)
    {
        AtomicInteger infoCalls = new AtomicInteger();
        AtomicInteger metricsCalls = new AtomicInteger();
        DriverContext driverContext = pipelineContext.addDriverContext();
        OperatorContext operatorContext = driverContext.addOperatorContext(1, new PlanNodeId("shared"), "SharedSourceOperator");
        operatorContext.setPipelineOperatorInfoSupplier(() -> new CountingInfo(infoCalls.incrementAndGet()));
        operatorContext.setPipelineOperatorMetricsSupplier(() -> new Metrics(ImmutableMap.of("calls", new LongCount(metricsCalls.incrementAndGet()))));
        return driverContext;
    }

    // the reported info and metrics record how many times their suppliers had been called when they were created
    private static void assertReportedCalls(PipelineContext pipelineContext, int expectedCalls)
    {
        OperatorStats summary = getOnlyElement(pipelineContext.getPipelineStats().getOperatorSummaries());
        assertThat(summary.getInfo()).isEqualTo(new CountingInfo(expectedCalls));
        assertThat(summary.getPipelineMetrics().getMetrics()).containsEntry("calls", new LongCount(expectedCalls));
    }

    private record CountingInfo(int calls)
            implements OperatorInfo {}
}
