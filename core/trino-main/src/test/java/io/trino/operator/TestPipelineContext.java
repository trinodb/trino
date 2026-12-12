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
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.operator.ResourceUsageTimeSeriesRecorder.ResourceUsageTimeSeriesSnapshot;
import io.trino.operator.output.PartitionedOutputOperator.PartitionedOutputInfo;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.spi.metrics.Metrics;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.TestingTaskContext;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.operator.OperatorContext.CPU_TIME_DISTRIBUTION_METRIC;
import static io.trino.operator.OperatorContext.INPUT_ROWS_DISTRIBUTION_METRIC;
import static io.trino.operator.OperatorContext.RESOURCE_USAGE_TIME_SERIES_METRIC;
import static io.trino.operator.OperatorContext.SCHEDULED_TIME_DISTRIBUTION_METRIC;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestPipelineContext
{
    private ExecutorService executor;
    private ScheduledExecutorService scheduledExecutor;

    @BeforeAll
    public void setUp()
    {
        executor = newCachedThreadPool(daemonThreadsNamed("test-pipeline-context-%s"));
        scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed("test-pipeline-context-scheduled-%s"));
    }

    @AfterAll
    public void tearDown()
    {
        executor.shutdownNow();
        scheduledExecutor.shutdownNow();
    }

    @Test
    public void testDriverFinishedAccumulatesStatsAndMetrics()
    {
        TaskContext taskContext = TestingTaskContext.createTaskContext(executor, scheduledExecutor, TEST_SESSION);
        PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
        PlanNodeId sourceNode = new PlanNodeId("source");
        PlanNodeId sinkNode = new PlanNodeId("sink");

        Metrics pipelineLevelMetrics = new Metrics(ImmutableMap.of("pipelineMetric", new LongCount(7)));
        pipelineContext.setPipelineOperatorMetrics(0, pipelineLevelMetrics);

        // Finish > 64 drivers to exercise MetricMapAccumulator and OperatorInfo compaction
        int driverCount = 70;
        long expectedInputPositions = 0;
        double expectedSumSquaredInputPositions = 0;
        for (int i = 1; i <= driverCount; i++) {
            DriverContext driverContext = pipelineContext.addDriverContext();
            driverContext.startProcessTimer();

            OperatorContext op0 = driverContext.addOperatorContext(0, sourceNode, "SourceOp");
            op0.recordPhysicalInputWithTiming(100L * i, i, 1_000_000L);
            op0.recordNetworkInput(50L * i, i);
            op0.recordProcessedInput(200L * i, 10L * i);
            op0.recordDynamicFilterSplitProcessed(1);
            op0.setLatestMetrics(new Metrics(ImmutableMap.of("customCount", new LongCount(i))));
            op0.setLatestConnectorMetrics(new Metrics(ImmutableMap.of("connectorCount", new LongCount(2L * i))));
            OperationTimer timer = new OperationTimer(true, true);
            op0.recordGetOutput(timer, null);
            driverContext.recordProcessed(timer);

            OperatorContext op1 = driverContext.addOperatorContext(1, sinkNode, "SinkOp");
            op1.recordOutput(300L * i, 5L * i);
            op1.recordPhysicalWrittenData(10L * i);
            long peakBytes = 1024L * i;
            op1.setInfoSupplier(() -> new PartitionedOutputInfo(peakBytes));

            expectedInputPositions += 10L * i;
            expectedSumSquaredInputPositions += (10.0 * i) * (10.0 * i);

            driverContext.finished();
        }

        PipelineStats stats = pipelineContext.getPipelineStats();
        assertThat(stats.getCompletedDrivers()).isEqualTo(driverCount);
        assertThat(stats.getTotalDrivers()).isEqualTo(driverCount);
        assertThat(stats.getDrivers()).isEmpty();
        assertThat(stats.getProcessedInputPositions()).isEqualTo(expectedInputPositions);
        assertThat(stats.getOutputPositions()).isEqualTo(5L * driverCount * (driverCount + 1) / 2);
        assertThat(stats.getPhysicalWrittenDataSize()).isEqualTo(DataSize.ofBytes(10L * driverCount * (driverCount + 1) / 2));

        assertThat(stats.getOperatorSummaries()).hasSize(2);

        OperatorStats op0Stats = stats.getOperatorSummaries().get(0);
        assertThat(op0Stats.getOperatorId()).isEqualTo(0);
        assertThat(op0Stats.getTotalDrivers()).isEqualTo(driverCount);
        assertThat(op0Stats.getInputPositions()).isEqualTo(expectedInputPositions);
        assertThat(op0Stats.getSumSquaredInputPositions()).isEqualTo(expectedSumSquaredInputPositions);
        assertThat(op0Stats.getDynamicFilterSplitsProcessed()).isEqualTo(driverCount);
        assertThat(op0Stats.getPipelineMetrics()).isEqualTo(pipelineLevelMetrics);
        assertThat(op0Stats.getConnectorMetrics().getMetrics())
                .containsEntry("connectorCount", new LongCount(2L * driverCount * (driverCount + 1) / 2));
        assertThat(op0Stats.getMetrics().getMetrics())
                .containsEntry("customCount", new LongCount((long) driverCount * (driverCount + 1) / 2))
                .containsKeys(
                        INPUT_ROWS_DISTRIBUTION_METRIC,
                        CPU_TIME_DISTRIBUTION_METRIC,
                        SCHEDULED_TIME_DISTRIBUTION_METRIC,
                        RESOURCE_USAGE_TIME_SERIES_METRIC);
        TDigestHistogram inputRowsHistogram = (TDigestHistogram) op0Stats.getMetrics().getMetrics().get(INPUT_ROWS_DISTRIBUTION_METRIC);
        assertThat(inputRowsHistogram.getTotal()).isEqualTo(driverCount);
        assertThat(inputRowsHistogram.getMin()).isEqualTo(10.0);
        assertThat(inputRowsHistogram.getMax()).isEqualTo(10.0 * driverCount);
        ResourceUsageTimeSeriesSnapshot timeSeries = (ResourceUsageTimeSeriesSnapshot) op0Stats.getMetrics().getMetrics().get(RESOURCE_USAGE_TIME_SERIES_METRIC);
        assertThat(timeSeries.isEmpty()).isFalse();

        OperatorStats op1Stats = stats.getOperatorSummaries().get(1);
        assertThat(op1Stats.getOperatorId()).isEqualTo(1);
        assertThat(op1Stats.getTotalDrivers()).isEqualTo(driverCount);
        assertThat(op1Stats.getInfo()).isInstanceOf(PartitionedOutputInfo.class);
        assertThat(((PartitionedOutputInfo) op1Stats.getInfo()).getOutputBufferPeakMemoryUsage()).isEqualTo(1024L * driverCount);
    }

    @Test
    public void testNonMergeableOperatorInfoPreservedForSingleDriverClearedForMultiple()
    {
        TaskContext taskContext = TestingTaskContext.createTaskContext(executor, scheduledExecutor, TEST_SESSION);
        PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
        PlanNodeId nodeId = new PlanNodeId("finish");
        TableFinishInfo finishInfo = new TableFinishInfo(Optional.empty(), new Duration(1, SECONDS), new Duration(1, SECONDS));

        DriverContext driver1 = pipelineContext.addDriverContext();
        OperatorContext op1 = driver1.addOperatorContext(0, nodeId, "TableFinish");
        op1.setInfoSupplier(() -> finishInfo);
        driver1.finished();

        OperatorStats singleStats = getOnlyElement(pipelineContext.getPipelineStats().getOperatorSummaries());
        assertThat(singleStats.getTotalDrivers()).isEqualTo(1);
        assertThat(singleStats.getInfo()).isSameAs(finishInfo);

        DriverContext driver2 = pipelineContext.addDriverContext();
        OperatorContext op2 = driver2.addOperatorContext(0, nodeId, "TableFinish");
        op2.setInfoSupplier(() -> finishInfo);
        driver2.finished();

        OperatorStats mergedStats = getOnlyElement(pipelineContext.getPipelineStats().getOperatorSummaries());
        assertThat(mergedStats.getTotalDrivers()).isEqualTo(2);
        assertThat(mergedStats.getInfo()).isNull();
    }

    @Test
    public void testCombineCompletedAndRunningDrivers()
    {
        TaskContext taskContext = TestingTaskContext.createTaskContext(executor, scheduledExecutor, TEST_SESSION);
        PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
        PlanNodeId nodeId = new PlanNodeId("scan");

        DriverContext finishedDriver = pipelineContext.addDriverContext();
        finishedDriver.startProcessTimer();
        OperatorContext finishedOp = finishedDriver.addOperatorContext(0, nodeId, "ScanOp");
        finishedOp.recordProcessedInput(100, 10);
        finishedOp.setLatestMetrics(new Metrics(ImmutableMap.of("m", new LongCount(5))));
        finishedDriver.finished();

        DriverContext runningDriver = pipelineContext.addDriverContext();
        runningDriver.startProcessTimer();
        OperatorContext runningOp = runningDriver.addOperatorContext(0, nodeId, "ScanOp");
        runningOp.recordProcessedInput(200, 20);
        runningOp.setLatestMetrics(new Metrics(ImmutableMap.of("m", new LongCount(8))));

        PipelineStats stats = pipelineContext.getPipelineStats();
        assertThat(stats.getCompletedDrivers()).isEqualTo(1);
        assertThat(stats.getTotalDrivers()).isEqualTo(2);
        assertThat(stats.getDrivers()).hasSize(1);
        assertThat(stats.getProcessedInputPositions()).isEqualTo(30);

        OperatorStats summary = getOnlyElement(stats.getOperatorSummaries());
        assertThat(summary.getTotalDrivers()).isEqualTo(2);
        assertThat(summary.getInputPositions()).isEqualTo(30);
        assertThat(summary.getMetrics().getMetrics()).containsEntry("m", new LongCount(13));
        TDigestHistogram histogram = (TDigestHistogram) summary.getMetrics().getMetrics().get(INPUT_ROWS_DISTRIBUTION_METRIC);
        assertThat(histogram.getTotal()).isEqualTo(2);
        assertThat(histogram.getMin()).isEqualTo(10.0);
        assertThat(histogram.getMax()).isEqualTo(20.0);

        runningDriver.finished();
    }

    @Test
    public void testConcurrentDriverFinishedAndStatsPolling()
            throws Exception
    {
        TaskContext taskContext = TestingTaskContext.createTaskContext(executor, scheduledExecutor, TEST_SESSION);
        PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
        PlanNodeId nodeId = new PlanNodeId("op");

        int driverCount = 128;
        List<DriverContext> drivers = new ArrayList<>(driverCount);
        for (int i = 0; i < driverCount; i++) {
            DriverContext driverContext = pipelineContext.addDriverContext();
            OperatorContext op = driverContext.addOperatorContext(0, nodeId, "Op");
            op.recordProcessedInput(10, 1);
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
    }
}
