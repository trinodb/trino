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
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStateMachine;
import io.trino.operator.output.PartitionedOutputOperator.PartitionedOutputInfo;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.spi.metrics.Metrics;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.TestingTaskContext;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.operator.BlockedReason.WAITING_FOR_MEMORY;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
final class TestTaskContext
{
    private ScheduledExecutorService scheduledExecutor;

    @BeforeAll
    void setUp()
    {
        scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduled-%s"));
    }

    @AfterAll
    void tearDown()
    {
        scheduledExecutor.shutdownNow();
    }

    @Test
    void testSummarizedTaskStatsMatchesFullSummarize()
    {
        TaskContext taskContext = TestingTaskContext.builder(directExecutor(), scheduledExecutor, TEST_SESSION)
                .setMemoryPoolSize(DataSize.ofBytes(5_000))
                .build();
        taskContext.setMaxWriterCount(4);

        // Pipeline 0: partitioned input-only pipeline with completed, running, blocked, and queued drivers
        PipelineContext inputPipeline = taskContext.addPipelineContext(0, true, false, true);
        inputPipeline.splitsAdded(5, 500);

        DriverContext completedInputDriver = inputPipeline.addDriverContext(100);
        completedInputDriver.startProcessTimer();
        OperatorContext completedSource = completedInputDriver.addOperatorContext(0, new PlanNodeId("scan"), Optional.of(new PlanNodeId("scan")), "ScanOperator");
        completedSource.recordPhysicalInputWithTiming(1000, 10, 50_000);
        completedSource.recordNetworkInput(200, 2);
        completedSource.recordProcessedInput(1200, 12);
        completedSource.recordOutput(900, 9);
        completedSource.recordPhysicalWrittenData(50);
        completedSource.getSpillContext().updateBytes(300);
        recordCompletedBlock(completedSource);
        OperatorContext completedProject = completedInputDriver.addOperatorContext(1, new PlanNodeId("project"), "ProjectOperator");
        completedProject.recordOutput(800, 8);
        completedProject.recordPhysicalWrittenData(75);
        completedProject.getSpillContext().updateBytes(400);
        recordCompletedBlock(completedProject);
        recordOperationTiming(completedInputDriver, completedSource, completedProject);
        completedInputDriver.finished();

        DriverContext runningInputDriver = inputPipeline.addDriverContext(100);
        runningInputDriver.startProcessTimer();
        OperatorContext runningSource = runningInputDriver.addOperatorContext(0, new PlanNodeId("scan"), Optional.of(new PlanNodeId("scan")), "ScanOperator");
        runningSource.recordPhysicalInputWithTiming(2000, 20, 80_000);
        runningSource.recordNetworkInput(400, 4);
        runningSource.recordProcessedInput(2400, 24);
        runningSource.recordWriterInputDataSize(111);
        runningSource.recordPhysicalWrittenData(60);
        runningSource.getSpillContext().updateBytes(500);
        recordCompletedBlock(runningSource);
        OperatorContext runningProject = runningInputDriver.addOperatorContext(1, new PlanNodeId("project"), "ProjectOperator");
        runningProject.recordWriterInputDataSize(222);
        runningProject.recordPhysicalWrittenData(80);
        runningProject.getSpillContext().updateBytes(600);
        runningProject.localUserMemoryContext().setBytes(1_000);
        runningProject.localRevocableMemoryContext().setBytes(250);
        recordOperationTiming(runningInputDriver, runningSource, runningProject);

        DriverContext blockedInputDriver = inputPipeline.addDriverContext(150);
        blockedInputDriver.startProcessTimer();
        OperatorContext blockedSource = blockedInputDriver.addOperatorContext(0, new PlanNodeId("scan"), Optional.of(new PlanNodeId("scan")), "ScanOperator");
        blockedSource.recordPhysicalInputWithTiming(300, 3, 20_000);
        blockedSource.recordProcessedInput(300, 3);
        // Keep a live driver-level block open so blocked driver count and split weight are exercised before unblocking
        SettableFuture<Void> inputDriverBlocked = SettableFuture.create();
        blockedInputDriver.recordBlocked(inputDriverBlocked);

        DriverContext queuedInputDriver = inputPipeline.addDriverContext(50);
        OperatorContext queuedSource = queuedInputDriver.addOperatorContext(0, new PlanNodeId("scan"), Optional.of(new PlanNodeId("scan")), "ScanOperator");
        queuedSource.recordPhysicalInputWithTiming(10, 1, 1_000);

        // Pipeline 1: intermediate pipeline (neither input nor output) with 3 operators; middle operator is blocked on memory
        PipelineContext intermediatePipeline = taskContext.addPipelineContext(1, false, false, false);
        DriverContext intermediateDriver = intermediatePipeline.addDriverContext();
        intermediateDriver.startProcessTimer();
        OperatorContext interFirst = intermediateDriver.addOperatorContext(0, new PlanNodeId("inter-0"), "InterFirst");
        // these input stats must NOT contribute to task input stats because inputPipeline == false
        interFirst.recordPhysicalInputWithTiming(9999, 99, 99_999);
        interFirst.recordNetworkInput(8888, 88);
        interFirst.recordProcessedInput(7777, 77);
        OperatorContext interMiddle = intermediateDriver.addOperatorContext(1, new PlanNodeId("inter-1"), "InterMiddle");
        interMiddle.getSpillContext().updateBytes(700);
        interMiddle.recordWriterInputDataSize(333);
        interMiddle.recordPhysicalWrittenData(90);
        // exceeds 5_000 byte pool -> marks memoryFuture incomplete -> WAITING_FOR_MEMORY
        assertThat(interMiddle.localUserMemoryContext().setBytes(6_000).isDone()).isFalse();
        OperatorContext interLast = intermediateDriver.addOperatorContext(2, new PlanNodeId("inter-2"), "InterLast");
        // these output stats must NOT contribute to task output stats because outputPipeline == false
        interLast.recordOutput(6666, 66);
        recordCompletedBlock(interLast);

        // Pipeline 2: output-only pipeline with completed driver, running driver, and an empty-operator queued driver
        PipelineContext outputPipeline = taskContext.addPipelineContext(2, false, true, false);
        DriverContext completedOutputDriver = outputPipeline.addDriverContext();
        completedOutputDriver.startProcessTimer();
        OperatorContext completedOutFirst = completedOutputDriver.addOperatorContext(0, new PlanNodeId("out-0"), "OutFirst");
        completedOutFirst.recordOutput(1111, 11);
        OperatorContext completedOutLast = completedOutputDriver.addOperatorContext(1, new PlanNodeId("out-1"), "OutLast");
        completedOutLast.recordOutput(5000, 50);
        recordCompletedBlock(completedOutLast);
        completedOutputDriver.finished();

        DriverContext runningOutputDriver = outputPipeline.addDriverContext();
        runningOutputDriver.startProcessTimer();
        OperatorContext runningOutFirst = runningOutputDriver.addOperatorContext(0, new PlanNodeId("out-0"), "OutFirst");
        runningOutFirst.recordOutput(2222, 22);
        runningOutFirst.recordWriterInputDataSize(444);
        OperatorContext runningOutLast = runningOutputDriver.addOperatorContext(1, new PlanNodeId("out-1"), "OutLast");
        runningOutLast.recordOutput(7000, 70);
        runningOutLast.recordPhysicalWrittenData(120);
        recordCompletedBlock(runningOutLast);

        // Queued driver with no operators
        outputPipeline.addDriverContext();

        // Pipeline 3: single-operator input+output pipeline
        PipelineContext passthroughPipeline = taskContext.addPipelineContext(3, true, true, false);
        DriverContext passthroughDriver = passthroughPipeline.addDriverContext();
        passthroughDriver.startProcessTimer();
        OperatorContext passthroughOp = passthroughDriver.addOperatorContext(0, new PlanNodeId("pass"), "Passthrough");
        passthroughOp.recordProcessedInput(450, 5);
        passthroughOp.recordOutput(450, 5);
        recordCompletedBlock(passthroughOp);

        // Compare while the partitioned driver is still blocked to verify blockedDrivers and split-weight accounting
        TaskStats blockedSummarized = taskContext.getSummarizedTaskStats();
        TaskStats blockedExpected = taskContext.getTaskStats().summarize();
        assertTaskStatsEqual(blockedSummarized, blockedExpected, true);
        assertThat(blockedSummarized.blockedDrivers()).isEqualTo(1);
        assertThat(blockedSummarized.queuedPartitionedDrivers()).isEqualTo(2);
        assertThat(blockedSummarized.queuedPartitionedSplitsWeight()).isEqualTo(150);
        assertThat(blockedSummarized.runningPartitionedDrivers()).isEqualTo(1);
        assertThat(blockedSummarized.runningPartitionedSplitsWeight()).isEqualTo(100);

        // Complete the live driver block before comparing so blocked time does not advance between calls
        inputDriverBlocked.set(null);

        TaskStats summarized = taskContext.getSummarizedTaskStats();
        TaskStats expected = taskContext.getTaskStats().summarize();

        assertTaskStatsEqual(summarized, expected);
        assertThat(summarized.pipelines()).isEmpty();
        assertThat(summarized.blockedReasons()).containsExactly(WAITING_FOR_MEMORY);
        assertThat(summarized.totalDrivers()).isEqualTo(9);
        assertThat(summarized.completedDrivers()).isEqualTo(2);
        assertThat(summarized.physicalInputDataSize()).isEqualTo(DataSize.ofBytes(3310));
        assertThat(summarized.physicalInputPositions()).isEqualTo(34);
        assertThat(summarized.internalNetworkInputDataSize()).isEqualTo(DataSize.ofBytes(600));
        assertThat(summarized.internalNetworkInputPositions()).isEqualTo(6);
        assertThat(summarized.processedInputDataSize()).isEqualTo(DataSize.ofBytes(4350));
        assertThat(summarized.processedInputPositions()).isEqualTo(44);
        assertThat(summarized.outputDataSize()).isEqualTo(DataSize.ofBytes(12450));
        assertThat(summarized.outputPositions()).isEqualTo(125);
        assertThat(summarized.spilledDataSize()).isEqualTo(DataSize.ofBytes(2500));
        assertThat(summarized.writerInputDataSize()).isEqualTo(DataSize.ofBytes(1110));
        assertThat(summarized.physicalWrittenDataSize()).isEqualTo(DataSize.ofBytes(475));
        assertThat(summarized.maxWriterCount()).hasValue(4);
    }

    @Test
    void testSummarizedTaskStatsDoesNotInvokePipelineOrOperatorSuppliers()
    {
        TaskContext taskContext = createTaskContext(directExecutor(), scheduledExecutor, TEST_SESSION);
        PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);

        AtomicInteger pipelineMetricsCalls = new AtomicInteger();
        AtomicInteger pipelineInfoCalls = new AtomicInteger();
        AtomicInteger operatorInfoCalls = new AtomicInteger();

        DriverContext driverContext = pipelineContext.addDriverContext();
        driverContext.startProcessTimer();
        OperatorContext operatorContext = driverContext.addOperatorContext(0, new PlanNodeId("op"), "TestOperator");
        operatorContext.setPipelineOperatorMetricsSupplier(() -> new Metrics(ImmutableMap.of("calls", new LongCount(pipelineMetricsCalls.incrementAndGet()))));
        operatorContext.setPipelineOperatorInfoSupplier(() -> new PartitionedOutputInfo(pipelineInfoCalls.incrementAndGet(), 0, 0));
        operatorContext.setInfoSupplier(() -> new PartitionedOutputInfo(operatorInfoCalls.incrementAndGet(), 0, 0));
        operatorContext.recordProcessedInput(128, 4);

        TaskStats summarized = taskContext.getSummarizedTaskStats();
        assertThat(summarized.pipelines()).isEmpty();
        assertThat(summarized.processedInputDataSize()).isEqualTo(DataSize.ofBytes(128));
        assertThat(summarized.processedInputPositions()).isEqualTo(4);
        assertThat(pipelineMetricsCalls.get()).isZero();
        assertThat(pipelineInfoCalls.get()).isZero();
        assertThat(operatorInfoCalls.get()).isZero();

        // Full stats still invoke the suppliers as expected
        TaskStats full = taskContext.getTaskStats();
        assertThat(full.pipelines()).hasSize(1);
        assertThat(pipelineMetricsCalls.get()).isEqualTo(1);
        assertThat(pipelineInfoCalls.get()).isEqualTo(1);
        assertThat(operatorInfoCalls.get()).isEqualTo(1);
    }

    @Test
    void testBlockedDriversAndQueuedDriversBlockedReasonParity()
    {
        TaskContext taskContext = TestingTaskContext.builder(directExecutor(), scheduledExecutor, TEST_SESSION)
                .setMemoryPoolSize(DataSize.ofBytes(100))
                .build();
        PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);

        // Queued (not started) driver blocked on memory should NOT contribute to blockedReasons
        DriverContext queuedDriver = pipelineContext.addDriverContext();
        OperatorContext queuedOperator = queuedDriver.addOperatorContext(0, new PlanNodeId("op"), "Op");
        assertThat(queuedOperator.localUserMemoryContext().setBytes(200).isDone()).isFalse();

        TaskStats summarizedQueued = taskContext.getSummarizedTaskStats();
        TaskStats expectedQueued = taskContext.getTaskStats().summarize();
        assertTaskStatsEqual(summarizedQueued, expectedQueued);
        assertThat(summarizedQueued.queuedDrivers()).isEqualTo(1);
        assertThat(summarizedQueued.blockedDrivers()).isZero();
        assertThat(summarizedQueued.fullyBlocked()).isFalse();
        assertThat(summarizedQueued.blockedReasons()).isEmpty();

        // Start and block the driver
        queuedDriver.startProcessTimer();
        SettableFuture<Void> driverBlocked = SettableFuture.create();
        queuedDriver.recordBlocked(driverBlocked);

        TaskStats summarizedBlocked = taskContext.getSummarizedTaskStats();
        TaskStats expectedBlocked = taskContext.getTaskStats().summarize();
        assertThat(summarizedBlocked.blockedDrivers()).isEqualTo(1);
        assertThat(summarizedBlocked.runningDrivers()).isZero();
        assertThat(summarizedBlocked.fullyBlocked()).isEqualTo(expectedBlocked.fullyBlocked());
        assertThat(summarizedBlocked.blockedReasons()).isEqualTo(expectedBlocked.blockedReasons());
        assertThat(summarizedBlocked.blockedReasons()).containsExactly(WAITING_FOR_MEMORY);

        driverBlocked.set(null);
    }

    @Test
    void testSummarizedTaskStatsUpdatesCumulativeUserMemory()
            throws Exception
    {
        TaskContext taskContext = createTaskContext(directExecutor(), scheduledExecutor, TEST_SESSION);
        PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
        DriverContext driverContext = pipelineContext.addDriverContext();
        driverContext.startProcessTimer();
        OperatorContext operatorContext = driverContext.addOperatorContext(0, new PlanNodeId("op"), "Op");
        operatorContext.localUserMemoryContext().setBytes(10_000);

        TaskStats first = taskContext.getSummarizedTaskStats();
        assertThat(first.cumulativeUserMemory()).isZero();
        Thread.sleep(5);
        TaskStats second = taskContext.getSummarizedTaskStats();
        assertThat(second.cumulativeUserMemory()).isGreaterThan(0.0);
    }

    @Test
    void testSummarizedTaskStatsInitializesDonePipelineTimestamps()
    {
        TaskStateMachine taskStateMachine = new TaskStateMachine(new TaskId(new StageId("query", 0), 0, 0), directExecutor());
        TaskContext taskContext = createTaskContext(directExecutor(), scheduledExecutor, TEST_SESSION, taskStateMachine);
        taskContext.addPipelineContext(0, true, true, false);

        taskStateMachine.finished();

        TaskStats summarized = taskContext.getSummarizedTaskStats();
        assertThat(summarized.lastEndTime()).isNotNull();
        assertTaskStatsEqual(summarized, taskContext.getTaskStats().summarize());
    }

    private static void recordCompletedBlock(OperatorContext operatorContext)
    {
        SettableFuture<Void> blocked = SettableFuture.create();
        operatorContext.recordBlocked(blocked);
        blocked.set(null);
    }

    private static void recordOperationTiming(DriverContext driverContext, OperatorContext... operators)
    {
        OperationTimer timer = new OperationTimer(true, true);
        for (OperatorContext operator : operators) {
            operator.recordAddInput(timer, null);
            operator.recordGetOutput(timer, null);
            operator.recordFinish(timer);
        }
        driverContext.recordProcessed(timer);
    }

    private static void assertTaskStatsEqual(TaskStats actual, TaskStats expected)
    {
        assertTaskStatsEqual(actual, expected, false);
    }

    private static void assertTaskStatsEqual(TaskStats actual, TaskStats expected, boolean hasLiveDriverBlock)
    {
        assertThat(actual.createTime()).isEqualTo(expected.createTime());
        assertThat(actual.firstStartTime()).isEqualTo(expected.firstStartTime());
        assertThat(actual.lastStartTime()).isEqualTo(expected.lastStartTime());
        assertThat(actual.terminatingStartTime()).isEqualTo(expected.terminatingStartTime());
        assertThat(actual.lastEndTime()).isEqualTo(expected.lastEndTime());
        assertThat(actual.endTime()).isEqualTo(expected.endTime());
        assertThat(actual.elapsedTime().roundTo(NANOSECONDS)).isLessThanOrEqualTo(expected.elapsedTime().roundTo(NANOSECONDS));
        if (actual.firstStartTime() == null) {
            assertThat(actual.queuedTime().roundTo(NANOSECONDS)).isLessThanOrEqualTo(expected.queuedTime().roundTo(NANOSECONDS));
        }
        else {
            assertThat(actual.queuedTime()).isEqualTo(expected.queuedTime());
        }

        assertThat(actual.totalDrivers()).isEqualTo(expected.totalDrivers());
        assertThat(actual.queuedDrivers()).isEqualTo(expected.queuedDrivers());
        assertThat(actual.queuedPartitionedDrivers()).isEqualTo(expected.queuedPartitionedDrivers());
        assertThat(actual.queuedPartitionedSplitsWeight()).isEqualTo(expected.queuedPartitionedSplitsWeight());
        assertThat(actual.runningDrivers()).isEqualTo(expected.runningDrivers());
        assertThat(actual.runningPartitionedDrivers()).isEqualTo(expected.runningPartitionedDrivers());
        assertThat(actual.runningPartitionedSplitsWeight()).isEqualTo(expected.runningPartitionedSplitsWeight());
        assertThat(actual.blockedDrivers()).isEqualTo(expected.blockedDrivers());
        assertThat(actual.completedDrivers()).isEqualTo(expected.completedDrivers());

        assertThat(actual.cumulativeUserMemory()).isLessThanOrEqualTo(expected.cumulativeUserMemory());
        assertThat(actual.userMemoryReservation()).isEqualTo(expected.userMemoryReservation());
        assertThat(actual.peakUserMemoryReservation()).isEqualTo(expected.peakUserMemoryReservation());
        assertThat(actual.revocableMemoryReservation()).isEqualTo(expected.revocableMemoryReservation());
        assertThat(actual.spilledDataSize()).isEqualTo(expected.spilledDataSize());

        assertThat(actual.totalScheduledTime().roundTo(NANOSECONDS)).isCloseTo(expected.totalScheduledTime().roundTo(NANOSECONDS), within(100L));
        assertThat(actual.totalCpuTime().roundTo(NANOSECONDS)).isCloseTo(expected.totalCpuTime().roundTo(NANOSECONDS), within(100L));
        if (hasLiveDriverBlock) {
            assertThat(actual.totalBlockedTime().roundTo(NANOSECONDS)).isLessThanOrEqualTo(expected.totalBlockedTime().roundTo(NANOSECONDS));
        }
        else {
            assertThat(actual.totalBlockedTime().roundTo(NANOSECONDS)).isCloseTo(expected.totalBlockedTime().roundTo(NANOSECONDS), within(100L));
        }
        assertThat(actual.fullyBlocked()).isEqualTo(expected.fullyBlocked());
        assertThat(actual.blockedReasons()).isEqualTo(expected.blockedReasons());

        assertThat(actual.physicalInputDataSize()).isEqualTo(expected.physicalInputDataSize());
        assertThat(actual.physicalInputPositions()).isEqualTo(expected.physicalInputPositions());
        assertThat(actual.physicalInputReadTime().roundTo(NANOSECONDS)).isCloseTo(expected.physicalInputReadTime().roundTo(NANOSECONDS), within(100L));
        assertThat(actual.internalNetworkInputDataSize()).isEqualTo(expected.internalNetworkInputDataSize());
        assertThat(actual.internalNetworkInputPositions()).isEqualTo(expected.internalNetworkInputPositions());
        assertThat(actual.processedInputDataSize()).isEqualTo(expected.processedInputDataSize());
        assertThat(actual.processedInputPositions()).isEqualTo(expected.processedInputPositions());
        assertThat(actual.inputBlockedTime().roundTo(NANOSECONDS)).isCloseTo(expected.inputBlockedTime().roundTo(NANOSECONDS), within(100L));
        assertThat(actual.outputDataSize()).isEqualTo(expected.outputDataSize());
        assertThat(actual.outputPositions()).isEqualTo(expected.outputPositions());
        assertThat(actual.outputBlockedTime().roundTo(NANOSECONDS)).isCloseTo(expected.outputBlockedTime().roundTo(NANOSECONDS), within(100L));
        assertThat(actual.writerInputDataSize()).isEqualTo(expected.writerInputDataSize());
        assertThat(actual.physicalWrittenDataSize()).isEqualTo(expected.physicalWrittenDataSize());
        assertThat(actual.maxWriterCount()).isEqualTo(expected.maxWriterCount());
        assertThat(actual.fullGcCount()).isEqualTo(expected.fullGcCount());
        assertThat(actual.fullGcTime()).isEqualTo(expected.fullGcTime());
        assertThat(actual.pipelines()).isEqualTo(expected.pipelines());
    }
}
