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
package io.trino.execution.executor.timesharing;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ForwardingListenableFuture.SimpleForwardingListenableFuture;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.testing.TestingTicker;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.trino.execution.SplitRunner;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.executor.TaskExecutor;
import io.trino.execution.executor.TaskHandle;
import io.trino.execution.executor.TaskMemory;
import io.trino.execution.executor.TestingTaskMemory;
import io.trino.spi.QueryId;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.OptionalInt;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.Phaser;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.execution.executor.TestingTaskMemory.NO_TASK_MEMORY;
import static io.trino.execution.executor.timesharing.MultilevelSplitQueue.LEVEL_CONTRIBUTION_CAP;
import static io.trino.execution.executor.timesharing.MultilevelSplitQueue.LEVEL_THRESHOLD_SECONDS;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.util.EmbedVersion.testingVersionEmbedder;
import static java.lang.Double.isNaN;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestTimeSharingTaskExecutor
{
    @RepeatedTest(100)
    public void testTasksComplete()
            throws Exception
    {
        TestingTicker ticker = new TestingTicker();
        Duration splitProcessingDurationThreshold = new Duration(10, MINUTES);

        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(4, 8, 3, 4, ticker);

        taskExecutor.start();
        try {
            ticker.increment(20, MILLISECONDS);
            TaskId taskId = new TaskId(new StageId("test", 0), 0, 0);
            TaskHandle taskHandle = taskExecutor.addTask(taskId, () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);

            Phaser beginPhase = new Phaser();
            beginPhase.register();
            Phaser verificationComplete = new Phaser();
            verificationComplete.register();

            // add two jobs
            TestingJob driver1 = new TestingJob(ticker, new Phaser(), beginPhase, verificationComplete, 10, 0);
            ListenableFuture<Void> future1 = getOnlyElement(taskExecutor.enqueueSplits(taskHandle, true, ImmutableList.of(driver1)));
            TestingJob driver2 = new TestingJob(ticker, new Phaser(), beginPhase, verificationComplete, 10, 0);
            ListenableFuture<Void> future2 = getOnlyElement(taskExecutor.enqueueSplits(taskHandle, true, ImmutableList.of(driver2)));
            assertThat(driver1.getCompletedPhases()).isEqualTo(0);
            assertThat(driver2.getCompletedPhases()).isEqualTo(0);

            // verify worker have arrived but haven't processed yet
            beginPhase.arriveAndAwaitAdvance();
            assertThat(driver1.getCompletedPhases()).isEqualTo(0);
            assertThat(driver2.getCompletedPhases()).isEqualTo(0);
            ticker.increment(60, SECONDS);
            assertThat(taskExecutor.getStuckSplitTaskIds(splitProcessingDurationThreshold, _ -> true)).isEmpty();
            assertThat(taskExecutor.getRunAwaySplitCount()).isEqualTo(0);
            ticker.increment(600, SECONDS);
            assertThat(taskExecutor.getRunAwaySplitCount()).isEqualTo(2);
            assertThat(taskExecutor.getStuckSplitTaskIds(splitProcessingDurationThreshold, _ -> true)).isEqualTo(ImmutableSet.of(taskId));

            verificationComplete.arriveAndAwaitAdvance();

            // advance one phase and verify
            beginPhase.arriveAndAwaitAdvance();
            assertThat(driver1.getCompletedPhases()).isEqualTo(1);
            assertThat(driver2.getCompletedPhases()).isEqualTo(1);

            verificationComplete.arriveAndAwaitAdvance();

            // add one more job
            TestingJob driver3 = new TestingJob(ticker, new Phaser(), beginPhase, verificationComplete, 10, 0);
            ListenableFuture<Void> future3 = getOnlyElement(taskExecutor.enqueueSplits(taskHandle, false, ImmutableList.of(driver3)));

            // advance one phase and verify
            beginPhase.arriveAndAwaitAdvance();
            assertThat(driver1.getCompletedPhases()).isEqualTo(2);
            assertThat(driver2.getCompletedPhases()).isEqualTo(2);
            assertThat(driver3.getCompletedPhases()).isEqualTo(0);
            verificationComplete.arriveAndAwaitAdvance();

            // advance to the end of the first two task and verify
            beginPhase.arriveAndAwaitAdvance();
            for (int i = 0; i < 7; i++) {
                verificationComplete.arriveAndAwaitAdvance();
                beginPhase.arriveAndAwaitAdvance();
                assertThat(beginPhase.getPhase()).isEqualTo(verificationComplete.getPhase() + 1);
            }
            assertThat(driver1.getCompletedPhases()).isEqualTo(10);
            assertThat(driver2.getCompletedPhases()).isEqualTo(10);
            assertThat(driver3.getCompletedPhases()).isEqualTo(8);
            future1.get(1, SECONDS);
            future2.get(1, SECONDS);
            verificationComplete.arriveAndAwaitAdvance();

            // advance two more times and verify
            beginPhase.arriveAndAwaitAdvance();
            verificationComplete.arriveAndAwaitAdvance();
            beginPhase.arriveAndAwaitAdvance();
            assertThat(driver1.getCompletedPhases()).isEqualTo(10);
            assertThat(driver2.getCompletedPhases()).isEqualTo(10);
            assertThat(driver3.getCompletedPhases()).isEqualTo(10);
            future3.get(1, SECONDS);
            verificationComplete.arriveAndAwaitAdvance();

            assertThat(driver1.getFirstPhase()).isEqualTo(0);
            assertThat(driver2.getFirstPhase()).isEqualTo(0);
            assertThat(driver3.getFirstPhase()).isEqualTo(2);

            assertThat(driver1.getLastPhase()).isEqualTo(10);
            assertThat(driver2.getLastPhase()).isEqualTo(10);
            assertThat(driver3.getLastPhase()).isEqualTo(12);

            // no splits remaining
            ticker.increment(610, SECONDS);
            assertThat(taskExecutor.getStuckSplitTaskIds(splitProcessingDurationThreshold, _ -> true)).isEmpty();
            assertThat(taskExecutor.getRunAwaySplitCount()).isEqualTo(0);
        }
        finally {
            taskExecutor.stop();
        }
    }

    @RepeatedTest(100)
    public void testQuantaFairness()
    {
        TestingTicker ticker = new TestingTicker();
        TaskExecutor taskExecutor = new TimeSharingTaskExecutor(1, 2, 3, 4, ticker);

        taskExecutor.start();
        try {
            ticker.increment(20, MILLISECONDS);
            TaskHandle shortQuantaTaskHandle = taskExecutor.addTask(new TaskId(new StageId("short_quanta", 0), 0, 0), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            TaskHandle longQuantaTaskHandle = taskExecutor.addTask(new TaskId(new StageId("long_quanta", 0), 0, 0), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);

            Phaser endQuantaPhaser = new Phaser();

            TestingJob shortQuantaDriver = new TestingJob(ticker, new Phaser(), new Phaser(), endQuantaPhaser, 10, 10);
            TestingJob longQuantaDriver = new TestingJob(ticker, new Phaser(), new Phaser(), endQuantaPhaser, 10, 20);

            taskExecutor.enqueueSplits(shortQuantaTaskHandle, true, ImmutableList.of(shortQuantaDriver));
            taskExecutor.enqueueSplits(longQuantaTaskHandle, true, ImmutableList.of(longQuantaDriver));

            for (int i = 0; i < 11; i++) {
                endQuantaPhaser.arriveAndAwaitAdvance();
            }

            assertThat(shortQuantaDriver.getCompletedPhases() >= 7 && shortQuantaDriver.getCompletedPhases() <= 8).isTrue();
            assertThat(longQuantaDriver.getCompletedPhases() >= 3 && longQuantaDriver.getCompletedPhases() <= 4).isTrue();

            endQuantaPhaser.arriveAndDeregister();
        }
        finally {
            taskExecutor.stop();
        }
    }

    @RepeatedTest(100)
    public void testLevelMovement()
    {
        TestingTicker ticker = new TestingTicker();
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(2, 2, 3, 4, ticker);

        taskExecutor.start();
        try {
            ticker.increment(20, MILLISECONDS);
            TimeSharingTaskHandle testTaskHandle = taskExecutor.addTask(new TaskId(new StageId("test", 0), 0, 0), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);

            Phaser globalPhaser = new Phaser();
            globalPhaser.bulkRegister(3); // 2 taskExecutor threads + test thread

            int quantaTimeMills = 500;
            int phasesPerSecond = 1000 / quantaTimeMills;
            int totalPhases = LEVEL_THRESHOLD_SECONDS[LEVEL_THRESHOLD_SECONDS.length - 1] * phasesPerSecond;
            TestingJob driver1 = new TestingJob(ticker, globalPhaser, new Phaser(), new Phaser(), totalPhases, quantaTimeMills);
            TestingJob driver2 = new TestingJob(ticker, globalPhaser, new Phaser(), new Phaser(), totalPhases, quantaTimeMills);

            taskExecutor.enqueueSplits(testTaskHandle, true, ImmutableList.of(driver1, driver2));

            int completedPhases = 0;
            for (int i = 0; i < (LEVEL_THRESHOLD_SECONDS.length - 1); i++) {
                for (; (completedPhases / phasesPerSecond) < LEVEL_THRESHOLD_SECONDS[i + 1]; completedPhases++) {
                    globalPhaser.arriveAndAwaitAdvance();
                }

                assertThat(testTaskHandle.getPriority().getLevel()).isEqualTo(i + 1);
            }

            globalPhaser.arriveAndDeregister();
        }
        finally {
            taskExecutor.stop();
        }
    }

    @RepeatedTest(100)
    public void testLevelMultipliers()
            throws Exception
    {
        TestingTicker ticker = new TestingTicker();
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(6, 3, 3, 4, new MultilevelSplitQueue(2), ticker);

        taskExecutor.start();
        try {
            ticker.increment(20, MILLISECONDS);
            for (int i = 0; i < (LEVEL_THRESHOLD_SECONDS.length - 1); i++) {
                TaskHandle[] taskHandles = {
                        taskExecutor.addTask(new TaskId(new StageId("test1", 0), 0, 0), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY),
                        taskExecutor.addTask(new TaskId(new StageId("test2", 0), 0, 0), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY),
                        taskExecutor.addTask(new TaskId(new StageId("test3", 0), 0, 0), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY),
                };

                // move task 0 to next level
                TestingJob task0Job = new TestingJob(ticker, new Phaser(), new Phaser(), new Phaser(), 1, LEVEL_THRESHOLD_SECONDS[i + 1] * 1000);
                taskExecutor.enqueueSplits(
                        taskHandles[0],
                        true,
                        ImmutableList.of(task0Job));
                // move tasks 1 and 2 to this level
                TestingJob task1Job = new TestingJob(ticker, new Phaser(), new Phaser(), new Phaser(), 1, LEVEL_THRESHOLD_SECONDS[i] * 1000);
                taskExecutor.enqueueSplits(
                        taskHandles[1],
                        true,
                        ImmutableList.of(task1Job));
                TestingJob task2Job = new TestingJob(ticker, new Phaser(), new Phaser(), new Phaser(), 1, LEVEL_THRESHOLD_SECONDS[i] * 1000);
                taskExecutor.enqueueSplits(
                        taskHandles[2],
                        true,
                        ImmutableList.of(task2Job));

                task0Job.getCompletedFuture().get();
                task1Job.getCompletedFuture().get();
                task2Job.getCompletedFuture().get();

                // then, start new drivers for all tasks
                Phaser globalPhaser = new Phaser(7); // 6 taskExecutor threads + test thread
                int phasesForNextLevel = LEVEL_THRESHOLD_SECONDS[i + 1] - LEVEL_THRESHOLD_SECONDS[i];
                TestingJob[] drivers = new TestingJob[6];
                for (int j = 0; j < 6; j++) {
                    drivers[j] = new TestingJob(ticker, globalPhaser, new Phaser(), new Phaser(), phasesForNextLevel, 1000);
                }

                taskExecutor.enqueueSplits(taskHandles[0], true, ImmutableList.of(drivers[0], drivers[1]));
                taskExecutor.enqueueSplits(taskHandles[1], true, ImmutableList.of(drivers[2], drivers[3]));
                taskExecutor.enqueueSplits(taskHandles[2], true, ImmutableList.of(drivers[4], drivers[5]));

                // run all three drivers
                int lowerLevelStart = drivers[2].getCompletedPhases() + drivers[3].getCompletedPhases() + drivers[4].getCompletedPhases() + drivers[5].getCompletedPhases();
                int higherLevelStart = drivers[0].getCompletedPhases() + drivers[1].getCompletedPhases();
                while (Arrays.stream(drivers).noneMatch(TestingJob::isFinished)) {
                    globalPhaser.arriveAndAwaitAdvance();

                    int lowerLevelEnd = drivers[2].getCompletedPhases() + drivers[3].getCompletedPhases() + drivers[4].getCompletedPhases() + drivers[5].getCompletedPhases();
                    int lowerLevelTime = lowerLevelEnd - lowerLevelStart;
                    int higherLevelEnd = drivers[0].getCompletedPhases() + drivers[1].getCompletedPhases();
                    int higherLevelTime = higherLevelEnd - higherLevelStart;

                    if (higherLevelTime > 20) {
                        assertThat(lowerLevelTime).isGreaterThan((higherLevelTime * 2) - 10);
                        assertThat(higherLevelTime).isLessThan((lowerLevelTime * 2) + 10);
                    }
                }

                globalPhaser.arriveAndDeregister();
                taskExecutor.removeTask(taskHandles[0]);
                taskExecutor.removeTask(taskHandles[1]);
                taskExecutor.removeTask(taskHandles[2]);
            }
        }
        finally {
            taskExecutor.stop();
        }
    }

    @Test
    public void testTaskHandle()
    {
        TestingTicker ticker = new TestingTicker();
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(4, 8, 3, 4, ticker);

        taskExecutor.start();
        try {
            TaskId taskId = new TaskId(new StageId("test", 0), 0, 0);
            TimeSharingTaskHandle taskHandle = taskExecutor.addTask(taskId, () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);

            Phaser beginPhase = new Phaser();
            beginPhase.register();
            Phaser verificationComplete = new Phaser();
            verificationComplete.register();

            TestingJob driver1 = new TestingJob(ticker, new Phaser(), beginPhase, verificationComplete, 10, 0);
            TestingJob driver2 = new TestingJob(ticker, new Phaser(), beginPhase, verificationComplete, 10, 0);

            // force enqueue a split
            taskExecutor.enqueueSplits(taskHandle, true, ImmutableList.of(driver1));
            assertThat(taskHandle.getRunningLeafSplits()).isEqualTo(0);

            // normal enqueue a split
            taskExecutor.enqueueSplits(taskHandle, false, ImmutableList.of(driver2));
            assertThat(taskHandle.getRunningLeafSplits()).isEqualTo(1);

            // let the split continue to run
            beginPhase.arriveAndDeregister();
            verificationComplete.arriveAndDeregister();
        }
        finally {
            taskExecutor.stop();
        }
    }

    @Test
    public void testLevelContributionCap()
    {
        MultilevelSplitQueue splitQueue = new MultilevelSplitQueue(2);
        TimeSharingTaskHandle handle0 = new TimeSharingTaskHandle(new TaskId(new StageId("test0", 0), 0, 0), splitQueue, () -> 1, 1, new Duration(1, SECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
        TimeSharingTaskHandle handle1 = new TimeSharingTaskHandle(new TaskId(new StageId("test1", 0), 0, 0), splitQueue, () -> 1, 1, new Duration(1, SECONDS), OptionalInt.empty(), NO_TASK_MEMORY);

        for (int i = 0; i < (LEVEL_THRESHOLD_SECONDS.length - 1); i++) {
            long levelAdvanceTime = SECONDS.toNanos(LEVEL_THRESHOLD_SECONDS[i + 1] - LEVEL_THRESHOLD_SECONDS[i]);
            handle0.addScheduledNanos(levelAdvanceTime);
            assertThat(handle0.getPriority().getLevel()).isEqualTo(i + 1);

            handle1.addScheduledNanos(levelAdvanceTime);
            assertThat(handle1.getPriority().getLevel()).isEqualTo(i + 1);

            assertThat(splitQueue.getLevelScheduledTime(i)).isEqualTo(2 * Math.min(levelAdvanceTime, LEVEL_CONTRIBUTION_CAP));
            assertThat(splitQueue.getLevelScheduledTime(i + 1)).isEqualTo(0);
        }
    }

    @Test
    public void testUpdateLevelWithCap()
    {
        MultilevelSplitQueue splitQueue = new MultilevelSplitQueue(2);
        TimeSharingTaskHandle handle0 = new TimeSharingTaskHandle(new TaskId(new StageId("test0", 0), 0, 0), splitQueue, () -> 1, 1, new Duration(1, SECONDS), OptionalInt.empty(), NO_TASK_MEMORY);

        long quantaNanos = MINUTES.toNanos(10);
        handle0.addScheduledNanos(quantaNanos);
        long cappedNanos = Math.min(quantaNanos, LEVEL_CONTRIBUTION_CAP);

        for (int i = 0; i < (LEVEL_THRESHOLD_SECONDS.length - 1); i++) {
            long thisLevelTime = Math.min(SECONDS.toNanos(LEVEL_THRESHOLD_SECONDS[i + 1] - LEVEL_THRESHOLD_SECONDS[i]), cappedNanos);
            assertThat(splitQueue.getLevelScheduledTime(i)).isEqualTo(thisLevelTime);
            cappedNanos -= thisLevelTime;
        }
    }

    @Test
    @Timeout(30)
    public void testMinMaxDriversPerTask()
    {
        int maxDriversPerTask = 2;
        MultilevelSplitQueue splitQueue = new MultilevelSplitQueue(2);
        TestingTicker ticker = new TestingTicker();
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(4, 16, 1, maxDriversPerTask, splitQueue, ticker);

        taskExecutor.start();
        try {
            TaskHandle testTaskHandle = taskExecutor.addTask(new TaskId(new StageId("test", 0), 0, 0), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);

            // enqueue all batches of splits
            int batchCount = 4;
            TestingJob[] splits = new TestingJob[8];
            Phaser[] phasers = new Phaser[batchCount];
            for (int batch = 0; batch < batchCount; batch++) {
                phasers[batch] = new Phaser();
                phasers[batch].register();
                TestingJob split1 = new TestingJob(ticker, new Phaser(), new Phaser(), phasers[batch], 1, 0);
                TestingJob split2 = new TestingJob(ticker, new Phaser(), new Phaser(), phasers[batch], 1, 0);
                splits[2 * batch] = split1;
                splits[2 * batch + 1] = split2;
                taskExecutor.enqueueSplits(testTaskHandle, false, ImmutableList.of(split1, split2));
            }

            // assert that the splits are processed in batches as expected
            for (int batch = 0; batch < batchCount; batch++) {
                // wait until the current batch starts
                waitUntilSplitsStart(ImmutableList.of(splits[2 * batch], splits[2 * batch + 1]));
                // assert that only the splits including and up to the current batch are running and the rest haven't started yet
                assertSplitStates(2 * batch + 1, splits);
                // complete the current batch
                phasers[batch].arriveAndDeregister();
            }
        }
        finally {
            taskExecutor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafSplitsAboveGuaranteedDriversStartInRoundRobinOrder()
    {
        TestingTicker ticker = new TestingTicker();
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(3, 3, 1, 4, ticker);

        taskExecutor.start();
        try {
            TaskHandle firstTask = taskExecutor.addTask(new TaskId(new StageId("first", 0), 0, 0), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            TaskHandle secondTask = taskExecutor.addTask(new TaskId(new StageId("second", 0), 0, 0), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);

            Phaser guaranteedSplitsPhaser = new Phaser(1);
            TestingJob firstGuaranteed = new TestingJob(ticker, new Phaser(), new Phaser(), guaranteedSplitsPhaser, 1, 0);
            TestingJob secondGuaranteed = new TestingJob(ticker, new Phaser(), new Phaser(), guaranteedSplitsPhaser, 1, 0);
            taskExecutor.enqueueSplits(firstTask, false, ImmutableList.of(firstGuaranteed));
            taskExecutor.enqueueSplits(secondTask, false, ImmutableList.of(secondGuaranteed));

            Phaser firstExtraPhaser = new Phaser(1);
            TestingJob firstExtra = new TestingJob(ticker, new Phaser(), new Phaser(), firstExtraPhaser, 1, 0);
            taskExecutor.enqueueSplits(firstTask, false, ImmutableList.of(firstExtra));
            waitUntilSplitsStart(ImmutableList.of(firstGuaranteed, secondGuaranteed, firstExtra));

            Phaser firstQueuedPhaser = new Phaser(1);
            Phaser secondQueuedPhaser = new Phaser(1);
            TestingJob firstQueued = new TestingJob(ticker, new Phaser(), new Phaser(), firstQueuedPhaser, 1, 0);
            TestingJob secondQueued = new TestingJob(ticker, new Phaser(), new Phaser(), secondQueuedPhaser, 1, 0);
            taskExecutor.enqueueSplits(firstTask, false, ImmutableList.of(firstQueued));
            taskExecutor.enqueueSplits(secondTask, false, ImmutableList.of(secondQueued));

            firstExtraPhaser.arriveAndDeregister();
            waitUntilSplitsStart(ImmutableList.of(secondQueued));
            assertThat(firstQueued.isStarted()).isFalse();

            secondQueuedPhaser.arriveAndDeregister();
            waitUntilSplitsStart(ImmutableList.of(firstQueued));

            firstQueuedPhaser.arriveAndDeregister();
            guaranteedSplitsPhaser.arriveAndDeregister();
        }
        finally {
            taskExecutor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testTasksWithQueuedLeafSplits()
    {
        TestingTicker ticker = new TestingTicker();
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(2, 2, 1, 2, ticker);

        taskExecutor.start();
        try {
            TaskHandle firstTask = taskExecutor.addTask(new TaskId(new StageId("first", 0), 0, 0), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            TaskHandle secondTask = taskExecutor.addTask(new TaskId(new StageId("second", 0), 0, 0), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);

            Phaser runningSplitsPhaser = new Phaser(1);
            TestingJob firstRunning = new TestingJob(ticker, new Phaser(), new Phaser(), runningSplitsPhaser, 1, 0);
            TestingJob secondRunning = new TestingJob(ticker, new Phaser(), new Phaser(), runningSplitsPhaser, 1, 0);
            taskExecutor.enqueueSplits(firstTask, false, ImmutableList.of(firstRunning));
            taskExecutor.enqueueSplits(secondTask, false, ImmutableList.of(secondRunning));
            waitUntilSplitsStart(ImmutableList.of(firstRunning, secondRunning));
            assertThat(taskExecutor.getTasksWithQueuedLeafSplitsCount()).isZero();

            Phaser queuedSplitsPhaser = new Phaser(1);
            TestingJob firstQueued = new TestingJob(ticker, new Phaser(), new Phaser(), queuedSplitsPhaser, 1, 0);
            TestingJob secondQueued = new TestingJob(ticker, new Phaser(), new Phaser(), queuedSplitsPhaser, 1, 0);
            taskExecutor.enqueueSplits(firstTask, false, ImmutableList.of(firstQueued));
            taskExecutor.enqueueSplits(secondTask, false, ImmutableList.of(secondQueued));
            assertThat(taskExecutor.getTasksWithQueuedLeafSplitsCount()).isEqualTo(2);

            taskExecutor.removeTask(firstTask);
            assertThat(taskExecutor.getTasksWithQueuedLeafSplitsCount()).isZero();

            runningSplitsPhaser.arriveAndDeregister();
            queuedSplitsPhaser.arriveAndDeregister();
        }
        finally {
            taskExecutor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testUserSpecifiedMaxDriversPerTask()
    {
        MultilevelSplitQueue splitQueue = new MultilevelSplitQueue(2);
        TestingTicker ticker = new TestingTicker();
        // create a task executor with min/max drivers per task to be 2 and 4
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(4, 16, 2, 4, splitQueue, ticker);

        taskExecutor.start();
        try {
            // overwrite the max drivers per task to be 1
            TaskHandle testTaskHandle = taskExecutor.addTask(new TaskId(new StageId("test", 0), 0, 0), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.of(1), NO_TASK_MEMORY);

            // enqueue all batches of splits
            int batchCount = 4;
            TestingJob[] splits = new TestingJob[4];
            Phaser[] phasers = new Phaser[batchCount];
            for (int batch = 0; batch < batchCount; batch++) {
                phasers[batch] = new Phaser();
                phasers[batch].register();
                TestingJob split = new TestingJob(ticker, new Phaser(), new Phaser(), phasers[batch], 1, 0);
                splits[batch] = split;
                taskExecutor.enqueueSplits(testTaskHandle, false, ImmutableList.of(split));
            }

            // assert that the splits are processed in batches as expected
            for (int batch = 0; batch < batchCount; batch++) {
                // wait until the current batch starts
                waitUntilSplitsStart(ImmutableList.of(splits[batch]));
                // assert that only the splits including and up to the current batch are running and the rest haven't started yet
                assertSplitStates(batch, splits);
                // complete the current batch
                phasers[batch].arriveAndDeregister();
            }
        }
        finally {
            taskExecutor.stop();
        }
    }

    @Test
    public void testMinDriversPerTaskWhenTargetConcurrencyIncreases()
    {
        MultilevelSplitQueue splitQueue = new MultilevelSplitQueue(2);
        TestingTicker ticker = new TestingTicker();
        // create a task executor with min/max drivers per task to be 2
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(4, 1, 2, 2, splitQueue, ticker);

        taskExecutor.start();
        try {
            TaskHandle testTaskHandle = taskExecutor.addTask(
                    new TaskId(new StageId(new QueryId("test"), 0), 0, 0),
                    // make sure buffer is underutilized
                    () -> 0,
                    1,
                    new Duration(1, MILLISECONDS),
                    OptionalInt.of(2),
                    NO_TASK_MEMORY);

            // create 3 splits
            int batchCount = 3;
            TestingJob[] splits = new TestingJob[3];
            Phaser[] phasers = new Phaser[batchCount];
            for (int batch = 0; batch < batchCount; batch++) {
                phasers[batch] = new Phaser();
                phasers[batch].register();
                TestingJob split = new TestingJob(ticker, new Phaser(), new Phaser(), phasers[batch], 1, 0);
                splits[batch] = split;
            }

            taskExecutor.enqueueSplits(testTaskHandle, false, ImmutableList.copyOf(splits));
            // wait until first split starts
            waitUntilSplitsStart(ImmutableList.of(splits[0]));
            // remaining splits shouldn't start because initial split concurrency is 1
            assertSplitStates(0, splits);

            // complete first split (SplitConcurrencyController for TaskHandle should increase concurrency since buffer is underutilized)
            phasers[0].arriveAndDeregister();

            // 2 remaining splits should be started
            waitUntilSplitsStart(ImmutableList.of(splits[1], splits[2]));
        }
        finally {
            taskExecutor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testQueuedSplitStartsWhenTargetConcurrencyIncreasesBeforeSplitFinishes()
    {
        MultilevelSplitQueue splitQueue = new MultilevelSplitQueue(2);
        TestingTicker ticker = new TestingTicker();
        // 1 guaranteed driver per task, so only the initial split concurrency of 1 starts a split
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(4, 2, 1, 2, splitQueue, ticker);

        taskExecutor.start();
        try {
            TaskHandle testTaskHandle = taskExecutor.addTask(
                    new TaskId(new StageId(new QueryId("test"), 0), 0, 0),
                    // make sure buffer is underutilized
                    () -> 0,
                    1,
                    new Duration(1, MILLISECONDS),
                    OptionalInt.of(2),
                    NO_TASK_MEMORY);

            Phaser firstSplitPhaser = new Phaser();
            firstSplitPhaser.register();
            // each quanta advances the ticker past the adjustment interval
            TestingJob firstSplit = new TestingJob(ticker, new Phaser(), new Phaser(), firstSplitPhaser, 2, 10);
            Phaser secondSplitPhaser = new Phaser();
            secondSplitPhaser.register();
            TestingJob secondSplit = new TestingJob(ticker, new Phaser(), new Phaser(), secondSplitPhaser, 1, 10);

            taskExecutor.enqueueSplits(testTaskHandle, false, ImmutableList.of(firstSplit, secondSplit));
            waitUntilSplitsStart(ImmutableList.of(firstSplit));
            assertThat(secondSplit.isStarted()).isFalse();

            // finishing the first quanta raises the target concurrency to 2 while the first split keeps running
            firstSplitPhaser.arrive();
            waitUntilSplitsStart(ImmutableList.of(secondSplit));
            assertThat(firstSplit.getCompletedFuture().isDone()).isFalse();

            firstSplitPhaser.arriveAndDeregister();
            secondSplitPhaser.arriveAndDeregister();
        }
        finally {
            taskExecutor.stop();
        }
    }

    @Test
    public void testLeafSplitsSize()
    {
        MultilevelSplitQueue splitQueue = new MultilevelSplitQueue(2);
        TestingTicker ticker = new TestingTicker();
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(4, 1, 2, 2, splitQueue, ticker);

        TaskHandle testTaskHandle = taskExecutor.addTask(new TaskId(new StageId("test", 0), 0, 0), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
        TestingJob driver1 = new TestingJob(ticker, new Phaser(), new Phaser(), new Phaser(), 1, 500);
        TestingJob driver2 = new TestingJob(ticker, new Phaser(), new Phaser(), new Phaser(), 1, 1000 / 500);

        ticker.increment(0, TimeUnit.SECONDS);
        taskExecutor.enqueueSplits(testTaskHandle, false, ImmutableList.of(driver1, driver2));
        assertThat(isNaN(taskExecutor.getLeafSplitsSize().getAllTime().getMax())).isTrue();

        ticker.increment(1, TimeUnit.SECONDS);
        taskExecutor.enqueueSplits(testTaskHandle, false, ImmutableList.of(driver1));
        assertThat(taskExecutor.getLeafSplitsSize().getAllTime().getMax()).isEqualTo(2.0);

        ticker.increment(1, TimeUnit.SECONDS);
        taskExecutor.enqueueSplits(testTaskHandle, true, ImmutableList.of(driver1));
        assertThat(taskExecutor.getLeafSplitsSize().getAllTime().getMax()).isEqualTo(2.0);
    }

    @Test
    public void testSplitQueuedTimeRecordedPerStartedLeafSplit()
            throws Exception
    {
        TestingTicker ticker = new TestingTicker();
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(4, 8, 3, 4, ticker);
        taskExecutor.start();
        try {
            TaskHandle taskHandle = taskExecutor.addTask(new TaskId(new StageId("test", 0), 0, 0), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);

            List<ListenableFuture<Void>> futures = new ArrayList<>(taskExecutor.enqueueSplits(taskHandle, false, ImmutableList.of(
                    new TestingJob(ticker, new Phaser(), new Phaser(), new Phaser(), 1, 0),
                    new TestingJob(ticker, new Phaser(), new Phaser(), new Phaser(), 1, 0),
                    new TestingJob(ticker, new Phaser(), new Phaser(), new Phaser(), 1, 0),
                    new TestingJob(ticker, new Phaser(), new Phaser(), new Phaser(), 1, 0))));
            futures.addAll(taskExecutor.enqueueSplits(taskHandle, true, ImmutableList.of(
                    new TestingJob(ticker, new Phaser(), new Phaser(), new Phaser(), 1, 0),
                    new TestingJob(ticker, new Phaser(), new Phaser(), new Phaser(), 1, 0))));
            for (ListenableFuture<Void> future : futures) {
                future.get(10, SECONDS);
            }

            assertThat(taskExecutor.getSplitQueuedTime().getAllTime().snapshot().count()).isEqualTo(4.0);
            taskExecutor.removeTask(taskHandle);
        }
        finally {
            taskExecutor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testStartedSplitOfferedWhenEnqueueFails()
            throws Exception
    {
        TestingTicker ticker = new TestingTicker();
        AtomicInteger splitSpansCreated = new AtomicInteger();
        Tracer throwingTracer = spanName -> {
            if (spanName.startsWith("split") && splitSpansCreated.incrementAndGet() == 2) {
                throw new RuntimeException("tracer failure");
            }
            return noopTracer().spanBuilder(spanName);
        };
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(4, 8, 3, 4, new Duration(10, MINUTES), testingVersionEmbedder(), throwingTracer, new MultilevelSplitQueue(2), ticker, true);
        taskExecutor.start();
        try {
            TaskHandle taskHandle = taskExecutor.addTask(new TaskId(new StageId("test", 0), 0, 0), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            TestingJob driver1 = new TestingJob(ticker, new Phaser(), new Phaser(), new Phaser(), 1, 0);
            TestingJob driver2 = new TestingJob(ticker, new Phaser(), new Phaser(), new Phaser(), 1, 0);

            assertThatThrownBy(() -> taskExecutor.enqueueSplits(taskHandle, false, ImmutableList.of(driver1, driver2)))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessage("tracer failure");

            // first split was started before the failure; flush in the finally block offers it to the wait queue
            driver1.getCompletedFuture().get(10, SECONDS);
            assertThat(driver2.isStarted()).isFalse();
            taskExecutor.removeTask(taskHandle);
        }
        finally {
            taskExecutor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testDestroyedBlockedSplitIsDiscardedAfterReoffer()
            throws Exception
    {
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(4, 8, 3, 4, new TestingTicker());
        taskExecutor.start();
        try {
            TaskHandle taskHandle = taskExecutor.addTask(new TaskId(new StageId("test", 0), 0, 0), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            BlockedSplit split = new BlockedSplit();
            taskExecutor.enqueueSplits(taskHandle, false, ImmutableList.of(split));
            assertEventually(new Duration(10, SECONDS), () -> assertThat(taskExecutor.getBlockedSplits()).isEqualTo(1));

            // destroys the blocked split; the registered unblock listener still re-offers it to the wait queue
            taskExecutor.removeTask(taskHandle);
            split.unblock();

            // the wait queue drops the destroyed split
            assertEventually(new Duration(10, SECONDS), () -> {
                assertThat(taskExecutor.getWaitingSplits()).isEqualTo(0);
                assertThat(taskExecutor.getBlockedSplits()).isEqualTo(0);
                assertThat(taskExecutor.getRunningSplits()).isEqualTo(0);
                assertThat(taskExecutor.getTotalSplits()).isEqualTo(0);
            });
        }
        finally {
            taskExecutor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testUnblockedSplitOfRemovedTaskIsNotQueued()
            throws Exception
    {
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(1, 8, 3, 4, new TestingTicker());
        taskExecutor.start();
        try {
            TaskHandle removedTaskHandle = taskExecutor.addTask(new TaskId(new StageId("removed", 0), 0, 0), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            ListenerTrackingBlockedSplit blockedSplit = new ListenerTrackingBlockedSplit();
            taskExecutor.enqueueSplits(removedTaskHandle, true, ImmutableList.of(blockedSplit));
            assertEventually(new Duration(10, SECONDS), () -> assertThat(taskExecutor.getBlockedSplits()).isEqualTo(1));

            TaskHandle runningTaskHandle = taskExecutor.addTask(new TaskId(new StageId("running", 0), 0, 0), () -> 0, 10, new Duration(1, MILLISECONDS), OptionalInt.empty(), NO_TASK_MEMORY);
            RunnerHoldingSplit runnerHoldingSplit = new RunnerHoldingSplit();
            taskExecutor.enqueueSplits(runningTaskHandle, true, ImmutableList.of(runnerHoldingSplit));
            assertThat(runnerHoldingSplit.awaitStarted()).isTrue();

            taskExecutor.removeTask(removedTaskHandle);
            blockedSplit.unblock();
            assertThat(blockedSplit.awaitListener()).isTrue();
            assertThat(taskExecutor.getWaitingSplits()).isEqualTo(0);

            runnerHoldingSplit.close();
            assertEventually(new Duration(10, SECONDS), () -> assertThat(taskExecutor.getRunningSplits()).isEqualTo(0));
            taskExecutor.removeTask(runningTaskHandle);
        }
        finally {
            taskExecutor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafAdmissionSkipsParkedTask()
    {
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(4, 1, 1, 4, new TestingTicker());
        taskExecutor.start();
        try {
            TaskHandle parkedTask = addLeafAdmissionTask(taskExecutor, "parked", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            AdmissionSplit parkedSplit = new AdmissionSplit(BlockedReason.OUTPUT, false);
            AdmissionSplit parkedTaskQueuedSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
            taskExecutor.enqueueSplits(parkedTask, false, ImmutableList.of(parkedSplit));
            assertEventually(new Duration(10, SECONDS), () -> assertThat(taskExecutor.getBlockedSplits()).isEqualTo(1));
            taskExecutor.enqueueSplits(parkedTask, false, ImmutableList.of(parkedTaskQueuedSplit));

            TaskHandle readingTask = addLeafAdmissionTask(taskExecutor, "reading", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            AdmissionSplit readingSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
            AdmissionSplit readingTaskQueuedSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
            taskExecutor.enqueueSplits(readingTask, false, ImmutableList.of(readingSplit, readingTaskQueuedSplit));

            assertEventually(new Duration(10, SECONDS), () -> assertThat(taskExecutor.getBlockedSplits()).isEqualTo(3));
            assertThat(readingTaskQueuedSplit.isStarted()).isTrue();
            assertThat(parkedTaskQueuedSplit.isStarted()).isFalse();
            assertThat(taskExecutor.getLeafSplitsAdmittedAboveMinDrivers()).isEqualTo(1);
            assertThat(taskExecutor.getInFlightLeafSplits()).isEqualTo(2);
            taskExecutor.removeTask(parkedTask);
            taskExecutor.removeTask(readingTask);
            assertThat(taskExecutor.getInFlightLeafSplits()).isEqualTo(0);
        }
        finally {
            taskExecutor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafAdmissionStartsBuildScanBehindParkedProbe()
    {
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(4, 1, 1, 4, new TestingTicker());
        taskExecutor.start();
        try {
            TaskHandle probeTask = addLeafAdmissionTask(taskExecutor, "probe", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            AdmissionSplit probeSplit = new AdmissionSplit(BlockedReason.OPERATOR, false);
            AdmissionSplit probeQueuedSplit = new AdmissionSplit(BlockedReason.OPERATOR, false);
            taskExecutor.enqueueSplits(probeTask, false, ImmutableList.of(probeSplit));
            assertEventually(new Duration(10, SECONDS), () -> assertThat(taskExecutor.getBlockedSplits()).isEqualTo(1));
            taskExecutor.enqueueSplits(probeTask, false, ImmutableList.of(probeQueuedSplit));

            TaskHandle buildTask = addLeafAdmissionTask(taskExecutor, "build", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            List<AdmissionSplit> buildSplits = ImmutableList.of(
                    new AdmissionSplit(BlockedReason.SOURCE, true),
                    new AdmissionSplit(BlockedReason.SOURCE, true),
                    new AdmissionSplit(BlockedReason.SOURCE, true));
            taskExecutor.enqueueSplits(buildTask, false, buildSplits);

            assertEventually(new Duration(10, SECONDS), () -> assertThat(buildSplits).allMatch(AdmissionSplit::isStarted));
            assertThat(probeQueuedSplit.isStarted()).isFalse();
            assertThat(taskExecutor.getLeafSplitsAdmittedAboveMinDrivers()).isEqualTo(2);
            buildSplits.forEach(AdmissionSplit::release);
            taskExecutor.removeTask(probeTask);
            taskExecutor.removeTask(buildTask);
        }
        finally {
            taskExecutor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafAdmissionStartsQueuedBuildScanWhenProbeParks()
    {
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(3, 1, 1, 4, new TestingTicker());
        taskExecutor.start();
        try {
            TaskHandle probeTask = addLeafAdmissionTask(taskExecutor, "probe", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            AdmissionSplit busySplit = new AdmissionSplit(BlockedReason.OUTPUT, true);
            AdmissionSplit probeSplit = new AdmissionSplit(BlockedReason.OPERATOR, true);
            taskExecutor.enqueueSplits(probeTask, true, ImmutableList.of(busySplit));
            taskExecutor.enqueueSplits(probeTask, false, ImmutableList.of(probeSplit));
            assertEventually(new Duration(10, SECONDS), () -> assertThat(busySplit.isStarted() && probeSplit.isStarted()).isTrue());

            TaskHandle buildTask = addLeafAdmissionTask(taskExecutor, "build", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            AdmissionSplit buildSplit = new AdmissionSplit(BlockedReason.SOURCE, true);
            AdmissionSplit queuedBuildSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
            taskExecutor.enqueueSplits(buildTask, false, ImmutableList.of(buildSplit, queuedBuildSplit));
            assertEventually(new Duration(10, SECONDS), () -> assertThat(buildSplit.isStarted()).isTrue());
            assertThat(queuedBuildSplit.isStarted()).isFalse();

            probeSplit.release();
            assertEventually(new Duration(10, SECONDS), () -> assertThat(queuedBuildSplit.isStarted()).isTrue());
            assertThat(taskExecutor.getLeafSplitsAdmittedAboveMinDrivers()).isEqualTo(1);
            busySplit.release();
            buildSplit.release();
            taskExecutor.removeTask(probeTask);
            taskExecutor.removeTask(buildTask);
        }
        finally {
            taskExecutor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafAdmissionStartsSplitsInRoundRobinOrder()
    {
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(3, 1, 1, 4, new TestingTicker());
        taskExecutor.start();
        try {
            TaskHandle firstTask = addLeafAdmissionTask(taskExecutor, "first", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            TaskHandle secondTask = addLeafAdmissionTask(taskExecutor, "second", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            AdmissionSplit busySplit = new AdmissionSplit(BlockedReason.OUTPUT, true);
            AdmissionSplit firstGuaranteedSplit = new AdmissionSplit(BlockedReason.SOURCE, true);
            AdmissionSplit secondGuaranteedSplit = new AdmissionSplit(BlockedReason.SOURCE, true);
            taskExecutor.enqueueSplits(firstTask, true, ImmutableList.of(busySplit));
            taskExecutor.enqueueSplits(firstTask, false, ImmutableList.of(firstGuaranteedSplit));
            taskExecutor.enqueueSplits(secondTask, false, ImmutableList.of(secondGuaranteedSplit));
            assertEventually(new Duration(10, SECONDS), () -> assertThat(busySplit.isStarted() && firstGuaranteedSplit.isStarted() && secondGuaranteedSplit.isStarted()).isTrue());

            AdmissionSplit firstQueuedSplit = new AdmissionSplit(BlockedReason.SOURCE, true);
            AdmissionSplit firstLaterQueuedSplit = new AdmissionSplit(BlockedReason.SOURCE, true);
            AdmissionSplit secondQueuedSplit = new AdmissionSplit(BlockedReason.SOURCE, true);
            taskExecutor.enqueueSplits(firstTask, false, ImmutableList.of(firstQueuedSplit, firstLaterQueuedSplit));
            taskExecutor.enqueueSplits(secondTask, false, ImmutableList.of(secondQueuedSplit));

            firstGuaranteedSplit.release();
            assertEventually(new Duration(10, SECONDS), () -> assertThat(firstQueuedSplit.isStarted()).isTrue());
            assertThat(secondQueuedSplit.isStarted()).isFalse();

            firstQueuedSplit.release();
            assertEventually(new Duration(10, SECONDS), () -> assertThat(secondQueuedSplit.isStarted()).isTrue());
            assertThat(firstLaterQueuedSplit.isStarted()).isFalse();
            assertThat(taskExecutor.getLeafSplitsAdmittedAboveMinDrivers()).isEqualTo(2);

            busySplit.release();
            secondGuaranteedSplit.release();
            secondQueuedSplit.release();
            firstLaterQueuedSplit.release();
            taskExecutor.removeTask(firstTask);
            taskExecutor.removeTask(secondTask);
        }
        finally {
            taskExecutor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafAdmissionWaitsForIdleRunnerThread()
    {
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(2, 1, 1, 4, new TestingTicker());
        taskExecutor.start();
        try {
            TaskHandle taskHandle = addLeafAdmissionTask(taskExecutor, "test", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            AdmissionSplit busySplit = new AdmissionSplit(BlockedReason.OUTPUT, true);
            taskExecutor.enqueueSplits(taskHandle, true, ImmutableList.of(busySplit));
            assertEventually(new Duration(10, SECONDS), () -> assertThat(busySplit.isStarted()).isTrue());

            AdmissionSplit heldSplit = new AdmissionSplit(BlockedReason.SOURCE, true);
            AdmissionSplit queuedSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
            taskExecutor.enqueueSplits(taskHandle, false, ImmutableList.of(heldSplit, queuedSplit));
            assertEventually(new Duration(10, SECONDS), () -> assertThat(heldSplit.isStarted()).isTrue());

            AdmissionSplit intermediateSplit = new AdmissionSplit(BlockedReason.OUTPUT, false);
            taskExecutor.enqueueSplits(taskHandle, true, ImmutableList.of(intermediateSplit));
            heldSplit.release();

            assertEventually(new Duration(10, SECONDS), () -> assertThat(taskExecutor.getBlockedSplits()).isEqualTo(2));
            assertThat(taskExecutor.getLeafSplitsAdmittedAboveMinDrivers()).isEqualTo(0);
            assertThat(queuedSplit.isStarted()).isFalse();

            intermediateSplit.unblock();
            assertEventually(new Duration(10, SECONDS), () -> assertThat(queuedSplit.isStarted()).isTrue());
            assertThat(taskExecutor.getLeafSplitsAdmittedAboveMinDrivers()).isEqualTo(1);
            busySplit.release();
            taskExecutor.removeTask(taskHandle);
        }
        finally {
            taskExecutor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafAdmissionRefusedWithoutEstimate()
    {
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(4, 1, 1, 4, new TestingTicker());
        taskExecutor.start();
        try {
            TaskHandle taskHandle = addLeafAdmissionTask(taskExecutor, "test", new TestingTaskMemory(DataSize.ofBytes(0), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            AdmissionSplit queuedSplit = assertLeafAdmissionRefused(taskExecutor, taskHandle);
            assertThat(queuedSplit.isStarted()).isFalse();
        }
        finally {
            taskExecutor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafAdmissionRefusedNearQueryMemoryLimit()
    {
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(4, 1, 1, 4, new TestingTicker());
        taskExecutor.start();
        try {
            TaskHandle taskHandle = addLeafAdmissionTask(taskExecutor, "test", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(20, MEGABYTE), DataSize.of(100, MEGABYTE)));
            AdmissionSplit queuedSplit = assertLeafAdmissionRefused(taskExecutor, taskHandle);
            assertThat(queuedSplit.isStarted()).isFalse();
        }
        finally {
            taskExecutor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafAdmissionRefusedAtInFlightCap()
    {
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(1, 1, 1, 4, new TestingTicker());
        taskExecutor.start();
        try {
            TaskHandle taskHandle = addLeafAdmissionTask(taskExecutor, "test", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            AdmissionSplit blockedSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
            AdmissionSplit queuedSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
            taskExecutor.enqueueSplits(taskHandle, false, ImmutableList.of(blockedSplit));
            assertEventually(new Duration(10, SECONDS), () -> assertThat(taskExecutor.getInFlightLeafSplits()).isEqualTo(1));
            taskExecutor.enqueueSplits(taskHandle, false, ImmutableList.of(queuedSplit));

            TaskHandle otherTask = addLeafAdmissionTask(taskExecutor, "other", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            taskExecutor.enqueueSplits(otherTask, false, ImmutableList.of(new AdmissionSplit(BlockedReason.OUTPUT, false)));

            assertThat(taskExecutor.getCurrentLeafSplitsSize()).isEqualTo(2);
            assertThat(taskExecutor.getLeafSplitsAdmittedAboveMinDrivers()).isEqualTo(0);
            assertThat(queuedSplit.isStarted()).isFalse();
            taskExecutor.removeTask(taskHandle);
            taskExecutor.removeTask(otherTask);
        }
        finally {
            taskExecutor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafAdmissionSamplesRunningSplits()
    {
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(4, 1, 1, 4, new TestingTicker());
        taskExecutor.start();
        try {
            TaskHandle taskHandle = addLeafAdmissionTask(taskExecutor, "test", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            AdmissionSplit heldSplit = new AdmissionSplit(BlockedReason.SOURCE, true);
            taskExecutor.enqueueSplits(taskHandle, false, ImmutableList.of(heldSplit));
            assertEventually(new Duration(10, SECONDS), () -> assertThat(heldSplit.isStarted()).isTrue());

            AdmissionSplit queuedSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
            taskExecutor.enqueueSplits(taskHandle, false, ImmutableList.of(queuedSplit));

            assertThat(taskExecutor.getLeafSplitsAdmittedAboveMinDrivers()).isEqualTo(1);
            assertEventually(new Duration(10, SECONDS), () -> assertThat(queuedSplit.isStarted()).isTrue());
            heldSplit.release();
            taskExecutor.removeTask(taskHandle);
        }
        finally {
            taskExecutor.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testLeafAdmissionDisabled()
    {
        TimeSharingTaskExecutor taskExecutor = new TimeSharingTaskExecutor(4, 1, 1, 4, new Duration(10, MINUTES), testingVersionEmbedder(), noopTracer(), new MultilevelSplitQueue(2), new TestingTicker(), false);
        taskExecutor.start();
        try {
            TaskHandle taskHandle = addLeafAdmissionTask(taskExecutor, "test", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
            AdmissionSplit heldSplit = new AdmissionSplit(BlockedReason.SOURCE, true);
            taskExecutor.enqueueSplits(taskHandle, false, ImmutableList.of(heldSplit));
            assertEventually(new Duration(10, SECONDS), () -> assertThat(heldSplit.isStarted()).isTrue());

            AdmissionSplit queuedSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
            taskExecutor.enqueueSplits(taskHandle, false, ImmutableList.of(queuedSplit));
            assertThat(taskExecutor.getLeafSplitsAdmittedAboveMinDrivers()).isEqualTo(0);
            assertThat(queuedSplit.isStarted()).isFalse();

            heldSplit.unblock();
            heldSplit.release();
            assertEventually(new Duration(10, SECONDS), () -> assertThat(queuedSplit.isStarted()).isTrue());
            assertThat(taskExecutor.getLeafSplitsAdmittedAboveMinDrivers()).isEqualTo(0);
            taskExecutor.removeTask(taskHandle);
        }
        finally {
            taskExecutor.stop();
        }
    }

    // Blocks a split of the task on its source and returns its queued split once another query's split is admitted.
    private static AdmissionSplit assertLeafAdmissionRefused(TimeSharingTaskExecutor taskExecutor, TaskHandle taskHandle)
    {
        AdmissionSplit blockedSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
        AdmissionSplit queuedSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
        taskExecutor.enqueueSplits(taskHandle, false, ImmutableList.of(blockedSplit, queuedSplit));
        assertEventually(new Duration(10, SECONDS), () -> assertThat(taskExecutor.getBlockedSplits()).isEqualTo(1));

        TaskHandle otherTask = addLeafAdmissionTask(taskExecutor, "other", new TestingTaskMemory(DataSize.of(1, MEGABYTE), DataSize.of(1, GIGABYTE), DataSize.of(1, GIGABYTE)));
        AdmissionSplit otherQueuedSplit = new AdmissionSplit(BlockedReason.SOURCE, false);
        taskExecutor.enqueueSplits(otherTask, false, ImmutableList.of(new AdmissionSplit(BlockedReason.SOURCE, false), otherQueuedSplit));
        assertEventually(new Duration(10, SECONDS), () -> assertThat(otherQueuedSplit.isStarted()).isTrue());

        assertThat(taskExecutor.getLeafSplitsAdmittedAboveMinDrivers()).isEqualTo(1);
        taskExecutor.removeTask(taskHandle);
        taskExecutor.removeTask(otherTask);
        return queuedSplit;
    }

    private static TaskHandle addLeafAdmissionTask(TimeSharingTaskExecutor taskExecutor, String queryId, TaskMemory taskMemory)
    {
        return taskExecutor.addTask(new TaskId(new StageId(queryId, 0), 0, 0), () -> 0, 4, new Duration(1, MILLISECONDS), OptionalInt.empty(), taskMemory);
    }

    private void assertSplitStates(int endIndex, TestingJob[] splits)
    {
        // assert that splits up to and including endIndex are all started
        for (int i = 0; i <= endIndex; i++) {
            assertThat(splits[i].isStarted()).isTrue();
        }

        // assert that splits starting from endIndex haven't started yet
        for (int i = endIndex + 1; i < splits.length; i++) {
            assertThat(splits[i].isStarted()).isFalse();
        }
    }

    private static void waitUntilSplitsStart(List<TestingJob> splits)
    {
        while (splits.stream().anyMatch(split -> !split.isStarted())) {
            try {
                Thread.sleep(200);
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
        }
    }

    private static class TestingJob
            implements SplitRunner
    {
        private final TestingTicker ticker;
        private final Phaser globalPhaser;
        private final Phaser beginQuantaPhaser;
        private final Phaser endQuantaPhaser;
        private final int requiredPhases;
        private final int quantaTimeMillis;
        private final AtomicInteger completedPhases = new AtomicInteger();

        private final AtomicInteger firstPhase = new AtomicInteger(-1);
        private final AtomicInteger lastPhase = new AtomicInteger(-1);

        private final AtomicBoolean started = new AtomicBoolean();
        private final SettableFuture<Void> completed = SettableFuture.create();

        public TestingJob(TestingTicker ticker, Phaser globalPhaser, Phaser beginQuantaPhaser, Phaser endQuantaPhaser, int requiredPhases, int quantaTimeMillis)
        {
            this.ticker = ticker;
            this.globalPhaser = globalPhaser;
            this.beginQuantaPhaser = beginQuantaPhaser;
            this.endQuantaPhaser = endQuantaPhaser;
            this.requiredPhases = requiredPhases;
            this.quantaTimeMillis = quantaTimeMillis;

            beginQuantaPhaser.register();
            endQuantaPhaser.register();

            if (globalPhaser.getRegisteredParties() == 0) {
                globalPhaser.register();
            }
        }

        private int getFirstPhase()
        {
            return firstPhase.get();
        }

        private int getLastPhase()
        {
            return lastPhase.get();
        }

        private int getCompletedPhases()
        {
            return completedPhases.get();
        }

        @Override
        public ListenableFuture<Void> processFor(Duration duration)
        {
            started.set(true);
            ticker.increment(quantaTimeMillis, MILLISECONDS);
            globalPhaser.arriveAndAwaitAdvance();
            int phase = beginQuantaPhaser.arriveAndAwaitAdvance();
            firstPhase.compareAndSet(-1, phase - 1);
            lastPhase.set(phase);
            endQuantaPhaser.arriveAndAwaitAdvance();
            if (completedPhases.incrementAndGet() >= requiredPhases) {
                endQuantaPhaser.arriveAndDeregister();
                beginQuantaPhaser.arriveAndDeregister();
                globalPhaser.arriveAndDeregister();
                completed.set(null);
            }

            return immediateVoidFuture();
        }

        @Override
        public String getInfo()
        {
            return "testing-split";
        }

        @Override
        public int getPipelineId()
        {
            return 0;
        }

        @Override
        public Span getPipelineSpan()
        {
            return Span.getInvalid();
        }

        @Override
        public boolean isFinished()
        {
            return completed.isDone();
        }

        public boolean isStarted()
        {
            return started.get();
        }

        @Override
        public void close() {}

        public Future<Void> getCompletedFuture()
        {
            return completed;
        }
    }

    private static class BlockedSplit
            implements SplitRunner
    {
        private final SettableFuture<Void> blocked = SettableFuture.create();
        private volatile boolean closed;

        @Override
        public int getPipelineId()
        {
            return 0;
        }

        @Override
        public Span getPipelineSpan()
        {
            return Span.getInvalid();
        }

        @Override
        public boolean isFinished()
        {
            return closed;
        }

        @Override
        public ListenableFuture<Void> processFor(Duration duration)
        {
            if (closed) {
                return immediateVoidFuture();
            }
            return blocked;
        }

        @Override
        public String getInfo()
        {
            return "blocked split";
        }

        @Override
        public void close()
        {
            closed = true;
        }

        public void unblock()
        {
            blocked.set(null);
        }
    }

    private static class ListenerTrackingBlockedSplit
            extends BlockedSplit
    {
        private final CountDownLatch listenerDone = new CountDownLatch(1);

        @Override
        public ListenableFuture<Void> processFor(Duration duration)
        {
            return new SimpleForwardingListenableFuture<>(super.processFor(duration))
            {
                @Override
                public void addListener(Runnable listener, Executor executor)
                {
                    super.addListener(() -> {
                        listener.run();
                        listenerDone.countDown();
                    }, executor);
                }
            };
        }

        public boolean awaitListener()
                throws InterruptedException
        {
            return listenerDone.await(10, SECONDS);
        }
    }

    private static class RunnerHoldingSplit
            implements SplitRunner
    {
        private final CountDownLatch started = new CountDownLatch(1);
        private final CountDownLatch closed = new CountDownLatch(1);

        @Override
        public int getPipelineId()
        {
            return 0;
        }

        @Override
        public Span getPipelineSpan()
        {
            return Span.getInvalid();
        }

        @Override
        public boolean isFinished()
        {
            return closed.getCount() == 0;
        }

        @Override
        public ListenableFuture<Void> processFor(Duration duration)
        {
            started.countDown();
            try {
                closed.await();
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return immediateVoidFuture();
        }

        @Override
        public String getInfo()
        {
            return "runner-holding-split";
        }

        @Override
        public void close()
        {
            closed.countDown();
        }

        public boolean awaitStarted()
                throws InterruptedException
        {
            return started.await(10, SECONDS);
        }
    }

    private static class AdmissionSplit
            implements SplitRunner
    {
        private final BlockedReason blockedReason;
        private final SettableFuture<Void> released = SettableFuture.create();
        private final SettableFuture<Void> blocked = SettableFuture.create();
        private volatile boolean started;
        private volatile boolean finished;

        private AdmissionSplit(BlockedReason blockedReason, boolean held)
        {
            this.blockedReason = blockedReason;
            if (!held) {
                released.set(null);
            }
        }

        @Override
        public int getPipelineId()
        {
            return 0;
        }

        @Override
        public Span getPipelineSpan()
        {
            return Span.getInvalid();
        }

        @Override
        public boolean isFinished()
        {
            return finished;
        }

        @Override
        public ListenableFuture<Void> processFor(Duration duration)
        {
            started = true;
            if (blocked.isDone()) {
                finished = true;
                return immediateVoidFuture();
            }
            getFutureValue(released);
            return blocked;
        }

        @Override
        public BlockedReason getBlockedReason()
        {
            return blockedReason;
        }

        @Override
        public String getInfo()
        {
            return "admission split";
        }

        @Override
        public void close()
        {
            finished = true;
        }

        public boolean isStarted()
        {
            return started;
        }

        public void release()
        {
            released.set(null);
        }

        public void unblock()
        {
            blocked.set(null);
        }
    }
}
