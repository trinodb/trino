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
import io.trino.operator.output.PartitionedOutputOperator.PartitionedOutputInfo;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.spi.metrics.Metrics;
import io.trino.sql.planner.plan.PlanNodeId;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.profile.GCProfiler;
import org.openjdk.jmh.runner.RunnerException;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;

@SuppressWarnings("MethodMayBeStatic")
@State(Scope.Thread)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(1)
@Warmup(iterations = 5, time = 500, timeUnit = TimeUnit.MILLISECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.AverageTime)
public class BenchmarkTaskContext
{
    @State(Scope.Thread)
    public static class TaskData
    {
        @Param("4")
        private int pipelineCount = 4;

        @Param("16")
        private int driversPerPipeline = 16;

        @Param("6")
        private int operatorsPerDriver = 6;

        private ExecutorService executor;
        private ScheduledExecutorService scheduledExecutor;
        private TaskContext taskContext;

        @Setup(Level.Trial)
        public void setup()
        {
            executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
            scheduledExecutor = newScheduledThreadPool(1, daemonThreadsNamed(getClass().getSimpleName() + "-scheduled-%s"));
            taskContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION);

            for (int pipelineId = 0; pipelineId < pipelineCount; pipelineId++) {
                boolean inputPipeline = pipelineId == 0;
                boolean outputPipeline = pipelineId == pipelineCount - 1;
                PipelineContext pipelineContext = taskContext.addPipelineContext(pipelineId, inputPipeline, outputPipeline, inputPipeline);
                if (inputPipeline) {
                    pipelineContext.splitsAdded(driversPerPipeline, driversPerPipeline * 100L);
                }

                for (int driverIndex = 0; driverIndex < driversPerPipeline; driverIndex++) {
                    DriverContext driverContext = pipelineContext.addDriverContext(inputPipeline ? 100L : 0L);
                    driverContext.startProcessTimer();
                    OperationTimer timer = new OperationTimer(true, true);
                    for (int operatorId = 0; operatorId < operatorsPerDriver; operatorId++) {
                        OperatorContext operatorContext = driverContext.addOperatorContext(
                                operatorId,
                                new PlanNodeId("p" + pipelineId + "-op-" + operatorId),
                                "Operator" + operatorId);
                        if (operatorId == 0) {
                            operatorContext.recordPhysicalInputWithTiming(16_384, 1024, 1_000_000);
                            operatorContext.recordProcessedInput(16_384, 1024);
                            operatorContext.setPipelineOperatorMetricsSupplier(() -> new Metrics(ImmutableMap.of("sharedMetric", new LongCount(1))));
                        }
                        if (operatorId == operatorsPerDriver - 1) {
                            operatorContext.recordOutput(8_192, 512);
                            operatorContext.setInfoSupplier(() -> new PartitionedOutputInfo(1024, 0, 0));
                        }
                        operatorContext.setLatestMetrics(new Metrics(ImmutableMap.of("opMetric", new LongCount(driverIndex + 1L))));
                        operatorContext.recordAddInput(timer, null);
                        operatorContext.recordGetOutput(timer, null);
                    }
                    driverContext.recordProcessed(timer);
                    // finish half of the drivers to mirror a mid-flight task with completed + running drivers
                    if (driverIndex < driversPerPipeline / 2) {
                        driverContext.finished();
                    }
                }
            }
        }

        @TearDown(Level.Trial)
        public void tearDown()
        {
            executor.shutdownNow();
            scheduledExecutor.shutdownNow();
        }
    }

    @Benchmark
    public TaskStats fullThenSummarize(TaskData data)
    {
        return data.taskContext.getTaskStats().summarize();
    }

    @Benchmark
    public TaskStats summarizedFastPath(TaskData data)
    {
        return data.taskContext.getSummarizedTaskStats();
    }

    static void main()
            throws RunnerException
    {
        TaskData data = new TaskData();
        data.setup();
        BenchmarkTaskContext instance = new BenchmarkTaskContext();
        instance.fullThenSummarize(data);
        instance.summarizedFastPath(data);
        data.tearDown();

        benchmark(BenchmarkTaskContext.class)
                .withOptions(optionsBuilder -> optionsBuilder
                        .addProfiler(GCProfiler.class)
                        .jvmArgs("-Xmx4g"))
                .run();
    }
}
