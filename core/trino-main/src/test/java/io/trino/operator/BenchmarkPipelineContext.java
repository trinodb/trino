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

import java.util.ArrayList;
import java.util.List;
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
public class BenchmarkPipelineContext
{
    @State(Scope.Thread)
    public static class PipelineData
    {
        @Param({"8", "32"})
        private int driverCount = 32;

        @Param("4")
        private int operatorsPerDriver = 4;

        private ExecutorService executor;
        private ScheduledExecutorService scheduledExecutor;
        private PlanNodeId[] planNodeIds;
        private OperatorContext singleOperatorContext;

        @Setup(Level.Trial)
        public void setup()
        {
            executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
            scheduledExecutor = newScheduledThreadPool(1, daemonThreadsNamed(getClass().getSimpleName() + "-scheduled-%s"));
            planNodeIds = new PlanNodeId[operatorsPerDriver];
            for (int i = 0; i < operatorsPerDriver; i++) {
                planNodeIds[i] = new PlanNodeId("operator-" + i);
            }

            TaskContext taskContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION);
            PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
            DriverContext driverContext = pipelineContext.addDriverContext();
            singleOperatorContext = driverContext.addOperatorContext(0, planNodeIds[0], "Operator0");
            singleOperatorContext.recordProcessedInput(16_384, 1024);
            OperationTimer timer = new OperationTimer(false, false);
            singleOperatorContext.recordGetOutput(timer, null);
            driverContext.recordProcessed(timer);
        }

        @TearDown(Level.Trial)
        public void tearDown()
        {
            executor.shutdownNow();
            scheduledExecutor.shutdownNow();
        }
    }

    @Benchmark
    public PipelineStats driverLifecycle(PipelineData data)
    {
        TaskContext taskContext = createTaskContext(data.executor, data.scheduledExecutor, TEST_SESSION);
        PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);

        List<DriverContext> drivers = new ArrayList<>(data.driverCount);
        for (int driverIndex = 0; driverIndex < data.driverCount; driverIndex++) {
            DriverContext driverContext = pipelineContext.addDriverContext();
            driverContext.startProcessTimer();
            for (int operatorId = 0; operatorId < data.operatorsPerDriver; operatorId++) {
                OperatorContext operatorContext = driverContext.addOperatorContext(operatorId, data.planNodeIds[operatorId], "Operator" + operatorId);
                operatorContext.recordProcessedInput(16_384, 1024);
                OperationTimer timer = new OperationTimer(false, false);
                operatorContext.recordGetOutput(timer, null);
                operatorContext.recordFinish(timer);
                driverContext.recordProcessed(timer);
            }
            drivers.add(driverContext);
        }

        for (DriverContext driverContext : drivers) {
            driverContext.finished();
        }
        return pipelineContext.getPipelineStats();
    }

    @Benchmark
    public OperatorStats getOperatorStats(PipelineData data)
    {
        return data.singleOperatorContext.getOperatorStats();
    }

    static void main()
            throws RunnerException
    {
        PipelineData data = new PipelineData();
        data.setup();
        BenchmarkPipelineContext instance = new BenchmarkPipelineContext();
        instance.driverLifecycle(data);
        instance.getOperatorStats(data);
        data.tearDown();

        benchmark(BenchmarkPipelineContext.class)
                .withOptions(optionsBuilder -> optionsBuilder
                        .addProfiler(GCProfiler.class)
                        .jvmArgs("-Xmx4g"))
                .run();
    }
}
