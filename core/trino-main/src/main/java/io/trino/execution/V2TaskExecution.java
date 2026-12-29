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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.concurrent.SetThreadName;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.trino.execution.SqlTaskExecution.DriverAndTaskTerminationTracker;
import io.trino.execution.buffer.BufferState;
import io.trino.execution.buffer.OutputBuffer;
import io.trino.execution.executor.TaskExecutor;
import io.trino.execution.executor.TaskHandle;
import io.trino.execution.v2.PipelinePlan;
import io.trino.operator.PipelineContext;
import io.trino.operator.TaskContext;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.SplitWeight;
import io.trino.spi.TrinoException;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.tracing.TrinoAttributes;
import jakarta.annotation.Nullable;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static java.util.Objects.requireNonNull;

/**
 * Runs the pipelines of a V2 task on the worker's task executor. It owns what
 * {@link SqlTaskExecution} does for a V2 task, without the stock driver paths: a driver per
 * partitioned split, the drivers of the task's lifetime, splits for the remote sources, and the
 * task's completion. It reports the weight of every partitioned split that finishes, so the
 * coordinator can send more without polling.
 */
@ThreadSafe
final class V2TaskExecution
{
    /**
     * Called on the notification executor.
     */
    interface SplitListener
    {
        void partitionedSplitFinished(long splitWeight);
    }

    private final TaskId taskId;
    private final TaskStateMachine taskStateMachine;
    private final Span taskSpan;
    private final TaskContext taskContext;
    private final OutputBuffer outputBuffer;
    private final TaskExecutor taskExecutor;
    private final Executor notificationExecutor;
    private final SplitListener splitListener;
    private final DriverAndTaskTerminationTracker terminationTracker;

    private final Map<PlanNodeId, Pipeline> partitionedPipelines;
    private final List<Pipeline> taskLifeCyclePipelines;
    private final Map<PlanNodeId, Pipeline> remoteSourcePipelines;
    private final List<Pipeline> allPipelines;
    private final List<PlanNodeId> sourceStartOrder;
    private final TaskHandle taskHandle;

    @GuardedBy("this")
    private final Map<PlanNodeId, Long> maxAcknowledgedSplitByPlanNode = new HashMap<>();
    // the partitioned source whose drivers are created now; a task runs its partitioned sources one after another
    @GuardedBy("this")
    private int schedulingOrdinal;
    // split runners created but not finished
    private final AtomicLong remainingSplitRunners = new AtomicLong();

    V2TaskExecution(
            TaskStateMachine taskStateMachine,
            TaskContext taskContext,
            Span taskSpan,
            OutputBuffer outputBuffer,
            List<PipelinePlan> pipelines,
            List<PlanNodeId> partitionedSourceOrder,
            TaskExecutor taskExecutor,
            Tracer tracer,
            Executor notificationExecutor,
            SplitListener splitListener)
    {
        this.taskStateMachine = requireNonNull(taskStateMachine, "taskStateMachine is null");
        this.taskId = taskStateMachine.getTaskId();
        this.taskContext = requireNonNull(taskContext, "taskContext is null");
        this.taskSpan = requireNonNull(taskSpan, "taskSpan is null");
        this.outputBuffer = requireNonNull(outputBuffer, "outputBuffer is null");
        this.taskExecutor = requireNonNull(taskExecutor, "taskExecutor is null");
        this.notificationExecutor = requireNonNull(notificationExecutor, "notificationExecutor is null");
        this.splitListener = requireNonNull(splitListener, "splitListener is null");
        this.terminationTracker = new DriverAndTaskTerminationTracker(taskStateMachine);
        this.sourceStartOrder = ImmutableList.copyOf(partitionedSourceOrder);

        Set<PlanNodeId> partitionedSources = ImmutableSet.copyOf(partitionedSourceOrder);
        ImmutableMap.Builder<PlanNodeId, Pipeline> partitioned = ImmutableMap.builder();
        ImmutableList.Builder<Pipeline> taskLifeCycle = ImmutableList.builder();
        ImmutableMap.Builder<PlanNodeId, Pipeline> remoteSources = ImmutableMap.builder();
        for (PipelinePlan plan : pipelines) {
            Optional<PlanNodeId> sourceId = plan.getSourceId();
            if (sourceId.isPresent() && partitionedSources.contains(sourceId.get())) {
                partitioned.put(sourceId.get(), new Pipeline(plan, tracer, true));
            }
            else {
                Pipeline pipeline = new Pipeline(plan, tracer, false);
                sourceId.ifPresent(planNodeId -> remoteSources.put(planNodeId, pipeline));
                taskLifeCycle.add(pipeline);
            }
        }
        this.partitionedPipelines = partitioned.buildOrThrow();
        this.taskLifeCyclePipelines = taskLifeCycle.build();
        this.remoteSourcePipelines = remoteSources.buildOrThrow();
        this.allPipelines = ImmutableList.<Pipeline>builder()
                .addAll(taskLifeCyclePipelines)
                .addAll(partitionedPipelines.values())
                .build();
        checkArgument(partitionedPipelines.keySet().equals(partitionedSources), "Fragment is partitioned, but not all partitioned drivers were found");

        if (taskStateMachine.getState().isTerminatingOrDone()) {
            // planning failed, so only the pipelines need closing
            taskHandle = null;
            try (var closer = UncheckedCloser.create()) {
                SqlTaskExecution.registerPipelineCleanup(closer, pipelines, terminationTracker);
            }
        }
        else {
            List<PipelineContext> leafPipelineContexts = partitionedPipelines.values().stream()
                    .map(pipeline -> pipeline.context)
                    .collect(toImmutableList());
            taskHandle = SqlTaskExecution.createTaskHandle(taskStateMachine, taskContext, outputBuffer, pipelines, taskExecutor, terminationTracker, SqlTaskExecution.createTaskMemory(taskContext, leafPipelineContexts));
        }
        taskStateMachine.addStateChangeListener(state -> {
            if (state.isDone()) {
                allPipelines.forEach(pipeline -> pipeline.span.end());
            }
        });
    }

    public TaskContext getTaskContext()
    {
        return taskContext;
    }

    /**
     * Starts the drivers of the task's lifetime. Must run before any split arrives, and not in the constructor,
     * since the callbacks it registers reach this object from other threads.
     */
    public synchronized void start()
    {
        try (SetThreadName _ = new SetThreadName("Task-" + taskId)) {
            if (taskHandle == null || taskStateMachine.getState().isTerminatingOrDone()) {
                return;
            }
            List<V2DriverSplitRunner> runners = new ArrayList<>();
            for (Pipeline pipeline : taskLifeCyclePipelines) {
                for (int i = 0; i < pipeline.plan.getDriverInstances().orElse(1); i++) {
                    runners.add(pipeline.createRunner(null));
                }
            }
            enqueue(true, runners, Optional.empty());
            for (Pipeline pipeline : taskLifeCyclePipelines) {
                pipeline.noMoreRunners();
            }
            outputBuffer.addStateChangeListener(state -> {
                if (state.isTerminal()) {
                    checkTaskCompletion();
                }
            });
            checkTaskCompletion();
        }
    }

    public void addSplitAssignments(List<SplitAssignment> splitAssignments)
    {
        requireNonNull(splitAssignments, "splitAssignments is null");
        checkState(!Thread.holdsLock(this), "Cannot add split assignments while holding the lock of the task execution");
        if (taskStateMachine.getState().isTerminatingOrDone()) {
            return;
        }
        try (SetThreadName _ = new SetThreadName("Task-" + taskId)) {
            for (PlanNodeId planNodeId : updateSplitAssignments(splitAssignments)) {
                // outside the lock, since a receiver can call back into the drivers
                remoteSourcePipelines.get(planNodeId).deliverSplits();
            }
            checkTaskCompletion();
        }
    }

    public synchronized Set<PlanNodeId> getNoMoreSplits()
    {
        ImmutableSet.Builder<PlanNodeId> noMoreSplits = ImmutableSet.builder();
        partitionedPipelines.forEach((planNodeId, pipeline) -> {
            if (pipeline.noMoreRunners.get()) {
                noMoreSplits.add(planNodeId);
            }
        });
        remoteSourcePipelines.forEach((planNodeId, pipeline) -> {
            if (pipeline.noMoreSplits.get()) {
                noMoreSplits.add(planNodeId);
            }
        });
        return noMoreSplits.build();
    }

    /**
     * Returns the remote sources whose splits changed.
     */
    private synchronized Set<PlanNodeId> updateSplitAssignments(List<SplitAssignment> splitAssignments)
    {
        ImmutableSet.Builder<PlanNodeId> updatedRemoteSources = ImmutableSet.builder();
        for (SplitAssignment assignment : splitAssignments) {
            PlanNodeId planNodeId = assignment.getPlanNodeId();
            // the coordinator never sends a split twice, but a split the task already has must not run twice
            long maxAcknowledged = maxAcknowledgedSplitByPlanNode.getOrDefault(planNodeId, Long.MIN_VALUE);
            List<ScheduledSplit> newSplits = new ArrayList<>(assignment.getSplits().size());
            long newMax = maxAcknowledged;
            for (ScheduledSplit split : assignment.getSplits()) {
                if (split.sequenceId() > maxAcknowledged) {
                    newSplits.add(split);
                }
                newMax = Math.max(newMax, split.sequenceId());
            }
            maxAcknowledgedSplitByPlanNode.put(planNodeId, newMax);
            if (newSplits.isEmpty() && !assignment.isNoMoreSplits()) {
                continue;
            }
            Pipeline partitioned = partitionedPipelines.get(planNodeId);
            if (partitioned != null) {
                partitioned.pendingSplits.addAll(newSplits);
                partitioned.context.splitsAdded(newSplits.size(), SplitWeight.rawValueSum(newSplits, split -> split.split().getSplitWeight()));
                if (assignment.isNoMoreSplits()) {
                    partitioned.noMoreSplits.set(true);
                }
            }
            else {
                Pipeline remote = remoteSourcePipelines.get(planNodeId);
                checkArgument(remote != null, "Task %s has no source %s", taskId, planNodeId);
                checkState(!remote.noMoreSplits.get() || newSplits.isEmpty(), "Task %s received splits for %s after no more splits", taskId, planNodeId);
                remote.queuedSplits.addAll(newSplits);
                if (assignment.isNoMoreSplits()) {
                    remote.noMoreSplits.set(true);
                }
                updatedRemoteSources.add(planNodeId);
            }
        }
        schedulePartitionedSources();
        return updatedRemoteSources.build();
    }

    @GuardedBy("this")
    private void schedulePartitionedSources()
    {
        while (schedulingOrdinal < sourceStartOrder.size()) {
            PlanNodeId planNodeId = sourceStartOrder.get(schedulingOrdinal);
            Pipeline pipeline = partitionedPipelines.get(planNodeId);
            List<V2DriverSplitRunner> runners = new ArrayList<>(pipeline.pendingSplits.size());
            List<Long> weights = new ArrayList<>(pipeline.pendingSplits.size());
            ScheduledSplit split;
            while ((split = pipeline.pendingSplits.poll()) != null) {
                runners.add(pipeline.createRunner(split));
                weights.add(split.split().getSplitWeight().getRawValue());
            }
            enqueue(false, runners, Optional.of(weights));
            if (!pipeline.noMoreSplits.get()) {
                return;
            }
            pipeline.noMoreRunners();
            schedulingOrdinal++;
        }
    }

    /**
     * @param splitWeights the weight of each partitioned split, reported when its runner finishes
     */
    private synchronized void enqueue(boolean forceRun, List<V2DriverSplitRunner> runners, Optional<List<Long>> splitWeights)
    {
        if (runners.isEmpty()) {
            return;
        }
        List<ListenableFuture<Void>> finished = taskExecutor.enqueueSplits(taskHandle, forceRun, runners);
        checkState(finished.size() == runners.size(), "Expected %s futures but got %s", runners.size(), finished.size());
        remainingSplitRunners.addAndGet(runners.size());
        for (int i = 0; i < finished.size(); i++) {
            boolean partitioned = splitWeights.isPresent();
            long weight = partitioned ? splitWeights.get().get(i) : 0;
            Futures.addCallback(finished.get(i), new FutureCallback<>()
            {
                @Override
                public void onSuccess(Void result)
                {
                    runnerFinished(partitioned, weight);
                }

                @Override
                public void onFailure(Throwable cause)
                {
                    taskStateMachine.failed(cause);
                    runnerFinished(partitioned, weight);
                }
            }, notificationExecutor);
        }
    }

    private void runnerFinished(boolean partitioned, long splitWeight)
    {
        try (SetThreadName _ = new SetThreadName("Task-" + taskId)) {
            if (partitioned) {
                splitListener.partitionedSplitFinished(splitWeight);
            }
            if (remainingSplitRunners.decrementAndGet() == 0) {
                checkTaskCompletion();
            }
        }
    }

    synchronized void checkTaskCompletion()
    {
        TaskState taskState = taskStateMachine.getState();
        if (taskState.isDone()) {
            return;
        }
        if (taskState.isTerminating()) {
            terminationTracker.checkTaskTermination();
            return;
        }
        // the output is lost, so neither waiting for the drivers nor creating more of them helps
        if (outputBuffer.getState() == BufferState.FAILED) {
            failWithOutputBuffer();
            return;
        }
        if (remainingSplitRunners.get() != 0) {
            return;
        }
        for (Pipeline pipeline : allPipelines) {
            if (!pipeline.plan.isNoMoreDrivers()) {
                return;
            }
        }
        outputBuffer.setNoMorePages();
        BufferState bufferState = outputBuffer.getState();
        if (!bufferState.isTerminal()) {
            taskStateMachine.transitionToFlushing();
            return;
        }
        if (bufferState == BufferState.FINISHED) {
            taskStateMachine.finished();
            return;
        }
        if (bufferState == BufferState.FAILED) {
            failWithOutputBuffer();
            return;
        }
        // only an aborted task aborts its buffer, so this changes nothing
        taskStateMachine.failed(new TrinoException(GENERIC_INTERNAL_ERROR, "Unexpected buffer state: " + bufferState));
    }

    private void failWithOutputBuffer()
    {
        taskStateMachine.failed(outputBuffer.getFailureCause()
                .orElseGet(() -> new TrinoException(GENERIC_INTERNAL_ERROR, "Output buffer is failed but the failure cause is missing")));
    }

    private final class Pipeline
    {
        private final PipelinePlan plan;
        private final PipelineContext context;
        private final Span span;
        // runners created whose driver is not bound yet
        private final AtomicInteger pendingCreations = new AtomicInteger();
        private final AtomicBoolean noMoreRunners = new AtomicBoolean();
        private final AtomicBoolean noMoreSplits = new AtomicBoolean();
        // splits of a partitioned source that wait for their turn, guarded by the task execution
        private final ArrayDeque<ScheduledSplit> pendingSplits = new ArrayDeque<>();
        // splits of a remote source that wait for delivery
        private final ConcurrentLinkedQueue<ScheduledSplit> queuedSplits = new ConcurrentLinkedQueue<>();
        @GuardedBy("this")
        private boolean endDelivered;

        private Pipeline(PipelinePlan plan, Tracer tracer, boolean partitioned)
        {
            this.plan = plan;
            this.context = taskContext.addPipelineContext(plan.getPipelineId(), plan.isInputDriver(), plan.isOutputDriver(), partitioned);
            this.span = tracer.spanBuilder("pipeline")
                    .setParent(Context.current().with(taskSpan))
                    .setAttribute(TrinoAttributes.QUERY_ID, taskId.queryId().toString())
                    .setAttribute(TrinoAttributes.STAGE_ID, taskId.stageId().toString())
                    .setAttribute(TrinoAttributes.TASK_ID, taskId.toString())
                    .setAttribute(TrinoAttributes.PIPELINE_ID, taskId.stageId() + "-" + context.getPipelineId())
                    .startSpan();
        }

        private V2DriverSplitRunner createRunner(@Nullable ScheduledSplit split)
        {
            checkState(!noMoreRunners.get(), "No more runners for pipeline %s", plan.getPipelineId());
            pendingCreations.incrementAndGet();
            long weight = split == null ? 0 : split.split().getSplitWeight().getRawValue();
            return new V2DriverSplitRunner(plan, context.addDriverContext(weight), span, split, terminationTracker, this::driverBound);
        }

        private void driverBound()
        {
            if (pendingCreations.decrementAndGet() == 0) {
                closeFactoryIfFullyCreated();
            }
        }

        private void noMoreRunners()
        {
            noMoreRunners.set(true);
            closeFactoryIfFullyCreated();
        }

        private void closeFactoryIfFullyCreated()
        {
            if (!plan.isNoMoreDrivers() && noMoreRunners.get() && pendingCreations.get() == 0) {
                plan.noMoreDrivers();
                span.addEvent("driver-factory-closed");
            }
        }

        /**
         * Remote readers share one receiver, before the first reader binds and after the last one closes the factory.
         */
        private synchronized void deliverSplits()
        {
            // read the end before draining, since a concurrent assignment adds its splits before it sets the end and delivers again
            boolean lastBatch = noMoreSplits.get();
            var receiver = plan.remoteSplitReceiver().orElseThrow();
            ScheduledSplit split;
            while ((split = queuedSplits.poll()) != null) {
                receiver.addSplit(split.split());
            }
            if (lastBatch && !endDelivered) {
                endDelivered = true;
                receiver.noMoreSplits();
            }
        }
    }
}
