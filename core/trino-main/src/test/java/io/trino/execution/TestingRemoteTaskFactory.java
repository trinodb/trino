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

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Multimap;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.slice.Slice;
import io.airlift.stats.TDigest;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Span;
import io.trino.Session;
import io.trino.execution.JoinKeySalting.ExtractedKey;
import io.trino.execution.JoinKeySalting.InstallationStatus;
import io.trino.execution.NodeTaskMap.PartitionedSplitCountTracker;
import io.trino.execution.StateMachine.StateChangeListener;
import io.trino.execution.buffer.BufferState;
import io.trino.execution.buffer.CheckpointSegment;
import io.trino.execution.buffer.OutputBufferInfo;
import io.trino.execution.buffer.OutputBufferStatus;
import io.trino.execution.buffer.OutputBuffers;
import io.trino.execution.buffer.SpoolingOutputStats;
import io.trino.metadata.Split;
import io.trino.node.InternalNode;
import io.trino.operator.TaskStats;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport;

import java.net.URI;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.units.DataSize.Unit.BYTE;
import static io.airlift.units.Duration.succinctDuration;
import static io.trino.execution.DynamicFiltersCollector.INITIAL_DYNAMIC_FILTERS_VERSION;
import static io.trino.util.Failures.toFailures;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

public class TestingRemoteTaskFactory
        implements RemoteTaskFactory
{
    private static final long TASK_INSTANCE_ID = 0x1337;

    private final Function<TaskId, TaskStats> taskStatsProvider;
    private final Map<TaskId, TestingRemoteTask> tasks = new HashMap<>();

    public TestingRemoteTaskFactory()
    {
        this(_ -> new TaskStats(Instant.now(), null));
    }

    public TestingRemoteTaskFactory(Function<TaskId, TaskStats> taskStatsProvider)
    {
        this.taskStatsProvider = requireNonNull(taskStatsProvider, "taskStatsProvider is null");
    }

    public static TaskStats taskStats(long physicalInputBytes, long physicalWrittenBytes, long outputBytes)
    {
        return new TaskStats(
                Instant.now(),
                null,
                null,
                null,
                null,
                null,
                succinctDuration(0, MILLISECONDS),
                succinctDuration(0, MILLISECONDS),
                0,
                0,
                0,
                0L,
                0,
                0,
                0L,
                0,
                0,
                0.0,
                DataSize.ofBytes(0),
                DataSize.ofBytes(0),
                DataSize.ofBytes(0),
                DataSize.ofBytes(0),
                succinctDuration(0, MILLISECONDS),
                succinctDuration(0, MILLISECONDS),
                succinctDuration(0, MILLISECONDS),
                false,
                ImmutableSet.of(),
                DataSize.ofBytes(physicalInputBytes),
                0,
                succinctDuration(0, MILLISECONDS),
                DataSize.ofBytes(0),
                0,
                DataSize.ofBytes(0),
                0,
                succinctDuration(0, MILLISECONDS),
                DataSize.ofBytes(outputBytes),
                0,
                succinctDuration(0, MILLISECONDS),
                DataSize.ofBytes(0),
                DataSize.ofBytes(physicalWrittenBytes),
                OptionalInt.empty(),
                0,
                succinctDuration(0, MILLISECONDS),
                ImmutableList.of());
    }

    @Override
    public synchronized RemoteTask createRemoteTask(
            Session session,
            Span stageSpan,
            TaskId taskId,
            InternalNode node,
            boolean speculative,
            PlanFragment fragment,
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials,
            Multimap<PlanNodeId, Split> initialSplits,
            OutputBuffers outputBuffers,
            PartitionedSplitCountTracker partitionedSplitCountTracker,
            Set<DynamicFilterId> outboundDynamicFilterIds,
            Optional<DataSize> estimatedMemory,
            boolean summarizeTaskInfo)
    {
        TestingRemoteTask task = new TestingRemoteTask(taskId, node.getNodeIdentifier(), fragment, () -> taskStatsProvider.apply(taskId));
        task.addSplits(initialSplits);
        task.setOutputBuffers(outputBuffers);
        checkState(tasks.put(taskId, task) == null, "task already exist: %s", taskId);
        return task;
    }

    public synchronized Map<TaskId, TestingRemoteTask> getTasks()
    {
        return ImmutableMap.copyOf(tasks);
    }

    public static class TestingRemoteTask
            implements RemoteTask
    {
        private final TaskStateMachine taskStateMachine;
        private final String nodeId;
        private final URI location;
        private final PlanFragment fragment;
        private final Supplier<TaskStats> taskStatsSupplier;

        private final AtomicLong nextTaskStatusVersion = new AtomicLong(TaskStatus.STARTING_VERSION);

        private final AtomicBoolean started = new AtomicBoolean();
        private final AtomicReference<DataSize> memoryReservation = new AtomicReference<>(DataSize.of(0, BYTE));
        private final Set<PlanNodeId> noMoreSplits = ConcurrentHashMap.newKeySet();
        @GuardedBy("this")
        private final Multimap<PlanNodeId, Split> splits = ArrayListMultimap.create();
        @GuardedBy("this")
        private OutputBuffers outputBuffers;
        private final List<SaltedKeys> saltedKeys = new CopyOnWriteArrayList<>();
        private final List<ExtractJoinKey> extractRequests = new CopyOnWriteArrayList<>();
        private final List<InstallJoinKey> installRequests = new CopyOnWriteArrayList<>();
        private volatile Consumer<OutputSkewReport> outputSkewListener = _ -> {};

        public record ExtractJoinKey(PlanNodeId joinId, Slice key, List<Integer> keyOrder, long maxBytes, SettableFuture<ExtractedKey> response) {}

        public record InstallJoinKey(PlanNodeId joinId, Slice rows, SettableFuture<InstallationStatus> response) {}

        public TestingRemoteTask(TaskId taskId, String nodeId, PlanFragment fragment)
        {
            this(taskId, nodeId, fragment, () -> new TaskStats(Instant.now(), null));
        }

        public TestingRemoteTask(TaskId taskId, String nodeId, PlanFragment fragment, Supplier<TaskStats> taskStatsSupplier)
        {
            this.taskStateMachine = new TaskStateMachine(taskId, directExecutor());
            this.nodeId = requireNonNull(nodeId, "nodeId is null");
            this.location = URI.create("fake://task/" + taskId + "/node/" + nodeId);
            this.fragment = requireNonNull(fragment, "fragment is null");
            this.taskStatsSupplier = requireNonNull(taskStatsSupplier, "taskStatsSupplier is null");
        }

        public PlanFragment getFragment()
        {
            return fragment;
        }

        @Override
        public TaskId getTaskId()
        {
            return taskStateMachine.getTaskId();
        }

        @Override
        public String getNodeId()
        {
            return nodeId;
        }

        @Override
        public String getNodeInstanceId()
        {
            return nodeId + "-instance";
        }

        @Override
        public TaskInfo getTaskInfo()
        {
            return new TaskInfo(
                    getTaskStatus(),
                    Instant.now(),
                    new OutputBufferInfo(
                            "TESTING",
                            BufferState.FINISHED,
                            false,
                            false,
                            0,
                            0,
                            0,
                            0,
                            Optional.empty(),
                            Optional.of(new TDigestHistogram(new TDigest())),
                            Optional.empty(),
                            Optional.empty()),
                    ImmutableSet.copyOf(noMoreSplits),
                    taskStatsSupplier.get(),
                    Optional.empty(),
                    false,
                    RuntimeConstraintWiringReport.EMPTY);
        }

        @Override
        public TaskStatus getTaskStatus()
        {
            TaskState state = taskStateMachine.getState();
            List<ExecutionFailureInfo> failures = ImmutableList.of();
            if (state == TaskState.FAILED) {
                failures = toFailures(taskStateMachine.getFailureCauses());
            }
            return new TaskStatus(
                    taskStateMachine.getTaskId(),
                    TASK_INSTANCE_ID,
                    nextTaskStatusVersion.getAndIncrement(),
                    state,
                    location,
                    nodeId,
                    false,
                    failures,
                    0,
                    0,
                    OutputBufferStatus.initial(),
                    DataSize.of(0, BYTE),
                    DataSize.of(0, BYTE),
                    DataSize.of(0, BYTE),
                    OptionalInt.empty(),
                    memoryReservation.get(),
                    memoryReservation.get(),
                    DataSize.of(0, BYTE),
                    0,
                    new Duration(0, MILLISECONDS),
                    INITIAL_DYNAMIC_FILTERS_VERSION,
                    0,
                    0,
                    0,
                    0,
                    ImmutableSet.of(),
                    Optional.empty(),
                    Optional.empty());
        }

        @Override
        public void start()
        {
            started.set(true);
        }

        public boolean isStarted()
        {
            return started.get();
        }

        public void setMemoryReservation(DataSize memoryReservation)
        {
            this.memoryReservation.set(requireNonNull(memoryReservation, "memoryReservation is null"));
        }

        @Override
        public synchronized void addSplits(Multimap<PlanNodeId, Split> splits)
        {
            this.splits.putAll(splits);
        }

        public synchronized Multimap<PlanNodeId, Split> getSplits()
        {
            return ImmutableListMultimap.copyOf(splits);
        }

        @Override
        public void noMoreSplits(PlanNodeId sourceId)
        {
            noMoreSplits.add(sourceId);
        }

        public Set<PlanNodeId> getNoMoreSplits()
        {
            return ImmutableSet.copyOf(noMoreSplits);
        }

        @Override
        public synchronized void setOutputBuffers(OutputBuffers outputBuffers)
        {
            this.outputBuffers = outputBuffers;
        }

        @Override
        public void setSaltedKeys(SaltedKeys saltedKeys)
        {
            this.saltedKeys.add(saltedKeys);
        }

        /**
         * All keys sent to the task so far, in order.
         */
        public List<SaltedKeys> getSaltedKeys()
        {
            return ImmutableList.copyOf(saltedKeys);
        }

        @Override
        public void setOutputSkewListener(Consumer<OutputSkewReport> listener)
        {
            outputSkewListener = requireNonNull(listener, "listener is null");
        }

        public void reportOutputSkew(OutputSkewReport report)
        {
            outputSkewListener.accept(report);
        }

        @Override
        public ListenableFuture<ExtractedKey> extractJoinKey(PlanNodeId joinId, Slice key, List<Integer> keyOrder, long maxBytes)
        {
            ExtractJoinKey request = new ExtractJoinKey(joinId, key, keyOrder, maxBytes, SettableFuture.create());
            extractRequests.add(request);
            return request.response();
        }

        /**
         * All extract requests so far, in order. The caller completes the response.
         */
        public List<ExtractJoinKey> getExtractRequests()
        {
            return ImmutableList.copyOf(extractRequests);
        }

        @Override
        public ListenableFuture<InstallationStatus> installJoinKey(PlanNodeId joinId, Slice rows)
        {
            InstallJoinKey request = new InstallJoinKey(joinId, rows, SettableFuture.create());
            installRequests.add(request);
            return request.response();
        }

        /**
         * All install requests so far, in order. The caller completes the response.
         */
        public List<InstallJoinKey> getInstallRequests()
        {
            return ImmutableList.copyOf(installRequests);
        }

        @Override
        public void setSpeculative(boolean speculative)
        {
            // ignore
        }

        public synchronized OutputBuffers getOutputBuffers()
        {
            return outputBuffers;
        }

        @Override
        public void addStateChangeListener(StateChangeListener<TaskStatus> stateChangeListener)
        {
            taskStateMachine.addStateChangeListener(_ -> stateChangeListener.stateChanged(getTaskStatus()));
        }

        @Override
        public void addFinalTaskInfoListener(StateChangeListener<TaskInfo> stateChangeListener)
        {
            AtomicBoolean done = new AtomicBoolean();
            StateChangeListener<TaskState> fireOnceStateChangeListener = state -> {
                if (state.isDone() && done.compareAndSet(false, true)) {
                    stateChangeListener.stateChanged(getTaskInfo());
                }
            };
            taskStateMachine.addStateChangeListener(fireOnceStateChangeListener);
            fireOnceStateChangeListener.stateChanged(taskStateMachine.getState());
        }

        @Override
        public ListenableFuture<Void> whenSplitQueueHasSpace(long weightThreshold)
        {
            return immediateVoidFuture();
        }

        @Override
        public void cancel()
        {
            taskStateMachine.cancel();
            taskStateMachine.terminationComplete();
        }

        @Override
        public void abort()
        {
            taskStateMachine.abort();
            taskStateMachine.terminationComplete();
        }

        @Override
        public PartitionedSplitsInfo getPartitionedSplitsInfo()
        {
            return PartitionedSplitsInfo.forZeroSplits();
        }

        @Override
        public void failRemotely(Throwable cause)
        {
            taskStateMachine.failed(cause);
            taskStateMachine.terminationComplete();
        }

        @Override
        public void failLocallyImmediately(Throwable cause)
        {
            taskStateMachine.failed(cause);
            taskStateMachine.terminationComplete();
        }

        @Override
        public void forceFinalizationUsingTaskStatus() {}

        @Override
        public PartitionedSplitsInfo getQueuedPartitionedSplitsInfo()
        {
            return PartitionedSplitsInfo.forZeroSplits();
        }

        public void finish()
        {
            taskStateMachine.finished();
        }

        @Override
        public int getUnacknowledgedPartitionedSplitCount()
        {
            return 0;
        }

        @Override
        public ListenableFuture<List<CheckpointSegment>> getCheckpointSegments()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<SpoolingOutputStats.Snapshot> retrieveAndDropSpoolingOutputStats()
        {
            throw new UnsupportedOperationException();
        }
    }
}
