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
package io.trino.execution.scheduler;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.execution.AdaptiveJoinPlan;
import io.trino.execution.FutureStateChange;
import io.trino.execution.RemoteTask;
import io.trino.execution.TaskStatus;
import io.trino.execution.scheduler.StageExecution.State;
import io.trino.sql.planner.plan.JoinNode.DistributionType;
import io.trino.sql.planner.plan.PlanFragmentId;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static java.util.Objects.requireNonNull;

/**
 * The stages around a join that broadcasts or partitions its build side depending on what the build stage produces.
 * <p>
 * The query starts with the stages of the partitioned plan. The join stage and the probe stage take part in the schedule
 * and pass on a cancellation, but they wait for the choice before they get a task or a split source. If the join
 * broadcasts, another join stage replaces both.
 */
@ThreadSafe
final class AdaptiveJoinStages
{
    private final AdaptiveJoinPlan plan;
    private final UndecidedPipelinedOutputBufferManager buildOutput;
    // Changed only while the scheduler is created
    private PipelinedOutputBufferManager partitionedOutput;
    private TaskLifecycleListener joinOutputListener;
    private final List<DeferredEvents> deferredEvents = new ArrayList<>();
    private StageExecution build;
    private StageExecution join;
    private StageExecution probe;

    @GuardedBy("this")
    @Nullable
    private StageExecution broadcastJoin;

    // Null until the choice, empty if the join stage ended first
    private final AtomicReference<Optional<DistributionType>> choice = new AtomicReference<>();
    private final FutureStateChange<Void> chosen = new FutureStateChange<>();

    /**
     * @param partitionedListener the stage that reads the output in the partitioned plan
     */
    private record DeferredEvents(PlanFragmentId fragmentId, DeferredTaskLifecycleListener events, TaskLifecycleListener partitionedListener) {}

    public AdaptiveJoinStages(AdaptiveJoinPlan plan)
    {
        this.plan = requireNonNull(plan, "plan is null");
        this.buildOutput = new UndecidedPipelinedOutputBufferManager(plan.broadcastLimit());
    }

    public AdaptiveJoinPlan getPlan()
    {
        return plan;
    }

    /**
     * Leaves the output type of the build stage open.
     */
    public Map<PlanFragmentId, PipelinedOutputBufferManager> deferBuildOutput(Map<PlanFragmentId, PipelinedOutputBufferManager> outputBufferManagers)
    {
        partitionedOutput = requireNonNull(outputBufferManagers.get(plan.buildFragmentId()), "build output is missing");
        return ImmutableMap.copyOf(Maps.transformEntries(outputBufferManagers, (fragmentId, manager) -> fragmentId.equals(plan.buildFragmentId()) ? buildOutput : manager));
    }

    /**
     * Holds back the task events of every stage whose reader depends on the choice, and those of the join stage, which can be replaced.
     */
    public TaskLifecycleListener deferEvents(PlanFragmentId fragmentId, Optional<PlanFragmentId> parentFragmentId, TaskLifecycleListener listener)
    {
        if (fragmentId.equals(plan.joinFragmentId())) {
            joinOutputListener = listener;
        }
        else if (fragmentId.equals(plan.probeFragmentId()) ||
                parentFragmentId.filter(parent -> parent.equals(plan.joinFragmentId()) || parent.equals(plan.probeFragmentId())).isEmpty()) {
            return listener;
        }
        DeferredTaskLifecycleListener events = new DeferredTaskLifecycleListener();
        deferredEvents.add(new DeferredEvents(fragmentId, events, listener));
        if (!fragmentId.equals(plan.buildFragmentId())) {
            return events;
        }
        return new TaskLifecycleListener()
        {
            @Override
            public void taskCreated(PlanFragmentId fragmentId, RemoteTask task)
            {
                task.addStateChangeListener(_ -> updateChoice());
                events.taskCreated(fragmentId, task);
            }

            @Override
            public void noMoreTasks(PlanFragmentId fragmentId)
            {
                events.noMoreTasks(fragmentId);
            }
        };
    }

    public void initialize(Collection<StageExecution> stageExecutions)
    {
        build = find(stageExecutions, plan.buildFragmentId());
        join = find(stageExecutions, plan.joinFragmentId());
        probe = find(stageExecutions, plan.probeFragmentId());
        build.addStateChangeListener(_ -> updateChoice());
        join.addStateChangeListener(state -> {
            if (state.isDone()) {
                complete(Optional.empty());
            }
        });
    }

    private static StageExecution find(Collection<StageExecution> stageExecutions, PlanFragmentId fragmentId)
    {
        return stageExecutions.stream()
                .filter(stage -> stage.getFragment().getId().equals(fragmentId))
                .collect(onlyElement());
    }

    // Runs on the notification threads of the build stage and its tasks, after every change that can settle the choice
    private void updateChoice()
    {
        if (isChosen()) {
            return;
        }
        // Read the state first, so that the reports include every task of a stage that cannot add more
        State buildState = build.getState();
        AdaptiveJoinChoice.choose(plan.broadcastLimit(), buildState, build.getTaskStatuses().stream().map(TaskStatus::undecidedOutput).collect(toImmutableList()))
                .ifPresent(distribution -> complete(Optional.of(distribution)));
    }

    private void complete(Optional<DistributionType> distribution)
    {
        if (choice.compareAndSet(null, distribution)) {
            chosen.complete(null);
        }
    }

    public boolean isChosen()
    {
        return choice.get() != null;
    }

    /**
     * Completes when the join and probe stages do not have to wait anymore. Cancel it when it is not needed.
     */
    public ListenableFuture<Void> whenChosen()
    {
        ListenableFuture<Void> listener = chosen.createNewListener();
        if (isChosen()) {
            listener.cancel(true);
            return immediateVoidFuture();
        }
        return listener;
    }

    /**
     * Returns the choice, or empty if the join was canceled before its stage could start.
     */
    public Optional<DistributionType> getChoice()
    {
        if (join.getState().isDone()) {
            return Optional.empty();
        }
        return choice.get();
    }

    public boolean isJoinOrProbe(StageExecution stage)
    {
        return stage == join || stage == probe;
    }

    public StageExecution getJoin()
    {
        return join;
    }

    public StageExecution getProbe()
    {
        return probe;
    }

    /**
     * Returns the stage that runs instead of the given one.
     */
    public synchronized StageExecution getCurrentStage(StageExecution stage)
    {
        if (stage == join && broadcastJoin != null) {
            return broadcastJoin;
        }
        return stage;
    }

    public void cancel(StageExecution stage)
    {
        if (stage != join) {
            stage.cancel();
            return;
        }
        // Exclude a replacement, so that the replaced join stage is never canceled instead of the new one
        synchronized (this) {
            getCurrentStage(join).cancel();
        }
    }

    /**
     * The stage that reads the output of the join stage, for a join stage that replaces it.
     */
    public TaskLifecycleListener getJoinOutputListener()
    {
        return joinOutputListener;
    }

    /**
     * Connects the stages of the partitioned plan. Without {@link #choosePartitioned}, the build output stays undecided.
     */
    public void connectPartitioned()
    {
        deferredEvents.forEach(deferred -> deferred.events().connect(deferred.partitionedListener()));
    }

    public void choosePartitioned()
    {
        buildOutput.choose(partitionedOutput);
        connectPartitioned();
    }

    /**
     * Replaces the join stage before the new stage has a task.
     */
    public void replaceJoin(StageExecution broadcastJoin)
    {
        synchronized (this) {
            this.broadcastJoin = requireNonNull(broadcastJoin, "broadcastJoin is null");
            endWith(broadcastJoin, join.getState());
        }
        // The end of the query can still reach the replaced stage
        join.addStateChangeListener(state -> endWith(broadcastJoin, state));
        // Whoever waits for the end of the replaced stage waits for the new one
        broadcastJoin.addStateChangeListener(state -> {
            if (state.isDone()) {
                join.cancel();
            }
        });
    }

    private static void endWith(StageExecution stage, State state)
    {
        if (state.isFailure()) {
            stage.abort();
        }
        else if (state.isDone()) {
            stage.cancel();
        }
    }

    public void chooseBroadcast()
    {
        buildOutput.choose(new BroadcastPipelinedOutputBufferManager());
        TaskLifecycleListener listener = broadcastJoin().getTaskLifecycleListener();
        // The replaced join stage has no reader, so its end is not taken for the end of the new one
        deferredEvents.stream()
                .filter(deferred -> !deferred.fragmentId().equals(plan.joinFragmentId()))
                .forEach(deferred -> deferred.events().connect(listener));
    }

    private synchronized StageExecution broadcastJoin()
    {
        checkState(broadcastJoin != null, "Join stage is not replaced");
        return broadcastJoin;
    }
}
