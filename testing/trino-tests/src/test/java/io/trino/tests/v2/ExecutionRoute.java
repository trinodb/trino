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
package io.trino.tests.v2;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.trace.data.EventData;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.trino.execution.ExecutionFailureInfo;
import io.trino.execution.QueryInfo;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
import io.trino.execution.TaskState;
import io.trino.execution.buffer.BufferState;
import io.trino.execution.buffer.OutputBufferInfo;
import io.trino.operator.OperatorStats;
import io.trino.operator.PipelineStats;
import io.trino.spi.ErrorCode;
import io.trino.spi.QueryId;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.tracing.TrinoAttributes.EXECUTION_ENGINE;
import static io.trino.tracing.TrinoAttributes.EXECUTION_FALLBACK;
import static io.trino.tracing.TrinoAttributes.PIPELINE_ID;
import static io.trino.tracing.TrinoAttributes.QUERY_ID;
import static io.trino.tracing.TrinoAttributes.TASK_ID;
import static io.trino.tracing.TrinoAttributes.V2_OPERATORS;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * What actually ran for one query: tasks and pipelines from the final query info, joined with
 * the task and pipeline spans that the workers exported for the same task attempts.
 */
public record ExecutionRoute(QueryId queryId, List<TaskRoute> tasks, List<String> unmatchedEvidence)
{
    public static final String TASK_SPAN = "task";
    public static final String PIPELINE_SPAN = "pipeline";
    public static final String DRIVER_STARTED = "v2-driver-started";
    // Both index loader sinks report this operator type
    private static final String INDEX_LOADER_SINK = "IndexBuilder";

    public ExecutionRoute
    {
        requireNonNull(queryId, "queryId is null");
        tasks = ImmutableList.copyOf(tasks);
        unmatchedEvidence = ImmutableList.copyOf(unmatchedEvidence);
    }

    /**
     * @param state the task state in the final query info
     * @param output the partitioning of the fragment output the task writes
     * @param end what the task last reported, if the route came from query info
     */
    public record TaskRoute(TaskId taskId, TaskState state, Optional<PartitioningHandle> output, List<PipelineRoute> pipelines, Optional<TaskEnd> end, Optional<SpanView> span)
    {
        public TaskRoute
        {
            requireNonNull(taskId, "taskId is null");
            requireNonNull(state, "state is null");
            requireNonNull(output, "output is null");
            pipelines = ImmutableList.copyOf(pipelines);
            requireNonNull(end, "end is null");
            requireNonNull(span, "span is null");
        }

        public Optional<String> engine()
        {
            return span.flatMap(view -> view.attribute(EXECUTION_ENGINE));
        }

        public Optional<String> fallback()
        {
            return span.flatMap(view -> view.attribute(EXECUTION_FALLBACK));
        }

        public int stage()
        {
            return taskId.stageId().id();
        }

        /**
         * The task ended before it received a plan, so it never chose an engine and has no span.
         */
        public boolean neverPlanned()
        {
            return pipelines.isEmpty() && state != TaskState.FINISHED;
        }

        public List<List<String>> pipelineTypes()
        {
            return pipelines.stream()
                    .map(pipeline -> pipeline.operators().stream().map(OperatorStep::operatorType).toList())
                    .collect(toImmutableList());
        }

        TaskRoute withSpan(SpanView span)
        {
            return new TaskRoute(taskId, state, output, pipelines, end, Optional.of(span));
        }
    }

    /**
     * The reservations, output buffer and split delivery of a task as the coordinator last heard
     * them. They are final only once the task state is done.
     *
     * @param noMoreSplits the sources whose last split the task received
     * @param failures the error code and first message line of each failure the task reported
     */
    public record TaskEnd(long userMemoryBytes, long revocableMemoryBytes, long peakUserMemoryBytes, BufferState bufferState, long rowsSent, long pagesSent, long bufferedBytes, Set<PlanNodeId> noMoreSplits, List<String> failures)
    {
        public TaskEnd
        {
            requireNonNull(bufferState, "bufferState is null");
            noMoreSplits = ImmutableSet.copyOf(noMoreSplits);
            failures = ImmutableList.copyOf(failures);
        }
    }

    /**
     * @param totalDrivers the drivers the task created
     * @param queuedDrivers the drivers not yet started. In a source pipeline, queued, running and
     *         completed drivers together count the splits the task received.
     * @param runningDrivers the drivers running or blocked
     */
    public record PipelineRoute(int pipelineId, int totalDrivers, int queuedDrivers, int runningDrivers, int completedDrivers, List<OperatorStep> operators, Optional<SpanView> span)
    {
        public PipelineRoute
        {
            operators = ImmutableList.copyOf(operators);
            requireNonNull(span, "span is null");
        }

        /**
         * Index joins load the index through nested pipelines that the task never schedules or traces.
         */
        public boolean traced()
        {
            return operators.isEmpty() || !operators.getLast().operatorType().equals(INDEX_LOADER_SINK);
        }

        public long driverStartedEvents()
        {
            return events(DRIVER_STARTED);
        }

        private long events(String name)
        {
            return span.map(view -> view.eventNames().stream()
                            .filter(name::equals)
                            .count())
                    .orElse(0L);
        }

        public Optional<List<String>> nativeOperators()
        {
            return span.flatMap(view -> view.attribute(V2_OPERATORS));
        }

        PipelineRoute withSpan(SpanView span)
        {
            return new PipelineRoute(pipelineId, totalDrivers, queuedDrivers, runningDrivers, completedDrivers, operators, Optional.of(span));
        }
    }

    /**
     * One operator of a pipeline as the stock statistics report it, summed over the drivers of one task.
     *
     * @param drivers the number of drivers that created the operator
     */
    public record OperatorStep(int operatorId, String operatorType, long drivers, long inputPositions, long outputPositions, long outputBytes)
    {
        public OperatorStep
        {
            requireNonNull(operatorType, "operatorType is null");
        }

        /**
         * The form used by the V2 operators span attribute.
         */
        public String label()
        {
            return operatorId + ":" + operatorType;
        }
    }

    public record SpanView(String name, Attributes attributes, List<String> eventNames)
    {
        public SpanView
        {
            requireNonNull(name, "name is null");
            requireNonNull(attributes, "attributes is null");
            eventNames = ImmutableList.copyOf(eventNames);
        }

        public static SpanView of(SpanData span)
        {
            return new SpanView(span.getName(), span.getAttributes(), span.getEvents().stream()
                    .map(EventData::getName)
                    .collect(toImmutableList()));
        }

        public <T> Optional<T> attribute(AttributeKey<T> key)
        {
            return Optional.ofNullable(attributes.get(key));
        }
    }

    public static ExecutionRoute capture(QueryInfo queryInfo, Collection<SpanData> spans)
    {
        List<TaskRoute> tasks = queryInfo.getStages().orElseThrow().getStages().stream()
                .flatMap(stage -> {
                    Optional<PartitioningHandle> output = Optional.ofNullable(stage.plan())
                            .map(PlanFragment::getOutputPartitioningScheme)
                            .map(scheme -> scheme.getPartitioning().getHandle());
                    return stage.tasks().stream().map(task -> taskRoute(task, output));
                })
                .collect(toImmutableList());
        return join(queryInfo.getQueryId(), tasks, spans.stream()
                .map(SpanView::of)
                .collect(toImmutableList()));
    }

    /**
     * Attaches each task and pipeline span of the query to the task attempt and pipeline it names.
     * A span that matches nothing, matches twice or carries a driver event outside a pipeline span
     * is evidence the harness cannot attribute, and is reported rather than dropped.
     */
    public static ExecutionRoute join(QueryId queryId, List<TaskRoute> tasks, List<SpanView> spans)
    {
        Map<String, TaskRoute> tasksById = new HashMap<>();
        Map<String, PipelineRoute> pipelinesById = new HashMap<>();
        for (TaskRoute task : tasks) {
            tasksById.put(task.taskId().toString(), task);
            for (PipelineRoute pipeline : task.pipelines()) {
                pipelinesById.put(pipelineKey(task.taskId(), pipeline.pipelineId()), pipeline);
            }
        }

        List<String> unmatched = new ArrayList<>();
        Map<String, SpanView> taskSpans = new HashMap<>();
        Map<String, SpanView> pipelineSpans = new HashMap<>();
        for (SpanView span : spans) {
            Optional<String> spanQueryId = span.attribute(QUERY_ID);
            boolean unattributedDriverEvent = spanQueryId.isEmpty() && span.eventNames().contains(DRIVER_STARTED);
            if (!spanQueryId.map(queryId.toString()::equals).orElse(false) && !unattributedDriverEvent) {
                continue;
            }
            String taskId = span.attribute(TASK_ID).orElse("<none>");
            switch (span.name()) {
                case TASK_SPAN -> {
                    if (!tasksById.containsKey(taskId) || taskSpans.putIfAbsent(taskId, span) != null) {
                        unmatched.add("task span for %s".formatted(taskId));
                    }
                }
                case PIPELINE_SPAN -> {
                    String key = taskId + "/" + span.attribute(PIPELINE_ID).orElse("<none>");
                    if (!pipelinesById.containsKey(key) || pipelineSpans.putIfAbsent(key, span) != null) {
                        unmatched.add("pipeline span for %s".formatted(key));
                    }
                }
                default -> {
                    if (span.eventNames().contains(DRIVER_STARTED)) {
                        unmatched.add("%s event on %s span for %s".formatted(DRIVER_STARTED, span.name(), taskId));
                    }
                }
            }
        }

        List<TaskRoute> joined = tasks.stream()
                .map(task -> {
                    List<PipelineRoute> pipelines = task.pipelines().stream()
                            .map(pipeline -> Optional.ofNullable(pipelineSpans.get(pipelineKey(task.taskId(), pipeline.pipelineId())))
                                    .map(pipeline::withSpan)
                                    .orElse(pipeline))
                            .collect(toImmutableList());
                    TaskRoute withPipelines = new TaskRoute(task.taskId(), task.state(), task.output(), pipelines, task.end(), Optional.empty());
                    return Optional.ofNullable(taskSpans.get(task.taskId().toString()))
                            .map(withPipelines::withSpan)
                            .orElse(withPipelines);
                })
                .collect(toImmutableList());
        return new ExecutionRoute(queryId, joined, unmatched);
    }

    /**
     * The pipeline identifier the stock and V2 pipeline spans use.
     */
    public static String pipelineKey(TaskId taskId, int pipelineId)
    {
        return taskId + "/" + taskId.stageId() + "-" + pipelineId;
    }

    public List<TaskRoute> stageTasks(int stage)
    {
        return tasks.stream()
                .filter(task -> task.stage() == stage)
                .collect(toImmutableList());
    }

    /**
     * Rows the operator read and passed on, summed over the given tasks.
     */
    public static List<Long> operatorRows(List<TaskRoute> tasks, String operatorType)
    {
        List<OperatorStep> operators = tasks.stream()
                .flatMap(task -> task.pipelines().stream())
                .flatMap(pipeline -> pipeline.operators().stream())
                .filter(operator -> operator.operatorType().equals(operatorType))
                .collect(toImmutableList());
        assertThat(operators)
                .describedAs("%s operators of %s", operatorType, tasks.stream().map(TaskRoute::taskId).toList())
                .isNotEmpty();
        return ImmutableList.of(
                operators.stream().mapToLong(OperatorStep::inputPositions).sum(),
                operators.stream().mapToLong(OperatorStep::outputPositions).sum());
    }

    /**
     * Tasks and traced pipelines whose span has not been exported, which happens when it ends.
     */
    public List<String> missingSpans()
    {
        ImmutableList.Builder<String> missing = ImmutableList.builder();
        for (TaskRoute task : tasks) {
            if (task.span().isEmpty() && !task.neverPlanned()) {
                missing.add("task " + task.taskId());
            }
            for (PipelineRoute pipeline : task.pipelines()) {
                if (pipeline.span().isEmpty() && pipeline.traced()) {
                    missing.add("pipeline " + pipelineKey(task.taskId(), pipeline.pipelineId()));
                }
            }
        }
        return missing.build();
    }

    private static TaskRoute taskRoute(TaskInfo taskInfo, Optional<PartitioningHandle> output)
    {
        List<PipelineRoute> pipelines = taskInfo.stats().pipelines().stream()
                .sorted(Comparator.comparingInt(PipelineStats::getPipelineId))
                .map(pipeline -> new PipelineRoute(
                        pipeline.getPipelineId(),
                        pipeline.getTotalDrivers(),
                        pipeline.getQueuedDrivers(),
                        pipeline.getRunningDrivers() + pipeline.getBlockedDrivers(),
                        pipeline.getCompletedDrivers(),
                        pipeline.getOperatorSummaries().stream()
                                .sorted(Comparator.comparingInt(OperatorStats::getOperatorId))
                                .map(operator -> new OperatorStep(operator.getOperatorId(), operator.getOperatorType(), operator.getTotalDrivers(), operator.getInputPositions(), operator.getOutputPositions(), operator.getOutputDataSize().toBytes()))
                                .collect(toImmutableList()),
                        Optional.empty()))
                .collect(toImmutableList());
        OutputBufferInfo buffer = taskInfo.outputBuffers();
        TaskEnd end = new TaskEnd(
                taskInfo.stats().userMemoryReservation().toBytes(),
                taskInfo.stats().revocableMemoryReservation().toBytes(),
                taskInfo.stats().peakUserMemoryReservation().toBytes(),
                buffer.state(),
                buffer.totalRowsSent(),
                buffer.totalPagesSent(),
                buffer.totalBufferedBytes(),
                taskInfo.noMoreSplits(),
                taskInfo.taskStatus().failures().stream()
                        .map(ExecutionRoute::failureSummary)
                        .collect(toImmutableList()));
        return new TaskRoute(taskInfo.taskStatus().taskId(), taskInfo.taskStatus().state(), output, pipelines, Optional.of(end), Optional.empty());
    }

    // The error code, or the exception type when there is none, and the first line of the message
    private static String failureSummary(ExecutionFailureInfo failure)
    {
        String code = Optional.ofNullable(failure.errorCode()).map(ErrorCode::getName).orElse(failure.type());
        String message = Optional.ofNullable(failure.message()).flatMap(text -> text.lines().findFirst()).orElse("");
        return code + ": " + message;
    }
}
