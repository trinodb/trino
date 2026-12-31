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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.trino.execution.TaskId;
import io.trino.execution.TaskState;
import io.trino.execution.buffer.BufferState;
import io.trino.spi.QueryId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.tests.v2.ExecutionRoute.OperatorStep;
import io.trino.tests.v2.ExecutionRoute.PipelineRoute;
import io.trino.tests.v2.ExecutionRoute.SpanView;
import io.trino.tests.v2.ExecutionRoute.TaskEnd;
import io.trino.tests.v2.ExecutionRoute.TaskRoute;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;

import static io.trino.execution.TaskState.CANCELED;
import static io.trino.execution.TaskState.FAILED;
import static io.trino.execution.TaskState.FINISHED;
import static io.trino.execution.TaskState.RUNNING;
import static io.trino.execution.buffer.BufferState.ABORTED;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.tests.v2.EngineParity.describe;
import static io.trino.tests.v2.ExecutionEvidence.declined;
import static io.trino.tests.v2.ExecutionEvidence.fromInventory;
import static io.trino.tests.v2.ExecutionEvidence.outsideScope;
import static io.trino.tests.v2.ExecutionEvidence.routeViolations;
import static io.trino.tests.v2.ExecutionEvidence.violations;
import static io.trino.tests.v2.ExecutionRoute.DRIVER_STARTED;
import static io.trino.tests.v2.ExecutionRoute.PIPELINE_SPAN;
import static io.trino.tests.v2.ExecutionRoute.TASK_SPAN;
import static io.trino.tests.v2.ExecutionRoute.pipelineKey;
import static io.trino.tracing.TrinoAttributes.EXECUTION_ENGINE;
import static io.trino.tracing.TrinoAttributes.EXECUTION_FALLBACK;
import static io.trino.tracing.TrinoAttributes.PIPELINE_ID;
import static io.trino.tracing.TrinoAttributes.QUERY_ID;
import static io.trino.tracing.TrinoAttributes.TASK_ID;
import static io.trino.tracing.TrinoAttributes.V2_OPERATORS;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;

public class TestExecutionEvidence
{
    private static final QueryId QUERY = QueryId.valueOf("20261215_000000_00000_aaaaa");
    private static final TaskId TASK = TaskId.valueOf(QUERY + ".1.0.0");
    private static final TaskId RETRY = TaskId.valueOf(QUERY + ".1.0.1");
    private static final TaskId JOIN_TASK = TaskId.valueOf(QUERY + ".2.0.0");
    private static final List<String> VALUES_BINDINGS = ImmutableList.of("0:ValuesSource", "1:TaskOutputSink");

    @Test
    public void testSupportedTask()
    {
        assertThat(check(1, pipelineSpan(TASK, 1, VALUES_BINDINGS))).isEmpty();
    }

    @Test
    public void testDriverEntryOnAnotherAttemptIsNotEvidence()
    {
        assertThat(check(1, pipelineSpan(TASK, 0, VALUES_BINDINGS), pipelineSpan(RETRY, 1, VALUES_BINDINGS)))
                .containsExactlyInAnyOrder(
                        "unattributed evidence: pipeline span for %s/%s-0".formatted(RETRY, RETRY.stageId()),
                        "%s pipeline 0: 1 drivers but 0 V2 driver entries".formatted(TASK));
    }

    @Test
    public void testEmptyNativeListDiffersFromMissingMetadata()
    {
        SpanView withoutNative = span(PIPELINE_SPAN, pipelineAttributes(TASK).build(), 1);
        assertThat(check(1, withoutNative))
                .containsExactly("%s pipeline 0: no native operator attribute".formatted(TASK));
    }

    @Test
    public void testBindingsMustMatchStatistics()
    {
        assertThat(check(1, pipelineSpan(TASK, 1, ImmutableList.of("0:ValuesSource", "0:ValuesSource", "1:TaskOutputSink"))))
                .containsExactly("%s pipeline 0: operators bound more than once: native [0:ValuesSource, 0:ValuesSource, 1:TaskOutputSink]".formatted(TASK));
        assertThat(check(1, pipelineSpan(TASK, 1, ImmutableList.of("0:ValuesSource"))))
                .containsExactly("%s pipeline 0: bindings [0:ValuesSource] do not match operator statistics [0:ValuesSource, 1:TaskOutputSink]".formatted(TASK));
    }

    @Test
    public void testPipelineWithoutDrivers()
    {
        SpanView unbound = span(PIPELINE_SPAN, pipelineAttributes(TASK).build(), 0);
        assertThat(check(0, unbound)).isEmpty();
    }

    @Test
    public void testUnfinishedTaskDiffersFromEmptySnapshot()
    {
        SpanView task = span(TASK_SPAN, taskAttributes("v2").build(), 0);
        List<SpanView> spans = ImmutableList.of(task, pipelineSpan(TASK, 1, VALUES_BINDINGS));

        TaskRoute running = new TaskRoute(TASK, RUNNING, Optional.of(SINGLE_DISTRIBUTION), valuesTask(1).pipelines(), Optional.empty(), Optional.empty());
        assertThat(violations(ExecutionRoute.join(QUERY, ImmutableList.of(running), spans), fromInventory()))
                .containsExactly(TASK + ": unfinished task (RUNNING)");

        // Without pipeline statistics the pipeline span is evidence for nothing the snapshot reports
        TaskRoute empty = new TaskRoute(TASK, FINISHED, Optional.of(SINGLE_DISTRIBUTION), ImmutableList.of(), Optional.empty(), Optional.empty());
        assertThat(violations(ExecutionRoute.join(QUERY, ImmutableList.of(empty), spans), fromInventory()))
                .containsExactly(
                        "unattributed evidence: pipeline span for " + pipelineKey(TASK, 0),
                        TASK + ": empty task snapshot with no pipeline statistics (FINISHED)");
    }

    @Test
    public void testTaskCanceledBeforePlanning()
    {
        // A task canceled before its plan arrived never started an execution, so it has neither statistics nor a span
        TaskRoute canceled = new TaskRoute(TASK, CANCELED, Optional.of(SINGLE_DISTRIBUTION), ImmutableList.of(), Optional.empty(), Optional.empty());
        assertThat(violations(ExecutionRoute.join(QUERY, ImmutableList.of(canceled), ImmutableList.of()), fromInventory())).isEmpty();
    }

    @Test
    public void testDescriptionNamesWhatTasksLeftUnreported()
    {
        TaskRoute reported = new TaskRoute(TASK, CANCELED, Optional.of(SINGLE_DISTRIBUTION), valuesTask(1).pipelines(), Optional.of(new TaskEnd(0, 0, 0, ABORTED, 3, 1, 0, ImmutableSet.of(new PlanNodeId("0")), ImmutableList.of())), Optional.empty());
        TaskRoute unreported = new TaskRoute(RETRY, RUNNING, Optional.of(SINGLE_DISTRIBUTION), ImmutableList.of(), Optional.empty(), Optional.empty());
        assertThat(describe(new ExecutionRoute(QUERY, ImmutableList.of(reported, unreported), ImmutableList.of())))
                .contains(
                        "final memory user=0B revocable=0B peak=0B buffer ABORTED sent 3 rows in 1 pages, 0B buffered, no more splits for [0]",
                        "pipeline 0 drivers=1 queued=0 running=0 completed=1 entries=0",
                        "0:ValuesSource drivers=1 input=0 output=3 rows",
                        "failures none reported",
                        "unresolved memory, buffer and splits unreported",
                        "no pipeline statistics");
    }

    @Test
    public void testDeclinedTaskMustNotEnterDriver()
    {
        SpanView task = span(TASK_SPAN, taskAttributes("stock")
                .put(EXECUTION_FALLBACK, "V2 does not support task retries")
                .build(), 0);
        ExecutionRoute route = ExecutionRoute.join(QUERY, ImmutableList.of(stockValuesTask()), ImmutableList.of(task, span(PIPELINE_SPAN, pipelineAttributes(TASK).build(), 1)));

        assertThat(violations(route, declined("V2 does not support task retries")))
                .containsExactly("%s pipeline 0: stock task entered the V2 driver 1 times".formatted(TASK));
        assertThat(violations(route, declined("V2 requires .*")))
                .contains("%s: expected fallback matching 'V2 requires .*', found V2 does not support task retries".formatted(TASK));
    }

    @Test
    public void testFailedAttemptCountsBoundDrivers()
    {
        // A failed attempt stops before all its drivers start, so only the drivers that bound operators must have entered
        SpanView task = span(TASK_SPAN, taskAttributes("v2").build(), 0);
        List<TaskRoute> failed = ImmutableList.of(valuesTask(FAILED, 4, 2));
        assertThat(violations(ExecutionRoute.join(QUERY, failed, ImmutableList.of(task, pipelineSpan(TASK, 3, VALUES_BINDINGS))), fromInventory())).isEmpty();
        assertThat(violations(ExecutionRoute.join(QUERY, failed, ImmutableList.of(task, pipelineSpan(TASK, 1, VALUES_BINDINGS))), fromInventory()))
                .containsExactly("%s pipeline 0: 4 drivers of which 2 bound operators, but 1 V2 driver entries".formatted(TASK));
    }

    @Test
    public void testStoppedStartupPublishesNoBindings()
    {
        // As in TPC-DS q32 and q95, canceling the task stopped its one entered driver after it bound
        // the scan and the filter and before it bound the output, so the pipeline published no bindings
        OperatorStep scanned = new OperatorStep(0, "TableScanBatchSource", 1, 0, 0, 0);
        OperatorStep filtered = new OperatorStep(1, "FilterOperator", 1, 0, 0, 0);
        PipelineRoute filtering = new PipelineRoute(0, 32, 31, 1, 0, ImmutableList.of(scanned, filtered), Optional.empty());
        SpanView entered = span(PIPELINE_SPAN, pipelineAttributes(TASK).build(), 1);
        assertThat(violations(scanRoute(CANCELED, filtering, entered), fromInventory())).isEmpty();
        assertThat(describe(scanRoute(CANCELED, filtering, entered)))
                .contains("entries=1 native=- incomplete startup: stopped before any driver bound its sink");
        // A failed task stops its driver at the same checkpoints as a canceled one
        assertThat(violations(scanRoute(FAILED, filtering, entered), fromInventory())).isEmpty();
        // The cancel can stop two entered drivers right after they bound the scan
        OperatorStep idleScan = new OperatorStep(0, "TableScanBatchSource", 2, 0, 0, 0);
        PipelineRoute startup = new PipelineRoute(0, 32, 30, 2, 0, ImmutableList.of(idleScan), Optional.empty());
        SpanView unbound = span(PIPELINE_SPAN, pipelineAttributes(TASK).build(), 2);
        assertThat(violations(scanRoute(CANCELED, startup, unbound), fromInventory())).isEmpty();
        // The final snapshot can follow the close of the canceled drivers, which counts them as completed,
        // including a third that the cancel stopped before it entered
        PipelineRoute closed = new PipelineRoute(0, 3, 0, 0, 3, ImmutableList.of(idleScan), Optional.empty());
        assertThat(violations(scanRoute(CANCELED, closed, unbound), fromInventory())).isEmpty();

        String noNative = TASK + " pipeline 0: no native operator attribute";
        // A driver that completed normally bound the output, so it also published the bindings
        PipelineRoute complete = new PipelineRoute(0, 32, 31, 0, 1, ImmutableList.of(scanned, filtered, new OperatorStep(2, "PartitionedOutputSink", 1, 0, 0, 0)), Optional.empty());
        assertThat(violations(scanRoute(CANCELED, complete, entered), fromInventory())).containsExactly(noNative);
        // A driver binds its source only after it enters
        assertThat(violations(scanRoute(CANCELED, startup, span(PIPELINE_SPAN, pipelineAttributes(TASK).build(), 0)), fromInventory()))
                .containsExactly("%s pipeline 0: 32 drivers of which 2 bound operators, but 0 V2 driver entries".formatted(TASK), noNative);
        // A scan and filter that read rows ran past startup
        PipelineRoute reading = new PipelineRoute(0, 32, 30, 2, 0, ImmutableList.of(new OperatorStep(0, "TableScanBatchSource", 2, 1000, 32, 696), new OperatorStep(1, "FilterOperator", 2, 32, 0, 0)), Optional.empty());
        assertThat(violations(scanRoute(CANCELED, reading, unbound), fromInventory())).containsExactly(noNative);
        // A finished attempt entered and bound every driver
        assertThat(violations(scanRoute(FINISHED, closed, unbound), fromInventory()))
                .containsExactly("%s pipeline 0: 3 drivers but 2 V2 driver entries".formatted(TASK), noNative);
    }

    @Test
    public void testFallbackOutsideScope()
    {
        // The inventory places the scan, the aggregation and the output on V2, but not every aggregation function
        TaskRoute aggregation = new TaskRoute(TASK, FINISHED, Optional.of(SINGLE_DISTRIBUTION), ImmutableList.of(new PipelineRoute(0, 1, 0, 0, 1, ImmutableList.of(
                new OperatorStep(0, "TableScanOperator", 1, 0, 25, 100),
                new OperatorStep(1, "HashAggregationOperator", 1, 25, 5, 40),
                new OperatorStep(2, "TaskOutputOperator", 1, 5, 5, 40)), Optional.empty())), Optional.empty(), Optional.empty());
        SpanView fallback = span(TASK_SPAN, taskAttributes("stock")
                .put(EXECUTION_FALLBACK, "Unsupported AggregationNode at 4")
                .build(), 0);
        ExecutionRoute route = ExecutionRoute.join(QUERY, ImmutableList.of(aggregation), ImmutableList.of(fallback, span(PIPELINE_SPAN, pipelineAttributes(TASK).build(), 0)));

        assertThat(violations(route, outsideScope("Unsupported AggregationNode at .*"))).isEmpty();
        assertThat(violations(route, fromInventory()))
                .containsExactly("%s: expected V2 selection, found stock with fallback 'Unsupported AggregationNode at 4'".formatted(TASK));
        assertThat(violations(route, outsideScope("Unsupported FilterNode at .*")))
                .containsExactly("%s: expected fallback matching 'Unsupported FilterNode at .*', found Unsupported AggregationNode at 4".formatted(TASK));

        // A declared scope limit that nothing reached is stale
        SpanView selected = span(TASK_SPAN, taskAttributes("v2").build(), 0);
        assertThat(violations(ExecutionRoute.join(QUERY, ImmutableList.of(valuesTask(1)), ImmutableList.of(selected, pipelineSpan(TASK, 1, VALUES_BINDINGS))), outsideScope("Unsupported AggregationNode at .*")))
                .containsExactly("no task the inventory places on V2 fell back for 'Unsupported AggregationNode at .*'");
    }

    @Test
    public void testExactRoute()
    {
        // The join stage alone falls back, and every other task runs on V2
        String join = "Unsupported JoinNode at 6";
        List<SpanView> spans = ImmutableList.of(
                span(TASK_SPAN, taskAttributes(TASK, "v2").build(), 0),
                pipelineSpan(TASK, 1, VALUES_BINDINGS),
                span(TASK_SPAN, taskAttributes(JOIN_TASK, "stock").put(EXECUTION_FALLBACK, join).build(), 0),
                span(PIPELINE_SPAN, pipelineAttributes(JOIN_TASK).build(), 0));
        ExecutionRoute route = ExecutionRoute.join(QUERY, ImmutableList.of(valuesTask(1), stockValuesTask(JOIN_TASK)), spans);
        assertThat(routeViolations(route, ImmutableMap.of(2, Pattern.compile(join)))).isEmpty();
        assertThat(routeViolations(route, ImmutableMap.of(2, Pattern.compile("Unsupported JoinNode at \\d+")))).isEmpty();

        // The same fallback in another stage, in a statement that should run wholly on V2, or for another join
        String unexpected = "%s: expected V2, found engine stock, fallback '%s'".formatted(JOIN_TASK, join);
        assertThat(routeViolations(route, ImmutableMap.of(1, Pattern.compile(join)))).containsExactlyInAnyOrder(
                "%s: expected stock with fallback matching '%s', found engine v2, fallback -".formatted(TASK, join),
                unexpected);
        assertThat(routeViolations(route, ImmutableMap.of())).containsExactly(unexpected);
        for (String other : ImmutableList.of("Unsupported JoinNode at 7", "Unsupported SemiJoinNode at \\d+")) {
            assertThat(routeViolations(route, ImmutableMap.of(2, Pattern.compile(other))))
                    .containsExactly("%s: expected stock with fallback matching '%s', found engine stock, fallback '%s'".formatted(JOIN_TASK, other, join));
        }

        // A task canceled before planning is not a fallback, and a V2 driver must enter and publish native bindings
        TaskRoute unplanned = new TaskRoute(JOIN_TASK, CANCELED, Optional.of(SINGLE_DISTRIBUTION), ImmutableList.of(), Optional.empty(), Optional.empty());
        assertThat(routeViolations(ExecutionRoute.join(QUERY, ImmutableList.of(valuesTask(1), unplanned), spans.subList(0, 2)), ImmutableMap.of(2, Pattern.compile(join))))
                .containsExactly(JOIN_TASK + ": never planned (CANCELED)");

        // An upstream task canceled once every driver completed and its buffer finished passes, but not one canceled with a driver still running
        TaskEnd finished = new TaskEnd(0, 0, 0, BufferState.FINISHED, 3, 1, 0, ImmutableSet.of(new PlanNodeId("0")), ImmutableList.of());
        TaskRoute workDone = new TaskRoute(TASK, CANCELED, Optional.of(SINGLE_DISTRIBUTION), valuesTask(1).pipelines(), Optional.of(finished), Optional.empty());
        assertThat(routeViolations(ExecutionRoute.join(QUERY, ImmutableList.of(workDone), spans.subList(0, 2)), ImmutableMap.of())).isEmpty();
        PipelineRoute running = new PipelineRoute(0, 1, 0, 1, 0, valuesTask(1).pipelines().getFirst().operators(), Optional.empty());
        TaskRoute cutShort = new TaskRoute(TASK, CANCELED, Optional.of(SINGLE_DISTRIBUTION), ImmutableList.of(running), Optional.of(finished), Optional.empty());
        assertThat(routeViolations(ExecutionRoute.join(QUERY, ImmutableList.of(cutShort), spans.subList(0, 2)), ImmutableMap.of()))
                .containsExactly(TASK + ": ended CANCELED");
        List<SpanView> missing = ImmutableList.of(spans.getFirst(), span(PIPELINE_SPAN, pipelineAttributes(TASK).build(), 0));
        assertThat(routeViolations(ExecutionRoute.join(QUERY, ImmutableList.of(valuesTask(1)), missing), ImmutableMap.of()))
                .containsExactly(TASK + " pipeline 0: 1 drivers but 0 V2 driver entries", TASK + " pipeline 0: no native operator attribute");
    }

    private static List<String> check(int drivers, SpanView... pipelineSpans)
    {
        SpanView task = span(TASK_SPAN, taskAttributes("v2").build(), 0);
        List<SpanView> spans = ImmutableList.<SpanView>builder().add(task).add(pipelineSpans).build();
        return violations(ExecutionRoute.join(QUERY, ImmutableList.of(valuesTask(drivers)), spans), fromInventory());
    }

    private static ExecutionRoute scanRoute(TaskState state, PipelineRoute pipeline, SpanView pipelineSpan)
    {
        TaskRoute scan = new TaskRoute(TASK, state, Optional.of(FIXED_HASH_DISTRIBUTION), ImmutableList.of(pipeline), Optional.empty(), Optional.empty());
        return ExecutionRoute.join(QUERY, ImmutableList.of(scan), ImmutableList.of(span(TASK_SPAN, taskAttributes("v2").build(), 0), pipelineSpan));
    }

    private static TaskRoute valuesTask(int drivers)
    {
        return valuesTask(FINISHED, drivers, drivers);
    }

    private static TaskRoute valuesTask(TaskState state, int drivers, int bound)
    {
        return new TaskRoute(TASK, state, Optional.of(SINGLE_DISTRIBUTION), ImmutableList.of(new PipelineRoute(0, drivers, 0, 0, drivers, ImmutableList.of(
                new OperatorStep(0, "ValuesSource", bound, 0, 3, 15),
                new OperatorStep(1, "TaskOutputSink", bound, 3, 3, 15)), Optional.empty())), Optional.empty(), Optional.empty());
    }

    private static TaskRoute stockValuesTask()
    {
        return stockValuesTask(TASK);
    }

    private static TaskRoute stockValuesTask(TaskId taskId)
    {
        return new TaskRoute(taskId, FINISHED, Optional.of(SINGLE_DISTRIBUTION), ImmutableList.of(new PipelineRoute(0, 1, 0, 0, 1, ImmutableList.of(
                new OperatorStep(0, "ValuesOperator", 1, 0, 3, 15),
                new OperatorStep(1, "TaskOutputOperator", 1, 3, 3, 15)), Optional.empty())), Optional.empty(), Optional.empty());
    }

    private static SpanView pipelineSpan(TaskId taskId, int driverEntries, List<String> nativeOperators)
    {
        return span(PIPELINE_SPAN, pipelineAttributes(taskId)
                .put(V2_OPERATORS, nativeOperators)
                .build(), driverEntries);
    }

    private static AttributesBuilder taskAttributes(String engine)
    {
        return taskAttributes(TASK, engine);
    }

    private static AttributesBuilder taskAttributes(TaskId taskId, String engine)
    {
        return Attributes.builder()
                .put(QUERY_ID, QUERY.toString())
                .put(TASK_ID, taskId.toString())
                .put(EXECUTION_ENGINE, engine);
    }

    private static AttributesBuilder pipelineAttributes(TaskId taskId)
    {
        return Attributes.builder()
                .put(QUERY_ID, QUERY.toString())
                .put(TASK_ID, taskId.toString())
                .put(PIPELINE_ID, taskId.stageId() + "-0");
    }

    private static SpanView span(String name, Attributes attributes, int driverEntries)
    {
        return new SpanView(name, attributes, nCopies(driverEntries, DRIVER_STARTED));
    }
}
