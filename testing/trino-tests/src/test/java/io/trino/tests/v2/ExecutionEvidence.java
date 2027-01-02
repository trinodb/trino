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
import io.trino.execution.buffer.BufferState;
import io.trino.tests.v2.ExecutionRoute.OperatorStep;
import io.trino.tests.v2.ExecutionRoute.PipelineRoute;
import io.trino.tests.v2.ExecutionRoute.TaskEnd;
import io.trino.tests.v2.ExecutionRoute.TaskRoute;
import io.trino.tests.v2.ExecutionRouteInventory.OperatorRoute;
import io.trino.tests.v2.ExecutionRouteInventory.V2Implementation;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.execution.TaskState.CANCELED;
import static io.trino.execution.TaskState.FINISHED;
import static io.trino.tests.v2.ExecutionRouteInventory.V2Implementation.NATIVE;
import static io.trino.tests.v2.ExecutionRouteInventory.V2Implementation.SHARED_INTERNALS;
import static io.trino.tests.v2.ExecutionRouteInventory.routesForOperatorType;
import static java.util.Objects.requireNonNull;

/**
 * Checks what ran against what was expected to run. Selection, planning, driver entry, operator
 * bindings and fallback are checked separately, so that no one signal can stand in for another.
 */
public final class ExecutionEvidence
{
    // The stage whose task delivers the query output
    static final int ROOT_STAGE = 0;
    private static final Set<V2Implementation> RUNS_ON_V2 = ImmutableSet.of(SHARED_INTERNALS, NATIVE);
    private static final Pattern ANY_REASON = Pattern.compile(".+");
    // The names V2 sources report. A V2 driver binds its source first.
    private static final Set<String> V2_SOURCES = ImmutableSet.of(
            "TableScanBatchSource",
            "LeafTableFunctionSource",
            "ValuesSource",
            "RemoteExchangeSource",
            "RemoteMergeSource",
            "LocalExchangeSource",
            "LocalMergeSource",
            "HashBuildFinalizerSource",
            "ReplayAndOuterSource",
            "LookupOuterSource",
            "SimpleTableExecuteSource",
            "TableMutationSource");
    // The names V2 sinks report. A V2 driver binds its sink last.
    private static final Set<String> V2_SINKS = ImmutableSet.of(
            "TaskOutputSink",
            "PartitionedOutputSink",
            "LocalExchangeSink",
            "RadixAggregationSink",
            "HashBuilderSink",
            "HashBuildStagingSink",
            "HashBuildFinalizer",
            "NestedLoopBuildSink",
            "SetBuilderSink",
            "SpatialIndexBuilderSink");

    public sealed interface Expectation
            permits Declined,
                    Disabled,
                    FromInventory,
                    OutsideScope {}

    /**
     * V2 was not requested. Every task runs stock and no V2 evidence exists.
     */
    public record Disabled()
            implements Expectation {}

    /**
     * V2 was requested, but the whole query is ineligible, for example because of the executor or
     * retries. Every task falls back for this reason before it starts.
     */
    public record Declined(Pattern reason)
            implements Expectation
    {
        public Declined
        {
            requireNonNull(reason, "reason is null");
        }
    }

    /**
     * V2 was requested. A task runs on V2 exactly when the inventory declares every one of its
     * operators runnable on V2. Otherwise it falls back with a reason.
     */
    public record FromInventory()
            implements Expectation {}

    /**
     * V2 was requested, and the query may use a supported route outside its scope, such as an
     * aggregation function V2 does not implement. Tasks follow the inventory, except that a task
     * the inventory places on V2 may fall back for this reason.
     *
     * @param reached whether at least one task must fall back for this reason
     */
    public record OutsideScope(Pattern reason, boolean reached)
            implements Expectation
    {
        public OutsideScope
        {
            requireNonNull(reason, "reason is null");
        }
    }

    private ExecutionEvidence() {}

    public static Expectation disabled()
    {
        return new Disabled();
    }

    public static Expectation declined(String reasonRegex)
    {
        return new Declined(Pattern.compile(reasonRegex));
    }

    public static Expectation fromInventory()
    {
        return new FromInventory();
    }

    /**
     * A witness of a scope limit: at least one task falls back for this reason.
     */
    public static Expectation outsideScope(String reasonRegex)
    {
        return new OutsideScope(Pattern.compile(reasonRegex), true);
    }

    /**
     * A statement that witnesses no route: wherever the inventory places a task on V2, the V2
     * planner may still decline it before execution, for any reason.
     */
    public static Expectation plannerScope()
    {
        return new OutsideScope(ANY_REASON, false);
    }

    /**
     * Whether the inventory declares the task's output and every one of its operators runnable on V2.
     */
    public static boolean expectedOnV2(TaskRoute task)
    {
        return task.output().map(ExecutionRouteInventory::outputOnV2).orElse(false) && task.pipelines().stream()
                .flatMap(pipeline -> pipeline.operators().stream())
                .map(OperatorStep::operatorType)
                .allMatch(ExecutionEvidence::runsOnV2);
    }

    /**
     * Whether the inventory declares a route reported under this operator type runnable on V2. Two
     * stock operators may share a type, such as those of spilling and non-spilling joins. V2 runs
     * both with one operator, although the inventory names only one of them as its route.
     */
    public static boolean runsOnV2(String operatorType)
    {
        return routesForOperatorType(operatorType).stream()
                .map(OperatorRoute::v2Implementation)
                .anyMatch(RUNS_ON_V2::contains);
    }

    /**
     * Whether canceling, aborting or failing a V2 task stopped this pipeline during startup, before
     * any driver bound its sink. A driver enters, binds its source, each operator in order and then
     * its sink, and can stop at a checkpoint between any two, while the pipeline publishes its
     * bindings only once a driver has bound all of it. Failing or aborting a task terminates it,
     * which stops its drivers at the same checkpoints as a cancel. The number of completed drivers
     * shows nothing either way, because a stopped driver counts as completed once it closes, even
     * if it never entered. A driver that completed normally bound its sink, so the statistics show
     * that sink. Missing bindings alone never show a stopped startup: the statistics must also show
     * operators that run in order from a recognized source and stop short of a sink, bound by
     * drivers that entered, that processed nothing. A V2 operator that fails while it binds leaves
     * the same shape in its failed task, so only the comparison of the error with stock catches
     * that.
     */
    public static boolean incompleteStartup(TaskRoute task, PipelineRoute pipeline)
    {
        if (!task.state().isDone()
                || task.state() == FINISHED
                || !task.engine().equals(Optional.of("v2"))
                || task.fallback().isPresent()
                || pipeline.span().isEmpty()
                || pipeline.operators().isEmpty()
                || pipeline.nativeOperators().isPresent()) {
            return false;
        }
        List<OperatorStep> operators = pipeline.operators();
        for (int position = 0; position < operators.size(); position++) {
            OperatorStep operator = operators.get(position);
            // A pipeline numbers its operators from its source, so the bound operators leave no gap
            if (operator.operatorId() != position
                    || V2_SINKS.contains(operator.operatorType())
                    || operator.inputPositions() != 0
                    || operator.outputPositions() != 0
                    || operator.outputBytes() != 0) {
                return false;
            }
        }
        OperatorStep source = operators.getFirst();
        return V2_SOURCES.contains(source.operatorType())
                && source.drivers() > 0
                && source.drivers() <= pipeline.driverStartedEvents()
                && pipeline.driverStartedEvents() <= pipeline.totalDrivers();
    }

    public static List<String> violations(ExecutionRoute route, Expectation expectation)
    {
        List<String> violations = new ArrayList<>();
        route.unmatchedEvidence().forEach(evidence -> violations.add("unattributed evidence: " + evidence));
        if (route.tasks().isEmpty()) {
            violations.add("no tasks");
        }
        int outsideScope = 0;
        for (TaskRoute task : route.tasks()) {
            String where = task.taskId().toString();
            // An unfinished task and a finished task with an empty snapshot are different failures
            if (!task.state().isDone()) {
                violations.add("%s: unfinished task (%s)".formatted(where, task.state()));
            }
            else if (task.state() == FINISHED && task.pipelines().isEmpty()) {
                violations.add("%s: empty task snapshot with no pipeline statistics (%s)".formatted(where, task.state()));
            }
            if (task.span().isEmpty()) {
                if (!task.neverPlanned()) {
                    violations.add(where + ": no task span");
                }
                continue;
            }
            boolean classifiable = task.pipelines().stream().noneMatch(pipeline -> pipeline.operators().isEmpty());
            if (task.state() != FINISHED && !classifiable) {
                // A task that ended early may not report its operators, so only the engine it chose can be checked
                if (task.engine().equals(Optional.of("v2"))) {
                    if (task.fallback().isPresent()) {
                        violations.add("%s: V2 selection with fallback '%s'".formatted(where, task.fallback().get()));
                    }
                }
                else {
                    checkStock(task, switch (expectation) {
                        case Disabled _ -> Optional.empty();
                        case Declined declined -> Optional.of(declined.reason());
                        case FromInventory _, OutsideScope _ -> Optional.of(ANY_REASON);
                    }, violations);
                }
                continue;
            }
            switch (expectation) {
                case Disabled _ -> checkStock(task, Optional.empty(), violations);
                case Declined declined -> checkStock(task, Optional.of(declined.reason()), violations);
                case FromInventory _ -> {
                    if (expectedOnV2(task)) {
                        checkV2(task, violations);
                    }
                    else {
                        checkStock(task, Optional.of(ANY_REASON), violations);
                    }
                }
                case OutsideScope scope -> {
                    if (!expectedOnV2(task)) {
                        checkStock(task, Optional.of(ANY_REASON), violations);
                    }
                    else if (task.engine().equals(Optional.of("stock"))) {
                        checkStock(task, Optional.of(scope.reason()), violations);
                        outsideScope++;
                    }
                    else {
                        checkV2(task, violations);
                    }
                }
            }
        }
        if (expectation instanceof OutsideScope scope && scope.reached() && outsideScope == 0) {
            violations.add("no task the inventory places on V2 fell back for '%s'".formatted(scope.reason()));
        }
        return ImmutableList.copyOf(violations);
    }

    /**
     * Violations of an exact route, checked beside an expectation: the tasks of each listed stage
     * fall back for a reason that matches the listed one, and every other task runs on V2, with every driver
     * entered and native operators published. The inventory is not consulted, so a stock
     * task counts wherever it falls back. Every task must have been planned and finished, except a task
     * outside the root stage canceled with nothing left to run (see {@link #workDone}), so this suits
     * only a statement that completes.
     */
    public static List<String> routeViolations(ExecutionRoute route, Map<Integer, Pattern> fallbacks)
    {
        List<String> violations = new ArrayList<>();
        for (TaskRoute task : route.tasks()) {
            String where = task.taskId().toString();
            if (task.neverPlanned()) {
                violations.add("%s: never planned (%s)".formatted(where, task.state()));
                continue;
            }
            if (task.state() != FINISHED && !(task.state() == CANCELED && task.stage() != ROOT_STAGE && workDone(task))) {
                violations.add("%s: ended %s".formatted(where, task.state()));
            }
            String found = "engine %s, fallback %s".formatted(
                    task.engine().orElse("-"),
                    task.fallback().map(reason -> "'%s'".formatted(reason)).orElse("-"));
            Pattern fallback = fallbacks.get(task.stage());
            if (fallback != null) {
                if (!task.engine().equals(Optional.of("stock")) || !task.fallback().map(reason -> fallback.matcher(reason).matches()).orElse(false)) {
                    violations.add("%s: expected stock with fallback matching '%s', found %s".formatted(where, fallback, found));
                }
                continue;
            }
            if (!task.engine().equals(Optional.of("v2")) || task.fallback().isPresent()) {
                violations.add("%s: expected V2, found %s".formatted(where, found));
                continue;
            }
            for (PipelineRoute pipeline : task.pipelines()) {
                String pipelineWhere = where + " pipeline " + pipeline.pipelineId();
                if (pipeline.driverStartedEvents() != pipeline.totalDrivers()) {
                    violations.add("%s: %s drivers but %s V2 driver entries".formatted(pipelineWhere, pipeline.totalDrivers(), pipeline.driverStartedEvents()));
                }
                // A pipeline without drivers bound nothing, so it publishes no bindings
                if (pipeline.totalDrivers() > 0 && pipeline.nativeOperators().isEmpty()) {
                    violations.add(pipelineWhere + ": no native operator attribute");
                }
            }
        }
        fallbacks.keySet().stream()
                .filter(stage -> route.tasks().stream().noneMatch(task -> task.stage() == stage))
                .forEach(stage -> violations.add("stage %s: no task to fall back".formatted(stage)));
        return ImmutableList.copyOf(violations);
    }

    /**
     * Whether a canceled task had nothing left to run when it settled: it reported at least one
     * pipeline, possibly with no drivers, no driver was queued or running, and its output buffer
     * reports FINISHED. Canceling a task destroys its buffer, which also finishes it, so this does
     * not show that the task finished its work, or that any driver ran; comparing the rows with
     * stock does. The coordinator can cancel an upstream task the query no longer needs before the
     * task's final status arrives.
     */
    public static boolean workDone(TaskRoute task)
    {
        return !task.pipelines().isEmpty()
                && task.pipelines().stream().allMatch(pipeline -> pipeline.queuedDrivers() == 0 && pipeline.runningDrivers() == 0)
                && task.end().map(TaskEnd::bufferState).equals(Optional.of(BufferState.FINISHED));
    }

    private static void checkStock(TaskRoute task, Optional<Pattern> fallback, List<String> violations)
    {
        String where = task.taskId().toString();
        if (!task.engine().equals(Optional.of("stock"))) {
            violations.add("%s: expected stock selection, found %s".formatted(where, task.engine().orElse("no engine attribute")));
        }
        if (fallback.isEmpty() && task.fallback().isPresent()) {
            violations.add("%s: V2 was not requested, but the task reports fallback '%s'".formatted(where, task.fallback().get()));
        }
        if (fallback.isPresent() && !task.fallback().map(reason -> fallback.get().matcher(reason).matches()).orElse(false)) {
            violations.add("%s: expected fallback matching '%s', found %s".formatted(where, fallback.get(), task.fallback().orElse("no fallback attribute")));
        }
        for (PipelineRoute pipeline : task.pipelines()) {
            String pipelineWhere = where + " pipeline " + pipeline.pipelineId();
            if (pipeline.span().isEmpty() && pipeline.traced()) {
                violations.add(pipelineWhere + ": no pipeline span");
            }
            if (pipeline.driverStartedEvents() != 0) {
                violations.add("%s: stock task entered the V2 driver %s times".formatted(pipelineWhere, pipeline.driverStartedEvents()));
            }
            if (pipeline.nativeOperators().isPresent()) {
                violations.add(pipelineWhere + ": stock task reports V2 operator bindings");
            }
        }
    }

    private static void checkV2(TaskRoute task, List<String> violations)
    {
        String where = task.taskId().toString();
        if (!task.engine().equals(Optional.of("v2"))) {
            violations.add("%s: expected V2 selection, found %s%s".formatted(
                    where,
                    task.engine().orElse("no engine attribute"),
                    task.fallback().map(reason -> " with fallback '%s'".formatted(reason)).orElse("")));
            return;
        }
        if (task.fallback().isPresent()) {
            violations.add("%s: V2 task also reports fallback '%s'".formatted(where, task.fallback().get()));
        }
        for (PipelineRoute pipeline : task.pipelines()) {
            checkV2Pipeline(where + " pipeline " + pipeline.pipelineId(), task, pipeline, violations);
        }
    }

    private static void checkV2Pipeline(String where, TaskRoute task, PipelineRoute pipeline, List<String> violations)
    {
        boolean finished = task.state() == FINISHED;
        if (pipeline.span().isEmpty()) {
            violations.add(where + ": no pipeline span");
            return;
        }
        // Driver entry is counted per driver. A task choice alone never satisfies this check.
        if (finished && pipeline.driverStartedEvents() != pipeline.totalDrivers()) {
            violations.add("%s: %s drivers but %s V2 driver entries".formatted(where, pipeline.totalDrivers(), pipeline.driverStartedEvents()));
        }
        // A failed attempt stops scheduling drivers. Each driver that bound an operator entered the
        // V2 driver first, and no driver enters twice.
        long boundDrivers = pipeline.operators().stream().mapToLong(OperatorStep::drivers).max().orElse(0);
        if (!finished && (pipeline.driverStartedEvents() < boundDrivers || pipeline.driverStartedEvents() > pipeline.totalDrivers())) {
            violations.add("%s: %s drivers of which %s bound operators, but %s V2 driver entries".formatted(where, pipeline.totalDrivers(), boundDrivers, pipeline.driverStartedEvents()));
        }
        if (boundDrivers == 0) {
            // No driver bound an operator, so there are no bindings to check
            return;
        }
        if (incompleteStartup(task, pipeline)) {
            // No driver bound the whole pipeline, so none published bindings
            return;
        }
        if (pipeline.nativeOperators().isEmpty()) {
            violations.add(where + ": no native operator attribute");
            return;
        }

        List<String> nativeOperators = pipeline.nativeOperators().get();
        Set<String> reported = pipeline.operators().stream()
                .map(OperatorStep::label)
                .collect(toImmutableSet());
        Set<String> bound = ImmutableSet.copyOf(nativeOperators);
        if (bound.size() != nativeOperators.size()) {
            violations.add("%s: operators bound more than once: native %s".formatted(where, nativeOperators));
        }
        if (!bound.equals(reported)) {
            violations.add("%s: bindings %s do not match operator statistics %s".formatted(where, bound, reported));
        }
        for (String nativeOperator : nativeOperators) {
            checkDeclared(where, nativeOperator, ImmutableSet.of(SHARED_INTERNALS, NATIVE), violations);
        }
    }

    private static void checkDeclared(String where, String label, Set<V2Implementation> allowed, List<String> violations)
    {
        String operatorType = label.substring(label.indexOf(':') + 1);
        Set<V2Implementation> declared = routesForOperatorType(operatorType).stream()
                .map(OperatorRoute::v2Implementation)
                .collect(toImmutableSet());
        if (!allowed.containsAll(declared)) {
            violations.add("%s: %s ran as %s but the inventory declares %s".formatted(where, operatorType, allowed, declared));
        }
    }
}
