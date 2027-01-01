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
import com.google.common.collect.Sets;
import io.airlift.log.Logger;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.execution.ExecutionFailureInfo;
import io.trino.execution.QueryInfo;
import io.trino.execution.StageInfo;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
import io.trino.execution.TaskState;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.spi.ErrorCode;
import io.trino.spi.QueryId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedResult;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryFailedException;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.tests.v2.ExecutionEvidence.Expectation;
import io.trino.tests.v2.ExecutionRoute.OperatorStep;
import io.trino.tests.v2.ExecutionRoute.PipelineRoute;
import io.trino.tests.v2.ExecutionRoute.TaskRoute;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.units.DataSize.succinctBytes;
import static io.trino.execution.TaskState.ABORTED;
import static io.trino.execution.TaskState.CANCELED;
import static io.trino.execution.TaskState.FINISHED;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.tests.v2.ExecutionEvidence.ROOT_STAGE;
import static io.trino.tests.v2.ExecutionEvidence.disabled;
import static io.trino.tests.v2.ExecutionEvidence.incompleteStartup;
import static io.trino.tests.v2.ExecutionEvidence.routeViolations;
import static io.trino.tests.v2.ExecutionEvidence.violations;
import static io.trino.tests.v2.ExecutionEvidence.workDone;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.function.Function.identity;
import static java.util.stream.Collectors.counting;
import static java.util.stream.Collectors.groupingBy;
import static java.util.stream.Collectors.mapping;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs each qualification case with V2 disabled and with V2 requested on the same cluster and
 * compares everything a user or operator can observe: results, errors, effects, task and driver
 * counts, released memory and finished tasks, as well as which engine actually ran each task.
 */
public final class EngineParity
{
    private static final Logger log = Logger.get(EngineParity.class);
    private static final Duration SETTLE_TIMEOUT = new Duration(30, SECONDS);
    // What sends the client its rows: the stock operator, or the V2 sink that takes over its route
    private static final Set<String> CLIENT_SINKS = ImmutableSet.of("TaskOutputOperator", "TaskOutputSink");

    private final DistributedQueryRunner queryRunner;
    private final Session session;
    private final Optional<Path> spillDirectory;

    public EngineParity(DistributedQueryRunner queryRunner, Session session, Optional<Path> spillDirectory)
    {
        this.queryRunner = requireNonNull(queryRunner, "queryRunner is null");
        this.session = requireNonNull(session, "session is null");
        this.spillDirectory = requireNonNull(spillDirectory, "spillDirectory is null");
    }

    public enum Engine
    {
        STOCK("false"),
        V2("true");

        private final String enabled;

        Engine(String enabled)
        {
            this.enabled = enabled;
        }
    }

    /**
     * Everything observed about one execution of a case.
     *
     * @param failure the failure chain and the top of the root cause's stack, for diagnosis
     * @param driverCounts task count and summed driver count for each stage and pipeline
     */
    public record Outcome(
            QueryId queryId,
            Optional<MaterializedResult> result,
            Optional<String> errorCode,
            Optional<String> failure,
            Optional<MaterializedResult> effect,
            Optional<MaterializedResult> statistics,
            ExecutionRoute route,
            Map<String, String> driverCounts)
    {
        public Set<String> operatorTypes()
        {
            return route.tasks().stream()
                    .flatMap(task -> task.pipelines().stream())
                    .flatMap(pipeline -> pipeline.operators().stream())
                    .map(OperatorStep::operatorType)
                    .collect(toImmutableSet());
        }
    }

    public record Comparison(Outcome stock, Outcome v2) {}

    /**
     * Runs the case on both engines and asserts parity, cleanup and the evidence each engine must produce.
     */
    public Comparison assertParity(QualificationCase testCase)
    {
        Outcome stock = run(testCase, Engine.STOCK);
        assertTerminalStates(testCase, stock);
        assertSentRows(testCase, stock);
        assertThat(stock.operatorTypes())
                .describedAs("%s: stock operators\n%s", testCase, describe(stock.route()))
                .containsAll(requiredOnStock(testCase, stock));
        assertEvidence(testCase, stock, disabled());

        Outcome v2 = run(testCase, Engine.V2);
        log.info("Parity %s: query %s %s, %s", testCase, v2.queryId(), v2.errorCode().orElse("succeeded"), routeSummary(v2));
        assertTerminalStates(testCase, v2);
        assertSentRows(testCase, v2);
        assertEvidence(testCase, v2, testCase.expectation());

        assertThat(stock.errorCode()).describedAs("%s: expected error", testCase).isEqualTo(testCase.expectedError());
        assertSameOutcome(testCase, stock, v2);
        assertThat(boundOnV2(v2.route()))
                .describedAs("%s: operators a V2 driver bound\n%s", testCase, describe(v2.route()))
                .containsAll(requiredOnV2(testCase, v2));
        testCase.drawnFrom().ifPresent(query -> assertDrawnFrom(testCase, queryRunner.execute(session, query), stock, v2));
        return new Comparison(stock, v2);
    }

    /**
     * Operator types bound by the V2 drivers of the query.
     */
    private static Set<String> boundOnV2(ExecutionRoute route)
    {
        return route.tasks().stream()
                .filter(task -> task.engine().equals(Optional.of("v2")))
                .flatMap(task -> task.pipelines().stream())
                .flatMap(pipeline -> pipeline.nativeOperators().orElse(ImmutableList.of()).stream())
                .map(label -> label.substring(label.indexOf(':') + 1))
                .collect(toImmutableSet());
    }

    /**
     * The operators of {@link QualificationCase#operators()} the stock run must report. A stock task
     * counts the drivers of a pipeline from its start, but creates their operators only when they first
     * run, so a failed query can stop before any driver of a pipeline, such as the writers of a failed
     * write, creates its operators. There the operators are required only when each pipeline of every
     * stage with a task created operators in some task of the stage.
     */
    private static Set<String> requiredOnStock(QualificationCase testCase, Outcome stock)
    {
        if (stock.errorCode().isEmpty() || !hasUnstartedPipeline(stock.route())) {
            return testCase.operators();
        }
        return ImmutableSet.of();
    }

    // Whether no task of a stage received its plan, or none created the operators of one of its pipelines
    private static boolean hasUnstartedPipeline(ExecutionRoute route)
    {
        return route.tasks().stream()
                .collect(groupingBy(TaskRoute::stage))
                .values().stream()
                .anyMatch(tasks -> {
                    Map<Integer, Boolean> started = tasks.stream()
                            .flatMap(task -> task.pipelines().stream())
                            .collect(toImmutableMap(PipelineRoute::pipelineId, pipeline -> !pipeline.operators().isEmpty(), Boolean::logicalOr));
                    return started.isEmpty() || started.containsValue(false);
                });
    }

    /**
     * The operators of {@link QualificationCase#runsOnV2()} a V2 driver must have bound. A V2 driver
     * lists each operator as it creates it, but binds its pipeline only once it created them all, so
     * a failed query can stop a driver while it binds, such as the table finish of a failed write,
     * leaving operators listed but unbound. There an operator is required only when a pipeline that
     * lists it bound operators in some task of its stage. A failed query with any task on stock or
     * with a fallback still requires them all.
     */
    private static Set<String> requiredOnV2(QualificationCase testCase, Outcome v2)
    {
        if (v2.errorCode().isEmpty() || v2.route().tasks().stream().anyMatch(EngineParity::offV2)) {
            return testCase.runsOnV2();
        }
        return testCase.runsOnV2().stream()
                .filter(operatorType -> boundInPipeline(v2.route(), operatorType))
                .collect(toImmutableSet());
    }

    // Whether the task reports another engine than V2 or a fallback
    private static boolean offV2(TaskRoute task)
    {
        return task.fallback().isPresent() || task.engine().filter(engine -> !engine.equals("v2")).isPresent();
    }

    // Whether a pipeline that lists the operator bound operators in some task of its stage
    private static boolean boundInPipeline(ExecutionRoute route, String operatorType)
    {
        return route.tasks().stream()
                .collect(groupingBy(TaskRoute::stage))
                .values().stream()
                .anyMatch(tasks -> {
                    Map<Integer, Boolean> bound = tasks.stream()
                            .flatMap(task -> task.pipelines().stream())
                            .collect(toImmutableMap(PipelineRoute::pipelineId, pipeline -> pipeline.nativeOperators().isPresent(), Boolean::logicalOr));
                    return tasks.stream()
                            .flatMap(task -> task.pipelines().stream())
                            .filter(pipeline -> pipeline.operators().stream().anyMatch(operator -> operator.operatorType().equals(operatorType)))
                            .anyMatch(pipeline -> bound.get(pipeline.pipelineId()));
                });
    }

    private static void assertDrawnFrom(QualificationCase testCase, MaterializedResult legal, Outcome stock, Outcome v2)
    {
        for (Outcome outcome : ImmutableList.of(stock, v2)) {
            assertThat(ResultRows.unmatched(outcome.result().orElseThrow().getMaterializedRows(), legal.getMaterializedRows()))
                    .describedAs("%s: rows of %s outside the legal result", testCase, outcome.queryId())
                    .isEmpty();
        }
        assertThat(v2.result().orElseThrow().getRowCount())
                .describedAs("%s: row count", testCase)
                .isEqualTo(stock.result().orElseThrow().getRowCount());
    }

    /**
     * The same error, rows, effects and physical parallelism.
     */
    public static void assertSameOutcome(QualificationCase testCase, Outcome expected, Outcome actual)
    {
        assertThat(actual.errorCode())
                .describedAs("%s: error of %s, expected that of %s\n%s\n%s", testCase, actual.queryId(), expected.queryId(), actual.failure().orElse("no failure"), expected.failure().orElse("no failure"))
                .isEqualTo(expected.errorCode());
        if (testCase.comparableResult()) {
            assertSameRows(testCase, "result", expected.result(), actual.result());
        }
        assertSameRows(testCase, "effect", expected.effect(), actual.effect());
        assertSameRows(testCase, "statistics", expected.statistics(), actual.statistics());
        if (testCase.stableParallelism()) {
            String description = "%s: tasks and drivers by pipeline of %s, expected those of %s\n%s%s".formatted(testCase, actual.queryId(), expected.queryId(), describe(actual.route()), describe(expected.route()));
            if (expected.errorCode().isPresent() || (testCase.stopsEarly() && hasCanceledTask(expected, actual))) {
                assertSameWidths(description, expected, actual);
            }
            else {
                assertThat(actual.driverCounts()).describedAs(description).isEqualTo(expected.driverCounts());
            }
        }
    }

    private static boolean hasCanceledTask(Outcome expected, Outcome actual)
    {
        return Stream.concat(expected.route().tasks().stream(), actual.route().tasks().stream())
                .anyMatch(task -> task.state() == CANCELED);
    }

    /**
     * The same tasks per stage, or for a failed query some task on each engine, and the same
     * drivers per pipeline in each task that received every split of its stage. Used when the query
     * fails, or when a {@link QualificationCase#stopsEarly()} query actually ended at least one
     * task canceled; otherwise exact summed driver counts are compared. A failure or an early stop
     * aborts or cancels tasks while splits are still on their way, and a pipeline that reads splits
     * runs one driver per split, so a task cut off before its splits arrived runs fewer drivers
     * there. Such a task runs no pipeline wider than a task of its stage that received every split.
     * <p>
     * A failed query needs only some task on each engine. The scheduler creates the tasks of a
     * stage one at a time and creates none once the query has failed, so either engine can end a
     * stage with fewer tasks than the other, or with none at all when the failure arrives before
     * its first task, and neither engine's stages or counts bound the other's.
     * <p>
     * A task that ended aborted or canceled counts as cut off even when it reports every split: the
     * abort can land while its splits are being added, and its final task info can then show every
     * split received but none of their drivers.
     * <p>
     * Widths are compared only where both engines have such a task. A stage where no V2 task
     * received every split gets only that bound, and in a stage where no stock task did, the
     * V2 tasks that did are compared with nothing. A stage where no task on either engine ran
     * with every split has nothing to bound its tasks by.
     */
    private static void assertSameWidths(String description, Outcome expected, Outcome actual)
    {
        if (expected.errorCode().isPresent()) {
            assertThat(taskCounts(expected.route())).describedAs(description).isNotEmpty();
            assertThat(taskCounts(actual.route())).describedAs(description).isNotEmpty();
        }
        else {
            assertThat(taskCounts(actual.route())).describedAs(description).isEqualTo(taskCounts(expected.route()));
        }

        // The sources of a stage whose last split any of its tasks received, on either engine
        Map<Integer, Set<PlanNodeId>> sources = new HashMap<>();
        Stream.concat(expected.route().tasks().stream(), actual.route().tasks().stream())
                .forEach(task -> sources.computeIfAbsent(task.stage(), _ -> new HashSet<>()).addAll(task.end().orElseThrow().noMoreSplits()));
        Map<Integer, ImmutableSet<Map<Integer, Integer>>> expectedWidths = fedWidths(expected.route(), sources);
        Map<Integer, ImmutableSet<Map<Integer, Integer>>> actualWidths = fedWidths(actual.route(), sources);
        for (int stage : Sets.intersection(expectedWidths.keySet(), actualWidths.keySet())) {
            assertThat(actualWidths.get(stage))
                    .describedAs("%s\ndrivers by pipeline of each task of stage %s that received every split", description, stage)
                    .isEqualTo(expectedWidths.get(stage));
        }
        for (TaskRoute task : actual.route().tasks()) {
            Set<Map<Integer, Integer>> widths = Sets.union(expectedWidths.getOrDefault(task.stage(), ImmutableSet.of()), actualWidths.getOrDefault(task.stage(), ImmutableSet.of()));
            if (fed(task, sources) || widths.isEmpty()) {
                continue;
            }
            for (PipelineRoute pipeline : task.pipelines()) {
                assertThat(widths.stream().anyMatch(width -> width.getOrDefault(pipeline.pipelineId(), -1) >= pipeline.totalDrivers()))
                        .describedAs("%s\npipeline %s of task %s, which ended %s without running every split, runs %s drivers, more than each task of its stage that did: %s", description, pipeline.pipelineId(), task.taskId(), task.state(), pipeline.totalDrivers(), widths)
                        .isTrue();
            }
        }
    }

    private static Map<Integer, Long> taskCounts(ExecutionRoute route)
    {
        return route.tasks().stream().collect(groupingBy(TaskRoute::stage, counting()));
    }

    // Drivers by pipeline of each task that ran with every split of its stage, by stage
    private static Map<Integer, ImmutableSet<Map<Integer, Integer>>> fedWidths(ExecutionRoute route, Map<Integer, Set<PlanNodeId>> sources)
    {
        return route.tasks().stream()
                .filter(task -> fed(task, sources))
                .collect(groupingBy(TaskRoute::stage, mapping(task -> task.pipelines().stream().collect(toImmutableMap(PipelineRoute::pipelineId, PipelineRoute::totalDrivers)), toImmutableSet())));
    }

    // Whether the task ran with every split its stage received; an aborted or canceled task was cut off, whatever splits it reports
    static boolean fed(TaskRoute task, Map<Integer, Set<PlanNodeId>> sources)
    {
        return task.state() != ABORTED && task.state() != CANCELED && task.end().orElseThrow().noMoreSplits().containsAll(sources.get(task.stage()));
    }

    public Outcome run(QualificationCase testCase, Engine engine)
    {
        Optional<String> target = testCase.targetSchema()
                .map(schema -> "%s.v2_%s_%s".formatted(schema, testCase.name(), engine.name().toLowerCase(ENGLISH)));
        for (String setup : testCase.setup()) {
            queryRunner.execute(session, withTarget(setup, target));
        }

        Session.SessionBuilder builder = Session.builder(session)
                .setSystemProperty(V2_EXECUTION_ENABLED, engine.enabled);
        testCase.sessionProperties().forEach((name, value) -> {
            // A catalog session property is named for its catalog
            int dot = name.indexOf('.');
            if (dot < 0) {
                builder.setSystemProperty(name, value);
            }
            else {
                builder.setCatalogSessionProperty(name.substring(0, dot), name.substring(dot + 1), value);
            }
        });

        QueryId queryId;
        Optional<MaterializedResult> result = Optional.empty();
        Optional<QueryFailedException> rejection = Optional.empty();
        try {
            MaterializedResultWithPlan execution = queryRunner.executeWithPlan(builder.build(), withTarget(testCase.sql(), target));
            queryId = execution.queryId();
            result = Optional.of(execution.result());
        }
        catch (QueryFailedException e) {
            queryId = e.getQueryId();
            rejection = Optional.of(e);
        }

        // A query that fails before it is scheduled has no route to settle, and only its own failure says why
        if (queryRunner.getCoordinator().getQueryManager().getFullQueryInfo(queryId).getStages().isEmpty()) {
            AssertionError unscheduled = new AssertionError("%s: %s %s without stages".formatted(testCase, queryId, rejection.isPresent() ? "failed" : "succeeded"));
            rejection.ifPresent(unscheduled::initCause);
            throw unscheduled;
        }

        // Spans are exported as tasks end, and the next statement resets the exporter
        ExecutionRoute route = settle(queryId);
        QueryInfo queryInfo = queryRunner.getCoordinator().getQueryManager().getFullQueryInfo(queryId);
        Optional<String> errorCode = Optional.ofNullable(queryInfo.getErrorCode()).map(ErrorCode::getName);
        Optional<String> failure = Optional.ofNullable(queryInfo.getFailureInfo()).map(EngineParity::describeFailure);

        Optional<MaterializedResult> effect = testCase.effect()
                .map(query -> queryRunner.execute(session, withTarget(query, target)));
        // The data size is measured on disk, where row order changes how the files compress
        Optional<MaterializedResult> statistics = target.filter(_ -> testCase.statistics())
                .map(table -> queryRunner.execute(session, "SHOW STATS FOR " + table).exceptColumns("data_size"));
        for (String teardown : testCase.teardown()) {
            queryRunner.execute(session, withTarget(teardown, target));
        }
        target.ifPresent(table -> queryRunner.execute(session, "DROP TABLE IF EXISTS " + table));
        return new Outcome(queryId, result, errorCode, failure, effect, statistics, route, driverCounts(route));
    }

    /**
     * Waits until the query has released everything. Task snapshots are kept from every poll,
     * because the servers purge finished task information while another check is still waiting.
     */
    public ExecutionRoute settle(QueryId queryId)
    {
        Map<TaskId, TaskState> snapshots = new HashMap<>();
        AtomicReference<ExecutionRoute> route = new AtomicReference<>();
        assertEventually(SETTLE_TIMEOUT, () -> {
            List<String> unsettled = new ArrayList<>();
            for (TestingTrinoServer server : queryRunner.getServers()) {
                for (TaskInfo task : server.getTaskManager().getAllTaskInfo()) {
                    if (task.taskStatus().taskId().queryId().equals(queryId)) {
                        snapshots.put(task.taskStatus().taskId(), task.taskStatus().state());
                    }
                }
                unsettled.addAll(retainedMemory(server, queryId));
            }

            QueryInfo queryInfo = queryRunner.getCoordinator().getQueryManager().getFullQueryInfo(queryId);
            if (!queryInfo.isFinalQueryInfo()) {
                unsettled.add("query info is not final");
            }
            ExecutionRoute captured = ExecutionRoute.capture(queryInfo, queryRunner.getSpans());
            for (TaskRoute task : captured.tasks()) {
                TaskState state = snapshots.get(task.taskId());
                if (state == null) {
                    unsettled.add("no snapshot of task %s on any node".formatted(task.taskId()));
                }
                else if (!state.isDone()) {
                    unsettled.add("task %s is %s".formatted(task.taskId(), state));
                }
            }
            snapshots.forEach((taskId, state) -> {
                if (!state.isDone() && captured.tasks().stream().noneMatch(task -> task.taskId().equals(taskId))) {
                    unsettled.add("task %s outside the query info is %s".formatted(taskId, state));
                }
            });
            captured.missingSpans().forEach(span -> unsettled.add("no ended span for " + span));
            spillDirectory.ifPresent(directory -> listFiles(directory).forEach(file -> unsettled.add("spill file " + file)));

            assertThat(unsettled).describedAs("%s has not released everything\n%s", queryId, describe(captured)).isEmpty();
            route.set(captured);
        });
        return route.get();
    }

    private static List<String> retainedMemory(TestingTrinoServer server, QueryId queryId)
    {
        List<String> retained = new ArrayList<>();
        String node = server.getCurrentNode().getNodeIdentifier();
        long queryMemory = server.getLocalMemoryManager().getMemoryPool().getQueryMemoryReservations().getOrDefault(queryId, 0L);
        if (queryMemory != 0) {
            retained.add("%s bytes of query memory on %s".formatted(queryMemory, node));
        }
        server.getLocalMemoryManager().getMemoryPool().getTaskMemoryReservations().forEach((taskId, bytes) -> {
            if (taskId.queryId().equals(queryId) && bytes != 0) {
                retained.add("%s bytes of task %s memory on %s".formatted(bytes, taskId, node));
            }
        });
        server.getLocalMemoryManager().getMemoryPool().getInfo().getTaskMemoryRevocableReservations().forEach((taskId, bytes) -> {
            if (TaskId.valueOf(taskId).queryId().equals(queryId) && bytes != 0) {
                retained.add("%s bytes of task %s revocable memory on %s".formatted(bytes, taskId, node));
            }
        });
        return retained;
    }

    /**
     * Every task of a successful query finished, except tasks outside the root stage canceled once
     * the output no longer needed them, as after a satisfied final LIMIT, or canceled with nothing
     * left to run (see {@link ExecutionEvidence#workDone}). A failed query may end its tasks in any
     * terminal state.
     */
    public static void assertTerminalStates(QualificationCase testCase, Outcome outcome)
    {
        if (outcome.errorCode().isPresent()) {
            return;
        }
        assertThat(outcome.route().tasks().stream()
                .filter(task -> task.state() != FINISHED && !(task.state() == CANCELED && task.stage() != ROOT_STAGE && (testCase.stopsEarly() || workDone(task))))
                .map(task -> task.taskId() + " " + task.state())
                .toList())
                .describedAs("%s: tasks of %s that ended other than finished, or canceled upstream %s\n%s", testCase, outcome.queryId(), testCase.stopsEarly() ? "early or with nothing left to run" : "with nothing left to run", describe(outcome.route()))
                .isEmpty();
    }

    /**
     * Where an execution ran: the tasks on V2 with their driver entries, and why the others fell back.
     */
    public static String routeSummary(Outcome outcome)
    {
        List<TaskRoute> tasks = outcome.route().tasks();
        List<TaskRoute> v2Tasks = tasks.stream()
                .filter(task -> task.engine().equals(Optional.of("v2")))
                .collect(toImmutableList());
        long driverEntries = v2Tasks.stream()
                .flatMap(task -> task.pipelines().stream())
                .mapToLong(PipelineRoute::driverStartedEvents)
                .sum();
        Map<String, Long> fallbacks = tasks.stream()
                .flatMap(task -> task.fallback().stream())
                .collect(groupingBy(identity(), TreeMap::new, counting()));
        return "%s of %s tasks on V2 with %s driver entries, fallbacks %s".formatted(v2Tasks.size(), tasks.size(), driverEntries, fallbacks);
    }

    /**
     * The output stage's sink reports sending every row the client received.
     */
    public static void assertSentRows(QualificationCase testCase, Outcome outcome)
    {
        // Spooled output sends segment descriptions rather than rows
        if (outcome.result().isEmpty() || outcome.operatorTypes().contains("OutputSpoolingOperator")) {
            return;
        }
        assertThat(clientSinks(outcome).stream().mapToLong(OperatorStep::outputPositions).sum())
                .describedAs("%s: rows the output stage of %s sent", testCase, outcome.queryId())
                .isEqualTo(outcome.result().get().getRowCount());
    }

    /**
     * The task output operators or sinks of the output stage, which send the client its rows.
     */
    public static List<OperatorStep> clientSinks(Outcome outcome)
    {
        return outcome.route().tasks().stream()
                .filter(task -> task.stage() == ROOT_STAGE)
                .flatMap(task -> task.pipelines().stream())
                .flatMap(pipeline -> pipeline.operators().stream())
                .filter(operator -> CLIENT_SINKS.contains(operator.operatorType()))
                .collect(toImmutableList());
    }

    public QueryInfo queryInfo(Outcome outcome)
    {
        return queryRunner.getCoordinator().getQueryManager().getFullQueryInfo(outcome.queryId());
    }

    public List<StageInfo> stages(Outcome outcome)
    {
        return queryInfo(outcome).getStages().orElseThrow().getStages();
    }

    public static Map<String, String> stageDriverCounts(Outcome outcome, int stage)
    {
        String prefix = "stage %s pipeline ".formatted(stage);
        return outcome.driverCounts().entrySet().stream()
                .filter(table -> table.getKey().startsWith(prefix))
                .collect(toImmutableMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    public static void assertExactRoute(String where, Outcome outcome, Map<Integer, Pattern> fallbacks)
    {
        assertThat(routeViolations(outcome.route(), fallbacks))
                .describedAs("%s\n%s", where, describe(outcome.route()))
                .isEmpty();
    }

    /**
     * Every task runs on V2, for a statement that may stop early as well as one that completes. A
     * case that does not stop early gets the exact route of {@link #assertExactRoute}. The exact
     * route cannot hold for a case marked {@link QualificationCase#stopsEarly()}, which a replay
     * marks only when its early-stop rule holds for the run: stock also canceled tasks, or a LIMIT
     * applies. Such a statement cancels upstream tasks, some before they are planned, on stock as
     * well. For it, every task that reports an engine reports V2 without a fallback, and every task
     * except one canceled or never planned meets the exact route, with every driver entered and its
     * V2 operators published.
     */
    public static void assertV2Route(QualificationCase testCase, String where, Outcome outcome)
    {
        if (!testCase.stopsEarly()) {
            assertExactRoute(where, outcome, ImmutableMap.of());
            return;
        }
        ExecutionRoute route = outcome.route();
        assertThat(route.tasks().stream()
                .filter(EngineParity::offV2)
                .map(task -> "%s: engine %s, fallback %s".formatted(task.taskId(), task.engine().orElse("-"), task.fallback().orElse("-")))
                .toList())
                .describedAs("%s: tasks that report another engine or a fallback\n%s", where, describe(route))
                .isEmpty();
        List<TaskRoute> ran = route.tasks().stream()
                .filter(task -> task.state() != CANCELED && !task.neverPlanned())
                .collect(toImmutableList());
        assertThat(routeViolations(new ExecutionRoute(route.queryId(), ran, route.unmatchedEvidence()), ImmutableMap.of()))
                .describedAs("%s: tasks that were not canceled\n%s", where, describe(route))
                .isEmpty();
    }

    public static void assertStageMatched(String where, Comparison comparison, int stockStage, int v2Stage)
    {
        assertThat(comparison.stock().route().stageTasks(stockStage))
                .describedAs(where)
                .isNotEmpty()
                .allSatisfy(task -> assertThat(task.state()).isEqualTo(FINISHED));
        assertThat(stageDriverCounts(comparison.v2(), v2Stage))
                .describedAs(where)
                .isEqualTo(stageDriverCounts(comparison.stock(), stockStage));
    }

    public static void assertEvidence(QualificationCase testCase, Outcome outcome, Expectation expectation)
    {
        assertThat(violations(outcome.route(), expectation))
                .describedAs("%s: execution evidence for %s, expecting %s\n%s", testCase, outcome.queryId(), expectation, describe(outcome.route()))
                .isEmpty();
    }

    private static void assertSameRows(QualificationCase testCase, String what, Optional<MaterializedResult> stock, Optional<MaterializedResult> v2)
    {
        assertThat(v2.isPresent()).describedAs("%s: %s present", testCase, what).isEqualTo(stock.isPresent());
        if (stock.isEmpty()) {
            return;
        }
        assertThat(v2.get().getTypes()).describedAs("%s: %s types", testCase, what).isEqualTo(stock.get().getTypes());
        List<MaterializedRow> expected = stock.get().getMaterializedRows();
        List<MaterializedRow> actual = v2.get().getMaterializedRows();
        if (testCase.ordered()) {
            assertThat(ResultRows.sameInOrder(expected, actual))
                    .describedAs("%s: %s rows in order, expected %s but found %s", testCase, what, expected, actual)
                    .isTrue();
        }
        else {
            assertThat(ResultRows.unmatched(expected, actual)).describedAs("%s: %s rows missing", testCase, what).isEmpty();
            assertThat(ResultRows.unmatched(actual, expected)).describedAs("%s: %s rows not expected", testCase, what).isEmpty();
        }
        assertThat(v2.get().getUpdateCount()).describedAs("%s: %s update count", testCase, what).isEqualTo(stock.get().getUpdateCount());
    }

    /**
     * Tasks and summed drivers per stage and pipeline. Driver counts are summed over the tasks of a
     * stage, never over the operators of one pipeline. Operators are left out: V2 drops an identity
     * projection under the output that stock runs as an operator.
     */
    private static Map<String, String> driverCounts(ExecutionRoute route)
    {
        Map<String, String> counts = new TreeMap<>();
        Map<Integer, List<TaskRoute>> stages = new TreeMap<>();
        for (TaskRoute task : route.tasks()) {
            stages.computeIfAbsent(task.stage(), _ -> new ArrayList<>()).add(task);
        }
        stages.forEach((stage, tasks) -> {
            Map<Integer, Long> drivers = new TreeMap<>();
            for (TaskRoute task : tasks) {
                for (PipelineRoute pipeline : task.pipelines()) {
                    drivers.merge(pipeline.pipelineId(), (long) pipeline.totalDrivers(), Long::sum);
                }
            }
            drivers.forEach((pipeline, count) -> counts.put(
                    "stage %s pipeline %s".formatted(stage, pipeline),
                    "%s tasks, %s drivers".formatted(tasks.size(), count)));
        });
        return ImmutableMap.copyOf(counts);
    }

    private static String describeFailure(ExecutionFailureInfo failure)
    {
        StringBuilder description = new StringBuilder();
        ExecutionFailureInfo root = failure;
        for (ExecutionFailureInfo cause = failure; cause != null; cause = cause.cause()) {
            description.append("%s: %s%n".formatted(cause.type(), cause.message()));
            root = cause;
        }
        root.stack().stream().limit(12).forEach(frame -> description.append("    at ").append(frame).append('\n'));
        return description.toString();
    }

    public static String describe(ExecutionRoute route)
    {
        StringBuilder description = new StringBuilder();
        for (TaskRoute task : route.tasks()) {
            description.append("  task %s %s output=%s engine=%s fallback=%s%n".formatted(
                    task.taskId(),
                    task.state(),
                    task.output().map(Object::toString).orElse("-"),
                    task.engine().orElse("-"),
                    task.fallback().orElse("-")));
            // Absent or not yet final values are named, never left out
            description.append("    %s %s%n".formatted(
                    task.state().isDone() ? "final" : "unresolved",
                    task.end()
                            .map(end -> "memory user=%s revocable=%s peak=%s buffer %s sent %s rows in %s pages, %s buffered, no more splits for %s".formatted(
                                    succinctBytes(end.userMemoryBytes()),
                                    succinctBytes(end.revocableMemoryBytes()),
                                    succinctBytes(end.peakUserMemoryBytes()),
                                    end.bufferState(),
                                    end.rowsSent(),
                                    end.pagesSent(),
                                    succinctBytes(end.bufferedBytes()),
                                    end.noMoreSplits().stream().map(PlanNodeId::toString).sorted().toList()))
                            .orElse("memory, buffer and splits unreported")));
            if (task.state() != FINISHED) {
                task.end().ifPresent(end -> description.append("    failures %s%n".formatted(end.failures().isEmpty() ? "none reported" : end.failures())));
            }
            if (task.pipelines().isEmpty()) {
                description.append("    no pipeline statistics\n");
            }
            for (PipelineRoute pipeline : task.pipelines()) {
                description.append("    pipeline %s drivers=%s queued=%s running=%s completed=%s entries=%s native=%s%s%n".formatted(
                        pipeline.pipelineId(),
                        pipeline.totalDrivers(),
                        pipeline.queuedDrivers(),
                        pipeline.runningDrivers(),
                        pipeline.completedDrivers(),
                        pipeline.driverStartedEvents(),
                        pipeline.nativeOperators().map(Object::toString).orElse("-"),
                        incompleteStartup(task, pipeline) ? " incomplete startup: stopped before any driver bound its sink" : ""));
                for (OperatorStep operator : pipeline.operators()) {
                    description.append("      %s drivers=%s input=%s output=%s rows%n".formatted(operator.label(), operator.drivers(), operator.inputPositions(), operator.outputPositions()));
                }
            }
        }
        route.unmatchedEvidence().forEach(evidence -> description.append("  unmatched ").append(evidence).append('\n'));
        return description.toString();
    }

    // ${table} is the target's name within its schema, as in a quoted metadata table name
    private static String withTarget(String sql, Optional<String> target)
    {
        if (!sql.contains("${target}") && !sql.contains("${table}")) {
            return sql;
        }
        String table = target.orElseThrow(() -> new IllegalArgumentException("Statement names a target but the case writes nowhere: " + sql));
        return sql.replace("${target}", table).replace("${table}", table.substring(table.lastIndexOf('.') + 1));
    }

    private static List<Path> listFiles(Path directory)
    {
        try (Stream<Path> files = Files.walk(directory)) {
            return files.filter(Files::isRegularFile).collect(toImmutableList());
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
