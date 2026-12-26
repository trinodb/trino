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
package io.trino.testing;

import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.json.JsonCodec;
import io.airlift.log.Logger;
import io.opentelemetry.context.Context;
import io.opentelemetry.sdk.trace.ReadWriteSpan;
import io.opentelemetry.sdk.trace.ReadableSpan;
import io.opentelemetry.sdk.trace.SpanProcessor;
import io.trino.Session;
import io.trino.spi.QueryId;

import java.io.IOException;
import java.io.Writer;
import java.lang.StackWalker.StackFrame;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.json.JsonCodec.jsonCodec;
import static io.trino.SystemSessionProperties.RETRY_POLICY;
import static io.trino.tracing.TrinoAttributes.EXECUTION_ENGINE;
import static io.trino.tracing.TrinoAttributes.EXECUTION_FALLBACK;
import static io.trino.tracing.TrinoAttributes.QUERY_ID;
import static io.trino.tracing.TrinoAttributes.TASK_ID;
import static java.lang.System.getenv;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.WRITE;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;
import static java.util.UUID.randomUUID;

/**
 * Records which tasks the V2 engine ran and which it declined, so existing SQL suites can
 * measure V2 coverage. The test-only environment variable {@code TESTS_V2_DECLINES} enables it:
 * <ul>
 * <li>{@code record} enables V2 on every server whose test did not configure it, and appends
 * one JSON line per runner, per statement and per task span to a file per JVM under
 * {@code TESTS_V2_DECLINES_DIR} (default {@code target/v2-declines}).
 * <li>{@code fail} records as well, and fails each finished statement with a task that V2
 * declined. It sees only tasks that received a plan before the statement returned.
 * </ul>
 * Recording never fails a statement: an output that cannot be opened disables recording,
 * and a failed write is logged and dropped.
 */
final class V2DeclineRecorder
        implements SpanProcessor
{
    private static final Logger log = Logger.get(V2DeclineRecorder.class);

    private static final String V2_EXECUTION_ENABLED = "experimental.v2-execution-enabled";
    private static final String TASK_SPAN = "task";
    private static final int MAX_SQL_LENGTH = 2000;
    private static final int MAX_MESSAGE_LENGTH = 500;
    // Frames that call into a test rather than belong to it
    private static final List<String> RUNNER_PACKAGES = ImmutableList.of(
            "java.",
            "javax.",
            "jdk.",
            "sun.",
            "org.junit.",
            "org.opentest4j.",
            "org.apache.maven.",
            "com.google.common.util.concurrent.",
            "io.airlift.concurrent.");
    private static final Pattern LAMBDA_METHOD = Pattern.compile("lambda\\$(.+)\\$\\d+");
    // The test class whose runners are being created, bound while the test framework creates them
    private static final ScopedValue<Class<?>> SUITE = ScopedValue.newInstance();
    private static final Supplier<Optional<Writer>> OUTPUT = Suppliers.memoize(V2DeclineRecorder::openOutput);
    private static final JsonCodec<RunnerLine> RUNNER_CODEC = jsonCodec(RunnerLine.class);
    private static final JsonCodec<StatementLine> STATEMENT_CODEC = jsonCodec(StatementLine.class);
    private static final JsonCodec<TaskLine> TASK_CODEC = jsonCodec(TaskLine.class);

    public enum Mode
    {
        RECORD,
        FAIL,
    }

    private final Mode mode;
    private final String runnerId = randomUUID().toString();
    private final Supplier<String> defaultRetryPolicy;
    // In fail mode, the task spans that may still decline, by query id, until the statement is checked
    private final Map<String, Queue<ReadableSpan>> uncheckedTasks = new ConcurrentHashMap<>();

    public static Optional<Mode> mode()
    {
        String value = getenv("TESTS_V2_DECLINES");
        if (value == null || value.isEmpty()) {
            return Optional.empty();
        }
        return switch (value) {
            case "record" -> Optional.of(Mode.RECORD);
            case "fail" -> Optional.of(Mode.FAIL);
            default -> throw new IllegalArgumentException("TESTS_V2_DECLINES must be record or fail: " + value);
        };
    }

    /**
     * Enables V2 on every server unless the test already configured it.
     */
    public static Map<String, String> enableV2(Map<String, String> extraProperties, Map<String, String> coordinatorProperties)
    {
        if (extraProperties.containsKey(V2_EXECUTION_ENABLED) || coordinatorProperties.containsKey(V2_EXECUTION_ENABLED)) {
            return extraProperties;
        }
        return ImmutableMap.<String, String>builder()
                .putAll(extraProperties)
                .put(V2_EXECUTION_ENABLED, "true")
                .buildOrThrow();
    }

    /**
     * Runs the action that creates a test class's runners, so they record that class as their
     * suite even when a base class builds them.
     */
    public static <T, X extends Throwable> T callForSuite(Class<?> suite, ScopedValue.CallableOp<T, X> action)
            throws X
    {
        requireNonNull(suite, "suite is null");
        if (mode().isEmpty()) {
            return action.call();
        }
        return ScopedValue.where(SUITE, suite).call(action);
    }

    /**
     * @param defaultRetryPolicy the coordinator's retry policy, used when the session sets none
     */
    public V2DeclineRecorder(Mode mode, Supplier<String> defaultRetryPolicy)
    {
        this.mode = requireNonNull(mode, "mode is null");
        this.defaultRetryPolicy = Suppliers.memoize(defaultRetryPolicy::get);
        // The test framework names the test class it sets up; other runners are named from the stack
        String suite = SUITE.isBound()
                ? SUITE.get().getName()
                : builderFrame(stack()).map(StackFrame::getClassName).orElse("<unknown>");
        write(RUNNER_CODEC.toJson(new RunnerLine("runner", System.currentTimeMillis(), runnerId, suite)));
    }

    public <T> ResultWithQueryId<T> execute(Session session, String sql, Supplier<ResultWithQueryId<T>> execution)
    {
        Optional<StackFrame> caller = Optional.empty();
        String retryPolicy = "<unknown>";
        try {
            caller = testFrame(stack());
            retryPolicy = Optional.ofNullable(session.getSystemProperties().get(RETRY_POLICY))
                    .map(policy -> policy.toUpperCase(ENGLISH))
                    .orElseGet(defaultRetryPolicy);
        }
        catch (RuntimeException e) {
            log.warn(e, "Failed to describe statement for V2 decline recording");
        }

        ResultWithQueryId<T> result;
        try {
            result = execution.get();
        }
        catch (QueryFailedException e) {
            uncheckedTasks.remove(e.getQueryId().toString());
            recordStatement(caller, Optional.of(e.getQueryId()), "FAILED", retryPolicy, sql, Optional.of(e));
            throw e;
        }
        catch (RuntimeException | Error e) {
            recordStatement(caller, Optional.empty(), "ERROR", retryPolicy, sql, Optional.of(e));
            throw e;
        }
        recordStatement(caller, Optional.of(result.getQueryId()), "FINISHED", retryPolicy, sql, Optional.empty());
        if (mode == Mode.FAIL) {
            checkNoDeclines(result.getQueryId());
        }
        return result;
    }

    private void recordStatement(Optional<StackFrame> caller, Optional<QueryId> queryId, String state, String retryPolicy, String sql, Optional<Throwable> failure)
    {
        try {
            write(STATEMENT_CODEC.toJson(new StatementLine(
                    "statement",
                    System.currentTimeMillis(),
                    runnerId,
                    caller.map(StackFrame::getClassName),
                    caller.map(StackFrame::getMethodName).map(V2DeclineRecorder::enclosingMethod),
                    queryId.map(QueryId::toString),
                    state,
                    retryPolicy,
                    failure.map(V2DeclineRecorder::firstLine),
                    truncate(sql.replaceAll("\\s+", " ").strip(), MAX_SQL_LENGTH))));
        }
        catch (RuntimeException e) {
            log.warn(e, "Failed to record statement for V2 declines");
        }
    }

    private void checkNoDeclines(QueryId queryId)
    {
        Queue<ReadableSpan> tasks = uncheckedTasks.remove(queryId.toString());
        if (tasks == null) {
            return;
        }
        List<String> declines = tasks.stream()
                .flatMap(task -> Optional.ofNullable(task.getAttribute(EXECUTION_FALLBACK))
                        .map(reason -> task.getAttribute(TASK_ID) + ": " + reason)
                        .stream())
                .sorted()
                .collect(toImmutableList());
        if (!declines.isEmpty()) {
            throw new AssertionError("V2 declined %s task(s) of query %s: %s".formatted(declines.size(), queryId, declines));
        }
    }

    @Override
    public void onStart(Context parentContext, ReadWriteSpan span)
    {
        try {
            String queryId = span.getAttribute(QUERY_ID);
            if (mode == Mode.FAIL && span.getName().equals(TASK_SPAN) && queryId != null) {
                // Add under the map's lock, so a span never lands in a queue that onEnd just dropped
                uncheckedTasks.compute(queryId, (_, tasks) -> {
                    Queue<ReadableSpan> queue = tasks == null ? new ConcurrentLinkedQueue<>() : tasks;
                    queue.add(span);
                    return queue;
                });
            }
        }
        catch (RuntimeException e) {
            log.warn(e, "Failed to track task span for V2 declines");
        }
    }

    @Override
    public boolean isStartRequired()
    {
        return mode == Mode.FAIL;
    }

    @Override
    public void onEnd(ReadableSpan span)
    {
        if (!span.getName().equals(TASK_SPAN)) {
            return;
        }
        try {
            String fallback = span.getAttribute(EXECUTION_FALLBACK);
            String queryId = span.getAttribute(QUERY_ID);
            if (fallback == null && queryId != null) {
                // Only a decline can fail the statement, so stop retaining the span, and the query once
                // no span is left. A query that is never checked, because it failed without a query id
                // or ran outside execute, then keeps only its declined spans.
                uncheckedTasks.computeIfPresent(queryId, (_, tasks) -> {
                    tasks.remove(span);
                    return tasks.isEmpty() ? null : tasks;
                });
            }
            write(TASK_CODEC.toJson(new TaskLine(
                    "task",
                    System.currentTimeMillis(),
                    runnerId,
                    Optional.ofNullable(queryId),
                    Optional.ofNullable(span.getAttribute(TASK_ID)),
                    Optional.ofNullable(span.getAttribute(EXECUTION_ENGINE)),
                    Optional.ofNullable(fallback))));
        }
        catch (RuntimeException e) {
            log.warn(e, "Failed to record task span for V2 declines");
        }
    }

    @Override
    public boolean isEndRequired()
    {
        return true;
    }

    private static ImmutableList<StackFrame> stack()
    {
        return StackWalker.getInstance().walk(frames -> frames.collect(toImmutableList()));
    }

    /**
     * The frame that builds a runner outside the test framework's setup: usually a test class's
     * createQueryRunner, else the test frame. It names the class that declares the method, which
     * may be a base class of the test.
     */
    private static Optional<StackFrame> builderFrame(ImmutableList<StackFrame> frames)
    {
        return frames.reverse().stream()
                .filter(frame -> frame.getMethodName().equals("createQueryRunner"))
                .findFirst()
                .or(() -> testFrame(frames));
    }

    /**
     * The outermost frame below the test framework, which is the test method, a setup method,
     * or the code a test submitted to an executor.
     */
    private static Optional<StackFrame> testFrame(ImmutableList<StackFrame> frames)
    {
        return frames.reverse().stream()
                .filter(frame -> RUNNER_PACKAGES.stream().noneMatch(frame.getClassName()::startsWith))
                .findFirst();
    }

    private static String enclosingMethod(String method)
    {
        Matcher matcher = LAMBDA_METHOD.matcher(method);
        if (matcher.matches()) {
            return matcher.group(1);
        }
        return method;
    }

    private static String firstLine(Throwable failure)
    {
        String message = requireNonNullElse(failure.getMessage(), failure.getClass().getName());
        return truncate(message.lines().findFirst().orElse("").strip(), MAX_MESSAGE_LENGTH);
    }

    private static String truncate(String value, int maxLength)
    {
        if (value.length() <= maxLength) {
            return value;
        }
        return value.substring(0, maxLength) + "...";
    }

    private static Optional<Writer> openOutput()
    {
        Path directory = Path.of(requireNonNullElse(getenv("TESTS_V2_DECLINES_DIR"), "target/v2-declines"));
        Path file = directory.resolve("declines-%s-%s.jsonl".formatted(ProcessHandle.current().pid(), System.currentTimeMillis()));
        try {
            Files.createDirectories(directory);
            log.info("Recording V2 declines to %s", file.toAbsolutePath());
            return Optional.of(Files.newBufferedWriter(file, UTF_8, CREATE_NEW, WRITE));
        }
        catch (IOException | RuntimeException e) {
            log.warn(e, "Failed to open %s, V2 declines are not recorded", file);
            return Optional.empty();
        }
    }

    private static void write(String line)
    {
        Optional<Writer> output = OUTPUT.get();
        if (output.isEmpty()) {
            return;
        }
        Writer writer = output.get();
        // Flush each line so a killed fork keeps what it recorded
        synchronized (writer) {
            try {
                writer.write(line);
                writer.write('\n');
                writer.flush();
            }
            catch (IOException e) {
                log.warn(e, "Failed to record V2 declines");
            }
        }
    }

    // One line each for a runner, a statement and a task span. The kind names the line.
    // Public, because Jackson serializes them through method handles.
    public record RunnerLine(String kind, long time, String runner, String suite) {}

    public record StatementLine(
            String kind,
            long time,
            String runner,
            Optional<String> testClass,
            Optional<String> testMethod,
            Optional<String> queryId,
            String state,
            String retryPolicy,
            Optional<String> error,
            String sql) {}

    public record TaskLine(String kind, long time, String runner, Optional<String> queryId, Optional<String> taskId, Optional<String> engine, Optional<String> fallback) {}
}
