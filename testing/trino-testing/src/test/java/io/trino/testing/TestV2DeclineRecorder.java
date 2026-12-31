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

import com.google.common.collect.ImmutableMap;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.trino.spi.QueryId;
import io.trino.testing.V2DeclineRecorder.Mode;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.function.Consumer;

import static io.trino.testing.TestingSession.testSession;
import static io.trino.tracing.TrinoAttributes.EXECUTION_ENGINE;
import static io.trino.tracing.TrinoAttributes.EXECUTION_FALLBACK;
import static io.trino.tracing.TrinoAttributes.QUERY_ID;
import static io.trino.tracing.TrinoAttributes.TASK_ID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestV2DeclineRecorder
{
    private static final String ENABLED = "experimental.v2-execution-enabled";

    @Test
    public void testEnableV2()
    {
        Map<String, String> other = ImmutableMap.of("task.concurrency", "4");
        assertThat(V2DeclineRecorder.enableV2(other, ImmutableMap.of()))
                .containsExactlyInAnyOrderEntriesOf(ImmutableMap.of("task.concurrency", "4", ENABLED, "true"));
        // The test's own setting wins, for every server or for the coordinator alone
        assertThat(V2DeclineRecorder.enableV2(ImmutableMap.of(ENABLED, "false"), ImmutableMap.of())).containsExactlyEntriesOf(ImmutableMap.of(ENABLED, "false"));
        assertThat(V2DeclineRecorder.enableV2(other, ImmutableMap.of(ENABLED, "false"))).isEqualTo(other);
    }

    @Test
    public void testFailOnDecline()
    {
        assertThatThrownBy(() -> execute(tracer -> {
            startTask(tracer, "accepted").setAttribute(EXECUTION_ENGINE, "v2").end();
            startTask(tracer, "declined").setAttribute(EXECUTION_ENGINE, "stock").setAttribute(EXECUTION_FALLBACK, "Unsupported node").end();
        }))
                .isInstanceOf(AssertionError.class)
                .hasMessage("V2 declined 1 task(s) of query query: [declined: Unsupported node]");

        // A task still running when the statement returns has already received its plan
        assertThatThrownBy(() -> execute(tracer -> startTask(tracer, "running").setAttribute(EXECUTION_FALLBACK, "Unsupported node")))
                .hasMessageContaining("[running: Unsupported node]");
    }

    @Test
    public void testNoDecline()
    {
        assertThatCode(() -> execute(tracer -> {
            startTask(tracer, "accepted").setAttribute(EXECUTION_ENGINE, "v2").end();
            startTask(tracer, "running").setAttribute(EXECUTION_ENGINE, "v2");
            startTask(tracer, "unplanned");
        })).doesNotThrowAnyException();
    }

    // Runs a statement whose tasks trace these spans, with the recorder failing declines
    private static void execute(Consumer<Tracer> tasks)
    {
        var recorder = new V2DeclineRecorder(Mode.FAIL, () -> "NONE");
        try (var provider = SdkTracerProvider.builder().addSpanProcessor(recorder).build()) {
            recorder.execute(testSession(), "SELECT 1", () -> {
                tasks.accept(provider.get("test"));
                return new ResultWithQueryId<>(new QueryId("query"), "result");
            });
        }
    }

    private static Span startTask(Tracer tracer, String taskId)
    {
        return tracer.spanBuilder("task")
                .setAttribute(QUERY_ID, "query")
                .setAttribute(TASK_ID, taskId)
                .startSpan();
    }
}
