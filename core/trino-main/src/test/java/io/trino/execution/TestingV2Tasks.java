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

import com.google.inject.Key;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.trino.Session;
import io.trino.client.ClientCapabilities;
import io.trino.execution.v2.V2SessionProperties;
import io.trino.memory.LocalMemoryManager;
import io.trino.memory.MemoryPool;
import io.trino.metadata.SessionPropertyManager;
import io.trino.spi.QueryId;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.testing.StandaloneQueryRunner;

import java.util.List;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.plugin.tpch.TpchMetadata.TINY_SCHEMA_NAME;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.tracing.TrinoAttributes.QUERY_ID;
import static java.util.Arrays.stream;
import static org.assertj.core.api.Assertions.assertThat;

public final class TestingV2Tasks
{
    // Like SessionTestUtils.TEST_SESSION, for planning V2 tasks without a V2-enabled server
    public static final Session TEST_SESSION = testSessionBuilder(v2SessionPropertyManager())
            .setCatalog("tpch")
            .setSchema(TINY_SCHEMA_NAME)
            .setClientCapabilities(stream(ClientCapabilities.values())
                    .map(ClientCapabilities::toString)
                    .collect(toImmutableSet()))
            .build();

    private TestingV2Tasks() {}

    // Stock and V2 system session properties, for sessions built without a V2-enabled server
    public static SessionPropertyManager v2SessionPropertyManager()
    {
        SessionPropertyManager sessionPropertyManager = new SessionPropertyManager();
        sessionPropertyManager.addSystemSessionProperties(new V2SessionProperties().getSessionProperties());
        return sessionPropertyManager;
    }

    public static List<SpanData> spans(StandaloneQueryRunner runner, MaterializedResultWithPlan query, String name)
    {
        return spans(runner, query.queryId(), name);
    }

    public static List<SpanData> spans(StandaloneQueryRunner runner, QueryId queryId, String name)
    {
        return runner.getSpans().stream()
                .filter(span -> span.getName().equals(name))
                .filter(span -> queryId.toString().equals(span.getAttributes().get(QUERY_ID)))
                .collect(toImmutableList());
    }

    public static List<TaskInfo> assertCompleted(StandaloneQueryRunner runner, QueryId queryId)
    {
        List<TaskInfo> tasks = assertTerminated(runner, queryId);
        StageId outputStageId = runner.getCoordinator().getQueryManager().getFullQueryInfo(queryId).getStages().orElseThrow().getOutputStageId();
        assertThat(tasks).allSatisfy(task -> {
            TaskId taskId = task.taskStatus().taskId();
            // The coordinator cancels the remaining stages when the query finishes, so a child task whose final status has not arrived yet ends canceled
            if (taskId.stageId().equals(outputStageId)) {
                assertThat(task.taskStatus().state()).as("Task %s", taskId).isEqualTo(TaskState.FINISHED);
            }
            else {
                assertThat(task.taskStatus().state()).as("Task %s", taskId).isIn(TaskState.FINISHED, TaskState.CANCELED);
            }
            assertThat(task.taskStatus().failures()).as("Task %s failures", taskId).isEmpty();
            if (task.taskStatus().state() == TaskState.FINISHED) {
                assertThat(task.stats().completedDrivers()).isEqualTo(task.stats().totalDrivers());
            }
        });
        return tasks;
    }

    static List<TaskInfo> assertTerminated(StandaloneQueryRunner runner, QueryId queryId)
    {
        MemoryPool pool = runner.getCoordinator().getInstance(Key.get(LocalMemoryManager.class)).getMemoryPool();
        QueryManager manager = runner.getCoordinator().getQueryManager();
        assertEventually(() -> {
            assertThat(manager.getFullQueryInfo(queryId).isFinalQueryInfo()).isTrue();
            assertThat(pool.getReservedBytes()).isZero();
            assertThat(pool.getReservedRevocableBytes()).isZero();
        });

        // Worker task info expires quickly and can include unrelated queries.
        List<TaskInfo> tasks = StagesInfo.getAllStages(manager.getFullQueryInfo(queryId).getStages()).stream()
                .flatMap(stage -> stage.tasks().stream())
                .collect(toImmutableList());
        assertThat(tasks).isNotEmpty().allSatisfy(task ->
                assertThat(task.taskStatus().state().isDone()).as("Task %s", task.taskStatus().taskId()).isTrue());
        return tasks;
    }
}
