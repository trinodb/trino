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
package io.trino.server;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.inject.Key;
import com.google.inject.TypeLiteral;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.Request;
import io.airlift.http.client.StatusResponseHandler.StatusResponse;
import io.airlift.json.JsonCodec;
import io.opentelemetry.api.trace.Span;
import io.trino.Session;
import io.trino.cost.StatsAndCosts;
import io.trino.execution.SqlTask;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.OutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.operator.ForExchange;
import io.trino.operator.RetryPolicy;
import io.trino.operator.RuntimeConstraintRequest;
import io.trino.operator.TaskRuntimeConstraintManager;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.spi.QueryId;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintProtocol;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshot;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintUpdateBatch;
import io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilterBuilder;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Random;

import static com.google.common.net.HttpHeaders.CONTENT_TYPE;
import static com.google.common.net.MediaType.JSON_UTF_8;
import static io.airlift.http.client.HttpStatus.OK;
import static io.airlift.http.client.HttpStatus.PRECONDITION_FAILED;
import static io.airlift.http.client.HttpUriBuilder.uriBuilderFrom;
import static io.airlift.http.client.Request.Builder.prepareGet;
import static io.airlift.http.client.Request.Builder.preparePost;
import static io.airlift.http.client.StaticBodyGenerator.createStaticBodyGenerator;
import static io.airlift.http.client.StatusResponseHandler.createStatusResponseHandler;
import static io.trino.SystemSessionProperties.ENABLE_BLOOM_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.LEGACY_DYNAMIC_FILTERING;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.server.InternalHeaders.TRINO_NODE_INSTANCE_ID_HEADER;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.FINAL;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
final class TestTaskResource
{
    private TestingTrinoServer server;
    private HttpClient httpClient;

    @BeforeAll
    void setup()
    {
        server = TestingTrinoServer.create();
        // internal client, authenticated for the internal-only task resource
        httpClient = server.getInstance(Key.get(HttpClient.class, ForExchange.class));
    }

    @AfterAll
    void tearDown()
            throws Exception
    {
        server.close();
        server = null;
        httpClient = null;
    }

    @Test
    void testRequestToDifferentNodeInstance()
    {
        TaskId taskId = new TaskId(new StageId("different_node_instance", 0), 0, 0);

        StatusResponse response = getTaskStatus(taskId, Optional.of("other-" + server.getCurrentNode().getInstanceId()));
        assertThat(response.getStatusCode()).isEqualTo(PRECONDITION_FAILED.code());
        // the caller learns the current instance, so it can redirect a task which never reached the previous one
        assertThat(response.getHeader(TRINO_NODE_INSTANCE_ID_HEADER)).contains(server.getCurrentNode().getInstanceId());
        // the task must not be created on demand
        assertThat(server.getTaskManager().getAllTasks())
                .extracting(SqlTask::getTaskId)
                .doesNotContain(taskId);
    }

    @Test
    void testRequestToSameNodeInstance()
    {
        TaskId taskId = new TaskId(new StageId("same_node_instance", 0), 0, 0);

        assertThat(getTaskStatus(taskId, Optional.of(server.getCurrentNode().getInstanceId())).getStatusCode())
                .isEqualTo(OK.code());
        assertThat(server.getTaskManager().getAllTasks())
                .extracting(SqlTask::getTaskId)
                .contains(taskId);
    }

    @Test
    void testRequestWithoutNodeInstance()
    {
        TaskId taskId = new TaskId(new StageId("no_node_instance", 0), 0, 0);

        assertThat(getTaskStatus(taskId, Optional.empty()).getStatusCode())
                .isEqualTo(OK.code());
        assertThat(server.getTaskManager().getAllTasks())
                .extracting(SqlTask::getTaskId)
                .contains(taskId);
    }

    @Test
    void testResultsRequestToDifferentNodeInstance()
    {
        TaskId taskId = new TaskId(new StageId("results_different_node_instance", 0), 0, 0);

        assertThat(get(taskId, "results/0/0", Optional.of("other-" + server.getCurrentNode().getInstanceId())).getStatusCode())
                .isEqualTo(PRECONDITION_FAILED.code());
        // the task must not be created on demand
        assertThat(server.getTaskManager().getAllTasks())
                .extracting(SqlTask::getTaskId)
                .doesNotContain(taskId);
    }

    @Test
    void testTaskUpdateWithFullBloomFilter()
            throws Exception
    {
        // a probe side producer whose partitioned output binds the Bloom filter of the join it feeds
        QueryId queryId = new QueryId("full_bloom_filter");
        TaskId taskId = new TaskId(new StageId(queryId, 1), 0, 0);
        Session session = testSessionBuilder()
                .setQueryId(queryId)
                .setSystemProperty(ENABLE_BLOOM_DYNAMIC_FILTERING, "true")
                .setSystemProperty(LEGACY_DYNAMIC_FILTERING, "false")
                .build();
        Symbol key = new Symbol(BIGINT, "key");
        PlanFragment fragment = new PlanFragment(
                new PlanFragmentId("1"),
                new RemoteSourceNode(new PlanNodeId("source"), new PlanFragmentId("2"), ImmutableList.of(key), Optional.empty(), REPARTITION, RetryPolicy.NONE),
                ImmutableSet.of(key),
                FIXED_HASH_DISTRIBUTION,
                OptionalInt.empty(),
                ImmutableList.of(),
                new PartitioningScheme(Partitioning.create(FIXED_HASH_DISTRIBUTION, ImmutableList.of(key)), ImmutableList.of(key))
                        .withBucketToPartition(Optional.of(new int[] {0, 1})),
                OptionalInt.empty(),
                StatsAndCosts.empty(),
                ImmutableList.of(),
                ImmutableMap.of());
        OutputBuffers outputBuffers = PipelinedOutputBuffers.createInitial(PARTITIONED)
                .withBuffer(new OutputBufferId(0), 0)
                .withBuffer(new OutputBufferId(1), 1)
                .withNoMoreBufferIds();
        RuntimeConstraintRequest request = RuntimeConstraintRequest.bloomFilter(new PlanNodeId("join"), ImmutableList.of(0));
        JsonCodec<TaskUpdateRequest> codec = server.getInstance(Key.get(new TypeLiteral<JsonCodec<TaskUpdateRequest>>() {}));

        try {
            assertThat(updateTask(taskId, codec.toJsonBytes(taskUpdateRequest(session, Optional.of(fragment), outputBuffers, ImmutableList.of(request), Optional.empty()))).getStatusCode())
                    .isEqualTo(OK.code());
            TaskRuntimeConstraintManager manager = server.getTaskManager().getQueryContext(queryId).getTaskContextByTaskId(taskId).getRuntimeConstraintManager();
            RuntimeConstraintId constraintId = request.constraintId();
            // the output subscribes to the filter while the task wires its runtime constraints
            long deadline = System.nanoTime() + SECONDS.toNanos(10);
            while (manager.getSnapshot(constraintId).isEmpty()) {
                assertThat(System.nanoTime()).isLessThan(deadline);
                Thread.sleep(10);
            }

            // the largest filter of two partitions: two full slabs, which the coordinator sends in one update
            PartitionedBloomPayload filter = (PartitionedBloomPayload) fullBloomFilter(0).union(fullBloomFilter(1));
            assertThat(filter.partitions()).allSatisfy(partition -> assertThat(partition.slabSizeInBytes()).isEqualTo(SplitBlockBloomFilterBuilder.MAX_SLAB_BYTES));
            RuntimeConstraintUpdateBatch updates = new RuntimeConstraintUpdateBatch(
                    RuntimeConstraintProtocol.CURRENT_FORMAT_VERSION,
                    1,
                    manager.getGeneration(),
                    ImmutableList.of(RuntimeConstraintSnapshot.finalSnapshot(constraintId, manager.getGeneration(), 1, filter)));
            byte[] update = codec.toJsonBytes(taskUpdateRequest(session, Optional.empty(), outputBuffers, ImmutableList.of(), Optional.of(updates)));
            assertThat(update.length).isGreaterThan(21_000_000);

            assertThat(updateTask(taskId, update).getStatusCode()).isEqualTo(OK.code());
            // the worker took the whole filter, rather than disabling it
            assertThat(manager.getSnapshot(constraintId)).hasValueSatisfying(snapshot -> {
                assertThat(snapshot.state()).isEqualTo(FINAL);
                assertThat(snapshot.payload()).contains(filter);
            });
        }
        finally {
            server.getTaskManager().cancelTask(taskId);
        }
    }

    private static TaskUpdateRequest taskUpdateRequest(
            Session session,
            Optional<PlanFragment> fragment,
            OutputBuffers outputBuffers,
            List<RuntimeConstraintRequest> wiringRequests,
            Optional<RuntimeConstraintUpdateBatch> updates)
    {
        return new TaskUpdateRequest(
                session.toSessionRepresentation(),
                ImmutableMap.of(),
                Span.getInvalid(),
                fragment,
                ImmutableMap.of(),
                ImmutableList.of(),
                outputBuffers,
                ImmutableMap.of(),
                Optional.empty(),
                false,
                wiringRequests,
                updates,
                0);
    }

    private static PartitionedBloomPayload fullBloomFilter(int partition)
    {
        SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(SplitBlockBloomFilterBuilder.MAX_SLAB_BYTES);
        Random random = new Random(partition);
        long[] hashes = new long[SplitBlockBloomFilterBuilder.MAX_SLAB_BYTES / 8];
        // MAX_SLAB_BYTES / 2 keys, enough for the filter to keep its full slab
        for (int batch = 0; batch < 4; batch++) {
            for (int i = 0; i < hashes.length; i++) {
                hashes[i] = random.nextLong();
            }
            builder.insert(hashes, hashes.length);
        }
        return builder.build(partition, 2, ImmutableList.of(BIGINT));
    }

    private StatusResponse updateTask(TaskId taskId, byte[] taskUpdateRequest)
    {
        Request request = preparePost()
                .setUri(uriBuilderFrom(server.getBaseUrl()).appendPath("/v1/task").appendPath(taskId.toString()).build())
                .setHeader(CONTENT_TYPE, JSON_UTF_8.toString())
                .setBodyGenerator(createStaticBodyGenerator(taskUpdateRequest))
                .build();
        return httpClient.execute(request, createStatusResponseHandler());
    }

    private StatusResponse getTaskStatus(TaskId taskId, Optional<String> nodeInstanceId)
    {
        return get(taskId, "status", nodeInstanceId);
    }

    private StatusResponse get(TaskId taskId, String path, Optional<String> nodeInstanceId)
    {
        Request.Builder request = prepareGet()
                .setUri(uriBuilderFrom(server.getBaseUrl()).appendPath("/v1/task").appendPath(taskId.toString()).appendPath(path).build());
        nodeInstanceId.ifPresent(instanceId -> request.setHeader(TRINO_NODE_INSTANCE_ID_HEADER, instanceId));
        return httpClient.execute(request.build(), createStatusResponseHandler());
    }
}
