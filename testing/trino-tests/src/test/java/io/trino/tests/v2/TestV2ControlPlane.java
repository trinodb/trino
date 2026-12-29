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
import com.google.inject.Key;
import io.airlift.http.client.HeaderName;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.Request;
import io.airlift.http.client.StatusResponseHandler.StatusResponse;
import io.airlift.node.NodeInfo;
import io.airlift.units.DataSize;
import io.opentelemetry.api.trace.Span;
import io.trino.Session;
import io.trino.execution.QueryInfo;
import io.trino.execution.QueryState;
import io.trino.execution.SplitAssignment;
import io.trino.execution.StageId;
import io.trino.execution.StageInfo;
import io.trino.execution.StagesInfo;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
import io.trino.execution.TaskState;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.v2.control.ControlMessages.CommandRejected;
import io.trino.execution.v2.control.ControlMessages.CreateTaskCommand;
import io.trino.execution.v2.control.ControlMessages.EndKind;
import io.trino.execution.v2.control.ControlMessages.EndTaskCommand;
import io.trino.execution.v2.control.ControlMessages.ReleaseTaskCommand;
import io.trino.execution.v2.control.ControlMessages.TaskFiltersMessage;
import io.trino.execution.v2.control.ControlMessages.TaskStatusMessage;
import io.trino.execution.v2.control.ControlMessages.UpdateTaskCommand;
import io.trino.execution.v2.control.ControlledTaskHost;
import io.trino.execution.v2.control.ForV2ControlPlane;
import io.trino.execution.v2.control.HttpWorkerChannel;
import io.trino.execution.v2.control.V2ControlPlane;
import io.trino.execution.v2.control.V2WorkerTaskHost;
import io.trino.execution.v2.control.WorkerChannels;
import io.trino.execution.v2.control.WorkerControlService;
import io.trino.execution.v2.control.WorkerControlService.LocalEvents;
import io.trino.execution.v2.control.WorkerControlService.LocalStream;
import io.trino.server.BasicQueryInfo;
import io.trino.server.TaskUpdateRequest;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.spi.QueryId;
import io.trino.spi.SplitWeight;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedResult;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.tests.tpch.TpchQueryRunner;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.stream.LongStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.http.client.HeaderNames.CONTENT_TYPE;
import static io.airlift.http.client.HttpUriBuilder.uriBuilderFrom;
import static io.airlift.http.client.Request.Builder.fromRequest;
import static io.airlift.http.client.Request.Builder.preparePost;
import static io.airlift.http.client.StaticBodyGenerator.createStaticBodyGenerator;
import static io.airlift.http.client.StatusResponseHandler.createStatusResponseHandler;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.execution.v2.V2SessionProperties.V2_CONTROL_PLANE_ENABLED;
import static io.trino.execution.v2.V2SessionProperties.V2_CONTROL_PLANE_STRICT;
import static io.trino.execution.v2.control.V2ControlResource.CONTROL_STREAM_TYPE;
import static io.trino.execution.v2.control.V2ControlResource.COORDINATOR_ID_HEADER;
import static io.trino.execution.v2.control.V2ControlResource.COORDINATOR_INSTANCE_HEADER;
import static io.trino.execution.v2.control.V2ControlResource.GENERATION_HEADER;
import static io.trino.execution.v2.control.V2ControlResource.MISDIRECTED_REQUEST;
import static io.trino.execution.v2.control.V2ControlResource.VERSION_HEADER;
import static io.trino.execution.v2.control.V2ControlResource.WORKER_INSTANCE_HEADER;
import static io.trino.execution.v2.control.V2ControlResource.WORKER_NODE_HEADER;
import static io.trino.testing.QueryAssertions.assertEqualsIgnoreOrder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.lang.Math.toIntExact;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.Executors.newSingleThreadExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

@Execution(SAME_THREAD)
public class TestV2ControlPlane
        extends AbstractTestQueryFramework
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return TpchQueryRunner.builder()
                .setWorkerCount(2)
                // the control plane does not place tasks by connector partitioning yet
                .withConnectorProperties(ImmutableMap.of("tpch.splits-per-node", "4", "tpch.partitioning-enabled", "false"))
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                .build();
    }

    @Test
    @Timeout(120)
    public void testResultsMatchDefaultScheduler()
    {
        assertParity("SELECT * FROM nation");
        assertParity("SELECT orderkey, totalprice FROM orders WHERE orderstatus = 'F' AND totalprice > 100000");
        assertParity("SELECT count(*), sum(quantity), min(shipdate) FROM lineitem");
        assertParity("SELECT orderstatus, orderpriority, count(*), sum(totalprice) FROM orders GROUP BY orderstatus, orderpriority");
        assertParity("SELECT DISTINCT returnflag, linestatus FROM lineitem");
        assertParity(joinSession("PARTITIONED"), "SELECT c.mktsegment, count(*), sum(o.totalprice) FROM orders o JOIN customer c ON o.custkey = c.custkey GROUP BY c.mktsegment");
        assertParity(joinSession("BROADCAST"), "SELECT n.name, count(*) FROM customer c JOIN nation n ON c.nationkey = n.nationkey GROUP BY n.name");
        assertParity("SELECT count(*) FROM lineitem WHERE orderkey IN (SELECT orderkey FROM orders WHERE totalprice > 300000)");
        assertParity("SELECT nationkey FROM nation UNION ALL SELECT regionkey FROM region");
        // one stage scans both tables, one table after the other
        assertParity("SELECT count(*), sum(orderkey) FROM (SELECT orderkey FROM orders UNION ALL SELECT orderkey FROM lineitem)");
        assertOrderedParity("SELECT orderkey, totalprice FROM orders ORDER BY totalprice DESC, orderkey LIMIT 20");
        assertOrderedParity("SELECT orderkey, custkey FROM orders ORDER BY orderkey");
        assertParity("SELECT count(*) FROM (SELECT * FROM lineitem LIMIT 100)");
    }

    @Test
    @Timeout(60)
    public void testPlacesTasksOnEveryNodeAndReadsResultsLocally()
    {
        MaterializedResultWithPlan result = executeOnControlPlane(getSession(), "SELECT orderstatus, count(*) FROM orders GROUP BY orderstatus ORDER BY orderstatus");
        QueryInfo queryInfo = finalQueryInfo(result.queryId());
        Set<String> nodes = allTasks(queryInfo).stream()
                .map(task -> task.taskStatus().nodeId())
                .collect(toImmutableSet());
        assertThat(nodes).hasSize(3);
        // the worker runs controlled tasks without the task objects of the default scheduler
        for (TestingTrinoServer server : getDistributedQueryRunner().getServers()) {
            assertThat(server.getTaskManager().getAllTasks()).noneMatch(task -> task.getTaskId().queryId().equals(result.queryId()));
            assertThat(server.getTaskManager().getAllV2Tasks()).anyMatch(task -> task.getTaskId().queryId().equals(result.queryId()));
        }

        StageInfo root = queryInfo.getStages().orElseThrow().getOutputStage();
        String coordinatorNodeId = getDistributedQueryRunner().getCoordinator().getInstance(Key.get(NodeInfo.class)).getNodeId();
        assertThat(root.tasks()).allSatisfy(task -> assertThat(task.taskStatus().nodeId()).isEqualTo(coordinatorNodeId));
    }

    @Test
    @Timeout(60)
    public void testFinalStatistics()
    {
        @Language("SQL") String sql = "SELECT o.orderpriority, count(*) FROM orders o JOIN lineitem l ON o.orderkey = l.orderkey GROUP BY o.orderpriority";
        MaterializedResultWithPlan v2 = assertParity(sql);
        MaterializedResultWithPlan stock = getDistributedQueryRunner().executeWithPlan(getSession(), sql);
        QueryInfo v2Info = finalQueryInfo(v2.queryId());
        QueryInfo stockInfo = finalQueryInfo(stock.queryId());

        assertThat(v2Info.getState()).isEqualTo(QueryState.FINISHED);
        assertThat(allTasks(v2Info)).allSatisfy(task -> assertThat(task.taskStatus().state().isDone()).isTrue());
        assertThat(v2Info.getQueryStats().getPhysicalInputPositions()).isEqualTo(stockInfo.getQueryStats().getPhysicalInputPositions());
        assertThat(v2Info.getQueryStats().getOutputPositions())
                .describedAs("output positions, V2 output stage %s, default output stage %s", outputTasks(v2Info), outputTasks(stockInfo))
                .isEqualTo(stockInfo.getQueryStats().getOutputPositions());
        assertThat(v2Info.getQueryStats().getTotalCpuTime().toMillis()).isPositive();
        assertThat(v2Info.getQueryStats().getPeakUserMemoryReservation().toBytes()).isPositive();
    }

    @Test
    @Timeout(60)
    public void testDynamicFilter()
    {
        Session session = Session.builder(joinSession("BROADCAST"))
                .setSystemProperty(ENABLE_DYNAMIC_FILTERING, "true")
                .build();
        MaterializedResultWithPlan result = assertParity(session, "SELECT count(*) FROM lineitem l JOIN orders o ON l.orderkey = o.orderkey WHERE o.totalprice < 2000");
        QueryInfo queryInfo = finalQueryInfo(result.queryId());
        assertThat(queryInfo.getQueryStats().getDynamicFiltersStats().getDynamicFiltersCompleted()).isPositive();
    }

    @Test
    @Timeout(60)
    public void testFailure()
    {
        assertQueryFails(controlPlaneSession(), "SELECT 1 / (orderkey - orderkey) FROM orders", "Division by zero");
        assertNoTasksLeft();
    }

    @Test
    @Timeout(120)
    public void testCancellation()
            throws Exception
    {
        @Language("SQL") String sql = "SELECT count(*) FROM lineitem a CROSS JOIN lineitem b WHERE a.orderkey + b.orderkey < 0";
        DistributedQueryRunner runner = getDistributedQueryRunner();
        try (ExecutorService executor = newSingleThreadExecutor(daemonThreadsNamed("test-v2-control-plane-%s"))) {
            Future<?> query = executor.submit(() -> runner.execute(controlPlaneSession(), sql));
            QueryId queryId = waitForRunningQuery(sql);
            assertEventually(() -> assertThat(hostedTasks()).isNotEmpty());
            runner.getCoordinator().getQueryManager().cancelQuery(queryId);
            assertThat(query).failsWithin(Duration.ofSeconds(30));
        }
        assertNoTasksLeft();
    }

    @Test
    @Timeout(120)
    public void testControlStreamsReconnectDuringQueries()
            throws Exception
    {
        WorkerChannels channels = getDistributedQueryRunner().getCoordinator().getInstance(Key.get(WorkerChannels.class));
        // open the streams of every worker
        assertParity("SELECT count(*) FROM orders");
        List<HttpWorkerChannel> remoteChannels = ImmutableList.copyOf(channels.remoteChannels().values());
        assertThat(remoteChannels).hasSize(2);
        List<Long> generations = remoteChannels.stream().map(HttpWorkerChannel::generation).collect(toImmutableList());

        @Language("SQL") String sql = "SELECT o.orderstatus, count(*), sum(l.quantity) FROM orders o JOIN lineitem l ON o.orderkey = l.orderkey GROUP BY o.orderstatus";
        MaterializedResult expected = computeActual(sql);
        try (ExecutorService executor = newSingleThreadExecutor(daemonThreadsNamed("test-v2-control-plane-%s"))) {
            for (int i = 0; i < 3; i++) {
                Future<MaterializedResult> query = executor.submit(() -> computeActual(controlPlaneSession(), sql));
                while (!query.isDone()) {
                    remoteChannels.forEach(HttpWorkerChannel::breakStream);
                    // admission needs every session open at once, so let the streams reconnect between breaks
                    while (!query.isDone() && !remoteChannels.stream().allMatch(HttpWorkerChannel::isReady)) {
                        Thread.sleep(5);
                    }
                    Thread.sleep(20);
                }
                assertEqualsIgnoreOrder(query.get().getMaterializedRows(), expected.getMaterializedRows());
            }
        }
        for (int i = 0; i < remoteChannels.size(); i++) {
            assertThat(remoteChannels.get(i).generation()).isGreaterThan(generations.get(i));
        }

        // a rotated stream replaces the old one without losing a command
        remoteChannels.forEach(HttpWorkerChannel::rotate);
        assertParity(sql);
        assertNoTasksLeft();
    }

    @Test
    @Timeout(60)
    public void testWorkerFencesStaleAndMisaddressedStreams()
    {
        DistributedQueryRunner runner = getDistributedQueryRunner();
        assertParity("SELECT count(*) FROM orders");
        TestingTrinoServer coordinator = runner.getCoordinator();
        HttpClient httpClient = coordinator.getInstance(Key.get(HttpClient.class, ForV2ControlPlane.class));
        NodeInfo coordinatorNode = coordinator.getInstance(Key.get(NodeInfo.class));
        TestingTrinoServer worker = runner.getServers().stream()
                .filter(server -> !server.isCoordinator())
                .findFirst()
                .orElseThrow();
        WorkerControlService service = worker.getInstance(Key.get(WorkerControlService.class));
        long generation = service.generation(coordinatorNode.getNodeId());
        assertThat(generation).isPositive();

        URI uri = uriBuilderFrom(worker.getBaseUrl()).appendPath("/v2/control").build();
        // a stream older than the current one cannot take over the session
        StatusResponse stale = httpClient.execute(controlStream(uri, coordinatorNode, generation, Optional.empty()), createStatusResponseHandler());
        assertThat(stale.getStatusCode()).isEqualTo(409);
        // a stream addressed to another instance of the worker learns the current instance
        StatusResponse misaddressed = httpClient.execute(controlStream(uri, coordinatorNode, generation + 1, Optional.of("restarted")), createStatusResponseHandler());
        assertThat(misaddressed.getStatusCode()).isEqualTo(412);
        assertThat(misaddressed.getHeader(WORKER_INSTANCE_HEADER)).isEqualTo(service.instanceId());
        // a stream for a node that moved, whose old address this worker took, cannot take over the session
        Request misdirectedStream = fromRequest(controlStream(uri, coordinatorNode, generation + 1, Optional.empty()))
                .setHeader(HeaderName.of(WORKER_NODE_HEADER), "moved")
                .build();
        assertThat(httpClient.execute(misdirectedStream, createStatusResponseHandler()).getStatusCode()).isEqualTo(MISDIRECTED_REQUEST);
        assertThat(service.generation(coordinatorNode.getNodeId())).isEqualTo(generation);

        // the session keeps working
        assertParity("SELECT count(*) FROM orders");
    }

    @Test
    @Timeout(60)
    public void testWorkerAppliesEachTaskCommandOnce()
            throws Exception
    {
        MaterializedResultWithPlan result = assertParity("SELECT count(*) FROM orders");
        PlanFragment fragment = StagesInfo.getAllStages(finalQueryInfo(result.queryId()).getStages()).stream()
                .map(StageInfo::plan)
                .filter(plan -> !plan.getPartitionedSources().isEmpty())
                .findFirst()
                .orElseThrow();
        PlanNodeId scan = getOnlyElement(fragment.getPartitionedSources());
        TestingTrinoServer worker = getDistributedQueryRunner().getServers().stream()
                .filter(server -> !server.isCoordinator())
                .findFirst()
                .orElseThrow();
        WorkerControlService service = worker.getInstance(Key.get(WorkerControlService.class));
        BlockingQueue<CommandRejected> rejections = new LinkedBlockingQueue<>();
        LocalStream stream = service.openLocalStream("idempotency-test", "instance-1", 1, new LocalEvents()
        {
            @Override
            public void taskStatus(TaskStatusMessage status) {}

            @Override
            public void taskFilters(TaskFiltersMessage filters) {}

            @Override
            public void commandRejected(CommandRejected rejected)
            {
                rejections.add(rejected);
            }

            @Override
            public void closed() {}
        });

        QueryId queryId = QueryId.valueOf("idempotency_test");
        TaskId taskId = new TaskId(new StageId(queryId, 1), 0, 0);
        TaskUpdateRequest request = new TaskUpdateRequest(
                Session.builder(getSession()).setQueryId(queryId).build().toSessionRepresentation(),
                ImmutableMap.of(),
                Span.getInvalid(),
                Optional.of(fragment),
                ImmutableMap.of(),
                ImmutableList.of(),
                PipelinedOutputBuffers.createInitial(fragment.getOutputPartitioningScheme().getPartitioning().getHandle())
                        .withBuffer(new OutputBufferId(0), 0)
                        .withNoMoreBufferIds(),
                ImmutableMap.of(),
                Optional.empty(),
                false);
        CreateTaskCommand create = new CreateTaskCommand(taskId, 1, SplitWeight.standard().getRawValue(), request);
        UpdateTaskCommand noMoreSplits = new UpdateTaskCommand(taskId, 2, ImmutableList.of(new SplitAssignment(scan, ImmutableSet.of(), true)), Optional.empty(), ImmutableMap.of());

        // a reconnect sends the commands the coordinator does not know were applied again
        stream.submit(create);
        stream.submit(create);
        stream.submit(new UpdateTaskCommand(taskId, 3, ImmutableList.of(), Optional.empty(), ImmutableMap.of()));
        stream.submit(noMoreSplits);
        stream.submit(noMoreSplits);
        assertEventually(() -> assertThat(stream.welcome().inventory())
                .singleElement()
                .satisfies(task -> assertThat(task.appliedSequence()).isEqualTo(2)));
        // only the command that skipped one is rejected
        assertThat(rejections.poll(10, SECONDS)).extracting(CommandRejected::sequence).isEqualTo(3L);

        // an ended and released task is never created again
        stream.submit(new EndTaskCommand(taskId, 3, EndKind.ABORT, Optional.empty()));
        stream.submit(new ReleaseTaskCommand(taskId));
        assertEventually(() -> assertThat(stream.welcome().inventory()).isEmpty());
        stream.submit(create);
        assertThat(rejections.poll(10, SECONDS)).extracting(CommandRejected::reason).asString().endsWith("already ended");
        assertThat(stream.welcome().inventory()).isEmpty();
        assertEventually(() -> assertThat(worker.getTaskManager().getTaskInfo(taskId).taskStatus().state()).isEqualTo(TaskState.ABORTED));
        assertThat(rejections).isEmpty();
        stream.detach();
    }

    @Test
    @Timeout(120)
    public void testUploadWaitsForRoomInPayloadStore()
            throws Exception
    {
        // the fragment of the scan is too large for a frame, so the coordinator uploads it; keys with gaps between them stay a list rather than merging into a range
        @Language("SQL") String sql = LongStream.range(0, 5000)
                .mapToObj(i -> Long.toString(i * 3))
                .collect(joining(", ", "SELECT count(*) FROM orders WHERE orderkey IN (", ")"));
        long storeBytes = DataSize.of(4, MEGABYTE).toBytes();
        try (DistributedQueryRunner queryRunner = TpchQueryRunner.builder()
                .setWorkerCount(1)
                .withConnectorProperties(ImmutableMap.of("tpch.partitioning-enabled", "false"))
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                .addExtraProperty("experimental.v2-control-plane-max-stored-payload-size", DataSize.ofBytes(storeBytes).toString())
                .build();
                ExecutorService executor = newSingleThreadExecutor(daemonThreadsNamed("test-v2-control-plane-%s"))) {
            MaterializedResult expected = queryRunner.execute(sql);
            WorkerControlService service = queryRunner.getServers().stream()
                    .filter(server -> !server.isCoordinator())
                    .findFirst()
                    .orElseThrow()
                    .getInstance(Key.get(WorkerControlService.class));
            LocalEvents events = new LocalEvents()
            {
                @Override
                public void taskStatus(TaskStatusMessage status) {}

                @Override
                public void taskFilters(TaskFiltersMessage filters) {}

                @Override
                public void commandRejected(CommandRejected rejected) {}

                @Override
                public void closed() {}
            };
            // another coordinator fills the payload store of the worker
            service.openLocalStream("filling-coordinator", "instance-1", 1, events);
            assertThat(service.storePayload("filling-coordinator", "instance-1", "filler", new byte[toIntExact(storeBytes)])).isTrue();

            Future<MaterializedResult> query = executor.submit(() -> queryRunner.execute(controlPlaneSession(queryRunner.getDefaultSession()), sql));
            // the worker refuses the upload again and again while the store is full
            assertEventually(() -> assertThat(service.getRefusedPayloads().getTotalCount()).isGreaterThanOrEqualTo(3));
            // the other coordinator restarts, so the worker drops the payloads of its previous instance
            service.openLocalStream("filling-coordinator", "instance-2", 1, events).detach();

            assertEqualsIgnoreOrder(query.get(60, SECONDS).getMaterializedRows(), expected.getMaterializedRows());
            // every task ended, and its worker forgot it
            assertEventually(() -> {
                for (TestingTrinoServer server : queryRunner.getServers()) {
                    assertThat(((V2WorkerTaskHost) server.getInstance(Key.get(ControlledTaskHost.class))).hostedTasks()).isEmpty();
                    assertThat(server.getTaskManager().getAllTaskInfo())
                            .allSatisfy(task -> assertThat(task.taskStatus().state().isDone()).isTrue());
                }
            });
        }
    }

    @Test
    @Timeout(60)
    public void testRejectedQueries()
    {
        assertQueryFails(controlPlaneSession(), "EXPLAIN ANALYZE SELECT count(*) FROM nation", "V2 control plane rejected the query: EXPLAIN ANALYZE is not supported");
        assertQueryFails(controlPlaneSession(), "SELECT count(*) FROM system.runtime.nodes", "V2 control plane rejected the query: Scan of a system table");

        V2ControlPlane controlPlane = getDistributedQueryRunner().getCoordinator().getInstance(Key.get(V2ControlPlane.class));
        long rejected = controlPlane.getRejected().getTotalCount();
        Session lenient = Session.builder(getSession())
                .setSystemProperty(V2_CONTROL_PLANE_ENABLED, "true")
                .build();
        assertThat(computeActual(lenient, "EXPLAIN ANALYZE SELECT count(*) FROM nation").getRowCount()).isEqualTo(1);
        assertThat(controlPlane.getRejected().getTotalCount()).isEqualTo(rejected + 1);
    }

    private static Request controlStream(URI uri, NodeInfo coordinatorNode, long generation, Optional<String> workerInstance)
    {
        Request.Builder request = preparePost()
                .setUri(uri)
                .setHeader(CONTENT_TYPE, CONTROL_STREAM_TYPE)
                .setHeader(HeaderName.of(VERSION_HEADER), "1")
                .setHeader(HeaderName.of(COORDINATOR_ID_HEADER), coordinatorNode.getNodeId())
                .setHeader(HeaderName.of(COORDINATOR_INSTANCE_HEADER), coordinatorNode.getInstanceId())
                .setHeader(HeaderName.of(GENERATION_HEADER), String.valueOf(generation))
                .setBodyGenerator(createStaticBodyGenerator("", UTF_8));
        workerInstance.ifPresent(instance -> request.setHeader(HeaderName.of(WORKER_INSTANCE_HEADER), instance));
        return request.build();
    }

    private MaterializedResultWithPlan assertParity(@Language("SQL") String sql)
    {
        return assertParity(getSession(), sql);
    }

    private MaterializedResultWithPlan assertParity(Session session, @Language("SQL") String sql)
    {
        MaterializedResultWithPlan v2 = executeOnControlPlane(session, sql);
        MaterializedResult expected = computeActual(session, sql);
        assertEqualsIgnoreOrder(v2.result().getMaterializedRows(), expected.getMaterializedRows());
        return v2;
    }

    private void assertOrderedParity(@Language("SQL") String sql)
    {
        MaterializedResultWithPlan v2 = executeOnControlPlane(getSession(), sql);
        List<MaterializedRow> expected = computeActual(sql).getMaterializedRows();
        assertThat(v2.result().getMaterializedRows()).containsExactlyElementsOf(expected);
    }

    private MaterializedResultWithPlan executeOnControlPlane(Session session, @Language("SQL") String sql)
    {
        V2ControlPlane controlPlane = getDistributedQueryRunner().getCoordinator().getInstance(Key.get(V2ControlPlane.class));
        long admitted = controlPlane.getAdmitted().getTotalCount();
        MaterializedResultWithPlan result = getDistributedQueryRunner().executeWithPlan(controlPlaneSession(session), sql);
        assertThat(controlPlane.getAdmitted().getTotalCount())
                .describedAs("admitted queries after %s", sql)
                .isEqualTo(admitted + 1);
        return result;
    }

    private Session controlPlaneSession()
    {
        return controlPlaneSession(getSession());
    }

    private static Session controlPlaneSession(Session session)
    {
        return Session.builder(session)
                .setSystemProperty(V2_CONTROL_PLANE_ENABLED, "true")
                .setSystemProperty(V2_CONTROL_PLANE_STRICT, "true")
                .build();
    }

    private Session joinSession(String distribution)
    {
        return Session.builder(getSession())
                .setSystemProperty(JOIN_DISTRIBUTION_TYPE, distribution)
                .build();
    }

    private QueryInfo finalQueryInfo(QueryId queryId)
    {
        TestingTrinoServer coordinator = getDistributedQueryRunner().getCoordinator();
        assertEventually(() -> assertThat(coordinator.getFullQueryInfo(queryId).isFinalQueryInfo()).isTrue());
        return coordinator.getFullQueryInfo(queryId);
    }

    private static List<String> outputTasks(QueryInfo queryInfo)
    {
        return queryInfo.getStages().orElseThrow().getOutputStage().tasks().stream()
                .map(task -> "%s %s %s output=%s".formatted(task.taskStatus().taskId(), task.taskStatus().nodeId(), task.taskStatus().state(), task.stats().outputPositions()))
                .collect(toImmutableList());
    }

    private static List<TaskInfo> allTasks(QueryInfo queryInfo)
    {
        return StagesInfo.getAllStages(queryInfo.getStages()).stream()
                .flatMap(stage -> stage.tasks().stream())
                .collect(toImmutableList());
    }

    private QueryId waitForRunningQuery(String sql)
    {
        TestingTrinoServer coordinator = getDistributedQueryRunner().getCoordinator();
        assertEventually(() -> assertThat(coordinator.getQueryManager().getQueries().stream()
                .filter(query -> query.getQuery().equals(sql))
                .anyMatch(query -> query.getState() == QueryState.RUNNING))
                .isTrue());
        return coordinator.getQueryManager().getQueries().stream()
                .filter(query -> query.getQuery().equals(sql))
                .map(BasicQueryInfo::getQueryId)
                .findFirst()
                .orElseThrow();
    }

    private Set<String> hostedTasks()
    {
        return getDistributedQueryRunner().getServers().stream()
                .flatMap(server -> ((V2WorkerTaskHost) server.getInstance(Key.get(ControlledTaskHost.class))).hostedTasks().stream())
                .map(Object::toString)
                .collect(toImmutableSet());
    }

    private void assertNoTasksLeft()
    {
        // every task ended, and its worker forgot it once the coordinator read its final information
        assertEventually(() -> {
            assertThat(hostedTasks()).isEmpty();
            for (TestingTrinoServer server : getDistributedQueryRunner().getServers()) {
                assertThat(server.getTaskManager().getAllTaskInfo())
                        .allSatisfy(task -> assertThat(task.taskStatus().state().isDone()).isTrue());
            }
        });
    }
}
