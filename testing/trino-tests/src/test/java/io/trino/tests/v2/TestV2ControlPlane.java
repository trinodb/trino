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
import com.google.inject.Module;
import io.airlift.http.client.HeaderName;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.Request;
import io.airlift.http.client.StatusResponseHandler.StatusResponse;
import io.airlift.node.NodeInfo;
import io.airlift.units.DataSize;
import io.opentelemetry.api.trace.Span;
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.execution.QueryInfo;
import io.trino.execution.QueryState;
import io.trino.execution.SplitAssignment;
import io.trino.execution.SplitsOverridingTpchPlugin;
import io.trino.execution.StageId;
import io.trino.execution.StageInfo;
import io.trino.execution.StageState;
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
import io.trino.memory.MemoryPool;
import io.trino.node.InternalNode;
import io.trino.node.InternalNodeManager;
import io.trino.plugin.blackhole.BlackHolePlugin;
import io.trino.plugin.memory.MemoryPlugin;
import io.trino.server.BasicQueryInfo;
import io.trino.server.TaskUpdateRequest;
import io.trino.server.TaskUpdateRequest.InitialState;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.spi.HostAddress;
import io.trino.spi.QueryId;
import io.trino.spi.SplitWeight;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.FixedSplitSource;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedResult;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryFailedException;
import io.trino.testing.QueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.testing.TestingSplit;
import io.trino.tests.tpch.TpchQueryRunner;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.stream.LongStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.inject.util.Modules.EMPTY_MODULE;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.http.client.HeaderNames.CONTENT_TYPE;
import static io.airlift.http.client.HttpClientBinder.httpClientBinder;
import static io.airlift.http.client.HttpUriBuilder.uriBuilderFrom;
import static io.airlift.http.client.Request.Builder.fromRequest;
import static io.airlift.http.client.Request.Builder.preparePost;
import static io.airlift.http.client.StaticBodyGenerator.createStaticBodyGenerator;
import static io.airlift.http.client.StatusResponseHandler.createStatusResponseHandler;
import static io.airlift.testing.Closeables.closeAllSuppress;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.EXECUTION_POLICY;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_MAX_BROADCAST_TABLE_SIZE;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static io.trino.execution.v2.V2SessionProperties.V2_ADAPTIVE_JOIN_ENABLED;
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
import static io.trino.spi.StandardErrorCode.REMOTE_HOST_GONE;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_ERROR;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.QueryAssertions.assertEqualsIgnoreOrder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Comparator.naturalOrder;
import static java.util.concurrent.Executors.newSingleThreadExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

@Execution(SAME_THREAD)
public class TestV2ControlPlane
        extends AbstractTestQueryFramework
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        QueryRunner queryRunner = TpchQueryRunner.builder()
                .setWorkerCount(2)
                // the control plane does not place tasks by connector partitioning yet
                .withConnectorProperties(ImmutableMap.of("tpch.splits-per-node", "4", "tpch.partitioning-enabled", "false"))
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                // a broadcast output buffer is full with one page
                .addExtraProperty("sink.max-broadcast-buffer-size", "1kB")
                // a task holds few splits, and a source hands out few at a time, so the tasks ask for more splits again and again
                .addExtraProperty("experimental.v2-control-plane-splits-per-task", "2")
                .addExtraProperty("query.schedule-split-batch-size", "4")
                .build();
        try {
            // hands out one split every 2 seconds after the first, so a stage reading it assigns its splits over seconds
            queryRunner.installPlugin(new SplitsOverridingTpchPlugin());
            queryRunner.createCatalog("slow", "slow_tpch", ImmutableMap.of("tpch.splits-per-node", "1", "tpch.partitioning-enabled", "false"));
            // more splits than a task of the control plane takes at once, of several pages each for the larger tables
            queryRunner.createCatalog("many_splits", "tpch", ImmutableMap.of("tpch.splits-per-node", "32", "tpch.max-rows-per-page", "256", "tpch.partitioning-enabled", "false"));
            queryRunner.installPlugin(new BlackHolePlugin());
            queryRunner.createCatalog("blackhole", "blackhole");
            queryRunner.execute("CREATE TABLE blackhole.default.no_splits (a bigint) WITH (split_count = 0)");
            // a scan of the memory connector lists its splits only once its dynamic filters are complete
            queryRunner.installPlugin(new MemoryPlugin());
            queryRunner.createCatalog("memory", "memory");
            queryRunner.execute("CREATE TABLE memory.default.t0 AS SELECT * FROM (VALUES (1, REAL '1.0'), (2, REAL '2.0'), (3, REAL '3.0')) t(k0, v0)");
            queryRunner.execute("CREATE TABLE memory.default.t1 AS SELECT * FROM (VALUES (1, REAL '2.0'), (2, REAL '5.0')) t(k1, v1)");
            queryRunner.execute("CREATE TABLE memory.default.t2 AS SELECT * FROM (VALUES (1, REAL '3.0'), (2, REAL '9.0')) t(k2, v2)");
        }
        catch (Throwable e) {
            closeAllSuppress(e, queryRunner);
            throw e;
        }
        return queryRunner;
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
        // a source without splits still runs its drivers, so the grouping set without columns has its row
        assertParity("SELECT a, count(*) FROM blackhole.default.no_splits GROUP BY GROUPING SETS ((), (a))");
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
    public void testExecutionPolicy()
    {
        @Language("SQL") String sql = "SELECT count(*) FROM lineitem l JOIN slow.tiny.orders o ON l.orderkey = o.orderkey";
        Session phased = phasedJoinSession("PARTITIONED");
        // the probe side starts only once the build side assigned all of its splits: one split on each of the 3 nodes,
        // each after the first 2 seconds after the one before, so the build side has all of them about 4 seconds after it starts
        QueryInfo phasedInfo = finalQueryInfo(executeOnControlPlane(phased, sql).queryId());
        assertThat(firstTaskCreated(phasedInfo, "tpch")).isAfterOrEqualTo(firstTaskCreated(phasedInfo, "slow").plusSeconds(2));

        Session allAtOnce = Session.builder(phased)
                .setSystemProperty(EXECUTION_POLICY, "all-at-once")
                .build();
        QueryInfo allAtOnceInfo = finalQueryInfo(executeOnControlPlane(allAtOnce, sql).queryId());
        assertThat(firstTaskCreated(allAtOnceInfo, "tpch")).isBefore(firstTaskCreated(allAtOnceInfo, "slow").plusSeconds(2));
    }

    @Test
    @Timeout(60)
    public void testExecutionPolicyStartsReaderOfFullBuffer()
    {
        // the build side fills its output buffer before it assigned all of its splits, so the join starts to read it
        assertParity(phasedJoinSession("BROADCAST"), "SELECT o.orderpriority, count(*) FROM orders o JOIN many_splits.tiny.lineitem l ON o.orderkey = l.orderkey GROUP BY o.orderpriority");
    }

    @Test
    @Timeout(60)
    public void testExecutionPolicyCollectsDynamicFiltersOfWaitingStage()
    {
        // the build side of the first join lists its splits only once the join stage collected the filter of the second join, so
        // the join stage starts a task to collect it before its build sides assigned all of their splits, as the default scheduler does
        assertParity(phasedJoinSession("BROADCAST"), "SELECT k0, k1, k2 FROM memory.default.t0, memory.default.t1, memory.default.t2 WHERE k0 = k1 AND k0 = k2 AND v0 + v1 = v2");
    }

    @Test
    @Timeout(60)
    public void testExecutionPolicyStopsWhenQueryFails()
    {
        // the build side fails before it assigned all of its splits, so the probe side never starts and has no tasks
        @Language("SQL") String sql = "SELECT count(*) FROM lineitem l JOIN (SELECT orderkey / (orderkey - orderkey) AS orderkey FROM many_splits.tiny.orders) o ON l.orderkey = o.orderkey";
        QueryFailedException failure = catchThrowableOfType(QueryFailedException.class, () -> executeOnControlPlane(phasedJoinSession("PARTITIONED"), sql));
        assertThat(failure).hasMessageContaining("Division by zero");
        assertThat(stageReading(finalQueryInfo(failure.getQueryId()), "tpch").tasks()).isEmpty();
    }

    @Test
    @Timeout(60)
    public void testCancelStageBeforeItStarts()
            throws Exception
    {
        @Language("SQL") String sql = "SELECT sum(l.quantity) FROM lineitem l JOIN slow.tiny.orders o ON l.orderkey = o.orderkey";
        TestingTrinoServer coordinator = getDistributedQueryRunner().getCoordinator();
        try (ExecutorService executor = newSingleThreadExecutor(daemonThreadsNamed("test-v2-control-plane-%s"))) {
            Future<MaterializedResult> query = executor.submit(() -> computeActual(controlPlaneSession(phasedJoinSession("PARTITIONED")), sql));
            // the probe side waits for the slow build side to assign its splits
            QueryId queryId = waitForRunningQuery(sql);
            StageInfo probe = stageReading(coordinator.getFullQueryInfo(queryId), "tpch");
            assertThat(probe.state()).isEqualTo(StageState.PLANNED);
            coordinator.getQueryManager().cancelStage(probe.stageId());
            assertThat(query).succeedsWithin(Duration.ofSeconds(30));
            // the canceled stage never started, rather than run once the build side assigned its splits
            assertThat(stageReading(finalQueryInfo(queryId), "tpch").tasks()).isEmpty();
        }
        assertNoTasksLeft();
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
            for (int i = 0; i < 4; i++) {
                // break the streams during some queries, and replace them as a rotation does during others, which loses no command
                Consumer<HttpWorkerChannel> disruption = i % 2 == 0 ? HttpWorkerChannel::breakStream : HttpWorkerChannel::rotate;
                Future<MaterializedResult> query = executor.submit(() -> computeActual(controlPlaneSession(), sql));
                while (!query.isDone()) {
                    remoteChannels.forEach(disruption);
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
                Optional.of(new InitialState(
                        Session.builder(getSession()).setQueryId(queryId).build().toSessionRepresentation(),
                        ImmutableMap.of(),
                        Optional.empty(),
                        Span.getInvalid(),
                        fragment,
                        ImmutableMap.of())),
                ImmutableList.of(),
                Optional.of(PipelinedOutputBuffers.createInitial(fragment.getOutputPartitioningScheme().getPartitioning().getHandle())
                        .withBuffer(new OutputBufferId(0), 0)
                        .withNoMoreBufferIds()),
                ImmutableMap.of(),
                Optional.empty(),
                false,
                ImmutableList.of(),
                Optional.empty(),
                0);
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
        try (DistributedQueryRunner queryRunner = createSmallQueryRunner(1, ImmutableMap.of("experimental.v2-control-plane-max-stored-payload-size", DataSize.ofBytes(storeBytes).toString()), ImmutableMap.of());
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
            assertNoTasksLeft(queryRunner);
        }
    }

    @Test
    @Timeout(120)
    public void testLargeDynamicFilters()
            throws Exception
    {
        // the coordinator runs no tasks of queries, so every dynamic filter reaches it in a control message
        try (DistributedQueryRunner queryRunner = createSmallQueryRunner(
                1,
                ImmutableMap.of(),
                ImmutableMap.of("node-scheduler.include-coordinator", "false", "v2-control.http-client.max-response-content-length", "512kB"))) {
            queryRunner.installPlugin(new MemoryPlugin());
            queryRunner.createCatalog("memory", "memory");
            // keys with gaps between them stay a list rather than merging into a range; the list takes about 440 kB in a message
            queryRunner.execute("CREATE TABLE memory.default.keys AS SELECT sequential_number AS key FROM TABLE(sequence(2, 40000, 2))");
            @Language("SQL") String sql = "SELECT count(*) FROM lineitem JOIN memory.default.keys orders ON orderkey = orders.key JOIN memory.default.keys parts ON partkey = parts.key";
            Session session = broadcastProbeSession(queryRunner.getDefaultSession());
            MaterializedResult expected = queryRunner.execute(session, sql);

            // the coordinator accepts a message with one of the filters, but not one with both
            MaterializedResult actual = queryRunner.execute(controlPlaneSession(session), sql);
            assertEqualsIgnoreOrder(actual.getMaterializedRows(), expected.getMaterializedRows());
            assertNoTasksLeft(queryRunner);
            // wait until the coordinator took every message, since a failed fetch breaks the stream
            assertEventually(() -> assertThat(queryRunner.getServers())
                    .allSatisfy(server -> assertThat(server.getInstance(Key.get(WorkerControlService.class)).getSentPayloadBytes()).isZero()));
            // the control session of the worker, which every query shares, stayed open
            assertThat(queryRunner.getCoordinator().getInstance(Key.get(WorkerChannels.class)).getReconnects().getTotalCount()).isZero();
        }
    }

    @Test
    @Timeout(120)
    public void testControlMessageThatCannotBeFetched()
            throws Exception
    {
        AtomicBoolean missNextFetch = new AtomicBoolean();
        try (DistributedQueryRunner queryRunner = createSmallQueryRunner(
                1,
                ImmutableMap.of(),
                ImmutableMap.of("node-scheduler.include-coordinator", "false", "v2-control.http-client.max-response-content-length", "512kB"),
                binder -> httpClientBinder(binder).bindGlobalFilter(request -> {
                    if (request.getUri().getPath().startsWith("/v2/control/payload/") && missNextFetch.getAndSet(false)) {
                        return fromRequest(request).setUri(request.getUri().resolve("missing")).build();
                    }
                    return request;
                }));
                ExecutorService executor = newSingleThreadExecutor(daemonThreadsNamed("test-v2-control-plane-%s"))) {
            queryRunner.installPlugin(new MemoryPlugin());
            queryRunner.createCatalog("memory", "memory");
            // the filter on keys takes about 440 kB in a message, and the one on more_keys twice that, which is over the limit
            queryRunner.execute("CREATE TABLE memory.default.keys AS SELECT sequential_number AS key FROM TABLE(sequence(0, 40000, 2))");
            queryRunner.execute("CREATE TABLE memory.default.more_keys AS SELECT sequential_number AS key FROM TABLE(sequence(0, 80000, 2))");
            queryRunner.installPlugin(new BlackHolePlugin());
            queryRunner.createCatalog("blackhole", "blackhole");
            // reads rows of zero for 5 seconds, so a query reading it still runs when the filter of its join reaches the coordinator
            queryRunner.execute("CREATE TABLE blackhole.default.slow (a bigint) WITH (split_count = 1, pages_per_split = 5, rows_per_page = 1, page_processing_delay = '1s')");
            WorkerChannels channels = queryRunner.getCoordinator().getInstance(Key.get(WorkerChannels.class));
            Session session = broadcastProbeSession(queryRunner.getDefaultSession());

            // a fetch that fails breaks the stream, and the worker sends the message again on the next one
            missNextFetch.set(true);
            MaterializedResult replayed = queryRunner.execute(controlPlaneSession(session), "SELECT count(*) FROM blackhole.default.slow JOIN memory.default.keys ON a = key");
            assertThat(replayed.getOnlyValue()).isEqualTo(5L);
            assertNoTasksLeft(queryRunner);
            assertThat(channels.getReconnects().getTotalCount()).isEqualTo(1);

            // a message larger than the coordinator accepts fails its query, while another query keeps using the stream
            Future<MaterializedResult> otherQuery = executor.submit(() -> queryRunner.execute(controlPlaneSession(session), "SELECT count(*) FROM blackhole.default.slow"));
            assertEventually(() -> assertThat(hostedTasks(queryRunner.getServers())).isNotEmpty());
            @Language("SQL") String tooLarge = "SELECT count(*) FROM blackhole.default.slow JOIN memory.default.more_keys ON a = key";
            assertThatThrownBy(() -> queryRunner.execute(controlPlaneSession(session), tooLarge))
                    .hasMessageMatching("Control message for task \\S+ from node \\S+ is larger than v2-control.http-client.max-response-content-length of the coordinator");
            assertThat(queryInfo(queryRunner, tooLarge).orElseThrow().getErrorCode()).isEqualTo(REMOTE_TASK_ERROR.toErrorCode());
            assertThat(otherQuery.get(60, SECONDS).getOnlyValue()).isEqualTo(5L);
            assertNoTasksLeft(queryRunner);
            assertThat(channels.getReconnects().getTotalCount()).isEqualTo(1);
        }
    }

    @Test
    @Timeout(120)
    public void testSplitPinnedToNodeWithoutTask()
            throws Exception
    {
        // the coordinator runs no tasks of queries, while the split of a table of the coordinator is pinned to it
        try (DistributedQueryRunner queryRunner = createSmallQueryRunner(1, ImmutableMap.of(), ImmutableMap.of("node-scheduler.include-coordinator", "false"))) {
            WorkerChannels channels = queryRunner.getCoordinator().getInstance(Key.get(WorkerChannels.class));
            @Language("SQL") String sql = "SELECT node_id, coordinator FROM system.runtime.nodes";
            MaterializedResult expected = queryRunner.execute(sql);
            assertThat(expected.getRowCount()).isEqualTo(2);
            // a coordinator opens no control session before a query runs on the control plane
            assertThat(channels.remoteChannels()).isEmpty();

            MaterializedResult actual = queryRunner.execute(controlPlaneSession(queryRunner.getDefaultSession()), sql);
            assertEqualsIgnoreOrder(actual.getMaterializedRows(), expected.getMaterializedRows());
            assertThat(channels.remoteChannels()).hasSize(1);
            assertNoTasksLeft(queryRunner);
        }
    }

    @Test
    @Timeout(120)
    public void testSplitRunsOnNodeItPrefers()
            throws Exception
    {
        Map<String, HostAddress> preferredHosts = new ConcurrentHashMap<>();
        // the coordinator runs no tasks of queries
        try (DistributedQueryRunner queryRunner = createSmallQueryRunner(2, ImmutableMap.of(), ImmutableMap.of("node-scheduler.include-coordinator", "false"))) {
            // a table has one split of one row, which any node can read, and which prefers the node the table names
            queryRunner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                    .withGetColumns(_ -> ImmutableList.of(new ColumnMetadata("value", BIGINT)))
                    .withData(_ -> ImmutableList.of(ImmutableList.of(1L)))
                    .withSplitSources(table -> Optional.of(new FixedSplitSource(new TestingSplit(true, ImmutableList.of(preferredHosts.get(table.getTableName()))))))
                    .build()));
            queryRunner.createCatalog("affinity", "mock");
            Set<InternalNode> nodes = queryRunner.getCoordinator().getInstance(Key.get(InternalNodeManager.class)).getAllNodes().activeNodes();
            List<InternalNode> workers = nodes.stream()
                    .filter(node -> !node.isCoordinator())
                    .collect(toImmutableList());
            preferredHosts.put("coordinator", nodes.stream().filter(InternalNode::isCoordinator).findFirst().orElseThrow().getHostAndPort());
            Session session = controlPlaneSession(queryRunner.getDefaultSession());
            TestingTrinoServer coordinator = queryRunner.getCoordinator();

            // a split that prefers a node with a task runs there, whichever worker it prefers
            for (int i = 0; i < workers.size(); i++) {
                InternalNode worker = workers.get(i);
                preferredHosts.put("worker_" + i, worker.getHostAndPort());
                MaterializedResultWithPlan result = queryRunner.executeWithPlan(session, "SELECT count(*) FROM affinity.default.worker_" + i);
                assertThat(result.result().getOnlyValue()).isEqualTo(1L);
                assertEventually(() -> assertThat(coordinator.getFullQueryInfo(result.queryId()).isFinalQueryInfo()).isTrue());
                assertThat(stageReading(coordinator.getFullQueryInfo(result.queryId()), "affinity").tasks())
                        .hasSize(2)
                        .allSatisfy(task -> assertThat(task.stats().processedInputPositions()).isEqualTo(task.taskStatus().nodeId().equals(worker.getNodeIdentifier()) ? 1 : 0));
            }

            // a split that prefers a node without a task runs on another node
            assertThat(queryRunner.execute(session, "SELECT count(*) FROM affinity.default.coordinator").getOnlyValue()).isEqualTo(1L);
            assertNoTasksLeft(queryRunner);
        }
    }

    @Test
    @Timeout(120)
    public void testLosingWorkerFailsQuery()
            throws Exception
    {
        @Language("SQL") String sql = "SELECT count(*) FROM lineitem a CROSS JOIN lineitem b WHERE a.orderkey + b.orderkey < 0";
        try (DistributedQueryRunner queryRunner = createSmallQueryRunner(2, ImmutableMap.of("experimental.v2-control-plane-max-error-duration", "2s"), ImmutableMap.of());
                ExecutorService executor = newSingleThreadExecutor(daemonThreadsNamed("test-v2-control-plane-%s"))) {
            TestingTrinoServer worker = queryRunner.getServers().stream()
                    .filter(server -> !server.isCoordinator())
                    .findFirst()
                    .orElseThrow();
            Future<?> query = executor.submit(() -> queryRunner.execute(controlPlaneSession(queryRunner.getDefaultSession()), sql));
            assertEventually(() -> assertThat(hostedTasks(ImmutableList.of(worker))).isNotEmpty());
            // removes the first worker, which runs tasks of the query
            queryRunner.removeWorker();
            assertThat(query).failsWithin(Duration.ofSeconds(60));
            // the coordinator gave up on the tasks of the worker, rather than the query failing for another reason
            assertThat(queryInfo(queryRunner, sql).orElseThrow().getErrorCode()).isEqualTo(REMOTE_HOST_GONE.toErrorCode());
            assertNoTasksLeft(queryRunner);
        }
    }

    @Test
    @Timeout(120)
    public void testWorkerOutOfMemoryKillsQuery()
            throws Exception
    {
        @Language("SQL") String sql = "SELECT count(*) FROM lineitem a CROSS JOIN lineitem b WHERE a.comment < b.comment";
        // a small pool keeps the holders that fill it few, since each must hold less than the query
        long poolBytes = DataSize.of(256, MEGABYTE).toBytes();
        // the coordinator kills no query, so only the memory controller of the worker can, which finds the query among the controlled tasks of the worker
        try (DistributedQueryRunner queryRunner = createSmallQueryRunner(
                1,
                ImmutableMap.of(
                        "experimental.v2-pressure-action", "KILL",
                        "query.max-memory-per-node", "128MB",
                        "memory.heap-headroom-per-node", DataSize.ofBytes(Runtime.getRuntime().maxMemory() - poolBytes).succinct().toString()),
                ImmutableMap.of("query.low-memory-killer.policy", "none", "task.low-memory-killer.policy", "none"));
                ExecutorService executor = newSingleThreadExecutor(daemonThreadsNamed("test-v2-control-plane-%s"))) {
            MemoryPool pool = queryRunner.getServers().stream()
                    .filter(server -> !server.isCoordinator())
                    .findFirst()
                    .orElseThrow()
                    .getLocalMemoryManager()
                    .getMemoryPool();
            Future<?> query = executor.submit(() -> queryRunner.execute(controlPlaneSession(queryRunner.getDefaultSession()), sql));
            assertEventually(() -> {
                Optional<BasicQueryInfo> info = queryInfo(queryRunner, sql);
                assertThat(info).isPresent();
                // the build side of the join keeps its comments, which every probe row is compared with, so the query holds them before the pool fills
                assertThat(pool.getQueryMemoryReservation(info.get().getQueryId())).isGreaterThan(DataSize.of(4, MEGABYTE).toBytes());
            });
            QueryId queryId = queryInfo(queryRunner, sql).orElseThrow().getQueryId();
            // other holders fill the pool, each with much less than the query, whose reservation peaks while it builds, so the controller picks the query to kill
            long fillerBytes = max(pool.getQueryMemoryReservation(queryId) / 8, 1);
            Map<TaskId, Long> fillers = new HashMap<>();
            try {
                // the controller kills only while the pool has no free bytes, and the query may free some and take them again, so the holders keep the pool full
                long deadline = System.nanoTime() + SECONDS.toNanos(60);
                while (!query.isDone() && System.nanoTime() < deadline) {
                    long freeBytes = pool.getFreeBytes();
                    if (freeBytes <= 0) {
                        Thread.sleep(10);
                        continue;
                    }
                    TaskId filler = TaskId.valueOf("filler%s.0.0.0".formatted(fillers.size()));
                    long bytes = min(fillerBytes, freeBytes);
                    pool.reserve(filler, "test", bytes);
                    fillers.put(filler, bytes);
                    assertThat(fillers).hasSizeLessThan(1_000);
                }
                assertThat(query).failsWithin(Duration.ofSeconds(1))
                        .withThrowableThat()
                        .withMessageContaining("Query killed because the worker is out of memory");
            }
            finally {
                fillers.forEach((filler, bytes) -> pool.free(filler, "test", bytes));
            }
            assertNoTasksLeft(queryRunner);
        }
    }

    @Test
    @Timeout(60)
    public void testRejectedQueries()
    {
        assertQueryFails(controlPlaneSession(), "EXPLAIN ANALYZE SELECT count(*) FROM nation", "V2 control plane rejected the query: EXPLAIN ANALYZE is not supported");
        assertQueryFails(
                controlPlaneSession(broadcastProbeSession(getSession())),
                "SELECT count(*) FROM system.runtime.nodes s JOIN nation n ON s.node_id = n.name",
                "V2 control plane rejected the query: Scan of a system table in a stage that reads other stages");
        Session adaptiveJoin = Session.builder(joinSession("AUTOMATIC"))
                .setSystemProperty(JOIN_MAX_BROADCAST_TABLE_SIZE, "1kB")
                .setSystemProperty(V2_ADAPTIVE_JOIN_ENABLED, "true")
                .build();
        assertQueryFails(
                controlPlaneSession(adaptiveJoin),
                "SELECT count(*) FROM orders o JOIN lineitem l ON o.orderkey = l.orderkey",
                "V2 control plane rejected the query: Adaptive join");

        V2ControlPlane controlPlane = getDistributedQueryRunner().getCoordinator().getInstance(Key.get(V2ControlPlane.class));
        long rejected = controlPlane.getRejected().getTotalCount();
        Session lenient = Session.builder(getSession())
                .setSystemProperty(V2_CONTROL_PLANE_ENABLED, "true")
                .build();
        assertThat(computeActual(lenient, "EXPLAIN ANALYZE SELECT count(*) FROM nation").getRowCount()).isEqualTo(1);
        assertThat(controlPlane.getRejected().getTotalCount()).isEqualTo(rejected + 1);
    }

    private static DistributedQueryRunner createSmallQueryRunner(int workerCount, Map<String, String> extraProperties, Map<String, String> coordinatorProperties)
            throws Exception
    {
        return createSmallQueryRunner(workerCount, extraProperties, coordinatorProperties, EMPTY_MODULE);
    }

    private static DistributedQueryRunner createSmallQueryRunner(int workerCount, Map<String, String> extraProperties, Map<String, String> coordinatorProperties, Module additionalModule)
            throws Exception
    {
        return TpchQueryRunner.builder()
                .setWorkerCount(workerCount)
                .withConnectorProperties(ImmutableMap.of("tpch.partitioning-enabled", "false"))
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                .addExtraProperties(extraProperties)
                .setCoordinatorProperties(coordinatorProperties)
                .setAdditionalModule(additionalModule)
                .build();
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

    private static Session broadcastProbeSession(Session session)
    {
        return Session.builder(session)
                .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                .setSystemProperty(JOIN_REORDERING_STRATEGY, "NONE")
                .build();
    }

    private Session phasedJoinSession(String distribution)
    {
        return Session.builder(joinSession(distribution))
                .setSystemProperty(JOIN_REORDERING_STRATEGY, "NONE")
                .setSystemProperty(EXECUTION_POLICY, "phased")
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

    private static Instant firstTaskCreated(QueryInfo queryInfo, String catalog)
    {
        return stageReading(queryInfo, catalog).tasks().stream()
                .map(task -> task.stats().createTime())
                .min(naturalOrder())
                .orElseThrow();
    }

    private static StageInfo stageReading(QueryInfo queryInfo, String catalog)
    {
        return getOnlyElement(StagesInfo.getAllStages(queryInfo.getStages()).stream()
                .filter(stage -> stage.tables().values().stream().anyMatch(table -> table.tableName().catalogName().equals(catalog)))
                .collect(toImmutableList()));
    }

    private static List<TaskInfo> allTasks(QueryInfo queryInfo)
    {
        return StagesInfo.getAllStages(queryInfo.getStages()).stream()
                .flatMap(stage -> stage.tasks().stream())
                .collect(toImmutableList());
    }

    private static Optional<BasicQueryInfo> queryInfo(DistributedQueryRunner queryRunner, String sql)
    {
        return queryRunner.getCoordinator().getQueryManager().getQueries().stream()
                .filter(query -> query.getQuery().equals(sql))
                .findFirst();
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
        return hostedTasks(getDistributedQueryRunner().getServers());
    }

    private static Set<String> hostedTasks(List<TestingTrinoServer> servers)
    {
        return servers.stream()
                .flatMap(server -> ((V2WorkerTaskHost) server.getInstance(Key.get(ControlledTaskHost.class))).hostedTasks().stream())
                .map(Object::toString)
                .collect(toImmutableSet());
    }

    private void assertNoTasksLeft()
    {
        assertNoTasksLeft(getDistributedQueryRunner());
    }

    private static void assertNoTasksLeft(DistributedQueryRunner queryRunner)
    {
        // every task ended, and its worker forgot it once the coordinator read its final information
        assertEventually(() -> {
            assertThat(hostedTasks(queryRunner.getServers())).isEmpty();
            for (TestingTrinoServer server : queryRunner.getServers()) {
                assertThat(server.getTaskManager().getAllTaskInfo())
                        .allSatisfy(task -> assertThat(task.taskStatus().state().isDone()).isTrue());
            }
        });
    }
}
