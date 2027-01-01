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
package io.trino.server.remotetask;

import com.google.common.collect.HashMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableMultimap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Multimap;
import com.google.common.util.concurrent.MoreExecutors;
import com.google.common.util.concurrent.SettableFuture;
import com.google.inject.Binder;
import com.google.inject.Injector;
import com.google.inject.Module;
import com.google.inject.Provides;
import io.airlift.bootstrap.Bootstrap;
import io.airlift.http.client.HttpStatus;
import io.airlift.http.client.UnexpectedResponseException;
import io.airlift.http.client.testing.TestingHttpClient;
import io.airlift.jaxrs.JaxRsJsonMapper;
import io.airlift.jaxrs.testing.JaxrsTestingHttpProcessor;
import io.airlift.json.JsonCodec;
import io.airlift.json.JsonModule;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.tracing.SpanSerialization.SpanDeserializer;
import io.airlift.tracing.SpanSerialization.SpanSerializer;
import io.airlift.units.Duration;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.trino.Session;
import io.trino.SessionRepresentation;
import io.trino.block.BlockJsonSerde;
import io.trino.connector.TestingColumnHandle;
import io.trino.execution.BaseTestSqlTaskManager;
import io.trino.execution.DynamicFilterConfig;
import io.trino.execution.DynamicFiltersCollector.VersionedDynamicFilterDomains;
import io.trino.execution.ExecutionFailureInfo;
import io.trino.execution.JoinKeySalting.ExtractedKey;
import io.trino.execution.NodeTaskMap;
import io.trino.execution.OutputSkewReport;
import io.trino.execution.OutputSkewReport.HotKey;
import io.trino.execution.QueryManagerConfig;
import io.trino.execution.RemoteTask;
import io.trino.execution.SaltedKeys;
import io.trino.execution.SaltedKeys.SaltedKey;
import io.trino.execution.ScheduledSplit;
import io.trino.execution.SplitAssignment;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInfo;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.TaskState;
import io.trino.execution.TaskStatus;
import io.trino.execution.TaskTestUtils;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.metadata.BlockEncodingManager;
import io.trino.metadata.HandleJsonModule;
import io.trino.metadata.InternalBlockEncodingSerde;
import io.trino.metadata.Metadata;
import io.trino.metadata.Split;
import io.trino.node.InternalNode;
import io.trino.operator.RuntimeConstraintRequest;
import io.trino.server.DynamicFilterService;
import io.trino.server.ExtractJoinKeyRequest;
import io.trino.server.FailTaskRequest;
import io.trino.server.HttpRemoteTaskFactory;
import io.trino.server.InstallJoinKeyResponse;
import io.trino.server.RuntimeConstraintService;
import io.trino.server.SliceSerialization.SliceDeserializer;
import io.trino.server.SliceSerialization.SliceSerializer;
import io.trino.server.TaskUpdateRequest;
import io.trino.server.TaskUpdateRequest.InitialState;
import io.trino.simd.BlockEncodingSimdSupport;
import io.trino.spi.ErrorCode;
import io.trino.spi.NodeVersion;
import io.trino.spi.QueryId;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.Identity;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeManager;
import io.trino.sql.DynamicFilters;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.SymbolKeyDeserializer;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload;
import io.trino.sql.planner.runtimeconstraint.ProducerBindingId;
import io.trino.sql.planner.runtimeconstraint.ProducerGroupId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintContribution;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintContributionBatch;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintHub;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintProtocol;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshot;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshotReference;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintUpdateBatch;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.CollectedConstraint;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.RemoteRequest;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.Source;
import io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilterBuilder;
import io.trino.testing.TestingSplit;
import io.trino.type.TypeDescriptorDeserializer;
import io.trino.type.TypeDescriptorKeyDeserializer;
import io.trino.type.TypeDeserializer;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.HeaderParam;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.UriInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.EOFException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static com.google.common.base.Throwables.getStackTraceAsString;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.net.MediaType.JSON_UTF_8;
import static com.google.common.net.MediaType.PLAIN_TEXT_UTF_8;
import static com.google.inject.Scopes.SINGLETON;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.http.client.HttpStatus.INTERNAL_SERVER_ERROR;
import static io.airlift.http.client.testing.TestingResponse.mockResponse;
import static io.airlift.json.JsonBinder.jsonBinder;
import static io.airlift.json.JsonCodecBinder.jsonCodecBinder;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.ENABLE_BLOOM_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.QUERY_MAX_MEMORY;
import static io.trino.SystemSessionProperties.REMOTE_TASK_ADAPTIVE_UPDATE_REQUEST_SIZE_ENABLED;
import static io.trino.SystemSessionProperties.REMOTE_TASK_GUARANTEED_SPLITS_PER_REQUEST;
import static io.trino.SystemSessionProperties.REMOTE_TASK_MAX_REQUEST_SIZE;
import static io.trino.SystemSessionProperties.REMOTE_TASK_REQUEST_SIZE_HEADROOM;
import static io.trino.SystemSessionProperties.RETRY_POLICY;
import static io.trino.TrinoMediaTypes.TRINO_PAGES;
import static io.trino.execution.DynamicFiltersCollector.INITIAL_DYNAMIC_FILTERS_VERSION;
import static io.trino.execution.JoinKeySalting.ExtractionStatus.EXTRACTED;
import static io.trino.execution.JoinKeySalting.ExtractionStatus.TOO_LARGE;
import static io.trino.execution.JoinKeySalting.InstallationStatus.ACCEPTED;
import static io.trino.execution.JoinKeySalting.InstallationStatus.REFUSED;
import static io.trino.execution.TaskState.ABORTED;
import static io.trino.execution.TaskState.ABORTING;
import static io.trino.execution.TaskState.CANCELED;
import static io.trino.execution.TaskState.CANCELING;
import static io.trino.execution.TaskState.FAILED;
import static io.trino.execution.TaskState.FINISHED;
import static io.trino.execution.TaskTestUtils.TABLE_SCAN_NODE_ID;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BROADCAST_PARTITION_ID;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.BROADCAST;
import static io.trino.metadata.TestingMetadataManager.createTestingMetadataManager;
import static io.trino.plugin.tpch.TpchMetadata.TINY_SCHEMA_NAME;
import static io.trino.server.InternalHeaders.TRINO_CURRENT_VERSION;
import static io.trino.server.InternalHeaders.TRINO_JOIN_KEY_STATUS;
import static io.trino.server.InternalHeaders.TRINO_MAX_WAIT;
import static io.trino.server.InternalHeaders.TRINO_NODE_INSTANCE_ID;
import static io.trino.server.InternalHeaders.TRINO_RUNTIME_CONSTRAINT_SEQUENCE;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_ERROR;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_MISMATCH;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.DISABLED;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilter.BLOCK_BYTES;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.lang.Integer.MAX_VALUE;
import static java.lang.Math.min;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestHttpRemoteTask
{
    // This 30 sec per-test timeout should never be reached because the test should fail and do proper cleanup after 20 sec.
    private static final Duration POLL_TIMEOUT = new Duration(100, MILLISECONDS);
    private static final Duration IDLE_TIMEOUT = new Duration(3, SECONDS);
    private static final Duration FAIL_TIMEOUT = new Duration(20, SECONDS);
    private static final TaskManagerConfig TASK_MANAGER_CONFIG = new TaskManagerConfig()
            // Shorten status refresh wait and info update interval so that we can have a shorter test timeout
            .setStatusRefreshMaxWait(new Duration(IDLE_TIMEOUT.roundTo(MILLISECONDS) / 100.0, MILLISECONDS))
            .setInfoUpdateInterval(new Duration(IDLE_TIMEOUT.roundTo(MILLISECONDS) / 10.0, MILLISECONDS));

    private static final boolean TRACE_HTTP = false;
    private static final String NODE_INSTANCE_ID = "node-instance-id";
    private static final String RESTARTED_NODE_INSTANCE_ID = "restarted-node-instance-id";

    @Test
    @Timeout(30)
    public void testRemoteTaskMismatch()
            throws Exception
    {
        runTest(FailureScenario.TASK_MISMATCH);
    }

    @Test
    @Timeout(30)
    public void testNodeRestartedBeforeFirstResponse()
            throws Exception
    {
        runTest(FailureScenario.NODE_RESTARTED_BEFORE_FIRST_RESPONSE);
    }

    @Test
    @Timeout(30)
    public void testNodeRestartedAfterTaskCreated()
            throws Exception
    {
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, FailureScenario.NO_FAILURE);

        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource);
        RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());

        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
        remoteTask.start();
        poll(() -> testingTaskResource.getCreateOrUpdateCounter() == 1);

        testingTaskResource.restartNode();

        poll(() -> remoteTask.getTaskStatus().state().isDone());
        waitUntilIdle(lastActivityNanos);
        httpRemoteTaskFactory.stop();

        assertThat(getOnlyElement(remoteTask.getTaskStatus().failures()).errorCode()).isEqualTo(REMOTE_TASK_MISMATCH.toErrorCode());
        assertThat(remoteTask.getNodeInstanceId()).isEqualTo(NODE_INSTANCE_ID);
        assertThat(testingTaskResource.getCreateOrUpdateCounter()).isEqualTo(1);
    }

    @Test
    @Timeout(30)
    public void testNodeRestartedBeforeTaskCreated()
            throws Exception
    {
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, FailureScenario.NODE_RESTARTED_BEFORE_TASK_CREATED);
        // the node is down when the task is created
        testingTaskResource.setConnectFailures(2);

        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource);
        RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());

        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
        remoteTask.start();

        // the task did not reach the node instance it was addressed to, so it is created on the restarted one
        poll(() -> testingTaskResource.getCreateOrUpdateCounter() > 0);
        assertThat(testingTaskResource.getConnectFailures()).isEqualTo(0);
        assertThat(testingTaskResource.isPlanReceived()).isTrue();
        assertThat(remoteTask.getNodeInstanceId()).isEqualTo(RESTARTED_NODE_INSTANCE_ID);
        long statusFetchCounter = testingTaskResource.getStatusFetchCounter();
        poll(() -> testingTaskResource.getStatusFetchCounter() > statusFetchCounter + 2);
        assertThat(remoteTask.getTaskStatus().state().isDone())
                .describedAs(format("TaskStatus is in a done state: %s", remoteTask.getTaskStatus()))
                .isFalse();

        remoteTask.cancel();
        poll(() -> remoteTask.getTaskStatus().state().isDone());
        waitUntilIdle(lastActivityNanos);
        httpRemoteTaskFactory.stop();

        assertThat(remoteTask.getTaskStatus().state()).isEqualTo(CANCELED);
        assertThat(remoteTask.getTaskStatus().failures()).isEmpty();
    }

    @Test
    @Timeout(30)
    public void testCancelBeforeTaskRedirected()
            throws Exception
    {
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, FailureScenario.NODE_RESTARTED_BEFORE_TASK_CREATED);
        // the task updates never reach the node
        testingTaskResource.setConnectFailures(Integer.MAX_VALUE);

        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource);
        RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());

        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
        remoteTask.start();
        poll(() -> testingTaskResource.getConnectFailures() < Integer.MAX_VALUE);

        // the cancellation addressed to the previous instance of the node is redirected to the restarted one
        remoteTask.cancel();
        poll(() -> remoteTask.getTaskStatus().state().isDone());
        waitUntilIdle(lastActivityNanos);
        httpRemoteTaskFactory.stop();

        assertThat(remoteTask.getTaskStatus().state()).isEqualTo(CANCELED);
        assertThat(remoteTask.getTaskStatus().failures()).isEmpty();
        assertThat(testingTaskResource.getCreateOrUpdateCounter()).isEqualTo(0);
        // the cancellation and the final cleanup
        assertThat(testingTaskResource.getDeletedNodeInstanceIds()).isNotEmpty().containsOnly(RESTARTED_NODE_INSTANCE_ID);
    }

    @Test
    @Timeout(30)
    public void testCancelRedirectToRestartedNodeKeepsResumedPollsInStep()
            throws Exception
    {
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, FailureScenario.STUCK_TERMINATING);
        testingTaskResource.restartNode();
        testingTaskResource.setConnectFailures(MAX_VALUE);
        TaskManagerConfig taskManagerConfig = new TaskManagerConfig()
                .setStatusRefreshMaxWait(TASK_MANAGER_CONFIG.getStatusRefreshMaxWait())
                .setInfoUpdateInterval(new Duration(50, MILLISECONDS))
                .setTaskTerminationTimeout(new Duration(10, SECONDS));

        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource, createDynamicFilterService(), new QueryManagerConfig(), taskManagerConfig);
        try {
            RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());
            testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
            remoteTask.start();
            poll(() -> testingTaskResource.getConnectFailures() < MAX_VALUE);

            // DELETE redirects to the restarted node instance and returns CANCELING; resumed status and info polls must use the new instance id
            remoteTask.cancel();
            poll(() -> remoteTask.getTaskStatus().state() == CANCELING);
            assertThat(remoteTask.getNodeInstanceId()).isEqualTo(RESTARTED_NODE_INSTANCE_ID);
            poll(() -> testingTaskResource.getStatusRequestCounter() >= 1);
            poll(() -> testingTaskResource.getTaskInfoFetchCounter() >= 1);

            testingTaskResource.setTaskState(CANCELED);
            poll(() -> remoteTask.getTaskStatus().state() == CANCELED);
            poll(() -> remoteTask.getTaskInfo().taskStatus().state() == CANCELED);
            assertThat(remoteTask.getTaskStatus().failures()).isEmpty();
            waitUntilIdle(lastActivityNanos);
        }
        finally {
            httpRemoteTaskFactory.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testRejectedExecutionWhenVersionIsHigh()
            throws Exception
    {
        runTest(FailureScenario.TASK_MISMATCH_WHEN_VERSION_IS_HIGH);
    }

    @Test
    @Timeout(30)
    public void testRejectedExecution()
            throws Exception
    {
        runTest(FailureScenario.REJECTED_EXECUTION);
    }

    @Test
    @Timeout(30)
    public void testRegular()
            throws Exception
    {
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, FailureScenario.NO_FAILURE);

        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource);

        HttpRemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());
        // an unregistered query exchanges no runtime constraints
        assertThat(remoteTask.getRuntimeConstraintFetcher()).isEmpty();

        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
        remoteTask.start();

        remoteTask.addSplits(ImmutableMultimap.of(TABLE_SCAN_NODE_ID, new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit())));
        poll(() -> testingTaskResource.getTaskSplitAssignment(TABLE_SCAN_NODE_ID) != null);
        poll(() -> testingTaskResource.getTaskSplitAssignment(TABLE_SCAN_NODE_ID).getSplits().size() == 1);

        remoteTask.noMoreSplits(TABLE_SCAN_NODE_ID);
        poll(() -> testingTaskResource.getTaskSplitAssignment(TABLE_SCAN_NODE_ID).isNoMoreSplits());

        remoteTask.cancel();
        poll(() -> remoteTask.getTaskStatus().state().isDone());
        poll(() -> remoteTask.getTaskInfo().taskStatus().state().isDone());
        assertThat(testingTaskResource.getRuntimeConstraintUpdates()).isEmpty();

        httpRemoteTaskFactory.stop();
    }

    @Test
    @Timeout(30)
    public void testTaskUpdateResponsesPostponeTaskInfoFetch()
            throws Exception
    {
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, FailureScenario.NO_FAILURE);
        TaskManagerConfig taskManagerConfig = new TaskManagerConfig()
                .setStatusRefreshMaxWait(TASK_MANAGER_CONFIG.getStatusRefreshMaxWait())
                .setInfoUpdateInterval(new Duration(1, MINUTES));

        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource, createDynamicFilterService(), new QueryManagerConfig(), taskManagerConfig);

        RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());
        long initialVersion = remoteTask.getTaskInfo().taskStatus().version();

        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
        remoteTask.start();

        remoteTask.addSplits(ImmutableMultimap.of(TABLE_SCAN_NODE_ID, new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit())));
        poll(() -> testingTaskResource.getTaskSplitAssignment(TABLE_SCAN_NODE_ID) != null);
        poll(() -> remoteTask.getTaskInfo().taskStatus().version() > initialVersion);

        remoteTask.cancel();
        poll(() -> remoteTask.getTaskInfo().taskStatus().state().isDone());
        assertThat(testingTaskResource.getTaskInfoFetchCounter()).isEqualTo(0);

        httpRemoteTaskFactory.stop();
    }

    @Test
    @Timeout(30)
    public void testTaskStuckTerminatingIsFailedAfterTerminationTimeout()
            throws Exception
    {
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, FailureScenario.STUCK_TERMINATING);
        TaskManagerConfig taskManagerConfig = new TaskManagerConfig()
                .setStatusRefreshMaxWait(TASK_MANAGER_CONFIG.getStatusRefreshMaxWait())
                .setInfoUpdateInterval(TASK_MANAGER_CONFIG.getInfoUpdateInterval())
                .setTaskTerminationTimeout(new Duration(1, SECONDS));

        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource, createDynamicFilterService(), new QueryManagerConfig(), taskManagerConfig);
        RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());

        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
        remoteTask.start();

        remoteTask.cancel();
        // the worker accepted the cancel, but keeps reporting an identical CANCELING status
        poll(() -> remoteTask.getTaskStatus().state() == TaskState.CANCELING);

        // the coordinator gives up waiting for the termination and fails the task locally
        poll(() -> remoteTask.getTaskStatus().state().isDone());
        TaskStatus taskStatus = remoteTask.getTaskStatus();
        assertThat(taskStatus.state()).isEqualTo(FAILED);
        ExecutionFailureInfo failure = taskStatus.failures().getFirst();
        assertThat(failure.errorCode()).isEqualTo(REMOTE_TASK_ERROR.toErrorCode());
        assertThat(failure.message()).contains("failed to terminate after");

        // the worker never reports a final state, so the final task info must be derived from the local task status
        poll(() -> remoteTask.getTaskInfo().taskStatus().state().isDone());
        assertThat(remoteTask.getTaskInfo().taskStatus().state()).isEqualTo(FAILED);

        httpRemoteTaskFactory.stop();
    }

    @Test
    @Timeout(30)
    public void testCancelPausesPollsUntilCancelingThenResumesAndCompletes()
            throws Exception
    {
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, FailureScenario.STUCK_TERMINATING);
        TaskManagerConfig taskManagerConfig = new TaskManagerConfig()
                .setStatusRefreshMaxWait(TASK_MANAGER_CONFIG.getStatusRefreshMaxWait())
                .setInfoUpdateInterval(new Duration(50, MILLISECONDS))
                .setTaskTerminationTimeout(new Duration(10, SECONDS));

        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource, createDynamicFilterService(), new QueryManagerConfig(), taskManagerConfig);
        try {
            RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());
            testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
            remoteTask.start();
            poll(() -> testingTaskResource.getCreateOrUpdateCounter() == 1);
            poll(() -> testingTaskResource.getStatusRequestCounter() >= 1);

            // Delay the cancel DELETE briefly to verify polls stay paused until the worker acknowledges CANCELING
            testingTaskResource.setDeleteFailures(MAX_VALUE);
            remoteTask.cancel();
            poll(() -> !testingTaskResource.getAttemptedDeleteAborts().isEmpty());
            long pausedStatusRequests = testingTaskResource.getStatusRequestCounter();
            long pausedInfoRequests = testingTaskResource.getTaskInfoFetchCounter();
            Thread.sleep(120);
            assertThat(testingTaskResource.getStatusRequestCounter()).isEqualTo(pausedStatusRequests);
            assertThat(testingTaskResource.getTaskInfoFetchCounter()).isEqualTo(pausedInfoRequests);

            // Once the worker acknowledges CANCELING, status and info polling resume until termination finishes as CANCELED
            testingTaskResource.setDeleteFailures(0);
            poll(() -> remoteTask.getTaskStatus().state() == CANCELING);
            poll(() -> testingTaskResource.getStatusRequestCounter() > pausedStatusRequests);
            poll(() -> testingTaskResource.getTaskInfoFetchCounter() > pausedInfoRequests);

            testingTaskResource.setTaskState(CANCELED);
            poll(() -> remoteTask.getTaskStatus().state() == CANCELED);
            poll(() -> remoteTask.getTaskInfo().taskStatus().state() == CANCELED);

            waitUntilIdle(lastActivityNanos);
        }
        finally {
            httpRemoteTaskFactory.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testStartAfterTermination()
            throws Exception
    {
        TaskManagerConfig taskManagerConfig = new TaskManagerConfig()
                .setStatusRefreshMaxWait(TASK_MANAGER_CONFIG.getStatusRefreshMaxWait())
                .setInfoUpdateInterval(new Duration(50, MILLISECONDS))
                .setTaskTerminationTimeout(new Duration(10, SECONDS));

        // 1. cancel() before start(): worker returns CANCELING, and start() skips task-creation POST and starts status/info polling
        AtomicLong cancelActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource cancelResource = new TestingTaskResource(cancelActivityNanos, FailureScenario.STUCK_TERMINATING);
        HttpRemoteTaskFactory cancelFactory = createHttpRemoteTaskFactory(cancelResource, createDynamicFilterService(), new QueryManagerConfig(), taskManagerConfig);
        try {
            RemoteTask remoteTask = createRemoteTask(cancelFactory, ImmutableSet.of());
            cancelResource.setInitialTaskInfo(remoteTask.getTaskInfo());

            remoteTask.cancel();
            poll(() -> remoteTask.getTaskStatus().state() == CANCELING);
            assertThat(cancelResource.getCreateOrUpdateCounter()).isZero();
            assertThat(cancelResource.getStatusRequestCounter()).isZero();
            assertThat(cancelResource.getTaskInfoFetchCounter()).isZero();

            remoteTask.start();
            poll(() -> cancelResource.getStatusRequestCounter() >= 1);
            poll(() -> cancelResource.getTaskInfoFetchCounter() >= 1);
            assertThat(cancelResource.getCreateOrUpdateCounter()).isZero();

            cancelResource.setTaskState(CANCELED);
            poll(() -> remoteTask.getTaskStatus().state() == CANCELED);
            poll(() -> remoteTask.getTaskInfo().taskStatus().state() == CANCELED);
            waitUntilIdle(cancelActivityNanos);
        }
        finally {
            cancelFactory.stop();
        }

        // 2. failLocallyImmediately() before start(): worker returns ABORTING on cleanup, and start() starts TaskInfoFetcher until final info arrives
        AtomicLong failActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource failResource = new TestingTaskResource(failActivityNanos, FailureScenario.STUCK_TERMINATING);
        HttpRemoteTaskFactory failFactory = createHttpRemoteTaskFactory(failResource, createDynamicFilterService(), new QueryManagerConfig(), taskManagerConfig);
        try {
            RemoteTask remoteTask = createRemoteTask(failFactory, ImmutableSet.of());
            failResource.setInitialTaskInfo(remoteTask.getTaskInfo());

            remoteTask.failLocallyImmediately(new RuntimeException("failed before start"));
            poll(() -> failResource.getTaskState() == ABORTING);
            assertThat(remoteTask.getTaskStatus().state()).isEqualTo(FAILED);
            assertThat(remoteTask.getTaskInfo().taskStatus().state().isDone()).isFalse();
            assertThat(failResource.getCreateOrUpdateCounter()).isZero();
            assertThat(failResource.getTaskInfoFetchCounter()).isZero();

            remoteTask.start();
            poll(() -> failResource.getTaskInfoFetchCounter() >= 1);
            assertThat(failResource.getCreateOrUpdateCounter()).isZero();

            failResource.setTaskState(ABORTED);
            poll(() -> remoteTask.getTaskInfo().taskStatus().state() == FAILED);
            waitUntilIdle(failActivityNanos);
        }
        finally {
            failFactory.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testCancelWhenDeleteTimesOutStopsPollsAndRetriesCleanup()
            throws Exception
    {
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, FailureScenario.NO_FAILURE);
        TaskManagerConfig taskManagerConfig = new TaskManagerConfig()
                .setStatusRefreshMaxWait(new Duration(5, SECONDS))
                .setInfoUpdateInterval(new Duration(100, MILLISECONDS))
                .setTaskTerminationTimeout(new Duration(500, MILLISECONDS));
        QueryManagerConfig queryManagerConfig = new QueryManagerConfig()
                .setRemoteTaskMaxErrorDuration(new Duration(10, SECONDS));
        RemoteTaskStats remoteTaskStats = new RemoteTaskStats();
        ExecutorService httpClientExecutor = newCachedThreadPool(daemonThreadsNamed("test-http-remote-task-%s"));

        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(
                testingTaskResource,
                createDynamicFilterService(),
                queryManagerConfig,
                taskManagerConfig,
                remoteTaskStats,
                Optional.of(httpClientExecutor));
        try {
            RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());

            testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
            remoteTask.start();
            poll(() -> testingTaskResource.getCreateOrUpdateCounter() == 1);
            // Wait until GET /status is actively parked on the worker so cancel() cancels an in-flight request
            poll(() -> testingTaskResource.getInFlightStatusRequests() == 1);

            long failuresBeforeCancel = remoteTaskStats.getRequestFailure();
            testingTaskResource.setDeleteFailures(MAX_VALUE);
            remoteTask.cancel();

            // In-flight GET /status is cancelled without counting as a request failure, and initial DELETE uses abort=false
            poll(() -> testingTaskResource.getInFlightStatusRequests() == 0);
            poll(() -> !testingTaskResource.getAttemptedDeleteAborts().isEmpty());
            assertThat(remoteTaskStats.getRequestFailure()).isEqualTo(failuresBeforeCancel);
            assertThat(testingTaskResource.getAttemptedDeleteAborts()).containsOnly(false);

            long statusRequestsAfterCancel = testingTaskResource.getStatusRequestCounter();
            long infoFetchesAfterCancel = testingTaskResource.getTaskInfoFetchCounter();

            // Termination timeout starts on cancel() without waiting for worker acknowledgement, finalizing both status and info
            poll(() -> remoteTask.getTaskStatus().state().isDone());
            poll(() -> remoteTask.getTaskInfo().taskStatus().state().isDone());
            assertThat(remoteTask.getTaskStatus().state()).isEqualTo(FAILED);
            assertThat(remoteTask.getTaskInfo().taskStatus().state()).isEqualTo(FAILED);
            ExecutionFailureInfo failure = remoteTask.getTaskStatus().failures().getFirst();
            assertThat(failure.errorCode()).isEqualTo(REMOTE_TASK_ERROR.toErrorCode());
            assertThat(failure.message()).contains("failed to terminate after");

            // Coordinator polls stayed paused while cancel was unacknowledged, so worker heartbeat was not refreshed
            assertThat(testingTaskResource.getStatusRequestCounter()).isEqualTo(statusRequestsAfterCancel);
            assertThat(testingTaskResource.getTaskInfoFetchCounter()).isEqualTo(infoFetchesAfterCancel);
            assertThat(testingTaskResource.getDeletedNodeInstanceIds()).isEmpty();

            // Final cleanup (DELETE?abort=true) supersedes the initial cancel loop and continues retrying after local FAILED finalization
            poll(() -> testingTaskResource.getAttemptedDeleteAborts().contains(true));
            testingTaskResource.setDeleteFailures(0);
            poll(() -> !testingTaskResource.getDeletedNodeInstanceIds().isEmpty());
            assertThat(testingTaskResource.getTaskState()).isEqualTo(ABORTED);

            waitUntilIdle(lastActivityNanos);
        }
        finally {
            httpRemoteTaskFactory.stop();
            httpClientExecutor.shutdownNow();
        }
    }

    @Test
    @Timeout(30)
    public void testFailLocallyImmediatelyKeepsTaskInfoPollingUntilFinalInfo()
            throws Exception
    {
        // Regression guard ensuring the termination stop calls do not stop TaskInfoFetcher on the local-failure path
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, FailureScenario.STUCK_TERMINATING);
        TaskManagerConfig taskManagerConfig = new TaskManagerConfig()
                .setStatusRefreshMaxWait(TASK_MANAGER_CONFIG.getStatusRefreshMaxWait())
                .setInfoUpdateInterval(new Duration(100, MILLISECONDS));

        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource, createDynamicFilterService(), new QueryManagerConfig(), taskManagerConfig);
        try {
            RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());

            testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
            remoteTask.start();
            poll(() -> testingTaskResource.getCreateOrUpdateCounter() == 1);

            remoteTask.failLocallyImmediately(new RuntimeException("local failure"));
            assertThat(remoteTask.getTaskStatus().state()).isEqualTo(FAILED);

            // Cleanup DELETE returns ABORTING while worker drivers exit; TaskInfoFetcher must keep polling until final TaskInfo arrives
            poll(() -> testingTaskResource.getTaskState() == ABORTING);
            long infoFetchesWhenAborting = testingTaskResource.getTaskInfoFetchCounter();
            poll(() -> testingTaskResource.getTaskInfoFetchCounter() > infoFetchesWhenAborting);
            assertThat(remoteTask.getTaskInfo().taskStatus().state().isDone()).isFalse();

            testingTaskResource.setTaskState(ABORTED);
            poll(() -> remoteTask.getTaskInfo().taskStatus().state().isDone());
            assertThat(remoteTask.getTaskInfo().taskStatus().state()).isEqualTo(FAILED);

            waitUntilIdle(lastActivityNanos);
        }
        finally {
            httpRemoteTaskFactory.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testFailLocallyImmediatelyForcesFinalTaskInfoOnTerminationTimeout()
            throws Exception
    {
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, FailureScenario.STUCK_TERMINATING);
        TaskManagerConfig taskManagerConfig = new TaskManagerConfig()
                .setStatusRefreshMaxWait(TASK_MANAGER_CONFIG.getStatusRefreshMaxWait())
                .setInfoUpdateInterval(new Duration(100, MILLISECONDS))
                .setTaskTerminationTimeout(new Duration(500, MILLISECONDS));

        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource, createDynamicFilterService(), new QueryManagerConfig(), taskManagerConfig);
        try {
            RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());

            testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
            remoteTask.start();
            poll(() -> testingTaskResource.getCreateOrUpdateCounter() == 1);

            remoteTask.failLocallyImmediately(new RuntimeException("local failure"));
            assertThat(remoteTask.getTaskStatus().state()).isEqualTo(FAILED);
            poll(() -> testingTaskResource.getTaskState() == ABORTING);

            // Worker stays stuck in ABORTING; termination timer must bound the wait and force final TaskInfo
            poll(() -> remoteTask.getTaskInfo().taskStatus().state().isDone());
            assertThat(remoteTask.getTaskInfo().taskStatus().state()).isEqualTo(FAILED);
        }
        finally {
            httpRemoteTaskFactory.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testDynamicFilterFetcherFailure()
            throws Exception
    {
        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol1 = symbolAllocator.newSymbol("DF_SYMBOL1", BIGINT);
        Reference df1 = symbol1.toSymbolReference();
        DynamicFilterId filterId1 = new DynamicFilterId("df1");
        Map<DynamicFilterId, Domain> domain = ImmutableMap.of(filterId1, Domain.singleValue(BIGINT, 1L));
        ColumnHandle handle1 = new TestingColumnHandle("column1");
        QueryId queryId = new QueryId("test");

        TestingTaskResource testingTaskResource = new TestingTaskResource(new AtomicLong(System.nanoTime()), FailureScenario.NO_FAILURE);
        DynamicFilterService dynamicFilterService = new DynamicFilterService(
                PLANNER_CONTEXT.getMetadata(),
                PLANNER_CONTEXT.getFunctionManager(),
                PLANNER_CONTEXT.getTypeManager(),
                new DynamicFilterConfig());
        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(
                testingTaskResource,
                dynamicFilterService,
                new QueryManagerConfig().setRemoteTaskMaxErrorDuration(new Duration(2, SECONDS)));
        HttpRemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());
        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());

        dynamicFilterService.registerQuery(
                queryId,
                TEST_SESSION,
                ImmutableSet.of(filterId1),
                ImmutableSet.of(filterId1),
                ImmutableSet.of());
        dynamicFilterService.stageCannotScheduleMoreTasks(new StageId(queryId, 1), 0, 1);
        DynamicFilter dynamicFilter = dynamicFilterService.createDynamicFilter(
                queryId,
                new PlanNodeId("scan"),
                ImmutableList.of(new DynamicFilters.Descriptor(filterId1, df1)),
                ImmutableMap.of(symbol1, handle1));

        remoteTask.start();

        // make sure fetching of DF retries requests
        testingTaskResource.setDynamicFilterFailure(new RuntimeException("DF fetch failed"), 1);
        testingTaskResource.setDynamicFilterDomains(new VersionedDynamicFilterDomains(1L, domain));
        dynamicFilter.isBlocked().get();
        assertThat(testingTaskResource.getDynamicFiltersFetchCounter())
                .describedAs(testingTaskResource.getDynamicFiltersFetchRequests().toString())
                .isGreaterThanOrEqualTo(2L);
        assertThat(remoteTask.getDynamicFiltersFetcher().isRunning()).isTrue();

        // make sure server failures while fetching dynamic filters cause task to fail
        testingTaskResource.setDynamicFilterFailure(new RuntimeException("DF fetch failed"), MAX_VALUE);
        testingTaskResource.setDynamicFilterDomains(new VersionedDynamicFilterDomains(2L, domain));
        assertEventually(new Duration(30, SECONDS), () -> assertThat(remoteTask.getTaskStatus().state()).isEqualTo(FAILED));
        assertThat(remoteTask.getDynamicFiltersFetcher().isRunning()).isFalse();

        httpRemoteTaskFactory.stop();
    }

    @Test
    @Timeout(30)
    public void testDynamicFilterFetcherVersionMismatch()
            throws Exception
    {
        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol1 = symbolAllocator.newSymbol("DF_SYMBOL1", BIGINT);
        Reference df1 = symbol1.toSymbolReference();
        DynamicFilterId filterId1 = new DynamicFilterId("df1");
        Map<DynamicFilterId, Domain> domain = ImmutableMap.of(filterId1, Domain.singleValue(BIGINT, 1L));
        ColumnHandle handle1 = new TestingColumnHandle("column1");
        QueryId queryId = new QueryId("test");

        TestingTaskResource testingTaskResource = new TestingTaskResource(new AtomicLong(System.nanoTime()), FailureScenario.NO_FAILURE);
        DynamicFilterService dynamicFilterService = new DynamicFilterService(
                PLANNER_CONTEXT.getMetadata(),
                PLANNER_CONTEXT.getFunctionManager(),
                PLANNER_CONTEXT.getTypeManager(),
                new DynamicFilterConfig());
        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource, dynamicFilterService);
        HttpRemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());
        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());

        dynamicFilterService.registerQuery(
                queryId,
                TEST_SESSION,
                ImmutableSet.of(filterId1),
                ImmutableSet.of(filterId1),
                ImmutableSet.of());
        dynamicFilterService.stageCannotScheduleMoreTasks(new StageId(queryId, 1), 0, 1);
        DynamicFilter dynamicFilter = dynamicFilterService.createDynamicFilter(
                queryId,
                new PlanNodeId("scan"),
                ImmutableList.of(new DynamicFilters.Descriptor(filterId1, df1)),
                ImmutableMap.of(symbol1, handle1));

        remoteTask.start();

        testingTaskResource.setDynamicFilterDomains(new VersionedDynamicFilterDomains(1L, domain));
        dynamicFilter.isBlocked().get();
        assertThat(remoteTask.getDynamicFiltersFetcher().isRunning()).isTrue();

        // make sure getting older DF version after newer version was observed causes task to fail
        remoteTask.getDynamicFiltersFetcher().updateDynamicFiltersVersionAndFetchIfNecessary(10L);
        assertEventually(new Duration(30, SECONDS), () -> assertThat(remoteTask.getTaskStatus().state()).isEqualTo(FAILED));
        assertThat(remoteTask.getDynamicFiltersFetcher().isRunning()).isFalse();

        httpRemoteTaskFactory.stop();
    }

    @Test
    @Timeout(30)
    public void testDynamicFilters()
            throws Exception
    {
        DynamicFilterId filterId1 = new DynamicFilterId("df1");
        DynamicFilterId filterId2 = new DynamicFilterId("df2");
        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol1 = symbolAllocator.newSymbol("DF_SYMBOL1", BIGINT);
        Symbol symbol2 = symbolAllocator.newSymbol("DF_SYMBOL2", BIGINT);
        Reference df1 = symbol1.toSymbolReference();
        Reference df2 = symbol2.toSymbolReference();
        ColumnHandle handle1 = new TestingColumnHandle("column1");
        ColumnHandle handle2 = new TestingColumnHandle("column2");
        QueryId queryId = new QueryId("test");

        TestingTaskResource testingTaskResource = new TestingTaskResource(new AtomicLong(System.nanoTime()), FailureScenario.NO_FAILURE);
        DynamicFilterService dynamicFilterService = new DynamicFilterService(
                PLANNER_CONTEXT.getMetadata(),
                PLANNER_CONTEXT.getFunctionManager(),
                PLANNER_CONTEXT.getTypeManager(),
                new DynamicFilterConfig());
        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource, dynamicFilterService);
        RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());

        Map<DynamicFilterId, Domain> initialDomain = ImmutableMap.of(
                filterId1, Domain.singleValue(BIGINT, 1L));
        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
        testingTaskResource.setDynamicFilterDomains(new VersionedDynamicFilterDomains(1L, initialDomain));
        dynamicFilterService.registerQuery(
                queryId,
                TEST_SESSION,
                ImmutableSet.of(filterId1, filterId2),
                ImmutableSet.of(filterId1, filterId2),
                ImmutableSet.of());
        dynamicFilterService.stageCannotScheduleMoreTasks(new StageId(queryId, 1), 0, 1);

        DynamicFilter dynamicFilter = dynamicFilterService.createDynamicFilter(
                queryId,
                new PlanNodeId("scan"),
                ImmutableList.of(
                        new DynamicFilters.Descriptor(filterId1, df1),
                        new DynamicFilters.Descriptor(filterId2, df2)),
                ImmutableMap.of(
                        symbol1, handle1,
                        symbol2, handle2));

        // make sure initial dynamic filters are collected
        CompletableFuture<?> future = dynamicFilter.isBlocked();
        remoteTask.start();
        future.get();

        assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                handle1, Domain.singleValue(BIGINT, 1L))));
        assertThat(testingTaskResource.getDynamicFiltersFetchCounter()).isEqualTo(1);

        // make sure dynamic filters are not collected for every status update
        assertEventually(
                new Duration(15, SECONDS),
                () -> assertThat(testingTaskResource.getStatusFetchCounter()).isGreaterThanOrEqualTo(3L));
        assertThat(testingTaskResource.getDynamicFiltersFetchCounter())
                .describedAs(testingTaskResource.getDynamicFiltersFetchRequests().toString())
                .isEqualTo(1L);

        future = dynamicFilter.isBlocked();
        testingTaskResource.setDynamicFilterDomains(new VersionedDynamicFilterDomains(
                2L,
                ImmutableMap.of(filterId2, Domain.singleValue(BIGINT, 2L))));
        future.get();
        assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                handle1, Domain.singleValue(BIGINT, 1L),
                handle2, Domain.singleValue(BIGINT, 2L))));
        assertThat(testingTaskResource.getDynamicFiltersFetchCounter())
                .describedAs(testingTaskResource.getDynamicFiltersFetchRequests().toString())
                .isEqualTo(2L);
        assertThat(testingTaskResource.getStatusFetchCounter()).isGreaterThanOrEqualTo(4L);

        httpRemoteTaskFactory.stop();
    }

    @Test
    @Timeout(30)
    public void testDynamicFiltersFetchedWhenTaskFinishes()
            throws Exception
    {
        // Regression guard ensuring cleanUpTask(FINISHED) and post-finish abort()/cancel() calls do not stop DynamicFiltersFetcher
        DynamicFilterId filterId = new DynamicFilterId("df1");
        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol = symbolAllocator.newSymbol("DF_SYMBOL", BIGINT);
        Reference df = symbol.toSymbolReference();
        ColumnHandle handle = new TestingColumnHandle("column1");
        QueryId queryId = new QueryId("test");

        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, FailureScenario.NO_FAILURE);
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource, dynamicFilterService);
        try {
            RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());
            AtomicBoolean postFinishTerminationCalled = new AtomicBoolean();
            // Simulate schedulers (such as FTE StagePartition.taskFinished or SqlStage.finish) calling abort/cancel once a build task finishes
            remoteTask.addFinalTaskInfoListener(_ -> {
                remoteTask.abort();
                remoteTask.cancel();
                postFinishTerminationCalled.set(true);
            });

            testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
            dynamicFilterService.registerQuery(
                    queryId,
                    TEST_SESSION,
                    ImmutableSet.of(filterId),
                    ImmutableSet.of(filterId),
                    ImmutableSet.of());
            dynamicFilterService.stageCannotScheduleMoreTasks(new StageId(queryId, 1), 0, 1);
            DynamicFilter dynamicFilter = dynamicFilterService.createDynamicFilter(
                    queryId,
                    new PlanNodeId("scan"),
                    ImmutableList.of(new DynamicFilters.Descriptor(filterId, df)),
                    ImmutableMap.of(symbol, handle));

            CompletableFuture<?> blockedFuture = dynamicFilter.isBlocked();
            remoteTask.start();
            poll(() -> testingTaskResource.getCreateOrUpdateCounter() == 1);

            // Reject GET /dynamicfilters until finalization and post-finish abort()/cancel() have executed
            testingTaskResource.setDynamicFilterBlocked(() -> !postFinishTerminationCalled.get());
            testingTaskResource.setDynamicFilterDomains(new VersionedDynamicFilterDomains(
                    1L,
                    ImmutableMap.of(filterId, Domain.singleValue(BIGINT, 42L))));
            testingTaskResource.setTaskState(FINISHED);

            blockedFuture.get();
            assertThat(postFinishTerminationCalled.get()).isTrue();
            assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                    handle, Domain.singleValue(BIGINT, 42L))));
            poll(() -> remoteTask.getTaskInfo().taskStatus().state() == FINISHED);

            waitUntilIdle(lastActivityNanos);
        }
        finally {
            httpRemoteTaskFactory.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testFailRemotelyRestartsFetchersWhenTaskAlreadyFinished()
            throws Exception
    {
        DynamicFilterId filterId = new DynamicFilterId("df1");
        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol = symbolAllocator.newSymbol("DF_SYMBOL", BIGINT);
        Reference df = symbol.toSymbolReference();
        ColumnHandle handle = new TestingColumnHandle("column1");
        QueryId queryId = new QueryId("test");

        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, FailureScenario.NO_FAILURE);
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        RuntimeConstraintPayloadStore payloadStore = new RuntimeConstraintPayloadStore(new BaseTestSqlTaskManager.MockLocationFactory());
        RuntimeConstraintService runtimeConstraintService = new RuntimeConstraintService(new DynamicFilterConfig(), payloadStore);
        Session session = bloomFilterSession();
        runtimeConstraintService.registerQuery(session, ImmutableSet.of());
        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(
                testingTaskResource,
                dynamicFilterService,
                new QueryManagerConfig(),
                TASK_MANAGER_CONFIG,
                new RemoteTaskStats(),
                Optional.empty(),
                runtimeConstraintService,
                payloadStore);
        try {
            HttpRemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of(), session);
            testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
            dynamicFilterService.registerQuery(
                    queryId,
                    TEST_SESSION,
                    ImmutableSet.of(filterId),
                    ImmutableSet.of(filterId),
                    ImmutableSet.of());
            dynamicFilterService.stageCannotScheduleMoreTasks(new StageId(queryId, 1), 0, 1);
            DynamicFilter dynamicFilter = dynamicFilterService.createDynamicFilter(
                    queryId,
                    new PlanNodeId("scan"),
                    ImmutableList.of(new DynamicFilters.Descriptor(filterId, df)),
                    ImmutableMap.of(symbol, handle));

            CompletableFuture<?> blockedFuture = dynamicFilter.isBlocked();
            remoteTask.start();
            poll(() -> testingTaskResource.getCreateOrUpdateCounter() == 1);

            // Hold /fail while failRemotely pauses the fetchers on a task the coordinator still sees as non-done
            testingTaskResource.setFailFailures(MAX_VALUE);
            remoteTask.failRemotely(new RuntimeException("low memory killer"));
            assertThat(remoteTask.getDynamicFiltersFetcher().isRunning()).isFalse();
            assertThat(remoteTask.getRuntimeConstraintFetcher().orElseThrow().isRunning()).isFalse();

            // Worker finishes with a new dynamic filter domain before /fail lands, so /fail returns FINISHED
            testingTaskResource.setDynamicFilterDomains(new VersionedDynamicFilterDomains(
                    1L,
                    ImmutableMap.of(filterId, Domain.singleValue(BIGINT, 42L))));
            testingTaskResource.setTaskState(FINISHED);
            testingTaskResource.setFailFailures(0);

            blockedFuture.get();
            assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                    handle, Domain.singleValue(BIGINT, 42L))));
            poll(() -> remoteTask.getTaskInfo().taskStatus().state() == FINISHED);
            // the contributions of a finished task are still read
            poll(() -> remoteTask.getRuntimeConstraintFetcher().orElseThrow().isRunning());

            waitUntilIdle(lastActivityNanos);
        }
        finally {
            httpRemoteTaskFactory.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testOutboundDynamicFilters()
            throws Exception
    {
        DynamicFilterId filterId1 = new DynamicFilterId("df1");
        DynamicFilterId filterId2 = new DynamicFilterId("df2");
        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol1 = symbolAllocator.newSymbol("DF_SYMBOL1", BIGINT);
        Symbol symbol2 = symbolAllocator.newSymbol("DF_SYMBOL2", BIGINT);
        Reference df1 = symbol1.toSymbolReference();
        Reference df2 = symbol2.toSymbolReference();
        ColumnHandle handle1 = new TestingColumnHandle("column1");
        ColumnHandle handle2 = new TestingColumnHandle("column2");
        QueryId queryId = new QueryId("test");

        TestingTaskResource testingTaskResource = new TestingTaskResource(new AtomicLong(System.nanoTime()), FailureScenario.NO_FAILURE);
        DynamicFilterService dynamicFilterService = new DynamicFilterService(
                PLANNER_CONTEXT.getMetadata(),
                PLANNER_CONTEXT.getFunctionManager(),
                PLANNER_CONTEXT.getTypeManager(),
                new DynamicFilterConfig());
        dynamicFilterService.registerQuery(
                queryId,
                TEST_SESSION,
                ImmutableSet.of(filterId1, filterId2),
                ImmutableSet.of(filterId1, filterId2),
                ImmutableSet.of());
        dynamicFilterService.stageCannotScheduleMoreTasks(new StageId(queryId, 1), 0, 1);

        DynamicFilter dynamicFilter = dynamicFilterService.createDynamicFilter(
                queryId,
                new PlanNodeId("scan"),
                ImmutableList.of(
                        new DynamicFilters.Descriptor(filterId1, df1),
                        new DynamicFilters.Descriptor(filterId2, df2)),
                ImmutableMap.of(
                        symbol1, handle1,
                        symbol2, handle2));

        // make sure initial dynamic filter is collected
        CompletableFuture<?> future = dynamicFilter.isBlocked();
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(new StageId(queryId.id(), 1), 1, 0),
                ImmutableMap.of(filterId1, Domain.singleValue(BIGINT, 1L)));
        future.get();
        assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                handle1, Domain.singleValue(BIGINT, 1L))));

        // Create remote task after dynamic filter is created to simulate new nodes joining
        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource, dynamicFilterService);
        RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of(filterId1, filterId2));
        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
        remoteTask.start();
        assertEventually(
                new Duration(10, SECONDS),
                () -> assertThat(testingTaskResource.getDynamicFiltersSentCounter()).isEqualTo(1L));
        assertThat(testingTaskResource.getCreateOrUpdateCounter()).isEqualTo(1L);

        // schedule a couple of splits to trigger task updates
        addSplit(remoteTask, testingTaskResource, 1);
        addSplit(remoteTask, testingTaskResource, 2);
        // make sure dynamic filter was sent in task updates only once
        assertThat(testingTaskResource.getDynamicFiltersSentCounter()).isEqualTo(1L);
        assertThat(testingTaskResource.getCreateOrUpdateCounter()).isEqualTo(3L);
        assertThat(testingTaskResource.getLatestDynamicFilterFromCoordinator()).isEqualTo(ImmutableMap.of(filterId1, Domain.singleValue(BIGINT, 1L)));

        future = dynamicFilter.isBlocked();
        dynamicFilterService.addTaskDynamicFilters(
                new TaskId(new StageId(queryId.id(), 1), 1, 0),
                ImmutableMap.of(filterId2, Domain.singleValue(BIGINT, 2L)));
        future.get();
        assertThat(dynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                handle1, Domain.singleValue(BIGINT, 1L),
                handle2, Domain.singleValue(BIGINT, 2L))));

        // dynamic filter should be sent even though there were no further splits scheduled
        assertEventually(
                new Duration(10, SECONDS),
                () -> assertThat(testingTaskResource.getDynamicFiltersSentCounter()).isEqualTo(2L));
        assertThat(testingTaskResource.getCreateOrUpdateCounter()).isEqualTo(4L);
        // previously sent dynamic filter should not be repeated
        assertThat(testingTaskResource.getLatestDynamicFilterFromCoordinator()).isEqualTo(ImmutableMap.of(filterId2, Domain.singleValue(BIGINT, 2L)));

        httpRemoteTaskFactory.stop();
    }

    @Test
    @Timeout(30)
    public void testRuntimeConstraintTransport()
            throws Exception
    {
        TestingTaskResource testingTaskResource = new TestingTaskResource(new AtomicLong(System.nanoTime()), FailureScenario.NO_FAILURE);
        RuntimeConstraintPayloadStore payloadStore = new RuntimeConstraintPayloadStore(new BaseTestSqlTaskManager.MockLocationFactory());
        RuntimeConstraintService service = new RuntimeConstraintService(new DynamicFilterConfig(), payloadStore);
        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(
                testingTaskResource,
                createDynamicFilterService(),
                new QueryManagerConfig(),
                TASK_MANAGER_CONFIG,
                new RemoteTaskStats(),
                Optional.empty(),
                service,
                payloadStore);

        // a query with retries is never registered, since its attempts would need separate generations, so its tasks
        // exchange no runtime constraints
        Session retrySession = testSessionBuilder()
                .setQueryId(new QueryId("test"))
                .setSystemProperty(ENABLE_BLOOM_DYNAMIC_FILTERING, "true")
                .setSystemProperty(RETRY_POLICY, "TASK")
                .build();
        service.registerQuery(retrySession, ImmutableSet.of());
        assertThat(createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of(), retrySession).getRuntimeConstraintFetcher()).isEmpty();

        Session session = bloomFilterSession();
        service.registerQuery(session, ImmutableSet.of());
        HttpRemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of(), session);
        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
        remoteTask.start();

        // the coordinator fetches the contribution the task reports, and acknowledges it in the next task update
        RuntimeConstraintContributionBatch contributions = new RuntimeConstraintContributionBatch(
                RuntimeConstraintProtocol.CURRENT_FORMAT_VERSION,
                1,
                0,
                ImmutableList.of(new RuntimeConstraintContribution(
                        new ProducerGroupId("join"),
                        new ProducerBindingId("join"),
                        2,
                        0,
                        bloomFilter(11),
                        OptionalLong.empty())));
        testingTaskResource.setRuntimeConstraintContributions(contributions);
        assertEventually(new Duration(10, SECONDS), () -> assertThat(testingTaskResource.getRuntimeConstraintContributionAcknowledgement()).isEqualTo(1));

        // a snapshot is sent once as a reference to its payload in the store; the task's acknowledgement releases the
        // reference, while the store keeps the payload for other tasks
        RuntimeConstraintSnapshot snapshot = RuntimeConstraintSnapshot.finalSnapshot(new RuntimeConstraintId("join"), 0, 1, RuntimeConstraintPayloadStore.publishedForm(bloomFilter(13)));
        remoteTask.addRuntimeConstraintSnapshots(ImmutableList.of(snapshot));
        RuntimeConstraintSnapshotReference reference = payloadStore.publish(session.getQueryId(), snapshot).orElseThrow();
        assertEventually(new Duration(10, SECONDS), () -> assertThat(testingTaskResource.getRuntimeConstraintUpdates())
                .singleElement()
                .satisfies(updates -> {
                    assertThat(updates.sequence()).isEqualTo(1);
                    assertThat(updates.snapshots()).containsExactly(reference);
                }));
        assertThat(payloadStore.getPayload(session.getQueryId(), snapshot.constraintId(), snapshot.version())).isPresent();
        addSplit(remoteTask, testingTaskResource, 1);
        assertThat(testingTaskResource.getRuntimeConstraintUpdates()).hasSize(1);

        // a snapshot the store cannot serve, because the query is done, goes out disabled
        payloadStore.removeQuery(session.getQueryId());
        RuntimeConstraintSnapshot unserved = RuntimeConstraintSnapshot.finalSnapshot(new RuntimeConstraintId("unserved"), 0, 1, RuntimeConstraintPayloadStore.publishedForm(bloomFilter(17)));
        remoteTask.addRuntimeConstraintSnapshots(ImmutableList.of(unserved));
        assertEventually(new Duration(10, SECONDS), () -> assertThat(testingTaskResource.getRuntimeConstraintUpdates())
                .hasSize(2)
                .last()
                .satisfies(updates -> assertThat(updates.snapshots())
                        .containsExactly(RuntimeConstraintSnapshotReference.terminal(RuntimeConstraintSnapshot.terminal(unserved.constraintId(), 0, 1, DISABLED)))));

        // the snapshots that do not fit in one update go out in the next
        ImmutableList.Builder<RuntimeConstraintSnapshot> disabled = ImmutableList.builder();
        for (int index = 0; index < 129; index++) {
            disabled.add(RuntimeConstraintSnapshot.terminal(new RuntimeConstraintId("disabled_" + index), 0, 1, DISABLED));
        }
        remoteTask.addRuntimeConstraintSnapshots(disabled.build());
        assertEventually(new Duration(10, SECONDS), () -> assertThat(testingTaskResource.getRuntimeConstraintUpdates())
                .extracting(updates -> updates.snapshots().size())
                .containsExactly(1, 1, 128, 1));

        // nothing reads the contributions of a task that did not finish
        remoteTask.cancel();
        assertThat(remoteTask.getRuntimeConstraintFetcher().orElseThrow().isRunning()).isFalse();

        // once the done task's cleanup has run, a late snapshot is dropped rather than held for an update the task never receives
        poll(() -> remoteTask.getTaskStatus().state().isDone() &&
                remoteTask.getOutboundRuntimeConstraints().orElseThrow().getPendingBatch(Long.MAX_VALUE, Integer.MAX_VALUE).values().isEmpty());
        RuntimeConstraintSnapshot late = RuntimeConstraintSnapshot.terminal(new RuntimeConstraintId("late"), 0, 1, DISABLED);
        remoteTask.addRuntimeConstraintSnapshots(ImmutableList.of(late));
        assertThat(remoteTask.getOutboundRuntimeConstraints().orElseThrow().getPendingBatch(Long.MAX_VALUE, Integer.MAX_VALUE).values())
                .isEmpty();

        httpRemoteTaskFactory.stop();
    }

    @Test
    @Timeout(30)
    public void testSaltedKeys()
            throws Exception
    {
        SaltedKeys first = saltedKeys(1, 0, 1);
        SaltedKeys third = saltedKeys(3, 0, 1, 2);
        SaltedKeys fourth = saltedKeys(4, 0, 2);
        TestingTaskResource testingTaskResource = new TestingTaskResource(new AtomicLong(System.nanoTime()), FailureScenario.NO_FAILURE);
        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource);
        RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());
        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());

        // keys known when the task starts are part of its first update
        remoteTask.setSaltedKeys(first);
        remoteTask.start();
        assertEventually(
                new Duration(10, SECONDS),
                () -> assertThat(testingTaskResource.getSaltedKeysFromCoordinator()).containsExactly(first));
        assertThat(testingTaskResource.getCreateOrUpdateCounter()).isEqualTo(1L);

        // acknowledged keys are not repeated
        addSplit(remoteTask, testingTaskResource, 1);
        assertThat(testingTaskResource.getSaltedKeysFromCoordinator()).containsExactly(first);

        // new keys are sent even though there were no further splits scheduled
        remoteTask.setSaltedKeys(third);
        assertEventually(
                new Duration(10, SECONDS),
                () -> assertThat(testingTaskResource.getSaltedKeysFromCoordinator()).containsExactly(first, third));

        // an older version is ignored
        remoteTask.setSaltedKeys(saltedKeys(2, 0));
        addSplit(remoteTask, testingTaskResource, 2);
        assertThat(testingTaskResource.getSaltedKeysFromCoordinator()).containsExactly(first, third);

        // keys are sent again when the response to their update was lost
        poll(() -> remoteTask.getUnacknowledgedPartitionedSplitCount() == 0);
        testingTaskResource.loseTaskUpdateResponse();
        remoteTask.setSaltedKeys(fourth);
        assertEventually(
                new Duration(10, SECONDS),
                () -> assertThat(testingTaskResource.getSaltedKeysFromCoordinator()).containsExactly(first, third, fourth, fourth));

        httpRemoteTaskFactory.stop();
    }

    @Test
    @Timeout(30)
    public void testOutputSkewReportIsNotKept()
            throws Exception
    {
        OutputSkewReport report = new OutputSkewReport(100_000, ImmutableList.of(new HotKey(utf8Slice("key"), 1, 90_000)));
        TestingTaskResource testingTaskResource = new TestingTaskResource(new AtomicLong(System.nanoTime()), FailureScenario.NO_FAILURE);
        testingTaskResource.setOutputSkew(report);
        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource);
        RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());
        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());

        List<OutputSkewReport> reports = new CopyOnWriteArrayList<>();
        List<TaskStatus> statuses = new CopyOnWriteArrayList<>();
        remoteTask.setOutputSkewListener(reports::add);
        remoteTask.addStateChangeListener(statuses::add);

        // the response to the first update, statuses, a fetched task info, and the final task info all have the report
        remoteTask.start();
        poll(() -> testingTaskResource.getTaskInfoFetchCounter() > 0 && statuses.size() > 5);
        // the resource counts a fetch before the task has the response
        poll(() -> remoteTask.getTaskInfo().taskStatus().version() > TaskStatus.STARTING_VERSION);
        assertThat(remoteTask.getTaskInfo().taskStatus().outputSkew()).isEmpty();
        SettableFuture<TaskInfo> finalTaskInfo = SettableFuture.create();
        remoteTask.addFinalTaskInfoListener(finalTaskInfo::set);
        remoteTask.cancel();
        assertThat(finalTaskInfo.get().taskStatus().outputSkew()).isEmpty();
        assertThat(remoteTask.getTaskStatus().outputSkew()).isEmpty();

        assertThat(statuses).allSatisfy(status -> assertThat(status.outputSkew()).isEmpty());
        assertThat(reports).isNotEmpty().allMatch(report::equals);

        httpRemoteTaskFactory.stop();
    }

    @Test
    @Timeout(30)
    public void testJoinKeyRequests()
            throws Exception
    {
        PlanNodeId joinId = new PlanNodeId("join");
        Slice key = utf8Slice("key");
        Slice rows = utf8Slice("rows");
        TestingTaskResource testingTaskResource = new TestingTaskResource(new AtomicLong(System.nanoTime()), FailureScenario.NO_FAILURE);
        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource);
        RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());
        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
        remoteTask.start();

        testingTaskResource.setJoinKeyRows(rows);
        assertThat(remoteTask.extractJoinKey(joinId, key, ImmutableList.of(1, 0), 1000).get()).isEqualTo(ExtractedKey.extracted(rows));
        assertThat(testingTaskResource.getExtractJoinKeyRequests()).containsExactly(new ExtractJoinKeyRequest(key, ImmutableList.of(1, 0), 1000));
        testingTaskResource.setJoinKeyRows(EMPTY_SLICE);
        assertThat(remoteTask.extractJoinKey(joinId, key, ImmutableList.of(0), 1000).get()).isEqualTo(ExtractedKey.withoutRows(TOO_LARGE));

        // a slice of a larger array
        assertThat(remoteTask.installJoinKey(joinId, utf8Slice("some rows more").slice(5, 4)).get()).isEqualTo(ACCEPTED);
        assertThat(remoteTask.installJoinKey(joinId, utf8Slice("others")).get()).isEqualTo(REFUSED);

        // a rejected request does not fail the task
        testingTaskResource.setJoinKeyFailure();
        assertThatThrownBy(() -> remoteTask.extractJoinKey(joinId, key, ImmutableList.of(0), 1000).get())
                .hasCauseInstanceOf(UnexpectedResponseException.class);
        assertThatThrownBy(() -> remoteTask.installJoinKey(joinId, rows).get())
                .hasCauseInstanceOf(UnexpectedResponseException.class);
        assertThat(remoteTask.getTaskStatus().state().isTerminatingOrDone()).isFalse();

        remoteTask.cancel();
        httpRemoteTaskFactory.stop();
    }

    @ParameterizedTest
    @CsvSource({
            "GET,  /status,         OK,                    true",
            "GET,  /dynamicfilters, OK,                    true",
            // The response to a task update holds a task info
            "POST, '',              OK,                    true",
            "POST, '',              BAD_REQUEST,           false",
            "POST, '',              INTERNAL_SERVER_ERROR, true",
    })
    @Timeout(30)
    public void testFailureDoesNotQuoteTaskResponse(String method, String path, HttpStatus status, boolean json)
            throws Exception
    {
        // The hot keys in a status and the values of a dynamic filter are user data
        String key = "c2VjcmV0";
        assertThat(taskFailure(request -> request.getMethod().equals(method) && request.getUri().getPath().endsWith(path)
                ? mockResponse(status, json ? JSON_UTF_8 : PLAIN_TEXT_UTF_8, "{\"outputSkew\": \"%s\"}".formatted(key))
                : null))
                .doesNotContain(key)
                .contains("status code " + status.code());
    }

    @Test
    @Timeout(30)
    public void testFailureHasWorkerMessage()
            throws Exception
    {
        assertThat(taskFailure(_ -> mockResponse(INTERNAL_SERVER_ERROR, PLAIN_TEXT_UTF_8, "Error loading catalogs on worker")))
                .contains("but was 500", "Error loading catalogs on worker");
    }

    // The failure of a task whose worker sends these responses
    private String taskFailure(TestingHttpClient.Processor replacedResponse)
            throws Exception
    {
        TestingTaskResource testingTaskResource = new TestingTaskResource(new AtomicLong(System.nanoTime()), FailureScenario.NO_FAILURE);
        testingTaskResource.setReplacedResponse(replacedResponse);
        // A status with a new version makes the coordinator fetch the dynamic filters
        testingTaskResource.setDynamicFilterDomains(new VersionedDynamicFilterDomains(1, ImmutableMap.of()));
        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource);
        RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());
        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());

        remoteTask.start();
        poll(() -> !remoteTask.getTaskStatus().failures().isEmpty());
        String failure = getStackTraceAsString(getOnlyElement(remoteTask.getTaskStatus().failures()).toException());
        assertThat(failure).contains(remoteTask.getTaskStatus().self().toString());
        httpRemoteTaskFactory.stop();
        return failure;
    }

    private static SaltedKeys saltedKeys(long version, Integer... targetPartitions)
    {
        return new SaltedKeys(version, ImmutableList.of(new SaltedKey(utf8Slice("key"), 0, ImmutableList.copyOf(targetPartitions))));
    }

    @Test
    @Timeout(30)
    public void testRuntimeConstraintWiring()
            throws Exception
    {
        RuntimeConstraintPayloadStore payloadStore = new RuntimeConstraintPayloadStore(new BaseTestSqlTaskManager.MockLocationFactory());
        RuntimeConstraintService service = new RuntimeConstraintService(new DynamicFilterConfig(), payloadStore);
        Session session = bloomFilterSession();
        service.registerQuery(session, ImmutableSet.of());

        // the join's task reports its build side as the source of a Bloom filter, and asks the tasks producing its probe
        // side, those of the fragment under test, to apply it
        PlanNodeId join = new PlanNodeId("join");
        RuntimeConstraintRequest request = RuntimeConstraintRequest.bloomFilter(join, ImmutableList.of(0));
        TaskId joinTask = new TaskId(new StageId(session.getQueryId(), 2), 0, 0);
        service.addTaskRuntimeConstraintWiring(joinTask, new PlanFragmentId("2"), new RuntimeConstraintWiringReport(
                ImmutableList.of(new Source(join, ImmutableList.of(new CollectedConstraint(request.constraintId())), Optional.empty(), OptionalLong.empty())),
                ImmutableList.of(new RemoteRequest(ImmutableList.of(TaskTestUtils.PLAN_FRAGMENT.getId()), request)),
                ImmutableList.of(),
                ImmutableList.of()));

        // a producer task receives the request in the request creating it, and the coordinator stops sending it once the
        // task's output reported applying it
        TestingTaskResource firstResource = new TestingTaskResource(new AtomicLong(System.nanoTime()), FailureScenario.NO_FAILURE);
        firstResource.setRuntimeConstraintWiringReport(new RuntimeConstraintWiringReport(ImmutableList.of(), ImmutableList.of(), ImmutableList.of(request), ImmutableList.of()));
        HttpRemoteTaskFactory firstFactory = createHttpRemoteTaskFactory(
                firstResource,
                createDynamicFilterService(),
                new QueryManagerConfig(),
                TASK_MANAGER_CONFIG,
                new RemoteTaskStats(),
                Optional.empty(),
                service,
                payloadStore);
        HttpRemoteTask first = createRemoteTask(firstFactory, ImmutableSet.of(), session, new TaskId(new StageId(session.getQueryId(), 1), 0, 0));
        firstResource.setInitialTaskInfo(first.getTaskInfo());
        first.start();
        assertEventually(new Duration(10, SECONDS), () -> assertThat(firstResource.getTaskUpdateRequests()).first()
                .satisfies(update -> assertThat(update.runtimeConstraintWiringRequests()).containsExactly(request)));
        addSplit(first, firstResource, 1);
        assertThat(firstResource.getTaskUpdateRequests().getLast().runtimeConstraintWiringRequests()).isEmpty();

        // the join's only task contributes the filter of its build side, which the task that applied the request receives
        SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(BLOCK_BYTES);
        builder.insert(new long[] {17}, 1);
        PartitionedBloomPayload filter = PartitionedBloomPayload.ofPartition(1, ImmutableList.of(BIGINT), 0, builder.build());
        service.stageCannotScheduleMoreTasks(joinTask.stageId(), 1);
        service.addTaskRuntimeConstraintContributions(joinTask, new RuntimeConstraintContributionBatch(
                RuntimeConstraintProtocol.CURRENT_FORMAT_VERSION,
                1,
                0,
                ImmutableList.of(new RuntimeConstraintContribution(
                        RuntimeConstraintHub.dynamicGroupId(join, Optional.empty()),
                        RuntimeConstraintHub.dynamicBindingId(join, Optional.empty()),
                        0,
                        0,
                        filter,
                        OptionalLong.empty()))));
        RuntimeConstraintSnapshotReference reference = payloadStore.publish(session.getQueryId(), RuntimeConstraintSnapshot.finalSnapshot(request.constraintId(), 0, 1, RuntimeConstraintPayloadStore.publishedForm(filter))).orElseThrow();
        assertEventually(new Duration(10, SECONDS), () -> assertThat(firstResource.getRuntimeConstraintUpdates())
                .singleElement()
                .satisfies(updates -> assertThat(updates.snapshots()).containsExactly(reference)));

        // a task of the fragment created later receives both the request and the snapshot in the request creating it,
        // before it reports anything
        TestingTaskResource secondResource = new TestingTaskResource(new AtomicLong(System.nanoTime()), FailureScenario.NO_FAILURE);
        HttpRemoteTaskFactory secondFactory = createHttpRemoteTaskFactory(
                secondResource,
                createDynamicFilterService(),
                new QueryManagerConfig(),
                TASK_MANAGER_CONFIG,
                new RemoteTaskStats(),
                Optional.empty(),
                service,
                payloadStore);
        HttpRemoteTask second = createRemoteTask(secondFactory, ImmutableSet.of(), session, new TaskId(new StageId(session.getQueryId(), 1), 1, 0));
        secondResource.setInitialTaskInfo(second.getTaskInfo());
        second.start();
        assertEventually(new Duration(10, SECONDS), () -> assertThat(secondResource.getTaskUpdateRequests()).first().satisfies(update -> {
            assertThat(update.runtimeConstraintWiringRequests()).containsExactly(request);
            assertThat(update.runtimeConstraintUpdates().orElseThrow().snapshots()).containsExactly(reference);
        }));

        firstFactory.stop();
        secondFactory.stop();
    }

    @Test
    @Timeout(300)
    public void testAdaptiveRemoteTaskRequestSize()
            throws Exception
    {
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, FailureScenario.NO_FAILURE);

        Session session = testSessionBuilder()
                .setCatalog("tpch")
                .setSchema(TINY_SCHEMA_NAME)
                .setSystemProperty(REMOTE_TASK_ADAPTIVE_UPDATE_REQUEST_SIZE_ENABLED, "true")
                .setSystemProperty(REMOTE_TASK_MAX_REQUEST_SIZE, "10kB")
                .setSystemProperty(REMOTE_TASK_REQUEST_SIZE_HEADROOM, "1kB")
                .setSystemProperty(REMOTE_TASK_GUARANTEED_SPLITS_PER_REQUEST, "1")
                .build();
        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource);

        RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of(), session);

        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
        remoteTask.start();

        Multimap<PlanNodeId, Split> splits = HashMultimap.create();
        for (int i = 0; i < 100; i++) {
            splits.put(TABLE_SCAN_NODE_ID, new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit()));
        }
        remoteTask.addSplits(splits);

        poll(() -> testingTaskResource.getTaskSplitAssignment(TABLE_SCAN_NODE_ID) != null);

        poll(() -> testingTaskResource.getTaskSplitAssignment(TABLE_SCAN_NODE_ID).getSplits().size() == 100); // to check whether all the splits are sent or not
        assertThat(testingTaskResource.getCreateOrUpdateCounter() > 1).isTrue(); // to check whether the splits are divided or not

        remoteTask.noMoreSplits(TABLE_SCAN_NODE_ID);
        poll(() -> testingTaskResource.getTaskSplitAssignment(TABLE_SCAN_NODE_ID).isNoMoreSplits());

        remoteTask.cancel();
        poll(() -> remoteTask.getTaskStatus().state().isDone());
        poll(() -> remoteTask.getTaskInfo().taskStatus().state().isDone());

        httpRemoteTaskFactory.stop();
    }

    @Test
    public void testAdjustSplitBatchSize()
    {
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, FailureScenario.NO_FAILURE);

        Session session = testSessionBuilder()
                .setCatalog("tpch")
                .setSchema(TINY_SCHEMA_NAME)
                .setSystemProperty(REMOTE_TASK_ADAPTIVE_UPDATE_REQUEST_SIZE_ENABLED, "true")
                .setSystemProperty(REMOTE_TASK_MAX_REQUEST_SIZE, "100kB")
                .setSystemProperty(REMOTE_TASK_REQUEST_SIZE_HEADROOM, "10kB")
                .setSystemProperty(REMOTE_TASK_GUARANTEED_SPLITS_PER_REQUEST, "1")
                .build();
        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource);

        RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of(), session);

        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());

        Set<ScheduledSplit> splits = new HashSet<>();
        for (int i = 0; i < 1000; i++) {
            splits.add(new ScheduledSplit(i, TABLE_SCAN_NODE_ID, new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit())));
        }

        // decrease splitBatchSize
        assertThat(((HttpRemoteTask) remoteTask).adjustSplitBatchSize(ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, splits, true)), 1000000, 500)).isTrue();
        assertThat(((HttpRemoteTask) remoteTask).splitBatchSize.get()).isLessThan(250);

        // increase splitBatchSize
        assertThat(((HttpRemoteTask) remoteTask).adjustSplitBatchSize(ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, splits, true)), 1000, 100)).isFalse();
        assertThat(((HttpRemoteTask) remoteTask).splitBatchSize.get()).isGreaterThan(250);
    }

    @Test
    @Timeout(30)
    public void testPreparedStatementsOmittedFromTaskUpdate()
            throws Exception
    {
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, FailureScenario.NO_FAILURE);

        Session session = testSessionBuilder()
                .setCatalog("tpch")
                .setSchema(TINY_SCHEMA_NAME)
                .setSystemProperty(QUERY_MAX_MEMORY, "1GB")
                .setCatalogSessionProperty("catalog_a", "prop_one", "value_one")
                .setCatalogSessionProperty("catalog_a", "prop_two", "value_two")
                .setCatalogSessionProperty("catalog_b", "prop_three", "value_three")
                .addPreparedStatement("stmt", "SELECT 1")
                .build();
        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource);
        try {
            RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of(), session);
            testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
            remoteTask.start();
            poll(testingTaskResource::isPlanReceived);

            addSplit(remoteTask, testingTaskResource, 1);
            addSplit(remoteTask, testingTaskResource, 2);

            remoteTask.cancel();
            poll(() -> remoteTask.getTaskStatus().state().isDone());
            poll(() -> remoteTask.getTaskInfo().taskStatus().state().isDone());
        }
        finally {
            httpRemoteTaskFactory.stop();
        }

        List<TaskUpdateRequest> receivedRequests = testingTaskResource.getTaskUpdateRequests();
        assertThat(receivedRequests)
                .extracting(request -> request.initialState().isPresent())
                .containsExactly(true, false, false);
        SessionRepresentation receivedSession = receivedRequests.getFirst().initialState().orElseThrow().session();
        assertThat(receivedSession.getPreparedStatements()).isEmpty();
        assertThat(receivedSession.getCatalogProperties()).isEqualTo(session.getCatalogProperties());
        assertThat(receivedSession.getSystemProperties()).isEqualTo(session.getSystemProperties());
        assertThat(receivedSession.getUser()).isEqualTo(session.getUser());
    }

    @Test
    @Timeout(30)
    public void testDeltaTaskUpdatesOmitUnchangedFields()
            throws Exception
    {
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, FailureScenario.NO_FAILURE);

        Session session = testSessionBuilder()
                .setIdentity(Identity.forUser("delta-user")
                        .withExtraCredentials(ImmutableMap.of("token", "secret"))
                        .build())
                .build()
                .withExchangeEncryption(Slices.utf8Slice("0123456789abcdef"));

        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource);
        try {
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials = ImmutableMap.of(TABLE_SCAN_NODE_ID, new TestingTableCredentials("table-secret"));
            RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of(), session, new TaskId(new StageId("test", 1), 2, 0), tableCredentials);
            testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());

            remoteTask.start();
            poll(() -> !remoteTask.getTaskInfo().needsPlan());

            // The first update carries the initial state and the output buffers
            TaskUpdateRequest initialUpdate = testingTaskResource.getTaskUpdateRequests().get(0);
            InitialState initialState = initialUpdate.initialState().orElseThrow();
            assertThat(initialState.extraCredentials()).containsEntry("token", "secret");
            assertThat(initialState.exchangeEncryptionKey()).isEqualTo(session.getExchangeEncryptionKey());
            assertThat(initialState.tableCredentials()).isEqualTo(tableCredentials);
            assertThat(initialUpdate.outputIds()).isPresent();

            // A split update carries neither
            addSplit(remoteTask, testingTaskResource, 1);
            TaskUpdateRequest splitUpdate = testingTaskResource.getTaskUpdateRequests().get(1);
            assertThat(splitUpdate.initialState()).isEmpty();
            assertThat(splitUpdate.outputIds()).isEmpty();
            assertThat(splitUpdate.splitAssignments()).hasSize(1);

            // New output buffers are sent without the initial state
            PipelinedOutputBuffers updatedBuffers = PipelinedOutputBuffers.createInitial(BROADCAST)
                    .withBuffer(new OutputBufferId(0), BROADCAST_PARTITION_ID)
                    .withNoMoreBufferIds();
            remoteTask.setOutputBuffers(updatedBuffers);
            poll(() -> testingTaskResource.getCreateOrUpdateCounter() == 3);
            TaskUpdateRequest buffersUpdate = testingTaskResource.getTaskUpdateRequests().get(2);
            assertThat(buffersUpdate.initialState()).isEmpty();
            assertThat(buffersUpdate.outputIds()).contains(updatedBuffers);

            // Once acknowledged, they are not sent again
            remoteTask.noMoreSplits(TABLE_SCAN_NODE_ID);
            poll(() -> testingTaskResource.getTaskSplitAssignment(TABLE_SCAN_NODE_ID).isNoMoreSplits());
            TaskUpdateRequest noMoreSplitsUpdate = testingTaskResource.getTaskUpdateRequests().get(3);
            assertThat(noMoreSplitsUpdate.initialState()).isEmpty();
            assertThat(noMoreSplitsUpdate.outputIds()).isEmpty();

            remoteTask.cancel();
            poll(() -> remoteTask.getTaskStatus().state().isDone());
        }
        finally {
            httpRemoteTaskFactory.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testFailedOutputBuffersUpdateRetriesWithOutputBuffers()
            throws Exception
    {
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, FailureScenario.NO_FAILURE);
        testingTaskResource.loseOutputBuffersUpdateResponse();
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        RuntimeConstraintPayloadStore payloadStore = new RuntimeConstraintPayloadStore(new BaseTestSqlTaskManager.MockLocationFactory());
        RuntimeConstraintService runtimeConstraintService = new RuntimeConstraintService(new DynamicFilterConfig(), payloadStore);

        DynamicFilterId filterId = new DynamicFilterId("df");
        SymbolAllocator symbolAllocator = emptySymbolAllocator();
        Symbol symbol = symbolAllocator.newSymbol("DF_SYMBOL", BIGINT);
        ColumnHandle columnHandle = new TestingColumnHandle("column");
        Session session = bloomFilterSession();
        QueryId queryId = session.getQueryId();
        dynamicFilterService.registerQuery(
                queryId,
                session,
                ImmutableSet.of(filterId),
                ImmutableSet.of(filterId),
                ImmutableSet.of());
        dynamicFilterService.stageCannotScheduleMoreTasks(new StageId(queryId, 1), 0, 1);
        DynamicFilter dynamicFilter = dynamicFilterService.createDynamicFilter(
                queryId,
                new PlanNodeId("scan"),
                ImmutableList.of(new DynamicFilters.Descriptor(filterId, symbol.toSymbolReference())),
                ImmutableMap.of(symbol, columnHandle));
        runtimeConstraintService.registerQuery(session, ImmutableSet.of());

        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(
                testingTaskResource,
                dynamicFilterService,
                new QueryManagerConfig(),
                TASK_MANAGER_CONFIG,
                new RemoteTaskStats(),
                Optional.empty(),
                runtimeConstraintService,
                payloadStore);
        try {
            HttpRemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of(filterId), session);
            testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());

            remoteTask.start();
            poll(() -> !remoteTask.getTaskInfo().needsPlan());

            PipelinedOutputBuffers updatedBuffers = PipelinedOutputBuffers.createInitial(BROADCAST)
                    .withBuffer(new OutputBufferId(0), BROADCAST_PARTITION_ID)
                    .withNoMoreBufferIds();
            remoteTask.setOutputBuffers(updatedBuffers);

            // Wait for both the failed attempt and the retry to reach the worker
            poll(() -> testingTaskResource.getCreateOrUpdateCounter() == 3);
            List<TaskUpdateRequest> updates = testingTaskResource.getTaskUpdateRequests();
            assertThat(updates.get(1).outputIds()).contains(updatedBuffers);
            assertThat(updates.get(2).outputIds()).contains(updatedBuffers);
            assertThat(updates.get(2).initialState()).isEmpty();

            // Fail connection on the next delta carrying a dynamic filter and runtime constraint snapshot so neither reaches the worker until retry
            testingTaskResource.setConnectFailures(1);
            CompletableFuture<?> blocked = dynamicFilter.isBlocked();
            Domain expectedDomain = Domain.singleValue(BIGINT, 7L);
            dynamicFilterService.addTaskDynamicFilters(new TaskId(new StageId(queryId.id(), 1), 1, 0), ImmutableMap.of(filterId, expectedDomain));
            blocked.get();
            RuntimeConstraintSnapshot snapshot = RuntimeConstraintSnapshot.terminal(new RuntimeConstraintId("join"), 0, 1, DISABLED);
            remoteTask.addRuntimeConstraintSnapshots(ImmutableList.of(snapshot));

            poll(() -> testingTaskResource.getConnectFailures() == 0);
            assertEventually(new Duration(10, SECONDS), () -> {
                assertThat(testingTaskResource.getLatestDynamicFilterFromCoordinator()).isEqualTo(ImmutableMap.of(filterId, expectedDomain));
                assertThat(testingTaskResource.getRuntimeConstraintUpdates()).hasSize(1);
            });

            // Once acknowledged, a subsequent split delta omits outputIds, dynamicFilterDomains, and runtimeConstraintUpdates
            addSplit(remoteTask, testingTaskResource, 1);
            TaskUpdateRequest finalDelta = testingTaskResource.getTaskUpdateRequests().getLast();
            assertThat(finalDelta.outputIds()).isEmpty();
            assertThat(finalDelta.dynamicFilterDomains()).isEmpty();
            assertThat(finalDelta.runtimeConstraintUpdates()).isEmpty();

            remoteTask.cancel();
            poll(() -> remoteTask.getTaskStatus().state().isDone());
        }
        finally {
            httpRemoteTaskFactory.stop();
        }
    }

    @Test
    @Timeout(30)
    public void testConcurrentOutputBuffersUpdateWhileUpdateInFlight()
            throws Exception
    {
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, FailureScenario.NO_FAILURE);
        CountDownLatch firstBufferUpdateInFlight = new CountDownLatch(1);
        CountDownLatch releaseFirstBufferUpdate = new CountDownLatch(1);
        testingTaskResource.holdOutputBuffersUpdateResponse(firstBufferUpdateInFlight, releaseFirstBufferUpdate);
        ExecutorService httpClientExecutor = newCachedThreadPool(daemonThreadsNamed("test-http-remote-task-%s"));

        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(
                testingTaskResource,
                createDynamicFilterService(),
                new QueryManagerConfig(),
                TASK_MANAGER_CONFIG,
                new RemoteTaskStats(),
                Optional.of(httpClientExecutor));
        try {
            RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());
            testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());

            remoteTask.start();
            poll(() -> !remoteTask.getTaskInfo().needsPlan());

            PipelinedOutputBuffers firstUpdatedBuffers = PipelinedOutputBuffers.createInitial(BROADCAST)
                    .withBuffer(new OutputBufferId(0), BROADCAST_PARTITION_ID);
            PipelinedOutputBuffers secondUpdatedBuffers = firstUpdatedBuffers
                    .withBuffer(new OutputBufferId(1), BROADCAST_PARTITION_ID)
                    .withNoMoreBufferIds();

            remoteTask.setOutputBuffers(firstUpdatedBuffers);
            assertThat(firstBufferUpdateInFlight.await(10, SECONDS)).isTrue();

            // Advance outputBuffers again while the first delta response is still in flight;
            // the callback must only acknowledge firstUpdatedBuffers's version so secondUpdatedBuffers is sent next.
            remoteTask.setOutputBuffers(secondUpdatedBuffers);
            releaseFirstBufferUpdate.countDown();

            poll(() -> testingTaskResource.getCreateOrUpdateCounter() == 3);
            List<TaskUpdateRequest> updates = testingTaskResource.getTaskUpdateRequests();
            assertThat(updates.get(1).initialState()).isEmpty();
            assertThat(updates.get(1).outputIds()).contains(firstUpdatedBuffers);
            assertThat(updates.get(2).initialState()).isEmpty();
            assertThat(updates.get(2).outputIds()).contains(secondUpdatedBuffers);

            // Once secondUpdatedBuffers is acknowledged, the next delta omits outputIds
            addSplit(remoteTask, testingTaskResource, 1);
            assertThat(testingTaskResource.getTaskUpdateRequests().get(3).outputIds()).isEmpty();

            remoteTask.cancel();
            poll(() -> remoteTask.getTaskStatus().state().isDone());
        }
        finally {
            httpRemoteTaskFactory.stop();
            httpClientExecutor.shutdownNow();
        }
    }

    private void runTest(FailureScenario failureScenario)
            throws Exception
    {
        AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());
        TestingTaskResource testingTaskResource = new TestingTaskResource(lastActivityNanos, failureScenario);

        HttpRemoteTaskFactory httpRemoteTaskFactory = createHttpRemoteTaskFactory(testingTaskResource);
        RemoteTask remoteTask = createRemoteTask(httpRemoteTaskFactory, ImmutableSet.of());

        testingTaskResource.setInitialTaskInfo(remoteTask.getTaskInfo());
        remoteTask.start();

        // stopping the factory before the scenario has failed the task would fail it with a shutdown error instead
        poll(() -> remoteTask.getTaskStatus().state().isDone());
        waitUntilIdle(lastActivityNanos);

        httpRemoteTaskFactory.stop();
        assertThat(remoteTask.getTaskStatus().state().isDone())
                .describedAs(format("TaskStatus is not in a done state: %s", remoteTask.getTaskStatus()))
                .isTrue();

        ErrorCode actualErrorCode = getOnlyElement(remoteTask.getTaskStatus().failures()).errorCode();
        switch (failureScenario) {
            case TASK_MISMATCH, TASK_MISMATCH_WHEN_VERSION_IS_HIGH -> {
                assertThat(remoteTask.getTaskInfo().taskStatus().state().isDone())
                        .describedAs(format("TaskInfo is not in a done state: %s", remoteTask.getTaskInfo()))
                        .isTrue();
                assertThat(actualErrorCode).isEqualTo(REMOTE_TASK_MISMATCH.toErrorCode());
            }
            case NODE_RESTARTED_BEFORE_FIRST_RESPONSE -> {
                assertThat(remoteTask.getTaskInfo().taskStatus().state().isDone())
                        .describedAs(format("TaskInfo is not in a done state: %s", remoteTask.getTaskInfo()))
                        .isTrue();
                assertThat(actualErrorCode).isEqualTo(REMOTE_TASK_MISMATCH.toErrorCode());
                // the task may have run on the previous node instance, so it must not be re-created on the restarted one
                assertThat(testingTaskResource.getCreateOrUpdateCounter()).isEqualTo(1);
                assertThat(remoteTask.getNodeInstanceId()).isEqualTo(NODE_INSTANCE_ID);
                // the task is aborted on the restarted node instance, so readers redirected there fail
                assertThat(testingTaskResource.getDeletedNodeInstanceIds()).contains(RESTARTED_NODE_INSTANCE_ID);
            }
            case REJECTED_EXECUTION -> {
                // for a rejection to occur, the http client must be shutdown, which means we will not be able to ge the final task info
                assertThat(actualErrorCode).isEqualTo(REMOTE_TASK_ERROR.toErrorCode());
            }
            default -> throw new UnsupportedOperationException();
        }
    }

    private void addSplit(RemoteTask remoteTask, TestingTaskResource testingTaskResource, int expectedSplitsCount)
            throws InterruptedException
    {
        remoteTask.addSplits(ImmutableMultimap.of(TABLE_SCAN_NODE_ID, new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit())));
        // wait for splits to be received by remote task
        poll(() -> testingTaskResource.getTaskSplitAssignment(TABLE_SCAN_NODE_ID) != null);
        poll(() -> testingTaskResource.getTaskSplitAssignment(TABLE_SCAN_NODE_ID).getSplits().size() == expectedSplitsCount);
    }

    private static PartitionedBloomPayload bloomFilter(long rawHash)
    {
        SplitBlockBloomFilterBuilder builder = new SplitBlockBloomFilterBuilder(BLOCK_BYTES);
        builder.insert(new long[] {rawHash}, 1);
        return PartitionedBloomPayload.ofPartition(4, ImmutableList.of(BIGINT), 2, builder.build());
    }

    private HttpRemoteTask createRemoteTask(HttpRemoteTaskFactory httpRemoteTaskFactory, Set<DynamicFilterId> outboundDynamicFilterIds)
    {
        return createRemoteTask(httpRemoteTaskFactory, outboundDynamicFilterIds, TEST_SESSION);
    }

    private HttpRemoteTask createRemoteTask(HttpRemoteTaskFactory httpRemoteTaskFactory, Set<DynamicFilterId> outboundDynamicFilterIds, Session session)
    {
        return createRemoteTask(httpRemoteTaskFactory, outboundDynamicFilterIds, session, new TaskId(new StageId("test", 1), 2, 0));
    }

    private HttpRemoteTask createRemoteTask(HttpRemoteTaskFactory httpRemoteTaskFactory, Set<DynamicFilterId> outboundDynamicFilterIds, Session session, TaskId taskId)
    {
        return createRemoteTask(httpRemoteTaskFactory, outboundDynamicFilterIds, session, taskId, ImmutableMap.of());
    }

    private HttpRemoteTask createRemoteTask(
            HttpRemoteTaskFactory httpRemoteTaskFactory,
            Set<DynamicFilterId> outboundDynamicFilterIds,
            Session session,
            TaskId taskId,
            Map<PlanNodeId, ConnectorTableCredentials> tableCredentials)
    {
        return httpRemoteTaskFactory.createRemoteTask(
                session,
                Span.getInvalid(),
                taskId,
                new InternalNode("node-id", NODE_INSTANCE_ID, URI.create("http://fake.invalid/"), NodeVersion.UNKNOWN, false),
                false,
                TaskTestUtils.PLAN_FRAGMENT,
                tableCredentials,
                ImmutableMultimap.of(),
                PipelinedOutputBuffers.createInitial(BROADCAST),
                new NodeTaskMap.PartitionedSplitCountTracker(_ -> {}),
                outboundDynamicFilterIds,
                Optional.empty(),
                true);
    }

    /// A session of the query the tasks `createRemoteTask` creates belong to, which filters joins with Bloom filters.
    private static Session bloomFilterSession()
    {
        return testSessionBuilder()
                .setQueryId(new QueryId("test"))
                .setSystemProperty(ENABLE_BLOOM_DYNAMIC_FILTERING, "true")
                .build();
    }

    private static HttpRemoteTaskFactory createHttpRemoteTaskFactory(TestingTaskResource testingTaskResource)
    {
        return createHttpRemoteTaskFactory(testingTaskResource, createDynamicFilterService());
    }

    private static DynamicFilterService createDynamicFilterService()
    {
        return new DynamicFilterService(
                PLANNER_CONTEXT.getMetadata(),
                PLANNER_CONTEXT.getFunctionManager(),
                PLANNER_CONTEXT.getTypeManager(),
                new DynamicFilterConfig());
    }

    private static HttpRemoteTaskFactory createHttpRemoteTaskFactory(TestingTaskResource testingTaskResource, DynamicFilterService dynamicFilterService)
    {
        return createHttpRemoteTaskFactory(testingTaskResource, dynamicFilterService, new QueryManagerConfig());
    }

    private static HttpRemoteTaskFactory createHttpRemoteTaskFactory(TestingTaskResource testingTaskResource, DynamicFilterService dynamicFilterService, QueryManagerConfig config)
    {
        return createHttpRemoteTaskFactory(testingTaskResource, dynamicFilterService, config, TASK_MANAGER_CONFIG);
    }

    private static HttpRemoteTaskFactory createHttpRemoteTaskFactory(
            TestingTaskResource testingTaskResource,
            DynamicFilterService dynamicFilterService,
            QueryManagerConfig config,
            TaskManagerConfig taskManagerConfig)
    {
        return createHttpRemoteTaskFactory(
                testingTaskResource,
                dynamicFilterService,
                config,
                taskManagerConfig,
                new RemoteTaskStats(),
                Optional.empty());
    }

    private static HttpRemoteTaskFactory createHttpRemoteTaskFactory(
            TestingTaskResource testingTaskResource,
            DynamicFilterService dynamicFilterService,
            QueryManagerConfig config,
            TaskManagerConfig taskManagerConfig,
            RemoteTaskStats remoteTaskStats,
            Optional<ExecutorService> httpClientExecutor)
    {
        RuntimeConstraintPayloadStore payloadStore = new RuntimeConstraintPayloadStore(new BaseTestSqlTaskManager.MockLocationFactory());
        return createHttpRemoteTaskFactory(
                testingTaskResource,
                dynamicFilterService,
                config,
                taskManagerConfig,
                remoteTaskStats,
                httpClientExecutor,
                new RuntimeConstraintService(new DynamicFilterConfig(), payloadStore),
                payloadStore);
    }

    private static HttpRemoteTaskFactory createHttpRemoteTaskFactory(
            TestingTaskResource testingTaskResource,
            DynamicFilterService dynamicFilterService,
            QueryManagerConfig config,
            TaskManagerConfig taskManagerConfig,
            RemoteTaskStats remoteTaskStats,
            Optional<ExecutorService> httpClientExecutor,
            RuntimeConstraintService runtimeConstraintService,
            RuntimeConstraintPayloadStore runtimeConstraintPayloadStore)
    {
        Bootstrap app = new Bootstrap(
                new JsonModule(),
                new HandleJsonModule(),
                new Module()
                {
                    @Override
                    public void configure(Binder binder)
                    {
                        binder.bind(JaxRsJsonMapper.class).in(SINGLETON);
                        binder.bind(Metadata.class).toInstance(createTestingMetadataManager());
                        jsonBinder(binder).addDeserializerBinding(Type.class).to(TypeDeserializer.class);
                        jsonBinder(binder).addDeserializerBinding(TypeDescriptor.class).to(TypeDescriptorDeserializer.class);
                        jsonBinder(binder).addKeyDeserializerBinding(TypeDescriptor.class).to(TypeDescriptorKeyDeserializer.class);
                        jsonBinder(binder).addKeyDeserializerBinding(Symbol.class).to(SymbolKeyDeserializer.class);
                        jsonCodecBinder(binder).bindJsonCodec(TaskStatus.class);
                        jsonCodecBinder(binder).bindJsonCodec(VersionedDynamicFilterDomains.class);
                        jsonCodecBinder(binder).bindJsonCodec(RuntimeConstraintContributionBatch.class);
                        jsonBinder(binder).addSerializerBinding(Block.class).to(BlockJsonSerde.Serializer.class);
                        jsonBinder(binder).addDeserializerBinding(Block.class).to(BlockJsonSerde.Deserializer.class);
                        jsonBinder(binder).addSerializerBinding(Slice.class).to(SliceSerializer.class);
                        jsonBinder(binder).addDeserializerBinding(Slice.class).to(SliceDeserializer.class);
                        jsonCodecBinder(binder).bindJsonCodec(TaskInfo.class);
                        jsonCodecBinder(binder).bindJsonCodec(TaskUpdateRequest.class);
                        jsonCodecBinder(binder).bindJsonCodec(FailTaskRequest.class);
                        jsonCodecBinder(binder).bindJsonCodec(ExtractJoinKeyRequest.class);
                        jsonCodecBinder(binder).bindJsonCodec(InstallJoinKeyResponse.class);

                        binder.bind(BlockEncodingSimdSupport.class).toInstance(new BlockEncodingSimdSupport(true));
                        binder.bind(TypeManager.class).toInstance(TESTING_TYPE_MANAGER);
                        binder.bind(BlockEncodingManager.class).in(SINGLETON);
                        binder.bind(BlockEncodingSerde.class).to(InternalBlockEncodingSerde.class).in(SINGLETON);

                        binder.bind(OpenTelemetry.class).toInstance(OpenTelemetry.noop());
                        jsonBinder(binder).addSerializerBinding(Span.class).to(SpanSerializer.class);
                        jsonBinder(binder).addDeserializerBinding(Span.class).to(SpanDeserializer.class);
                    }

                    @Provides
                    private HttpRemoteTaskFactory createHttpRemoteTaskFactory(
                            JaxRsJsonMapper jsonMapper,
                            JsonCodec<TaskStatus> taskStatusCodec,
                            JsonCodec<VersionedDynamicFilterDomains> dynamicFilterDomainsCodec,
                            JsonCodec<RuntimeConstraintContributionBatch> runtimeConstraintContributionsCodec,
                            JsonCodec<TaskInfo> taskInfoCodec,
                            JsonCodec<TaskUpdateRequest> taskUpdateRequestCodec,
                            JsonCodec<FailTaskRequest> failTaskRequestCodec,
                            JsonCodec<ExtractJoinKeyRequest> extractJoinKeyRequestCodec,
                            JsonCodec<InstallJoinKeyResponse> installJoinKeyResponseCodec)
                    {
                        JaxrsTestingHttpProcessor jaxrsTestingHttpProcessor = new JaxrsTestingHttpProcessor(URI.create("http://fake.invalid/"), testingTaskResource, jsonMapper)
                                .setTrace(TRACE_HTTP);
                        AtomicBoolean closed = new AtomicBoolean();
                        TestingHttpClient.Processor processor = request -> {
                            if (closed.get()) {
                                throw new RejectedExecutionException("client is closed");
                            }
                            boolean isFailRequest = request.getMethod().equals("POST") && request.getUri().getPath().endsWith("/fail");
                            if (request.getMethod().equals("POST") && !isFailRequest && testingTaskResource.takeConnectFailure()) {
                                throw new ConnectException("Connection refused");
                            }
                            if (isFailRequest && testingTaskResource.takeFailFailure()) {
                                throw new SocketTimeoutException("Fail timed out");
                            }
                            if (request.getMethod().equals("DELETE")) {
                                testingTaskResource.recordAttemptedDelete(request.getUri());
                                if (testingTaskResource.takeDeleteFailure()) {
                                    throw new SocketTimeoutException("Delete timed out");
                                }
                            }
                            var response = jaxrsTestingHttpProcessor.handle(request);
                            var replacedResponse = testingTaskResource.getReplacedResponse().handle(request);
                            if (replacedResponse != null) {
                                return replacedResponse;
                            }
                            if (request.getMethod().equals("POST") && !isFailRequest) {
                                CountDownLatch heldResponse = testingTaskResource.takeHeldTaskUpdateResponse();
                                if (heldResponse != null) {
                                    assertThat(heldResponse.await(10, SECONDS)).isTrue();
                                }
                                if (testingTaskResource.takeTaskUpdateResponseLost()) {
                                    throw new EOFException("Connection closed before the response was received");
                                }
                            }
                            return response;
                        };
                        // like the real client, a closed client fails each request with a rejection instead of throwing when it is sent,
                        // so close does not reach the base client's closed check
                        TestingHttpClient testingHttpClient = new TestingHttpClient(processor, httpClientExecutor.orElseGet(MoreExecutors::newDirectExecutorService))
                        {
                            @Override
                            public void close()
                            {
                                closed.set(true);
                            }

                            @Override
                            public boolean isClosed()
                            {
                                return closed.get();
                            }
                        };
                        testingTaskResource.setHttpClient(testingHttpClient);
                        return new HttpRemoteTaskFactory(
                                config,
                                taskManagerConfig,
                                testingHttpClient,
                                new BaseTestSqlTaskManager.MockLocationFactory(),
                                taskStatusCodec,
                                dynamicFilterDomainsCodec,
                                runtimeConstraintContributionsCodec,
                                taskInfoCodec,
                                taskUpdateRequestCodec,
                                failTaskRequestCodec,
                                extractJoinKeyRequestCodec,
                                installJoinKeyResponseCodec,
                                noopTracer(),
                                remoteTaskStats,
                                dynamicFilterService,
                                runtimeConstraintService,
                                runtimeConstraintPayloadStore);
                    }
                });
        Injector injector = app
                .doNotInitializeLogging()
                .quiet()
                .initialize();
        return injector.getInstance(HttpRemoteTaskFactory.class);
    }

    private static void poll(BooleanSupplier success)
            throws InterruptedException
    {
        long failAt = System.nanoTime() + FAIL_TIMEOUT.roundTo(NANOSECONDS);

        while (!success.getAsBoolean()) {
            long millisUntilFail = (failAt - System.nanoTime()) / 1_000_000;
            if (millisUntilFail <= 0) {
                throw new AssertionError(format("Timeout of %s reached", FAIL_TIMEOUT));
            }
            Thread.sleep(min(POLL_TIMEOUT.toMillis(), millisUntilFail));
        }
    }

    private static void waitUntilIdle(AtomicLong lastActivityNanos)
            throws InterruptedException
    {
        long startTimeNanos = System.nanoTime();

        while (true) {
            long millisSinceLastActivity = (System.nanoTime() - lastActivityNanos.get()) / 1_000_000L;
            long millisSinceStart = (System.nanoTime() - startTimeNanos) / 1_000_000L;
            long millisToIdleTarget = IDLE_TIMEOUT.toMillis() - millisSinceLastActivity;
            long millisToFailTarget = FAIL_TIMEOUT.toMillis() - millisSinceStart;
            if (millisToFailTarget < millisToIdleTarget) {
                throw new AssertionError(format("Activity doesn't stop after %s", FAIL_TIMEOUT));
            }
            if (millisToIdleTarget < 0) {
                return;
            }
            Thread.sleep(millisToIdleTarget);
        }
    }

    public record TestingTableCredentials(String token)
            implements ConnectorTableCredentials {}

    private enum FailureScenario
    {
        NO_FAILURE,
        TASK_MISMATCH,
        TASK_MISMATCH_WHEN_VERSION_IS_HIGH,
        NODE_RESTARTED_BEFORE_TASK_CREATED,
        NODE_RESTARTED_BEFORE_FIRST_RESPONSE,
        REJECTED_EXECUTION,
        STUCK_TERMINATING,
    }

    @Path("/task/{nodeId}")
    public static class TestingTaskResource
    {
        private static final long INITIAL_TASK_INSTANCE_ID = -1;
        private static final long NEW_TASK_INSTANCE_ID = 1;

        private final AtomicLong lastActivityNanos;
        private final FailureScenario failureScenario;

        private final AtomicReference<TestingHttpClient> httpClient = new AtomicReference<>();

        private TaskInfo initialTaskInfo;
        private TaskStatus initialTaskStatus;
        private Optional<VersionedDynamicFilterDomains> dynamicFilterDomains = Optional.empty();
        private Optional<Exception> dynamicFilterFailure = Optional.empty();
        private OptionalInt dynamicFilterFailureCount = OptionalInt.empty();
        private BooleanSupplier dynamicFilterBlocked = () -> false;
        private long version;
        private TaskState taskState;
        private long taskInstanceId = INITIAL_TASK_INSTANCE_ID;
        private Map<DynamicFilterId, Domain> latestDynamicFilterFromCoordinator = ImmutableMap.of();
        private Optional<RuntimeConstraintContributionBatch> runtimeConstraintContributions = Optional.empty();
        private final List<RuntimeConstraintUpdateBatch> runtimeConstraintUpdates = new ArrayList<>();
        private long runtimeConstraintContributionAcknowledgement;
        private RuntimeConstraintWiringReport runtimeConstraintWiringReport = RuntimeConstraintWiringReport.EMPTY;
        private final List<SaltedKeys> saltedKeysFromCoordinator = new ArrayList<>();
        private Optional<OutputSkewReport> outputSkew = Optional.empty();
        private final List<ExtractJoinKeyRequest> extractJoinKeyRequests = new ArrayList<>();
        private Slice joinKeyRows = EMPTY_SLICE;
        private boolean joinKeyFailure;

        private boolean nodeRestarted;
        private boolean taskUpdateResponseLost;
        // Returns null for a request that keeps its response
        private TestingHttpClient.Processor replacedResponse = _ -> null;
        // These apply to the first update that carries output buffers without the initial state
        private boolean loseOutputBuffersUpdateResponse;
        private CountDownLatch outputBuffersUpdateReceived;
        private CountDownLatch outputBuffersUpdateRelease;
        private CountDownLatch heldTaskUpdateResponse;
        private int connectFailures;
        private int deleteFailures;
        private int failFailures;
        private boolean planReceived;
        private final List<String> deletedNodeInstanceIds = new ArrayList<>();
        private final List<Boolean> attemptedDeleteAborts = new ArrayList<>();
        private final List<TaskUpdateRequest> taskUpdateRequests = new ArrayList<>();

        private long statusFetchCounter;
        private long statusRequestCounter;
        private int inFlightStatusRequests;
        private long taskInfoFetchCounter;
        private long createOrUpdateCounter;
        private long dynamicFiltersFetchCounter;
        private long dynamicFiltersSentCounter;
        private final List<DynamicFiltersFetchRequest> dynamicFiltersFetchRequests = new ArrayList<>();

        public TestingTaskResource(AtomicLong lastActivityNanos, FailureScenario failureScenario)
        {
            this.lastActivityNanos = requireNonNull(lastActivityNanos, "lastActivityNanos is null");
            this.failureScenario = requireNonNull(failureScenario, "failureScenario is null");
        }

        public void setHttpClient(TestingHttpClient newValue)
        {
            httpClient.set(newValue);
        }

        @GET
        @Path("{taskId}")
        @Produces(MediaType.APPLICATION_JSON)
        public synchronized TaskInfo getTaskInfo(
                @PathParam("taskId") TaskId taskId,
                @HeaderParam(TRINO_CURRENT_VERSION) Long currentVersion,
                @HeaderParam(TRINO_MAX_WAIT) Duration maxWait,
                @HeaderParam(TRINO_NODE_INSTANCE_ID) String expectedNodeInstanceId,
                @Context UriInfo uriInfo)
        {
            checkNodeInstance(expectedNodeInstanceId);
            taskInfoFetchCounter++;
            lastActivityNanos.set(System.nanoTime());
            return buildTaskInfo();
        }

        Map<PlanNodeId, SplitAssignment> taskSplitAssignmentMap = new HashMap<>();

        @POST
        @Path("{taskId}")
        @Consumes(MediaType.APPLICATION_JSON)
        @Produces(MediaType.APPLICATION_JSON)
        public synchronized TaskInfo createOrUpdateTask(
                @PathParam("taskId") TaskId taskId,
                TaskUpdateRequest taskUpdateRequest,
                @HeaderParam(TRINO_NODE_INSTANCE_ID) String expectedNodeInstanceId,
                @Context UriInfo uriInfo)
        {
            checkNodeInstance(expectedNodeInstanceId);
            taskUpdateRequests.add(taskUpdateRequest);
            if (taskUpdateRequest.initialState().isPresent()) {
                planReceived = true;
            }
            else if (taskUpdateRequest.outputIds().isPresent()) {
                if (loseOutputBuffersUpdateResponse) {
                    loseOutputBuffersUpdateResponse = false;
                    taskUpdateResponseLost = true;
                }
                if (outputBuffersUpdateReceived != null) {
                    heldTaskUpdateResponse = outputBuffersUpdateRelease;
                    outputBuffersUpdateReceived.countDown();
                    outputBuffersUpdateReceived = null;
                }
            }
            for (SplitAssignment splitAssignment : taskUpdateRequest.splitAssignments()) {
                taskSplitAssignmentMap.compute(splitAssignment.getPlanNodeId(), (_, taskSplitAssignment) -> taskSplitAssignment == null ? splitAssignment : taskSplitAssignment.update(splitAssignment));
            }
            if (!taskUpdateRequest.dynamicFilterDomains().isEmpty()) {
                dynamicFiltersSentCounter++;
                latestDynamicFilterFromCoordinator = taskUpdateRequest.dynamicFilterDomains();
            }
            taskUpdateRequest.runtimeConstraintUpdates().ifPresent(runtimeConstraintUpdates::add);
            runtimeConstraintContributionAcknowledgement = taskUpdateRequest.runtimeConstraintContributionAcknowledgement();
            taskUpdateRequest.saltedKeys().ifPresent(saltedKeysFromCoordinator::add);
            createOrUpdateCounter++;
            lastActivityNanos.set(System.nanoTime());
            if (failureScenario == FailureScenario.NODE_RESTARTED_BEFORE_FIRST_RESPONSE && !nodeRestarted) {
                // the worker crashes before responding, and is restarted
                nodeRestarted = true;
                taskUpdateResponseLost = true;
            }
            return buildTaskInfo();
        }

        public synchronized void restartNode()
        {
            nodeRestarted = true;
        }

        public synchronized void setConnectFailures(int connectFailures)
        {
            this.connectFailures = connectFailures;
        }

        public synchronized int getConnectFailures()
        {
            return connectFailures;
        }

        public synchronized boolean takeConnectFailure()
        {
            if (connectFailures == 0) {
                return false;
            }
            connectFailures--;
            lastActivityNanos.set(System.nanoTime());
            return true;
        }

        public synchronized void setDeleteFailures(int deleteFailures)
        {
            this.deleteFailures = deleteFailures;
        }

        public synchronized boolean takeDeleteFailure()
        {
            if (deleteFailures == 0) {
                return false;
            }
            deleteFailures--;
            lastActivityNanos.set(System.nanoTime());
            return true;
        }

        public synchronized void recordAttemptedDelete(URI uri)
        {
            String query = uri.getQuery();
            boolean abort = query == null || !query.contains("abort=false");
            attemptedDeleteAborts.add(abort);
        }

        public synchronized List<Boolean> getAttemptedDeleteAborts()
        {
            return ImmutableList.copyOf(attemptedDeleteAborts);
        }

        public synchronized void setFailFailures(int failFailures)
        {
            this.failFailures = failFailures;
        }

        public synchronized boolean takeFailFailure()
        {
            if (failFailures == 0) {
                return false;
            }
            failFailures--;
            lastActivityNanos.set(System.nanoTime());
            return true;
        }

        public synchronized TaskState getTaskState()
        {
            return taskState;
        }

        public synchronized boolean isPlanReceived()
        {
            return planReceived;
        }

        public synchronized void loseOutputBuffersUpdateResponse()
        {
            loseOutputBuffersUpdateResponse = true;
        }

        public synchronized void holdOutputBuffersUpdateResponse(CountDownLatch received, CountDownLatch release)
        {
            outputBuffersUpdateReceived = requireNonNull(received, "received is null");
            outputBuffersUpdateRelease = requireNonNull(release, "release is null");
        }

        public synchronized CountDownLatch takeHeldTaskUpdateResponse()
        {
            CountDownLatch held = heldTaskUpdateResponse;
            heldTaskUpdateResponse = null;
            return held;
        }

        public synchronized List<String> getDeletedNodeInstanceIds()
        {
            return ImmutableList.copyOf(deletedNodeInstanceIds);
        }

        public synchronized List<TaskUpdateRequest> getTaskUpdateRequests()
        {
            return ImmutableList.copyOf(taskUpdateRequests);
        }

        public synchronized void setReplacedResponse(TestingHttpClient.Processor replacedResponse)
        {
            this.replacedResponse = replacedResponse;
        }

        public synchronized TestingHttpClient.Processor getReplacedResponse()
        {
            return replacedResponse;
        }

        public synchronized void loseTaskUpdateResponse()
        {
            taskUpdateResponseLost = true;
        }

        public synchronized boolean takeTaskUpdateResponseLost()
        {
            boolean lost = taskUpdateResponseLost;
            taskUpdateResponseLost = false;
            return lost;
        }

        public synchronized SplitAssignment getTaskSplitAssignment(PlanNodeId planNodeId)
        {
            SplitAssignment assignment = taskSplitAssignmentMap.get(planNodeId);
            if (assignment == null) {
                return null;
            }
            return new SplitAssignment(assignment.getPlanNodeId(), assignment.getSplits(), assignment.isNoMoreSplits());
        }

        @GET
        @Path("{taskId}/status")
        @Produces(MediaType.APPLICATION_JSON)
        public synchronized TaskStatus getTaskStatus(
                @PathParam("taskId") TaskId taskId,
                @HeaderParam(TRINO_CURRENT_VERSION) Long currentVersion,
                @HeaderParam(TRINO_MAX_WAIT) Duration maxWait,
                @HeaderParam(TRINO_NODE_INSTANCE_ID) String expectedNodeInstanceId,
                @Context UriInfo uriInfo)
                throws InterruptedException
        {
            checkNodeInstance(expectedNodeInstanceId);
            statusRequestCounter++;
            lastActivityNanos.set(System.nanoTime());

            inFlightStatusRequests++;
            try {
                wait(maxWait.roundTo(MILLISECONDS));
            }
            finally {
                inFlightStatusRequests--;
            }
            return buildTaskStatus();
        }

        @GET
        @Path("{taskId}/dynamicfilters")
        @Produces(MediaType.APPLICATION_JSON)
        public synchronized VersionedDynamicFilterDomains acknowledgeAndGetNewDynamicFilterDomains(
                @PathParam("taskId") TaskId taskId,
                @HeaderParam(TRINO_CURRENT_VERSION) Long currentDynamicFiltersVersion,
                @Context UriInfo uriInfo)
                throws Exception
        {
            dynamicFiltersFetchCounter++;
            // keep incoming dynamicfilters request log for debugging purposes
            dynamicFiltersFetchRequests.add(new DynamicFiltersFetchRequest(
                    uriInfo.getRequestUri().toString(),
                    taskId,
                    currentDynamicFiltersVersion,
                    dynamicFilterDomains
                            .map(VersionedDynamicFilterDomains::getVersion)
                            .orElse(-1L)));

            if (dynamicFilterBlocked.getAsBoolean()) {
                throw new SocketTimeoutException("Dynamic filter response not ready");
            }

            if (dynamicFilterFailureCount.orElse(0) > 0) {
                dynamicFilterFailureCount = OptionalInt.of(dynamicFilterFailureCount.orElseThrow() - 1);
                throw dynamicFilterFailure.orElseThrow();
            }

            return dynamicFilterDomains.orElse(null);
        }

        @GET
        @Path("{taskId}/runtimeconstraints")
        @Produces(MediaType.APPLICATION_JSON)
        public synchronized RuntimeConstraintContributionBatch acknowledgeAndGetRuntimeConstraintContributions(
                @PathParam("taskId") TaskId taskId,
                @HeaderParam(TRINO_RUNTIME_CONSTRAINT_SEQUENCE) long acknowledgedSequence)
        {
            RuntimeConstraintContributionBatch contributions = runtimeConstraintContributions.orElseThrow();
            if (acknowledgedSequence >= contributions.sequence()) {
                return new RuntimeConstraintContributionBatch(contributions.formatVersion(), contributions.sequence(), contributions.generation(), ImmutableList.of());
            }
            return contributions;
        }

        @DELETE
        @Path("{taskId}")
        @Produces(MediaType.APPLICATION_JSON)
        public synchronized TaskInfo deleteTask(
                @PathParam("taskId") TaskId taskId,
                @QueryParam("abort") @DefaultValue("true") boolean abort,
                @HeaderParam(TRINO_NODE_INSTANCE_ID) String expectedNodeInstanceId,
                @Context UriInfo uriInfo)
        {
            checkNodeInstance(expectedNodeInstanceId);
            deletedNodeInstanceIds.add(expectedNodeInstanceId);
            lastActivityNanos.set(System.nanoTime());

            if (failureScenario == FailureScenario.STUCK_TERMINATING && !taskState.isDone()) {
                // the worker accepts the request (a new status version), but never finishes terminating the task
                taskState = abort ? ABORTING : CANCELING;
                version++;
            }
            else if (!taskState.isDone()) {
                taskState = abort ? ABORTED : CANCELED;
            }
            return buildTaskInfo();
        }

        @POST
        @Path("{taskId}/fail")
        @Consumes(MediaType.APPLICATION_JSON)
        @Produces(MediaType.APPLICATION_JSON)
        public synchronized TaskInfo failTask(
                @PathParam("taskId") TaskId taskId,
                FailTaskRequest failTaskRequest,
                @HeaderParam(TRINO_NODE_INSTANCE_ID) String expectedNodeInstanceId)
        {
            checkNodeInstance(expectedNodeInstanceId);
            lastActivityNanos.set(System.nanoTime());

            if (failureScenario == FailureScenario.STUCK_TERMINATING && !taskState.isDone()) {
                taskState = TaskState.FAILING;
                version++;
            }
            else if (!taskState.isDone()) {
                taskState = FAILED;
            }
            return buildTaskInfo();
        }

        @POST
        @Path("{taskId}/join/{planNodeId}/extract-key")
        @Consumes(MediaType.APPLICATION_JSON)
        @Produces(TRINO_PAGES)
        public synchronized Response extractJoinKey(
                @PathParam("planNodeId") PlanNodeId planNodeId,
                ExtractJoinKeyRequest request,
                @HeaderParam(TRINO_NODE_INSTANCE_ID) String expectedNodeInstanceId)
        {
            checkJoinKeyRequest(planNodeId, expectedNodeInstanceId);
            extractJoinKeyRequests.add(request);
            if (joinKeyRows.length() == 0) {
                return Response.ok().header(TRINO_JOIN_KEY_STATUS, TOO_LARGE).build();
            }
            return Response.ok(joinKeyRows.getBytes()).header(TRINO_JOIN_KEY_STATUS, EXTRACTED).build();
        }

        /**
         * Accepts only one set of rows.
         */
        @POST
        @Path("{taskId}/join/{planNodeId}/install-key")
        @Consumes(TRINO_PAGES)
        @Produces(MediaType.APPLICATION_JSON)
        public synchronized InstallJoinKeyResponse installJoinKey(
                @PathParam("planNodeId") PlanNodeId planNodeId,
                byte[] rows,
                @HeaderParam(TRINO_NODE_INSTANCE_ID) String expectedNodeInstanceId)
        {
            checkJoinKeyRequest(planNodeId, expectedNodeInstanceId);
            return new InstallJoinKeyResponse(wrappedBuffer(rows).equals(utf8Slice("rows")) ? ACCEPTED : REFUSED);
        }

        private void checkJoinKeyRequest(PlanNodeId planNodeId, String expectedNodeInstanceId)
        {
            checkNodeInstance(expectedNodeInstanceId);
            if (joinKeyFailure || !planNodeId.toString().equals("join")) {
                throw new WebApplicationException(Response.status(Response.Status.SERVICE_UNAVAILABLE).build());
            }
        }

        public synchronized void setJoinKeyRows(Slice joinKeyRows)
        {
            this.joinKeyRows = joinKeyRows;
        }

        public synchronized void setJoinKeyFailure()
        {
            this.joinKeyFailure = true;
        }

        public synchronized List<ExtractJoinKeyRequest> getExtractJoinKeyRequests()
        {
            return ImmutableList.copyOf(extractJoinKeyRequests);
        }

        public synchronized void setOutputSkew(OutputSkewReport outputSkew)
        {
            this.outputSkew = Optional.of(outputSkew);
        }

        private void checkNodeInstance(String expectedNodeInstanceId)
        {
            String nodeInstanceId = NODE_INSTANCE_ID;
            if (failureScenario == FailureScenario.NODE_RESTARTED_BEFORE_TASK_CREATED || nodeRestarted) {
                nodeInstanceId = RESTARTED_NODE_INSTANCE_ID;
            }
            if (!nodeInstanceId.equals(expectedNodeInstanceId)) {
                lastActivityNanos.set(System.nanoTime());
                throw new WebApplicationException(Response.status(Response.Status.PRECONDITION_FAILED)
                        .header(TRINO_NODE_INSTANCE_ID, nodeInstanceId)
                        .build());
            }
        }

        public void setInitialTaskInfo(TaskInfo initialTaskInfo)
        {
            this.initialTaskInfo = initialTaskInfo;
            this.initialTaskStatus = initialTaskInfo.taskStatus();
            this.taskState = initialTaskStatus.state();
            this.version = initialTaskStatus.version();
            switch (failureScenario) {
                case TASK_MISMATCH_WHEN_VERSION_IS_HIGH -> {
                    // Make the initial version large enough.
                    // This way, the version number can't be reached if it is reset to 0.
                    version = 1_000_000;
                }
                case TASK_MISMATCH, NODE_RESTARTED_BEFORE_TASK_CREATED, NODE_RESTARTED_BEFORE_FIRST_RESPONSE, REJECTED_EXECUTION, STUCK_TERMINATING, NO_FAILURE -> {}
                default -> throw new UnsupportedOperationException();
            }
        }

        public synchronized void setDynamicFilterDomains(VersionedDynamicFilterDomains dynamicFilterDomains)
        {
            this.dynamicFilterDomains = Optional.of(dynamicFilterDomains);
        }

        public synchronized void setDynamicFilterBlocked(BooleanSupplier dynamicFilterBlocked)
        {
            this.dynamicFilterBlocked = requireNonNull(dynamicFilterBlocked, "dynamicFilterBlocked is null");
        }

        public synchronized void setTaskState(TaskState taskState)
        {
            this.taskState = requireNonNull(taskState, "taskState is null");
            this.version++;
            notifyAll();
        }

        public synchronized void setDynamicFilterFailure(Exception exception, int failureCount)
        {
            this.dynamicFilterFailure = Optional.of(exception);
            this.dynamicFilterFailureCount = OptionalInt.of(failureCount);
        }

        public synchronized void setRuntimeConstraintContributions(RuntimeConstraintContributionBatch runtimeConstraintContributions)
        {
            this.runtimeConstraintContributions = Optional.of(runtimeConstraintContributions);
        }

        public synchronized List<RuntimeConstraintUpdateBatch> getRuntimeConstraintUpdates()
        {
            return ImmutableList.copyOf(runtimeConstraintUpdates);
        }

        /// The wiring the task reports, as a worker's task does once it applied the requests the coordinator sent it.
        public synchronized void setRuntimeConstraintWiringReport(RuntimeConstraintWiringReport runtimeConstraintWiringReport)
        {
            this.runtimeConstraintWiringReport = runtimeConstraintWiringReport;
        }

        public synchronized long getRuntimeConstraintContributionAcknowledgement()
        {
            return runtimeConstraintContributionAcknowledgement;
        }

        public Map<DynamicFilterId, Domain> getLatestDynamicFilterFromCoordinator()
        {
            return latestDynamicFilterFromCoordinator;
        }

        public synchronized List<SaltedKeys> getSaltedKeysFromCoordinator()
        {
            return ImmutableList.copyOf(saltedKeysFromCoordinator);
        }

        public synchronized long getStatusFetchCounter()
        {
            return statusFetchCounter;
        }

        public synchronized long getStatusRequestCounter()
        {
            return statusRequestCounter;
        }

        public synchronized int getInFlightStatusRequests()
        {
            return inFlightStatusRequests;
        }

        public synchronized long getTaskInfoFetchCounter()
        {
            return taskInfoFetchCounter;
        }

        public synchronized long getCreateOrUpdateCounter()
        {
            return createOrUpdateCounter;
        }

        public synchronized long getDynamicFiltersFetchCounter()
        {
            return dynamicFiltersFetchCounter;
        }

        public synchronized long getDynamicFiltersSentCounter()
        {
            return dynamicFiltersSentCounter;
        }

        public synchronized List<DynamicFiltersFetchRequest> getDynamicFiltersFetchRequests()
        {
            return ImmutableList.copyOf(dynamicFiltersFetchRequests);
        }

        private TaskInfo buildTaskInfo()
        {
            return new TaskInfo(
                    buildTaskStatus(),
                    initialTaskInfo.lastHeartbeat(),
                    initialTaskInfo.outputBuffers(),
                    initialTaskInfo.noMoreSplits(),
                    initialTaskInfo.stats(),
                    initialTaskInfo.estimatedMemory(),
                    initialTaskInfo.needsPlan() && !planReceived,
                    runtimeConstraintWiringReport);
        }

        private TaskStatus buildTaskStatus()
        {
            statusFetchCounter++;
            // Change the task instance id after 10th fetch to simulate worker restart
            switch (failureScenario) {
                case TASK_MISMATCH, TASK_MISMATCH_WHEN_VERSION_IS_HIGH -> {
                    if (statusFetchCounter == 10) {
                        taskInstanceId = NEW_TASK_INSTANCE_ID;
                        version = 0;
                    }
                }
                case REJECTED_EXECUTION -> {
                    // close the client while answering this request, which still succeeds, so whichever request comes next is rejected
                    if (statusFetchCounter == 10) {
                        httpClient.get().close();
                    }
                }
                case NODE_RESTARTED_BEFORE_TASK_CREATED, NODE_RESTARTED_BEFORE_FIRST_RESPONSE, STUCK_TERMINATING, NO_FAILURE -> {}
                default -> throw new UnsupportedOperationException();
            }

            // a stuck worker keeps reporting an identical status, so the coordinator observes no status change
            // and only the termination timer can fail the task
            if (failureScenario != FailureScenario.STUCK_TERMINATING || !taskState.isTerminating()) {
                version++;
            }

            return new TaskStatus(
                    initialTaskStatus.taskId(),
                    taskInstanceId,
                    version,
                    taskState,
                    initialTaskStatus.self(),
                    "fake",
                    false,
                    initialTaskStatus.failures(),
                    initialTaskStatus.queuedPartitionedDrivers(),
                    initialTaskStatus.runningPartitionedDrivers(),
                    initialTaskStatus.outputBufferStatus(),
                    initialTaskStatus.outputDataSize(),
                    initialTaskStatus.writerInputDataSize(),
                    initialTaskStatus.physicalWrittenDataSize(),
                    initialTaskStatus.maxWriterCount(),
                    initialTaskStatus.memoryReservation(),
                    initialTaskStatus.peakMemoryReservation(),
                    initialTaskStatus.revocableMemoryReservation(),
                    initialTaskStatus.fullGcCount(),
                    initialTaskStatus.fullGcTime(),
                    dynamicFilterDomains.map(VersionedDynamicFilterDomains::getVersion).orElse(INITIAL_DYNAMIC_FILTERS_VERSION),
                    initialTaskStatus.queuedPartitionedSplitsWeight(),
                    initialTaskStatus.runningPartitionedSplitsWeight(),
                    runtimeConstraintContributions.map(RuntimeConstraintContributionBatch::sequence).orElse(0L),
                    runtimeConstraintUpdates.isEmpty() ? 0 : runtimeConstraintUpdates.getLast().sequence(),
                    ImmutableSet.of(),
                    outputSkew,
                    Optional.empty());
        }

        private record DynamicFiltersFetchRequest(
                String uriInfo,
                TaskId taskId,
                Long currentDynamicFiltersVersion,
                long storedDynamicFiltersVersion)
        {
            private DynamicFiltersFetchRequest
            {
                requireNonNull(uriInfo, "uriInfo is null");
                requireNonNull(taskId, "taskId is null");
                requireNonNull(currentDynamicFiltersVersion, "currentDynamicFiltersVersion is null");
            }
        }
    }
}
