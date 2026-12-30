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
package io.trino.server.protocol;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.http.client.testing.TestingHttpClient;
import io.airlift.jaxrs.testing.MockUriInfo;
import io.airlift.json.JsonCodec;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.client.Column;
import io.trino.client.QueryResults;
import io.trino.exchange.ExchangeDataSource;
import io.trino.exchange.ExchangeInput;
import io.trino.execution.BaseTestSqlTaskManager.MockLocationFactory;
import io.trino.execution.BasicStageInfo;
import io.trino.execution.BasicStagesInfo;
import io.trino.execution.QueryExecution;
import io.trino.execution.QueryManager;
import io.trino.execution.QueryManagerConfig;
import io.trino.execution.QueryState;
import io.trino.execution.StageId;
import io.trino.execution.StageState;
import io.trino.execution.scheduler.NodeSchedulerConfig;
import io.trino.memory.ClusterMemoryManager;
import io.trino.memory.MemoryInfo;
import io.trino.memory.MemoryManagerConfig;
import io.trino.memory.NoneLowMemoryKiller;
import io.trino.node.TestingInternalNodeManager;
import io.trino.operator.OperatorInfo;
import io.trino.server.BasicQueryStats;
import io.trino.server.ExternalUriInfo;
import io.trino.server.ResultQueryInfo;
import io.trino.server.ServerConfig;
import io.trino.spi.QueryId;
import org.junit.jupiter.api.Test;
import org.weakref.jmx.MBeanExporter;
import tools.jackson.core.JsonGenerator;
import tools.jackson.core.ObjectWriteContext;

import javax.management.MBeanServerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.Queue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.util.concurrent.Futures.immediateFuture;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.execution.BasicStageStats.EMPTY_STAGE_STATS;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.plugin.base.util.JsonUtils.jsonFactory;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.assertj.core.api.Assertions.assertThat;

class TestQuery
{
    @Test
    void testMarkResultsConsumedIfReadyOnlyInvokesOnce()
    {
        Session session = testSessionBuilder().build();
        try (QueryFixture fixture = createQueryFixture(session, List.of(), false)) {
            for (int i = 0; i < 50; i++) {
                fixture.query.markResultsConsumedIfReady();
            }

            assertThat(fixture.queryManager.resultsConsumedCalls.get()).isEqualTo(1);
        }
    }

    @Test
    void testStageLessCallResultsSurvivePurgerBeforeFirstFetch()
            throws Exception
    {
        Session session = testSessionBuilder().build();
        ResultQueryInfo callQueryInfo = createResultQueryInfo(session.getQueryId(), QueryState.FINISHING, "CALL", Optional.empty());
        Map<String, Long> callMetrics = ImmutableMap.of("added_files_count", 3L);

        try (QueryFixture fixture = createQueryFixture(session, List.of(), false, callQueryInfo, Optional.of(callMetrics))) {
            // Simulate purger marking results consumed before the client fetches page 0
            for (int i = 0; i < 50; i++) {
                fixture.query.markResultsConsumedIfReady();
            }
            assertThat(fixture.queryManager.resultsConsumedCalls.get()).isEqualTo(1);

            ExternalUriInfo externalUriInfo = new ExternalUriInfo(MockUriInfo.from("http://coordinator:8080/v1/statement/executing/q/s/0"), "");
            QueryResults results = fixture.query.waitForResults(0, externalUriInfo, new Duration(10, MILLISECONDS)).get().queryResults();
            assertThat(results.getColumns())
                    .extracting(Column::getName)
                    .containsExactly("metric_name", "metric_value");
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            try (JsonGenerator generator = jsonFactory().createGenerator(ObjectWriteContext.empty(), output)) {
                ((JsonBytesQueryData) results.getData()).writeTo(generator);
            }
            assertThat(output.toString(StandardCharsets.UTF_8))
                    .isEqualTo("[[\"added_files_count\",3]]");
        }
    }

    private static QueryFixture createQueryFixture(Session session, List<Slice> pages, boolean setOutputInfo)
    {
        QueryId queryId = session.getQueryId();
        StageId stageId = new StageId(queryId, 0);
        BasicStageInfo stageInfo = new BasicStageInfo(stageId, StageState.RUNNING, false, EMPTY_STAGE_STATS, ImmutableList.of(), ImmutableList.of());
        BasicStagesInfo stagesInfo = new BasicStagesInfo(stageId, ImmutableList.of(stageInfo));
        return createQueryFixture(session, pages, setOutputInfo, createResultQueryInfo(queryId, QueryState.RUNNING, null, Optional.of(stagesInfo)), Optional.empty());
    }

    private static QueryFixture createQueryFixture(
            Session session,
            List<Slice> pages,
            boolean setOutputInfo,
            ResultQueryInfo resultQueryInfo,
            Optional<Map<String, Long>> callResult)
    {
        TestingInternalNodeManager nodeManager = TestingInternalNodeManager.createDefault();
        ClusterMemoryManager memoryManager = new ClusterMemoryManager(
                new TestingHttpClient(_ -> {
                    throw new UnsupportedOperationException();
                }),
                nodeManager,
                new MockLocationFactory(),
                new MBeanExporter(MBeanServerFactory.newMBeanServer()),
                JsonCodec.jsonCodec(MemoryInfo.class),
                new NoneLowMemoryKiller(),
                new NoneLowMemoryKiller(),
                new ServerConfig(),
                new MemoryManagerConfig(),
                new NodeSchedulerConfig());
        RecordingQueryManager queryManager = new RecordingQueryManager(memoryManager, resultQueryInfo, callResult);
        ScheduledExecutorService timeoutExecutor = newSingleThreadScheduledExecutor();
        InMemoryExchangeDataSource dataSource = new InMemoryExchangeDataSource(pages);
        Query query = new Query(
                session,
                Slug.createNew(),
                queryManager,
                Optional.empty(),
                dataSource,
                directExecutor(),
                timeoutExecutor,
                TESTING_BLOCK_ENCODING_SERDE);
        if (setOutputInfo) {
            query.setQueryOutputInfo(new QueryExecution.QueryOutputInfo(
                    ImmutableList.of("col0"),
                    ImmutableList.of(BIGINT),
                    new ArrayDeque<>(),
                    false));
        }
        return new QueryFixture(query, queryManager, memoryManager, dataSource, timeoutExecutor);
    }

    private static ResultQueryInfo createResultQueryInfo(QueryId queryId, QueryState state, String updateType, Optional<BasicStagesInfo> stages)
    {
        return new ResultQueryInfo(
                queryId,
                state,
                true,
                updateType,
                new BasicQueryStats(
                        Instant.ofEpochMilli(1),
                        Instant.ofEpochMilli(2),
                        new Duration(0, NANOSECONDS),
                        new Duration(0, NANOSECONDS),
                        new Duration(0, NANOSECONDS),
                        new Duration(0, NANOSECONDS),
                        0,
                        1,
                        0,
                        1,
                        0,
                        0,
                        0,
                        DataSize.ofBytes(0),
                        DataSize.ofBytes(0),
                        DataSize.ofBytes(0),
                        DataSize.ofBytes(0),
                        0.0,
                        0.0,
                        DataSize.ofBytes(0),
                        DataSize.ofBytes(0),
                        DataSize.ofBytes(0),
                        DataSize.ofBytes(0),
                        new Duration(0, NANOSECONDS),
                        new Duration(0, NANOSECONDS),
                        new Duration(0, NANOSECONDS),
                        new Duration(0, NANOSECONDS),
                        new Duration(0, NANOSECONDS),
                        new Duration(0, NANOSECONDS),
                        new Duration(0, NANOSECONDS),
                        new Duration(0, NANOSECONDS),
                        false,
                        ImmutableSet.of(),
                        OptionalDouble.empty(),
                        OptionalDouble.empty()),
                null,
                stages,
                false,
                null,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                false,
                ImmutableSet.of(),
                ImmutableMap.of(),
                ImmutableSet.of(),
                ImmutableMap.of(),
                ImmutableMap.of(),
                ImmutableSet.of(),
                Optional.empty(),
                false,
                ImmutableList.of());
    }

    private record QueryFixture(
            Query query,
            RecordingQueryManager queryManager,
            ClusterMemoryManager memoryManager,
            InMemoryExchangeDataSource dataSource,
            ScheduledExecutorService timeoutExecutor)
            implements AutoCloseable
    {
        @Override
        public void close()
        {
            queryManager.stop();
            try {
                memoryManager.destroy();
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            timeoutExecutor.shutdownNow();
        }
    }

    private static class RecordingQueryManager
            extends QueryManager
    {
        private final ResultQueryInfo resultQueryInfo;
        private final Optional<Map<String, Long>> callResult;
        private final AtomicInteger resultsConsumedCalls = new AtomicInteger();

        RecordingQueryManager(ClusterMemoryManager memoryManager, ResultQueryInfo resultQueryInfo, Optional<Map<String, Long>> callResult)
        {
            super(memoryManager, noopTracer(), new QueryManagerConfig());
            this.resultQueryInfo = resultQueryInfo;
            this.callResult = callResult;
        }

        @Override
        public ResultQueryInfo getResultQueryInfo(QueryId queryId)
        {
            return resultQueryInfo;
        }

        @Override
        public Optional<Map<String, Long>> getCallResult(QueryId queryId)
        {
            return callResult;
        }

        @Override
        public void recordHeartbeat(QueryId queryId) {}

        @Override
        public void resultsConsumed(QueryId queryId)
        {
            resultsConsumedCalls.incrementAndGet();
        }

        @Override
        public QueryState getQueryState(QueryId queryId)
        {
            return resultQueryInfo.state();
        }

        @Override
        public ListenableFuture<QueryState> getStateChange(QueryId queryId, QueryState currentState)
        {
            return immediateFuture(QueryState.FINISHED);
        }

        @Override
        public void failQuery(QueryId queryId, Throwable cause)
        {
            throw new AssertionError("Unexpected query failure", cause);
        }
    }

    private static class InMemoryExchangeDataSource
            implements ExchangeDataSource
    {
        private final Queue<Slice> pages;
        private boolean closed;

        InMemoryExchangeDataSource(List<Slice> pages)
        {
            this.pages = new ArrayDeque<>(pages);
        }

        @Override
        public Slice pollPage()
        {
            return pages.poll();
        }

        @Override
        public boolean isFinished()
        {
            return closed || pages.isEmpty();
        }

        @Override
        public ListenableFuture<Void> isBlocked()
        {
            return immediateVoidFuture();
        }

        @Override
        public void addInput(ExchangeInput input) {}

        @Override
        public void noMoreInputs() {}

        @Override
        public OperatorInfo getInfo()
        {
            return null;
        }

        @Override
        public boolean usesExternalStorage()
        {
            return false;
        }

        @Override
        public void close()
        {
            closed = true;
            pages.clear();
        }
    }
}
