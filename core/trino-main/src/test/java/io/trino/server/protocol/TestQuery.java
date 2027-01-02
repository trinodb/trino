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
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.http.client.testing.TestingHttpClient;
import io.airlift.jaxrs.testing.MockUriInfo;
import io.airlift.json.JsonCodec;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.client.Column;
import io.trino.client.QueryResults;
import io.trino.client.spooling.DataAttributes;
import io.trino.client.spooling.EncodedQueryData;
import io.trino.client.spooling.Segment;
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
import io.trino.execution.buffer.PageSerializer;
import io.trino.execution.buffer.PagesSerdeFactory;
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
import io.trino.server.protocol.spooling.SpooledMetadataBlock;
import io.trino.server.protocol.spooling.SpooledMetadataBlockSerde;
import io.trino.server.protocol.spooling.SpoolingQueryDataProducer;
import io.trino.spi.Page;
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
import java.util.ArrayList;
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
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.client.spooling.DataAttribute.EXPIRES_AT;
import static io.trino.client.spooling.DataAttribute.ROWS_COUNT;
import static io.trino.client.spooling.DataAttribute.SEGMENT_SIZE;
import static io.trino.client.spooling.DataAttribute.UNCOMPRESSED_SIZE;
import static io.trino.execution.BasicStageStats.EMPTY_STAGE_STATS;
import static io.trino.execution.buffer.PagesSerdes.createExchangePagesSerdeFactory;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.plugin.base.util.JsonUtils.jsonFactory;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

class TestQuery
{
    @Test
    void testSpooledSegmentBatchTargetAndFullDrain()
            throws Exception
    {
        Session session = testSessionBuilder()
                .setQueryDataEncoding(Optional.of("json+zstd"))
                .build();
        List<Slice> serializedPages = createSpooledPages(session, 2_000);
        int targetSegments = SpoolingQueryDataProducer.TARGET_SPOOLED_SEGMENTS_PER_RESPONSE;

        try (QueryFixture fixture = createQueryFixture(session, serializedPages, true)) {
            ExternalUriInfo externalUriInfo = new ExternalUriInfo(MockUriInfo.from("http://coordinator:8080/v1/statement/executing/q/s/0"), "");

            int totalSegments = 0;
            long expectedOffset = 0;
            int responses = 0;
            long token = 0;
            while (totalSegments < 2_000) {
                QueryResultsResponse response = fixture.query.waitForResults(token++, externalUriInfo, new Duration(1, SECONDS)).get();
                EncodedQueryData data = (EncodedQueryData) response.queryResults().getData();
                if (responses == 0) {
                    assertThat(data.getSegments()).hasSize(targetSegments);
                    assertThat(response.queryResults().getNextUri()).isNotNull();
                }
                assertThat(data.getSegments().size()).isLessThanOrEqualTo(targetSegments);
                for (Segment segment : data.getSegments()) {
                    assertThat(segment.getOffset()).isEqualTo(expectedOffset);
                    expectedOffset += segment.getRowsCount();
                }
                totalSegments += data.getSegments().size();
                responses++;
            }

            assertThat(totalSegments).isEqualTo(2_000);
            assertThat(responses).isEqualTo((2_000 + targetSegments - 1) / targetSegments);
            assertThat(fixture.dataSource.isFinished()).isTrue();
            fixture.query.dispose();
            assertThat(fixture.dataSource.closed).isTrue();
        }
    }

    @Test
    void testMultiSegmentPagesCrossingTargetAndInlinePagesNotCounted()
            throws Exception
    {
        Session session = testSessionBuilder()
                .setQueryDataEncoding(Optional.of("json+zstd"))
                .build();
        PagesSerdeFactory serdeFactory = createExchangePagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, session);
        PageSerializer serializer = serdeFactory.createSerializer(Optional.empty());

        List<SpooledMetadataBlock> page1Blocks = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            page1Blocks.add(spooledBlock(i));
        }
        for (int i = 0; i < 5; i++) {
            page1Blocks.add(inlineBlock(i));
        }
        List<SpooledMetadataBlock> page2Blocks = new ArrayList<>();
        for (int i = 40; i < 70; i++) {
            page2Blocks.add(spooledBlock(i));
        }
        List<SpooledMetadataBlock> page3Blocks = new ArrayList<>();
        for (int i = 70; i < 80; i++) {
            page3Blocks.add(spooledBlock(i));
        }

        List<Slice> spooledMix = List.of(
                serializer.serialize(SpooledMetadataBlockSerde.serialize(page1Blocks)),
                serializer.serialize(SpooledMetadataBlockSerde.serialize(page2Blocks)),
                serializer.serialize(SpooledMetadataBlockSerde.serialize(page3Blocks)));

        try (QueryFixture fixture = createQueryFixture(session, spooledMix, true)) {
            ExternalUriInfo externalUriInfo = new ExternalUriInfo(MockUriInfo.from("http://coordinator:8080/v1/statement/executing/q/s/0"), "");

            // Page 1 has 40 spooled + 5 inline (below 64 target), so page 2 (30 spooled) is also included (70 spooled + 5 inline = 75)
            QueryResultsResponse first = fixture.query.waitForResults(0, externalUriInfo, new Duration(1, SECONDS)).get();
            EncodedQueryData firstData = (EncodedQueryData) first.queryResults().getData();
            assertThat(firstData.getSegments()).hasSize(75);
            assertThat(first.queryResults().getNextUri()).isNotNull();

            // Page 3 begins the next response
            QueryResultsResponse second = fixture.query.waitForResults(1, externalUriInfo, new Duration(1, SECONDS)).get();
            EncodedQueryData secondData = (EncodedQueryData) second.queryResults().getData();
            assertThat(secondData.getSegments()).hasSize(10);
            assertThat(secondData.getSegments().getFirst().getOffset())
                    .isEqualTo(firstData.getSegments().stream().mapToLong(Segment::getRowsCount).sum());
            assertThat(fixture.dataSource.isFinished()).isTrue();
        }

        // Inline-only pages do not count toward the spooled segment target
        List<Slice> inlinePages = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            inlinePages.add(serializer.serialize(SpooledMetadataBlockSerde.serialize(inlineBlock(i))));
        }
        try (QueryFixture fixture = createQueryFixture(session, inlinePages, true)) {
            ExternalUriInfo externalUriInfo = new ExternalUriInfo(MockUriInfo.from("http://coordinator:8080/v1/statement/executing/q/s/0"), "");
            QueryResultsResponse response = fixture.query.waitForResults(0, externalUriInfo, new Duration(1, SECONDS)).get();
            EncodedQueryData data = (EncodedQueryData) response.queryResults().getData();
            assertThat(data.getSegments()).hasSize(100);
            assertThat(fixture.dataSource.isFinished()).isTrue();
        }
    }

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

    @Test
    void testLastResponseWaitsForFinalQueryInfo()
    {
        Session session = testSessionBuilder().build();
        try (QueryFixture fixture = createQueryFixture(session, List.of(), false)) {
            fixture.query.markResultsConsumedIfReady();

            ExternalUriInfo externalUriInfo = new ExternalUriInfo(MockUriInfo.from("http://coordinator:8080/v1/statement/executing/q/s/0"), "");
            ListenableFuture<QueryResultsResponse> response = fixture.query.waitForResults(0, externalUriInfo, new Duration(1, MINUTES));
            assertThat(response).isNotDone();

            fixture.queryManager.finalQueryInfoFuture.set(null);
            assertThat(response).succeedsWithin(10, SECONDS);
        }
    }

    private static SpooledMetadataBlock spooledBlock(int index)
    {
        DataAttributes attributes = DataAttributes.builder()
                .set(ROWS_COUNT, 10_000L)
                .set(SEGMENT_SIZE, 4_000_000)
                .set(UNCOMPRESSED_SIZE, 16_000_000)
                .set(EXPIRES_AT, "2026-12-29T12:00:00Z")
                .build();
        return new SpooledMetadataBlock.Spooled(
                attributes,
                utf8Slice("encodedIdentifierPayload_" + index + "_ABCDEFGHJKMNPQRSTVWXYZ0123456789-_="),
                Optional.empty(),
                ImmutableMap.of());
    }

    private static SpooledMetadataBlock inlineBlock(int index)
    {
        DataAttributes attributes = DataAttributes.builder()
                .set(ROWS_COUNT, 1L)
                .set(SEGMENT_SIZE, 8)
                .build();
        return SpooledMetadataBlock.forInlineData(attributes, utf8Slice("row-" + index));
    }

    private static List<Slice> createSpooledPages(Session session, int count)
    {
        PagesSerdeFactory serdeFactory = createExchangePagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, session);
        PageSerializer serializer = serdeFactory.createSerializer(Optional.empty());
        List<Slice> serializedPages = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            Page page = SpooledMetadataBlockSerde.serialize(spooledBlock(i));
            serializedPages.add(serializer.serialize(page));
        }
        return serializedPages;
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
        private final SettableFuture<Void> finalQueryInfoFuture = SettableFuture.create();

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
        public ListenableFuture<Void> getFinalQueryInfoFuture(QueryId queryId)
        {
            return finalQueryInfoFuture;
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
