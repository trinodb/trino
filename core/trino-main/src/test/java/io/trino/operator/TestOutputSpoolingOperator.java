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
package io.trino.operator;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.trino.Session;
import io.trino.client.spooling.DataAttributes;
import io.trino.metadata.SessionPropertyManager;
import io.trino.operator.OutputSpoolingOperatorFactory.OutputSpoolingInfo;
import io.trino.server.protocol.spooling.QueryDataEncoder;
import io.trino.server.protocol.spooling.SpooledMetadataBlock;
import io.trino.server.protocol.spooling.SpoolingConfig;
import io.trino.server.protocol.spooling.SpoolingSessionProperties;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.spool.SpooledLocation;
import io.trino.spi.spool.SpooledLocation.DirectLocation;
import io.trino.spi.spool.SpooledSegmentHandle;
import io.trino.spi.spool.SpoolingContext;
import io.trino.spi.spool.SpoolingManager;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SequencePageBuilder.createSequencePage;
import static io.trino.client.spooling.DataAttribute.ROWS_COUNT;
import static io.trino.client.spooling.DataAttribute.SEGMENT_SIZE;
import static io.trino.operator.OutputSpoolingOperatorFactory.OutputSpooler.SPOOLING_THRESHOLD;
import static io.trino.server.protocol.spooling.SpooledMetadataBlockSerde.deserialize;
import static io.trino.server.protocol.spooling.SpoolingSessionProperties.INITIAL_SEGMENT_SIZE;
import static io.trino.server.protocol.spooling.SpoolingSessionProperties.INLINING_ENABLED;
import static io.trino.server.protocol.spooling.SpoolingSessionProperties.INLINING_MAX_ROWS;
import static io.trino.server.protocol.spooling.SpoolingSessionProperties.INLINING_MAX_SIZE;
import static io.trino.server.protocol.spooling.SpoolingSessionProperties.MAX_SEGMENT_SIZE;
import static io.trino.spi.spool.SpooledLocation.coordinatorLocation;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static java.lang.Math.toIntExact;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
public class TestOutputSpoolingOperator
{
    private ExecutorService executor;
    private ScheduledExecutorService scheduledExecutor;

    @BeforeEach
    public void setUp()
    {
        executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
        scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));
    }

    @AfterEach
    public void tearDown()
    {
        executor.shutdownNow();
        scheduledExecutor.shutdownNow();
    }

    // ~6 MB of BIGINT data: too many rows/bytes to be inlined proactively, and several times the 2 MB
    // inlining threshold so the spooled segment is split into multiple inlined segments on fallback.
    private static final int LARGE_ROW_COUNT = 700_000;

    @Test
    public void testSpoolsWhenStorageIsAvailable()
    {
        // The segment is spooled as a single segment when the spooling storage works
        List<SpooledMetadataBlock> segments = process(new TestingSpoolingManager(), largeInput(), true);

        assertThat(segments).hasSize(1);
        assertThat(segments).allMatch(SpooledMetadataBlock.Spooled.class::isInstance);
    }

    @Test
    public void testFallbackSplitsLargeSegmentIntoSmallerInlinedSegments()
    {
        // When the spooling storage is transiently down, the segment that failed to spool is split into
        // several smaller inlined segments, each below the 2 MB inlining threshold
        List<SpooledMetadataBlock> segments = process(new RecoverableFailingSpoolingManager(), largeInput(), true);

        assertThat(segments).hasSize(4);
        assertThat(segments).allMatch(SpooledMetadataBlock.Inlined.class::isInstance);
        assertThat(segments).allMatch(segment -> segment.attributes().get(SEGMENT_SIZE, Integer.class) < SPOOLING_THRESHOLD);
        assertThat(segments).allMatch(segment -> segment.attributes().get(ROWS_COUNT, Long.class) < 235_000); // ~SPOOLING_THRESHOLD of BIGINT values
        // No data is lost: the rows of the failed segment are preserved across the inlined segments
        assertThat(totalRows(segments)).isEqualTo(LARGE_ROW_COUNT);
    }

    @Test
    public void testFailsWhenSpoolingFailsWithUnrecoverableError()
    {
        // An unrecoverable failure (e.g. invalid credentials) is not masked by inlining even when
        // inlining is enabled - the query fails so the underlying problem is surfaced
        assertThatThrownBy(() -> process(new UnrecoverableFailingSpoolingManager(), largeInput(), true))
                .isInstanceOf(UncheckedIOException.class)
                .hasMessageContaining("invalid credentials");
    }

    @Test
    public void testFailsWhenSpoolingFailsAndInliningDisabled()
    {
        // With inlining disabled there is no fallback, so even a recoverable spooling failure fails the query
        assertThatThrownBy(() -> process(new RecoverableFailingSpoolingManager(), largeInput(), false))
                .isInstanceOf(UncheckedIOException.class)
                .hasMessageContaining("spooling storage is unavailable");
    }

    @Test
    public void testBufferControllerResync()
            throws Exception
    {
        Session session = createSession(false, "100kB", "200kB");
        DriverContext driverContext = createDriverContext(session);
        OutputSpoolingOperatorFactory factory = new OutputSpoolingOperatorFactory(0, new PlanNodeId("test"), TestOutputSpoolingOperator::rawSizeEncoder, new TestingSpoolingManager());
        Operator operator = factory.createOperator(driverContext);

        long totalInputRows = 0;
        long totalInputBytes = 0;
        ImmutableList.Builder<SpooledMetadataBlock> segments = ImmutableList.builder();
        for (int i = 0; i < 4; i++) {
            Page page = createSequencePage(List.of(BIGINT), 15_000, i * 15_000); // ~135 KB each
            totalInputRows += page.getPositionCount();
            totalInputBytes += page.getSizeInBytes();
            assertThat(operator.needsInput()).isTrue();
            operator.addInput(page);
            collect(operator, segments);
            if (i == 2) {
                // Page 2 leaves a <100kB trailing partition rebuffered; without subtractSpooled this equals totalInputRows
                OutputSpoolingInfo beforeFinish = (OutputSpoolingInfo) operator.getOperatorContext().getOperatorStats().getInfo();
                assertThat(beforeFinish.spooledPositions()).isLessThan(totalInputRows);
                assertThat(beforeFinish.spooledRawBytes()).isLessThan(totalInputBytes);
            }
        }

        operator.finish();
        while (!operator.isFinished()) {
            collect(operator, segments);
        }

        OutputSpoolingInfo info = (OutputSpoolingInfo) operator.getOperatorContext().getOperatorStats().getInfo();
        assertThat(info.spooledPositions()).isEqualTo(totalInputRows);
        assertThat(info.spooledRawBytes()).isEqualTo(totalInputBytes);
        assertThat(totalRows(segments.build())).isEqualTo(totalInputRows);

        operator.close();
        factory.noMoreOperators();
    }

    @Test
    public void testTailInliningRespectsSharedPipelineBudget()
            throws Exception
    {
        // Each driver emits 1,500 rows (~13.5 kB > 10 kB segment size and > 1,000 max inline rows).
        // The oversized page is spooled without exhausting the pipeline budget, leaving a ~363-row
        // buffered remainder that is tail-inlined at finish() until the shared 1,000-row budget runs out.
        Session session = testSessionBuilder(spoolingSessionPropertyManager())
                .setSystemProperty(INLINING_ENABLED, "true")
                .setSystemProperty(INLINING_MAX_ROWS, "1000")
                .setSystemProperty(INLINING_MAX_SIZE, "16kB")
                .setSystemProperty(INITIAL_SEGMENT_SIZE, "10kB")
                .setSystemProperty(MAX_SEGMENT_SIZE, "10kB")
                .build();

        PipelineContext pipelineContext = createTaskContext(executor, scheduledExecutor, session)
                .addPipelineContext(0, true, true, false);
        OutputSpoolingOperatorFactory factory = new OutputSpoolingOperatorFactory(0, new PlanNodeId("test"), TestOutputSpoolingOperator::rawSizeEncoder, new TestingSpoolingManager());

        long totalInlinedRows = 0;
        long totalSpooledRows = 0;
        int driversWithInlinedTail = 0;

        for (int i = 0; i < 3; i++) {
            Operator operator = factory.createOperator(pipelineContext.addDriverContext());
            ImmutableList.Builder<SpooledMetadataBlock> segments = ImmutableList.builder();
            operator.addInput(createSequencePage(List.of(BIGINT), 1_500));
            collect(operator, segments);
            operator.finish();
            while (!operator.isFinished()) {
                collect(operator, segments);
            }
            operator.close();

            List<SpooledMetadataBlock> emitted = segments.build();
            long inlinedCount = emitted.stream().filter(SpooledMetadataBlock.Inlined.class::isInstance).count();
            if (inlinedCount > 0) {
                driversWithInlinedTail++;
            }
            for (SpooledMetadataBlock block : emitted) {
                long rows = block.attributes().get(ROWS_COUNT, Long.class);
                if (block instanceof SpooledMetadataBlock.Inlined) {
                    totalInlinedRows += rows;
                }
                else {
                    totalSpooledRows += rows;
                }
            }
        }
        factory.noMoreOperators();

        // First two drivers inline their buffered tail (~363 rows each); third driver exceeds the shared budget and spools
        assertThat(driversWithInlinedTail).isEqualTo(2);
        assertThat(totalInlinedRows).isGreaterThan(0).isLessThanOrEqualTo(1_000);
        assertThat(totalSpooledRows).isEqualTo(4_500 - totalInlinedRows);
    }

    @Test
    public void testRetainedSizeGuardBoundsMemoryForDictionaryPages()
            throws Exception
    {
        long maxSegmentBytes = 1L * 1024 * 1024;
        long maxExpectedReservedBytes = 4 * maxSegmentBytes; // 2x buffer cap + 1x overshoot page + 1x encoded headroom
        Session session = createSession(false, "512kB", "1MB");

        DriverContext driverContext = createDriverContext(session);
        OutputSpoolingOperatorFactory factory = new OutputSpoolingOperatorFactory(0, new PlanNodeId("test"), TestOutputSpoolingOperator::rawSizeEncoder, new TestingSpoolingManager());
        Operator operator = factory.createOperator(driverContext);

        // 20 pages each retaining ~800 KB dictionary (~16 MB total) with tiny logical size (~9 KB each)
        long peakReservedMemory = 0;
        ImmutableList.Builder<SpooledMetadataBlock> segments = ImmutableList.builder();
        for (int i = 0; i < 20; i++) {
            long[] dictionaryValues = new long[100_000];
            Block dictionary = new LongArrayBlock(dictionaryValues.length, Optional.empty(), dictionaryValues);
            int[] ids = new int[1_000];
            Page page = new Page(DictionaryBlock.create(ids.length, dictionary, ids));

            assertThat(operator.needsInput()).isTrue();
            operator.addInput(page);
            peakReservedMemory = Math.max(peakReservedMemory, driverContext.getMemoryUsage());
            collect(operator, segments);
        }

        operator.finish();
        while (!operator.isFinished()) {
            collect(operator, segments);
        }
        assertThat(driverContext.getMemoryUsage()).isZero();
        operator.close();
        factory.noMoreOperators();

        assertThat(totalRows(segments.build())).isEqualTo(20_000);
        assertThat(peakReservedMemory).isLessThan(maxExpectedReservedBytes);
    }

    @Test
    public void testFinishUpdatesMemoryReservation()
            throws Exception
    {
        Session session = createSession(false, "100kB", "200kB");
        DriverContext driverContext = createDriverContext(session);
        OutputSpoolingOperatorFactory factory = new OutputSpoolingOperatorFactory(0, new PlanNodeId("test"), TestOutputSpoolingOperator::rawSizeEncoder, new TestingSpoolingManager());
        Operator operator = factory.createOperator(driverContext);

        // Buffer a single page below initialSegmentSize, then finish() and verify reservation reflects the change
        operator.addInput(createSequencePage(List.of(BIGINT), 5_000));
        long memoryBeforeFinish = driverContext.getMemoryUsage();
        assertThat(memoryBeforeFinish).isGreaterThan(0);

        operator.finish();
        long memoryAfterFinish = driverContext.getMemoryUsage();
        assertThat(memoryAfterFinish).isNotEqualTo(memoryBeforeFinish);

        ImmutableList.Builder<SpooledMetadataBlock> segments = ImmutableList.builder();
        while (!operator.isFinished()) {
            collect(operator, segments);
        }
        assertThat(driverContext.getMemoryUsage()).isZero();
        assertThat(totalRows(segments.build())).isEqualTo(5_000);
        operator.close();
        factory.noMoreOperators();
    }

    private static List<Page> largeInput()
    {
        return List.of(createSequencePage(List.of(BIGINT), LARGE_ROW_COUNT));
    }

    private List<SpooledMetadataBlock> process(SpoolingManager spoolingManager, List<Page> input, boolean inliningEnabled)
    {
        Session session = createSession(inliningEnabled, "64MB", "64MB");
        DriverContext driverContext = createDriverContext(session);

        OutputSpoolingOperatorFactory factory = new OutputSpoolingOperatorFactory(0, new PlanNodeId("test"), TestOutputSpoolingOperator::rawSizeEncoder, spoolingManager);
        Operator operator = factory.createOperator(driverContext);

        ImmutableList.Builder<SpooledMetadataBlock> segments = ImmutableList.builder();
        for (Page page : input) {
            assertThat(operator.needsInput()).isTrue();
            operator.addInput(page);
            collect(operator, segments);
        }

        operator.finish();
        while (!operator.isFinished()) {
            collect(operator, segments);
        }
        return segments.build();
    }

    private Session createSession(boolean inliningEnabled, String initialSegmentSize, String maxSegmentSize)
    {
        return testSessionBuilder(spoolingSessionPropertyManager())
                .setSystemProperty(INLINING_ENABLED, Boolean.toString(inliningEnabled))
                .setSystemProperty(INITIAL_SEGMENT_SIZE, initialSegmentSize)
                .setSystemProperty(MAX_SEGMENT_SIZE, maxSegmentSize)
                .build();
    }

    private DriverContext createDriverContext(Session session)
    {
        return createTaskContext(executor, scheduledExecutor, session)
                .addPipelineContext(0, true, true, false)
                .addDriverContext();
    }

    private static void collect(Operator operator, ImmutableList.Builder<SpooledMetadataBlock> segments)
    {
        Page output = operator.getOutput();
        if (output != null) {
            segments.addAll(deserialize(output));
        }
    }

    private static long totalRows(List<SpooledMetadataBlock> segments)
    {
        return segments.stream()
                .mapToLong(segment -> segment.attributes().get(ROWS_COUNT, Long.class))
                .sum();
    }

    private static SessionPropertyManager spoolingSessionPropertyManager()
    {
        SessionPropertyManager sessionPropertyManager = new SessionPropertyManager();
        sessionPropertyManager.addSystemSessionProperties(new SpoolingSessionProperties(new SpoolingConfig()).getSessionProperties());
        return sessionPropertyManager;
    }

    /**
     * Minimal encoder that writes one byte per row and reports that as the segment size. The actual
     * bytes are irrelevant for these tests - only the segment sizing and row counts matter.
     */
    private static QueryDataEncoder rawSizeEncoder()
    {
        return new QueryDataEncoder()
        {
            @Override
            public DataAttributes encodeTo(OutputStream output, List<Page> pages)
                    throws IOException
            {
                int rows = toIntExact(pages.stream().mapToLong(Page::getPositionCount).sum());
                output.write(new byte[rows]);
                return DataAttributes.builder()
                        .set(SEGMENT_SIZE, rows)
                        .build();
            }

            @Override
            public String encoding()
            {
                return "test";
            }

            @Override
            public void close() {}
        };
    }

    private static class TestingSpoolingManager
            implements SpoolingManager
    {
        @Override
        public SpooledSegmentHandle create(SpoolingContext context)
        {
            return new TestingSpooledSegmentHandle("segment", context.encoding(), Instant.ofEpochSecond(0));
        }

        @Override
        public OutputStream createOutputStream(SpooledSegmentHandle handle)
                throws IOException
        {
            return OutputStream.nullOutputStream();
        }

        @Override
        public SpooledLocation location(SpooledSegmentHandle handle)
        {
            return coordinatorLocation(utf8Slice(handle.identifier()), Map.of());
        }

        @Override
        public InputStream openInputStream(SpooledSegmentHandle handle)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void acknowledge(SpooledSegmentHandle handle)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<DirectLocation> directLocation(SpooledSegmentHandle handle)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public SpooledSegmentHandle handle(Slice identifier, Map<String, List<String>> headers)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isRecoverableException(IOException exception)
        {
            return false;
        }
    }

    private static class RecoverableFailingSpoolingManager
            extends TestingSpoolingManager
    {
        @Override
        public OutputStream createOutputStream(SpooledSegmentHandle handle)
                throws IOException
        {
            throw new IOException("spooling storage is unavailable");
        }

        @Override
        public boolean isRecoverableException(IOException exception)
        {
            return true;
        }
    }

    private static class UnrecoverableFailingSpoolingManager
            extends TestingSpoolingManager
    {
        @Override
        public OutputStream createOutputStream(SpooledSegmentHandle handle)
                throws IOException
        {
            throw new IOException("invalid credentials");
        }
    }

    private record TestingSpooledSegmentHandle(String identifier, String encoding, Instant expirationTime)
            implements SpooledSegmentHandle {}
}
