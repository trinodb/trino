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
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.trino.Session;
import io.trino.client.spooling.DataAttributes;
import io.trino.metadata.SessionPropertyManager;
import io.trino.operator.OutputSpoolingOperatorFactory.OutputSpooler;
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

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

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
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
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
    private static final long DRAIN_TIMEOUT_NANOS = SECONDS.toNanos(10);

    @Test
    public void testSpoolsWhenStorageIsAvailable()
            throws Exception
    {
        // The segment is spooled as a single segment when the spooling storage works
        List<SpooledMetadataBlock> segments = process(new TestingSpoolingManager(), largeInput(), true);

        assertThat(segments).hasSize(1);
        assertThat(segments).allMatch(SpooledMetadataBlock.Spooled.class::isInstance);
    }

    @Test
    public void testFallbackSplitsLargeSegmentIntoSmallerInlinedSegments()
            throws Exception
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
    public void testFallbackWhenStreamCloseFailsRecoverably()
            throws Exception
    {
        // Small S3 PUTs send the upload from OutputStream.close(); transient failures there must also fall back to inlining
        SpoolingManager failingOnClose = new TestingSpoolingManager()
        {
            @Override
            public OutputStream createOutputStream(SpooledSegmentHandle handle)
            {
                return new OutputStream()
                {
                    @Override
                    public void write(int b) {}

                    @Override
                    public void write(byte[] b, int off, int len) {}

                    @Override
                    public void close()
                            throws IOException
                    {
                        throw new IOException("transient PUT failure on close");
                    }
                };
            }

            @Override
            public boolean isRecoverableException(IOException exception)
            {
                return true;
            }
        };

        List<SpooledMetadataBlock> segments = process(failingOnClose, largeInput(), true);

        assertThat(segments).hasSize(4);
        assertThat(segments).allMatch(SpooledMetadataBlock.Inlined.class::isInstance);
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
    public void testAsyncPipeliningPreservesStrictFifoOrder()
            throws Exception
    {
        Session session = createSession(false, "18kB", "18kB");

        CountDownLatch firstSegmentBlocked = new CountDownLatch(1);
        CountDownLatch releaseFirstSegment = new CountDownLatch(1);
        CountDownLatch laterSegmentsCompleted = new CountDownLatch(3);
        AtomicInteger activeUploads = new AtomicInteger();
        AtomicInteger maxActiveUploads = new AtomicInteger();
        Map<String, Long> uploadedFirstValues = new ConcurrentHashMap<>();
        AtomicLong handleSequence = new AtomicLong();

        SpoolingManager manager = new TestingSpoolingManager()
        {
            @Override
            public SpooledSegmentHandle create(SpoolingContext context)
            {
                return new TestingSpooledSegmentHandle("seg-" + handleSequence.incrementAndGet(), context.encoding(), Instant.ofEpochSecond(0));
            }

            @Override
            public OutputStream createOutputStream(SpooledSegmentHandle handle)
            {
                return new ByteArrayOutputStream()
                {
                    @Override
                    public void close()
                            throws IOException
                    {
                        try {
                            long firstValue = ByteBuffer.wrap(toByteArray()).getLong();
                            uploadedFirstValues.put(handle.identifier(), firstValue);
                            if (firstValue == 0L) {
                                activeUploads.incrementAndGet();
                                maxActiveUploads.accumulateAndGet(activeUploads.get(), Math::max);
                                firstSegmentBlocked.countDown();
                                if (!releaseFirstSegment.await(10, SECONDS)) {
                                    throw new IOException("Timed out waiting to release first segment");
                                }
                            }
                            else {
                                // Wait until segment 0 is blocked so concurrency and overtaking are deterministic
                                if (!firstSegmentBlocked.await(10, SECONDS)) {
                                    throw new IOException("Timed out waiting for first segment");
                                }
                                int active = activeUploads.incrementAndGet();
                                maxActiveUploads.accumulateAndGet(active, Math::max);
                                laterSegmentsCompleted.countDown();
                            }
                        }
                        catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IOException(e);
                        }
                        finally {
                            activeUploads.decrementAndGet();
                        }
                    }
                };
            }
        };

        DriverContext driverContext = createDriverContext(session);
        OutputSpoolingOperatorFactory factory = newFactory(TestOutputSpoolingOperator::firstValueEncoder, manager, 4);
        Operator operator = factory.createOperator(driverContext);

        // Feed 4 pages (2,048 BIGINT rows = 18,432 B = exact 18kB partition each)
        for (int i = 0; i < 4; i++) {
            assertThat(operator.isBlocked().isDone()).isTrue();
            assertThat(operator.needsInput()).isTrue();
            operator.addInput(createSequencePage(List.of(BIGINT), 2_048, i * 10_000));
        }

        assertThat(firstSegmentBlocked.await(10, SECONDS)).isTrue();
        assertThat(laterSegmentsCompleted.await(10, SECONDS)).isTrue();
        assertThat(maxActiveUploads.get()).isGreaterThanOrEqualTo(2);
        assertThat(operator.needsInput()).isFalse();
        assertThat(operator.getOutput()).isNull();
        ListenableFuture<Void> blocked = operator.isBlocked();
        assertThat(blocked.isDone()).isFalse();

        releaseFirstSegment.countDown();
        blocked.get(10, SECONDS);

        ImmutableList.Builder<SpooledMetadataBlock> segments = ImmutableList.builder();
        collect(operator, segments);
        operator.finish();
        drain(operator, segments);
        operator.close();
        factory.noMoreOperators();

        List<Long> emittedOrder = segments.build().stream()
                .map(SpooledMetadataBlock.Spooled.class::cast)
                .map(block -> uploadedFirstValues.get(block.identifier().toStringUtf8()))
                .toList();
        assertThat(emittedOrder).containsExactly(0L, 10_000L, 20_000L, 30_000L);
    }

    @Test
    public void testStateChangeWithUnfinishedHeadAndSpareCapacity()
            throws Exception
    {
        Session session = createSession(false, "18kB", "18kB");
        CountDownLatch uploadStarted = new CountDownLatch(1);
        CountDownLatch releaseUpload = new CountDownLatch(1);

        SpoolingManager manager = new TestingSpoolingManager()
        {
            @Override
            public OutputStream createOutputStream(SpooledSegmentHandle handle)
            {
                return new OutputStream()
                {
                    @Override
                    public void write(int b) {}

                    @Override
                    public void write(byte[] b, int off, int len) {}

                    @Override
                    public void close()
                            throws IOException
                    {
                        uploadStarted.countDown();
                        try {
                            if (!releaseUpload.await(10, SECONDS)) {
                                throw new IOException("Timed out waiting to release upload");
                            }
                        }
                        catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IOException(e);
                        }
                    }
                };
            }
        };

        DriverContext driverContext = createDriverContext(session);
        OutputSpoolingOperatorFactory factory = newFactory(TestOutputSpoolingOperator::rawSizeEncoder, manager, 4);
        Operator operator = factory.createOperator(driverContext);

        // One upload in flight leaves 3 spare slots: operator accepts more input, yet stateChange waits on the head
        operator.addInput(createSequencePage(List.of(BIGINT), 2_048));
        assertThat(uploadStarted.await(10, SECONDS)).isTrue();
        assertThat(operator.needsInput()).isTrue();
        assertThat(operator.isBlocked().isDone()).isTrue();
        ListenableFuture<Void> stateChange = operator.stateChange();
        assertThat(stateChange.isDone()).isFalse();

        releaseUpload.countDown();
        stateChange.get(10, SECONDS);

        ImmutableList.Builder<SpooledMetadataBlock> segments = ImmutableList.builder();
        operator.finish();
        drain(operator, segments);
        assertThat(totalRows(segments.build())).isEqualTo(2_048);
        operator.close();
        factory.noMoreOperators();
    }

    @Test
    public void testEncodingFailurePropagatesBeforeOpeningStorageStream()
            throws Exception
    {
        Session session = createSession(false, "18kB", "18kB");
        AtomicInteger streamsCreated = new AtomicInteger();

        SpoolingManager manager = new TestingSpoolingManager()
        {
            @Override
            public OutputStream createOutputStream(SpooledSegmentHandle handle)
            {
                streamsCreated.incrementAndGet();
                return OutputStream.nullOutputStream();
            }
        };

        Supplier<QueryDataEncoder> failingEncoder = () -> new QueryDataEncoder()
        {
            @Override
            public DataAttributes encodeTo(OutputStream output, List<Page> pages)
            {
                throw new IllegalStateException("encoder boom");
            }

            @Override
            public String encoding()
            {
                return "failing";
            }

            @Override
            public void close() {}
        };

        DriverContext driverContext = createDriverContext(session);
        OutputSpoolingOperatorFactory factory = newFactory(failingEncoder, manager, 2);
        Operator operator = factory.createOperator(driverContext);

        assertThatThrownBy(() -> operator.addInput(createSequencePage(List.of(BIGINT), 2_048)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("encoder boom");

        operator.close();
        factory.noMoreOperators();

        assertThat(streamsCreated.get()).isZero();
    }

    @Test
    public void testNonBlockingCloseDoesNotWaitForUploads()
            throws Exception
    {
        Session session = createSession(false, "18kB", "18kB");

        CountDownLatch uploadStarted = new CountDownLatch(2);
        CountDownLatch allowUploadExit = new CountDownLatch(1);
        CountDownLatch uploadsFinished = new CountDownLatch(2);
        AtomicInteger streamsCreated = new AtomicInteger();
        AtomicInteger streamsClosed = new AtomicInteger();
        AtomicBoolean uploadInterrupted = new AtomicBoolean();

        SpoolingManager manager = new TestingSpoolingManager()
        {
            @Override
            public OutputStream createOutputStream(SpooledSegmentHandle handle)
            {
                streamsCreated.incrementAndGet();
                return new OutputStream()
                {
                    @Override
                    public void write(int b) {}

                    @Override
                    public void write(byte[] b, int off, int len)
                    {
                        uploadStarted.countDown();
                        try {
                            if (!allowUploadExit.await(10, SECONDS)) {
                                throw new IllegalStateException("Timed out waiting to release upload");
                            }
                        }
                        catch (InterruptedException e) {
                            uploadInterrupted.set(true);
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException("Upload thread should not be interrupted on close", e);
                        }
                    }

                    @Override
                    public void close()
                    {
                        streamsClosed.incrementAndGet();
                        uploadsFinished.countDown();
                    }
                };
            }
        };

        DriverContext driverContext = createDriverContext(session);
        OutputSpoolingOperatorFactory factory = newFactory(TestOutputSpoolingOperator::rawSizeEncoder, manager, 2);
        Operator operator = factory.createOperator(driverContext);
        factory.noMoreOperators();

        operator.addInput(createSequencePage(List.of(BIGINT), 2_048, 0));
        operator.addInput(createSequencePage(List.of(BIGINT), 2_048, 10_000));
        assertThat(uploadStarted.await(10, SECONDS)).isTrue();
        assertThat(operator.needsInput()).isFalse();
        assertThat(driverContext.getMemoryUsage()).isGreaterThan(0);

        // Run close() with a bounded wait so a regression that blocks on uploads fails instead of hanging
        executor.submit(() -> {
            try {
                operator.close();
            }
            catch (Exception e) {
                throw new RuntimeException(e);
            }
        }).get(10, SECONDS);

        // Still holding allowUploadExit: close() must have returned without waiting for blocked uploads
        assertThat(allowUploadExit.getCount()).isEqualTo(1);
        assertThat(uploadsFinished.getCount()).isEqualTo(2);
        assertThat(driverContext.getMemoryUsage()).isZero();

        allowUploadExit.countDown();
        assertThat(uploadsFinished.await(10, SECONDS)).isTrue();
        assertThat(uploadInterrupted.get()).isFalse();
        assertThat(streamsCreated.get()).isEqualTo(2);
        assertThat(streamsClosed.get()).isEqualTo(2);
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
        OutputSpoolingOperatorFactory factory = newFactory(TestOutputSpoolingOperator::rawSizeEncoder, new TestingSpoolingManager(), 4);

        long totalInlinedRows = 0;
        long totalSpooledRows = 0;
        int driversWithInlinedTail = 0;

        for (int i = 0; i < 3; i++) {
            Operator operator = factory.createOperator(pipelineContext.addDriverContext());
            ImmutableList.Builder<SpooledMetadataBlock> segments = ImmutableList.builder();
            operator.addInput(createSequencePage(List.of(BIGINT), 1_500));
            collect(operator, segments);
            operator.finish();
            drain(operator, segments);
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
    public void testFinishTailInliningDoesNotOvertakePendingPartitions()
            throws Exception
    {
        Session session = testSessionBuilder(spoolingSessionPropertyManager())
                .setSystemProperty(INLINING_ENABLED, "true")
                .setSystemProperty(INLINING_MAX_ROWS, "5000")
                .setSystemProperty(INLINING_MAX_SIZE, "100kB")
                .setSystemProperty(INITIAL_SEGMENT_SIZE, "18kB")
                .setSystemProperty(MAX_SEGMENT_SIZE, "18kB")
                .build();

        CountDownLatch twoUploadsStarted = new CountDownLatch(2);
        CountDownLatch releaseUploads = new CountDownLatch(1);
        Map<String, Long> uploadedFirstValues = new ConcurrentHashMap<>();
        AtomicLong handleSequence = new AtomicLong();

        SpoolingManager manager = new TestingSpoolingManager()
        {
            @Override
            public SpooledSegmentHandle create(SpoolingContext context)
            {
                return new TestingSpooledSegmentHandle("fifo-" + handleSequence.incrementAndGet(), context.encoding(), Instant.ofEpochSecond(0));
            }

            @Override
            public OutputStream createOutputStream(SpooledSegmentHandle handle)
            {
                return new ByteArrayOutputStream()
                {
                    @Override
                    public void close()
                            throws IOException
                    {
                        long firstValue = ByteBuffer.wrap(toByteArray()).getLong();
                        uploadedFirstValues.put(handle.identifier(), firstValue);
                        twoUploadsStarted.countDown();
                        try {
                            if (!releaseUploads.await(10, SECONDS)) {
                                throw new IOException("Timed out waiting to release uploads");
                            }
                        }
                        catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IOException(e);
                        }
                    }
                };
            }
        };

        DriverContext driverContext = createDriverContext(session);
        OutputSpoolingOperatorFactory factory = newFactory(TestOutputSpoolingOperator::firstValueEncoder, manager, 2);
        Operator operator = factory.createOperator(driverContext);

        // Single dictionary page of 100 monotonic values across 7,000 rows (~63 kB logical > 5,000 inline limit,
        // ~29 kB retained < 36 kB rebuffer limit) splits into 3 full 18 kB segments plus an 856-row tail that fits
        // the rebuffer limit. With maxConcurrentUploads=2, segments 0 and 1 upload while segment 2 waits in
        // pendingPartitions and the tail stays buffered. Calling finish() must not inline that tail ahead of segment 2.
        long[] dictionaryValues = new long[100];
        for (int i = 0; i < dictionaryValues.length; i++) {
            dictionaryValues[i] = i;
        }
        int[] ids = new int[7_000];
        for (int i = 0; i < ids.length; i++) {
            ids[i] = i / 70;
        }
        Block dictionary = new LongArrayBlock(dictionaryValues.length, Optional.empty(), dictionaryValues);
        operator.addInput(new Page(DictionaryBlock.create(ids.length, dictionary, ids)));
        assertThat(twoUploadsStarted.await(10, SECONDS)).isTrue();
        OutputSpoolingInfo beforeFinish = (OutputSpoolingInfo) operator.getOperatorContext().getOperatorStats().getInfo();
        assertThat(beforeFinish.spooledPositions()).isLessThan(7_000);
        operator.finish();

        releaseUploads.countDown();
        ImmutableList.Builder<SpooledMetadataBlock> segments = ImmutableList.builder();
        drain(operator, segments);
        operator.close();
        factory.noMoreOperators();

        List<SpooledMetadataBlock> emitted = segments.build();
        assertThat(emitted).hasSizeGreaterThanOrEqualTo(4);
        assertThat(totalRows(emitted)).isEqualTo(7_000);

        long previousFirstValue = -1;
        for (SpooledMetadataBlock block : emitted) {
            long firstValue = switch (block) {
                case SpooledMetadataBlock.Spooled spooled -> uploadedFirstValues.get(spooled.identifier().toStringUtf8());
                case SpooledMetadataBlock.Inlined inlined -> ByteBuffer.wrap(inlined.data().getBytes()).getLong();
            };
            assertThat(firstValue).isGreaterThan(previousFirstValue);
            previousFirstValue = firstValue;
        }
    }

    @Test
    public void testRetainedSizeGuardBoundsMemoryForDictionaryPages()
            throws Exception
    {
        long maxSegmentBytes = 1L * 1024 * 1024;
        long maxExpectedReservedBytes = 4 * maxSegmentBytes; // 2x buffer cap + 1x overshoot page + 1x encoded headroom
        Session session = createSession(false, "512kB", "1MB");

        DriverContext driverContext = createDriverContext(session);
        OutputSpoolingOperatorFactory factory = newFactory(TestOutputSpoolingOperator::rawSizeEncoder, new TestingSpoolingManager(), 4);
        Operator operator = factory.createOperator(driverContext);

        // 20 pages each retaining ~800 KB dictionary (~16 MB total) with tiny logical size (~9 KB each)
        long peakReservedMemory = 0;
        ImmutableList.Builder<SpooledMetadataBlock> segments = ImmutableList.builder();
        for (int i = 0; i < 20; i++) {
            long[] dictionaryValues = new long[100_000];
            Block dictionary = new LongArrayBlock(dictionaryValues.length, Optional.empty(), dictionaryValues);
            int[] ids = new int[1_000];
            Page page = new Page(DictionaryBlock.create(ids.length, dictionary, ids));

            awaitInputReady(operator, segments);
            operator.addInput(page);
            peakReservedMemory = Math.max(peakReservedMemory, driverContext.getMemoryUsage());
            collect(operator, segments);
        }

        operator.finish();
        drain(operator, segments);
        assertThat(driverContext.getMemoryUsage()).isZero();
        operator.close();
        factory.noMoreOperators();

        assertThat(totalRows(segments.build())).isEqualTo(20_000);
        assertThat(peakReservedMemory).isLessThan(maxExpectedReservedBytes);
    }

    @Test
    public void testRebufferedTailReleasesPriorPageMemory()
            throws Exception
    {
        // Pages are ~90 kB (10,000 BIGINT rows) with 150 kB initial / 200 kB max segment size,
        // so flushes spool a ~200 kB segment and usually rebuffer a smaller tail.
        // Without per-page memory tracking, the rebuffered tail accumulates every prior page's token.
        Session session = createSession(false, "150kB", "200kB");
        DriverContext driverContext = createDriverContext(session);
        OutputSpoolingOperatorFactory factory = newFactory(TestOutputSpoolingOperator::rawSizeEncoder, new TestingSpoolingManager(), 4);
        Operator operator = factory.createOperator(driverContext);

        long maxSegmentBytes = 200L * 1024;
        long peakReservedMemory = 0;
        long totalInputRows = 0;
        ImmutableList.Builder<SpooledMetadataBlock> segments = ImmutableList.builder();
        for (int i = 0; i < 60; i++) {
            Page page = createSequencePage(List.of(BIGINT), 10_000, i * 10_000);
            totalInputRows += page.getPositionCount();
            awaitInputReady(operator, segments);
            operator.addInput(page);
            peakReservedMemory = Math.max(peakReservedMemory, driverContext.getMemoryUsage());
            collect(operator, segments);
        }

        operator.finish();
        drain(operator, segments);
        assertThat(driverContext.getMemoryUsage()).isZero();
        operator.close();
        factory.noMoreOperators();

        assertThat(totalRows(segments.build())).isEqualTo(totalInputRows);
        // 60 pages total ~5.4 MB; reservation must stay bounded near a small multiple of maxSegmentBytes
        assertThat(peakReservedMemory).isLessThan(maxSegmentBytes * 6);
    }

    @Test
    public void testBufferControllerResyncAndFinishMemoryAccounting()
            throws Exception
    {
        Session session = createSession(false, "100kB", "200kB");

        CountDownLatch blockLastUpload = new CountDownLatch(1);
        CountDownLatch lastUploadStarted = new CountDownLatch(1);
        AtomicInteger uploadCount = new AtomicInteger();

        SpoolingManager manager = new TestingSpoolingManager()
        {
            @Override
            public OutputStream createOutputStream(SpooledSegmentHandle handle)
            {
                int index = uploadCount.incrementAndGet();
                return new OutputStream()
                {
                    @Override
                    public void write(int b) {}

                    @Override
                    public void write(byte[] b, int off, int len) {}

                    @Override
                    public void close()
                            throws IOException
                    {
                        if (index >= 3) {
                            lastUploadStarted.countDown();
                            try {
                                if (!blockLastUpload.await(10, SECONDS)) {
                                    throw new IOException("Timed out waiting to release final upload");
                                }
                            }
                            catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new IOException(e);
                            }
                        }
                    }
                };
            }
        };

        DriverContext driverContext = createDriverContext(session);
        OutputSpoolingOperatorFactory factory = newFactory(TestOutputSpoolingOperator::rawSizeEncoder, manager, 4);
        Operator operator = factory.createOperator(driverContext);

        long totalInputRows = 0;
        long totalInputBytes = 0;
        ImmutableList.Builder<SpooledMetadataBlock> segments = ImmutableList.builder();
        for (int i = 0; i < 3; i++) {
            Page page = createSequencePage(List.of(BIGINT), 15_000, i * 15_000); // ~135 KB each
            totalInputRows += page.getPositionCount();
            totalInputBytes += page.getSizeInBytes();
            awaitInputReady(operator, segments);
            operator.addInput(page);
            collect(operator, segments);
        }

        // Page 2 leaves a <100kB trailing partition rebuffered; without subtractSpooled this equals totalInputRows
        OutputSpoolingInfo beforeFinish = (OutputSpoolingInfo) operator.getOperatorContext().getOperatorStats().getInfo();
        assertThat(beforeFinish.spooledPositions()).isLessThan(totalInputRows);
        assertThat(beforeFinish.spooledRawBytes()).isLessThan(totalInputBytes);

        // Drain earlier uploads so only the rebuffered tail remains charged before finish()
        long drainDeadline = System.nanoTime() + DRAIN_TIMEOUT_NANOS;
        while (true) {
            ListenableFuture<Void> change = operator.stateChange();
            if (!change.isDone()) {
                long remainingNanos = drainDeadline - System.nanoTime();
                assertThat(remainingNanos).isPositive();
                change.get(remainingNanos, NANOSECONDS);
            }
            Page output = operator.getOutput();
            if (output != null) {
                segments.addAll(deserialize(output));
                continue;
            }
            if (operator.stateChange().isDone()) {
                break;
            }
        }
        long memoryBeforeFinish = driverContext.getMemoryUsage();
        assertThat(memoryBeforeFinish).isGreaterThan(0);

        operator.finish();
        assertThat(lastUploadStarted.await(10, SECONDS)).isTrue();
        // finish() encodes the rebuffered tail (releasing the raw page since inlining is off) and updates the reservation
        long memoryAfterFinish = driverContext.getMemoryUsage();
        assertThat(memoryAfterFinish).isGreaterThan(0).isLessThan(memoryBeforeFinish);

        blockLastUpload.countDown();
        drain(operator, segments);

        assertThat(driverContext.getMemoryUsage()).isZero();
        OutputSpoolingInfo info = (OutputSpoolingInfo) operator.getOperatorContext().getOperatorStats().getInfo();
        assertThat(info.spooledPositions()).isEqualTo(totalInputRows);
        assertThat(info.spooledRawBytes()).isEqualTo(totalInputBytes);
        assertThat(totalRows(segments.build())).isEqualTo(totalInputRows);

        operator.close();
        factory.noMoreOperators();
    }

    @Test
    public void testSingleGiantPageChargesParentOnceAndRunsConcurrently()
            throws Exception
    {
        Session session = createSession(true, "16kB", "16kB");

        CountDownLatch twoUploadsStarted = new CountDownLatch(2);
        CountDownLatch releaseUploads = new CountDownLatch(1);
        AtomicInteger activeUploads = new AtomicInteger();
        AtomicInteger maxActiveUploads = new AtomicInteger();
        Map<String, Long> uploadedFirstValues = new ConcurrentHashMap<>();
        AtomicLong handleSequence = new AtomicLong();

        SpoolingManager manager = new TestingSpoolingManager()
        {
            @Override
            public SpooledSegmentHandle create(SpoolingContext context)
            {
                return new TestingSpooledSegmentHandle("giant-" + handleSequence.incrementAndGet(), context.encoding(), Instant.ofEpochSecond(0));
            }

            @Override
            public OutputStream createOutputStream(SpooledSegmentHandle handle)
            {
                return new ByteArrayOutputStream()
                {
                    @Override
                    public void close()
                            throws IOException
                    {
                        int active = activeUploads.incrementAndGet();
                        maxActiveUploads.accumulateAndGet(active, Math::max);
                        try {
                            uploadedFirstValues.put(handle.identifier(), ByteBuffer.wrap(toByteArray()).getLong());
                            twoUploadsStarted.countDown();
                            if (!releaseUploads.await(10, SECONDS)) {
                                throw new IOException("Timed out waiting to release uploads");
                            }
                        }
                        catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new IOException(e);
                        }
                        finally {
                            activeUploads.decrementAndGet();
                        }
                    }
                };
            }
        };

        DriverContext driverContext = createDriverContext(session);
        int maxConcurrentUploads = 2;
        OutputSpoolingOperatorFactory factory = newFactory(TestOutputSpoolingOperator::firstValueEncoder, manager, maxConcurrentUploads);
        Operator operator = factory.createOperator(driverContext);

        // Single ~576 KB page splits into ~36 regions of ~16 KB; all regions share one parent Page
        Page giantPage = createSequencePage(List.of(BIGINT), 64_000, 0);
        long parentRetainedBytes = giantPage.getRetainedSizeInBytes();
        operator.addInput(giantPage);
        long peakReservedMemory = driverContext.getMemoryUsage();
        operator.finish();

        // Both upload slots must start concurrently despite every split region reporting the parent's full retained size
        assertThat(twoUploadsStarted.await(10, SECONDS)).isTrue();
        assertThat(maxActiveUploads.get()).isEqualTo(maxConcurrentUploads);
        // Peak reservation stays between 1x and 2x parent retained size (charged once plus encoded bytes, not 36x)
        assertThat(peakReservedMemory).isGreaterThanOrEqualTo(parentRetainedBytes).isLessThan(parentRetainedBytes * 2);

        releaseUploads.countDown();
        ImmutableList.Builder<SpooledMetadataBlock> segments = ImmutableList.builder();
        drain(operator, segments);
        assertThat(driverContext.getMemoryUsage()).isZero();
        operator.close();
        factory.noMoreOperators();

        List<SpooledMetadataBlock> emitted = segments.build();
        assertThat(emitted.size()).isGreaterThanOrEqualTo(20);
        assertThat(totalRows(emitted)).isEqualTo(64_000);

        long previousFirstValue = -1;
        for (SpooledMetadataBlock block : emitted) {
            long firstValue = uploadedFirstValues.get(((SpooledMetadataBlock.Spooled) block).identifier().toStringUtf8());
            assertThat(firstValue).isGreaterThan(previousFirstValue);
            previousFirstValue = firstValue;
        }
    }

    @Test
    public void testSynchronousSpoolerReturnsAllBatchSegmentsPerCall()
    {
        // V2 uses the public 4-argument OutputSpooler constructor and reads getOutput() once per addInput()
        // and once at finish(). Multi-segment batches must return every segment in a single getOutput() call,
        // and completed synchronous writes must not retain encoded or fallback memory until getOutput().
        Session session = testSessionBuilder(spoolingSessionPropertyManager())
                .setSystemProperty(INLINING_ENABLED, "true")
                .setSystemProperty(INLINING_MAX_ROWS, "100")
                .setSystemProperty(INLINING_MAX_SIZE, "1kB")
                .setSystemProperty(INITIAL_SEGMENT_SIZE, "18kB")
                .setSystemProperty(MAX_SEGMENT_SIZE, "18kB")
                .build();
        DriverContext driverContext = createDriverContext(session);
        OutputSpooler spooler = new OutputSpooler(
                driverContext.getPipelineContext(),
                driverContext.addOperatorContext(0, new PlanNodeId("test"), "V2OutputSpooling").newAggregateUserMemoryContext(),
                rawSizeEncoder(),
                new TestingSpoolingManager());

        try {
            // Mid-stream page (~37 kB) splits into 2 full 18 kB segments drained in one getOutput()
            spooler.addInput(createSequencePage(List.of(BIGINT), 4_096, 0));
            assertThat(driverContext.getMemoryUsage()).isZero();
            Page firstOutput = spooler.getOutput();
            assertThat(firstOutput).isNotNull();
            List<SpooledMetadataBlock> firstBlocks = deserialize(firstOutput);
            assertThat(firstBlocks).hasSize(2);
            assertThat(spooler.needsInput()).isTrue();

            // Larger mid-stream page (~55 kB) splits into 3 full 18 kB segments drained in one getOutput()
            spooler.addInput(createSequencePage(List.of(BIGINT), 6_144, 4_096));
            assertThat(driverContext.getMemoryUsage()).isZero();
            Page secondOutput = spooler.getOutput();
            assertThat(secondOutput).isNotNull();
            List<SpooledMetadataBlock> secondBlocks = deserialize(secondOutput);
            assertThat(secondBlocks).hasSize(3);
            assertThat(spooler.needsInput()).isTrue();

            // Subsequent buffered page (~9 kB < 18 kB) is emitted at finish() in one getOutput()
            spooler.addInput(createSequencePage(List.of(BIGINT), 1_024, 10_240));
            assertThat(spooler.getOutput()).isNull();
            assertThat(spooler.needsInput()).isTrue();
            assertThat(driverContext.getMemoryUsage()).isGreaterThan(0);

            spooler.finish();
            assertThat(driverContext.getMemoryUsage()).isZero();
            Page finalOutput = spooler.getOutput();
            assertThat(finalOutput).isNotNull();
            List<SpooledMetadataBlock> finalBlocks = deserialize(finalOutput);
            assertThat(spooler.isFinished()).isTrue();

            assertThat(totalRows(firstBlocks) + totalRows(secondBlocks) + totalRows(finalBlocks)).isEqualTo(4_096 + 6_144 + 1_024);
        }
        finally {
            spooler.close();
        }

        // Recoverable failure in synchronous mode keeps only the fallback pages reserved (not encoded bytes) until getOutput()
        DriverContext fallbackDriverContext = createDriverContext(session);
        OutputSpooler fallbackSpooler = new OutputSpooler(
                fallbackDriverContext.getPipelineContext(),
                fallbackDriverContext.addOperatorContext(1, new PlanNodeId("test-fallback"), "V2OutputSpooling").newAggregateUserMemoryContext(),
                rawSizeEncoder(),
                new RecoverableFailingSpoolingManager());
        try {
            Page page = createSequencePage(List.of(BIGINT), 4_096, 0);
            fallbackSpooler.addInput(page);
            assertThat(fallbackDriverContext.getMemoryUsage()).isEqualTo(page.getRetainedSizeInBytes());

            Page fallbackOutput = fallbackSpooler.getOutput();
            assertThat(fallbackOutput).isNotNull();
            List<SpooledMetadataBlock> fallbackBlocks = deserialize(fallbackOutput);
            assertThat(fallbackBlocks).hasSize(2);
            assertThat(fallbackBlocks).allMatch(SpooledMetadataBlock.Inlined.class::isInstance);
            assertThat(totalRows(fallbackBlocks)).isEqualTo(4_096);
            assertThat(fallbackDriverContext.getMemoryUsage()).isZero();
            assertThat(fallbackSpooler.needsInput()).isTrue();

            fallbackSpooler.finish();
            assertThat(fallbackSpooler.isFinished()).isTrue();
        }
        finally {
            fallbackSpooler.close();
        }
    }

    private static List<Page> largeInput()
    {
        return List.of(createSequencePage(List.of(BIGINT), LARGE_ROW_COUNT));
    }

    private List<SpooledMetadataBlock> process(SpoolingManager spoolingManager, List<Page> input, boolean inliningEnabled)
            throws Exception
    {
        // Keep all input in a single segment so the fallback has to split it
        Session session = createSession(inliningEnabled, "64MB", "64MB");
        DriverContext driverContext = createDriverContext(session);
        OutputSpoolingOperatorFactory factory = newFactory(TestOutputSpoolingOperator::rawSizeEncoder, spoolingManager, 4);
        Operator operator = factory.createOperator(driverContext);

        ImmutableList.Builder<SpooledMetadataBlock> segments = ImmutableList.builder();
        try {
            for (Page page : input) {
                assertThat(operator.needsInput()).isTrue();
                operator.addInput(page);
                collect(operator, segments);
            }

            operator.finish();
            drain(operator, segments);
        }
        finally {
            operator.close();
            factory.noMoreOperators();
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

    private static OutputSpoolingOperatorFactory newFactory(Supplier<QueryDataEncoder> encoderSupplier, SpoolingManager spoolingManager, int maxConcurrentUploads)
    {
        return new OutputSpoolingOperatorFactory(0, new PlanNodeId("test"), encoderSupplier, spoolingManager, maxConcurrentUploads);
    }

    private static void awaitInputReady(Operator operator, ImmutableList.Builder<SpooledMetadataBlock> segments)
            throws Exception
    {
        long deadline = System.nanoTime() + DRAIN_TIMEOUT_NANOS;
        while (!operator.isBlocked().isDone() || !operator.needsInput()) {
            assertThat(System.nanoTime()).as("Timed out waiting for operator input readiness").isLessThan(deadline);
            awaitIfBlocked(operator, deadline);
            collect(operator, segments);
        }
    }

    private static void drain(Operator operator, ImmutableList.Builder<SpooledMetadataBlock> segments)
            throws Exception
    {
        long deadline = System.nanoTime() + DRAIN_TIMEOUT_NANOS;
        while (!operator.isFinished()) {
            assertThat(System.nanoTime()).as("Timed out draining operator").isLessThan(deadline);
            awaitIfBlocked(operator, deadline);
            collect(operator, segments);
        }
    }

    private static void awaitIfBlocked(Operator operator, long deadline)
            throws Exception
    {
        ListenableFuture<Void> blocked = operator.isBlocked();
        if (!blocked.isDone()) {
            long remainingNanos = deadline - System.nanoTime();
            assertThat(remainingNanos).as("Timed out waiting for blocked operator").isPositive();
            blocked.get(remainingNanos, NANOSECONDS);
        }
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

    private static QueryDataEncoder firstValueEncoder()
    {
        return new QueryDataEncoder()
        {
            @Override
            public DataAttributes encodeTo(OutputStream output, List<Page> pages)
                    throws IOException
            {
                long firstValue = BIGINT.getLong(pages.getFirst().getBlock(0), 0);
                byte[] bytes = ByteBuffer.allocate(Long.BYTES).putLong(firstValue).array();
                output.write(bytes);
                return DataAttributes.builder()
                        .set(SEGMENT_SIZE, bytes.length)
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
