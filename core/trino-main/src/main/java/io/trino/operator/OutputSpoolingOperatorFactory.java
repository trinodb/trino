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

import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.log.Logger;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.context.Context;
import io.trino.Session;
import io.trino.client.spooling.DataAttributes;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.OperationTimer.OperationTiming;
import io.trino.operator.SpoolingController.MetricSnapshot;
import io.trino.operator.SpoolingSegmentWriter.SegmentWriteResult;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.server.protocol.spooling.QueryDataEncoder;
import io.trino.server.protocol.spooling.SpooledMetadataBlock;
import io.trino.spi.Mergeable;
import io.trino.spi.Page;
import io.trino.spi.UncheckedCloseable;
import io.trino.spi.spool.SpoolingManager;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.base.Verify.verify;
import static com.google.common.math.LongMath.saturatedAdd;
import static com.google.common.math.LongMath.saturatedMultiply;
import static com.google.common.primitives.Ints.saturatedCast;
import static com.google.common.util.concurrent.Futures.getDone;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static com.google.common.util.concurrent.Futures.nonCancellationPropagating;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.listeningDecorator;
import static io.airlift.concurrent.Threads.virtualThreadsNamed;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.airlift.units.Duration.succinctDuration;
import static io.trino.client.spooling.DataAttribute.ROWS_COUNT;
import static io.trino.client.spooling.DataAttribute.SEGMENT_SIZE;
import static io.trino.operator.Operator.NOT_BLOCKED;
import static io.trino.operator.OutputSpoolingOperatorFactory.OutputSpooler.State.FINISHED;
import static io.trino.operator.OutputSpoolingOperatorFactory.OutputSpooler.State.FINISHING;
import static io.trino.operator.OutputSpoolingOperatorFactory.OutputSpooler.State.RUNNING;
import static io.trino.operator.SpoolingController.Mode.BUFFER;
import static io.trino.operator.SpoolingController.Mode.INLINE;
import static io.trino.operator.SpoolingController.Mode.SPOOL;
import static io.trino.server.protocol.spooling.SpooledMetadataBlockSerde.serialize;
import static io.trino.server.protocol.spooling.SpoolingSessionProperties.getInitialSegmentSize;
import static io.trino.server.protocol.spooling.SpoolingSessionProperties.getMaxSegmentSize;
import static io.trino.server.protocol.spooling.SpoolingSessionProperties.isInliningEnabled;
import static java.lang.Math.min;
import static java.util.Collections.newSetFromMap;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newThreadPerTaskExecutor;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

public class OutputSpoolingOperatorFactory
        implements OperatorFactory
{
    private static final int DEFAULT_MAX_CONCURRENT_UPLOADS = 4;

    private final int operatorId;
    private final PlanNodeId planNodeId;
    private final SpoolingManager spoolingManager;
    private final Supplier<QueryDataEncoder> queryDataEncoderSupplier;
    private final QueryDataEncoder queryDataEncoder;
    private final int maxConcurrentUploads;
    private final AtomicInteger encoderReferencesCount = new AtomicInteger(1);

    private boolean closed;

    public OutputSpoolingOperatorFactory(int operatorId, PlanNodeId planNodeId, Supplier<QueryDataEncoder> queryDataEncoderSupplier, SpoolingManager spoolingManager)
    {
        this(operatorId, planNodeId, queryDataEncoderSupplier, spoolingManager, DEFAULT_MAX_CONCURRENT_UPLOADS);
    }

    @VisibleForTesting
    OutputSpoolingOperatorFactory(int operatorId, PlanNodeId planNodeId, Supplier<QueryDataEncoder> queryDataEncoderSupplier, SpoolingManager spoolingManager, int maxConcurrentUploads)
    {
        this.operatorId = operatorId;
        this.planNodeId = requireNonNull(planNodeId, "planNodeId is null");
        this.queryDataEncoderSupplier = requireNonNull(queryDataEncoderSupplier, "queryDataEncoder is null");
        this.spoolingManager = requireNonNull(spoolingManager, "spoolingManager is null");
        checkArgument(maxConcurrentUploads >= 1, "maxConcurrentUploads must be at least 1: %s", maxConcurrentUploads);
        this.maxConcurrentUploads = maxConcurrentUploads;
        this.queryDataEncoder = queryDataEncoderSupplier.get();
    }

    @Override
    public Operator createOperator(DriverContext driverContext)
    {
        checkState(!closed, "Factory is already closed");
        OperatorContext operatorContext = driverContext.addOperatorContext(operatorId, planNodeId, OutputSpoolingOperator.class.getSimpleName());
        encoderReferencesCount.incrementAndGet();
        QueryDataEncoder trackingQueryDataEncoder = new QueryDataEncoder()
        {
            private final AtomicBoolean closed = new AtomicBoolean();

            @Override
            public DataAttributes encodeTo(OutputStream output, List<Page> pages)
                    throws IOException
            {
                return queryDataEncoder.encodeTo(output, pages);
            }

            @Override
            public void close()
            {
                if (closed.getAndSet(true)) {
                    return;
                }
                closeEncoderIfNoMoreReferences();
            }

            @Override
            public String encoding()
            {
                return queryDataEncoder.encoding();
            }
        };
        return new OutputSpoolingOperator(operatorContext, trackingQueryDataEncoder, spoolingManager, maxConcurrentUploads);
    }

    @Override
    public void noMoreOperators()
    {
        closed = true;
        closeEncoderIfNoMoreReferences();
    }

    private void closeEncoderIfNoMoreReferences()
    {
        if (encoderReferencesCount.decrementAndGet() == 0) {
            queryDataEncoder.close();
        }
    }

    @Override
    public OperatorFactory duplicate()
    {
        return new OutputSpoolingOperatorFactory(operatorId, planNodeId, queryDataEncoderSupplier, spoolingManager, maxConcurrentUploads);
    }

    static class OutputSpoolingOperator
            implements Operator
    {
        private final OperatorContext operatorContext;
        private final OutputSpooler spooler;

        public OutputSpoolingOperator(OperatorContext operatorContext, QueryDataEncoder queryDataEncoder, SpoolingManager spoolingManager, int maxConcurrentUploads)
        {
            this.operatorContext = requireNonNull(operatorContext, "operatorContext is null");
            this.spooler = new OutputSpooler(
                    operatorContext.getDriverContext().getPipelineContext(),
                    operatorContext.newAggregateUserMemoryContext(),
                    queryDataEncoder,
                    spoolingManager,
                    maxConcurrentUploads);
            operatorContext.setInfoSupplier(spooler.infoSupplier());
        }

        @Override
        public OperatorContext getOperatorContext()
        {
            return operatorContext;
        }

        @Override
        public ListenableFuture<Void> isBlocked()
        {
            return spooler.isBlocked();
        }

        @Override
        public ListenableFuture<Void> stateChange()
        {
            return spooler.stateChange();
        }

        @Override
        public boolean needsInput()
        {
            return spooler.needsInput();
        }

        @Override
        public void addInput(Page page)
        {
            spooler.addInput(page);
        }

        @Override
        public Page getOutput()
        {
            return spooler.getOutput();
        }

        @Override
        public void finish()
        {
            spooler.finish();
        }

        @Override
        public boolean isFinished()
        {
            return spooler.isFinished();
        }

        @Override
        public void close()
        {
            spooler.close();
        }
    }

    public static final class OutputSpooler
            implements UncheckedCloseable
    {
        // The logger and the memory context tag keep the operator's name on purpose
        private static final Logger log = Logger.get(OutputSpoolingOperator.class);
        private static final ThreadFactory UPLOAD_THREADS = virtualThreadsNamed("spooling-upload#v%s");
        @VisibleForTesting
        static final long SPOOLING_THRESHOLD = DataSize.of(2, MEGABYTE).toBytes(); // this roughly translates to 400 KB compressed segment

        private final OperatorSpoolingController operatorController;
        private final PipelineSpoolingController pipelineController;
        private final AtomicLong spooledSegmentsCount = new AtomicLong();
        private final AtomicLong inlinedSegmentsCount = new AtomicLong();
        private final long maxSegmentSize;
        private final long minSegmentSize;
        // 2x maxSegmentSize gives headroom across segment boundaries while bounding retained memory on sliced/dictionary pages
        private final long maxBufferRetainedBytes;
        // (N + 1)x maxSegmentSize allows N concurrent uploads plus one segment of headroom
        private final long maxInFlightRetainedBytes;
        private final boolean inliningEnabled;
        private final int maxConcurrentUploads;

        enum State
        {
            RUNNING, // accepting input while pipeline slots are available
            FINISHING, // no more input accepted; draining pending and in-flight segments
            FINISHED, // no more pages will be ever produced
        }

        private State state = RUNNING;
        private final AggregatedMemoryContext aggregatedMemoryContext;
        private final LocalMemoryContext localMemoryContext;
        private final QueryDataEncoder queryDataEncoder;
        private final SpoolingSegmentWriter segmentWriter;
        @Nullable
        private final ListeningExecutorService uploadExecutor;
        private final PageBuffer buffer;
        private final OperationTiming spoolingTiming = new OperationTiming();
        private final AtomicLong spooledEncodedBytes = new AtomicLong();
        private final AtomicLong inlinedEncodedBytes = new AtomicLong();
        private final OutputSpoolingInfoSupplier infoSupplier;

        private final Deque<PendingPartition> pendingPartitions = new ArrayDeque<>();
        private final Deque<InFlightSegment> inFlight = new ArrayDeque<>();
        private final IdentityHashMap<RetainedMemory, Integer> inFlightFallbackMemories = new IdentityHashMap<>();
        private long trackedRetainedBytes;
        private long inFlightEncodedRetainedBytes;
        private long inFlightFallbackRetainedBytes;

        private final AtomicBoolean closed = new AtomicBoolean();

        public OutputSpooler(
                PipelineContext pipelineContext,
                AggregatedMemoryContext aggregatedMemoryContext,
                QueryDataEncoder queryDataEncoder,
                SpoolingManager spoolingManager)
        {
            // Keep the public constructor synchronous for callers such as the V2 operator that drain once per input/finish
            this(pipelineContext, aggregatedMemoryContext, queryDataEncoder, spoolingManager, 0);
        }

        OutputSpooler(
                PipelineContext pipelineContext,
                AggregatedMemoryContext aggregatedMemoryContext,
                QueryDataEncoder queryDataEncoder,
                SpoolingManager spoolingManager,
                int maxConcurrentUploads)
        {
            requireNonNull(pipelineContext, "pipelineContext is null");
            requireNonNull(aggregatedMemoryContext, "aggregatedMemoryContext is null");
            requireNonNull(queryDataEncoder, "queryDataEncoder is null");
            requireNonNull(spoolingManager, "spoolingManager is null");
            checkArgument(maxConcurrentUploads >= 0, "maxConcurrentUploads must be non-negative: %s", maxConcurrentUploads);

            Session session = pipelineContext.getSession();
            this.maxSegmentSize = getMaxSegmentSize(session).toBytes();
            this.minSegmentSize = min(getInitialSegmentSize(session).toBytes(), maxSegmentSize);
            this.maxConcurrentUploads = maxConcurrentUploads;
            this.maxBufferRetainedBytes = saturatedMultiply(maxSegmentSize, 2);
            int inFlightSlotLimit = maxConcurrentUploads == 0 ? 1 : maxConcurrentUploads;
            this.maxInFlightRetainedBytes = saturatedAdd(saturatedMultiply(maxSegmentSize, inFlightSlotLimit), maxSegmentSize);
            this.inliningEnabled = isInliningEnabled(session);
            this.operatorController = new OperatorSpoolingController(minSegmentSize, maxSegmentSize);
            this.pipelineController = new PipelineSpoolingController(pipelineContext, operatorController);
            this.aggregatedMemoryContext = aggregatedMemoryContext;
            this.queryDataEncoder = queryDataEncoder;
            this.segmentWriter = new SpoolingSegmentWriter(
                    spoolingManager,
                    session.getQueryId(),
                    session.getTimeZoneKey().getZoneId(),
                    queryDataEncoder.encoding(),
                    spoolingTiming);
            this.uploadExecutor = maxConcurrentUploads > 0
                    ? listeningDecorator(newThreadPerTaskExecutor(UPLOAD_THREADS))
                    : null;
            this.buffer = PageBuffer.create();
            this.localMemoryContext = aggregatedMemoryContext.newLocalMemoryContext(OutputSpoolingOperator.class.getSimpleName());

            this.infoSupplier = new OutputSpoolingInfoSupplier(spoolingTiming, pipelineController, inlinedEncodedBytes, spooledEncodedBytes, inlinedSegmentsCount, spooledSegmentsCount);
        }

        public Supplier<OutputSpoolingInfo> infoSupplier()
        {
            return infoSupplier;
        }

        ListenableFuture<Void> isBlocked()
        {
            if (state == FINISHED) {
                return NOT_BLOCKED;
            }
            InFlightSegment head = inFlight.peekFirst();
            if (head != null && head.isDone()) {
                return NOT_BLOCKED;
            }
            if (!needsInput()) {
                verify(head != null, "Expected in-flight segment when blocked");
                return head.completionSignal();
            }
            return NOT_BLOCKED;
        }

        ListenableFuture<Void> stateChange()
        {
            if (state == FINISHED) {
                return NOT_BLOCKED;
            }
            InFlightSegment head = inFlight.peekFirst();
            if (head != null && !head.isDone()) {
                return head.completionSignal();
            }
            return NOT_BLOCKED;
        }

        boolean needsInput()
        {
            if (state != RUNNING || !pendingPartitions.isEmpty()) {
                return false;
            }
            if (maxConcurrentUploads == 0) {
                return inFlight.isEmpty();
            }
            return canSubmitNext(List.of());
        }

        public void addInput(Page page)
        {
            checkState(needsInput(), "Operator cannot accept input");
            requireNonNull(page, "page is null");

            switch (pipelineController.nextMode(page)) {
                case SPOOL -> {
                    addToBuffer(page);
                    spoolOrInline(false);
                }
                case BUFFER -> {
                    addToBuffer(page);
                    // Flush when retained memory exceeds the soft cap (may overshoot by one page) so sliced/dictionary pages cannot blow memory limits
                    if (buffer.getSize() >= maxBufferRetainedBytes) {
                        pipelineController.execute(SPOOL, 0, 0);
                        spoolOrInline(false);
                    }
                }
                case INLINE -> enqueueCompleted(encodeInline(List.of(page), page.getPositionCount(), page.getSizeInBytes()));
            }

            updateMemoryReservation();
        }

        public Page getOutput()
        {
            if (state == FINISHED || inFlight.isEmpty() || !inFlight.peekFirst().isDone()) {
                return null;
            }

            ImmutableList.Builder<SpooledMetadataBlock> blocks = ImmutableList.builder();
            try {
                while (!inFlight.isEmpty() && inFlight.peekFirst().isDone()) {
                    InFlightSegment head = inFlight.removeFirst();
                    releaseInFlight(head);
                    blocks.addAll(resolveCompleted(head));
                }

                submitPendingPartitions();

                if (state == FINISHING && pendingPartitions.isEmpty() && inFlight.isEmpty()) {
                    state = FINISHED;
                }
            }
            finally {
                updateMemoryReservation();
            }

            List<SpooledMetadataBlock> outputBlocks = blocks.build();
            if (outputBlocks.isEmpty()) {
                return null;
            }
            recordOutputMetrics(outputBlocks);
            return serialize(outputBlocks);
        }

        public void finish()
        {
            if (state != RUNNING) {
                return;
            }
            state = FINISHING;
            if (!buffer.isEmpty()) {
                pipelineController.finish();
                spoolOrInline(true);
            }
            if (pendingPartitions.isEmpty() && inFlight.isEmpty()) {
                state = FINISHED;
            }
            updateMemoryReservation();
        }

        boolean isFinished()
        {
            return state == FINISHED;
        }

        private void addToBuffer(Page page)
        {
            RetainedMemory memory = new RetainedMemory(page.getRetainedSizeInBytes());
            retain(memory);
            buffer.add(new TrackedPage(page, memory));
        }

        private void spoolOrInline(boolean lastPage)
        {
            List<TrackedPage> batch = buffer.removeAll();
            List<List<TrackedPage>> partitions = SpoolingPagePartitioner.partition(
                    batch,
                    maxSegmentSize,
                    TrackedPage::page,
                    (entry, region) -> new TrackedPage(region, entry.memory()));
            try {
                for (int i = 0; i < partitions.size(); i++) {
                    boolean isLastPartition = i == partitions.size() - 1;
                    List<TrackedPage> partition = partitions.get(i);
                    long rows = 0;
                    long size = 0;
                    long retainedSize = 0;
                    ImmutableList.Builder<Page> pagesBuilder = ImmutableList.builderWithExpectedSize(partition.size());
                    Set<RetainedMemory> partitionMemories = newSetFromMap(new IdentityHashMap<>(partition.size()));
                    for (TrackedPage entry : partition) {
                        Page page = entry.page();
                        rows += page.getPositionCount();
                        size += page.getSizeInBytes();
                        retainedSize += page.getRetainedSizeInBytes();
                        pagesBuilder.add(page);
                        partitionMemories.add(entry.memory());
                    }
                    List<Page> pages = pagesBuilder.build();

                    if (lastPage && isLastPartition) {
                        // Drain earlier partitions of this batch into upload slots first so tail inlining
                        // can proceed when slots are open without ever overtaking pending partitions
                        submitPendingPartitions();
                        if (pendingPartitions.isEmpty() && size < SPOOLING_THRESHOLD && pipelineController.tryInlineTail(rows, size)) {
                            // pipelineController.finish() already accounted buffered rows as spooled; move them to inline metrics
                            operatorController.subtractSpooled(rows, size);
                            enqueueCompleted(encodeInline(pages, rows, size));
                            continue;
                        }
                    }

                    if (!lastPage && isLastPartition && size < minSegmentSize && retainedSize < maxBufferRetainedBytes) {
                        // Add remaining pages back to the buffer with only their own source memory tokens and resync controller state
                        for (TrackedPage entry : partition) {
                            retain(entry.memory());
                        }
                        buffer.addAll(partition);
                        operatorController.subtractSpooled(rows, size);
                        pipelineController.execute(BUFFER, rows, size);
                        continue;
                    }

                    List<RetainedMemory> distinctMemories = ImmutableList.copyOf(partitionMemories);
                    retainAll(distinctMemories);
                    pendingPartitions.addLast(new PendingPartition(pages, distinctMemories, rows, size));
                }
            }
            finally {
                // Release the buffer's original references; surviving partitions and rebuffered pages hold their own
                for (TrackedPage entry : batch) {
                    release(entry.memory());
                }
            }

            submitPendingPartitions();
        }

        private void enqueueCompleted(List<SpooledMetadataBlock> blocks)
        {
            verify(pendingPartitions.isEmpty(), "Cannot enqueue completed segment ahead of pending partitions");
            long retained = retainedBytes(blocks);
            inFlightEncodedRetainedBytes += retained;
            inFlight.addLast(InFlightSegment.completed(blocks, retained));
        }

        private void submitPendingPartitions()
        {
            while (!pendingPartitions.isEmpty() && canSubmitNext(pendingPartitions.peekFirst().memories())) {
                PendingPartition next = pendingPartitions.peekFirst();
                submitUpload(next);
                pendingPartitions.removeFirst();
            }
        }

        private boolean canSubmitNext(List<RetainedMemory> memories)
        {
            if (maxConcurrentUploads == 0 || inFlight.isEmpty()) {
                return true;
            }
            if (inFlight.size() >= maxConcurrentUploads || inFlightEncodedRetainedBytes >= maxInFlightRetainedBytes) {
                return false;
            }
            return !inliningEnabled
                    || inFlightFallbackRetainedBytes < maxInFlightRetainedBytes
                    || sharesRetainedMemoryWithInFlight(memories);
        }

        private boolean sharesRetainedMemoryWithInFlight(List<RetainedMemory> memories)
        {
            for (RetainedMemory memory : memories) {
                if (inFlightFallbackMemories.containsKey(memory)) {
                    return true;
                }
            }
            return false;
        }

        private void submitUpload(PendingPartition partition)
        {
            long rows = partition.rows();
            long size = partition.size();
            // Encode on the driver thread so encoding CPU stays within query limits and task executor scheduling
            EncodedSegment encoded = encodeSegment(partition.pages(), rows, size);

            boolean keepFallback;
            long encodedRetainedBytes;
            ListenableFuture<SegmentWriteResult> future;
            if (uploadExecutor == null) {
                SegmentWriteResult writeResult = segmentWriter.write(encoded.data(), encoded.attributes(), rows, size, closed::get);
                future = immediateFuture(writeResult);
                // Synchronous writes are already complete, so the encoded bytes are no longer retained
                encodedRetainedBytes = 0;
                keepFallback = inliningEnabled && writeResult instanceof SegmentWriteResult.RecoverableFailure;
            }
            else {
                encodedRetainedBytes = encoded.data().getRetainedSize();
                keepFallback = inliningEnabled;
                Context traceContext = Context.current();
                future = uploadExecutor.submit(traceContext.wrap(() ->
                        segmentWriter.write(encoded.data(), encoded.attributes(), rows, size, closed::get)));
            }

            List<Page> fallbackPages = keepFallback ? partition.pages() : ImmutableList.of();
            List<RetainedMemory> fallbackMemories = keepFallback ? partition.memories() : ImmutableList.of();
            if (!keepFallback) {
                releaseAll(partition.memories());
            }
            inFlightEncodedRetainedBytes += encodedRetainedBytes;
            trackFallbackMemories(fallbackMemories);
            inFlight.addLast(InFlightSegment.upload(future, encodedRetainedBytes, fallbackPages, fallbackMemories, rows, size));
        }

        private EncodedSegment encodeSegment(List<Page> pages, long rows, long rawSize)
        {
            OperationTimer overallTimer = new OperationTimer(false);
            try (DynamicSliceOutput output = new DynamicSliceOutput(saturatedCast(rawSize))) {
                DataAttributes attributes = queryDataEncoder.encodeTo(output, pages)
                        .toBuilder()
                        .set(ROWS_COUNT, rows)
                        .build();
                return new EncodedSegment(output.slice(), attributes);
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            finally {
                overallTimer.end(spoolingTiming);
            }
        }

        private List<SpooledMetadataBlock> encodeInline(List<Page> pages, long rows, long rawSize)
        {
            EncodedSegment encoded = encodeSegment(pages, rows, rawSize);
            return ImmutableList.of(SpooledMetadataBlock.forInlineData(encoded.attributes(), encoded.data()));
        }

        private List<SpooledMetadataBlock> resolveCompleted(InFlightSegment segment)
        {
            return switch (segment.result()) {
                case SegmentWriteResult.Cancelled _ -> ImmutableList.of();
                case SegmentWriteResult.Spooled spooled -> ImmutableList.of(spooled.block());
                case SegmentWriteResult.Inlined inlined -> inlined.blocks();
                case SegmentWriteResult.RecoverableFailure failure -> {
                    if (!inliningEnabled) {
                        throw new UncheckedIOException(failure.cause());
                    }
                    log.warn(failure.cause(), "Failed to spool segment of %s rows (%s bytes), falling back to inlining", segment.rows(), segment.size());
                    yield inlineFallback(segment.fallbackPages());
                }
            };
        }

        // Splits a partition that failed to spool into chunks small enough to inline as individual segments.
        private List<SpooledMetadataBlock> inlineFallback(List<Page> partition)
        {
            ImmutableList.Builder<SpooledMetadataBlock> builder = ImmutableList.builder();
            for (List<Page> chunk : SpoolingPagePartitioner.partition(partition, SPOOLING_THRESHOLD)) {
                long rows = 0;
                long size = 0;
                for (Page page : chunk) {
                    rows += page.getPositionCount();
                    size += page.getSizeInBytes();
                }
                builder.addAll(encodeInline(chunk, rows, size));
            }
            return builder.build();
        }

        private void recordOutputMetrics(List<SpooledMetadataBlock> blocks)
        {
            long spooledCount = 0;
            long spooledBytes = 0;
            long inlinedCount = 0;
            long inlinedBytes = 0;
            for (SpooledMetadataBlock block : blocks) {
                int encodedBytes = block.attributes().get(SEGMENT_SIZE, Integer.class);
                if (block instanceof SpooledMetadataBlock.Spooled) {
                    spooledCount++;
                    spooledBytes += encodedBytes;
                }
                else {
                    inlinedCount++;
                    inlinedBytes += encodedBytes;
                }
            }
            if (spooledCount > 0) {
                spooledSegmentsCount.addAndGet(spooledCount);
                spooledEncodedBytes.addAndGet(spooledBytes);
            }
            if (inlinedCount > 0) {
                inlinedSegmentsCount.addAndGet(inlinedCount);
                inlinedEncodedBytes.addAndGet(inlinedBytes);
            }
        }

        private void releaseInFlight(InFlightSegment segment)
        {
            inFlightEncodedRetainedBytes -= segment.encodedRetainedBytes();
            untrackFallbackMemories(segment.fallbackMemories());
            releaseAll(segment.fallbackMemories());
        }

        private void trackFallbackMemories(List<RetainedMemory> memories)
        {
            for (RetainedMemory memory : memories) {
                if (inFlightFallbackMemories.merge(memory, 1, Integer::sum) == 1) {
                    inFlightFallbackRetainedBytes += memory.bytes();
                }
            }
        }

        private void untrackFallbackMemories(List<RetainedMemory> memories)
        {
            for (RetainedMemory memory : memories) {
                Integer remaining = inFlightFallbackMemories.computeIfPresent(memory, (_, count) -> count == 1 ? null : count - 1);
                if (remaining == null) {
                    inFlightFallbackRetainedBytes -= memory.bytes();
                }
            }
        }

        private void retain(RetainedMemory memory)
        {
            trackedRetainedBytes += memory.retain();
        }

        private void release(RetainedMemory memory)
        {
            trackedRetainedBytes -= memory.release();
        }

        private void retainAll(List<RetainedMemory> memories)
        {
            for (RetainedMemory memory : memories) {
                retain(memory);
            }
        }

        private void releaseAll(List<RetainedMemory> memories)
        {
            for (RetainedMemory memory : memories) {
                release(memory);
            }
        }

        private void updateMemoryReservation()
        {
            if (closed.get()) {
                return;
            }
            localMemoryContext.setBytes(trackedRetainedBytes + inFlightEncodedRetainedBytes);
        }

        private static long retainedBytes(List<SpooledMetadataBlock> blocks)
        {
            long size = 0;
            for (SpooledMetadataBlock block : blocks) {
                if (block instanceof SpooledMetadataBlock.Inlined inlined) {
                    size += inlined.data().getRetainedSize();
                }
            }
            return size;
        }

        @Override
        public void close()
        {
            if (!closed.compareAndSet(false, true)) {
                return;
            }

            try (UncheckedCloser closer = UncheckedCloser.create()) {
                closer.register(queryDataEncoder::close);
                closer.register(aggregatedMemoryContext::close);
                if (uploadExecutor != null) {
                    // Use shutdown() rather than shutdownNow() so running S3 multipart close()/abort() calls are not broken by thread interruption
                    closer.register(uploadExecutor::shutdown);
                }

                for (InFlightSegment segment : inFlight) {
                    segment.cancel();
                    releaseAll(segment.fallbackMemories());
                }
                inFlight.clear();
                inFlightFallbackMemories.clear();
                inFlightEncodedRetainedBytes = 0;
                inFlightFallbackRetainedBytes = 0;

                for (PendingPartition partition : pendingPartitions) {
                    releaseAll(partition.memories());
                }
                pendingPartitions.clear();

                for (TrackedPage entry : buffer.clear()) {
                    release(entry.memory());
                }
            }
        }
    }

    private record EncodedSegment(Slice data, DataAttributes attributes) {}

    private record TrackedPage(Page page, RetainedMemory memory) {}

    private record PendingPartition(List<Page> pages, List<RetainedMemory> memories, long rows, long size) {}

    // Counts the retained bytes of a source page once across all split regions that reference it.
    private static final class RetainedMemory
    {
        private final long bytes;
        private int references;

        private RetainedMemory(long bytes)
        {
            this.bytes = bytes;
        }

        long bytes()
        {
            return bytes;
        }

        long retain()
        {
            references++;
            return references == 1 ? bytes : 0;
        }

        long release()
        {
            verify(references > 0, "RetainedMemory released too many times");
            references--;
            return references == 0 ? bytes : 0;
        }
    }

    private static final class InFlightSegment
    {
        private final ListenableFuture<SegmentWriteResult> future;
        private final long encodedRetainedBytes;
        private final List<Page> fallbackPages;
        private final List<RetainedMemory> fallbackMemories;
        private final long rows;
        private final long size;
        @Nullable
        private ListenableFuture<Void> completionSignal;

        private InFlightSegment(
                ListenableFuture<SegmentWriteResult> future,
                long encodedRetainedBytes,
                List<Page> fallbackPages,
                List<RetainedMemory> fallbackMemories,
                long rows,
                long size)
        {
            this.future = requireNonNull(future, "future is null");
            this.encodedRetainedBytes = encodedRetainedBytes;
            this.fallbackPages = requireNonNull(fallbackPages, "fallbackPages is null");
            this.fallbackMemories = requireNonNull(fallbackMemories, "fallbackMemories is null");
            this.rows = rows;
            this.size = size;
        }

        static InFlightSegment completed(List<SpooledMetadataBlock> blocks, long encodedRetainedBytes)
        {
            return new InFlightSegment(immediateFuture(new SegmentWriteResult.Inlined(blocks)), encodedRetainedBytes, ImmutableList.of(), ImmutableList.of(), 0, 0);
        }

        static InFlightSegment upload(
                ListenableFuture<SegmentWriteResult> future,
                long encodedRetainedBytes,
                List<Page> fallbackPages,
                List<RetainedMemory> fallbackMemories,
                long rows,
                long size)
        {
            return new InFlightSegment(future, encodedRetainedBytes, fallbackPages, fallbackMemories, rows, size);
        }

        boolean isDone()
        {
            return future.isDone();
        }

        ListenableFuture<Void> completionSignal()
        {
            if (future.isDone()) {
                return NOT_BLOCKED;
            }
            if (completionSignal == null) {
                SettableFuture<Void> signal = SettableFuture.create();
                future.addListener(() -> signal.set(null), directExecutor());
                completionSignal = nonCancellationPropagating(signal);
            }
            return completionSignal;
        }

        long encodedRetainedBytes()
        {
            return encodedRetainedBytes;
        }

        List<Page> fallbackPages()
        {
            return fallbackPages;
        }

        List<RetainedMemory> fallbackMemories()
        {
            return fallbackMemories;
        }

        long rows()
        {
            return rows;
        }

        long size()
        {
            return size;
        }

        SegmentWriteResult result()
        {
            try {
                return getDone(future);
            }
            catch (ExecutionException e) {
                throwIfUnchecked(e.getCause());
                throw new RuntimeException(e.getCause());
            }
        }

        void cancel()
        {
            future.cancel(false);
        }
    }

    private static class PageBuffer
    {
        private final List<TrackedPage> buffer = new ArrayList<>();
        private long sizeInBytes;

        private PageBuffer() {}

        static PageBuffer create()
        {
            return new PageBuffer();
        }

        void add(TrackedPage entry)
        {
            buffer.add(entry);
            sizeInBytes += entry.page().getRetainedSizeInBytes();
        }

        void addAll(List<TrackedPage> entries)
        {
            buffer.addAll(entries);
            for (TrackedPage entry : entries) {
                sizeInBytes += entry.page().getRetainedSizeInBytes();
            }
        }

        boolean isEmpty()
        {
            return buffer.isEmpty();
        }

        List<TrackedPage> removeAll()
        {
            List<TrackedPage> entries = ImmutableList.copyOf(buffer);
            buffer.clear();
            sizeInBytes = 0;
            return entries;
        }

        List<TrackedPage> clear()
        {
            List<TrackedPage> remaining = ImmutableList.copyOf(buffer);
            buffer.clear();
            sizeInBytes = 0;
            return remaining;
        }

        long getSize()
        {
            return sizeInBytes;
        }
    }

    private record OutputSpoolingInfoSupplier(
            OperationTiming spoolingTiming,
            SpoolingController controller,
            AtomicLong inlinedEncodedBytes,
            AtomicLong spooledEncodedBytes,
            AtomicLong inlinedSegmentsCount,
            AtomicLong spooledSegmentsCount)
            implements Supplier<OutputSpoolingInfo>
    {
        private OutputSpoolingInfoSupplier
        {
            requireNonNull(spoolingTiming, "spoolingTiming is null");
            requireNonNull(controller, "controller is null");
            requireNonNull(inlinedEncodedBytes, "inlinedEncodedBytes is null");
            requireNonNull(spooledEncodedBytes, "spooledEncodedBytes is null");
            requireNonNull(inlinedSegmentsCount, "inlinedSegmentsCount is null");
            requireNonNull(spooledSegmentsCount, "spooledSegmentsCount is null");
        }

        @Override
        public OutputSpoolingInfo get()
        {
            MetricSnapshot inlined = controller.getMetrics(INLINE);
            MetricSnapshot spooled = controller.getMetrics(SPOOL);

            return new OutputSpoolingInfo(
                    succinctDuration(spoolingTiming.getWallNanos(), NANOSECONDS),
                    succinctDuration(spoolingTiming.getCpuNanos(), NANOSECONDS),
                    inlined.pages(),
                    inlinedSegmentsCount.get(),
                    inlined.positions(),
                    inlined.size(),
                    inlinedEncodedBytes.get(),
                    spooled.pages(),
                    spooledSegmentsCount.get(),
                    spooled.positions(),
                    spooled.size(),
                    spooledEncodedBytes.get());
        }
    }

    public record OutputSpoolingInfo(
            Duration spoolingWallTime,
            Duration spoolingCpuTime,
            long inlinedPages,
            long inlinedSegments,
            long inlinedPositions,
            long inlinedRawBytes,
            long inlinedEncodedBytes,
            long spooledPages,
            long spooledSegments,
            long spooledPositions,
            long spooledRawBytes,
            long spooledEncodedBytes)
            implements Mergeable<OutputSpoolingInfo>, OperatorInfo
    {
        public OutputSpoolingInfo
        {
            requireNonNull(spoolingWallTime, "spoolingWallTime is null");
            requireNonNull(spoolingCpuTime, "spoolingCpuTime is null");
        }

        @Override
        public OutputSpoolingInfo mergeWith(OutputSpoolingInfo other)
        {
            return new OutputSpoolingInfo(
                    succinctDuration(spoolingWallTime.toMillis() + other.spoolingWallTime().toMillis(), MILLISECONDS),
                    succinctDuration(spoolingCpuTime.toMillis() + other.spoolingCpuTime().toMillis(), MILLISECONDS),
                    inlinedPages + other.inlinedPages(),
                    inlinedSegments + other.inlinedSegments,
                    inlinedPositions + other.inlinedPositions,
                    inlinedRawBytes + other.inlinedRawBytes,
                    inlinedEncodedBytes + other.inlinedEncodedBytes,
                    spooledPages + other.spooledPages,
                    spooledSegments + other.spooledSegments,
                    spooledPositions + other.spooledPositions,
                    spooledRawBytes + other.spooledRawBytes,
                    spooledEncodedBytes + other.spooledEncodedBytes);
        }

        @JsonProperty
        public double getEncodedToRawBytesRatio()
        {
            return 1.0 * (spooledEncodedBytes + inlinedEncodedBytes) / (spooledRawBytes + inlinedRawBytes);
        }

        @Override
        public boolean isFinal()
        {
            return true;
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("spoolingWallTime", spoolingWallTime)
                    .add("spoolingCpuTime", spoolingCpuTime)
                    .add("inlinedPages", inlinedPages)
                    .add("inlinedSegments", inlinedSegments)
                    .add("inlinedPositions", inlinedPositions)
                    .add("inlinedRawBytes", inlinedRawBytes)
                    .add("inlinedEncodedBytes", inlinedEncodedBytes)
                    .add("spooledPages", spooledPages)
                    .add("spooledSegments", spooledSegments)
                    .add("spooledPositions", spooledPositions)
                    .add("spooledRawBytes", spooledRawBytes)
                    .add("spooledEncodedBytes", spooledEncodedBytes)
                    .add("encodedToRawBytesRatio", getEncodedToRawBytesRatio())
                    .toString();
        }
    }
}
