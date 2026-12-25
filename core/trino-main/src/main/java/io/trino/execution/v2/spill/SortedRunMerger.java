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
package io.trino.execution.v2.spill;

import com.google.common.collect.ImmutableList;
import io.airlift.log.Logger;
import io.trino.ExceededSpillLimitException;
import io.trino.execution.v2.ExecutionContext;
import io.trino.operator.PageWithPositionComparator;
import io.trino.operator.WorkProcessor;
import io.trino.operator.WorkProcessor.ProcessState;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.Page;
import io.trino.spi.UncheckedCloseable;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.execution.buffer.PageSplitterUtil.splitPage;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.util.MergeSortedPages.mergeSortedPages;
import static java.lang.Math.clamp;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Comparator.comparingLong;
import static java.util.Objects.requireNonNull;

/// Merges sorted spill runs, plus at most one sorted input still in memory,
/// into one sorted stream that the caller pulls on the driver thread.
///
/// Merging happens in two phases, because a driver may hold headroom only
/// across spill IO, never across an emit or a memory wait. Each
/// phase keeps within a byte budget, and the caller funds it:
///  - While more runs remain than the final merge reads, each intermediate
///    pass merges the smallest runs into one new run, as many as its budget
///    funds next to one writer. It only reads and writes runs, so the caller
///    funds it from a headroom ticket.
///  - The final merge emits, so the caller funds it from its own allocation
///    on the query budget, and holds no ticket while it pulls pages.
///
/// A pass merges no more remote runs than the storage asks for. Local runs do
/// not count. The caller sizes the final merge without knowing which runs are
/// remote, so when there are too many, the final merge first runs passes of its
/// own, as far as its budget and the spill limits allow.
///
/// The caller stops funding a phase once it returns, or for the final merge
/// once [#nextPage()] returns null or [#close()] returns. The merger owns its
/// runs: it deletes each run once merged, and close deletes any it still holds.
public final class SortedRunMerger
        implements UncheckedCloseable
{
    private static final Logger log = Logger.get(SortedRunMerger.class);

    // The serialized pages below are for local storage, which does not report them. Tiered storage does, so they count
    // twice there.

    // One input of a pass: its reader's two buffers, a serialized page, and the decoded page the merge holds as its head.
    private static final long MIN_READER_BUFFER_BYTES = 8 * 1024;
    private static final long READER_BUFFER_BYTES = 512 * 1024;
    private static final long MIN_DECODED_PAGE_BYTES = 64 * 1024;
    private static final long READER_BYTES = READER_BUFFER_BYTES + 2 * DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
    // The page the merge is building, which can pass the page size limit by one input page.
    private static final long MERGED_PAGE_BYTES = 2 * DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
    // The output of an intermediate pass: its writer's two buffers, a serialized page, and the page the merge is building.
    private static final long WRITER_BUFFER_BYTES = 1024 * 1024;
    private static final long WRITER_BYTES = WRITER_BUFFER_BYTES + DEFAULT_MAX_PAGE_SIZE_IN_BYTES + MERGED_PAGE_BYTES;

    private final SpillStorage storage;
    private final List<SpillRunHandle> runs;
    private final List<Type> types;
    private final PageWithPositionComparator comparator;
    private final int maxFanIn;
    private final SpillRunMetrics metrics;
    private final ExecutionContext context;

    private final List<SpillRunReader> finalReaders = new ArrayList<>();
    @Nullable
    private WorkProcessor<Page> merged;
    private long unspillStartNanos;
    private boolean finalMergeStarted;
    private boolean finished;
    private boolean closed;

    /// Takes ownership of `runs`. `maxFanIn` caps every pass.
    public SortedRunMerger(
            SpillStorage storage,
            List<SpillRunHandle> runs,
            List<Type> types,
            PageWithPositionComparator comparator,
            int maxFanIn,
            SpillRunMetrics metrics,
            ExecutionContext context)
    {
        checkArgument(maxFanIn >= 2, "maxFanIn must be at least 2: %s", maxFanIn);
        this.storage = requireNonNull(storage, "storage is null");
        this.runs = new ArrayList<>(runs);
        this.types = ImmutableList.copyOf(types);
        this.comparator = requireNonNull(comparator, "comparator is null");
        this.maxFanIn = maxFanIn;
        this.metrics = requireNonNull(metrics, "metrics is null");
        this.context = requireNonNull(context, "context is null");
    }

    /// The budget an intermediate pass needs for each run it reads.
    public static long bytesPerReader(SpillStorage storage)
    {
        return READER_BYTES + storage.readerSerdeBufferBytes(DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
    }

    /// The budget an intermediate pass needs for the run it writes.
    public static long bytesPerWriter(SpillStorage storage)
    {
        return WRITER_BYTES + storage.writerSerdeBufferBytes(DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
    }

    /// The smallest budget that funds an intermediate pass.
    public static long minPassBytes(SpillStorage storage)
    {
        return 2 * bytesPerReader(storage) + bytesPerWriter(storage);
    }

    /// The budget a final merge of `runCount` runs needs, with or without an
    /// input still in memory.
    public static long finalMergeBytes(SpillStorage storage, int runCount, boolean inMemoryInput)
    {
        checkArgument(runCount >= 0, "runCount is negative: %s", runCount);
        if (runCount == 1 && !inMemoryInput) {
            // A lone run passes its reader's pages straight through.
            return bytesPerReader(storage);
        }
        // Each run's reader and head page, the in-memory input's head page, and the page being built.
        long bytes = runCount * bytesPerReader(storage) + MERGED_PAGE_BYTES;
        if (inMemoryInput) {
            bytes += DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
        }
        return bytes;
    }

    /// The budget a final merge of the runs currently owned by this merger needs,
    /// sizing each reader to its run when shorter than a full reader buffer.
    public long finalMergeBytes(boolean inMemoryInput)
    {
        if (runs.size() == 1 && !inMemoryInput) {
            return perReaderBytes(getOnlyElement(runs));
        }
        long bytes = MERGED_PAGE_BYTES;
        for (SpillRunHandle run : runs) {
            bytes += perReaderBytes(run);
        }
        if (inMemoryInput) {
            bytes += DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
        }
        return bytes;
    }

    private static long readerBufferBytes(SpillRunHandle run)
    {
        if (run.diskBytes() >= READER_BUFFER_BYTES / 2) {
            return READER_BUFFER_BYTES;
        }
        return max(MIN_READER_BUFFER_BYTES, run.diskBytes() * 2);
    }

    private long perReaderBytes(SpillRunHandle run)
    {
        long decodedPageBytes = min(DEFAULT_MAX_PAGE_SIZE_IN_BYTES, max(MIN_DECODED_PAGE_BYTES, run.uncompressedBytes()));
        return readerBufferBytes(run) + 2 * decodedPageBytes + storage.readerSerdeBufferBytes(decodedPageBytes);
    }

    /// The largest fan-in, up to `maxFanIn`, whose final merge fits
    /// `roomBytes` with or without an input in memory, or one when none does.
    public static int finalFanIn(SpillStorage storage, long roomBytes, int maxFanIn, boolean inMemoryInput)
    {
        checkArgument(maxFanIn >= 1, "maxFanIn must be at least 1: %s", maxFanIn);
        int fanIn = maxFanIn;
        while (fanIn > 1 && finalMergeBytes(storage, fanIn, inMemoryInput) > roomBytes) {
            fanIn--;
        }
        return fanIn;
    }

    /// Runs this merger still owns.
    public int runCount()
    {
        return runs.size();
    }

    /// Merge the smallest runs into one new run and delete them, within
    /// `budgetBytes`. Call while more than `finalFanIn` runs remain.
    public void mergeIntermediatePass(int finalFanIn, long budgetBytes)
    {
        checkState(!closed && !finalMergeStarted, "Merger is closed or in its final merge");
        checkArgument(finalFanIn >= 1, "finalFanIn must be at least 1: %s", finalFanIn);
        checkState(runs.size() > finalFanIn, "%s runs already fit a final merge of %s", runs.size(), finalFanIn);
        checkArgument(budgetBytes >= minPassBytes(storage), "%s bytes cannot fund a merge pass of %s bytes", budgetBytes, minPassBytes(storage));
        // TODO: size the fan-in from the readers these runs need, so many small runs take fewer passes
        int fanIn = passFanIn(budgetBytes, maxFanIn);
        List<SpillRunHandle> batch = nextBatch(runs, finalFanIn, fanIn);
        int maxRemoteFanIn = maxRemoteFanIn();
        List<SpillRunHandle> limitedBatch = limitRemoteRuns(batch, maxRemoteFanIn);
        if (limitedBatch.size() < batch.size()) {
            batch = limitedBatch;
            if (batch.size() == maxRemoteFanIn) {
                // Local runs do not make this pass any wider, so plan for passes that are all limited.
                batch = nextBatch(runs, finalFanIn, maxRemoteFanIn);
            }
        }
        mergePass(batch);
    }

    private int maxRemoteFanIn()
    {
        // Every pass has to leave fewer runs.
        return max(2, storage.maxRemoteMergeFanIn());
    }

    /// The runs before the one that is one remote run too many.
    private List<SpillRunHandle> limitRemoteRuns(List<SpillRunHandle> batch, int maxRemoteRuns)
    {
        int remoteRuns = 0;
        for (int i = 0; i < batch.size(); i++) {
            if (storage.isRemote(batch.get(i))) {
                remoteRuns++;
                if (remoteRuns > maxRemoteRuns) {
                    return batch.subList(0, i);
                }
            }
        }
        return batch;
    }

    /// Leave no more remote runs than the final merge should read, as far as the
    /// budget and the spill limits allow. Every pass leaves fewer runs, so this
    /// ends even when the runs it writes are remote too, or others become remote
    /// meanwhile.
    private void mergeExcessRemoteRuns(boolean inMemoryInput, long budgetBytes)
    {
        if (budgetBytes < minPassBytes(storage)) {
            return;
        }
        int maxRemoteFanIn = maxRemoteFanIn();
        while (true) {
            List<SpillRunHandle> remoteRuns = runs.stream()
                    .filter(storage::isRemote)
                    .collect(toImmutableList());
            if (remoteRuns.size() <= maxRemoteFanIn) {
                return;
            }
            List<SpillRunHandle> batch = nextBatch(remoteRuns, maxRemoteFanIn, passFanIn(budgetBytes, min(maxFanIn, maxRemoteFanIn)));
            long batchReaderBytes = batch.stream().mapToLong(this::perReaderBytes).sum();
            if (finalMergeBytes(inMemoryInput) - batchReaderBytes + bytesPerReader(storage) > budgetBytes) {
                // Tiny runs get by with less than the reader of the run that would replace them.
                return;
            }
            // Reclaims may run here, but not during the pass. It has a writer
            // open, and a reclaim that opens another one could wait for memory
            // that this one holds.
            context.checkpoint();
            try (UncheckedCloseable _ = context.control().enterHeadroom()) {
                mergePass(batch);
            }
            catch (ExceededSpillLimitException e) {
                // The final merge needs no spill space to read the runs as they are.
                log.debug(e, "No spill space to merge %s of %s remote runs before the final merge", batch.size(), remoteRuns.size());
                return;
            }
        }
    }

    private int passFanIn(long budgetBytes, int limit)
    {
        return clamp((budgetBytes - bytesPerWriter(storage)) / bytesPerReader(storage), 2, limit);
    }

    /// The smallest runs, and just enough of them that every later pass is full
    /// and the last one leaves `targetCount` runs.
    private static List<SpillRunHandle> nextBatch(List<SpillRunHandle> runs, int targetCount, int fanIn)
    {
        int batchSize = 2 + (runs.size() - targetCount - 1) % (fanIn - 1);
        return runs.stream()
                .sorted(comparingLong(SpillRunHandle::diskBytes))
                .limit(batchSize)
                .collect(toImmutableList());
    }

    /// Merge the runs into one new run and delete them.
    private void mergePass(List<SpillRunHandle> batch)
    {
        // Readers and the writer settle their IO before the caller stops funding the pass.
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            List<SpillRunReader> readers = new ArrayList<>(batch.size());
            for (SpillRunHandle run : batch) {
                readers.add(closer.register(storage.openRun(run, types, READER_BUFFER_BYTES, context)));
            }
            SpillRunWriter writer = closer.register(storage.createRun(types, WRITER_BUFFER_BYTES, context));
            // The budget covers the heads and the page being built, so the merge charges no query memory.
            WorkProcessor<Page> pages = merge(readers, Optional.empty());
            for (Page page = nextPage(pages); page != null; page = nextPage(pages)) {
                // Split a page over the limit, so pages do not grow with each pass.
                splitPage(page, DEFAULT_MAX_PAGE_SIZE_IN_BYTES).forEach(writer::append);
                context.checkpoint();
            }
            SpillRunHandle mergedRun = writer.seal();
            runs.add(mergedRun);
            metrics.recordRunWritten(mergedRun);
        }
        metrics.recordMergePass(batch.size());
        for (SpillRunHandle run : batch) {
            runs.remove(run);
            metrics.recordRunRead(run);
            storage.deleteRun(run);
        }
    }

    /// Begin the final merge of the remaining runs and `sortedInMemory`, which
    /// is absent when everything spilled, within `budgetBytes` of at least
    /// [#finalMergeBytes(boolean)] for the remaining runs and that input. A lone
    /// run with nothing in memory is already sorted, so its pages pass straight
    /// through. This may first wait for passes over remote runs.
    public void startFinalMerge(Optional<Iterator<Page>> sortedInMemory, long budgetBytes)
    {
        checkState(!closed && !finalMergeStarted, "Merger is closed or in its final merge");
        requireNonNull(sortedInMemory, "sortedInMemory is null");
        checkArgument(budgetBytes >= finalMergeBytes(sortedInMemory.isPresent()), "%s bytes cannot fund a final merge of %s runs", budgetBytes, runs.size());
        finalMergeStarted = true;
        mergeExcessRemoteRuns(sortedInMemory.isPresent(), budgetBytes);
        unspillStartNanos = System.nanoTime();
        for (SpillRunHandle run : runs) {
            finalReaders.add(storage.openRun(run, types, readerBufferBytes(run), context));
        }
        if (finalReaders.isEmpty() && sortedInMemory.isEmpty()) {
            merged = WorkProcessor.of();
        }
        else if (finalReaders.size() == 1 && sortedInMemory.isEmpty()) {
            merged = pages(getOnlyElement(finalReaders));
        }
        else {
            merged = merge(finalReaders, sortedInMemory);
        }
    }

    /// The next merged page, or null at the end of the final merge.
    @Nullable
    public Page nextPage()
    {
        checkState(!closed, "Merger is closed");
        checkState(finalMergeStarted, "Final merge has not started");
        if (finished) {
            return null;
        }
        checkState(merged != null, "Final merge failed to start");
        Page page = nextPage(merged);
        if (page == null) {
            finishFinalMerge();
        }
        return page;
    }

    @Override
    public void close()
    {
        if (closed) {
            return;
        }
        closed = true;
        merged = null;
        // Empty unless the final merge stopped early.
        List<SpillRunReader> unfinishedReaders = ImmutableList.copyOf(finalReaders);
        closeReadersAndDeleteRuns();
        unfinishedReaders.forEach(reader -> metrics.recordDiskBytesRead(reader.readDiskBytes()));
    }

    private void finishFinalMerge()
    {
        finished = true;
        merged = null;
        long uncompressedBytes = 0;
        for (SpillRunHandle run : runs) {
            uncompressedBytes += run.uncompressedBytes();
            metrics.recordRunRead(run);
        }
        if (!runs.isEmpty()) {
            metrics.recordMergePass(runs.size());
            metrics.recordUnspillSince(unspillStartNanos, uncompressedBytes);
        }
        closeReadersAndDeleteRuns();
    }

    private void closeReadersAndDeleteRuns()
    {
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            for (SpillRunHandle run : runs) {
                closer.register(() -> storage.deleteRun(run));
            }
            // Readers settle their IO before their runs are deleted.
            finalReaders.forEach(closer::register);
        }
        finally {
            runs.clear();
            finalReaders.clear();
        }
    }

    private WorkProcessor<Page> merge(List<SpillRunReader> readers, Optional<Iterator<Page>> sortedInMemory)
    {
        ImmutableList.Builder<WorkProcessor<Page>> sources = ImmutableList.builder();
        for (SpillRunReader reader : readers) {
            sources.add(pages(reader));
        }
        sortedInMemory.map(WorkProcessor::fromIterator).ifPresent(sources::add);
        // The phase's budget covers the heads and the page being built.
        return mergeSortedPages(
                sources.build(),
                comparator,
                types,
                OptionalLong.empty(),
                newSimpleAggregatedMemoryContext(),
                context.yieldSignal());
    }

    private static WorkProcessor<Page> pages(SpillRunReader reader)
    {
        // A reader waits for its IO on the driver, so the source never reports blocked.
        return WorkProcessor.create(() -> {
            Page page = reader.nextPage();
            if (page == null) {
                return ProcessState.finished();
            }
            return ProcessState.ofResult(page);
        });
    }

    @Nullable
    private Page nextPage(WorkProcessor<Page> pages)
    {
        while (!pages.process()) {
            checkState(!pages.isBlocked(), "Spill run merge is blocked");
            context.checkpoint();
        }
        if (pages.isFinished()) {
            return null;
        }
        return pages.getResult();
    }
}
