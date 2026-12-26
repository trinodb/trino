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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.units.Duration;
import io.trino.execution.v2.Batch.CopiedPage;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.UncheckedCloseable;
import jakarta.annotation.Nullable;

import java.util.function.Function;

import static com.google.common.util.concurrent.Futures.nonCancellationPropagating;
import static io.airlift.concurrent.MoreFutures.whenAnyComplete;
import static io.trino.SystemSessionProperties.getFilterAndProjectMinOutputPageRowCount;
import static io.trino.SystemSessionProperties.getFilterAndProjectMinOutputPageSize;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.v2.BatchCopy.expandedSizeInBytes;
import static java.lang.Math.addExact;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Writes the build side of a join before the coordinator knows whether to broadcast or partition
 * it. Until the choice, the sink copies its rows into the output the task shares, and it waits
 * only when no memory is left. It merges small batches first, but hands them over before every
 * wait. After the choice it writes to the chosen sink directly, without spill only once the
 * memory of the copied rows is free again.
 */
final class AdaptiveOutputSink
        implements Sink
{
    // Long enough for running drivers to give back idle memory, and for a lowered budget to rise again
    private static final Duration RETRY_DELAY = new Duration(500, MILLISECONDS);
    // Only limits how long a writer waits here for a paused budget
    private static final Duration MAX_PAUSE = new Duration(10, SECONDS);

    private final AdaptiveOutput output;
    private final ExecutionContext context;
    private final int[] outputChannels;
    private final long minPageSizeInBytes;
    private final int minRowCount;
    private final ChosenOutputSink chosen;
    // Reserved for a page that the shared output does not hold yet
    private long reserved;
    // Copies of small batches that the shared output does not hold yet
    @Nullable
    private PageBuilder pending;
    private long pendingReserved;
    // Whether the current rows were refused without anything to wait for
    private boolean retried;

    AdaptiveOutputSink(AdaptiveOutput output, ExecutionContext context, int[] outputChannels)
    {
        this.output = requireNonNull(output, "output is null");
        this.context = requireNonNull(context, "context is null");
        this.outputChannels = requireNonNull(outputChannels, "outputChannels is null");
        this.minPageSizeInBytes = getFilterAndProjectMinOutputPageSize(context.session()).toBytes();
        this.minRowCount = getFilterAndProjectMinOutputPageRowCount(context.session());
        this.chosen = new ChosenOutputSink(output, context, output::writerLeft, () -> {});
    }

    @Override
    public void start()
    {
        if (output.spillStorage() != null) {
            // Only the drain driver lets the query budget reclaim the buffered pages
            context.await(nonCancellationPropagating(output.drainStarted()), OPERATOR);
        }
    }

    @Override
    public boolean emit(Batch input)
    {
        if (input.positionCount() == 0) {
            return true;
        }
        while (!output.isDecided()) {
            if (tryBuffer(input)) {
                retried = false;
                return true;
            }
            flushPending();
            awaitMemoryOrDecision();
        }
        return flushPending() && writeChosen(input.project(outputChannels));
    }

    // Returns false when the memory is refused, or the type was chosen meanwhile
    private boolean tryBuffer(Batch input)
    {
        if (input.positionCount() < minRowCount) {
            Page page = TaskOutputSink.load(input, outputChannels, Function.identity());
            long expandedBytes = 0;
            for (int channel = 0; channel < page.getChannelCount(); channel++) {
                expandedBytes += expandedSizeInBytes(page.getBlock(channel));
            }
            // Merging writes the value of every row, while the copy below keeps a dictionary
            if (expandedBytes < minPageSizeInBytes) {
                return tryAppend(page, expandedBytes);
            }
        }
        try {
            CopiedPage copied = input.project(outputChannels).copyPage(this::reserve, true);
            reserve(copied.retainedBytes());
            if (output.add(copied.page(), copied.retainedBytes(), reserved)) {
                reserved = 0;
                return true;
            }
            return false;
        }
        catch (ReservationRefusedException _) {
            return false;
        }
        finally {
            output.free(reserved);
            reserved = 0;
        }
    }

    private boolean tryAppend(Page page, long expandedBytes)
    {
        long retained = pending == null ? 0 : pending.getRetainedSizeInBytes();
        if (!tryReservePending(addExact(retained, expandedBytes))) {
            return false;
        }
        if (pending == null) {
            pending = new PageBuilder(output.types());
        }
        TaskOutputSink.append(pending, page);
        // The spare room of a builder that grew can exceed the reservation
        if (!tryReservePending(pending.getRetainedSizeInBytes()) || pending.isFull()) {
            flushPending();
        }
        return true;
    }

    private boolean tryReservePending(long bytes)
    {
        if (bytes > pendingReserved) {
            if (!output.tryReserve(bytes - pendingReserved)) {
                return false;
            }
            pendingReserved = bytes;
        }
        return true;
    }

    // Hand the merged rows to the shared output, or after the choice to the chosen sink. Returns
    // false when no one reads them.
    private boolean flushPending()
    {
        if (pending == null) {
            return true;
        }
        Page page = pending.build();
        pending = null;
        try {
            // The spare room of a builder whose last growth was refused is not charged
            if (output.add(page, min(page.getRetainedSizeInBytes(), pendingReserved), pendingReserved)) {
                pendingReserved = 0;
                return true;
            }
            return writeChosen(Batch.stable(page));
        }
        finally {
            output.free(pendingReserved);
            pendingReserved = 0;
        }
    }

    private boolean writeChosen(Batch rows)
    {
        if (output.decision().resultNow().isEmpty()) {
            // The output ended, so no one reads the rows
            return false;
        }
        if (output.spillStorage() == null && !output.drained().isDone()) {
            context.await(nonCancellationPropagating(output.drained()), MEMORY);
        }
        return chosen.emit(rows);
    }

    private void reserve(long bytes)
    {
        if (bytes > reserved) {
            if (!output.tryReserve(bytes - reserved)) {
                throw new ReservationRefusedException();
            }
            reserved = bytes;
        }
    }

    private void awaitMemoryOrDecision()
    {
        if (output.isDecided()) {
            return;
        }
        ListenableFuture<Void> spilled = output.requestSpill();
        if (spilled != null) {
            awaitDecisionOr(spilled);
            return;
        }
        if (output.spillStorage() != null) {
            ListenableFuture<Void> allowedToGrow = context.spillRuntime().whenAllowedToGrow();
            if (!allowedToGrow.isDone()) {
                try (UncheckedCloseable _ = context.onIdle(MAX_PAUSE, output::setCannotBufferMore)) {
                    awaitDecisionOr(allowedToGrow);
                }
                return;
            }
            if (!retried) {
                retried = true;
                SettableFuture<Void> delayed = SettableFuture.create();
                try (UncheckedCloseable _ = context.onIdle(RETRY_DELAY, () -> delayed.set(null))) {
                    awaitDecisionOr(delayed);
                }
                return;
            }
        }
        // Nothing here can free memory, so only the choice lets the task go on
        output.setCannotBufferMore();
        context.await(nonCancellationPropagating(output.decision()), MEMORY);
    }

    // The choice ends every wait, because the join only runs after it and other tasks wait for the join
    private void awaitDecisionOr(ListenableFuture<Void> future)
    {
        context.await(nonCancellationPropagating(whenAnyComplete(ImmutableList.of(future, output.decision()))), MEMORY);
    }

    @Override
    public void flush()
    {
        flushPending();
        chosen.flush();
    }

    @Override
    public void awaitCapacity(Runnable beforeWait)
    {
        chosen.awaitCapacity(beforeWait);
    }

    @Override
    public void finish()
    {
        // Before the sink leaves, so that the reported size of a finished input is complete
        flushPending();
        chosen.finish();
    }

    @Override
    public void close()
    {
        pending = null;
        // The last writer that finished also closed the shared memory
        if (pendingReserved > 0) {
            output.free(pendingReserved);
            pendingReserved = 0;
        }
        chosen.close();
    }

    // Unwinds a copy whose memory is refused
    private static final class ReservationRefusedException
            extends RuntimeException
    {
        private ReservationRefusedException()
        {
            super("Reservation refused", null, false, false);
        }
    }
}
