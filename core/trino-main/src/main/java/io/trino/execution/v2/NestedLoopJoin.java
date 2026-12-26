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
import com.google.common.primitives.Ints;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.ReferenceCount;
import io.trino.spi.Page;
import io.trino.spi.UncheckedCloseable;
import io.trino.spi.block.Block;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.Futures.nonCancellationPropagating;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getDone;
import static io.trino.SystemSessionProperties.isJoinShortCircuitEnabled;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.operator.project.PageProcessor.MAX_BATCH_SIZE;
import static java.lang.Math.addExact;
import static java.lang.Math.min;
import static java.lang.Math.multiplyExact;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

/// An inner cross join with one build driver and any number of probe splits.
public final class NestedLoopJoin
{
    // The factory's reference spans gaps between scheduled probes.
    private final ReferenceCount probes = new ReferenceCount(1);
    private final ProbePipelines probePipelines = new ProbePipelines(probes::release);
    private final Optional<JoinDomainCollector> collector;
    // Set after the build's filters were delivered and its pages published
    private final SettableFuture<Void> ready = SettableFuture.create();
    private volatile SettableFuture<List<Page>> build = SettableFuture.create();

    @GuardedBy("this")
    private boolean buildCreated;
    // Drop the join's reference to pending listeners once an empty build is
    // impossible. Proofs already registered with drivers stay pending.
    @GuardedBy("this")
    @Nullable
    private SettableFuture<Void> emptyBuild = SettableFuture.create();

    public NestedLoopJoin()
    {
        this(Optional.empty());
    }

    /// The collector receives the build rows before they are published, so its filters
    /// are delivered before any probe or waiting local scan sees the build.
    public NestedLoopJoin(Optional<JoinDomainCollector> collector)
    {
        this.collector = requireNonNull(collector, "collector is null");
    }

    EndpointFactory<Sink> buildFactory(int operatorId, PlanNodeId id, List<Integer> retainedBuildChannels)
    {
        int[] channels = Ints.toArray(retainedBuildChannels);
        return new EndpointFactory<>(operatorId, id, NestedLoopBuildSink.class.getSimpleName(), context -> createBuild(context, channels), this::noMoreBuilds);
    }

    private synchronized Sink createBuild(ExecutionContext context, int[] retainedBuildChannels)
    {
        checkState(!buildCreated, "Build driver already created");
        buildCreated = true;
        NestedLoopBuildSink sink = new NestedLoopBuildSink(context, retainedBuildChannels);
        // The only build driver has registered its shard. It has not started, so nothing publishes here.
        collector.ifPresent(JoinDomainCollector::noMoreShards);
        return sink;
    }

    private synchronized void noMoreBuilds()
    {
        if (!buildCreated) {
            emptyBuild = null;
            build.cancel(false);
            ready.cancel(false);
        }
    }

    /// Completes once the build's filters were delivered and its pages published. Fails
    /// a waiting scan when the build ends without publishing.
    ListenableFuture<Void> localBuildReady()
    {
        return nonCancellationPropagating(ready);
    }

    public OperatorFactory probeFactory(int operatorId, PlanNodeId id, List<Integer> probeOutputChannels, List<Integer> buildOutputChannels)
    {
        int[] probeChannels = Ints.toArray(probeOutputChannels);
        int[] buildChannels = Ints.toArray(buildOutputChannels);
        return new OperatorFactory(operatorId, id, NestedLoopJoinOperator.class.getSimpleName(), context -> createProbe(context, probeChannels, buildChannels));
    }

    private Operator createProbe(ExecutionContext context, int[] probeChannels, int[] buildChannels)
    {
        NestedLoopJoinOperator probe = probePipelines.create(() -> {
            var operator = new NestedLoopJoinOperator(context, probeChannels, buildChannels);
            probes.retain();
            return operator;
        });
        SettableFuture<Void> proof;
        synchronized (this) {
            proof = probe.shortCircuit ? emptyBuild : null;
        }
        if (proof != null) {
            try {
                context.pruneInputWhen(proof);
            }
            catch (Throwable failure) {
                probe.close();
                throw failure;
            }
        }
        return probe;
    }

    public void noMoreProbes()
    {
        probePipelines.closePrimary();
    }

    UncheckedCloseable addProbePipeline()
    {
        return probePipelines.add();
    }

    private synchronized void firstBuildRow()
    {
        // Later probes need no listener once the build has a row.
        emptyBuild = null;
    }

    private void publish(List<Page> pages, long positions, LocalMemoryContext memory)
    {
        SettableFuture<Void> proof;
        synchronized (this) {
            if (positions > 0 || !pages.isEmpty()) {
                emptyBuild = null;
            }
            proof = emptyBuild;
        }
        checkState(build.set(pages), "Build already published");
        probes.getFreeFuture().addListener(() -> {
            // Factories survive for diagnostics. Drop the pages along with their charge.
            build = null;
            memory.close();
        }, directExecutor());
        if (proof != null) {
            proof.set(null);
        }
        ready.set(null);
    }

    private final class NestedLoopBuildSink
            implements Sink
    {
        private final ExecutionContext context;
        private final int[] retainedBuildChannels;
        private final List<Page> pages = new ArrayList<>();
        private LocalMemoryContext memory;
        // Registered as the driver is created, before the build factory can close
        @Nullable
        private final JoinDomainCollector.Shard shard;
        private ListenableFuture<Void> reservation = immediateVoidFuture();
        private long retainedBytes;
        private int emptyChannelPositions;
        private long positions;
        private boolean published;

        private NestedLoopBuildSink(ExecutionContext context, int[] retainedBuildChannels)
        {
            this.context = context;
            this.retainedBuildChannels = retainedBuildChannels;
            this.shard = collector.map(present -> present.shard(context)).orElse(null);
        }

        @Override
        public void start()
        {
            // Like stock's set builder, a build that collects a filter finishes even after
            // every probe has, so the coordinator still completes the filter
            if (shard == null && isJoinShortCircuitEnabled(context.session())) {
                context.control().stopWhen(probes.getFreeFuture());
                context.checkpoint();
            }
            if (shard != null) {
                context.waitForMemory();
            }
            memory = context.newSharedMemoryContext(NestedLoopBuildSink.class.getSimpleName());
        }

        @Override
        public boolean emit(Batch input)
        {
            // Return each accepted stable page to its producer before waiting for the
            // grant. Borrowed batches detach synchronously via retainFinal.
            awaitReservations();
            int count = input.positionCount();
            if (count == 0) {
                return true;
            }
            if (positions == 0) {
                firstBuildRow();
            }
            if (shard != null) {
                shard.add(input, context::waitForMemory);
            }
            positions = addExact(positions, count);
            if (probes.getFreeFuture().isDone()) {
                return true;
            }
            if (retainedBuildChannels.length == 0) {
                addEmptyPositions(count);
                reservation = memory.setBytes(retainedBytes);
                return true;
            }
            Batch projected = input.project(retainedBuildChannels);
            Page stable = projected.stablePage();
            if (stable != null) {
                pages.add(stable);
                retainedBytes = addExact(retainedBytes, stable.getRetainedSizeInBytes());
                reservation = memory.setBytes(retainedBytes);
                return true;
            }
            Batch.CopiedPage copied = projected.retainFinal(bytes -> context.await(memory.setBytes(addExact(retainedBytes, bytes)), MEMORY));
            pages.add(copied.page());
            retainedBytes = addExact(retainedBytes, copied.retainedBytes());
            reservation = immediateVoidFuture();
            return true;
        }

        private void addEmptyPositions(int count)
        {
            long next = addExact((long) emptyChannelPositions, count);
            while (next >= MAX_BATCH_SIZE) {
                next -= MAX_BATCH_SIZE;
                Page flushed = new Page(MAX_BATCH_SIZE);
                pages.add(flushed);
                retainedBytes = addExact(retainedBytes, flushed.getRetainedSizeInBytes());
            }
            emptyChannelPositions = toIntExact(next);
        }

        @Override
        public void finish()
        {
            awaitReservations();
            if (shard != null) {
                // Delivers the filters, including NONE for an empty build
                shard.finish();
            }
            if (emptyChannelPositions > 0) {
                Page trailing = new Page(emptyChannelPositions);
                pages.add(trailing);
                retainedBytes = addExact(retainedBytes, trailing.getRetainedSizeInBytes());
                emptyChannelPositions = 0;
            }
            List<Page> built = ImmutableList.copyOf(pages);
            pages.clear();
            // A trailing count of zero-column rows becomes a page only at finish().
            context.await(memory.setBytes(retainedBytes), MEMORY);
            context.checkpoint();
            context.recordOutput(retainedBytes, positions);
            publish(built, positions, memory);
            published = true;
        }

        private void awaitReservations()
        {
            // The shard charges this operator for its collected values
            if (shard != null) {
                context.waitForMemory();
            }
            context.await(reservation, MEMORY);
        }

        @Override
        public void close()
        {
            try {
                if (!published) {
                    synchronized (NestedLoopJoin.this) {
                        emptyBuild = null;
                    }
                    pages.clear();
                    build.cancel(false);
                    ready.cancel(false);
                    if (memory != null) {
                        memory.close();
                    }
                }
            }
            finally {
                if (shard != null) {
                    shard.close();
                }
            }
        }
    }

    private final class NestedLoopJoinOperator
            implements Operator
    {
        private final ExecutionContext context;
        private final int[] probeChannels;
        private final int[] buildChannels;
        private final int[] uniqueProbeChannels;
        private final int[] probeChannelSlots;
        private final int[] uniqueBuildChannels;
        private final int[] buildChannelSlots;
        // The output layout when one row of a side repeats beside a whole batch of the other. The
        // batch's columns come first, then one column for each unique channel of the repeated row.
        // Both are null when a side has no output. The build layout is also null when the build
        // channels hold no duplicate, since that order already is the output.
        @Nullable
        private final int[] singleBuildRowLayout;
        @Nullable
        private final int[] singleProbeRowLayout;
        private final boolean shortCircuit;
        private boolean closed;

        private NestedLoopJoinOperator(ExecutionContext context, int[] probeChannels, int[] buildChannels)
        {
            this.context = context;
            this.probeChannels = probeChannels;
            this.buildChannels = buildChannels;
            Deduplicated probe = deduplicate(probeChannels);
            this.uniqueProbeChannels = probe.uniqueChannels();
            this.probeChannelSlots = probe.slots();
            Deduplicated build = deduplicate(buildChannels);
            this.uniqueBuildChannels = build.uniqueChannels();
            this.buildChannelSlots = build.slots();
            if (probeChannels.length > 0 && buildChannels.length > 0) {
                if (uniqueBuildChannels.length == buildChannels.length) {
                    singleBuildRowLayout = null;
                }
                else {
                    int[] layout = new int[probeChannels.length + buildChannels.length];
                    for (int i = 0; i < probeChannels.length; i++) {
                        layout[i] = i;
                    }
                    for (int i = 0; i < buildChannels.length; i++) {
                        layout[probeChannels.length + i] = probeChannels.length + buildChannelSlots[i];
                    }
                    singleBuildRowLayout = layout;
                }
                int[] layout = new int[probeChannels.length + buildChannels.length];
                for (int i = 0; i < probeChannels.length; i++) {
                    layout[i] = buildChannels.length + probeChannelSlots[i];
                }
                for (int i = 0; i < buildChannels.length; i++) {
                    layout[probeChannels.length + i] = i;
                }
                singleProbeRowLayout = layout;
            }
            else {
                singleBuildRowLayout = null;
                singleProbeRowLayout = null;
            }
            shortCircuit = isJoinShortCircuitEnabled(context.session());
        }

        /// Each channel is `uniqueChannels[slots[i]]`
        private record Deduplicated(int[] uniqueChannels, int[] slots) {}

        private static Deduplicated deduplicate(int[] channels)
        {
            int[] unique = new int[channels.length];
            int[] slots = new int[channels.length];
            int uniqueCount = 0;
            for (int i = 0; i < channels.length; i++) {
                int channel = channels[i];
                int slot = -1;
                for (int j = 0; j < uniqueCount; j++) {
                    if (unique[j] == channel) {
                        slot = j;
                        break;
                    }
                }
                if (slot < 0) {
                    slot = uniqueCount++;
                    unique[slot] = channel;
                }
                slots[i] = slot;
            }
            return new Deduplicated(Arrays.copyOf(unique, uniqueCount), slots);
        }

        @Override
        public boolean isInitiallyFinished()
        {
            return shortCircuit && build.isDone() && getDone(build).isEmpty();
        }

        @Override
        public boolean isPassThrough()
        {
            return true;
        }

        @Override
        public boolean process(Batch probe, OperatorOutput output)
        {
            int probeCount = probe.positionCount();
            if (probeCount == 0) {
                return true;
            }
            context.await(build, OPERATOR);
            List<Page> pages = getDone(build);
            if (pages.isEmpty()) {
                return !shortCircuit;
            }
            if (probeChannels.length == 0 && buildChannels.length == 0) {
                return emitZeroColumns(probeCount, pages, output);
            }
            if (probeChannels.length == 0) {
                return emitBuildOnly(probeCount, pages, output);
            }
            if (buildChannels.length == 0) {
                return emitProbeOnly(probe, probeCount, pages, output);
            }
            return emitBothSides(probe, probeCount, pages, output);
        }

        private boolean emitZeroColumns(int probeCount, List<Page> pages, OperatorOutput output)
        {
            for (Page page : pages) {
                long remaining = multiplyExact((long) probeCount, page.getPositionCount());
                while (remaining > 0) {
                    int chunk = (int) min(remaining, MAX_BATCH_SIZE);
                    if (!output.emitPage(new Page(chunk))) {
                        return false;
                    }
                    remaining -= chunk;
                }
            }
            return true;
        }

        private boolean emitBuildOnly(int probeCount, List<Page> pages, OperatorOutput output)
        {
            Batch.Column[] columns = null;
            for (Page page : pages) {
                int buildCount = page.getPositionCount();
                if (probeCount <= buildCount) {
                    for (int probeRow = 0; probeRow < probeCount; probeRow++) {
                        if (!output.emit(Batch.stable(page).project(buildChannels))) {
                            return false;
                        }
                    }
                }
                else {
                    if (columns == null) {
                        columns = new Batch.Column[uniqueBuildChannels.length];
                    }
                    Page empty = new Page(probeCount);
                    for (int buildRow = 0; buildRow < buildCount; buildRow++) {
                        for (int i = 0; i < uniqueBuildChannels.length; i++) {
                            columns[i] = Batch.Column.singleRow(page.getBlock(uniqueBuildChannels[i]), buildRow);
                        }
                        if (!output.emit(Batch.stable(empty).project(0, buildChannelSlots, columns))) {
                            return false;
                        }
                    }
                }
            }
            return true;
        }

        private boolean emitProbeOnly(Batch probe, int probeCount, List<Page> pages, OperatorOutput output)
        {
            Batch projected = probe.project(probeChannels);
            Block[] probeBlocks = null;
            Batch.Column[] probeColumns = null;
            int lastPage = pages.size() - 1;
            for (int pageIndex = 0; pageIndex <= lastPage; pageIndex++) {
                int buildCount = pages.get(pageIndex).getPositionCount();
                if (probeCount >= buildCount) {
                    int lastRow = buildCount - 1;
                    for (int buildRow = 0; buildRow < buildCount; buildRow++) {
                        boolean last = pageIndex == lastPage && buildRow == lastRow;
                        if (last) {
                            probeBlocks = null;
                        }
                        if (!(last ? output.emitFinal(projected) : output.emit(projected))) {
                            return false;
                        }
                    }
                }
                else {
                    if (probeBlocks == null) {
                        probeBlocks = probe.blocks(uniqueProbeChannels);
                        probeColumns = new Batch.Column[uniqueProbeChannels.length];
                    }
                    Page empty = new Page(buildCount);
                    for (int probeRow = 0; probeRow < probeCount; probeRow++) {
                        for (int i = 0; i < uniqueProbeChannels.length; i++) {
                            probeColumns[i] = Batch.Column.singleRow(probeBlocks[i], probeRow);
                        }
                        if (!output.emit(Batch.stable(empty).project(0, probeChannelSlots, probeColumns))) {
                            return false;
                        }
                    }
                }
            }
            return true;
        }

        private boolean emitBothSides(Batch probe, int probeCount, List<Page> pages, OperatorOutput output)
        {
            Batch projectedProbe = null;
            Batch.Column[] buildColumns = null;
            Block[] probeBlocks = null;
            Batch.Column[] probeColumns = null;
            int lastPage = pages.size() - 1;
            for (int pageIndex = 0; pageIndex <= lastPage; pageIndex++) {
                Page page = pages.get(pageIndex);
                int buildCount = page.getPositionCount();
                if (probeCount >= buildCount) {
                    if (projectedProbe == null) {
                        projectedProbe = probe.project(probeChannels);
                        buildColumns = new Batch.Column[uniqueBuildChannels.length];
                    }
                    int lastRow = buildCount - 1;
                    for (int buildRow = 0; buildRow < buildCount; buildRow++) {
                        for (int i = 0; i < uniqueBuildChannels.length; i++) {
                            buildColumns[i] = Batch.Column.singleRow(page.getBlock(uniqueBuildChannels[i]), buildRow);
                        }
                        Batch out = projectedProbe.project(probeChannels.length, singleBuildRowLayout, buildColumns);
                        boolean last = pageIndex == lastPage && buildRow == lastRow;
                        if (last) {
                            probeBlocks = null;
                        }
                        if (!(last ? output.emitFinal(out) : output.emit(out))) {
                            return false;
                        }
                    }
                }
                else {
                    if (probeBlocks == null) {
                        probeBlocks = probe.blocks(uniqueProbeChannels);
                        probeColumns = new Batch.Column[uniqueProbeChannels.length];
                    }
                    for (int probeRow = 0; probeRow < probeCount; probeRow++) {
                        for (int i = 0; i < uniqueProbeChannels.length; i++) {
                            probeColumns[i] = Batch.Column.singleRow(probeBlocks[i], probeRow);
                        }
                        Batch out = Batch.stable(page).project(buildChannels).project(buildChannels.length, singleProbeRowLayout, probeColumns);
                        if (!output.emit(out)) {
                            return false;
                        }
                    }
                }
            }
            return true;
        }

        @Override
        public void close()
        {
            if (!closed) {
                closed = true;
                probes.release();
            }
        }
    }
}
