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
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.execution.v2.JoinDomainCollector.Shard;
import io.trino.execution.v2.OperatorMemory.Allocation;
import io.trino.execution.v2.StagingPartition.StageResult;
import io.trino.execution.v2.join.StagingScratch;
import io.trino.execution.v2.spill.SpillRunMetrics;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.predicate.Domain;
import io.trino.sql.planner.plan.DynamicFilterId;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

import static com.google.common.base.Verify.verify;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.airlift.concurrent.MoreFutures.whenAnyComplete;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.trino.SystemSessionProperties.isJoinShortCircuitEnabled;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.v2.HashJoin.MIN_SPILL_WRITE_BYTES;
import static java.util.Objects.requireNonNull;

// A producer of a staged build. It routes each row to its partition with the probes' partition
// function, copies it into that partition's shared builder, and feeds each partition's shard.
final class HashBuildStagingSink
        implements Sink
{
    private final HashJoin join;
    final ExecutionContext context;
    // The channels of the pipeline's pages that hold the build columns
    private final int[] channels;
    // Distinct build channels collected by dynamic filters, or null when no filters are collected
    @Nullable
    private final int[] filterChannels;
    private final boolean hasContainerFilterChannel;
    final SpillRunMetrics metrics = new SpillRunMetrics();
    OperatorMemory memory;
    private Allocation routing;
    @Nullable
    private Allocation domainCopy;
    // Plans each copy into a partition's builder, under that partition's lock
    final StagingScratch stagingScratch = new StagingScratch();
    Allocation scratch;
    // Non-done memory grants returned by partition shard growth, awaited after returning the borrowed batch
    @Nullable
    private List<ListenableFuture<Void>> pendingShardGrants;
    // With spill storage, when the query spills at its budget rather than failing
    boolean spilling;
    // Counted among the spilling producers until it leaves
    private boolean spillingProducer;
    // The first partition a page tries, rotated so producers spread over the partition locks
    private int nextPartition;
    private boolean staged;
    private boolean finished;

    HashBuildStagingSink(HashJoin join, ExecutionContext context, int index, int[] channels)
    {
        this.join = requireNonNull(join, "join is null");
        this.context = context;
        this.channels = channels;
        JoinDomainCollector domainCollector = join.collector.orElse(null);
        this.filterChannels = domainCollector != null ? domainCollector.buildChannels() : null;
        this.hasContainerFilterChannel = domainCollector != null && domainCollector.hasContainerChannel();
        nextPartition = index % join.partitionCount;
    }

    @Override
    public void start()
    {
        memory = OperatorMemory.create(context);
        routing = memory.allocate("routing");
        scratch = memory.allocate(StagingScratch.class.getSimpleName());
        if (hasContainerFilterChannel) {
            domainCopy = memory.allocate(JoinDomainCollector.class.getSimpleName() + "-copy");
        }
        // A query that fails at its budget, or whose headroom cannot fund the smallest spill write,
        // waits for memory and fails at the limit, as without storage
        spilling = join.spillStorage != null && !context.spillRuntime().failAtBudget() &&
                context.spillRuntime().maxHeadroomTicketBytes() >= MIN_SPILL_WRITE_BYTES;
        if (spilling) {
            // Until it exits, the query budget can spill any staged partition through this driver
            memory.registerOwner(join.stagingOwner(-1, context, memory, metrics));
            join.spillingProducerStarted();
            spillingProducer = true;
        }
        if (isJoinShortCircuitEnabled(context.session())) {
            context.control().stopWhen(join.stopBuild);
            context.checkpoint();
        }
        PartitionShard[] shards = join.partitionShards;
        if (shards != null && join.initialShardGrantsChecked.compareAndSet(false, true)) {
            for (PartitionShard shard : shards) {
                recordShardGrant(shard.takeInitialGrant());
            }
            awaitShardGrowth();
        }
    }

    @Override
    public boolean emit(Batch input)
    {
        awaitShardGrowth();
        Batch build = input.project(channels);
        if (build.positionCount() == 0) {
            return true;
        }
        boolean stageRows = !join.probes.getFreeFuture().isDone() && !join.stopBuild.isDone();
        boolean collectDomains = shouldCollectDomains();
        if (!stageRows) {
            // No probe reads a partition once the probes are freed or the build is abandoned
            releaseStagingScratch();
            if (!collectDomains) {
                return true;
            }
        }
        routeAndProcess(build, stageRows, collectDomains);
        return true;
    }

    // Route rows by join key into partitions, copy them into each partition's builder when
    // staging is active, and reuse the exact offsets and positions to feed each partition's
    // dynamic filter shard outside StagingPartition.lock without hashing a second time.
    private void routeAndProcess(Batch input, boolean stageRows, boolean collectDomains)
    {
        Page page = stageRows ? join.storedColumns(input) : null;
        int count = input.positionCount();
        if (join.partitionCount == 1) {
            if (stageRows) {
                stageInto(0, page, null, 0, false);
            }
            if (collectDomains) {
                feedDomainSinglePartition(input, 0);
            }
            return;
        }
        verify(join.isHashRouted(), "Staged multi-partition join must be hash-routed");
        Block[] keys = stageRows ? extractJoinKeys(page) : input.blocks(Ints.toArray(join.buildJoinChannels));
        // Partition ids and table hashes; grouped arrays are reserved only if the page splits
        long routingBytes = sizeOfIntArray(count) + sizeOfLongArray(count);
        routing.reserve(routingBytes);
        try {
            int[] partitions = new int[count];
            long[] rawHashes = new long[count];
            join.routeKeys(keys, count, rawHashes, partitions, 0);
            int[] offsets = new int[join.partitionCount + 1];
            for (int partition : partitions) {
                offsets[partition + 1]++;
            }
            for (int partition = 0; partition < join.partitionCount; partition++) {
                offsets[partition + 1] += offsets[partition];
            }
            int first = partitions[0];
            if (offsets[first + 1] - offsets[first] == count) {
                if (stageRows) {
                    stageInto(first, page, rawHashes, 0, false);
                }
                if (collectDomains) {
                    feedDomainSinglePartition(input, first);
                }
                return;
            }
            routing.reserve(stageRows ? 2L * routingBytes : routingBytes + sizeOfIntArray(count));
            int[] positions = new int[count];
            long[] groupedHashes = stageRows ? new long[count] : null;
            int[] next = Arrays.copyOf(offsets, join.partitionCount);
            for (int position = 0; position < count; position++) {
                int index = next[partitions[position]]++;
                positions[index] = position;
                if (groupedHashes != null) {
                    groupedHashes[index] = rawHashes[position];
                }
            }
            int startPartition = nextPartition;
            if (stageRows) {
                boolean[] busy = new boolean[join.partitionCount];
                boolean anyBusy = false;
                for (int i = 0; i < join.partitionCount; i++) {
                    int partition = (startPartition + i) % join.partitionCount;
                    int length = offsets[partition + 1] - offsets[partition];
                    if (length > 0 && !stageInto(partition, page.getPositions(positions, offsets[partition], length), groupedHashes, offsets[partition], true)) {
                        busy[partition] = true;
                        anyBusy = true;
                    }
                }
                for (int i = 0; anyBusy && i < join.partitionCount; i++) {
                    int partition = (startPartition + i) % join.partitionCount;
                    if (busy[partition]) {
                        stageInto(partition, page.getPositions(positions, offsets[partition], offsets[partition + 1] - offsets[partition]), groupedHashes, offsets[partition], false);
                    }
                }
            }
            nextPartition = (startPartition + 1) % join.partitionCount;
            if (collectDomains) {
                feedDomains(input, offsets, positions, startPartition);
            }
        }
        finally {
            routing.release();
        }
    }

    private Block[] extractJoinKeys(Page page)
    {
        Block[] keys = new Block[join.buildJoinChannels.size()];
        for (int i = 0; i < keys.length; i++) {
            keys[i] = page.getBlock(join.buildJoinChannels.get(i));
        }
        return keys;
    }

    private boolean shouldCollectDomains()
    {
        if (join.partitionShards == null || join.abandoned) {
            return false;
        }
        if (join.collector.orElseThrow().isComplete()) {
            if (!join.partitionShardsReleased.get()) {
                join.releasePartitionShards();
            }
            return false;
        }
        return true;
    }

    private Block[] loadFilterBlocks(Batch build)
    {
        Page stable = build.stablePage();
        if (stable != null) {
            Block[] blocks = new Block[filterChannels.length];
            for (int i = 0; i < filterChannels.length; i++) {
                blocks[i] = stable.getBlock(filterChannels[i]);
            }
            return blocks;
        }
        if (hasContainerFilterChannel) {
            Batch.CopiedPage copied = build.project(filterChannels).copyPage(bytes -> {
                domainCopy.set(bytes);
                context.waitForMemory();
            }, true);
            domainCopy.set(copied.retainedBytes());
            context.waitForMemory();
            Page detached = copied.page();
            Block[] blocks = new Block[filterChannels.length];
            for (int i = 0; i < filterChannels.length; i++) {
                blocks[i] = detached.getBlock(i);
            }
            return blocks;
        }
        return build.blocks(filterChannels);
    }

    private Page buildDomainPage(int positionCount, Block[] filterBlocks)
    {
        Block[] blocks = new Block[join.buildTypes.size()];
        Arrays.fill(blocks, filterBlocks[0]);
        for (int i = 0; i < filterChannels.length; i++) {
            blocks[filterChannels[i]] = filterBlocks[i];
        }
        return new Page(positionCount, blocks);
    }

    private Page sliceDomainPage(Block[] filterBlocks, int[] positions, int offset, int length)
    {
        Block[] sliced = new Block[filterChannels.length];
        for (int i = 0; i < filterChannels.length; i++) {
            sliced[i] = filterBlocks[i].getPositions(positions, offset, length);
        }
        return buildDomainPage(length, sliced);
    }

    private void feedDomainSinglePartition(Batch build, int partition)
    {
        if (!shouldCollectDomains()) {
            return;
        }
        try {
            Block[] filterBlocks = loadFilterBlocks(build);
            Page domainPage = buildDomainPage(build.positionCount(), filterBlocks);
            recordShardGrant(join.partitionShards[partition].add(domainPage, false));
            if (join.collector.orElseThrow().isComplete()) {
                join.releasePartitionShards();
            }
        }
        finally {
            if (domainCopy != null) {
                domainCopy.release();
            }
        }
    }

    private void feedDomains(Batch build, int[] offsets, int[] positions, int startPartition)
    {
        if (!shouldCollectDomains()) {
            return;
        }
        try {
            Block[] filterBlocks = loadFilterBlocks(build);
            PartitionShard[] shards = join.partitionShards;
            Page[] busyPages = null;
            for (int i = 0; i < join.partitionCount; i++) {
                if (!shouldCollectDomains()) {
                    return;
                }
                int partition = (startPartition + i) % join.partitionCount;
                int length = offsets[partition + 1] - offsets[partition];
                if (length > 0) {
                    Page partitionPage = sliceDomainPage(filterBlocks, positions, offsets[partition], length);
                    ListenableFuture<Void> grant = shards[partition].add(partitionPage, true);
                    if (grant == null) {
                        if (busyPages == null) {
                            busyPages = new Page[join.partitionCount];
                        }
                        busyPages[partition] = partitionPage;
                    }
                    else {
                        recordShardGrant(grant);
                    }
                }
            }
            if (busyPages != null) {
                for (int i = 0; i < join.partitionCount; i++) {
                    if (!shouldCollectDomains()) {
                        return;
                    }
                    int partition = (startPartition + i) % join.partitionCount;
                    Page partitionPage = busyPages[partition];
                    if (partitionPage != null) {
                        recordShardGrant(shards[partition].add(partitionPage, false));
                    }
                }
            }
            if (join.collector.orElseThrow().isComplete()) {
                join.releasePartitionShards();
            }
        }
        finally {
            if (domainCopy != null) {
                domainCopy.release();
            }
        }
    }

    private void recordShardGrant(ListenableFuture<Void> grant)
    {
        if (grant.isDone()) {
            return;
        }
        if (pendingShardGrants == null) {
            pendingShardGrants = new ArrayList<>();
        }
        pendingShardGrants.add(grant);
    }

    // False when another driver holds the partition's lock
    private boolean stageInto(int partition, Page rows, @Nullable long[] hashes, int hashOffset, boolean tryOnly)
    {
        StageResult result = join.staging[partition].stage(rows, hashes, hashOffset, this, tryOnly);
        if (result == StageResult.STAGED) {
            scratch.set(stagingScratch.retainedSizeInBytes());
            if (!staged) {
                staged = true;
                join.firstRowStaged();
            }
        }
        return result != StageResult.BUSY;
    }

    // Planning the copy grew the scratch past its charge
    boolean scratchGrew()
    {
        return stagingScratch.retainedSizeInBytes() > scratch.bytes();
    }

    void releaseStagingScratch()
    {
        stagingScratch.reset();
        scratch.release();
    }

    void awaitGrant(ListenableFuture<Void> grant)
    {
        // A partition discarded meanwhile, or an abandoned build, needs no grant
        context.await(whenAnyComplete(ImmutableList.of(grant, join.probes.getFreeFuture(), join.stopBuild)), MEMORY);
    }

    // Await any partition shard growth after returning the borrowed page, before adding
    // more values or completing staging.
    private void awaitShardGrowth()
    {
        if (pendingShardGrants == null || pendingShardGrants.isEmpty()) {
            return;
        }
        for (ListenableFuture<Void> grant : pendingShardGrants) {
            if (!grant.isDone() && !join.abandoned) {
                // stagingDone completes early only on abandonBuild
                context.await(whenAnyComplete(ImmutableList.of(grant, join.stagingDone)), MEMORY);
            }
        }
        pendingShardGrants.clear();
    }

    @Override
    public void finish()
    {
        awaitShardGrowth();
        releaseStagingScratch();
        if (spillingProducer) {
            if (join.leaveUnlessLastSpillingProducer()) {
                spillingProducer = false;
            }
            else {
                // Staged rows stay reclaimable through this driver until every finalizer can reclaim them
                context.await(whenAnyComplete(ImmutableList.of(join.finalizersStarted, join.stopBuild)), OPERATOR);
                leaveSpilling();
            }
        }
        join.producerFinished();
        finished = true;
    }

    private void leaveSpilling()
    {
        if (spillingProducer) {
            spillingProducer = false;
            join.spillingProducerLeft();
        }
    }

    @Override
    public void close()
    {
        try {
            if (!finished) {
                boolean probesFinished = join.stopBuild.isDone() && isJoinShortCircuitEnabled(context.session()) && !context.driverContext().isTerminatingOrDone();
                join.abandonBuild(probesFinished);
            }
        }
        finally {
            leaveSpilling();
            if (pendingShardGrants != null) {
                pendingShardGrants.clear();
            }
            stagingScratch.reset();
            if (memory != null) {
                memory.close();
            }
        }
    }

    // One partition's dynamic filter shard in a staged build, behind its own leaf lock so shard work
    // never runs under StagingPartition.lock or HashJoin.this and never blocks across a wait.
    // Lock nesting: PartitionShard.lock -> LocalDynamicFilterConsumer monitor (strictly leaf; collector
    // callbacks task::addDynamicFilter / task::updateDomains are deferred and run outside the lock,
    // and finish() runs completely outside the lock).
    static final class PartitionShard
    {
        private final JoinDomainCollector collector;
        private final ReentrantLock lock = new ReentrantLock();
        @GuardedBy("lock")
        private final Shard shard;
        @GuardedBy("lock")
        private boolean released;
        @GuardedBy("lock")
        private boolean finalizing;
        @GuardedBy("lock")
        private boolean closed;

        PartitionShard(JoinDomainCollector collector, Shard shard)
        {
            this.collector = requireNonNull(collector, "collector is null");
            this.shard = requireNonNull(shard, "shard is null");
        }

        // Returns null when tryOnly is true and another producer holds the lock
        @Nullable
        ListenableFuture<Void> add(Page page, boolean tryOnly)
        {
            if (tryOnly) {
                if (!lock.tryLock()) {
                    return null;
                }
            }
            else {
                lock.lock();
            }
            ListenableFuture<Void> grant;
            Map<DynamicFilterId, Domain> published;
            Throwable failure = null;
            try {
                if (closed || released || finalizing) {
                    grant = immediateVoidFuture();
                }
                else {
                    grant = shard.addPage(page);
                }
            }
            catch (Throwable e) {
                failure = e;
                throw e;
            }
            finally {
                published = shard.takeDeferredPublication();
                lock.unlock();
                if (failure != null && published != null) {
                    try {
                        collector.deliver(published);
                    }
                    catch (Throwable e) {
                        failure.addSuppressed(e);
                    }
                }
            }
            if (published != null) {
                collector.deliver(published);
            }
            return grant;
        }

        ListenableFuture<Void> takeInitialGrant()
        {
            lock.lock();
            try {
                if (closed || released || finalizing) {
                    return immediateVoidFuture();
                }
                return shard.takeInitialGrant();
            }
            finally {
                lock.unlock();
            }
        }

        void release()
        {
            lock.lock();
            try {
                if (closed || released || finalizing) {
                    return;
                }
                released = true;
                shard.release();
            }
            finally {
                lock.unlock();
            }
        }

        // Publishes this partition's domain outside the lock once all producers have finished.
        // The owning finalizer always follows with closeFromOwner().
        void finish()
        {
            lock.lock();
            try {
                if (closed || finalizing) {
                    return;
                }
                finalizing = true;
            }
            finally {
                lock.unlock();
            }
            shard.finish();
        }

        // Called from abandonBuild: skips a shard whose finalizer already took ownership to finish
        void close()
        {
            lock.lock();
            try {
                if (closed || finalizing) {
                    return;
                }
                closed = true;
                shard.close();
            }
            finally {
                lock.unlock();
            }
        }

        // Called by the owning finalizer after finish()
        void closeFromOwner()
        {
            lock.lock();
            try {
                if (closed) {
                    return;
                }
                closed = true;
                shard.close();
            }
            finally {
                lock.unlock();
            }
        }
    }
}
