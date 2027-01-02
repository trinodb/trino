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
import com.google.common.primitives.Ints;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.CollectedConstraint;
import io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilterBuilder;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.trino.operator.RuntimeConstraintRequest.bloomFilterConstraintId;
import static java.util.Objects.requireNonNull;

/// The Bloom filter of one task's build keys for a partitioned join, which the partitioner of the join's probe side applies
/// before it shuffles rows to the join's tasks (see [RuntimeConstraintRequest#bloomFilter]).
///
/// The task's build drivers share one [SplitBlockBloomFilterBuilder]. Each driver's [Collector] hashes the build keys of
/// its input pages as the system hash partitioner hashes the probe keys, and inserts the raw hashes: into the builder's
/// buffer while the build is small, and once the build outgrows it, through region buffers of its own, which the driver
/// flushes when its input finishes. Once every build driver finished, the task contributes the filter as its partition of
/// a [PartitionedBloomPayload]. A build that stops before every driver finished, holds too many rows for the filter to
/// help, or cannot get the memory of the filter, contributes a partition that passes every key instead. A join whose
/// request stops inside the task builds no filter.
///
/// The filter's memory is charged to the task, not to a driver, as every driver of the task inserts into it. The task
/// reserves the builder's buffer of the first hashes before the first insert, raises the charge to the whole slab before
/// an insert that overflows the buffer allocates the slab, and releases the charge as soon as the filter is contributed or
/// abandoned. A small build never holds the slab.
public final class BloomFilterBuildSource
{
    /// Identifies the source of a join's Bloom filter among the runtime constraint sources of the join's plan node.
    public static final String DISCRIMINATOR = "bloom";

    private final List<Type> keyTypes;
    private final int[] keyChannels;
    private final int partitionCount;
    private final int buildDriverCount;
    private final NullSafeHashCompiler hashCompiler;
    private final SplitBlockBloomFilterBuilder builder;
    private final long bufferRetainedBytes;
    private final long slabRetainedBytes;
    private final RuntimeConstraintWiringReport.Source source;

    @GuardedBy("this")
    private RuntimeConstraintWiringContext wiringContext;
    @GuardedBy("this")
    private LocalMemoryContext memoryContext;
    @GuardedBy("this")
    private int finishedDrivers;
    // the filter was contributed or abandoned, and its memory released
    @GuardedBy("this")
    private boolean done;
    // the bytes charged to the task for the filter: none, the buffer, or the slab
    @GuardedBy("this")
    private long reservedBytes;

    /// @param partitionCount the partition count of the join's stage, which the probe side's partitioner shuffles into
    /// @param maxSizeInBytes the budget of the filters of all partitions
    /// @param buildDriverCount the number of build drivers of the task
    public BloomFilterBuildSource(
            PlanNodeId planNodeId,
            List<Type> keyTypes,
            List<Integer> keyChannels,
            int partitionCount,
            long maxSizeInBytes,
            int buildDriverCount,
            NullSafeHashCompiler hashCompiler)
    {
        this.keyTypes = ImmutableList.copyOf(requireNonNull(keyTypes, "keyTypes is null"));
        this.keyChannels = Ints.toArray(requireNonNull(keyChannels, "keyChannels is null"));
        checkArgument(!this.keyTypes.isEmpty() && this.keyTypes.size() == this.keyChannels.length, "keyTypes and keyChannels must be non-empty and the same size");
        checkArgument(partitionCount > 0, "partitionCount must be positive");
        checkArgument(maxSizeInBytes >= 0, "maxSizeInBytes is negative");
        checkArgument(buildDriverCount > 0, "buildDriverCount must be positive");
        this.partitionCount = partitionCount;
        this.buildDriverCount = buildDriverCount;
        this.hashCompiler = requireNonNull(hashCompiler, "hashCompiler is null");
        int slabCapacity = SplitBlockBloomFilterBuilder.slabCapacity(maxSizeInBytes, partitionCount);
        this.builder = new SplitBlockBloomFilterBuilder(slabCapacity);
        this.bufferRetainedBytes = sizeOfLongArray(SplitBlockBloomFilterBuilder.bufferCapacity(slabCapacity));
        this.slabRetainedBytes = sizeOfLongArray(slabCapacity / Long.BYTES);
        this.source = new RuntimeConstraintWiringReport.Source(
                planNodeId,
                ImmutableList.of(new CollectedConstraint(bloomFilterConstraintId(planNodeId))),
                Optional.of(DISCRIMINATOR),
                OptionalLong.of(maxSizeInBytes + PartitionedBloomPayload.overheadBytes(partitionCount)));
    }

    /// Registers the filter's source once every pipeline of the task routed its requests, with the filter's budget and the
    /// bytes of the objects holding its partitions, so full slabs fit. Only a request that leaves the task can filter rows,
    /// so when the join's request stops inside the task, the source stays unregistered and the build collects no keys.
    public synchronized void completeWiring(RuntimeConstraintWiringContext context)
    {
        requireNonNull(context, "context is null");
        if (wiringContext != null || done) {
            return;
        }
        if (!context.isRequestedRemotely(getOnlyElement(source.constraintIds()))) {
            builder.abandon();
            done = true;
            return;
        }
        wiringContext = context;
        context.registerSource(source);
    }

    /// The collector of one build driver, whose hashes and insert buffers are charged to the driver's build operator.
    public synchronized Collector createCollector(OperatorContext operatorContext)
    {
        // a filter abandoned before its first collector holds no memory, and nothing would close a context opened now
        if (!done && memoryContext == null) {
            // every build driver of the task inserts into the filter, so it is charged to the task rather than to the first driver
            memoryContext = operatorContext.getDriverContext().getPipelineContext().getTaskContext().aggregateUserMemoryContext().newLocalMemoryContext(BloomFilterBuildSource.class.getSimpleName());
        }
        return new Collector(operatorContext.newLocalUserMemoryContext(BloomFilterBuildSource.class.getSimpleName()));
    }

    /// The task created `collectorCount` collectors. Fewer than one per build driver means the task stopped before its
    /// build completed.
    public void noMoreCollectors(int collectorCount)
    {
        if (collectorCount < buildDriverCount) {
            abandon();
        }
    }

    /// Stops building and contributes a partition that passes every key, unless the filter was already contributed. A
    /// build abandons its filter when it stops before all its drivers finished, such as when its probe finished first, or
    /// when the query cannot hold the builder's buffer, the slab, or a driver's hashes and insert buffers: the filter is
    /// optional, so the query gives it up rather than failing for its memory.
    public void abandon()
    {
        PartitionedBloomPayload payload;
        synchronized (this) {
            if (done) {
                return;
            }
            builder.abandon();
            payload = finishLocked();
        }
        contribute(payload);
    }

    @GuardedBy("this")
    @Nullable
    private PartitionedBloomPayload finishLocked()
    {
        done = true;
        if (memoryContext != null) {
            memoryContext.close();
        }
        if (wiringContext == null) {
            // the source was never registered, so nothing waits for its contribution
            return null;
        }
        return PartitionedBloomPayload.ofPartition(partitionCount, keyTypes, wiringContext.taskId().partitionId(), builder.build());
    }

    private void driverFinished()
    {
        PartitionedBloomPayload payload;
        // Every driver inserts and flushes its buffers before it reaches this lock, so the lock orders all inserts before the
        // build by the last driver: the release of the monitor by each finishing driver happens-before its acquisition by
        // the next one.
        synchronized (this) {
            finishedDrivers++;
            if (done || finishedDrivers < buildDriverCount) {
                return;
            }
            payload = finishLocked();
        }
        contribute(payload);
    }

    /// Raises the task's charge for the filter to `bytes` before the builder allocates them, or abandons the filter when
    /// the task cannot take the charge, so refused memory is never allocated. Returns whether the collector may insert.
    private boolean reserve(long bytes)
    {
        synchronized (this) {
            if (done) {
                return false;
            }
            if (reservedBytes >= bytes) {
                return true;
            }
            if (memoryContext.trySetBytes(bytes)) {
                reservedBytes = bytes;
                return true;
            }
        }
        abandon();
        return false;
    }

    /// A builder that abandoned its filter, because the build has too many rows for it, holds no memory, so this releases
    /// the charge at once, and the partition passes every key without waiting for the other drivers.
    private void releaseAbandonedFilter()
    {
        if (!builder.isAbandoned()) {
            return;
        }
        PartitionedBloomPayload payload;
        synchronized (this) {
            if (done) {
                return;
            }
            payload = finishLocked();
        }
        contribute(payload);
    }

    private void contribute(PartitionedBloomPayload payload)
    {
        if (payload == null) {
            return;
        }
        RuntimeConstraintWiringContext context;
        synchronized (this) {
            context = wiringContext;
        }
        context.addContribution(source, payload);
    }

    /// The build keys of one driver.
    public final class Collector
    {
        private final InterpretedHashGenerator hashGenerator = InterpretedHashGenerator.createChannelsHashGenerator(keyTypes, keyChannels, hashCompiler);
        // the hashes of the largest page and the inserter's buffers
        private final LocalMemoryContext driverMemoryContext;
        private long[] hashes = new long[0];
        private boolean bufferReserved;
        // created with the slab's reservation once the builder refuses to buffer the driver's hashes, and dropped with its
        // buffered hashes once the filter is abandoned
        @Nullable
        private SplitBlockBloomFilterBuilder.Inserter inserter;
        private boolean finished;

        private Collector(LocalMemoryContext driverMemoryContext)
        {
            this.driverMemoryContext = requireNonNull(driverMemoryContext, "driverMemoryContext is null");
        }

        public void addInput(Page page)
        {
            // an empty page inserts no key, so it reserves no memory of the filter
            if (finished || page.getPositionCount() == 0) {
                return;
            }
            if (builder.isAbandoned()) {
                dropFilterMemory();
                return;
            }
            if (!bufferReserved) {
                if (!reserve(bufferRetainedBytes)) {
                    return;
                }
                bufferReserved = true;
            }
            int positionCount = page.getPositionCount();
            if (hashes.length < positionCount) {
                hashes = new long[positionCount];
                if (!tryUpdateMemory()) {
                    return;
                }
            }
            hashGenerator.hash(page, 0, positionCount, hashes);
            int count = removeNullKeys(page, hashes, positionCount);
            // once the driver inserts into the slab, a page costs only this check
            if (inserter == null) {
                // while the builder has no slab, the hashes go to its buffer, with no region buffers of this driver
                if (builder.tryBuffer(hashes, count)) {
                    releaseAbandonedFilter();
                    return;
                }
                // the hashes overflow the builder's buffer, or another driver's hashes already did, so the task takes the
                // charge of the whole slab before the builder allocates it
                if (!reserve(slabRetainedBytes)) {
                    dropFilterMemory();
                    return;
                }
                inserter = builder.newInserter();
                if (!tryUpdateMemory()) {
                    return;
                }
            }
            inserter.insert(hashes, count);
            if (builder.isAbandoned()) {
                dropFilterMemory();
                releaseAbandonedFilter();
            }
        }

        /// All input of the driver arrived. A driver may finish more than once.
        public void finish()
        {
            if (finished) {
                return;
            }
            finished = true;
            if (inserter != null) {
                // The flush sets the bits of the buffered hashes before the driver reaches the barrier of driverFinished.
                // Each region's lock keeps the drivers that flush into one region from losing each other's bits, and the
                // barrier orders every driver's flushes before the build by the last driver.
                inserter.flush();
                inserter = null;
            }
            hashes = null;
            driverMemoryContext.close();
            driverFinished();
        }

        /// The driver closed. A driver that did not finish its input leaves the filter incomplete, so the task abandons it,
        /// and its buffered hashes are dropped unflushed.
        public void close()
        {
            if (finished) {
                return;
            }
            finished = true;
            inserter = null;
            hashes = null;
            driverMemoryContext.close();
            abandon();
        }

        /// Charges the driver for its hashes and the inserter's buffers, or gives up the filter when the query cannot hold
        /// them, as when it cannot hold the slab. Returns whether the driver may insert.
        private boolean tryUpdateMemory()
        {
            if (driverMemoryContext.trySetBytes(retainedBytes())) {
                return true;
            }
            abandon();
            dropFilterMemory();
            return false;
        }

        // the driver holds nothing of the abandoned filter, and later pages return at the abandoned builder
        private void dropFilterMemory()
        {
            inserter = null;
            hashes = new long[0];
            driverMemoryContext.setBytes(0);
        }

        private long retainedBytes()
        {
            long bytes = sizeOf(hashes);
            if (inserter != null) {
                bytes += inserter.getRetainedSizeInBytes();
            }
            return bytes;
        }

        /// A row with a null key never matches, so its hash is dropped. Returns the number of hashes kept.
        private int removeNullKeys(Page page, long[] hashes, int positionCount)
        {
            boolean mayHaveNull = false;
            for (int channel : keyChannels) {
                mayHaveNull |= page.getBlock(channel).mayHaveNull();
            }
            if (!mayHaveNull) {
                return positionCount;
            }
            int count = 0;
            for (int position = 0; position < positionCount; position++) {
                if (!isNullKey(page, position)) {
                    hashes[count] = hashes[position];
                    count++;
                }
            }
            return count;
        }

        private boolean isNullKey(Page page, int position)
        {
            for (int channel : keyChannels) {
                Block block = page.getBlock(channel);
                if (block.isNull(position)) {
                    return true;
                }
            }
            return false;
        }
    }
}
