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
import io.trino.memory.context.AggregatedMemoryContext;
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
import java.util.OptionalInt;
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
/// its input pages as the system hash partitioner hashes the probe keys, and inserts the raw hashes. Once every build
/// driver finished, the task contributes the filter as its partition of a [PartitionedBloomPayload]. A build that stops
/// before every driver finished, holds too many rows for the filter to help, or cannot get the memory of the filter,
/// contributes a partition that passes every key instead. A join whose request stops inside the task builds no filter.
///
/// The filter's memory is charged to the task, not to a driver, as every driver of the task inserts into it. The task
/// reserves the whole slab before the first insert allocates it, and releases the charge as soon as the filter is
/// contributed or abandoned.
public final class BloomFilterBuildSource
{
    /// Identifies the source of a join's Bloom filter among the runtime constraint sources of the join's plan node.
    public static final String DISCRIMINATOR = "bloom";

    private final List<Type> keyTypes;
    private final int[] keyChannels;
    private final int partitionCount;
    private final NullSafeHashCompiler hashCompiler;
    private final SplitBlockBloomFilterBuilder builder;
    private final long slabRetainedBytes;
    private final RuntimeConstraintWiringReport.Source source;

    @GuardedBy("this")
    private RuntimeConstraintWiringContext wiringContext;
    @GuardedBy("this")
    private LocalMemoryContext memoryContext;
    // absent until the build creates its last driver, unless the plan fixes the number of drivers
    @GuardedBy("this")
    private OptionalInt buildDriverCount;
    @GuardedBy("this")
    private int finishedDrivers;
    // the filter was contributed or abandoned, and its memory released
    @GuardedBy("this")
    private boolean done;
    @GuardedBy("this")
    private boolean slabReserved;
    // the bytes charged to the task, written under the lock and read by drivers without it
    private volatile long reservedBytes;

    /// @param partitionCount the partition count of the join's stage, which the probe side's partitioner shuffles into
    /// @param maxSizeInBytes the budget of the filters of all partitions
    /// @param buildDriverCount the number of build drivers of the task, or empty when only [#noMoreCollectors] tells it
    public BloomFilterBuildSource(
            PlanNodeId planNodeId,
            List<Type> keyTypes,
            List<Integer> keyChannels,
            int partitionCount,
            long maxSizeInBytes,
            OptionalInt buildDriverCount,
            NullSafeHashCompiler hashCompiler)
    {
        this.keyTypes = ImmutableList.copyOf(requireNonNull(keyTypes, "keyTypes is null"));
        this.keyChannels = Ints.toArray(requireNonNull(keyChannels, "keyChannels is null"));
        checkArgument(!this.keyTypes.isEmpty() && this.keyTypes.size() == this.keyChannels.length, "keyTypes and keyChannels must be non-empty and the same size");
        checkArgument(partitionCount > 0, "partitionCount must be positive");
        checkArgument(maxSizeInBytes >= 0, "maxSizeInBytes is negative");
        this.partitionCount = partitionCount;
        this.buildDriverCount = requireNonNull(buildDriverCount, "buildDriverCount is null");
        checkArgument(buildDriverCount.orElse(1) > 0, "buildDriverCount must be positive");
        this.hashCompiler = requireNonNull(hashCompiler, "hashCompiler is null");
        int slabCapacity = SplitBlockBloomFilterBuilder.slabCapacity(maxSizeInBytes, partitionCount);
        this.builder = new SplitBlockBloomFilterBuilder(slabCapacity);
        this.slabRetainedBytes = sizeOfLongArray(slabCapacity / Long.BYTES);
        this.source = new RuntimeConstraintWiringReport.Source(
                planNodeId,
                ImmutableList.of(new CollectedConstraint(bloomFilterConstraintId(planNodeId))),
                Optional.of(DISCRIMINATOR),
                OptionalLong.of(maxSizeInBytes + PartitionedBloomPayload.overheadBytes(partitionCount)));
    }

    /// Once the task is wired, registers the filter's source, with the filter's budget and the bytes of the objects
    /// holding its partitions, so full slabs fit. Only a request that leaves the task can filter rows, so when the join's
    /// request stops inside the task, the source stays unregistered and the build collects no keys.
    public void completeWiring(RuntimeConstraintWiringContext context)
    {
        requireNonNull(context, "context is null");
        context.whenWired(() -> wired(context));
    }

    private synchronized void wired(RuntimeConstraintWiringContext context)
    {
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

    /// The collector of one build driver, whose hashes are charged to the driver's build operator.
    public Collector createCollector(OperatorContext operatorContext)
    {
        return createCollector(
                operatorContext.getDriverContext().getPipelineContext().getTaskContext().aggregateUserMemoryContext(),
                operatorContext.newLocalUserMemoryContext(BloomFilterBuildSource.class.getSimpleName()));
    }

    /// The collector of one build driver.
    ///
    /// @param taskMemory the memory of the task, as every build driver of the task inserts into the filter
    /// @param hashesMemory the memory of the driver, which the collector closes
    public synchronized Collector createCollector(AggregatedMemoryContext taskMemory, LocalMemoryContext hashesMemory)
    {
        // a filter abandoned before its first collector holds no memory, and nothing would close a context opened now
        if (!done && memoryContext == null) {
            memoryContext = taskMemory.newLocalMemoryContext(BloomFilterBuildSource.class.getSimpleName());
        }
        return new Collector(hashesMemory);
    }

    /// The task created `collectorCount` collectors. Fewer than one per build driver means the task stopped before its
    /// build completed. When the number of drivers was not known, these are all of them, so the caller abandons the filter
    /// instead when the task stopped early.
    public void noMoreCollectors(int collectorCount)
    {
        PartitionedBloomPayload payload;
        synchronized (this) {
            if (done) {
                return;
            }
            if (buildDriverCount.isPresent()) {
                if (collectorCount < buildDriverCount.orElseThrow()) {
                    builder.abandon();
                }
                else {
                    return;
                }
            }
            else {
                buildDriverCount = OptionalInt.of(collectorCount);
                if (finishedDrivers < collectorCount) {
                    return;
                }
            }
            payload = finishLocked();
        }
        contribute(payload);
    }

    /// Stops building and contributes a partition that passes every key, unless the filter was already contributed. A
    /// build abandons its filter when it stops before all its drivers finished, such as when its probe finished first, or
    /// when the query needs the filter's memory. Returns the bytes this releases.
    public long abandon()
    {
        long releasedBytes;
        PartitionedBloomPayload payload;
        synchronized (this) {
            if (done) {
                return 0;
            }
            builder.abandon();
            releasedBytes = reservedBytes;
            payload = finishLocked();
        }
        contribute(payload);
        return releasedBytes;
    }

    /// The bytes charged to the task, which abandoning the filter releases.
    public long reservedBytes()
    {
        return reservedBytes;
    }

    @GuardedBy("this")
    @Nullable
    private PartitionedBloomPayload finishLocked()
    {
        done = true;
        if (memoryContext != null) {
            memoryContext.close();
            reservedBytes = 0;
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
        // Every driver inserts before it reaches this lock, so the lock orders all inserts before the build by the last
        // driver: the release of the monitor by each finishing driver happens-before its acquisition by the next one.
        synchronized (this) {
            finishedDrivers++;
            if (done || buildDriverCount.isEmpty() || finishedDrivers < buildDriverCount.orElseThrow()) {
                return;
            }
            payload = finishLocked();
        }
        contribute(payload);
    }

    /// Charges the task for the whole slab before the first insert allocates it, or abandons the filter when the task
    /// cannot take the charge, so a refused slab is never allocated. Returns whether the collector may insert.
    private boolean reserveSlab()
    {
        PartitionedBloomPayload payload;
        synchronized (this) {
            if (done) {
                return false;
            }
            if (slabReserved) {
                return true;
            }
            // set before the charge, so a query that the charge fills can already reclaim it
            reservedBytes = slabRetainedBytes;
            if (memoryContext.trySetBytes(slabRetainedBytes)) {
                slabReserved = true;
                return true;
            }
            // the filter is optional, so the query gives it up rather than failing for its memory
            builder.abandon();
            payload = finishLocked();
        }
        contribute(payload);
        return false;
    }

    /// A builder that abandoned its filter, because the build has too many rows for it, holds no slab, so this releases
    /// the charge at once, and the partition passes every key without waiting for the other drivers.
    private void releaseAbandonedSlab()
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
        private final LocalMemoryContext hashesMemoryContext;
        private long[] hashes = new long[0];
        private boolean slabReserved;
        private boolean finished;

        private Collector(LocalMemoryContext hashesMemoryContext)
        {
            this.hashesMemoryContext = requireNonNull(hashesMemoryContext, "hashesMemoryContext is null");
        }

        /// Whether the filter still takes keys, so a driver need not load them otherwise.
        public boolean isCollecting()
        {
            return !finished && !builder.isAbandoned();
        }

        public void addInput(Page page)
        {
            // an empty page inserts no key, so it reserves no slab
            if (!isCollecting() || page.getPositionCount() == 0) {
                return;
            }
            if (!slabReserved) {
                if (!reserveSlab()) {
                    return;
                }
                slabReserved = true;
            }
            int positionCount = page.getPositionCount();
            if (hashes.length < positionCount) {
                hashes = new long[positionCount];
                hashesMemoryContext.setBytes(sizeOf(hashes));
            }
            hashGenerator.hash(page, 0, positionCount, hashes);
            builder.insert(hashes, removeNullKeys(page, hashes, positionCount));
            releaseAbandonedSlab();
        }

        /// All input of the driver arrived. A driver may finish more than once.
        public void finish()
        {
            if (finished) {
                return;
            }
            finished = true;
            hashes = null;
            hashesMemoryContext.close();
            driverFinished();
        }

        /// The driver closed. A driver that did not finish its input leaves the filter incomplete, so the task abandons it.
        public void close()
        {
            if (finished) {
                return;
            }
            finished = true;
            hashes = null;
            hashesMemoryContext.close();
            abandon();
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
