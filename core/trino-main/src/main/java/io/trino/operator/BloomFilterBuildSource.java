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
import io.trino.execution.TaskId;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.DistributedCompletionPolicy;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.CollectedConstraint;
import io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilterBuilder;

import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.operator.RuntimeConstraintRequest.bloomFilterConstraintId;
import static java.util.Objects.requireNonNull;

/// The Bloom filter of one task's build keys for a partitioned join, which the partitioner of the join's probe side applies
/// before it shuffles rows to the join's tasks (see [RuntimeConstraintRequest#bloomFilter]).
///
/// The task's build drivers share one [SplitBlockBloomFilterBuilder]. Each driver's [Collector] hashes the build keys of
/// its input pages as the system hash partitioner hashes the probe keys, and inserts the raw hashes. Once every build
/// driver finished, the task contributes the filter as its partition of a [PartitionedBloomPayload]. A build that stops
/// before every driver finished, or holds too many rows for the filter to help, contributes a partition that passes every
/// key instead.
///
/// The filter's memory is charged to the task, not to a driver, as every driver of the task inserts into it. The charge
/// is released as soon as the filter is contributed or abandoned.
public final class BloomFilterBuildSource
{
    /// Tells the Bloom filter source of a join apart from the join's own source.
    public static final String DISCRIMINATOR = "bloom";

    private final PlanNodeId planNodeId;
    private final List<Type> keyTypes;
    private final int[] keyChannels;
    private final int partitionCount;
    private final long maxSizeInBytes;
    private final int buildDriverCount;
    private final NullSafeHashCompiler hashCompiler;
    private final SplitBlockBloomFilterBuilder builder;

    @GuardedBy("this")
    private RuntimeConstraintWiringContext wiringContext;
    @GuardedBy("this")
    private TaskId taskId;
    @GuardedBy("this")
    private LocalMemoryContext memoryContext;
    @GuardedBy("this")
    private int finishedDrivers;
    // the filter was contributed or abandoned, and its memory released
    @GuardedBy("this")
    private boolean done;
    // the bytes charged to the task, written under the lock and read by drivers on every page without it
    private volatile long reservedBytes;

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
        this.planNodeId = requireNonNull(planNodeId, "planNodeId is null");
        this.keyTypes = ImmutableList.copyOf(requireNonNull(keyTypes, "keyTypes is null"));
        this.keyChannels = Ints.toArray(requireNonNull(keyChannels, "keyChannels is null"));
        checkArgument(!this.keyTypes.isEmpty() && this.keyTypes.size() == this.keyChannels.length, "keyTypes and keyChannels must be non-empty and the same size");
        checkArgument(partitionCount > 0, "partitionCount must be positive");
        checkArgument(maxSizeInBytes >= 0, "maxSizeInBytes is negative");
        checkArgument(buildDriverCount > 0, "buildDriverCount must be positive");
        this.partitionCount = partitionCount;
        this.maxSizeInBytes = maxSizeInBytes;
        this.buildDriverCount = buildDriverCount;
        this.hashCompiler = requireNonNull(hashCompiler, "hashCompiler is null");
        this.builder = new SplitBlockBloomFilterBuilder(SplitBlockBloomFilterBuilder.slabCapacity(maxSizeInBytes, partitionCount));
    }

    /// Registers the filter's source beside the join's own, with the filter's budget and the bytes of the objects holding
    /// its partitions, so full slabs fit.
    public synchronized void completeWiring(RuntimeConstraintWiringContext context)
    {
        requireNonNull(context, "context is null");
        if (wiringContext != null) {
            return;
        }
        wiringContext = context;
        context.taskId().ifPresent(id -> taskId = id);
        context.registerSource(new RuntimeConstraintWiringReport.Source(
                planNodeId,
                ImmutableList.of(new CollectedConstraint(bloomFilterConstraintId(planNodeId), 0)),
                keyTypes,
                DistributedCompletionPolicy.UNION_ALL_PARTITIONS,
                false,
                false,
                Optional.of(DISCRIMINATOR),
                OptionalLong.of(maxSizeInBytes + PartitionedBloomPayload.overheadBytes(partitionCount))));
    }

    public synchronized Collector createCollector(DriverContext driverContext)
    {
        // a filter abandoned before its first collector holds no memory, and nothing would close a context opened now
        if (!done && memoryContext == null) {
            // every build driver of the task inserts into the filter, so it is charged to the task rather than to the first driver
            memoryContext = driverContext.getPipelineContext().getTaskContext().aggregateUserMemoryContext().newLocalMemoryContext(BloomFilterBuildSource.class.getSimpleName());
        }
        if (taskId == null) {
            taskId = driverContext.getTaskId();
        }
        return new Collector();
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
    /// build abandons its filter when it stops before all its drivers finished, such as when its probe finished first.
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
    private PartitionedBloomPayload finishLocked()
    {
        done = true;
        if (memoryContext != null) {
            memoryContext.close();
        }
        if (wiringContext == null || taskId == null) {
            // the source was never registered, so nothing waits for its contribution
            return null;
        }
        return builder.build(taskId.partitionId(), partitionCount, keyTypes);
    }

    private void driverFinished()
    {
        PartitionedBloomPayload payload;
        // Every driver inserts before it reaches this lock, so the lock orders all inserts before the build by the last
        // driver: the release of the monitor by each finishing driver happens-before its acquisition by the next one.
        synchronized (this) {
            finishedDrivers++;
            if (done || finishedDrivers < buildDriverCount) {
                return;
            }
            payload = finishLocked();
        }
        contribute(payload);
    }

    /// Charges the task for the filter's current slab. A builder that abandoned its filter holds no slab, so this releases
    /// the charge at once, and the partition passes every key without waiting for the other drivers.
    private void updateMemoryReservation()
    {
        // The charge changes at most twice, when the slab is allocated and when it is dropped, so the drivers of the task
        // do not contend on the lock for every page. A stale read only takes the lock.
        if (!builder.isAbandoned() && builder.getRetainedSizeInBytes() == reservedBytes) {
            return;
        }
        PartitionedBloomPayload payload;
        synchronized (this) {
            if (done) {
                return;
            }
            if (!builder.isAbandoned()) {
                // the slab only grows from none to its capacity, so a read under the lock never lowers the charge below it
                long bytes = builder.getRetainedSizeInBytes();
                // the fast path trusts the charge only once the task took it, so a charge that fails is retried
                memoryContext.setBytes(bytes);
                reservedBytes = bytes;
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
        context.addContribution(planNodeId, Optional.of(DISCRIMINATOR), payload);
    }

    /// The build keys of one driver.
    public final class Collector
    {
        private final InterpretedHashGenerator hashGenerator = InterpretedHashGenerator.createChannelsHashGenerator(keyTypes, keyChannels, hashCompiler);
        private long[] hashes = new long[0];
        private boolean finished;

        private Collector() {}

        public void addInput(Page page)
        {
            if (finished || builder.isAbandoned()) {
                return;
            }
            int positionCount = page.getPositionCount();
            if (hashes.length < positionCount) {
                hashes = new long[positionCount];
            }
            hashGenerator.hash(page, 0, positionCount, hashes);
            builder.insert(hashes, removeNullKeys(page, hashes, positionCount));
            updateMemoryReservation();
        }

        /// All input of the driver arrived. A driver may finish more than once.
        public void finish()
        {
            if (finished) {
                return;
            }
            finished = true;
            hashes = null;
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
