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
package io.trino.operator.output;

import com.google.common.collect.ImmutableList;
import com.google.common.primitives.Ints;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.operator.BucketPartitionFunction;
import io.trino.operator.InterpretedHashGenerator;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.PartitionFunction;
import io.trino.operator.RuntimeConstraintRequest;
import io.trino.operator.RuntimeConstraintWiringContext;
import io.trino.spi.Page;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.type.Type;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshot;
import io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilter;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.Futures.nonCancellationPropagating;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.trino.SystemSessionProperties.getBloomDynamicFilteringWaitTimeout;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/// The Bloom filter a partitioned output applies to the rows it shuffles to the tasks of a partitioned join, shared by
/// every operator of the output's factory in one task.
///
/// A join requests the filter of its build keys for the producers of its probe side (see
/// [RuntimeConstraintRequest#bloomFilter]). The request reaches the output at wiring, which can be after rows started
/// flowing. The output binds it only when every row goes to exactly one partition by the hash of its columns: it never
/// binds a partitioning that replicates rows, has constant arguments, or rebalances skewed partitions. Each partition's
/// filter holds the build keys of the join task that reads the partition, so a row is tested only against the filter of
/// the partition it goes to.
///
/// The filter tests the raw row hash the system hash partitioning computes. When the partitioning hashes exactly the
/// filter's key columns, the output reuses the hash it computes to pick each row's partition; otherwise it hashes the key
/// columns once more. The filter is installed once its snapshot arrives. Anything but a final Bloom filter of the
/// output's partition count and key types installs a filter that passes every row, so the filter only ever fails open.
///
/// While no filter is active, the output's operators partition rows exactly as an output without a Bloom request does.
/// The filter is active while the task's window for it can still open or is open, and while an installed filter still
/// tests a partition. It is not active before a request reaches the output, when the output could not bind it, when the
/// constraint resolved to something that passes every row, while the filter is late after the window ended, or once
/// every partition stopped testing.
public final class PartitionedOutputBloomFilter
{
    enum State
    {
        /// A request reached the output, which could not bind it.
        UNBOUND,
        /// Bound, and the filter has not arrived.
        PENDING,
        /// The filter is installed.
        APPLIED,
        /// The constraint was disabled or closed, so every row passes.
        DISABLED,
        /// The snapshot does not fit the output, so every row passes.
        MISMATCHED,
    }

    private final List<Type> sourceTypes;
    private final PartitionFunction partitionFunction;
    private final List<Integer> partitionChannels;
    private final boolean partitionsByHash;
    private final NullSafeHashCompiler hashCompiler;
    // completes when the bound filter's snapshot arrives, so every operator waiting for it wakes
    private final SettableFuture<Void> resolved = SettableFuture.create();

    @GuardedBy("this")
    private RuntimeConstraintRequest request;
    // written once at binding, then read by drivers without the lock
    private volatile Binding binding;
    // null until a request reaches the output; read by drivers on every page, so without the lock
    private volatile State state;
    // the task's window for the filter, started at most once under the lock, then read by drivers without it
    private volatile BloomWait wait;
    @GuardedBy("this")
    private int openOperators;
    @GuardedBy("this")
    private boolean noMoreOperators;
    // the installed filter; null until resolved, and while every row passes
    private volatile AppliedBloomFilter filter;
    private volatile long filterBytes;
    // whether operators take the Bloom filter path, which follows the binding, the window, and the installed filter, and
    // which every change to them updates under the lock
    private volatile boolean active;

    public PartitionedOutputBloomFilter(
            List<Type> sourceTypes,
            PartitionFunction partitionFunction,
            List<Integer> partitionChannels,
            List<Optional<NullableValue>> partitionConstants,
            boolean replicatesAnyRow,
            OptionalInt nullChannel,
            boolean rebalancesSkewedPartitions,
            NullSafeHashCompiler hashCompiler)
    {
        this.sourceTypes = ImmutableList.copyOf(requireNonNull(sourceTypes, "sourceTypes is null"));
        this.partitionFunction = requireNonNull(partitionFunction, "partitionFunction is null");
        this.partitionChannels = ImmutableList.copyOf(requireNonNull(partitionChannels, "partitionChannels is null"));
        // a replicated row must reach every partition, and a constant or rebalanced partition does not follow the join's
        this.partitionsByHash = !replicatesAnyRow &&
                nullChannel.isEmpty() &&
                !rebalancesSkewedPartitions &&
                partitionConstants.stream().noneMatch(Optional::isPresent) &&
                partitionChannels.stream().allMatch(channel -> channel >= 0);
        this.hashCompiler = requireNonNull(hashCompiler, "hashCompiler is null");
    }

    /// Binds a producer output request, and subscribes to its filter. Returns whether the output consumes the request.
    public boolean bind(RuntimeConstraintRequest request, RuntimeConstraintWiringContext context)
    {
        requireNonNull(request, "request is null");
        requireNonNull(context, "context is null");
        boolean bindable = partitionsByHash && request.channelsMatch(channel -> channel < sourceTypes.size());
        synchronized (this) {
            if (request.equals(this.request)) {
                return true;
            }
            // an output applies the filter of one join; the join its partitioning serves
            if (!bindable || this.request != null) {
                if (state == null) {
                    state = State.UNBOUND;
                }
                return false;
            }
            this.request = request;
            List<Integer> keyChannels = request.channels();
            List<Type> keyTypes = keyChannels.stream().map(sourceTypes::get).collect(toImmutableList());
            // The raw hash of the system hash partitioning is the hash the build inserts only when it hashes the same columns
            // in the same order; its key types are then the partitioning's argument types, which are the columns' types.
            boolean reusesPartitionHashes = partitionFunction instanceof BucketPartitionFunction bucketFunction &&
                    bucketFunction.hasRawHashes() &&
                    partitionChannels.equals(keyChannels);
            int[] keyChannelArray = Ints.toArray(keyChannels);
            binding = new Binding(
                    keyChannelArray,
                    keyTypes,
                    reusesPartitionHashes ? null : InterpretedHashGenerator.createChannelsHashGenerator(keyTypes, keyChannelArray, hashCompiler),
                    (long) getBloomDynamicFilteringWaitTimeout(context.session()).getValue(NANOSECONDS));
            state = State.PENDING;
            updateActiveLocked();
        }
        CompletableFuture<RuntimeConstraintSnapshot> snapshot = context.subscribe(request);
        snapshot.whenComplete(this::install);
        return true;
    }

    private void install(RuntimeConstraintSnapshot snapshot, Throwable failure)
    {
        Binding binding = this.binding;
        if (failure != null || !snapshot.state().hasPayload()) {
            state = State.DISABLED;
        }
        else if (snapshot.payload().orElseThrow() instanceof PartitionedBloomPayload payload &&
                payload.partitionCount() == partitionFunction.partitionCount() &&
                payload.keyTypes().equals(binding.keyTypes())) {
            filterBytes = payload.partitions().stream()
                    .mapToLong(partition -> partition.filter().map(SplitBlockBloomFilter::slabSizeInBytes).orElse(0))
                    .sum();
            filter = new AppliedBloomFilter(payload, this::updateActive);
            state = State.APPLIED;
        }
        else {
            state = State.MISMATCHED;
        }
        resolved.set(null);
        updateActive();
    }

    /// Whether the output's operators take the Bloom filter path: wait in the window, or test rows against the filter.
    /// Operators read it once per page, and it is false whenever every row would pass anyway.
    boolean isActive()
    {
        return active;
    }

    private synchronized void updateActive()
    {
        updateActiveLocked();
    }

    // Every change to the binding, the window or the filter happens before the update that follows it, so the last update
    // sees them all.
    @GuardedBy("this")
    private void updateActiveLocked()
    {
        active = computeActive();
    }

    @GuardedBy("this")
    private boolean computeActive()
    {
        if (binding == null) {
            return false;
        }
        AppliedBloomFilter filter = this.filter;
        if (filter != null) {
            return !filter.isDetached();
        }
        if (resolved.isDone()) {
            return false;
        }
        // the first page starts the window, and a filter that arrives after it ended installs and activates the output again
        return wait == null || !wait.future().isDone();
    }

    /// The bound filter's key columns and hashing, or null when the output did not bind a filter.
    @Nullable
    Binding binding()
    {
        return binding;
    }

    /// The task's window for the filter while it is open, or null when the output did not bind a filter, the filter
    /// arrived, or the window ended. The first input page after binding starts the window, and every operator of the task
    /// shares it, so the task waits for the filter at most once however many operators, such as one per split, it runs.
    @Nullable
    BloomWait openWait(ScheduledExecutorService executor)
    {
        Binding binding = this.binding;
        if (binding == null || resolved.isDone()) {
            return null;
        }
        BloomWait wait = this.wait;
        if (wait == null) {
            synchronized (this) {
                if (this.wait == null) {
                    this.wait = new BloomWait(nonCancellationPropagating(resolved), executor, binding.waitTimeoutNanos());
                    // a window that ends without the filter leaves the output inactive until the filter arrives
                    this.wait.future().addListener(this::updateActive, directExecutor());
                }
                wait = this.wait;
            }
        }
        return wait.future().isDone() ? null : wait;
    }

    /// The part of a new driver that blocks while it waits for the filter.
    public DriverBloomFilter createDriverFilter()
    {
        return new DriverBloomFilter(this);
    }

    /// Adds what the filter did for one driver to the metrics of the output's operator, unless no request reached the output.
    Metrics addMetrics(Metrics metrics, BloomFilterStats stats)
    {
        // read the state once: a request can reach the output while its drivers run
        State state = this.state;
        if (state == null) {
            return metrics;
        }
        return metrics.mergeWith(stats.getMetrics(state, filterBytes));
    }

    synchronized void operatorCreated()
    {
        openOperators++;
    }

    /// Releases the window's timer once every operator closed and no more will be created, as none can wait any longer.
    void operatorClosed()
    {
        synchronized (this) {
            openOperators--;
        }
        cancelUnusedWait();
    }

    public void noMoreOperators()
    {
        synchronized (this) {
            noMoreOperators = true;
        }
        cancelUnusedWait();
    }

    private void cancelUnusedWait()
    {
        BloomWait unused;
        synchronized (this) {
            unused = noMoreOperators && openOperators == 0 ? wait : null;
        }
        if (unused != null) {
            unused.cancel();
        }
    }

    /// The installed filter, or null before it arrives or when every row passes.
    @Nullable
    AppliedBloomFilter filter()
    {
        return filter;
    }

    /// The bound filter's key columns, and the hashing of the columns when the partitioning's hash is not the filter's.
    static final class Binding
    {
        private final int[] keyChannels;
        private final List<Type> keyTypes;
        @Nullable
        private final InterpretedHashGenerator keyHashGenerator;
        private final long waitTimeoutNanos;

        Binding(int[] keyChannels, List<Type> keyTypes, @Nullable InterpretedHashGenerator keyHashGenerator, long waitTimeoutNanos)
        {
            this.keyChannels = requireNonNull(keyChannels, "keyChannels is null");
            this.keyTypes = ImmutableList.copyOf(requireNonNull(keyTypes, "keyTypes is null"));
            this.keyHashGenerator = keyHashGenerator;
            this.waitTimeoutNanos = waitTimeoutNanos;
        }

        int keyChannelCount()
        {
            return keyChannels.length;
        }

        int keyChannel(int index)
        {
            return keyChannels[index];
        }

        List<Type> keyTypes()
        {
            return keyTypes;
        }

        /// How long the output holds its input back for the filter, from its first input page after binding.
        long waitTimeoutNanos()
        {
            return waitTimeoutNanos;
        }

        /// Whether the partitioning's raw row hash is the filter's hash, so the output does not hash the keys again.
        boolean reusesPartitionHashes()
        {
            return keyHashGenerator == null;
        }

        /// Computes the filter's hash of the key columns of the first `positionCount` rows.
        void hashKeys(Page page, int positionCount, long[] hashes)
        {
            requireNonNull(keyHashGenerator, "the partitioning hashes the keys").hash(page, 0, positionCount, hashes);
        }
    }
}
