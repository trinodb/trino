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
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.execution.DynamicFilterConfig;
import io.trino.execution.DynamicFilterLimits;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.DynamicFilterSourceOperator.Channel;
import io.trino.operator.JoinDomainAccumulator;
import io.trino.operator.JoinDomainBuilder;
import io.trino.operator.TaskContext;
import io.trino.spi.Page;
import io.trino.spi.UncheckedCloseable;
import io.trino.spi.block.Block;
import io.trino.spi.predicate.Domain;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.LocalDynamicFilterConsumer;
import io.trino.sql.planner.plan.DynamicFilterId;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongConsumer;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.trino.SystemSessionProperties.getRetryPolicy;
import static io.trino.SystemSessionProperties.getTaskConcurrency;
import static io.trino.operator.RetryPolicy.TASK;
import static java.util.Arrays.fill;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;

/// One join's dynamic filter collection in one task. Each build driver registers one shard as
/// it is created and feeds it before staging. Once registration ends, the filters are published
/// when every registered shard has finished.
public final class JoinDomainCollector
{
    private final TaskContext task;
    private final List<Consumer<Map<DynamicFilterId, Domain>>> collectors;
    // Set only while a thread holds a PartitionShard lock during addPage(), so collector callbacks
    // (task::addDynamicFilter, task::updateDomains) run strictly outside the shard lock.
    private final ThreadLocal<Shard> deferredDelivery = new ThreadLocal<>();
    private final LocalDynamicFilterConsumer consumer;
    private final List<Channel> channels;
    private final int channelCount;
    private final int[] buildChannels;
    private final boolean hasContainerChannel;
    private final boolean replicated;
    private final DynamicFilterLimits limits;
    // Resolved once for every shard
    private final JoinDomainBuilder.Operators[] channelOperators;
    @GuardedBy("this")
    private int shards;
    @GuardedBy("this")
    private boolean noMoreShards;

    /// Selects the filters this task collects with the stock rules and thresholds.
    /// ScanDynamicFilters registers local IDs when binding the probe scan, after
    /// this collector is created and before any build driver can publish.
    public static Optional<JoinDomainCollector> create(
            TaskContext task,
            DynamicFilterConfig config,
            TypeOperators typeOperators,
            Map<DynamicFilterId, Integer> filterChannels,
            List<Type> buildTypes,
            Set<DynamicFilterId> localFilters,
            boolean replicated,
            boolean singleDriver)
    {
        checkArgument(filterChannels.keySet().containsAll(localFilters), "Local filters %s are not join filters %s", localFilters, filterChannels.keySet());

        // Every task holds the whole replicated build, so only task partition zero reports it to the coordinator
        boolean coordinator = !replicated || task.getTaskId().partitionId() == 0;
        Set<DynamicFilterId> collected = coordinator ? filterChannels.keySet() : localFilters;
        if (collected.isEmpty()) {
            return Optional.empty();
        }

        ImmutableList.Builder<Consumer<Map<DynamicFilterId, Domain>>> collectors = ImmutableList.builder();
        if (!localFilters.isEmpty()) {
            collectors.add(task::addDynamicFilter);
        }
        if (coordinator) {
            collectors.add(task::updateDomains);
        }
        Map<DynamicFilterId, Integer> buildChannels = collected.stream()
                .collect(toImmutableMap(identity(), filterChannels::get));
        DynamicFilterLimits limits = DynamicFilterLimits.create(config, !replicated);
        if (singleDriver) {
            limits = limits.forSingleDriver(getTaskConcurrency(task.getSession()));
        }
        return Optional.of(new JoinDomainCollector(task, buildChannels, collectors.build(), replicated, limits, typeOperators, buildTypes));
    }

    /// Collects a join's filters before the build's remote exchange, as stock does with task
    /// retries. Every task reports the filters of its own rows to the coordinator, with stock's
    /// limits for a build that is not partitioned. The coordinator keeps the first report of each
    /// task partition, so a task that is ending reports nothing: its input may be incomplete.
    public static JoinDomainCollector forSource(
            TaskContext task,
            DynamicFilterConfig config,
            TypeOperators typeOperators,
            Map<DynamicFilterId, Integer> filterChannels,
            List<Type> types)
    {
        Consumer<Map<DynamicFilterId, Domain>> coordinator = domains -> {
            if (!task.isTerminatingOrDone()) {
                task.updateDomains(domains);
            }
        };
        return new JoinDomainCollector(task, filterChannels, ImmutableList.of(coordinator), false, DynamicFilterLimits.create(config, false), typeOperators, types);
    }

    private JoinDomainCollector(
            TaskContext task,
            Map<DynamicFilterId, Integer> buildChannels,
            List<Consumer<Map<DynamicFilterId, Domain>>> collectors,
            boolean replicated,
            DynamicFilterLimits limits,
            TypeOperators typeOperators,
            List<Type> buildTypes)
    {
        this.task = requireNonNull(task, "task is null");
        this.collectors = ImmutableList.copyOf(requireNonNull(collectors, "collectors is null"));
        this.consumer = new LocalDynamicFilterConsumer(
                buildChannels,
                buildChannels.entrySet().stream()
                        .collect(toImmutableMap(Map.Entry::getKey, entry -> buildTypes.get(entry.getValue()))),
                ImmutableList.of(this::onDomainPublished),
                limits.maxSizePerOperator());
        this.channels = consumer.getBuildChannels().entrySet().stream()
                .map(entry -> new Channel(entry.getKey(), buildTypes.get(entry.getValue()), entry.getValue()))
                .collect(toImmutableList());
        this.channelCount = buildTypes.size();
        this.buildChannels = this.channels.stream()
                .mapToInt(Channel::index)
                .distinct()
                .toArray();
        this.hasContainerChannel = this.channels.stream()
                .anyMatch(channel -> isContainerType(channel.type()));
        this.replicated = replicated;
        this.limits = requireNonNull(limits, "limits is null");
        this.channelOperators = JoinDomainAccumulator.createChannelOperators(channels, requireNonNull(typeOperators, "typeOperators is null"));
    }

    private void onDomainPublished(Map<DynamicFilterId, Domain> domains)
    {
        Shard active = deferredDelivery.get();
        if (active != null) {
            active.deferredPublished = domains;
            return;
        }
        deliver(domains);
    }

    /// Delivers a publication captured during {@link Shard#addPage(Page)} once the caller's lock is released.
    void deliver(Map<DynamicFilterId, Domain> domains)
    {
        for (Consumer<Map<DynamicFilterId, Domain>> collector : collectors) {
            collector.accept(domains);
        }
    }

    /// Registers one build driver's shard, before registration ends. The shard charges the build
    /// operator, whose memory wait covers its growth.
    public Shard shard(ExecutionContext context)
    {
        return shard(context::newLocalMemoryContext);
    }

    /// Registers one driver's shard unless the filters are already published, or the task is
    /// ending: teardown ends registration without waiting for drivers still being created.
    @Nullable
    synchronized Shard tryShard(ExecutionContext context)
    {
        return tryShard(context::newLocalMemoryContext);
    }

    private Shard shard(Function<String, LocalMemoryContext> memoryFactory)
    {
        synchronized (this) {
            checkState(!noMoreShards, "Shard registration already ended");
            shards++;
        }
        return new Shard(
                memoryFactory.apply(JoinDomainCollector.class.getSimpleName()),
                null,
                hasContainerChannel ? memoryFactory.apply(JoinDomainCollector.class.getSimpleName() + "-copy") : null);
    }

    @Nullable
    private synchronized Shard tryShard(Function<String, LocalMemoryContext> memoryFactory)
    {
        if (noMoreShards) {
            verify(task.isTerminatingOrDone(), "Shard registration already ended");
            return null;
        }
        return consumer.isDomainCollectionComplete() ? null : shard(memoryFactory);
    }

    /// Registers one partition's shard backed by a task-scoped memory context, before registration
    /// ends. Callers await any non-done grant returned by {@link Shard#addPage(Page)} outside locks.
    public Shard shard(LocalMemoryContext memory)
    {
        requireNonNull(memory, "memory is null");
        synchronized (this) {
            checkState(!noMoreShards, "Shard registration already ended");
            shards++;
        }
        TrackingLocalMemoryContext tracking = new TrackingLocalMemoryContext(memory);
        return new Shard(tracking, tracking, null);
    }

    /// Whether the dynamic filters have already been published, e.g. after a shard exceeded its limit.
    public boolean isComplete()
    {
        return consumer.isDomainCollectionComplete();
    }

    /// Loads the build channels the filters collect, in the order of {@link #buildChannels()}.
    /// Scalar {@code ValueBlock.getSingleValueBlock} copies its value out, while container types can
    /// return a view of borrowed storage, so a borrowed batch with a container channel is copied
    /// first. The caller charges the copy, and waits for its memory, in {@code reserveCopy}.
    Block[] loadBuildBlocks(Batch input, LongConsumer reserveCopy)
    {
        Block[] blocks = new Block[buildChannels.length];
        Page stable = input.stablePage();
        if (stable != null) {
            for (int i = 0; i < buildChannels.length; i++) {
                blocks[i] = stable.getBlock(buildChannels[i]);
            }
            return blocks;
        }
        if (!hasContainerChannel) {
            return input.blocks(buildChannels);
        }
        Batch.CopiedPage copied = input.project(buildChannels).copyPage(reserveCopy, true);
        reserveCopy.accept(copied.retainedBytes());
        for (int i = 0; i < buildChannels.length; i++) {
            blocks[i] = copied.page().getBlock(i);
        }
        return blocks;
    }

    /// Whether any collected filter channel has a container type that must be detached from borrowed batches.
    public boolean hasContainerChannel()
    {
        return hasContainerChannel;
    }

    /// Distinct build channel indices collected by this join's dynamic filters.
    public int[] buildChannels()
    {
        return buildChannels.clone();
    }

    /// Ends registration. The filters are published once every registered shard has finished, at
    /// once when each already has, and match no row when none registered.
    public void noMoreShards()
    {
        int count;
        synchronized (this) {
            checkState(!noMoreShards, "Shard registration already ended");
            noMoreShards = true;
            count = shards;
        }
        consumer.setPartitionCount(count);
    }

    /// The build stops before every partition finished, because every probe of this task finished
    /// and no reader remains. The filters complete without the build values: a partitioned filter
    /// gets no values from this task, and a replicated filter matches every row. Never call this
    /// for cancellation or failure.
    public void abandon()
    {
        // A retried task could read probe rows again, but task retries collect filters elsewhere.
        verify(getRetryPolicy(task.getSession()) != TASK, "Join collects dynamic filters with task retries");
        if (replicated) {
            // Task partition zero reports a replicated filter for the probe of every task, and the
            // build values are unknown, so the filter must not prune any rows
            consumer.abandonCollectionMatchingAll();
            return;
        }
        // This task's partition of the probe reads no more rows, so it needs no build values
        consumer.abandonCollection();
    }

    public final class Shard
            implements UncheckedCloseable
    {
        private final LocalMemoryContext memory;
        @Nullable
        private final TrackingLocalMemoryContext tracking;
        @Nullable
        private final LocalMemoryContext copyMemory;
        private final JoinDomainAccumulator domains;
        @Nullable
        private Map<DynamicFilterId, Domain> deferredPublished;
        private boolean finished;

        private Shard(LocalMemoryContext memory, @Nullable TrackingLocalMemoryContext tracking, @Nullable LocalMemoryContext copyMemory)
        {
            this.memory = requireNonNull(memory, "memory is null");
            this.tracking = tracking;
            this.copyMemory = copyMemory;
            this.domains = new JoinDomainAccumulator(
                    consumer,
                    channels,
                    limits.maxDistinctValuesPerDriver(),
                    limits.maxSizePerDriver(),
                    limits.rangeRowLimitPerDriver(),
                    channelOperators,
                    memory);
            // the shard charges its builders up front, so its driver waits for the initial grant before reading
            domains.allocate();
        }

        public void add(Page page)
        {
            checkState(!finished, "Shard already finished");
            addToDomains(page);
        }

        /// Adds a detached or scalar-only page to a task-scoped shard and returns any memory grant
        /// the caller must await outside its lock. Any immediate ALL publication triggered by this
        /// call is deferred to {@link #takeDeferredPublication()} so collectors run outside the lock.
        public ListenableFuture<Void> addPage(Page page)
        {
            checkState(!finished, "Shard already finished");
            deferredDelivery.set(this);
            try {
                addToDomains(page);
            }
            finally {
                deferredDelivery.remove();
            }
            return tracking != null ? tracking.takeBlocked() : immediateVoidFuture();
        }

        // Once another partition completes the filters, any page, even an empty one, drops the values
        private void addToDomains(Page page)
        {
            if (consumer.isDomainCollectionComplete()) {
                domains.release();
                return;
            }
            domains.add(page);
        }

        @Nullable
        Map<DynamicFilterId, Domain> takeDeferredPublication()
        {
            Map<DynamicFilterId, Domain> published = deferredPublished;
            deferredPublished = null;
            return published;
        }

        /// Returns any memory grant produced by the shard's initial allocation.
        public ListenableFuture<Void> takeInitialGrant()
        {
            return tracking != null ? tracking.takeBlocked() : immediateVoidFuture();
        }

        /// Releases collected domain memory without closing the underlying memory context.
        public void release()
        {
            domains.release();
            if (tracking != null) {
                tracking.clearBlocked();
            }
        }

        public void add(Batch input, Runnable waitForMemory)
        {
            checkState(!finished, "Shard already finished");
            requireNonNull(waitForMemory, "waitForMemory is null");
            if (consumer.isDomainCollectionComplete()) {
                domains.release();
                return;
            }
            int positionCount = input.positionCount();
            if (positionCount == 0) {
                return;
            }
            try {
                Block[] loaded = loadBuildBlocks(input, bytes -> {
                    copyMemory.setBytes(bytes);
                    waitForMemory.run();
                });
                Block[] blocks = new Block[channelCount];
                fill(blocks, loaded[0]);
                for (int i = 0; i < buildChannels.length; i++) {
                    blocks[buildChannels[i]] = loaded[i];
                }
                domains.add(new Page(positionCount, blocks));
            }
            finally {
                if (copyMemory != null) {
                    copyMemory.setBytes(0);
                }
            }
        }

        /// Called on successful end of input, including an empty partition.
        public void finish()
        {
            checkState(!finished, "Shard already finished");
            finished = true;
            domains.finish();
        }

        /// Always called. A partition that did not finish never contributes.
        @Override
        public void close()
        {
            domains.release();
            if (copyMemory != null) {
                copyMemory.close();
            }
            memory.close();
        }
    }

    private static boolean isContainerType(Type type)
    {
        return type instanceof ArrayType || type instanceof MapType || type instanceof RowType;
    }

    // Captures non-done memory grant futures from a task-scoped shard so the caller can await
    // growth outside its partition shard lock and after returning any borrowed input batch.
    private static final class TrackingLocalMemoryContext
            implements LocalMemoryContext
    {
        private final LocalMemoryContext delegate;
        private ListenableFuture<Void> blocked = immediateVoidFuture();

        private TrackingLocalMemoryContext(LocalMemoryContext delegate)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
        }

        @Override
        public long getBytes()
        {
            return delegate.getBytes();
        }

        @Override
        public ListenableFuture<Void> setBytes(long bytes)
        {
            ListenableFuture<Void> future = delegate.setBytes(bytes);
            if (!future.isDone()) {
                blocked = future;
            }
            return future;
        }

        @Override
        public ListenableFuture<Void> addBytes(long delta)
        {
            ListenableFuture<Void> future = delegate.addBytes(delta);
            if (!future.isDone()) {
                blocked = future;
            }
            return future;
        }

        @Override
        public boolean trySetBytes(long bytes)
        {
            return delegate.trySetBytes(bytes);
        }

        @Override
        public void close()
        {
            blocked = immediateVoidFuture();
            delegate.close();
        }

        ListenableFuture<Void> takeBlocked()
        {
            ListenableFuture<Void> result = blocked;
            blocked = immediateVoidFuture();
            return result;
        }

        void clearBlocked()
        {
            blocked = immediateVoidFuture();
        }
    }
}
