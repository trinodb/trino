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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.primitives.Ints;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.units.DataSize;
import io.trino.execution.v2.HashBuildFinalizer.FinalizerSource;
import io.trino.execution.v2.HashBuildStagingSink.PartitionShard;
import io.trino.execution.v2.HashJoinTables.PartitionRouter;
import io.trino.execution.v2.HashJoinTables.SortedSearch;
import io.trino.execution.v2.OperatorMemory.Allocation;
import io.trino.execution.v2.SpilledPartition.SpilledRuns;
import io.trino.execution.v2.join.JoinKeyHasher;
import io.trino.execution.v2.join.JoinRowFormat;
import io.trino.execution.v2.join.JoinSlabRunCodec;
import io.trino.execution.v2.join.UnchainedJoinTable;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.memory.SpillableOwner;
import io.trino.execution.v2.spill.SlabRunReader;
import io.trino.execution.v2.spill.SlabRunWriter;
import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.execution.v2.spill.SpillRunMetrics;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.ReferenceCount;
import io.trino.operator.exchange.LocalPartitionGenerator;
import io.trino.operator.join.InternalJoinFilterFunction;
import io.trino.operator.join.JoinFilterFunction;
import io.trino.operator.join.JoinType;
import io.trino.operator.project.PageProjection;
import io.trino.plugin.base.util.UncheckedCloseable;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.type.VarcharType;
import io.trino.sql.gen.JoinFilterFunctionCompiler.JoinFilterFunctionFactory;
import io.trino.sql.planner.plan.PlanNodeId;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.Futures.nonCancellationPropagating;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.v2.join.UnchainedJoinTable.NO_SORT_CHANNEL;
import static io.trino.execution.v2.join.UnchainedJoinTable.WIDE_VAR_THRESHOLD;
import static io.trino.operator.AppendOnlyVariableWidthData.MAX_PACKED_CHUNKS;
import static io.trino.operator.join.JoinType.FULL_OUTER;
import static io.trino.operator.join.JoinType.INNER;
import static io.trino.operator.join.JoinType.LOOKUP_OUTER;
import static io.trino.operator.join.JoinType.PROBE_OUTER;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.UuidType.UUID;
import static java.lang.Math.addExact;
import static java.util.Objects.requireNonNull;

/// One task's hash join. Each build partition copies its rows into the
/// staging slabs of its table builder and finalizes them into that
/// partition's join table. A probe row reads only the table of the partition
/// its keys route to, and probes read the tables only after all partitions
/// have been lent.
///
/// With spill storage, a build partition that outgrows the query's memory, or
/// whose memory the query's budget asks for back before a probe takes the
/// lookup, is written to spill runs and lends an empty lookup instead.
public final class HashJoin
{
    // A spilling build partition or probe buffer writes a run under a maintenance headroom ticket in this range
    static final long MIN_SPILL_WRITE_BYTES = DataSize.of(64, KILOBYTE).toBytes();
    static final long MAX_SPILL_WRITE_BYTES = DataSize.of(1, MEGABYTE).toBytes();
    // Each run reader buffers this much, funded by its operator
    static final long SPILL_BUFFER_BYTES = DataSize.of(64, KILOBYTE).toBytes();
    // An outer scan gathers this many unmatched build rows at a time
    static final int UNMATCHED_BATCH_ROWS = 128;
    // A build row id holds its partition above the row's index in the partition's table
    static final int ROW_BITS = Integer.SIZE;
    private static final Block[] EMPTY_BLOCKS = new Block[0];
    private static final ValueBlock ZERO_KEY_VALUE = createZeroKeyValue();

    private static ValueBlock createZeroKeyValue()
    {
        BlockBuilder builder = BIGINT.createFixedSizeBlockBuilder(1);
        BIGINT.writeLong(builder, 0L);
        return builder.buildValueBlock();
    }

    static Block zeroKeyBlock(int positionCount)
    {
        return RunLengthEncodedBlock.create(ZERO_KEY_VALUE, positionCount);
    }

    private final FlatHashStrategyCompiler strategyCompiler;
    final List<Type> buildTypes;
    final List<Integer> buildJoinChannels;
    // Build types and key channels seen by UnchainedJoinTable; a zero-key join appends one
    // synthetic constant BIGINT key channel after the real build columns.
    private final List<Type> tableBuildTypes;
    private final List<Integer> tableBuildJoinChannels;
    private final List<Integer> buildOutputChannels;
    // The build channels the residual filter reads
    private final List<Integer> buildFilterChannels;
    // The build channels a partition table stores, which are the only ones staging reads
    private final int[] storedChannels;
    private final List<Type> keyTypes;
    final List<Type> outputTypes;
    final int partitionCount;
    final Optional<JoinDomainCollector> collector;
    @Nullable
    private final DirectFilterFactory filterFactory;
    private final Optional<SortedSearchSpec> sortedSearch;
    private final int sortBuildChannel;
    @Nullable
    private final TypeOperators sortTypeOperators;
    final boolean outer;
    private final boolean deterministicFilter;
    @Nullable
    final SpillStorage spillStorage;
    private final JoinKeyHasher keyHasher;
    // Routes rows to build partitions by either the top log2(P) bits of the table hash (staged
    // joins, selected by stagingFactories) or the stock LocalPartitionGenerator (aligned builds).
    private volatile PartitionRouter router;
    private final SettableFuture<Void> probesPublished = SettableFuture.create();
    // Completed once resident lent tables are destroyed, so spilled replay loads against 0 B resident memory
    private final SettableFuture<Void> residentTablesReleased = SettableFuture.create();
    final SettableFuture<Void> ready = SettableFuture.create();
    final SettableFuture<Void> stopBuild = SettableFuture.create();
    // A resident partition that can spill lends its lookup only once the first probe asks
    final SettableFuture<Void> firstLookup = SettableFuture.create();
    // Every partition has lent its lookup with its spill runs final
    final SettableFuture<Void> lent = SettableFuture.create();
    volatile boolean incompleteProbe;
    // The factory holds a reference across gaps between probe splits.
    final ReferenceCount probes = new ReferenceCount(1);
    // Probe operators not yet closed, and the factory's reference until no more probes
    // can be created. A FULL join emits its unmatched build rows only after both.
    final ReferenceCount probeOperators = new ReferenceCount(1);

    // Per-partition slots, keyed by partition index. Lent partitions transfer their task-scoped
    // memory context here so any probe driver can evict INNER/LEFT partitions mid-probe.
    private final PartitionSlot[] slots;
    @GuardedBy("this")
    private long lentRowCount;
    @GuardedBy("this")
    private boolean tablesDestroyed;
    @GuardedBy("this")
    private int builders;
    @GuardedBy("this")
    private int finishedPartitions;
    @GuardedBy("this")
    private int lentPartitions;
    @GuardedBy("this")
    private boolean buildFinished;
    // Written under this
    volatile boolean abandoned;
    // Drop the join's reference to pending listeners once an empty lookup
    // is impossible. Proofs already registered with drivers stay pending.
    @GuardedBy("this")
    @Nullable
    private SettableFuture<Void> emptyLookup = SettableFuture.create();
    // Pipelines that can still create probe operators, starting with the main pipeline.
    @GuardedBy("this")
    private int probePipelines = 1;
    @GuardedBy("this")
    private boolean primaryPipelineClosed;
    @GuardedBy("this")
    private boolean outerFactoryCreated;
    @GuardedBy("this")
    private boolean outerCreated;
    @GuardedBy("this")
    private boolean allProbesPublished;
    @GuardedBy("this")
    private boolean outerDrainDone;
    @GuardedBy("this")
    @Nullable
    private Throwable outerDrainFailure;
    // The shared probe spill pool of a branch-replay join
    @Nullable
    private volatile ProbeSpillPool spillPool;
    // Sealed spill runs not yet deleted. The join deletes the rest when it ends.
    @GuardedBy("this")
    private final Set<SpillRunHandle> runs = new HashSet<>();
    @GuardedBy("this")
    private boolean runsDeleted;
    // The runs of each partition that spilled during build or was evicted mid-probe, by partition
    @GuardedBy("this")
    private final Map<Integer, SpilledRuns> spilledRuns = new TreeMap<>();
    // Fixed once every partition has lent (FULL) or once every probe has published (INNER/LEFT)
    @GuardedBy("this")
    private List<SpilledPartition> spilledPartitions = ImmutableList.of();
    // True once any partition spilled before probing or started mid-probe eviction
    private volatile boolean hasSpilledOrEvicted;
    // Shared packed layout across all non-empty lent partitions, or null when layouts differ or are not packed
    @Nullable
    private volatile JoinRowFormat sharedPackedFormat;
    // Probe operators that have not published their spill runs, and the factory's reference
    // until no more probes can be created. Spilled partitions are replayed once all have.
    @GuardedBy("this")
    private int unpublishedProbes = 1;
    // Probes that replay the spilled partitions, final once every probe has published
    @GuardedBy("this")
    private int replayParticipants;

    // A staged build's shared partition builders, set once at binding instead of build drivers
    @Nullable
    volatile StagingPartition[] staging;
    // Per-partition dynamic filter shards of a staged build, matching stock's P hash-partitioned
    // DynamicFilterSourceOperators one-for-one
    @Nullable
    volatile PartitionShard[] partitionShards;
    final AtomicBoolean initialShardGrantsChecked = new AtomicBoolean();
    final AtomicBoolean partitionShardsReleased = new AtomicBoolean();
    // Every producer has finished, and producers can no longer be created, or the build was
    // abandoned. Never canceled, so a finalizer waiting for it does not fail.
    final SettableFuture<Void> stagingDone = SettableFuture.create();
    // Every finalizer can run a reclaim of any staged partition
    final SettableFuture<Void> finalizersStarted = SettableFuture.create();
    @GuardedBy("this")
    private int producers;
    @GuardedBy("this")
    private int finishedProducers;
    @GuardedBy("this")
    private int openProducerPipelines;
    @GuardedBy("this")
    private boolean noMoreProducers;
    // Running producers through which the query budget can spill the staged partitions
    @GuardedBy("this")
    private int spillingProducers;
    @GuardedBy("this")
    int finalizerSources;
    @GuardedBy("this")
    private int finalizers;
    @GuardedBy("this")
    private int startedFinalizers;

    public HashJoin(
            FlatHashStrategyCompiler strategyCompiler,
            int partitionCount,
            List<Type> buildTypes,
            int buildJoinChannel,
            List<Integer> buildOutputChannels)
    {
        this(strategyCompiler, partitionCount, buildTypes, buildJoinChannel, buildOutputChannels, Optional.empty());
    }

    public HashJoin(
            FlatHashStrategyCompiler strategyCompiler,
            int partitionCount,
            List<Type> buildTypes,
            int buildJoinChannel,
            List<Integer> buildOutputChannels,
            Optional<JoinDomainCollector> collector)
    {
        this(strategyCompiler, partitionCount, buildTypes, buildJoinChannel, buildOutputChannels, collector, Optional.empty());
    }

    public HashJoin(
            FlatHashStrategyCompiler strategyCompiler,
            int partitionCount,
            List<Type> buildTypes,
            int buildJoinChannel,
            List<Integer> buildOutputChannels,
            Optional<JoinDomainCollector> collector,
            Optional<JoinFilterFunctionFactory> filterFunctionFactory)
    {
        this(strategyCompiler, partitionCount, buildTypes, ImmutableList.of(buildJoinChannel), buildOutputChannels, collector, filterFunctionFactory);
    }

    public HashJoin(
            FlatHashStrategyCompiler strategyCompiler,
            int partitionCount,
            List<Type> buildTypes,
            List<Integer> buildJoinChannels,
            List<Integer> buildOutputChannels,
            Optional<JoinDomainCollector> collector,
            Optional<JoinFilterFunctionFactory> filterFunctionFactory)
    {
        this(strategyCompiler, partitionCount, buildTypes, buildJoinChannels, buildOutputChannels, collector, filterFunctionFactory, false);
    }

    /// A RIGHT or FULL join tracks the build rows its probes match, and emits the rest from one outer source.
    public HashJoin(
            FlatHashStrategyCompiler strategyCompiler,
            int partitionCount,
            List<Type> buildTypes,
            List<Integer> buildJoinChannels,
            List<Integer> buildOutputChannels,
            Optional<JoinDomainCollector> collector,
            Optional<JoinFilterFunctionFactory> filterFunctionFactory,
            boolean outer)
    {
        this(strategyCompiler, partitionCount, buildTypes, buildJoinChannels, buildOutputChannels, collector, filterFunctionFactory, outer, Optional.empty());
    }

    /// With spill storage, a build partition that does not fit writes its rows to spill runs.
    /// A join filter reads every build channel.
    public HashJoin(
            FlatHashStrategyCompiler strategyCompiler,
            int partitionCount,
            List<Type> buildTypes,
            List<Integer> buildJoinChannels,
            List<Integer> buildOutputChannels,
            Optional<JoinDomainCollector> collector,
            Optional<JoinFilterFunctionFactory> filterFunctionFactory,
            boolean outer,
            Optional<SpillStorage> spillStorage)
    {
        this(strategyCompiler,
                partitionCount,
                buildTypes,
                buildJoinChannels,
                buildOutputChannels,
                collector,
                filterFunctionFactory,
                filterFunctionFactory.isEmpty() ? ImmutableList.of() : IntStream.range(0, buildTypes.size()).boxed().collect(toImmutableList()),
                outer,
                spillStorage);
    }

    /// Per-driver factory for compiled residual join filters. The returned filter reads compact
    /// build filter pages (channels {@code 0..buildFilterChannels.size() - 1}) and loaded probe
    /// pages (channels {@code 0..probeFilterChannels.size() - 1}) directly in place.
    @FunctionalInterface
    public interface DirectFilterFactory
    {
        InternalJoinFilterFunction create(ConnectorSession session);
    }

    /// One probe-side inequality bound against the join's sorted build column.
    /// Bare probe column references read directly from the loaded probe page;
    /// computed expressions compile to a per-driver projection evaluated per probe
    /// page over surviving key-matched probe rows in extracted conjunct order.
    public record ProbeBound(int probeChannel, @Nullable Supplier<PageProjection> projection, boolean upper, boolean inclusive)
    {
        public ProbeBound
        {
            checkArgument((probeChannel >= 0) != (projection != null),
                    "ProbeBound requires either a probe channel or a projection");
        }

        public static ProbeBound channel(int probeChannel, boolean upper, boolean inclusive)
        {
            checkArgument(probeChannel >= 0, "Invalid probe channel: %s", probeChannel);
            return new ProbeBound(probeChannel, null, upper, inclusive);
        }

        public static ProbeBound computed(Supplier<PageProjection> projection, boolean upper, boolean inclusive)
        {
            return new ProbeBound(-1, requireNonNull(projection, "projection is null"), upper, inclusive);
        }
    }

    /// Sorted-link specification for a filtered hash join whose filter contains deterministic
    /// top-level AND inequality conjuncts against one inline scalar orderable build channel.
    /// Bounds are kept in extracted conjunct order so short-circuiting and exception behavior
    /// match stock's SortedPositionLinks.
    public record SortedSearchSpec(
            int sortBuildChannel,
            TypeOperators typeOperators,
            List<ProbeBound> bounds)
    {
        public SortedSearchSpec
        {
            checkArgument(sortBuildChannel >= 0, "Invalid sort build channel: %s", sortBuildChannel);
            requireNonNull(typeOperators, "typeOperators is null");
            bounds = ImmutableList.copyOf(bounds);
            checkArgument(!bounds.isEmpty(), "SortedSearchSpec requires at least one bound");
        }
    }

    /// The partition tables store only the build channels the join reads: the keys, the
    /// channels the join filter reads, and the output channels.
    public HashJoin(
            FlatHashStrategyCompiler strategyCompiler,
            int partitionCount,
            List<Type> buildTypes,
            List<Integer> buildJoinChannels,
            List<Integer> buildOutputChannels,
            Optional<JoinDomainCollector> collector,
            Optional<JoinFilterFunctionFactory> filterFunctionFactory,
            List<Integer> buildFilterChannels,
            boolean outer,
            Optional<SpillStorage> spillStorage)
    {
        this(strategyCompiler, partitionCount, buildTypes, buildJoinChannels, buildOutputChannels, collector, filterFunctionFactory, buildFilterChannels, outer, spillStorage, true);
    }

    public HashJoin(
            FlatHashStrategyCompiler strategyCompiler,
            int partitionCount,
            List<Type> buildTypes,
            List<Integer> buildJoinChannels,
            List<Integer> buildOutputChannels,
            Optional<JoinDomainCollector> collector,
            Optional<JoinFilterFunctionFactory> filterFunctionFactory,
            List<Integer> buildFilterChannels,
            boolean outer,
            Optional<SpillStorage> spillStorage,
            boolean deterministicFilter)
    {
        this(strategyCompiler,
                partitionCount,
                buildTypes,
                buildJoinChannels,
                buildOutputChannels,
                collector,
                filterFunctionFactory,
                buildFilterChannels,
                outer,
                spillStorage,
                deterministicFilter,
                Optional.empty());
    }

    /// Like {@link #HashJoin(FlatHashStrategyCompiler, int, List, List, List, Optional, Optional, List, boolean, Optional, boolean)},
    /// sorting equal-key build chains on {@code sortedSearch}'s build channel so probes binary-search
    /// lower bounds and stop at the first failed upper bound before running the residual filter.
    public HashJoin(
            FlatHashStrategyCompiler strategyCompiler,
            int partitionCount,
            List<Type> buildTypes,
            List<Integer> buildJoinChannels,
            List<Integer> buildOutputChannels,
            Optional<JoinDomainCollector> collector,
            Optional<JoinFilterFunctionFactory> filterFunctionFactory,
            List<Integer> buildFilterChannels,
            boolean outer,
            Optional<SpillStorage> spillStorage,
            boolean deterministicFilter,
            Optional<SortedSearchSpec> sortedSearch)
    {
        this(strategyCompiler,
                partitionCount,
                buildTypes,
                buildJoinChannels,
                buildOutputChannels,
                collector,
                requireNonNull(filterFunctionFactory, "filterFunctionFactory is null")
                        .map(factory -> adaptLegacyFilter(factory, buildTypes, buildFilterChannels))
                        .orElse(null),
                buildFilterChannels,
                outer,
                spillStorage,
                deterministicFilter,
                sortedSearch);
    }

    /// Canonical constructor taking a direct compiled {@link InternalJoinFilterFunction} factory.
    public HashJoin(
            FlatHashStrategyCompiler strategyCompiler,
            int partitionCount,
            List<Type> buildTypes,
            List<Integer> buildJoinChannels,
            List<Integer> buildOutputChannels,
            Optional<JoinDomainCollector> collector,
            @Nullable DirectFilterFactory filterFactory,
            List<Integer> buildFilterChannels,
            boolean outer,
            Optional<SpillStorage> spillStorage,
            boolean deterministicFilter,
            Optional<SortedSearchSpec> sortedSearch)
    {
        checkArgument(partitionCount > 0 && Integer.bitCount(partitionCount) == 1, "Partition count must be a power of two: %s", partitionCount);
        boolean zeroKey = buildJoinChannels.isEmpty();
        List<Type> internalBuildTypes;
        List<Integer> internalJoinChannels;
        if (zeroKey) {
            checkArgument(partitionCount == 1, "Zero-key join requires a single partition: %s", partitionCount);
            checkArgument(collector.isEmpty(), "Zero-key join does not support dynamic filters");
            internalBuildTypes = ImmutableList.<Type>builder().addAll(buildTypes).add(BIGINT).build();
            internalJoinChannels = ImmutableList.of(buildTypes.size());
        }
        else {
            internalBuildTypes = ImmutableList.copyOf(buildTypes);
            internalJoinChannels = ImmutableList.copyOf(buildJoinChannels);
        }
        checkArgument(JoinRowFormat.supports(internalBuildTypes, internalJoinChannels), "Unsupported join keys %s of %s", internalJoinChannels, internalBuildTypes);
        checkArgument(filterFactory != null || buildFilterChannels.isEmpty(), "Build filter channels require a join filter");
        requireNonNull(sortedSearch, "sortedSearch is null");
        if (sortedSearch.isPresent()) {
            SortedSearchSpec spec = sortedSearch.get();
            checkArgument(filterFactory != null, "Sorted search requires a join filter");
            checkArgument(spec.sortBuildChannel() < buildTypes.size(), "Sort build channel out of range: %s", spec.sortBuildChannel());
            checkArgument(buildFilterChannels.contains(spec.sortBuildChannel()), "Sort build channel must be in build filter channels: %s", spec.sortBuildChannel());
            checkArgument(JoinRowFormat.isScalarOrderable(buildTypes.get(spec.sortBuildChannel())), "Sort build channel must be scalar orderable: %s", buildTypes.get(spec.sortBuildChannel()));
        }
        this.filterFactory = filterFactory;
        this.sortedSearch = sortedSearch;
        this.sortBuildChannel = sortedSearch.map(SortedSearchSpec::sortBuildChannel).orElse(NO_SORT_CHANNEL);
        this.sortTypeOperators = sortedSearch.map(SortedSearchSpec::typeOperators).orElse(null);
        this.collector = requireNonNull(collector, "collector is null");
        this.strategyCompiler = requireNonNull(strategyCompiler, "strategyCompiler is null");
        this.buildTypes = ImmutableList.copyOf(buildTypes);
        this.buildJoinChannels = ImmutableList.copyOf(buildJoinChannels);
        this.tableBuildTypes = internalBuildTypes;
        this.tableBuildJoinChannels = internalJoinChannels;
        this.buildOutputChannels = ImmutableList.copyOf(buildOutputChannels);
        this.buildFilterChannels = ImmutableList.copyOf(buildFilterChannels);
        storedChannels = Stream.of(buildJoinChannels, buildFilterChannels, buildOutputChannels)
                .flatMap(List::stream)
                .mapToInt(Integer::intValue)
                .distinct()
                .sorted()
                .toArray();
        this.outer = outer;
        this.deterministicFilter = deterministicFilter;
        this.spillStorage = spillStorage.orElse(null);
        this.partitionCount = partitionCount;
        keyTypes = this.tableBuildJoinChannels.stream().map(this.tableBuildTypes::get).collect(toImmutableList());
        this.keyHasher = new JoinKeyHasher(strategyCompiler, keyTypes);
        this.router = PartitionRouter.stock(
                keyHasher,
                partitionCount,
                partitionCount > 1 ? () -> new LocalPartitionGenerator(strategyCompiler.getInterpretedHashGenerator(keyTypes), partitionCount) : null);
        outputTypes = buildOutputChannels.stream().map(buildTypes::get).collect(toImmutableList());
        slots = new PartitionSlot[partitionCount];
        for (int partition = 0; partition < partitionCount; partition++) {
            slots[partition] = new PartitionSlot(partition);
        }
        probes.getFreeFuture().addListener(() -> {
            destroyTables();
            residentTablesReleased.set(null);
            // An interrupted probe cannot authorize publishing an empty domain
            if (collector.isEmpty() || !incompleteProbe) {
                stopBuild.set(null);
            }
            // Last, so a failed delete skips nothing else
            deleteRuns();
        }, directExecutor());
    }

    public EndpointFactory<Sink> buildFactory(int operatorId, PlanNodeId id)
    {
        return new EndpointFactory<>(operatorId, id, HashBuilderSink.class.getSimpleName(), this::createBuild, this::noMoreBuilds);
    }

    private synchronized Sink createBuild(ExecutionContext context)
    {
        checkState(staging == null, "Build is staged");
        checkState(builders < partitionCount, "Too many build drivers");
        builders++;
        HashBuilderSink sink = new HashBuilderSink(this, context);
        if (builders == partitionCount) {
            // Every build driver has registered its shard. The last has not started, so nothing
            // publishes here, and the filters still precede the last partition's lookup.
            collector.ifPresent(JoinDomainCollector::noMoreShards);
        }
        return sink;
    }

    private void noMoreBuilds()
    {
        synchronized (this) {
            if (builders == partitionCount) {
                return;
            }
        }
        abandonBuild(false);
    }

    /// Stages the build in one shared builder per partition instead of one build driver per
    /// partition. The sinks of the producer pipelines, one factory each, route any number of
    /// drivers' rows to the partitions, and the finalizer pipeline, one driver per partition,
    /// builds and lends each partition's table once every producer has finished. The partitions
    /// charge the task, since producers can stage before their finalizers start. A producer
    /// pipeline with a planned driver count that closes with fewer drivers abandons the build.
    /// Call before any driver binds.
    public List<EndpointFactory<Sink>> stagingFactories(PlanNodeId id, List<StagingProducer> producers, AggregatedMemoryContext taskMemory)
    {
        checkArgument(!producers.isEmpty(), "No producer pipelines");
        checkArgument(producers.stream().allMatch(producer -> producer.channels().size() == buildTypes.size()), "Producers must stage every build column");
        PartitionShard[] domainShards = null;
        synchronized (this) {
            checkState(staging == null && builders == 0, "Build already bound");
            if (partitionCount > 1) {
                router = PartitionRouter.hashRouted(keyHasher, partitionCount);
            }
            StagingPartition[] partitions = new StagingPartition[partitionCount];
            for (int partition = 0; partition < partitionCount; partition++) {
                partitions[partition] = new StagingPartition(this, taskMemory.newLocalMemoryContext(HashBuildStagingSink.class.getSimpleName()));
            }
            if (collector.isPresent()) {
                JoinDomainCollector domainCollector = collector.get();
                domainShards = new PartitionShard[partitionCount];
                for (int partition = 0; partition < partitionCount; partition++) {
                    domainShards[partition] = new PartitionShard(
                            domainCollector,
                            domainCollector.shard(taskMemory.newLocalMemoryContext(JoinDomainCollector.class.getSimpleName())));
                }
                partitionShards = domainShards;
            }
            staging = partitions;
            openProducerPipelines = producers.size();
        }
        if (domainShards != null) {
            // Every partition shard is registered; end registration outside the join's lock
            collector.get().noMoreShards();
        }
        // Once no probe reads the lookup, producers feed only the shards
        probes.getFreeFuture().addListener(this::discardStaging, directExecutor());
        return producers.stream()
                .map(producer -> {
                    int[] channels = Ints.toArray(producer.channels());
                    AtomicInteger drivers = new AtomicInteger();
                    return new EndpointFactory<Sink>(
                            producer.operatorId(),
                            id,
                            HashBuildStagingSink.class.getSimpleName(),
                            context -> {
                                Sink sink = createProducer(context, channels);
                                drivers.incrementAndGet();
                                return sink;
                            },
                            () -> producerPipelineClosed(producer.drivers(), drivers.get()));
                })
                .collect(toImmutableList());
    }

    /// A producer pipeline of a staged build: the operator id of its sink, the channels of its
    /// pages that hold the build columns, and its driver count, when planned
    public record StagingProducer(int operatorId, List<Integer> channels, OptionalInt drivers)
    {
        public StagingProducer
        {
            channels = ImmutableList.copyOf(channels);
            requireNonNull(drivers, "drivers is null");
        }
    }

    /// The source of a staged build's finalizer pipeline. Each driver claims one partition and
    /// waits until staging is done.
    public EndpointFactory<Source> finalizerSourceFactory(int operatorId, PlanNodeId id)
    {
        return new EndpointFactory<>(operatorId, id, FinalizerSource.class.getSimpleName(), context -> new FinalizerSource(this, context));
    }

    /// The sink of a staged build's finalizer pipeline, which builds and lends its source's partition
    public EndpointFactory<Sink> finalizerFactory(int operatorId, PlanNodeId id)
    {
        return new EndpointFactory<>(operatorId, id, HashBuildFinalizer.class.getSimpleName(), this::createFinalizer, this::noMoreFinalizers);
    }

    private synchronized Sink createProducer(ExecutionContext context, int[] channels)
    {
        checkState(staging != null, "Build is not staged");
        return new HashBuildStagingSink(this, context, producers++, channels);
    }

    private void producerPipelineClosed(OptionalInt plannedDrivers, int drivers)
    {
        // Too few drivers of a fixed producer pipeline leave rows unread, as too few build drivers do
        if (plannedDrivers.isPresent() && drivers < plannedDrivers.orElseThrow()) {
            abandonBuild(false);
        }
        // An abandoned build leaves rows unread and publishes no filter, so the last pipeline to
        // close completes staging only when no pipeline abandoned.
        boolean endStaging;
        synchronized (this) {
            endStaging = --openProducerPipelines == 0 && !abandoned;
        }
        if (endStaging) {
            noMoreProducers();
        }
    }

    private void noMoreProducers()
    {
        boolean done;
        synchronized (this) {
            noMoreProducers = true;
            done = finishedProducers == producers && !abandoned;
        }
        if (done) {
            completeStaging();
        }
    }

    void producerFinished()
    {
        boolean done;
        synchronized (this) {
            done = ++finishedProducers == producers && noMoreProducers && !abandoned;
        }
        if (done) {
            completeStaging();
        }
    }

    // Wake the finalizers once all producers have stopped feeding the staged partitions and their
    // dynamic filter shards. Each finalizer finishes and closes its own shard in parallel on its
    // driver thread instead of blocking the last producer or pipeline-close callback.
    private void completeStaging()
    {
        stagingDone.set(null);
    }

    synchronized void spillingProducerStarted()
    {
        spillingProducers++;
    }

    // A spilling producer leaves while another still runs. The last one stays, so that two
    // producers finishing together cannot both leave the staged rows without a running owner.
    synchronized boolean leaveUnlessLastSpillingProducer()
    {
        if (spillingProducers > 1) {
            spillingProducers--;
            return true;
        }
        return false;
    }

    synchronized void spillingProducerLeft()
    {
        spillingProducers--;
    }

    boolean isAbandoned()
    {
        return abandoned;
    }

    private synchronized Sink createFinalizer(ExecutionContext context)
    {
        checkState(staging != null, "Build is not staged");
        checkState(finalizers < partitionCount, "Too many finalizer drivers");
        finalizers++;
        return new HashBuildFinalizer(this, context);
    }

    private void noMoreFinalizers()
    {
        synchronized (this) {
            if (finalizers == partitionCount) {
                return;
            }
        }
        abandonBuild(false);
    }

    void finalizerStarted()
    {
        boolean all;
        synchronized (this) {
            all = ++startedFinalizers == partitionCount;
        }
        if (all) {
            finalizersStarted.set(null);
        }
    }

    // No probe reads the lookup, or the build was abandoned
    private void discardStaging()
    {
        StagingPartition[] partitions = staging;
        if (partitions != null) {
            for (StagingPartition partition : partitions) {
                partition.discard();
            }
        }
    }

    // Drop every partition shard's domain memory once dynamic filter collection has already completed
    void releasePartitionShards()
    {
        if (!partitionShardsReleased.compareAndSet(false, true)) {
            return;
        }
        PartitionShard[] shards = partitionShards;
        if (shards != null) {
            for (PartitionShard shard : shards) {
                shard.release();
            }
        }
    }

    // Close every partition shard not being finished on build abandonment
    private void closePartitionShards()
    {
        PartitionShard[] shards = partitionShards;
        if (shards != null) {
            for (PartitionShard shard : shards) {
                shard.close();
            }
        }
    }

    // The query budget can spill any staged partition through every producer and finalizer, so a
    // staged row always has a running driver that can write it out. A finalizer also reports its
    // own partition while reserveLookup() holds the builder, and services any signaled reclaim at
    // its checkpoint once it offers the partition back.
    SpillableOwner stagingOwner(int ownedPartition, ExecutionContext context, OperatorMemory spillMemory, SpillRunMetrics metrics)
    {
        return new SpillableOwner()
        {
            @Override
            public long reclaimableBytes()
            {
                long bytes = 0;
                for (int partition = 0; partition < staging.length; partition++) {
                    bytes += partition == ownedPartition
                            ? staging[partition].totalReclaimable
                            : staging[partition].sharedReclaimable;
                }
                return bytes;
            }

            // Spills the largest staged partitions first, each whole, until the target is met
            @Override
            public long reclaim(long targetBytes)
            {
                long freed = 0;
                boolean[] taken = new boolean[staging.length];
                while (freed < targetBytes) {
                    int largest = -1;
                    long largestBytes = 0;
                    for (int partition = 0; partition < staging.length; partition++) {
                        long bytes = staging[partition].sharedReclaimable;
                        if (!taken[partition] && bytes > largestBytes) {
                            largest = partition;
                            largestBytes = bytes;
                        }
                    }
                    if (largest < 0) {
                        return freed;
                    }
                    long released = staging[largest].spill(context, spillMemory, metrics, true, false);
                    // Another driver took the partition first, so try the next largest
                    taken[largest] = released == 0;
                    freed += released;
                }
                return freed;
            }
        };
    }

    public OperatorFactory probeFactory(int operatorId, PlanNodeId id, int probeJoinChannel, List<Integer> probeOutputChannels)
    {
        return probeFactory(operatorId, id, ImmutableList.of(probeJoinChannel), probeOutputChannels);
    }

    public OperatorFactory probeFactory(int operatorId, PlanNodeId id, List<Integer> probeJoinChannels, List<Integer> probeOutputChannels)
    {
        return probeFactory(operatorId, id, INNER, probeJoinChannels, probeOutputChannels);
    }

    public OperatorFactory probeFactory(int operatorId, PlanNodeId id, JoinType joinType, List<Integer> probeJoinChannels, List<Integer> probeOutputChannels)
    {
        checkArgument(filterFactory == null, "Join filter requires explicit probe filter channels");
        return probeFactory(operatorId, id, joinType, probeJoinChannels, ImmutableList.of(), probeOutputChannels);
    }

    public OperatorFactory probeFactory(
            int operatorId,
            PlanNodeId id,
            JoinType joinType,
            List<Integer> probeJoinChannels,
            List<Integer> probeFilterChannels,
            List<Integer> probeOutputChannels)
    {
        checkState(spillStorage == null, "A spilling join requires the probe types");
        return probeFactory(operatorId, id, joinType, ImmutableList.of(), probeJoinChannels, probeFilterChannels, probeOutputChannels);
    }

    /// A spilling join writes the probe rows of spilled partitions to runs of these types.
    public OperatorFactory probeFactory(
            int operatorId,
            PlanNodeId id,
            JoinType joinType,
            List<Type> probeTypes,
            List<Integer> probeJoinChannels,
            List<Integer> probeFilterChannels,
            List<Integer> probeOutputChannels)
    {
        return probeOperatorFactory(operatorId, id, probeLayout(joinType, probeTypes, probeJoinChannels, probeFilterChannels, probeOutputChannels), null);
    }

    /// A spilling join whose probe drivers cannot wait for each other, such as one driver per
    /// split, or a probe that also runs on another driver of its pipeline. Each probe diverts
    /// the rows of spilled partitions to one pool the task charges, and leaves at the end of its
    /// input. Once every probe has left, the one driver of the replay source joins the pool's
    /// rows and, for a RIGHT or FULL join, emits the unmatched build rows in place of the outer source.
    /// Bind the replay source as a branch of the probe pipeline that starts after the probe.
    public BranchProbe branchProbeFactories(
            int operatorId,
            PlanNodeId id,
            JoinType joinType,
            List<Type> probeTypes,
            List<Integer> probeJoinChannels,
            List<Integer> probeFilterChannels,
            List<Integer> probeOutputChannels,
            AggregatedMemoryContext taskMemory)
    {
        checkState(spillStorage != null, "A branch replay requires spill storage");
        ProbeLayout layout = probeLayout(joinType, probeTypes, probeJoinChannels, probeFilterChannels, probeOutputChannels);
        ProbeSpillPool pool = new ProbeSpillPool(
                this,
                taskMemory.newLocalMemoryContext(ProbeSpillPool.class.getSimpleName()),
                HashJoinOperator.runTypes(layout.outputs(), layout.load(), layout.types()));
        synchronized (this) {
            checkState(spillPool == null, "Probe already bound");
            spillPool = pool;
        }
        // Once no probe or replay reads the lookup, nothing reads the pool's rows
        probes.getFreeFuture().addListener(pool::discard, directExecutor());
        probes.retain();
        EndpointFactory<Source> replay = new EndpointFactory<>(
                operatorId,
                id,
                ReplayAndOuterSource.class.getSimpleName(),
                context -> createReplay(context, layout, pool),
                probes::release);
        return new BranchProbe(probeOperatorFactory(operatorId, id, layout, pool), replay);
    }

    /// The probe operators of a branch-replay join, and the source of its one replay driver
    public record BranchProbe(OperatorFactory probe, EndpointFactory<Source> replaySource)
    {
        public BranchProbe
        {
            requireNonNull(probe, "probe is null");
            requireNonNull(replaySource, "replaySource is null");
        }
    }

    /// Whether join keys of the type hash with the stock hash of their type and compare with its SQL
    /// equality, on both sides of the join and through spill. Equality makes a NULL or NaN key, or a
    /// map holding a NULL value, match nothing.
    static boolean isSupportedKeyType(Type type)
    {
        return type.equals(BIGINT) || type.equals(INTEGER) || type.equals(DATE) || type instanceof CharType || type instanceof VarcharType ||
                type.equals(BOOLEAN) || type.equals(UUID) || type.equals(REAL) || type.equals(DOUBLE) || type instanceof DecimalType ||
                (type instanceof MapType map && map.getValueType().isComparable());
    }

    // The probe channels in the probe operator's terms
    record ProbeLayout(JoinType joinType, int[] loadedKeys, int[] keys, int[] load, int[] outputs, List<Type> types) {}

    private ProbeLayout probeLayout(
            JoinType joinType,
            List<Type> probeTypes,
            List<Integer> probeJoinChannels,
            List<Integer> probeFilterChannels,
            List<Integer> probeOutputChannels)
    {
        checkArgument(probeJoinChannels.size() == buildJoinChannels.size(), "Probe and build key counts differ");
        checkArgument(probeFilterChannels.isEmpty() || filterFactory != null, "Probe filter channels require a join filter");
        checkArgument((joinType == FULL_OUTER || joinType == LOOKUP_OUTER) == outer, "Unsupported join type: %s", joinType);
        if (outer) {
            // As for a probe outer join, each probe row consults only the partition its keys hash to.
            // Every build row a probe matches, in a pair the join filter passes, is marked visited there.
            checkArgument(keyTypes.size() <= 3 && keyTypes.stream().allMatch(HashJoin::isSupportedKeyType), "Outer build join requires one to three keys of supported types");
            checkArgument(ImmutableSet.copyOf(probeJoinChannels).size() == buildJoinChannels.size(), "Outer build join requires distinct probe key channels");
        }
        if (joinType == FULL_OUTER) {
            // A filter would drop the probe rows the join pads
            checkArgument(collector.isEmpty(), "Full outer join does not support dynamic filters");
        }
        if (joinType == PROBE_OUTER) {
            // The lookup consults only the partition the probe keys hash to, and the cursor pads
            // each probe row once when no build row there matches and passes the join filter,
            // whatever the builder count.
            checkArgument(keyTypes.size() <= 3 && keyTypes.stream().allMatch(HashJoin::isSupportedKeyType), "Probe outer join requires one to three keys of supported types");
            checkArgument(ImmutableSet.copyOf(probeJoinChannels).size() == buildJoinChannels.size(), "Probe outer join requires distinct probe key channels");
            checkArgument(collector.isEmpty(), "Probe outer join does not support dynamic filters");
        }
        // Compact probe input layout: slots 0..F-1 hold probeFilterChannels in compiled
        // filter order, followed by remaining deduplicated join keys. For a zero-key join,
        // the synthetic constant key is appended right after probeFilterChannels.
        List<Integer> load = new ArrayList<>(probeFilterChannels.size() + probeJoinChannels.size());
        load.addAll(probeFilterChannels);
        List<Integer> remapped = new ArrayList<>(Math.max(1, probeJoinChannels.size()));
        if (isZeroKey()) {
            remapped.add(load.size());
        }
        else {
            for (int channel : probeJoinChannels) {
                int slot = load.indexOf(channel);
                if (slot < 0) {
                    slot = load.size();
                    load.add(channel);
                }
                remapped.add(slot);
            }
        }
        if (sortedSearch.isPresent()) {
            SortedSearchSpec spec = sortedSearch.get();
            for (ProbeBound bound : spec.bounds()) {
                checkArgument(bound.probeChannel() < load.size(), "Sorted bound probe channel out of range: %s", bound.probeChannel());
            }
        }
        return new ProbeLayout(joinType, Ints.toArray(remapped), Ints.toArray(probeJoinChannels), Ints.toArray(load), Ints.toArray(probeOutputChannels), ImmutableList.copyOf(probeTypes));
    }

    private OperatorFactory probeOperatorFactory(int operatorId, PlanNodeId id, ProbeLayout layout, @Nullable ProbeSpillPool pool)
    {
        return new OperatorFactory(operatorId, id, HashJoinOperator.class.getSimpleName(), context -> createProbe(() -> new HashJoinOperator(
                context,
                this,
                layout.joinType(),
                layout.loadedKeys(),
                layout.keys(),
                layout.load(),
                layout.outputs(),
                layout.types(),
                outputTypes,
                pool)));
    }

    private synchronized Operator createProbe(Supplier<Operator> factory)
    {
        checkState(probePipelines > 0, "Probe factory is closed");
        Operator probe = factory.get();
        probes.retain();
        probeOperators.retain();
        if (spillStorage != null) {
            unpublishedProbes++;
        }
        return probe;
    }

    public void noMoreProbes()
    {
        boolean last;
        synchronized (this) {
            if (primaryPipelineClosed) {
                return;
            }
            primaryPipelineClosed = true;
            last = --probePipelines == 0;
        }
        releaseProbeFactory(last);
    }

    /// Retain a probe-pipeline reference for a branch that shares this join's probe operator.
    /// Each branch driver still retains its own operator references until it closes.
    UncheckedCloseable addProbePipeline()
    {
        synchronized (this) {
            checkState(probePipelines > 0, "Probe factory is closed");
            probePipelines++;
        }
        var closed = new AtomicBoolean();
        return () -> {
            if (closed.compareAndSet(false, true)) {
                boolean last;
                synchronized (this) {
                    last = --probePipelines == 0;
                }
                releaseProbeFactory(last);
            }
        };
    }

    private void releaseProbeFactory(boolean last)
    {
        if (!last) {
            return;
        }
        probeOperators.release();
        probes.release();
        if (spillStorage != null) {
            probePublished(false, true);
        }
    }

    // A RIGHT or FULL probe has marked every build row it matched before it calls this.
    void probeClosed(boolean completed)
    {
        if (!completed) {
            incompleteProbe = true;
        }
        probeOperators.release();
        probes.release();
    }

    /// The one driver of a RIGHT or FULL join's outer pipeline emits each build row no probe of this task
    /// matched, with null probe columns. The factory and its source keep the build alive.
    public EndpointFactory<Source> outerFactory(int operatorId, PlanNodeId id, List<Type> probeOutputTypes)
    {
        checkState(outer, "Not an outer build join");
        List<Type> probeTypes = ImmutableList.copyOf(probeOutputTypes);
        synchronized (this) {
            outerFactoryCreated = true;
        }
        probes.retain();
        return new EndpointFactory<>(operatorId, id, LookupOuterSource.class.getSimpleName(), context -> createOuter(context, probeTypes), this::closeOuterFactory);
    }

    private void closeOuterFactory()
    {
        boolean neverCreated;
        synchronized (this) {
            neverCreated = !outerCreated;
        }
        if (spillStorage != null && neverCreated) {
            finishOuterDrain(null);
        }
        probes.release();
    }

    private synchronized Source createOuter(ExecutionContext context, List<Type> probeOutputTypes)
    {
        checkState(!outerCreated, "Too many outer drivers");
        outerCreated = true;
        probes.retain();
        return new LookupOuterSource(this, context, probeOutputTypes);
    }

    private synchronized Source createReplay(ExecutionContext context, ProbeLayout layout, ProbeSpillPool pool)
    {
        checkState(!outerCreated, "Too many replay drivers");
        ReplayAndOuterSource source = new ReplayAndOuterSource(this, context, layout, pool);
        outerCreated = true;
        probes.retain();
        return source;
    }

    // Each partition finishes synchronous local filter delivery and obtains
    // its final lookup reservation before counting towards this signal.
    ListenableFuture<Void> localBuildReady()
    {
        return nonCancellationPropagating(ready);
    }

    // A probe scan that waits for the build opens its reader once the tables are lent, as stock opens
    // the probe after the build. Like a lookup, it asks for the tables once the build is ready. A built
    // partition never lends once every probe has closed, so the gate then opens without the tables.
    // An abandoned build cancels it.
    ListenableFuture<Void> localTablesLent()
    {
        SettableFuture<Void> gate = SettableFuture.create();
        ready.addListener(() -> {
            if (ready.isCancelled()) {
                gate.cancel(false);
                return;
            }
            firstLookup.set(null);
            lent.addListener(() -> {
                if (lent.isCancelled()) {
                    gate.cancel(false);
                }
                else {
                    gate.set(null);
                }
            }, directExecutor());
            probes.getFreeFuture().addListener(() -> gate.set(null), directExecutor());
        }, directExecutor());
        return nonCancellationPropagating(gate);
    }

    synchronized void pruneInputWhenEmpty(ExecutionContext context)
    {
        if (emptyLookup != null) {
            context.pruneInputWhen(emptyLookup);
        }
    }

    synchronized boolean isLookupEmpty()
    {
        return emptyLookup != null && emptyLookup.isDone();
    }

    HashJoinTables lookup(ExecutionContext context)
    {
        context.await(ready, OPERATOR);
        firstLookup.set(null);
        context.await(lent, OPERATOR);
        return lentTables();
    }

    // A fresh view of the lent tables, once all are lent
    synchronized HashJoinTables lentTables()
    {
        checkState(!tablesDestroyed, "Join tables are destroyed");
        UnchainedJoinTable[] view = new UnchainedJoinTable[partitionCount];
        for (int partition = 0; partition < partitionCount; partition++) {
            view[partition] = slots[partition].table;
        }
        return new HashJoinTables(view, router, partitionCount > 1, 0, outputTypes.size(), lentRowCount, sharedPackedFormat);
    }

    // A reusable view backed by a probe driver's currently pinned tables for one compute step
    HashJoinTables pinnedView(UnchainedJoinTable[] pinnedTables)
    {
        checkArgument(pinnedTables.length == partitionCount, "Expected %s partition slots, got %s", partitionCount, pinnedTables.length);
        return new HashJoinTables(pinnedTables, router, partitionCount > 1, 0, outputTypes.size(), lentRowCount, sharedPackedFormat);
    }

    int partitionCount()
    {
        return partitionCount;
    }

    boolean isZeroKey()
    {
        return buildJoinChannels.isEmpty();
    }

    boolean usesSharedGather()
    {
        return sharedPackedFormat != null;
    }

    boolean capturesPackedPointers()
    {
        return sharedPackedFormat != null && sharedPackedFormat.canGatherFromCapturedPointer();
    }

    // Mid-probe eviction stays off for outer joins and for nondeterministic filters, which a replayed probe row would evaluate again.
    boolean canEvictMidProbe()
    {
        return !outer && deterministicFilter && spillStorage != null;
    }

    boolean isPartitionResident(int partition)
    {
        return slots[partition].isResident();
    }

    @VisibleForTesting
    synchronized UnchainedJoinTable lentTable(int partition)
    {
        return slots[partition].table;
    }

    @Nullable
    UnchainedJoinTable tryPinPartition(int partition)
    {
        return slots[partition].tryPin();
    }

    // Unpins a partition after a compute step, returning true if this dropped the last pin
    // on an EVICTING slot so the caller must finish Phase 2 (or close the spill mark on unwind)
    // once all pins held by the step are released.
    boolean unpinPartition(int partition)
    {
        return slots[partition].unpin();
    }

    void closeEvictionMark(int partition)
    {
        slots[partition].closeEvictionMark();
    }

    void finishEviction(int partition, ExecutionContext context, OperatorMemory operatorMemory, SpillRunMetrics metrics)
    {
        tryCompleteEviction(slots[partition], context, operatorMemory, metrics);
    }

    long reclaimableResidentBytes()
    {
        if (!canEvictMidProbe() || tablesDestroyed) {
            return 0;
        }
        long bytes = 0;
        for (PartitionSlot slot : slots) {
            bytes += slot.reclaimableBytes();
        }
        return bytes;
    }

    // Reclaim lent INNER/LEFT partitions largest-first. Unpinned partitions evict immediately
    // under a headroom ticket; if the largest candidate is pinned, Phase 1 marks it EVICTING
    // with an active spill mark so the last unpinner finishes Phase 2.
    long reclaimPartitions(long targetBytes, ExecutionContext context, OperatorMemory operatorMemory, SpillRunMetrics metrics)
    {
        if (!canEvictMidProbe() || targetBytes <= 0 || tablesDestroyed) {
            return 0;
        }
        long freed = 0;
        while (freed < targetBytes) {
            PartitionSlot candidate = largestEvictableSlot();
            if (candidate == null) {
                return freed;
            }
            if (PartitionSlot.phase(candidate.state.get()) == PartitionSlot.EVICTING) {
                freed += tryCompleteEviction(candidate, context, operatorMemory, metrics);
                continue;
            }
            // Opening beginSpill() before the CAS keeps the budget from seeing 0 reclaimable and
            // 0 outstanding between Phase 1 and the unpinner's Phase 2.
            UncheckedCloseable mark = context.spillRuntime().beginSpill();
            long after = candidate.tryMarkEvicting();
            if (after == PartitionSlot.CAS_FAILED) {
                mark.close();
                continue;
            }
            hasSpilledOrEvicted = true;
            candidate.attachEvictionMark(mark);
            if (PartitionSlot.phase(after) == PartitionSlot.EVICTING_CLAIMED) {
                freed += completeClaimedEviction(candidate, context, operatorMemory, metrics);
                continue;
            }
            // Pins are held only for a bounded CPU step (never across a wait), so if any remain
            // the last unpinner runs Phase 2 and closes the spill mark promptly.
            if (candidate.state.get() == PartitionSlot.pack(PartitionSlot.EVICTING, 0)) {
                freed += tryCompleteEviction(candidate, context, operatorMemory, metrics);
                continue;
            }
            return freed;
        }
        return freed;
    }

    @Nullable
    private PartitionSlot largestEvictableSlot()
    {
        PartitionSlot best = null;
        long bestBytes = 0;
        long unpinnedEvicting = PartitionSlot.pack(PartitionSlot.EVICTING, 0);
        for (PartitionSlot slot : slots) {
            if (!slot.evictable) {
                continue;
            }
            long current = slot.state.get();
            if ((PartitionSlot.phase(current) == PartitionSlot.RESIDENT || current == unpinnedEvicting) && slot.residentBytes > bestBytes) {
                best = slot;
                bestBytes = slot.residentBytes;
            }
        }
        return best;
    }

    private long tryCompleteEviction(
            PartitionSlot slot,
            ExecutionContext context,
            OperatorMemory operatorMemory,
            SpillRunMetrics metrics)
    {
        if (!slot.tryClaimEvicting()) {
            return 0;
        }
        // Ensure a spill mark is open while writing even if an earlier unwind closed the Phase 1 mark
        if (slot.evictSpillMark.get() == PartitionSlot.DONE_MARK) {
            UncheckedCloseable mark = context.spillRuntime().beginSpill();
            try {
                return completeClaimedEviction(slot, context, operatorMemory, metrics);
            }
            finally {
                mark.close();
            }
        }
        return completeClaimedEviction(slot, context, operatorMemory, metrics);
    }

    private long completeClaimedEviction(
            PartitionSlot slot,
            ExecutionContext context,
            OperatorMemory operatorMemory,
            SpillRunMetrics metrics)
    {
        UnchainedJoinTable table = requireNonNull(slot.table, "Evicting slot has no table");
        LocalMemoryContext partitionMemory = requireNonNull(slot.memory, "Evicting slot has no memory context");
        long freedBytes = partitionMemory.getBytes();
        var queryId = context.queryId();
        long startNanos = System.nanoTime();
        boolean completed = false;
        try {
            try (MaintenanceHeadroom.Ticket ticket = operatorMemory.acquireHeadroom(MIN_SPILL_WRITE_BYTES, MAX_SPILL_WRITE_BYTES);
                    SlabRunWriter writer = SlabRunWriter.create(spillStorage, queryId, ticket.bytes(), context)) {
                JoinSlabRunCodec.writeFinalized(writer, table);
                SpillRunHandle run = writer.seal();
                registerRun(run);
                synchronized (this) {
                    // A partition that spilled during build lends an empty table, which never evicts
                    SpilledRuns spilled = spilledRuns.put(slot.partition, SpilledRuns.finalized(run, table.format()));
                    verify(spilled == null, "Evicted partition %s already has runs", slot.partition);
                    hasSpilledOrEvicted = true;
                }
                metrics.recordSpillSince(startNanos, run);
                metrics.recordReclaim(context.control().reclaimPriority());
                context.setLatestMetrics(metrics.getMetrics());
                // Release table and lower the join-owned partition charge before closing the ticket
                slot.clear();
                table.release();
                partitionMemory.close();
                slot.state.set(PartitionSlot.pack(PartitionSlot.EVICTED, 0));
                completed = true;
            }
            return freedBytes;
        }
        finally {
            boolean destroyed = false;
            if (!completed) {
                synchronized (this) {
                    destroyed = tablesDestroyed;
                    if (destroyed) {
                        slot.clear();
                        slot.state.set(PartitionSlot.pack(PartitionSlot.DESTROYED, 0));
                    }
                    else {
                        slot.state.set(PartitionSlot.pack(PartitionSlot.EVICTING, 0));
                    }
                }
            }
            if (destroyed) {
                // Close LIFO: release table and partition memory before closing the spill mark
                try (UncheckedCloser closer = UncheckedCloser.create()) {
                    closer.register(slot::closeEvictionMark);
                    closer.register(partitionMemory::close);
                    closer.register(table::release);
                }
            }
            else {
                slot.closeEvictionMark();
            }
        }
    }

    // One lend entry point taking ownership of a partition's finalized table and its task-scoped
    // memory context. After this returns, the lender holds nothing and may finish.
    void lend(int partition, UnchainedJoinTable table, LocalMemoryContext partitionMemory, long reservedBytes)
    {
        checkState(
                partitionMemory.getBytes() == reservedBytes,
                "Lent partition %s memory %s does not match reserved %s",
                partition,
                partitionMemory.getBytes(),
                reservedBytes);
        synchronized (this) {
            if (!tablesDestroyed) {
                PartitionSlot slot = slots[partition];
                checkState(PartitionSlot.phase(slot.state.get()) == PartitionSlot.UNLENT, "Partition %s is already lent", partition);
                slot.table = table;
                slot.memory = partitionMemory;
                slot.residentBytes = reservedBytes;
                slot.evictable = canEvictMidProbe() && table.rowCount() > 0 && reservedBytes > 0;
                slot.state.set(PartitionSlot.pack(PartitionSlot.RESIDENT, 0));
                lentRowCount += table.rowCount();
                return;
            }
        }
        table.release();
        partitionMemory.close();
    }

    // Nothing reads the lent tables any more: every probe has closed its view, or the build was abandoned
    void destroyTables()
    {
        List<UnchainedJoinTable> released = new ArrayList<>();
        List<LocalMemoryContext> memories = new ArrayList<>();
        List<UncheckedCloseable> marks = new ArrayList<>();
        synchronized (this) {
            if (tablesDestroyed) {
                return;
            }
            tablesDestroyed = true;
            for (PartitionSlot slot : slots) {
                if (!slot.tryMarkDestroyed()) {
                    // Phase 2 owns table/memory and frees both on completion or unwind
                    continue;
                }
                if (slot.table != null) {
                    released.add(slot.table);
                }
                if (slot.memory != null) {
                    memories.add(slot.memory);
                }
                slot.clear();
                UncheckedCloseable mark = slot.takeEvictionMark();
                if (mark != null) {
                    marks.add(mark);
                }
            }
        }
        released.forEach(UnchainedJoinTable::release);
        // UncheckedCloser closes LIFO: close partition memories first so bytes free before endSpill()
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            for (UncheckedCloseable mark : marks) {
                closer.register(mark);
            }
            for (LocalMemoryContext memory : memories.reversed()) {
                closer.register(memory::close);
            }
        }
    }

    synchronized void firstRowStaged()
    {
        // Even a null key occupies a lookup position. Later splits need
        // no listener while this partition is still building.
        emptyLookup = null;
    }

    // A spilled partition has rows even though it lends an empty lookup
    void partitionFinished(boolean empty)
    {
        boolean filterOnly;
        SettableFuture<Void> proof;
        synchronized (this) {
            if (buildFinished) {
                return;
            }
            // An empty lookup has no rows in any lent table
            if (!empty) {
                emptyLookup = null;
            }
            if (++finishedPartitions != partitionCount) {
                return;
            }
            buildFinished = true;
            filterOnly = probes.getFreeFuture().isDone();
            proof = emptyLookup;
        }

        if (filterOnly) {
            // Only the scans that wait for the build remain, and a cancel would fail one still parked.
            // Staging may have stopped early, so the domain they see can be incomplete. That is harmless:
            // their rows reach no live consumer, because the probe readers are gone, and each released
            // scan stops through downstream-finished. Ready here does not mean the domain is complete.
            ready.set(null);
            return;
        }
        // A scan can resume inside a direct readiness listener. Make the
        // proof visible before waking it, after winning against abandonment.
        if (proof != null) {
            proof.set(null);
        }
        ready.set(null);
    }

    // A partition has lent its lookup, or never will, so its runs are final. The
    // last fixes the pre-probe spilled partitions before any probe takes the lookup.
    void partitionLent(int partition, List<SpillRunHandle> runs, @Nullable JoinRowFormat runFormat)
    {
        UnchainedJoinTable releasedEmpty = null;
        LocalMemoryContext releasedMemory = null;
        boolean last;
        synchronized (this) {
            if (!runs.isEmpty()) {
                spilledRuns.put(partition, SpilledRuns.staging(runs, runFormat));
                hasSpilledOrEvicted = true;
                if (!outer) {
                    PartitionSlot slot = slots[partition];
                    if (PartitionSlot.phase(slot.state.get()) == PartitionSlot.RESIDENT) {
                        releasedEmpty = slot.table;
                        releasedMemory = slot.memory;
                        slot.clear();
                        slot.state.set(PartitionSlot.pack(PartitionSlot.EVICTED, 0));
                    }
                }
            }
            last = ++lentPartitions == partitionCount;
            if (last) {
                sharedPackedFormat = computeSharedPackedFormatLocked();
                if (!canEvictMidProbe()) {
                    spilledPartitions = buildSpilledPartitionsLocked();
                }
            }
        }
        if (releasedEmpty != null) {
            releasedEmpty.release();
        }
        if (releasedMemory != null) {
            releasedMemory.close();
        }
        if (last) {
            lent.set(null);
        }
    }

    // Too few build drivers, or one that ends before its partition is lent, abandon the build, even
    // once every partition is built. Only a build that had not finished leaves its domains incomplete.
    void abandonBuild(boolean probesFinished)
    {
        boolean wasBuildFinished;
        synchronized (this) {
            if (abandoned) {
                return;
            }
            abandoned = true;
            wasBuildFinished = buildFinished;
            buildFinished = true;
            emptyLookup = null;
        }
        // Wake probes and release any partitions already completed by siblings.
        ready.cancel(false);
        lent.cancel(false);
        destroyTables();
        residentTablesReleased.cancel(false);
        stopBuild.set(null);
        // Finalizers wake even when short-circuit is off, and producers stop staging. A partition
        // shard closed before it finished never contributes, so no partial domain is published.
        stagingDone.set(null);
        discardStaging();
        closePartitionShards();
        ProbeSpillPool pool = spillPool;
        if (pool != null) {
            pool.discard();
        }
        if (probesFinished && !wasBuildFinished) {
            collector.ifPresent(JoinDomainCollector::abandon);
        }
        // Last, so a failed delete skips nothing else
        deleteRuns();
    }

    boolean isSpillable()
    {
        return spillStorage != null;
    }

    SpillStorage spillStorage()
    {
        checkState(spillStorage != null, "Join does not spill");
        return spillStorage;
    }

    boolean isHashRouted()
    {
        return router.isHashRouted();
    }

    @VisibleForTesting
    int routeBits()
    {
        return router.routeBits();
    }

    /// Routes {@code [0, count)} to partition indices in {@code partitions}, writing
    /// {@code nullPartition} for any NULL key when {@code nullPartition < 0} or on a single-column
    /// key (composite build keys spread by their non-null columns' hash bits). When
    /// {@link #isHashRouted()} is true, {@code hashes} receives the table key hashes so callers
    /// can reuse them without rehashing.
    void routeKeys(Block[] keyBlocks, int count, @Nullable long[] hashes, int[] partitions, int nullPartition)
    {
        router.route(keyBlocks, count, hashes, partitions, nullPartition);
    }

    @GuardedBy("this")
    @Nullable
    private JoinRowFormat computeSharedPackedFormatLocked()
    {
        JoinRowFormat shared = null;
        for (PartitionSlot slot : slots) {
            UnchainedJoinTable table = slot.table;
            if (table == null || table.rowCount() == 0) {
                continue;
            }
            JoinRowFormat format = table.format();
            if (!format.packed() || (shared != null && !shared.sameRecordLayout(format))) {
                return null;
            }
            shared = format;
        }
        return shared;
    }

    HashJoinTables tables(UnchainedJoinTable[] view, boolean partitioned, int onlyPartition)
    {
        return new HashJoinTables(view, router, partitioned, onlyPartition, outputTypes.size());
    }

    /// Per-driver compiled join filter evaluating build filter pages in place, or null without one
    @Nullable
    InternalJoinFilterFunction createDriverFilter(ConnectorSession session)
    {
        return filterFactory == null ? null : filterFactory.create(session);
    }

    /// Per-driver sorted-link bound evaluator, or null when build chains are unsorted
    @Nullable
    SortedSearch sortedSearch(ConnectorSession session)
    {
        return sortedSearch.map(spec -> new SortedSearch(spec, buildTypes.get(spec.sortBuildChannel()), session)).orElse(null);
    }

    /// True once any partition spilled during build or started mid-probe eviction.
    boolean hasSpilledOrEvicted()
    {
        return hasSpilledOrEvicted;
    }

    /// The build partitions that spilled or were evicted, in partition order.
    /// For FULL joins, valid once a probe has the lookup; for INNER/LEFT joins, valid once
    /// every probe has published.
    synchronized List<SpilledPartition> spilledPartitions()
    {
        return spilledPartitions;
    }

    /// A probe has sealed and registered its runs, or will write none. A
    /// participant waits for every probe (and for outer joins, resident table drain)
    /// and then replays each spilled partition.
    void probePublished(boolean participant, boolean liveCompleted)
    {
        boolean published;
        boolean releaseResident = false;
        Throwable failure = null;
        synchronized (this) {
            checkState(unpublishedProbes > 0, "Every probe has published");
            if (!liveCompleted) {
                incompleteProbe = true;
            }
            if (participant) {
                replayParticipants++;
            }
            published = --unpublishedProbes == 0;
            if (published) {
                allProbesPublished = true;
                if (canEvictMidProbe()) {
                    for (PartitionSlot slot : slots) {
                        checkState(
                                PartitionSlot.phase(slot.state.get()) != PartitionSlot.EVICTING_CLAIMED,
                                "Partition %s eviction still claimed after every probe published",
                                slot.partition);
                    }
                    spilledPartitions = buildSpilledPartitionsLocked();
                }
                // Non-outer joins (and tests without an outer/branch replay driver) have no outer
                // source draining resident tables before replay.
                if (!outer || (!outerFactoryCreated && spillPool == null)) {
                    outerDrainDone = true;
                }
                releaseResident = outerDrainDone;
                failure = outerDrainFailure;
            }
        }
        if (published) {
            if (releaseResident) {
                completeResidentTablesRelease(failure);
            }
            probesPublished.set(null);
        }
    }

    // Resident tables can be destroyed only after both all live probes have published (and dropped
    // their lookup references) and the outer source has finished draining, stopped, or closed.
    void finishOuterDrain(@Nullable Throwable failure)
    {
        boolean release;
        Throwable recordedFailure;
        synchronized (this) {
            if (outerDrainDone) {
                return;
            }
            outerDrainDone = true;
            if (failure != null) {
                outerDrainFailure = failure;
            }
            release = allProbesPublished;
            recordedFailure = outerDrainFailure;
        }
        if (release) {
            completeResidentTablesRelease(recordedFailure);
        }
    }

    private void completeResidentTablesRelease(@Nullable Throwable failure)
    {
        destroyTables();
        if (failure != null) {
            residentTablesReleased.setException(failure);
        }
        else {
            residentTablesReleased.set(null);
        }
    }

    ListenableFuture<Void> replayReady()
    {
        return nonCancellationPropagating(residentTablesReleased);
    }

    @GuardedBy("this")
    private List<SpilledPartition> buildSpilledPartitionsLocked()
    {
        ImmutableList.Builder<SpilledPartition> spilled = ImmutableList.builder();
        SpilledPartition previous = null;
        for (Map.Entry<Integer, SpilledRuns> entry : spilledRuns.entrySet()) {
            previous = new SpilledPartition(this, entry.getKey(), entry.getValue(), previous);
            spilled.add(previous);
        }
        return spilled.build();
    }

    ListenableFuture<Void> probesPublished()
    {
        return nonCancellationPropagating(probesPublished);
    }

    // The last participant to release a partition completes it
    boolean releaseReplay(SpilledPartition partition)
    {
        return partition.release(replayParticipants(), true);
    }

    private synchronized int replayParticipants()
    {
        checkState(unpublishedProbes == 0, "Replay has not started");
        return replayParticipants;
    }

    /// A participant that closes before the replay starts withdraws. Later, it
    /// releases each partition it has not replayed, without joining its rows.
    void leaveReplay(int replayed)
    {
        List<SpilledPartition> remaining;
        int participants;
        synchronized (this) {
            if (unpublishedProbes > 0) {
                replayParticipants--;
                return;
            }
            remaining = spilledPartitions.subList(replayed, spilledPartitions.size());
            participants = replayParticipants;
        }
        // Release in partition order, each even if completing an earlier one fails.
        // The closer closes in reverse, so register the last partition first.
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            for (SpilledPartition partition : remaining.reversed()) {
                closer.register(() -> {
                    if (partition.release(participants, false)) {
                        partition.complete();
                    }
                });
            }
        }
    }

    // A run sealed after the join ended has no reader
    void registerRun(SpillRunHandle run)
    {
        synchronized (this) {
            if (!runsDeleted) {
                runs.add(run);
                return;
            }
        }
        spillStorage.deleteRun(run);
    }

    void deleteRun(SpillRunHandle run)
    {
        synchronized (this) {
            runs.remove(run);
        }
        spillStorage.deleteRun(run);
    }

    // Once the join ends or its build is abandoned, nothing reads the remaining runs
    private void deleteRuns()
    {
        if (spillStorage == null) {
            return;
        }
        List<SpillRunHandle> remaining;
        synchronized (this) {
            runsDeleted = true;
            remaining = ImmutableList.copyOf(runs);
            runs.clear();
        }
        // A failed delete does not stop the others
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            for (SpillRunHandle run : remaining) {
                closer.register(() -> spillStorage.deleteRun(run));
            }
        }
    }

    // Reads a spilled partition's runs and builds its table. The run headers give the build's
    // peak, which counts the reloaded rows, so the partition reserves it before it reads a row.
    UnchainedJoinTable loadLookup(SpilledRuns spilled, ExecutionContext context, LocalMemoryContext memory, Allocation readBuffer, SpillRunMetrics metrics)
    {
        if (spilled.finalized()) {
            return loadFinalizedLookup(spilled, context, memory, readBuffer, metrics);
        }
        // A partition's sink writes one segment to each run
        List<JoinSlabRunCodec.Header> headers = new ArrayList<>(spilled.runs().size());
        for (SpillRunHandle run : spilled.runs()) {
            headers.add(readRun(run, context, readBuffer, HashJoin::readSegmentHeader));
        }
        context.await(memory.setBytes(UnchainedJoinTable.Builder.finalizePeakBytes(headers, spilled.format(), MAX_PACKED_CHUNKS, outer, sortBuildChannel != NO_SORT_CHANNEL)), MEMORY);
        long startNanos = System.nanoTime();
        long uncompressedBytes = 0;
        List<UnchainedJoinTable.StagedRows> segments = new ArrayList<>(spilled.runs().size());
        UnchainedJoinTable table;
        try {
            for (SpillRunHandle run : spilled.runs()) {
                segments.add(readRun(run, context, readBuffer, reader -> JoinSlabRunCodec.readStaging(reader, readSegmentHeader(reader), spilled.format())));
                metrics.recordRunRead(run);
                uncompressedBytes += run.uncompressedBytes();
            }
            metrics.recordUnspillSince(startNanos, uncompressedBytes);
            createFilter(context.session().toConnectorSession());
            table = UnchainedJoinTable.Builder.build(segments, spilled.format(), router.routeBits(), MAX_PACKED_CHUNKS, outer, sortBuildChannel, sortTypeOperators);
        }
        catch (Throwable t) {
            // Frees only what the build has not consumed
            segments.forEach(UnchainedJoinTable.StagedRows::release);
            throw t;
        }
        memory.setBytes(table.retainedSizeInBytes());
        return table;
    }

    // An evicted partition's run holds its finished table. Its header gives the records and index
    // the read allocates, so the partition reserves them before it reads a row.
    private UnchainedJoinTable loadFinalizedLookup(SpilledRuns spilled, ExecutionContext context, LocalMemoryContext memory, Allocation readBuffer, SpillRunMetrics metrics)
    {
        SpillRunHandle run = spilled.runs().getFirst();
        long startNanos = System.nanoTime();
        UnchainedJoinTable table = readRun(run, context, readBuffer, reader -> {
            JoinSlabRunCodec.Header header = readSegmentHeader(reader);
            checkState(header.kind() == JoinSlabRunCodec.Kind.FINALIZED, "Expected finalized slab run header");
            long peakBytes = addExact(
                    header.allocatedBytes(),
                    UnchainedJoinTable.fromRecordsAdditionalBytes(header, outer, sortBuildChannel != NO_SORT_CHANNEL));
            context.await(memory.setBytes(peakBytes), MEMORY);
            return JoinSlabRunCodec.readFinalized(reader, header, spilled.format(), router.routeBits(), outer, sortBuildChannel, sortTypeOperators);
        });
        memory.setBytes(table.retainedSizeInBytes());
        metrics.recordRunRead(run);
        metrics.recordUnspillSince(startNanos, run.uncompressedBytes());
        return table;
    }

    private <T> T readRun(SpillRunHandle run, ExecutionContext context, Allocation readBuffer, Function<SlabRunReader, T> read)
    {
        readBuffer.reserve(SPILL_BUFFER_BYTES);
        try (SlabRunReader reader = SlabRunReader.open(spillStorage, run, SPILL_BUFFER_BYTES, context)) {
            return read.apply(reader);
        }
        finally {
            readBuffer.release();
        }
    }

    private static JoinSlabRunCodec.Header readSegmentHeader(SlabRunReader reader)
    {
        JoinSlabRunCodec.Header header = JoinSlabRunCodec.readHeader(reader);
        checkState(header != null, "Build run holds no segment");
        return header;
    }

    // The builder of one partition's table. It reports nothing as it allocates: its caller
    // reserves from its projections before it grows.
    UnchainedJoinTable.Builder newBuilder()
    {
        return new UnchainedJoinTable.Builder(
                strategyCompiler,
                tableBuildTypes,
                tableBuildJoinChannels,
                buildFilterChannels,
                buildOutputChannels,
                0,
                router.routeBits(),
                WIDE_VAR_THRESHOLD,
                sortBuildChannel,
                sortTypeOperators);
    }

    // As the stock lookup does, a filter that cannot be created fails the build
    void createFilter(ConnectorSession session)
    {
        if (filterFactory != null) {
            filterFactory.create(session);
        }
    }

    // Adapts legacy JoinFilterFunctionFactory test callers (which expect full buildTypes pages
    // addressed via a LongArrayList) onto compact pre-materialized build filter pages.
    private static DirectFilterFactory adaptLegacyFilter(JoinFilterFunctionFactory factory, List<Type> buildTypes, List<Integer> buildFilterChannels)
    {
        List<Type> types = ImmutableList.copyOf(buildTypes);
        List<Integer> filterChannels = ImmutableList.copyOf(buildFilterChannels);
        return session -> {
            factory.create(session, new LongArrayList(), ImmutableList.of());
            return new InternalJoinFilterFunction()
            {
                @Nullable
                private Page lastLeftPage;
                @Nullable
                private JoinFilterFunction lastFunction;

                @Override
                public boolean filter(int leftPosition, Page leftPage, int rightPosition, Page rightPage)
                {
                    if (leftPage != lastLeftPage) {
                        int count = leftPage.getPositionCount();
                        Block[] blocks = new Block[types.size()];
                        for (int i = 0; i < filterChannels.size(); i++) {
                            blocks[filterChannels.get(i)] = leftPage.getBlock(i);
                        }
                        for (int channel = 0; channel < blocks.length; channel++) {
                            if (blocks[channel] == null) {
                                blocks[channel] = RunLengthEncodedBlock.create(types.get(channel), null, count);
                            }
                        }
                        LongArrayList addresses = new LongArrayList(count);
                        for (int i = 0; i < count; i++) {
                            addresses.add(i);
                        }
                        lastFunction = factory.create(session, addresses, ImmutableList.of(new Page(count, blocks)));
                        lastLeftPage = leftPage;
                    }
                    return lastFunction.filter(leftPosition, rightPosition, rightPage);
                }
            };
        };
    }

    static BlockBuilder[] blockBuilders(PageBuilder pageBuilder, int channelCount)
    {
        BlockBuilder[] builders = new BlockBuilder[channelCount];
        for (int channel = 0; channel < channelCount; channel++) {
            builders[channel] = pageBuilder.getBlockBuilder(channel);
        }
        return builders;
    }

    // A view of the stored columns, valid during this call only. Staging reads no other column.
    // A zero-key join appends one run-length-encoded constant key block after the real build columns.
    Page storedColumns(Batch input)
    {
        int count = input.positionCount();
        Block[] loaded = storedChannels.length == 0 ? EMPTY_BLOCKS : input.blocks(storedChannels);
        Block[] blocks = new Block[tableBuildTypes.size()];
        Block filler = isZeroKey() ? zeroKeyBlock(count) : loaded[0];
        Arrays.fill(blocks, filler);
        for (int i = 0; i < storedChannels.length; i++) {
            blocks[storedChannels[i]] = loaded[i];
        }
        if (isZeroKey()) {
            blocks[buildTypes.size()] = filler;
        }
        return new Page(count, blocks);
    }

    // Lock-free per-partition residency and pin state, keyed by partition index.
    // The state word packs lifecycle phase in the high 32 bits and active compute-step pins
    // in the low 32 bits so tryPin, unpin, and Phase 1/2 transitions are atomic without locks.
    private static final class PartitionSlot
    {
        static final int UNLENT = 0;
        static final int RESIDENT = 1;
        static final int EVICTING = 2;
        static final int EVICTING_CLAIMED = 3;
        static final int EVICTED = 4;
        static final int DESTROYED = 5;
        static final long CAS_FAILED = -1L;

        private static final int STATE_SHIFT = 32;
        private static final long PIN_MASK = 0xFFFF_FFFFL;
        static final UncheckedCloseable DONE_MARK = () -> {};

        final int partition;
        final AtomicLong state = new AtomicLong(pack(UNLENT, 0));
        final AtomicReference<UncheckedCloseable> evictSpillMark = new AtomicReference<>();
        @Nullable
        volatile UnchainedJoinTable table;
        @Nullable
        LocalMemoryContext memory;
        volatile long residentBytes;
        volatile boolean evictable;

        PartitionSlot(int partition)
        {
            this.partition = partition;
        }

        static long pack(int phase, int pins)
        {
            return ((long) phase << STATE_SHIFT) | (pins & PIN_MASK);
        }

        static int phase(long word)
        {
            return (int) (word >>> STATE_SHIFT);
        }

        static int pins(long word)
        {
            return (int) word;
        }

        boolean isResident()
        {
            return phase(state.get()) == RESIDENT;
        }

        @Nullable
        UnchainedJoinTable tryPin()
        {
            while (true) {
                long current = state.get();
                if (phase(current) != RESIDENT) {
                    return null;
                }
                if (state.compareAndSet(current, current + 1)) {
                    return table;
                }
            }
        }

        // Returns true only for the thread that drops pins from 1 to 0 on an EVICTING slot
        boolean unpin()
        {
            long after = state.decrementAndGet();
            verify(pins(after) >= 0, "Partition %s pin count underflow", partition);
            return phase(after) == EVICTING && pins(after) == 0;
        }

        // Atomically claims ownership for destroyTables(), or returns false if Phase 2 already owns the slot
        boolean tryMarkDestroyed()
        {
            while (true) {
                long current = state.get();
                if (phase(current) == EVICTING_CLAIMED) {
                    return false;
                }
                if (state.compareAndSet(current, pack(DESTROYED, 0))) {
                    return true;
                }
            }
        }

        // Claims immediately when unpinned so destroyTables() cannot race with Phase 2
        long tryMarkEvicting()
        {
            while (true) {
                long current = state.get();
                if (phase(current) != RESIDENT) {
                    return CAS_FAILED;
                }
                int pins = pins(current);
                long next = pack(pins == 0 ? EVICTING_CLAIMED : EVICTING, pins);
                if (state.compareAndSet(current, next)) {
                    return next;
                }
            }
        }

        boolean tryClaimEvicting()
        {
            return state.compareAndSet(pack(EVICTING, 0), pack(EVICTING_CLAIMED, 0));
        }

        long reclaimableBytes()
        {
            if (!evictable) {
                return 0;
            }
            long current = state.get();
            int phase = phase(current);
            if (phase == RESIDENT) {
                return residentBytes;
            }
            if (phase == EVICTING && pins(current) == 0 && evictSpillMark.get() == DONE_MARK) {
                return residentBytes;
            }
            return 0;
        }

        void attachEvictionMark(UncheckedCloseable mark)
        {
            if (!evictSpillMark.compareAndSet(null, mark)) {
                mark.close();
            }
        }

        @Nullable
        UncheckedCloseable takeEvictionMark()
        {
            UncheckedCloseable mark = evictSpillMark.getAndSet(DONE_MARK);
            return mark == DONE_MARK ? null : mark;
        }

        void clear()
        {
            table = null;
            memory = null;
            residentBytes = 0;
            evictable = false;
        }

        void closeEvictionMark()
        {
            UncheckedCloseable mark = takeEvictionMark();
            if (mark != null) {
                mark.close();
            }
        }
    }
}
