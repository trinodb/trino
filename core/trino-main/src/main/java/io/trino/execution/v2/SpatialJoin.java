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
import com.google.common.collect.ImmutableMap;
import com.google.common.primitives.Ints;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.geospatial.Rectangle;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.PagesIndex;
import io.trino.operator.PagesSpatialIndex;
import io.trino.operator.PagesSpatialIndexSupplier;
import io.trino.operator.ReferenceCount;
import io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate;
import io.trino.operator.SpatialRTreeBuilder;
import io.trino.plugin.base.util.UncheckedCloseable;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.type.Type;
import io.trino.sql.gen.JoinFilterFunctionCompiler.JoinFilterFunctionFactory;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.SpatialJoinNode;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getDone;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.SystemSessionProperties.isJoinShortCircuitEnabled;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.operator.project.PageProcessor.MAX_BATCH_SIZE;
import static io.trino.sql.planner.plan.SpatialJoinNode.Type.LEFT;
import static java.lang.Math.addExact;
import static java.util.Objects.requireNonNull;

/// An INNER or LEFT spatial join of any number of probe splits with the R-tree
/// index of one build driver. The index keeps only the build columns the join
/// outputs, filters on, or reads a radius from.
public final class SpatialJoin
{
    // The factory's reference spans gaps between scheduled probes.
    private final ReferenceCount probes = new ReferenceCount(1);
    private volatile SettableFuture<PagesSpatialIndexSupplier> index = SettableFuture.create();

    private final SpatialJoinNode.Type joinType;
    private final SpatialPredicate predicate;
    private final OptionalDouble constantRadius;
    private final Map<Integer, Rectangle> partitions;
    private final Optional<JoinFilterFunctionFactory> filter;
    private final List<Type> indexTypes;
    private final List<Integer> indexOutputs;
    private final OptionalInt indexRadius;
    private final PagesIndex.Factory pagesIndexFactory;

    @GuardedBy("this")
    private boolean buildCreated;
    // Pipelines that can still create probe operators, starting with the main pipeline.
    @GuardedBy("this")
    private int probePipelines = 1;
    @GuardedBy("this")
    private boolean primaryPipelineClosed;

    /// The filter reads the index columns followed by the probe's index columns.
    /// Index outputs and the radius are channels of the index columns.
    public SpatialJoin(
            SpatialJoinNode.Type joinType,
            SpatialPredicate predicate,
            OptionalDouble constantRadius,
            Map<Integer, Rectangle> partitions,
            Optional<JoinFilterFunctionFactory> filter,
            List<Type> indexTypes,
            List<Integer> indexOutputs,
            OptionalInt indexRadius,
            PagesIndex.Factory pagesIndexFactory)
    {
        this.joinType = requireNonNull(joinType, "joinType is null");
        this.predicate = requireNonNull(predicate, "predicate is null");
        this.constantRadius = requireNonNull(constantRadius, "constantRadius is null");
        this.partitions = ImmutableMap.copyOf(partitions);
        this.filter = requireNonNull(filter, "filter is null");
        this.indexTypes = ImmutableList.copyOf(indexTypes);
        this.indexOutputs = ImmutableList.copyOf(indexOutputs);
        this.indexRadius = requireNonNull(indexRadius, "indexRadius is null");
        this.pagesIndexFactory = requireNonNull(pagesIndexFactory, "pagesIndexFactory is null");
    }

    /// The R-tree reads the geometry, radius and partition channels of the build input,
    /// and the index keeps the retained channels.
    public EndpointFactory<Sink> buildFactory(int operatorId, PlanNodeId id, List<Integer> retainedChannels, int geometryChannel, OptionalInt radiusChannel, OptionalInt partitionChannel)
    {
        int[] retained = Ints.toArray(retainedChannels);
        int[] rtree = Ints.toArray(ImmutableList.<Integer>builder()
                .add(geometryChannel)
                .addAll(radiusChannel.stream().boxed().iterator())
                .addAll(partitionChannel.stream().boxed().iterator())
                .build());
        var rtreeRadius = radiusChannel.isPresent() ? OptionalInt.of(1) : OptionalInt.empty();
        var rtreePartition = partitionChannel.isPresent() ? OptionalInt.of(rtree.length - 1) : OptionalInt.empty();
        return new EndpointFactory<>(
                operatorId,
                id,
                SpatialIndexBuilderSink.class.getSimpleName(),
                context -> createBuild(context, retained, rtree, new SpatialRTreeBuilder(0, rtreeRadius, constantRadius, rtreePartition)),
                this::noMoreBuilds);
    }

    private synchronized Sink createBuild(ExecutionContext context, int[] retained, int[] rtree, SpatialRTreeBuilder rtreeBuilder)
    {
        checkState(!buildCreated, "Build driver already created");
        buildCreated = true;
        return new SpatialIndexBuilderSink(context, retained, rtree, rtreeBuilder);
    }

    private synchronized void noMoreBuilds()
    {
        if (!buildCreated) {
            index.cancel(false);
        }
    }

    /// The probe's index columns start with the geometry, followed by the partition when partitioned.
    public OperatorFactory probeFactory(int operatorId, PlanNodeId id, List<Integer> outputChannels, List<Type> outputTypes, List<Integer> indexChannels, boolean partitioned)
    {
        int[] outputs = Ints.toArray(outputChannels);
        int[] probeIndex = Ints.toArray(indexChannels);
        List<Type> types = ImmutableList.<Type>builder()
                .addAll(outputTypes)
                .addAll(indexOutputs.stream().map(indexTypes::get).collect(toImmutableList()))
                .build();
        OptionalInt partition = partitioned ? OptionalInt.of(1) : OptionalInt.empty();
        return new OperatorFactory(operatorId, id, SpatialJoinOperator.class.getSimpleName(), context -> createProbe(context, outputs, probeIndex, partition, types));
    }

    private synchronized Operator createProbe(ExecutionContext context, int[] outputs, int[] probeIndex, OptionalInt partition, List<Type> types)
    {
        checkState(probePipelines > 0, "Probe factory is closed");
        var probe = new SpatialJoinOperator(context, outputs, probeIndex, partition, types);
        probes.retain();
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
        if (last) {
            probes.release();
        }
    }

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
                if (last) {
                    probes.release();
                }
            }
        };
    }

    // Probes charge the point locators they build to pointLocatorMemory from their own drivers.
    // Both charges close only once probes frees: after noMoreProbes and after the driver of every
    // probe closed it, so no probe can still be inside a call that charges a locator.
    private void publish(PagesSpatialIndexSupplier supplier, LocalMemoryContext memory, LocalMemoryContext pointLocatorMemory)
    {
        checkState(index.set(supplier), "Build already published");
        probes.getFreeFuture().addListener(() -> {
            // Factories survive for diagnostics. Drop the index along with its charges.
            index = null;
            memory.close();
            pointLocatorMemory.close();
        }, directExecutor());
    }

    private final class SpatialIndexBuilderSink
            implements Sink
    {
        private final ExecutionContext context;
        private final int[] retained;
        private final int[] rtree;
        @Nullable
        private PagesIndex pagesIndex;
        @Nullable
        private SpatialRTreeBuilder rtreeBuilder;
        // Task-level charges, which outlive this driver while probes use the index
        private LocalMemoryContext memory;
        private LocalMemoryContext pointLocatorMemory;
        private ListenableFuture<Void> reservation = immediateVoidFuture();
        private long positions;
        private boolean published;

        private SpatialIndexBuilderSink(ExecutionContext context, int[] retained, int[] rtree, SpatialRTreeBuilder rtreeBuilder)
        {
            this.context = context;
            this.retained = retained;
            this.rtree = rtree;
            this.pagesIndex = pagesIndexFactory.newPagesIndex(indexTypes, 10_000);
            this.rtreeBuilder = rtreeBuilder;
        }

        @Override
        public void start()
        {
            if (isJoinShortCircuitEnabled(context.session())) {
                context.control().stopWhen(probes.getFreeFuture());
                context.checkpoint();
            }
            memory = context.newSharedMemoryContext(SpatialIndexBuilderSink.class.getSimpleName());
            pointLocatorMemory = context.newSharedMemoryContext(SpatialIndexBuilderSink.class.getSimpleName());
        }

        @Override
        public boolean emit(Batch input)
        {
            // Return each accepted stable page to its producer before waiting for the
            // grant. Borrowed batches detach synchronously via retainFinal.
            context.await(reservation, MEMORY);
            int count = input.positionCount();
            if (count == 0) {
                return true;
            }
            positions = addExact(positions, count);
            if (probes.getFreeFuture().isDone()) {
                return true;
            }
            // The R-tree deserializes the geometries and keeps no view of the input
            rtreeBuilder.addPage(new Page(count, input.blocks(rtree)), pagesIndex.getPositionCount());
            if (retained.length == 0) {
                pagesIndex.addPage(new Page(count));
                reservation = memory.setBytes(retainedBytes());
                return true;
            }
            Batch projected = input.project(retained);
            Page stable = projected.stablePage();
            if (stable != null) {
                pagesIndex.addPage(stable);
                reservation = memory.setBytes(retainedBytes());
                return true;
            }
            long live = retainedBytes();
            Batch.CopiedPage copied = projected.retainFinal(bytes -> context.await(memory.setBytes(addExact(live, bytes)), MEMORY));
            pagesIndex.addPage(copied.page());
            reservation = memory.setBytes(retainedBytes());
            return true;
        }

        private long retainedBytes()
        {
            return addExact(pagesIndex.getEstimatedSize().toBytes(), rtreeBuilder.itemsSizeInBytes());
        }

        @Override
        public void finish()
        {
            context.await(reservation, MEMORY);
            PagesSpatialIndexSupplier supplier = pagesIndex.createPagesSpatialIndex(
                    context.session(),
                    rtreeBuilder.build(),
                    indexRadius,
                    constantRadius,
                    predicate,
                    filter,
                    indexOutputs,
                    partitions,
                    pointLocatorMemory);
            rtreeBuilder = null;
            long bytes = addExact(pagesIndex.getEstimatedSize().toBytes(), supplier.getEstimatedSize().toBytes());
            // The supplier holds the index's columns and addresses
            pagesIndex = null;
            context.await(memory.setBytes(bytes), MEMORY);
            context.checkpoint();
            context.recordOutput(bytes, positions);
            publish(supplier, memory, pointLocatorMemory);
            published = true;
        }

        @Override
        public void close()
        {
            if (!published) {
                pagesIndex = null;
                rtreeBuilder = null;
                index.cancel(false);
                // No probe received the index, so none charges a point locator
                if (memory != null) {
                    memory.close();
                }
                if (pointLocatorMemory != null) {
                    pointLocatorMemory.close();
                }
            }
        }
    }

    private final class SpatialJoinOperator
            implements Operator
    {
        private final ExecutionContext context;
        private final int[] outputs;
        private final int[] probeIndex;
        private final OptionalInt partition;
        private final int buildOutputCount;
        private final OperatorMemory memory;
        private final OperatorMemory.Allocation storage;
        private final PageBuilder pageBuilder;
        @Nullable
        private PagesSpatialIndex spatialIndex;
        private boolean closed;

        private SpatialJoinOperator(ExecutionContext context, int[] outputs, int[] probeIndex, OptionalInt partition, List<Type> types)
        {
            this.context = context;
            this.outputs = outputs;
            this.probeIndex = probeIndex;
            this.partition = partition;
            this.buildOutputCount = indexOutputs.size();
            this.memory = OperatorMemory.create(context);
            this.storage = memory.allocate("SpatialJoin");
            this.pageBuilder = new PageBuilder(types);
        }

        @Override
        public boolean process(Batch probe, OperatorOutput output)
        {
            int count = probe.positionCount();
            if (count == 0) {
                return true;
            }
            if (spatialIndex == null) {
                SettableFuture<PagesSpatialIndexSupplier> published = index;
                context.await(published, OPERATOR);
                // Each probe has its own lookup state and filter function
                spatialIndex = getDone(published).get();
            }
            Page indexProbe = new Page(count, probe.blocks(probeIndex));
            Block[] probeOutputs = probe.blocks(outputs);
            for (int position = 0; position < count; position++) {
                int[] joinPositions = spatialIndex.findJoinPositions(position, indexProbe, 0, partition);
                long scratch = sizeOf(joinPositions);
                storage.set(addExact(pageBuilder.getRetainedSizeInBytes(), scratch));
                context.waitForMemory();
                boolean matched = false;
                for (int joinPosition : joinPositions) {
                    if (spatialIndex.isJoinPositionEligible(joinPosition, position, indexProbe)) {
                        appendProbe(probeOutputs, position);
                        spatialIndex.appendTo(joinPosition, pageBuilder, outputs.length);
                        matched = true;
                        if (isFull() && !flush(output, scratch)) {
                            return false;
                        }
                    }
                }
                if (!matched && joinType == LEFT) {
                    appendProbe(probeOutputs, position);
                    for (int i = 0; i < buildOutputCount; i++) {
                        pageBuilder.getBlockBuilder(outputs.length + i).appendNull();
                    }
                    if (isFull() && !flush(output, 0)) {
                        return false;
                    }
                }
                storage.set(pageBuilder.getRetainedSizeInBytes());
            }
            context.waitForMemory();
            return true;
        }

        private void appendProbe(Block[] probeOutputs, int position)
        {
            pageBuilder.declarePosition();
            for (int i = 0; i < probeOutputs.length; i++) {
                Block block = probeOutputs[i];
                pageBuilder.getBlockBuilder(i).append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(position));
            }
        }

        // Output stays within a batch even when the join outputs no columns
        private boolean isFull()
        {
            return pageBuilder.isFull() || pageBuilder.getPositionCount() >= MAX_BATCH_SIZE;
        }

        // The page leaves the builder's charge, and emitOwned charges it through delivery
        private boolean flush(OperatorOutput output, long scratch)
        {
            Page page = pageBuilder.build();
            pageBuilder.reset();
            storage.set(addExact(pageBuilder.getRetainedSizeInBytes(), scratch));
            return context.emitOwned(output, page);
        }

        @Override
        public void finish(OperatorOutput output)
        {
            if (!pageBuilder.isEmpty() && !flush(output, 0)) {
                return;
            }
            storage.release();
            memory.verifyReleased();
        }

        @Override
        public void close()
        {
            if (!closed) {
                closed = true;
                spatialIndex = null;
                try {
                    memory.close();
                }
                finally {
                    probes.release();
                }
            }
        }
    }
}
