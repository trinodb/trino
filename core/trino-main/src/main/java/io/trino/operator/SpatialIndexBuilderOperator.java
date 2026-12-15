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
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.trino.geospatial.KdbTreeUtils;
import io.trino.geospatial.Rectangle;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.SpatialRTreeBuilder.SpatialRTree;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;
import io.trino.sql.gen.JoinFilterFunctionCompiler.JoinFilterFunctionFactory;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalInt;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

public class SpatialIndexBuilderOperator
        implements Operator
{
    public enum SpatialPredicate
    {
        BUILD_CONTAINS_PROBE,
        BUILD_WITHIN_PROBE,
        INTERSECTS,
        // The computed distance depends on which geometry it starts from
        DISTANCE_FROM_PROBE_LESS_THAN,
        DISTANCE_FROM_PROBE_LESS_THAN_OR_EQUAL,
        DISTANCE_FROM_BUILD_LESS_THAN,
        DISTANCE_FROM_BUILD_LESS_THAN_OR_EQUAL;

        public boolean isDistance()
        {
            return switch (this) {
                case DISTANCE_FROM_PROBE_LESS_THAN, DISTANCE_FROM_PROBE_LESS_THAN_OR_EQUAL, DISTANCE_FROM_BUILD_LESS_THAN, DISTANCE_FROM_BUILD_LESS_THAN_OR_EQUAL -> true;
                case BUILD_CONTAINS_PROBE, BUILD_WITHIN_PROBE, INTERSECTS -> false;
            };
        }
    }

    public static final class SpatialIndexBuilderOperatorFactory
            implements OperatorFactory
    {
        private final int operatorId;
        private final PlanNodeId planNodeId;
        private final PagesSpatialIndexFactory pagesSpatialIndexFactory;
        private final List<Integer> outputChannels;
        private final int indexChannel;
        private final boolean discardGeometryBlocks;
        private final OptionalInt radiusChannel;
        private final OptionalDouble constantRadius;
        private final OptionalInt partitionChannel;
        private final SpatialPredicate spatialPredicate;
        private final Optional<JoinFilterFunctionFactory> filterFunctionFactory;
        private final PagesIndex.Factory pagesIndexFactory;
        private final Map<Integer, Rectangle> spatialPartitions = new HashMap<>();

        private final int expectedPositions;

        private boolean closed;

        public SpatialIndexBuilderOperatorFactory(
                int operatorId,
                PlanNodeId planNodeId,
                List<Type> types,
                List<Integer> outputChannels,
                int indexChannel,
                boolean discardGeometryBlocks,
                OptionalInt radiusChannel,
                OptionalDouble constantRadius,
                OptionalInt partitionChannel,
                SpatialPredicate spatialPredicate,
                Optional<Slice> kdbTreeJson,
                Optional<JoinFilterFunctionFactory> filterFunctionFactory,
                int expectedPositions,
                PagesIndex.Factory pagesIndexFactory)
        {
            this.operatorId = operatorId;
            this.planNodeId = requireNonNull(planNodeId, "planNodeId is null");
            this.outputChannels = ImmutableList.copyOf(requireNonNull(outputChannels, "outputChannels is null"));

            List<Type> outputTypes = outputChannels.stream()
                    .map(types::get)
                    .collect(toImmutableList());
            pagesSpatialIndexFactory = new PagesSpatialIndexFactory(types, outputTypes);

            this.indexChannel = indexChannel;
            this.discardGeometryBlocks = discardGeometryBlocks;
            this.radiusChannel = radiusChannel;
            this.constantRadius = constantRadius;
            this.partitionChannel = requireNonNull(partitionChannel, "partitionChannel is null");
            this.spatialPredicate = spatialPredicate;
            this.filterFunctionFactory = requireNonNull(filterFunctionFactory, "filterFunctionFactory is null");
            this.pagesIndexFactory = pagesIndexFactory;
            this.expectedPositions = expectedPositions;
            kdbTreeJson.ifPresent(json -> this.spatialPartitions.putAll(KdbTreeUtils.fromJson(json).getLeaves()));
        }

        public PagesSpatialIndexFactory getPagesSpatialIndexFactory()
        {
            return pagesSpatialIndexFactory;
        }

        @Override
        public SpatialIndexBuilderOperator createOperator(DriverContext driverContext)
        {
            checkState(!closed, "Factory is already closed");
            OperatorContext operatorContext = driverContext.addOperatorContext(operatorId, planNodeId, SpatialIndexBuilderOperator.class.getSimpleName());
            return new SpatialIndexBuilderOperator(
                    operatorContext,
                    pagesSpatialIndexFactory,
                    outputChannels,
                    indexChannel,
                    discardGeometryBlocks,
                    radiusChannel,
                    constantRadius,
                    partitionChannel,
                    spatialPredicate,
                    filterFunctionFactory,
                    expectedPositions,
                    pagesIndexFactory,
                    spatialPartitions);
        }

        @Override
        public void noMoreOperators()
        {
            closed = true;
        }

        @Override
        public OperatorFactory duplicate()
        {
            throw new UnsupportedOperationException("Spatial index build cannot be duplicated");
        }
    }

    private final OperatorContext operatorContext;
    private final LocalMemoryContext localUserMemoryContext;
    // Point locators that probe operators build and share, which live as long as the index
    private final LocalMemoryContext pointLocatorMemoryContext;
    private final PagesSpatialIndexFactory pagesSpatialIndexFactory;

    private final List<Integer> outputChannels;
    private final int indexChannel;
    // Set when neither the join output nor the join filter reads the build geometry, so the pages index stores nulls in its place
    private final boolean discardGeometryBlocks;
    private final Block nullGeometryBlock;
    private final OptionalInt radiusChannel;
    private final OptionalDouble constantRadius;
    private final SpatialPredicate spatialPredicate;
    private final Optional<JoinFilterFunctionFactory> filterFunctionFactory;
    private final Map<Integer, Rectangle> partitions;

    private final PagesIndex index;
    private SpatialRTreeBuilder rtreeBuilder;
    private ListenableFuture<Void> indexNotNeeded;

    private boolean finishing;
    private boolean finished;

    private SpatialIndexBuilderOperator(
            OperatorContext operatorContext,
            PagesSpatialIndexFactory pagesSpatialIndexFactory,
            List<Integer> outputChannels,
            int indexChannel,
            boolean discardGeometryBlocks,
            OptionalInt radiusChannel,
            OptionalDouble constantRadius,
            OptionalInt partitionChannel,
            SpatialPredicate spatialPredicate,
            Optional<JoinFilterFunctionFactory> filterFunctionFactory,
            int expectedPositions,
            PagesIndex.Factory pagesIndexFactory,
            Map<Integer, Rectangle> partitions)
    {
        this.operatorContext = requireNonNull(operatorContext, "operatorContext is null");
        this.localUserMemoryContext = operatorContext.localUserMemoryContext();
        this.pointLocatorMemoryContext = operatorContext.newLocalUserMemoryContext(SpatialIndexBuilderOperator.class.getSimpleName());
        this.spatialPredicate = requireNonNull(spatialPredicate, "spatialPredicate is null");
        this.filterFunctionFactory = filterFunctionFactory;

        this.pagesSpatialIndexFactory = requireNonNull(pagesSpatialIndexFactory, "pagesSpatialIndexFactory is null");
        this.index = pagesIndexFactory.newPagesIndex(pagesSpatialIndexFactory.getTypes(), expectedPositions);

        this.outputChannels = requireNonNull(outputChannels, "outputChannels is null");
        this.indexChannel = indexChannel;
        this.discardGeometryBlocks = discardGeometryBlocks;
        this.radiusChannel = radiusChannel;
        this.constantRadius = constantRadius;
        this.rtreeBuilder = new SpatialRTreeBuilder(indexChannel, radiusChannel, constantRadius, partitionChannel);
        this.nullGeometryBlock = pagesSpatialIndexFactory.getTypes().get(indexChannel).createNullBlock();

        this.partitions = requireNonNull(partitions, "partitions is null");
    }

    @Override
    public OperatorContext getOperatorContext()
    {
        return operatorContext;
    }

    @Override
    public boolean needsInput()
    {
        return !finished;
    }

    @Override
    public void addInput(Page page)
    {
        requireNonNull(page, "page is null");
        checkState(!isFinished(), "Operator is already finished");

        rtreeBuilder.addPage(page, index.getPositionCount());
        if (discardGeometryBlocks) {
            index.addPage(withNullGeometry(page));
        }
        else {
            index.addPage(page);
        }

        long rtreeItemsSize = rtreeBuilder.itemsSizeInBytes();
        if (!localUserMemoryContext.trySetBytes(index.getEstimatedSize().toBytes() + rtreeItemsSize)) {
            index.compact();
            localUserMemoryContext.setBytes(index.getEstimatedSize().toBytes() + rtreeItemsSize);
        }

        operatorContext.recordOutput(page.getSizeInBytes(), page.getPositionCount());
    }

    // Keeps the channel layout that the output and filter channels refer to
    private Page withNullGeometry(Page page)
    {
        Block[] blocks = new Block[page.getChannelCount()];
        for (int channel = 0; channel < blocks.length; channel++) {
            blocks[channel] = page.getBlock(channel);
        }
        blocks[indexChannel] = RunLengthEncodedBlock.create(nullGeometryBlock, page.getPositionCount());
        return new Page(page.getPositionCount(), blocks);
    }

    @Override
    public Page getOutput()
    {
        return null;
    }

    @Override
    public ListenableFuture<Void> isBlocked()
    {
        if (indexNotNeeded != null && !indexNotNeeded.isDone()) {
            return indexNotNeeded;
        }
        return NOT_BLOCKED;
    }

    @Override
    public void finish()
    {
        if (finishing) {
            return;
        }

        finishing = true;
        SpatialRTree rtree = rtreeBuilder.build();
        rtreeBuilder = null;
        PagesSpatialIndexSupplier spatialIndex = index.createPagesSpatialIndex(operatorContext.getSession(), rtree, radiusChannel, constantRadius, spatialPredicate, filterFunctionFactory, outputChannels, partitions, pointLocatorMemoryContext);
        localUserMemoryContext.setBytes(index.getEstimatedSize().toBytes() + spatialIndex.getEstimatedSize().toBytes());
        indexNotNeeded = pagesSpatialIndexFactory.lendPagesSpatialIndex(spatialIndex);
    }

    @Override
    public boolean isFinished()
    {
        if (finished) {
            return true;
        }

        if (finishing && indexNotNeeded.isDone()) {
            index.clear();
            localUserMemoryContext.setBytes(index.getEstimatedSize().toBytes());
            pointLocatorMemoryContext.close();
            finished = true;
        }

        return finished;
    }

    @Override
    public void close()
    {
        rtreeBuilder = null;
        index.clear();
        localUserMemoryContext.setBytes(index.getEstimatedSize().toBytes());
        pointLocatorMemoryContext.close();
    }
}
