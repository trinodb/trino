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

import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.geospatial.Rectangle;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.PagesRTreeIndex.GeometryWithPosition;
import io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate;
import io.trino.spi.block.Block;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.sql.gen.JoinFilterFunctionCompiler;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.objects.ObjectArrayList;
import jakarta.annotation.Nullable;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.index.strtree.AbstractNode;
import org.locationtech.jts.index.strtree.ItemBoundable;
import org.locationtech.jts.index.strtree.STRtree;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalInt;
import java.util.function.Supplier;

import static com.google.common.base.Verify.verifyNotNull;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.geospatial.GeometryUtils.normalizeSignedZeros;
import static io.trino.geospatial.serde.JtsGeometrySerde.deserialize;
import static io.trino.operator.PagesSpatialIndex.EMPTY_INDEX;
import static io.trino.operator.SyntheticAddress.decodePosition;
import static io.trino.operator.SyntheticAddress.decodeSliceIndex;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static java.util.Objects.requireNonNull;

public class PagesSpatialIndexSupplier
        implements Supplier<PagesSpatialIndex>
{
    private static final int INSTANCE_SIZE = instanceSize(PagesSpatialIndexSupplier.class);
    private static final int ENVELOPE_INSTANCE_SIZE = instanceSize(Envelope.class);
    private static final int ABSTRACT_NODE_INSTANCE_SIZE = instanceSize(AbstractNode.class);
    private static final int ITEM_BOUNDABLE_INSTANCE_SIZE = instanceSize(ItemBoundable.class);

    private final Session session;
    private final LongArrayList addresses;
    private final List<Integer> outputChannels;
    private final List<ObjectArrayList<Block>> channels;
    private final OptionalInt radiusChannel;
    private final OptionalDouble constantRadius;
    private final SpatialPredicate spatialPredicate;
    private final Optional<JoinFilterFunctionCompiler.JoinFilterFunctionFactory> filterFunctionFactory;
    @Nullable
    private final AbstractNode rtreeRoot;
    private final SpatialIndexSridState sridState;
    private final Map<Integer, Rectangle> partitions;
    private final LocalMemoryContext pointLocatorMemoryContext;
    private final long memorySizeInBytes;

    public PagesSpatialIndexSupplier(
            Session session,
            LongArrayList addresses,
            List<Integer> outputChannels,
            List<ObjectArrayList<Block>> channels,
            int geometryChannel,
            OptionalInt radiusChannel,
            OptionalDouble constantRadius,
            OptionalInt partitionChannel,
            SpatialPredicate spatialPredicate,
            Optional<JoinFilterFunctionCompiler.JoinFilterFunctionFactory> filterFunctionFactory,
            Map<Integer, Rectangle> partitions,
            LocalMemoryContext pointLocatorMemoryContext)
    {
        this.session = session;
        this.addresses = addresses;
        this.outputChannels = outputChannels;
        this.channels = channels;
        this.spatialPredicate = spatialPredicate;
        this.filterFunctionFactory = filterFunctionFactory;
        this.partitions = partitions;
        this.pointLocatorMemoryContext = requireNonNull(pointLocatorMemoryContext, "pointLocatorMemoryContext is null");

        RTreeBuildResult rtreeBuildResult = buildRTree(addresses, channels, geometryChannel, radiusChannel, constantRadius, partitionChannel);
        this.rtreeRoot = rtreeBuildResult.rtreeRoot();
        this.sridState = rtreeBuildResult.sridState();
        this.radiusChannel = radiusChannel;
        this.constantRadius = constantRadius;
        this.memorySizeInBytes = INSTANCE_SIZE +
                (rtreeRoot == null ? 0 : computeMemorySizeInBytes(rtreeRoot));
    }

    private record RTreeBuildResult(@Nullable AbstractNode rtreeRoot, SpatialIndexSridState sridState) {}

    private static RTreeBuildResult buildRTree(
            LongArrayList addresses,
            List<ObjectArrayList<Block>> channels,
            int geometryChannel,
            OptionalInt radiusChannel,
            OptionalDouble constantRadius,
            OptionalInt partitionChannel)
    {
        STRtree rtree = new STRtree();
        SpatialIndexSridState sridState = SpatialIndexSridState.EMPTY;

        for (int position = 0; position < addresses.size(); position++) {
            long pageAddress = addresses.getLong(position);
            int blockIndex = decodeSliceIndex(pageAddress);
            Block channelBlock = channels.get(geometryChannel).get(blockIndex);
            VariableWidthBlock block = (VariableWidthBlock) channelBlock.getUnderlyingValueBlock();
            int blockPosition = decodePosition(pageAddress);
            int valueBlockPosition = channelBlock.getUnderlyingValuePosition(blockPosition);

            // TODO Consider pushing is-null and is-empty checks into a filter below the join
            if (block.isNull(valueBlockPosition)) {
                continue;
            }

            Slice slice = block.getSlice(valueBlockPosition);
            Geometry geometry = normalizeSignedZeros(deserialize(slice));
            verifyNotNull(geometry);
            if (geometry.isEmpty()) {
                continue;
            }

            double radius = 0.0;
            if (constantRadius.isPresent()) {
                radius = constantRadius.orElseThrow();
            }
            else if (radiusChannel.isPresent()) {
                radius = DOUBLE.getDouble(channels.get(radiusChannel.orElseThrow()).get(blockIndex), blockPosition);
            }

            if (radius < 0) {
                continue;
            }

            sridState = sridState.add(geometry.getSRID());

            int partition = -1;
            if (partitionChannel.isPresent()) {
                Block partitionBlock = channels.get(partitionChannel.orElseThrow()).get(blockIndex);
                partition = INTEGER.getInt(partitionBlock, blockPosition);
            }

            Envelope geometryEnvelope = geometry.getEnvelopeInternal();
            rtree.insert(getSearchEnvelope(geometryEnvelope, radius), new GeometryWithPosition(geometry, geometryEnvelope, partition, position));
        }

        rtree.build();
        AbstractNode rtreeRoot = rtree.isEmpty() ? null : rtree.getRoot();
        if (rtreeRoot != null) {
            // Computes and caches the bounds of every node on the build thread, so concurrent probes only read them
            rtreeRoot.getBounds();
        }
        return new RTreeBuildResult(rtreeRoot, sridState);
    }

    private static Envelope getSearchEnvelope(Envelope envelope, double radius)
    {
        if (radius == 0.0) {
            return envelope;
        }
        return new Envelope(
                envelope.getMinX() - radius,
                envelope.getMaxX() + radius,
                envelope.getMinY() - radius,
                envelope.getMaxY() + radius);
    }

    private static long computeMemorySizeInBytes(AbstractNode root)
    {
        long childrenSize = 0;
        if (root.getLevel() == 0) {
            for (Object child : root.getChildBoundables()) {
                childrenSize += computeMemorySizeInBytes((ItemBoundable) child);
            }
        }
        else {
            for (Object child : root.getChildBoundables()) {
                childrenSize += computeMemorySizeInBytes((AbstractNode) child);
            }
        }
        return ABSTRACT_NODE_INSTANCE_SIZE + ENVELOPE_INSTANCE_SIZE + childrenSize;
    }

    private static long computeMemorySizeInBytes(ItemBoundable item)
    {
        GeometryWithPosition geometryWithPosition = (GeometryWithPosition) item.getItem();
        long itemBoundsSize = item.getBounds() == geometryWithPosition.getEnvelope() ? 0 : ENVELOPE_INSTANCE_SIZE;
        return ITEM_BOUNDABLE_INSTANCE_SIZE + itemBoundsSize + geometryWithPosition.getEstimatedMemorySizeInBytes();
    }

    // doesn't include memory used by channels and addresses which are shared with PagesIndex
    public DataSize getEstimatedSize()
    {
        return DataSize.ofBytes(memorySizeInBytes);
    }

    @Override
    public PagesSpatialIndex get()
    {
        if (rtreeRoot == null) {
            return EMPTY_INDEX;
        }
        return new PagesRTreeIndex(session, addresses, outputChannels, channels, rtreeRoot, sridState, radiusChannel, constantRadius, spatialPredicate, filterFunctionFactory, partitions, pointLocatorMemoryContext);
    }
}
