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
import io.trino.operator.PagesRTreeIndex.GeometryWithPosition;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.VariableWidthBlock;
import jakarta.annotation.Nullable;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.index.strtree.AbstractNode;
import org.locationtech.jts.index.strtree.ItemBoundable;
import org.locationtech.jts.index.strtree.STRtree;

import java.util.OptionalDouble;
import java.util.OptionalInt;

import static com.google.common.base.Verify.verifyNotNull;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.trino.geospatial.GeometryUtils.expandByDistance;
import static io.trino.geospatial.GeometryUtils.normalizeSignedZeros;
import static io.trino.geospatial.GeometryUtils.toFiniteEnvelope;
import static io.trino.geospatial.serde.JtsGeometrySerde.deserialize;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static java.util.Objects.requireNonNull;

/**
 * Builds the R-tree of a spatial join from build pages.
 */
public class SpatialRTreeBuilder
{
    private static final int ENVELOPE_INSTANCE_SIZE = instanceSize(Envelope.class);
    private static final int ABSTRACT_NODE_INSTANCE_SIZE = instanceSize(AbstractNode.class);
    private static final int ITEM_BOUNDABLE_INSTANCE_SIZE = instanceSize(ItemBoundable.class);
    // The tree holds each item in a list, counted as two references to leave room for list growth
    private static final long ITEM_LIST_ENTRY_SIZE = sizeOfObjectArray(2) - sizeOfObjectArray(0);

    private final int geometryChannel;
    private final OptionalInt radiusChannel;
    private final OptionalDouble constantRadius;
    private final OptionalInt partitionChannel;
    private final boolean distanceJoin;

    private final STRtree rtree = new STRtree();
    private SpatialIndexSridState sridState = SpatialIndexSridState.EMPTY;
    private long itemsSizeInBytes;

    public SpatialRTreeBuilder(int geometryChannel, OptionalInt radiusChannel, OptionalDouble constantRadius, OptionalInt partitionChannel)
    {
        this.geometryChannel = geometryChannel;
        this.radiusChannel = requireNonNull(radiusChannel, "radiusChannel is null");
        this.constantRadius = requireNonNull(constantRadius, "constantRadius is null");
        this.partitionChannel = requireNonNull(partitionChannel, "partitionChannel is null");
        this.distanceJoin = radiusChannel.isPresent() || constantRadius.isPresent();
    }

    /**
     * @param startPosition the position of the first row of the page in the {@link PagesIndex}
     */
    public void addPage(Page page, int startPosition)
    {
        Block geometryBlock = page.getBlock(geometryChannel);
        VariableWidthBlock geometryValueBlock = (VariableWidthBlock) geometryBlock.getUnderlyingValueBlock();

        for (int pagePosition = 0; pagePosition < page.getPositionCount(); pagePosition++) {
            int valueBlockPosition = geometryBlock.getUnderlyingValuePosition(pagePosition);

            // TODO Consider pushing is-null and is-empty checks into a filter below the join
            if (geometryValueBlock.isNull(valueBlockPosition)) {
                continue;
            }

            Slice slice = geometryValueBlock.getSlice(valueBlockPosition);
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
                Block radiusBlock = page.getBlock(radiusChannel.orElseThrow());
                if (radiusBlock.isNull(pagePosition)) {
                    continue;
                }
                radius = DOUBLE.getDouble(radiusBlock, pagePosition);
            }

            // A NaN or negative radius matches no probe
            if (Double.isNaN(radius) || radius < 0) {
                continue;
            }

            sridState = sridState.add(geometry.getSRID());

            int partition = -1;
            if (partitionChannel.isPresent()) {
                partition = INTEGER.getInt(page.getBlock(partitionChannel.orElseThrow()), pagePosition);
            }

            Envelope geometryEnvelope = geometry.getEnvelopeInternal();
            Envelope searchEnvelope;
            if (distanceJoin) {
                searchEnvelope = expandByDistance(geometryEnvelope, radius);
            }
            else {
                searchEnvelope = toFiniteEnvelope(geometryEnvelope);
            }
            GeometryWithPosition item = new GeometryWithPosition(geometry, geometryEnvelope, partition, startPosition + pagePosition);
            rtree.insert(searchEnvelope, item);
            itemsSizeInBytes += computeItemSizeInBytes(searchEnvelope, item);
        }
    }

    public long itemsSizeInBytes()
    {
        return itemsSizeInBytes;
    }

    public SpatialRTree build()
    {
        rtree.build();
        if (rtree.isEmpty()) {
            return new SpatialRTree(null, sridState, 0);
        }
        AbstractNode root = rtree.getRoot();
        // Computes and caches the bounds of every node on the build thread, so concurrent probes only read them
        root.getBounds();
        return new SpatialRTree(root, sridState, itemsSizeInBytes + computeNodesSizeInBytes(root));
    }

    private static long computeItemSizeInBytes(Envelope searchEnvelope, GeometryWithPosition item)
    {
        long size = ITEM_BOUNDABLE_INSTANCE_SIZE + ITEM_LIST_ENTRY_SIZE + item.getEstimatedMemorySizeInBytes();
        // A search envelope widened by a radius or made finite is a separate object
        if (searchEnvelope != item.getEnvelope()) {
            size += ENVELOPE_INSTANCE_SIZE;
        }
        return size;
    }

    private static long computeNodesSizeInBytes(AbstractNode node)
    {
        long size = ABSTRACT_NODE_INSTANCE_SIZE + ENVELOPE_INSTANCE_SIZE;
        if (node.getLevel() > 0) {
            for (Object child : node.getChildBoundables()) {
                size += computeNodesSizeInBytes((AbstractNode) child);
            }
        }
        return size;
    }

    /**
     * @param root the root node, or null when no build geometry is indexed
     */
    public record SpatialRTree(@Nullable AbstractNode root, SpatialIndexSridState sridState, long sizeInBytes)
    {
        public SpatialRTree
        {
            requireNonNull(sridState, "sridState is null");
        }
    }
}
