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
import io.trino.Session;
import io.trino.geospatial.PolygonalPointLocator;
import io.trino.geospatial.Rectangle;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate;
import io.trino.operator.join.JoinFilterFunction;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.sql.gen.JoinFilterFunctionCompiler.JoinFilterFunctionFactory;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.objects.ObjectArrayList;
import jakarta.annotation.Nullable;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryComponentFilter;
import org.locationtech.jts.geom.Location;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.geom.Polygonal;
import org.locationtech.jts.index.strtree.AbstractNode;
import org.locationtech.jts.index.strtree.ItemBoundable;
import org.locationtech.jts.operation.predicate.RectangleIntersects;
import org.locationtech.jts.operation.relateng.RelateNG;
import org.locationtech.jts.operation.relateng.RelatePredicate;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalInt;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verifyNotNull;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.geospatial.GeometryType.POINT;
import static io.trino.geospatial.GeometryUtils.estimateMemorySize;
import static io.trino.geospatial.GeometryUtils.expandByDistance;
import static io.trino.geospatial.GeometryUtils.isProperRectangle;
import static io.trino.geospatial.GeometryUtils.normalizeSignedZeros;
import static io.trino.geospatial.GeometryUtils.toFiniteEnvelope;
import static io.trino.geospatial.serde.JtsGeometrySerde.deserialize;
import static io.trino.geospatial.serde.JtsGeometrySerde.deserializeType;
import static io.trino.geospatial.serde.JtsGeometrySerde.extractSrid;
import static io.trino.geospatial.serde.JtsGeometrySerde.readPointX;
import static io.trino.geospatial.serde.JtsGeometrySerde.readPointY;
import static io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate.BUILD_CONTAINS_PROBE;
import static io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate.BUILD_WITHIN_PROBE;
import static io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate.INTERSECTS;
import static io.trino.operator.SyntheticAddress.decodePosition;
import static io.trino.operator.SyntheticAddress.decodeSliceIndex;
import static io.trino.operator.join.JoinUtils.channelsToPages;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static java.lang.Math.max;
import static java.util.Objects.requireNonNull;

public class PagesRTreeIndex
        implements PagesSpatialIndex
{
    private static final int[] EMPTY_ADDRESSES = new int[0];
    // Build points a probe polygon locates by scanning its segments before it gets an indexed locator
    private static final int PROBE_LOCATOR_THRESHOLD = 16;

    private final LongArrayList addresses;
    private final List<Integer> outputChannels;
    private final List<ObjectArrayList<Block>> channels;
    private final AbstractNode rtreeRoot;
    private final SpatialIndexSridState sridState;
    private final int radiusChannel;
    private final OptionalDouble constantRadius;
    private final SpatialPredicate spatialPredicate;
    private final boolean locatesProbePointInBuild;
    private final boolean locatesBuildPointInProbe;
    private final JoinFilterFunction filterFunction;
    private final Map<Integer, Rectangle> partitions;
    @Nullable
    private final Rectangle partitionsExtent;
    private final IntArrayList matchingPositions = new IntArrayList();
    private final LocalMemoryContext pointLocatorMemoryContext;

    // The probe row being joined. A point probe is read from its slice and deserialized only when a predicate needs the geometry.
    private Slice probeSlice;
    private boolean probeIsPoint;
    private double probeX;
    private double probeY;
    @Nullable
    private Geometry probeGeometry;
    private Envelope probeEnvelope;
    // The envelope the probe searches the R-tree with: finite like the build search envelopes,
    // and widened by the rounding margin for a non-point distance probe
    private Envelope probeSearchEnvelope;
    private final Envelope pointProbeEnvelope = new Envelope();
    private boolean probeIsLocatablePolygon;
    private boolean probeIsRectangle;
    private int probeLocatedPoints;
    @Nullable
    private PolygonalPointLocator probeLocator;

    public static final class GeometryWithPosition
    {
        private static final int INSTANCE_SIZE = instanceSize(GeometryWithPosition.class);
        private static final int ENVELOPE_INSTANCE_SIZE = instanceSize(Envelope.class);
        private static final Object UNINDEXED = new Object();
        private static final VarHandle POINT_LOCATOR;

        static {
            try {
                POINT_LOCATOR = MethodHandles.lookup().findVarHandle(GeometryWithPosition.class, "pointLocator", Object.class);
            }
            catch (ReflectiveOperationException e) {
                throw new ExceptionInInitializerError(e);
            }
        }

        private final Geometry geometry;
        private final Envelope envelope;
        private final boolean locatablePolygon;
        private final boolean locatablePoint;
        private final boolean rectangle;
        private final int partition;
        private final int position;
        // A PolygonalPointLocator or UNINDEXED, set by the first point probe and then shared by all probe drivers
        @Nullable
        private volatile Object pointLocator;

        public GeometryWithPosition(Geometry geometry, Envelope envelope, int partition, int position)
        {
            this.geometry = requireNonNull(geometry, "geometry is null");
            this.envelope = requireNonNull(envelope, "envelope is null");
            this.locatablePolygon = geometry instanceof Polygonal;
            this.locatablePoint = geometry instanceof Point;
            this.rectangle = locatablePolygon && isProperRectangle(geometry);
            this.partition = partition;
            this.position = position;
            if (locatablePolygon) {
                // Cache component envelopes on the build thread, as probe drivers build locators concurrently
                geometry.apply((GeometryComponentFilter) Geometry::getEnvelopeInternal);
            }
        }

        public Geometry getGeometry()
        {
            return geometry;
        }

        public Envelope getEnvelope()
        {
            return envelope;
        }

        public int getPartition()
        {
            return partition;
        }

        public int getPosition()
        {
            return position;
        }

        public long getEstimatedMemorySizeInBytes()
        {
            return INSTANCE_SIZE + ENVELOPE_INSTANCE_SIZE + estimateMemorySize(geometry);
        }
    }

    public PagesRTreeIndex(
            Session session,
            LongArrayList addresses,
            List<Integer> outputChannels,
            List<ObjectArrayList<Block>> channels,
            AbstractNode rtreeRoot,
            SpatialIndexSridState sridState,
            OptionalInt radiusChannel,
            OptionalDouble constantRadius,
            SpatialPredicate spatialPredicate,
            Optional<JoinFilterFunctionFactory> filterFunctionFactory,
            Map<Integer, Rectangle> partitions,
            LocalMemoryContext pointLocatorMemoryContext)
    {
        this.addresses = requireNonNull(addresses, "addresses is null");
        this.outputChannels = outputChannels;
        this.channels = requireNonNull(channels, "channels is null");
        this.rtreeRoot = requireNonNull(rtreeRoot, "rtreeRoot is null");
        this.sridState = requireNonNull(sridState, "sridState is null");
        this.radiusChannel = radiusChannel.orElse(-1);
        this.constantRadius = requireNonNull(constantRadius, "constantRadius is null");
        this.spatialPredicate = requireNonNull(spatialPredicate, "spatialPredicate is null");
        this.locatesProbePointInBuild = spatialPredicate == BUILD_CONTAINS_PROBE || spatialPredicate == INTERSECTS;
        this.locatesBuildPointInProbe = spatialPredicate == BUILD_WITHIN_PROBE || spatialPredicate == INTERSECTS;
        this.filterFunction = filterFunctionFactory.map(factory -> factory.create(session.toConnectorSession(), addresses, channelsToPages(channels))).orElse(null);
        this.partitions = requireNonNull(partitions, "partitions is null");
        this.partitionsExtent = partitions.values().stream().reduce(Rectangle::merge).orElse(null);
        this.pointLocatorMemoryContext = requireNonNull(pointLocatorMemoryContext, "pointLocatorMemoryContext is null");

        checkArgument(!(constantRadius.isPresent() && radiusChannel.isPresent()), "Radius channel and constant radius are mutually exclusive");
        checkArgument(spatialPredicate.isDistance() == (constantRadius.isPresent() || radiusChannel.isPresent()),
                "Radius must be present if and only if spatial predicate is a distance predicate");
    }

    /**
     * Returns an array of addresses from {@link PagesIndex#valueAddresses} corresponding
     * to rows with matching geometries.
     * <p>
     * The caller is responsible for calling {@link #isJoinPositionEligible(int, int, Page)}
     * for each of these addresses to apply additional join filters.
     */
    @Override
    public int[] findJoinPositions(int position, Page probe, int probeGeometryChannel, OptionalInt probePartitionChannel)
    {
        Block probeBlock = probe.getBlock(probeGeometryChannel);
        VariableWidthBlock probeGeometryBlock = (VariableWidthBlock) probeBlock.getUnderlyingValueBlock();
        int probePosition = probeBlock.getUnderlyingValuePosition(position);

        if (probeGeometryBlock.isNull(probePosition)) {
            return EMPTY_ADDRESSES;
        }

        int probePartition = probePartitionChannel.isPresent() ? INTEGER.getInt(probe.getBlock(probePartitionChannel.orElseThrow()), position) : -1;

        if (!setProbe(probeGeometryBlock.getSlice(probePosition))) {
            return EMPTY_ADDRESSES;
        }
        probeSearchEnvelope = computeProbeSearchEnvelope();

        matchingPositions.clear();
        queryRTree(rtreeRoot, probePartition);

        if (matchingPositions.isEmpty()) {
            return EMPTY_ADDRESSES;
        }
        return matchingPositions.toIntArray();
    }

    /**
     * Returns false when the probe geometry is empty.
     */
    private boolean setProbe(Slice slice)
    {
        probeSlice = slice;
        probeGeometry = null;
        probeLocatedPoints = 0;
        probeLocator = null;
        probeIsPoint = deserializeType(slice) == POINT;
        if (probeIsPoint) {
            double x = readPointX(slice);
            double y = readPointY(slice);
            // WKBReader reads a point with a NaN ordinate as an empty point
            if (Double.isNaN(x) || Double.isNaN(y)) {
                return false;
            }
            sridState.validateProbe(extractSrid(slice));
            probeX = x;
            probeY = y;
            pointProbeEnvelope.init(probeX, probeX, probeY, probeY);
            probeEnvelope = pointProbeEnvelope;
            probeIsLocatablePolygon = false;
            probeIsRectangle = false;
            return true;
        }

        Geometry geometry = probeGeometry();
        if (geometry.isEmpty()) {
            return false;
        }
        sridState.validateProbe(geometry.getSRID());
        probeEnvelope = geometry.getEnvelopeInternal();
        probeIsLocatablePolygon = locatesBuildPointInProbe && geometry instanceof Polygonal;
        probeIsRectangle = probeIsLocatablePolygon && isProperRectangle(geometry);
        return true;
    }

    private Envelope computeProbeSearchEnvelope()
    {
        // The computed distance rounds in proportion to the ordinates of both geometries.
        // A point probe within the radius lies inside the build search envelope, whose margin covers the point's ordinates,
        // so only a non-point probe needs its own margin.
        if (spatialPredicate.isDistance() && !probeIsPoint) {
            return expandByDistance(probeGeometry(), 0);
        }
        return toFiniteEnvelope(probeEnvelope);
    }

    private Geometry probeGeometry()
    {
        if (probeGeometry == null) {
            probeGeometry = normalizeSignedZeros(deserialize(probeSlice));
            verifyNotNull(probeGeometry);
        }
        return probeGeometry;
    }

    private void queryRTree(AbstractNode node, int probePartition)
    {
        Envelope nodeBounds = (Envelope) node.getBounds();
        if (!nodeBounds.intersects(probeSearchEnvelope)) {
            return;
        }
        List<?> children = node.getChildBoundables();
        if (node.getLevel() == 0) {
            for (int i = 0; i < children.size(); i++) {
                ItemBoundable child = (ItemBoundable) children.get(i);
                Envelope searchEnvelope = (Envelope) child.getBounds();
                if (searchEnvelope.intersects(probeSearchEnvelope)) {
                    visitCandidate((GeometryWithPosition) child.getItem(), searchEnvelope, probePartition);
                }
            }
        }
        else {
            for (int i = 0; i < children.size(); i++) {
                queryRTree((AbstractNode) children.get(i), probePartition);
            }
        }
    }

    private void visitCandidate(GeometryWithPosition candidate, Envelope searchEnvelope, int probePartition)
    {
        if (!partitions.isEmpty()) {
            if (probePartition != candidate.getPartition()) {
                return;
            }
            // A distance join assigns each geometry to every partition its search envelope reaches, so every pair needs the reference point.
            // Partitioning widens even a point probe by the rounding margin, so it can reach two partitions.
            boolean inSinglePartition = !spatialPredicate.isDistance() && (probeIsPoint || candidate.locatablePoint);
            if (!inSinglePartition && !testReferencePoint(searchEnvelope, probePartition)) {
                return;
            }
        }
        if (matchesPredicate(candidate)) {
            matchingPositions.add(candidate.getPosition());
        }
    }

    private boolean matchesPredicate(GeometryWithPosition candidate)
    {
        Geometry buildGeometry = candidate.getGeometry();

        if (probeIsPoint && locatesProbePointInBuild && candidate.locatablePolygon) {
            int location = locatePoint(candidate, probeX, probeY);
            if (spatialPredicate == BUILD_CONTAINS_PROBE) {
                return location == Location.INTERIOR;
            }
            return location != Location.EXTERIOR;
        }

        if (probeIsLocatablePolygon && candidate.locatablePoint) {
            Point point = (Point) buildGeometry;
            int location = locateInProbe(point.getX(), point.getY());
            if (spatialPredicate == BUILD_WITHIN_PROBE) {
                return location == Location.INTERIOR;
            }
            return location != Location.EXTERIOR;
        }

        // JTS RectangleContains differs from RelateNG on zero-area polygons, empty members and NaN vertices, so only intersects uses the rectangle predicate
        return switch (spatialPredicate) {
            case BUILD_CONTAINS_PROBE -> candidate.getEnvelope().contains(probeEnvelope) && RelateNG.relate(buildGeometry, probeGeometry(), RelatePredicate.contains());
            case BUILD_WITHIN_PROBE -> probeEnvelope.contains(candidate.getEnvelope()) && RelateNG.relate(buildGeometry, probeGeometry(), RelatePredicate.within());
            case INTERSECTS -> {
                if (candidate.rectangle) {
                    yield RectangleIntersects.intersects((Polygon) buildGeometry, probeGeometry());
                }
                if (probeIsRectangle) {
                    yield RectangleIntersects.intersects((Polygon) probeGeometry(), buildGeometry);
                }
                yield RelateNG.relate(buildGeometry, probeGeometry(), RelatePredicate.intersects());
            }
            case DISTANCE_FROM_PROBE_LESS_THAN -> probeGeometry().distance(buildGeometry) < getRadius(candidate.getPosition());
            case DISTANCE_FROM_PROBE_LESS_THAN_OR_EQUAL -> probeGeometry().distance(buildGeometry) <= getRadius(candidate.getPosition());
            case DISTANCE_FROM_BUILD_LESS_THAN -> buildGeometry.distance(probeGeometry()) < getRadius(candidate.getPosition());
            case DISTANCE_FROM_BUILD_LESS_THAN_OR_EQUAL -> buildGeometry.distance(probeGeometry()) <= getRadius(candidate.getPosition());
        };
    }

    private int locatePoint(GeometryWithPosition candidate, double x, double y)
    {
        Object locator = candidate.pointLocator;
        if (locator == null) {
            Object created = PolygonalPointLocator.create(candidate.getGeometry()).map(Object.class::cast).orElse(GeometryWithPosition.UNINDEXED);
            Object existing = GeometryWithPosition.POINT_LOCATOR.compareAndExchange(candidate, (Object) null, created);
            if (existing == null) {
                locator = created;
                if (created instanceof PolygonalPointLocator builtLocator) {
                    pointLocatorMemoryContext.addBytes(builtLocator.getRetainedSizeInBytes());
                }
            }
            else {
                locator = existing;
            }
        }
        if (locator instanceof PolygonalPointLocator pointLocator) {
            return pointLocator.locate(x, y);
        }
        return PolygonalPointLocator.locateUnindexed(candidate.getGeometry(), candidate.getEnvelope(), x, y);
    }

    private int locateInProbe(double x, double y)
    {
        if (probeLocator == null && ++probeLocatedPoints == PROBE_LOCATOR_THRESHOLD) {
            probeLocator = PolygonalPointLocator.create(probeGeometry()).orElse(null);
        }
        if (probeLocator != null) {
            return probeLocator.locate(x, y);
        }
        return PolygonalPointLocator.locateUnindexed(probeGeometry(), probeEnvelope, x, y);
    }

    private boolean testReferencePoint(Envelope searchEnvelope, int partition)
    {
        Rectangle extent = partitions.get(partition);

        // The reference point is the lower left corner of the intersection of the two search envelopes, which the R-tree query found to intersect.
        // The outermost partitions take reference points outside the tree extent.
        double x = partitionsExtent.clampX(max(searchEnvelope.getMinX(), probeSearchEnvelope.getMinX()));
        double y = partitionsExtent.clampY(max(searchEnvelope.getMinY(), probeSearchEnvelope.getMinY()));
        return x >= extent.getXMin() && x < extent.getXMax() && y >= extent.getYMin() && y < extent.getYMax();
    }

    private double getRadius(int joinPosition)
    {
        if (constantRadius.isPresent()) {
            return constantRadius.orElseThrow();
        }

        long joinAddress = addresses.getLong(joinPosition);
        int blockIndex = decodeSliceIndex(joinAddress);
        int blockPosition = decodePosition(joinAddress);

        return DOUBLE.getDouble(channels.get(radiusChannel).get(blockIndex), blockPosition);
    }

    @Override
    public boolean isJoinPositionEligible(int joinPosition, int probePosition, Page probe)
    {
        return filterFunction == null || filterFunction.filter(joinPosition, probePosition, probe);
    }

    @Override
    public void appendTo(int joinPosition, PageBuilder pageBuilder, int outputChannelOffset)
    {
        long joinAddress = addresses.getLong(joinPosition);
        int blockIndex = decodeSliceIndex(joinAddress);
        int blockPosition = decodePosition(joinAddress);

        for (int outputIndex : outputChannels) {
            List<Block> channel = channels.get(outputIndex);
            Block block = channel.get(blockIndex);
            pageBuilder.getBlockBuilder(outputChannelOffset).append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(blockPosition));
            outputChannelOffset++;
        }
    }
}
