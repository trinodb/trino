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
package io.trino.geospatial;

import org.locationtech.jts.algorithm.CGAlgorithmsDD;
import org.locationtech.jts.geom.CoordinateSequence;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.Location;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.geom.Polygonal;

import java.util.Arrays;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;

/**
 * Immutable, lock-free point-in-polygon locator backed by a packed Y-interval binary tree per ring.
 * <p>
 * Unlike JTS's {@code PreparedPolygon} and {@code IndexedPointInAreaLocator} (which synchronize on
 * every query in JTS 1.20), this locator is safe for concurrent lock-free queries with zero
 * per-query allocations. Each ring is located on its own and the rings are combined part by part,
 * as JTS {@code SimplePointInAreaLocator} does, so locations match unprepared JTS {@code RelateNG}
 * also for invalid geometries.
 */
public final class PolygonalPointLocator
{
    private static final int INSTANCE_SIZE = instanceSize(PolygonalPointLocator.class);
    private static final int LEAF_SIZE = 8;
    private static final int MIN_INDEXED_SEGMENTS = 16;
    private static final int ON_BOUNDARY = -1;
    private static final int NO_PART = Integer.MAX_VALUE;

    private final double minX;
    private final double maxX;
    private final double minY;
    private final double maxY;

    // Rings of part i are [partRings[i], partRings[i + 1]): the shell, then its holes
    private final int[] partRings;

    // Flat binary tree over the shell envelopes: leaf i holds parts partOrder[i * LEAF_SIZE ...], sorted by Y-midpoint.
    // Leaves occupy [0, partLeafCount), internal nodes the rest. Bounds are interleaved [minX, maxX, minY, maxY].
    private final int[] partOrder;
    private final int partLeafCount;
    private final int partRoot;
    private final double[] partNodeBounds;
    private final int[] partNodeLeft;
    private final int[] partNodeRight;
    // Interleaved [minX, maxX, minY, maxY] per ring
    private final double[] ringBounds;
    // Root node of each ring's tree, or -1 for a ring without segments
    private final int[] ringRoots;

    // Interleaved [x1, y1, x2, y2] per segment, grouped by ring and sorted by Y-midpoint within a ring
    private final double[] segments;
    // Leaf i holds segments [leafStarts[i], leafStarts[i + 1])
    private final int[] leafStarts;

    // Flat binary interval trees: leaves occupy [0, leafCount), internal nodes the rest
    private final int leafCount;
    private final double[] nodeMinY;
    private final double[] nodeMaxY;
    private final double[] nodeMaxX;

    // Child pointers for internal nodes, indexed by (node - leafCount)
    private final int[] nodeLeft;
    private final int[] nodeRight;

    private PolygonalPointLocator(
            Envelope envelope,
            int[] partRings,
            int[] partOrder,
            double[] partNodeBounds,
            int[] partNodeLeft,
            int[] partNodeRight,
            int partRoot,
            double[] ringBounds,
            int[] ringRoots,
            double[] segments,
            int[] leafStarts,
            double[] nodeMinY,
            double[] nodeMaxY,
            double[] nodeMaxX,
            int[] nodeLeft,
            int[] nodeRight)
    {
        this.minX = envelope.getMinX();
        this.maxX = envelope.getMaxX();
        this.minY = envelope.getMinY();
        this.maxY = envelope.getMaxY();
        this.partRings = partRings;
        this.partOrder = partOrder;
        this.partLeafCount = leafCount(partOrder.length);
        this.partNodeBounds = partNodeBounds;
        this.partNodeLeft = partNodeLeft;
        this.partNodeRight = partNodeRight;
        this.partRoot = partRoot;
        this.ringBounds = ringBounds;
        this.ringRoots = ringRoots;
        this.segments = segments;
        this.leafStarts = leafStarts;
        this.leafCount = leafStarts.length - 1;
        this.nodeMinY = nodeMinY;
        this.nodeMaxY = nodeMaxY;
        this.nodeMaxX = nodeMaxX;
        this.nodeLeft = nodeLeft;
        this.nodeRight = nodeRight;
    }

    /**
     * Returns an indexed locator for polygonal geometries with at least {@value #MIN_INDEXED_SEGMENTS}
     * segments, or empty for other geometries, which {@link #locateUnindexed} handles.
     */
    public static Optional<PolygonalPointLocator> create(Geometry geometry)
    {
        if (!(geometry instanceof Polygonal) || geometry.isEmpty() || geometry.getNumPoints() < MIN_INDEXED_SEGMENTS) {
            return Optional.empty();
        }

        int partCount = 0;
        int ringCount = 0;
        for (int i = 0; i < geometry.getNumGeometries(); i++) {
            Polygon polygon = (Polygon) geometry.getGeometryN(i);
            if (!polygon.isEmpty()) {
                partCount++;
                ringCount += 1 + polygon.getNumInteriorRing();
            }
        }
        int[] partRings = new int[partCount + 1];
        LinearRing[] rings = new LinearRing[ringCount];
        int part = 0;
        int ring = 0;
        for (int i = 0; i < geometry.getNumGeometries(); i++) {
            Polygon polygon = (Polygon) geometry.getGeometryN(i);
            if (!polygon.isEmpty()) {
                partRings[part++] = ring;
                rings[ring++] = polygon.getExteriorRing();
                for (int hole = 0; hole < polygon.getNumInteriorRing(); hole++) {
                    rings[ring++] = polygon.getInteriorRingN(hole);
                }
            }
        }
        partRings[partCount] = ringCount;

        int segmentCount = 0;
        int leafCount = 0;
        int maxRingSegments = 0;
        int indexedRings = 0;
        for (LinearRing linearRing : rings) {
            int ringSegments = segmentCount(linearRing);
            segmentCount += ringSegments;
            leafCount += leafCount(ringSegments);
            maxRingSegments = Math.max(maxRingSegments, ringSegments);
            if (ringSegments > 0) {
                indexedRings++;
            }
        }
        if (segmentCount < MIN_INDEXED_SEGMENTS) {
            return Optional.empty();
        }

        double[] ringBounds = new double[ringCount * 4];
        int[] ringRoots = new int[ringCount];
        double[] segments = new double[segmentCount * 4];
        int[] leafStarts = new int[leafCount + 1];
        // A ring with n leaves has n - 1 internal nodes
        int internalCount = leafCount - indexedRings;
        double[] nodeMinY = new double[leafCount + internalCount];
        double[] nodeMaxY = new double[leafCount + internalCount];
        double[] nodeMaxX = new double[leafCount + internalCount];
        int[] nodeLeft = new int[internalCount];
        int[] nodeRight = new int[internalCount];

        long[] keys = new long[maxRingSegments];
        int[] level = new int[leafCount(maxRingSegments)];
        int segmentOffset = 0;
        int nextLeaf = 0;
        int nextInternal = leafCount;
        for (int r = 0; r < ringCount; r++) {
            Envelope ringEnvelope = rings[r].getEnvelopeInternal();
            ringBounds[r * 4] = ringEnvelope.getMinX();
            ringBounds[r * 4 + 1] = ringEnvelope.getMaxX();
            ringBounds[r * 4 + 2] = ringEnvelope.getMinY();
            ringBounds[r * 4 + 3] = ringEnvelope.getMaxY();

            int ringSegments = segmentCount(rings[r]);
            if (ringSegments == 0) {
                ringRoots[r] = -1;
                continue;
            }
            sortSegments(rings[r], ringEnvelope, keys, ringSegments, segments, segmentOffset);

            int ringLeaves = leafCount(ringSegments);
            for (int leaf = 0; leaf < ringLeaves; leaf++) {
                int start = segmentOffset + leaf * LEAF_SIZE;
                int end = Math.min(start + LEAF_SIZE, segmentOffset + ringSegments);
                int node = nextLeaf + leaf;
                leafStarts[node] = start;
                double leafMinY = Double.POSITIVE_INFINITY;
                double leafMaxY = Double.NEGATIVE_INFINITY;
                double leafMaxX = Double.NEGATIVE_INFINITY;
                for (int i = start * 4; i < end * 4; i += 4) {
                    leafMinY = Math.min(leafMinY, Math.min(segments[i + 1], segments[i + 3]));
                    leafMaxY = Math.max(leafMaxY, Math.max(segments[i + 1], segments[i + 3]));
                    leafMaxX = Math.max(leafMaxX, Math.max(segments[i], segments[i + 2]));
                }
                nodeMinY[node] = leafMinY;
                nodeMaxY[node] = leafMaxY;
                nodeMaxX[node] = leafMaxX;
                level[leaf] = node;
            }

            int levelSize = ringLeaves;
            while (levelSize > 1) {
                int nextLevelSize = 0;
                for (int i = 0; i < levelSize; i += 2) {
                    if (i + 1 < levelSize) {
                        int left = level[i];
                        int right = level[i + 1];
                        int parent = nextInternal++;
                        nodeLeft[parent - leafCount] = left;
                        nodeRight[parent - leafCount] = right;
                        nodeMinY[parent] = Math.min(nodeMinY[left], nodeMinY[right]);
                        nodeMaxY[parent] = Math.max(nodeMaxY[left], nodeMaxY[right]);
                        nodeMaxX[parent] = Math.max(nodeMaxX[left], nodeMaxX[right]);
                        level[nextLevelSize++] = parent;
                    }
                    else {
                        level[nextLevelSize++] = level[i];
                    }
                }
                levelSize = nextLevelSize;
            }
            ringRoots[r] = level[0];
            segmentOffset += ringSegments;
            nextLeaf += ringLeaves;
        }
        leafStarts[leafCount] = segmentCount;

        // Parts sorted by the Y-midpoint of their shell envelope
        Envelope envelope = geometry.getEnvelopeInternal();
        double scale = (1 << 30) / envelope.getHeight();
        long[] partKeys = new long[partCount];
        for (int i = 0; i < partCount; i++) {
            int bounds = partRings[i] * 4;
            double midY = ringBounds[bounds + 2] + 0.5 * (ringBounds[bounds + 3] - ringBounds[bounds + 2]);
            partKeys[i] = ((long) ((midY - envelope.getMinY()) * scale) << 32) | i;
        }
        Arrays.sort(partKeys);
        int[] partOrder = new int[partCount];
        for (int i = 0; i < partCount; i++) {
            partOrder[i] = (int) partKeys[i];
        }

        int partLeafCount = leafCount(partCount);
        double[] partNodeBounds = new double[(2 * partLeafCount - 1) * 4];
        int[] partNodeLeft = new int[partLeafCount - 1];
        int[] partNodeRight = new int[partLeafCount - 1];
        int[] partLevel = new int[partLeafCount];
        for (int leaf = 0; leaf < partLeafCount; leaf++) {
            double leafMinX = Double.POSITIVE_INFINITY;
            double leafMaxX = Double.NEGATIVE_INFINITY;
            double leafMinY = Double.POSITIVE_INFINITY;
            double leafMaxY = Double.NEGATIVE_INFINITY;
            for (int i = leaf * LEAF_SIZE; i < Math.min(leaf * LEAF_SIZE + LEAF_SIZE, partCount); i++) {
                int bounds = partRings[partOrder[i]] * 4;
                leafMinX = Math.min(leafMinX, ringBounds[bounds]);
                leafMaxX = Math.max(leafMaxX, ringBounds[bounds + 1]);
                leafMinY = Math.min(leafMinY, ringBounds[bounds + 2]);
                leafMaxY = Math.max(leafMaxY, ringBounds[bounds + 3]);
            }
            setBounds(partNodeBounds, leaf, leafMinX, leafMaxX, leafMinY, leafMaxY);
            partLevel[leaf] = leaf;
        }
        int nextPartNode = partLeafCount;
        int partLevelSize = partLeafCount;
        while (partLevelSize > 1) {
            int nextLevelSize = 0;
            for (int i = 0; i < partLevelSize; i += 2) {
                if (i + 1 < partLevelSize) {
                    int left = partLevel[i] * 4;
                    int right = partLevel[i + 1] * 4;
                    int parent = nextPartNode++;
                    partNodeLeft[parent - partLeafCount] = partLevel[i];
                    partNodeRight[parent - partLeafCount] = partLevel[i + 1];
                    setBounds(
                            partNodeBounds,
                            parent,
                            Math.min(partNodeBounds[left], partNodeBounds[right]),
                            Math.max(partNodeBounds[left + 1], partNodeBounds[right + 1]),
                            Math.min(partNodeBounds[left + 2], partNodeBounds[right + 2]),
                            Math.max(partNodeBounds[left + 3], partNodeBounds[right + 3]));
                    partLevel[nextLevelSize++] = parent;
                }
                else {
                    partLevel[nextLevelSize++] = partLevel[i];
                }
            }
            partLevelSize = nextLevelSize;
        }

        return Optional.of(new PolygonalPointLocator(
                envelope,
                partRings,
                partOrder,
                partNodeBounds,
                partNodeLeft,
                partNodeRight,
                partLevel[0],
                ringBounds,
                ringRoots,
                segments,
                leafStarts,
                nodeMinY,
                nodeMaxY,
                nodeMaxX,
                nodeLeft,
                nodeRight));
    }

    public int locate(double x, double y)
    {
        if (!(x >= minX && x <= maxX && y >= minY && y <= maxY)) {
            return Location.EXTERIOR;
        }
        // The first part that does not have the point in its exterior decides, as in locateUnindexed
        int firstPart = findFirstPart(partRoot, x, y);
        return firstPart == NO_PART ? Location.EXTERIOR : firstPart & 3;
    }

    public long getRetainedSizeInBytes()
    {
        return INSTANCE_SIZE
                + sizeOf(partRings)
                + sizeOf(partOrder)
                + sizeOf(partNodeBounds)
                + sizeOf(partNodeLeft)
                + sizeOf(partNodeRight)
                + sizeOf(ringBounds)
                + sizeOf(ringRoots)
                + sizeOf(segments)
                + sizeOf(leafStarts)
                + sizeOf(nodeMinY)
                + sizeOf(nodeMaxY)
                + sizeOf(nodeMaxX)
                + sizeOf(nodeLeft)
                + sizeOf(nodeRight);
    }

    /**
     * Lock-free, zero-allocation point location for polygonal geometries without an index.
     * Matches JTS {@code SimplePointInAreaLocator}, which unprepared {@code RelateNG} uses, also
     * for invalid geometries: the first part that does not have the point in its exterior decides.
     */
    public static int locateUnindexed(Geometry geometry, Envelope envelope, double x, double y)
    {
        checkArgument(geometry instanceof Polygonal, "Expected Polygonal geometry, got: %s", geometry.getGeometryType());
        if (!envelope.covers(x, y)) {
            return Location.EXTERIOR;
        }
        for (int i = 0; i < geometry.getNumGeometries(); i++) {
            int location = locateInPolygon((Polygon) geometry.getGeometryN(i), x, y);
            if (location != Location.EXTERIOR) {
                return location;
            }
        }
        return Location.EXTERIOR;
    }

    /**
     * Returns {@code part * 4 + location} for the lowest part under {@code node} that does not have the point
     * in its exterior, or {@link #NO_PART}.
     */
    private int findFirstPart(int node, double x, double y)
    {
        int bounds = node * 4;
        if (!(x >= partNodeBounds[bounds] && x <= partNodeBounds[bounds + 1] && y >= partNodeBounds[bounds + 2] && y <= partNodeBounds[bounds + 3])) {
            return NO_PART;
        }
        if (node >= partLeafCount) {
            int internalIndex = node - partLeafCount;
            return Math.min(findFirstPart(partNodeLeft[internalIndex], x, y), findFirstPart(partNodeRight[internalIndex], x, y));
        }
        int firstPart = NO_PART;
        for (int i = node * LEAF_SIZE; i < Math.min(node * LEAF_SIZE + LEAF_SIZE, partOrder.length); i++) {
            int part = partOrder[i];
            if (part * 4 < firstPart) {
                int location = locateInPart(part, x, y);
                if (location != Location.EXTERIOR) {
                    firstPart = part * 4 + location;
                }
            }
        }
        return firstPart;
    }

    private int locateInPart(int part, double x, double y)
    {
        int shell = partRings[part];
        int shellLocation = locateInRing(shell, x, y);
        if (shellLocation != Location.INTERIOR) {
            return shellLocation;
        }
        for (int hole = shell + 1; hole < partRings[part + 1]; hole++) {
            int holeLocation = locateInRing(hole, x, y);
            if (holeLocation == Location.BOUNDARY) {
                return Location.BOUNDARY;
            }
            if (holeLocation == Location.INTERIOR) {
                return Location.EXTERIOR;
            }
        }
        return Location.INTERIOR;
    }

    private int locateInRing(int ring, double x, double y)
    {
        int bounds = ring * 4;
        int root = ringRoots[ring];
        if (root < 0 || !(x >= ringBounds[bounds] && x <= ringBounds[bounds + 1] && y >= ringBounds[bounds + 2] && y <= ringBounds[bounds + 3])) {
            return Location.EXTERIOR;
        }
        int crossings = countCrossings(root, x, y);
        if (crossings == ON_BOUNDARY) {
            return Location.BOUNDARY;
        }
        return (crossings & 1) == 1 ? Location.INTERIOR : Location.EXTERIOR;
    }

    private int countCrossings(int node, double x, double y)
    {
        if (y < nodeMinY[node] || y > nodeMaxY[node] || x > nodeMaxX[node]) {
            return 0;
        }
        if (node < leafCount) {
            return countLeafCrossings(node, x, y);
        }
        int internalIndex = node - leafCount;
        int leftCrossings = countCrossings(nodeLeft[internalIndex], x, y);
        if (leftCrossings == ON_BOUNDARY) {
            return ON_BOUNDARY;
        }
        int rightCrossings = countCrossings(nodeRight[internalIndex], x, y);
        if (rightCrossings == ON_BOUNDARY) {
            return ON_BOUNDARY;
        }
        return leftCrossings + rightCrossings;
    }

    private int countLeafCrossings(int leaf, double x, double y)
    {
        int crossings = 0;
        for (int i = leafStarts[leaf] * 4; i < leafStarts[leaf + 1] * 4; i += 4) {
            int result = countSegment(segments[i], segments[i + 1], segments[i + 2], segments[i + 3], x, y);
            if (result == ON_BOUNDARY) {
                return ON_BOUNDARY;
            }
            crossings += result;
        }
        return crossings;
    }

    private static int locateInPolygon(Polygon polygon, double x, double y)
    {
        if (polygon.isEmpty()) {
            return Location.EXTERIOR;
        }
        int shellLocation = locateInRing(polygon.getExteriorRing(), x, y);
        if (shellLocation != Location.INTERIOR) {
            return shellLocation;
        }
        for (int i = 0; i < polygon.getNumInteriorRing(); i++) {
            int holeLocation = locateInRing(polygon.getInteriorRingN(i), x, y);
            if (holeLocation == Location.BOUNDARY) {
                return Location.BOUNDARY;
            }
            if (holeLocation == Location.INTERIOR) {
                return Location.EXTERIOR;
            }
        }
        return Location.INTERIOR;
    }

    private static int locateInRing(LinearRing ring, double x, double y)
    {
        CoordinateSequence coordinates = ring.getCoordinateSequence();
        if (coordinates.size() < 2 || !ring.getEnvelopeInternal().covers(x, y)) {
            return Location.EXTERIOR;
        }
        int crossings = 0;
        double x1 = coordinates.getX(0);
        double y1 = coordinates.getY(0);
        for (int i = 1; i < coordinates.size(); i++) {
            double x2 = coordinates.getX(i);
            double y2 = coordinates.getY(i);
            int result = countSegment(x1, y1, x2, y2, x, y);
            if (result == ON_BOUNDARY) {
                return Location.BOUNDARY;
            }
            crossings += result;
            x1 = x2;
            y1 = y2;
        }
        return (crossings & 1) == 1 ? Location.INTERIOR : Location.EXTERIOR;
    }

    /**
     * Exact equivalent of JTS {@code RayCrossingCounter.countSegment(p1, p2)} for query point
     * {@code (x, y)}. Returns {@link #ON_BOUNDARY} if the point lies on the segment, {@code 1} if
     * the segment crosses the +X ray from {@code (x, y)}, or {@code 0} otherwise.
     */
    private static int countSegment(double x1, double y1, double x2, double y2, double x, double y)
    {
        if (x1 < x && x2 < x) {
            return 0;
        }
        if (x == x2 && y == y2) {
            return ON_BOUNDARY;
        }
        if (y1 == y && y2 == y) {
            if (x >= Math.min(x1, x2) && x <= Math.max(x1, x2)) {
                return ON_BOUNDARY;
            }
            return 0;
        }
        if ((y1 > y && y2 <= y) || (y2 > y && y1 <= y)) {
            int orientation = CGAlgorithmsDD.orientationIndex(x1, y1, x2, y2, x, y);
            if (orientation == 0) {
                return ON_BOUNDARY;
            }
            if (y2 < y1) {
                orientation = -orientation;
            }
            if (orientation == 1) {
                return 1;
            }
        }
        return 0;
    }

    private static void setBounds(double[] nodeBounds, int node, double minX, double maxX, double minY, double maxY)
    {
        nodeBounds[node * 4] = minX;
        nodeBounds[node * 4 + 1] = maxX;
        nodeBounds[node * 4 + 2] = minY;
        nodeBounds[node * 4 + 3] = maxY;
    }

    private static int segmentCount(LinearRing ring)
    {
        return Math.max(ring.getCoordinateSequence().size() - 1, 0);
    }

    private static int leafCount(int segmentCount)
    {
        return (segmentCount + LEAF_SIZE - 1) / LEAF_SIZE;
    }

    /**
     * Writes the ring's segments to {@code segments} at {@code offset}, sorted by Y-midpoint.
     */
    private static void sortSegments(LinearRing ring, Envelope ringEnvelope, long[] keys, int segmentCount, double[] segments, int offset)
    {
        // Packs the Y-midpoint, scaled to 30 bits, above the segment index. The order only affects pruning, not results.
        double scale = (1 << 30) / ringEnvelope.getHeight();
        CoordinateSequence coordinates = ring.getCoordinateSequence();
        for (int i = 0; i < segmentCount; i++) {
            double y1 = coordinates.getY(i);
            double y2 = coordinates.getY(i + 1);
            double midY = Math.min(y1, y2) + 0.5 * Math.abs(y2 - y1);
            keys[i] = ((long) ((midY - ringEnvelope.getMinY()) * scale) << 32) | i;
        }
        Arrays.sort(keys, 0, segmentCount);
        for (int i = 0; i < segmentCount; i++) {
            int segment = (int) keys[i];
            int target = (offset + i) * 4;
            segments[target] = coordinates.getX(segment);
            segments[target + 1] = coordinates.getY(segment);
            segments[target + 2] = coordinates.getX(segment + 1);
            segments[target + 3] = coordinates.getY(segment + 1);
        }
    }
}
