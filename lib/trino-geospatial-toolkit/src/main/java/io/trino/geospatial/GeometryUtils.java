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

import io.trino.spi.TrinoException;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.CoordinateSequence;
import org.locationtech.jts.geom.CoordinateSequenceFilter;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryCollection;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.LineString;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.MultiLineString;
import org.locationtech.jts.geom.MultiPoint;
import org.locationtech.jts.geom.MultiPolygon;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.geom.TopologyException;
import org.locationtech.jts.geom.impl.CoordinateArraySequence;
import org.locationtech.jts.geom.util.GeometryFixer;
import org.locationtech.jts.io.ParseException;
import org.locationtech.jts.io.geojson.GeoJsonReader;
import org.locationtech.jts.io.geojson.GeoJsonWriter;
import org.locationtech.jts.operation.union.UnaryUnionOp;
import org.locationtech.jts.operation.valid.IsValidOp;
import org.locationtech.jts.operation.valid.TopologyValidationError;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static java.lang.Math.abs;
import static java.lang.Math.clamp;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.stream.Collectors.joining;

public final class GeometryUtils
{
    /**
     * When set to {@code true} (JVM flag {@code -Dtrino.geospatial.legacy-lenient-overlay=true}),
     * an overlay or union operation that fails on a topologically invalid input repairs it with
     * {@link GeometryFixer} and retries once, matching the lenient behavior of the legacy Esri
     * engine. By default such a failure is reported as {@code INVALID_FUNCTION_ARGUMENT}.
     */
    public static final String LEGACY_LENIENT_OVERLAY_PROPERTY = "trino.geospatial.legacy-lenient-overlay";
    private static final boolean LEGACY_LENIENT_OVERLAY = parseLegacyLenientOverlay(System.getProperty(LEGACY_LENIENT_OVERLAY_PROPERTY));

    private static final GeometryFactory GEOMETRY_FACTORY = new GeometryFactory();
    private static final long POINT_INSTANCE_SIZE = instanceSize(Point.class);
    private static final long LINE_STRING_INSTANCE_SIZE = instanceSize(LineString.class);
    private static final long LINEAR_RING_INSTANCE_SIZE = instanceSize(LinearRing.class);
    private static final long POLYGON_INSTANCE_SIZE = instanceSize(Polygon.class);
    private static final long GEOMETRY_COLLECTION_INSTANCE_SIZE = instanceSize(GeometryCollection.class);
    private static final long COORDINATE_ARRAY_SEQUENCE_INSTANCE_SIZE = instanceSize(CoordinateArraySequence.class);
    private static final long COORDINATE_INSTANCE_SIZE = instanceSize(Coordinate.class);
    // Relative to the larger of the distance and the largest finite ordinate of the geometry.
    // The distance between two points rounds by a few multiples of 2^-53 of that value, which 2^-40 covers with a wide allowance.
    private static final double DISTANCE_ROUNDING_MARGIN = 0x1p-40;

    private GeometryUtils() {}

    /**
     * Do a best-effort attempt to estimate the memory size of a JTS geometry.
     */
    public static long estimateMemorySize(Geometry geometry)
    {
        if (geometry == null) {
            return 0;
        }

        if (geometry instanceof Point point) {
            return POINT_INSTANCE_SIZE + getCoordinateSequenceMemorySize(point.getCoordinateSequence());
        }
        if (geometry instanceof LinearRing linearRing) {
            return LINEAR_RING_INSTANCE_SIZE + getCoordinateSequenceMemorySize(linearRing.getCoordinateSequence());
        }
        if (geometry instanceof LineString lineString) {
            return LINE_STRING_INSTANCE_SIZE + getCoordinateSequenceMemorySize(lineString.getCoordinateSequence());
        }
        if (geometry instanceof Polygon polygon) {
            long size = POLYGON_INSTANCE_SIZE + sizeOfObjectArray(polygon.getNumInteriorRing());
            size += estimateMemorySize(polygon.getExteriorRing());
            for (int i = 0; i < polygon.getNumInteriorRing(); i++) {
                size += estimateMemorySize(polygon.getInteriorRingN(i));
            }
            return size;
        }
        if (geometry instanceof GeometryCollection geometryCollection) {
            long size = GEOMETRY_COLLECTION_INSTANCE_SIZE + sizeOfObjectArray(geometryCollection.getNumGeometries());
            for (int i = 0; i < geometryCollection.getNumGeometries(); i++) {
                size += estimateMemorySize(geometryCollection.getGeometryN(i));
            }
            return size;
        }

        return instanceSize(geometry.getClass());
    }

    public static Geometry jtsGeometryFromJson(String json)
    {
        try {
            return new GeoJsonReader().read(json);
        }
        catch (ParseException | IllegalArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid GeoJSON: " + e.getMessage(), e);
        }
    }

    public static String jsonFromJtsGeometry(Geometry geometry)
    {
        GeoJsonWriter geoJsonWriter = new GeoJsonWriter();
        geoJsonWriter.setEncodeCRS(false);
        return geoJsonWriter.write(geometry);
    }

    public static boolean disjoint(Geometry tileGeometry, Geometry geometry)
    {
        if (geometry instanceof GeometryCollection gc) {
            for (int i = 0; i < gc.getNumGeometries(); i++) {
                if (!disjoint(tileGeometry, gc.getGeometryN(i))) {
                    return false;
                }
            }
            return true;
        }
        return geometry.disjoint(tileGeometry);
    }

    public static boolean contains(Geometry geometry, Geometry tileGeometry)
    {
        if (geometry instanceof GeometryCollection gc &&
                !(geometry instanceof MultiPoint) &&
                !(geometry instanceof MultiLineString) &&
                !(geometry instanceof MultiPolygon)) {
            for (int i = 0; i < gc.getNumGeometries(); i++) {
                if (contains(gc.getGeometryN(i), tileGeometry)) {
                    return true;
                }
            }
            return false;
        }
        return geometry.contains(tileGeometry);
    }

    /**
     * Returns the envelope of the geometry expanded on every side by {@code distance} plus a margin that covers the rounding error of the distance to the geometry.
     * The result has finite bounds, like the result of {@link #toFiniteEnvelope(Envelope)}.
     */
    public static Envelope expandByDistance(Geometry geometry, double distance)
    {
        checkArgument(distance >= 0, "distance is negative or NaN");
        if (Double.isInfinite(distance)) {
            return new Envelope(-Double.MAX_VALUE, Double.MAX_VALUE, -Double.MAX_VALUE, Double.MAX_VALUE);
        }
        Envelope envelope = geometry.getEnvelopeInternal();
        double expansion = min(distance + max(distance, largestFiniteOrdinate(geometry, envelope)) * DISTANCE_ROUNDING_MARGIN, Double.MAX_VALUE);
        return new Envelope(
                finiteLowerBound(envelope.getMinX() - expansion),
                finiteUpperBound(envelope.getMaxX() + expansion),
                finiteLowerBound(envelope.getMinY() - expansion),
                finiteUpperBound(envelope.getMaxY() + expansion));
    }

    /**
     * Returns the envelope with infinite bounds moved to {@code -Double.MAX_VALUE} or {@code Double.MAX_VALUE} and NaN bounds widened to the whole axis.
     * Finite bounds keep the envelope centre defined, which an R-tree needs to order its entries.
     */
    public static Envelope toFiniteEnvelope(Envelope envelope)
    {
        if (hasFiniteBounds(envelope)) {
            return envelope;
        }
        return new Envelope(
                finiteLowerBound(envelope.getMinX()),
                finiteUpperBound(envelope.getMaxX()),
                finiteLowerBound(envelope.getMinY()),
                finiteUpperBound(envelope.getMaxY()));
    }

    private static double finiteLowerBound(double bound)
    {
        if (Double.isNaN(bound)) {
            return -Double.MAX_VALUE;
        }
        return clamp(bound, -Double.MAX_VALUE, Double.MAX_VALUE);
    }

    private static double finiteUpperBound(double bound)
    {
        if (Double.isNaN(bound)) {
            return Double.MAX_VALUE;
        }
        return clamp(bound, -Double.MAX_VALUE, Double.MAX_VALUE);
    }

    private static boolean hasFiniteBounds(Envelope envelope)
    {
        return Double.isFinite(envelope.getMinX()) && Double.isFinite(envelope.getMaxX()) && Double.isFinite(envelope.getMinY()) && Double.isFinite(envelope.getMaxY());
    }

    public static boolean hasNaNBound(Envelope envelope)
    {
        return Double.isNaN(envelope.getMinX()) || Double.isNaN(envelope.getMaxX()) || Double.isNaN(envelope.getMinY()) || Double.isNaN(envelope.getMaxY());
    }

    private static double largestFiniteOrdinate(Geometry geometry, Envelope envelope)
    {
        if (hasFiniteBounds(envelope)) {
            return max(
                    max(abs(envelope.getMinX()), abs(envelope.getMaxX())),
                    max(abs(envelope.getMinY()), abs(envelope.getMaxY())));
        }
        // An infinite or NaN bound hides the finite ordinates on its side of the envelope
        double largestOrdinate = 0;
        for (Coordinate coordinate : geometry.getCoordinates()) {
            largestOrdinate = max(largestOrdinate, max(finiteMagnitude(coordinate.x), finiteMagnitude(coordinate.y)));
        }
        return largestOrdinate;
    }

    // A non-finite ordinate has no rounding error to cover
    private static double finiteMagnitude(double ordinate)
    {
        if (Double.isFinite(ordinate)) {
            return abs(ordinate);
        }
        return 0;
    }

    public static boolean isPointOrRectangle(Geometry geometry, Envelope envelope)
    {
        if (geometry instanceof Point) {
            return true;
        }

        if (!(geometry instanceof Polygon polygon)) {
            return false;
        }

        if (polygon.getNumInteriorRing() > 0) {
            return false;
        }

        // Polygon has 5 points (4 corners + closing point that repeats the first)
        if (polygon.getNumPoints() != 5) {
            return false;
        }

        Set<Coordinate> corners = new HashSet<>();
        corners.add(new Coordinate(envelope.getMinX(), envelope.getMinY()));
        corners.add(new Coordinate(envelope.getMinX(), envelope.getMaxY()));
        corners.add(new Coordinate(envelope.getMaxX(), envelope.getMinY()));
        corners.add(new Coordinate(envelope.getMaxX(), envelope.getMaxY()));

        Coordinate[] coordinates = polygon.getExteriorRing().getCoordinates();
        // Check all 4 unique corners (skip the closing point which is same as first)
        for (int i = 0; i < 4; i++) {
            if (!corners.contains(coordinates[i])) {
                return false;
            }
        }

        return true;
    }

    /**
     * Returns whether the geometry is a polygon covering its whole envelope with a positive area.
     * Unlike {@link Polygon#isRectangle()}, rejects degenerate rings such as
     * {@code (0 0, 10 0, 10 10, 10 0, 0 0)}, whose consecutive edges run along the same axis.
     */
    public static boolean isProperRectangle(Geometry geometry)
    {
        if (!(geometry instanceof Polygon polygon) || !polygon.isRectangle()) {
            return false;
        }
        Envelope envelope = polygon.getEnvelopeInternal();
        if (!(envelope.getMinX() < envelope.getMaxX() && envelope.getMinY() < envelope.getMaxY())) {
            return false;
        }
        // Edges must alternate between horizontal and vertical, so that all four corners are visited
        CoordinateSequence coordinates = polygon.getExteriorRing().getCoordinateSequence();
        boolean previousXChanged = coordinates.getX(1) != coordinates.getX(0);
        for (int i = 2; i <= 4; i++) {
            boolean xChanged = coordinates.getX(i) != coordinates.getX(i - 1);
            if (xChanged == previousXChanged) {
                return false;
            }
            previousXChanged = xChanged;
        }
        return true;
    }

    /**
     * Unions two geometries, handling GeometryCollection inputs that JTS's
     * standard union method doesn't support.
     * <p>
     * When JTS fails because an operand is topologically invalid, {@code repairInvalidInputs}
     * selects between repairing the operand and retrying, and failing with a user error naming it.
     * Callers pass {@link #legacyLenientOverlay()}, so the repair is unreachable unless that
     * property is enabled.
     */
    public static Geometry safeUnion(Geometry left, Geometry right, boolean repairInvalidInputs)
    {
        // JTS union doesn't support GeometryCollection, so flatten and use UnaryUnionOp
        List<Geometry> geometries = new ArrayList<>();
        flattenGeometry(left, geometries);
        flattenGeometry(right, geometries);
        if (geometries.isEmpty()) {
            return GEOMETRY_FACTORY.createGeometryCollection();
        }
        try {
            return UnaryUnionOp.union(geometries);
        }
        catch (TopologyException failure) {
            boolean leftValid;
            boolean rightValid;
            try {
                leftValid = left.isValid();
                rightValid = right.isValid();
            }
            catch (RuntimeException validationFailure) {
                failure.addSuppressed(validationFailure);
                throw failure;
            }
            if (leftValid && rightValid) {
                throw failure;
            }
            if (!repairInvalidInputs) {
                throw invalidInputGeometryException(invalidInputs(left, right, leftValid, rightValid), failure);
            }

            try {
                // Repair the original inputs, not their components: an invalid MultiPolygon can consist of valid polygons
                List<Geometry> repairedGeometries = new ArrayList<>();
                flattenGeometry(leftValid ? left : GeometryFixer.fix(left), repairedGeometries);
                flattenGeometry(rightValid ? right : GeometryFixer.fix(right), repairedGeometries);
                if (repairedGeometries.isEmpty()) {
                    return GEOMETRY_FACTORY.createGeometryCollection();
                }
                return UnaryUnionOp.union(repairedGeometries);
            }
            catch (RuntimeException retryFailure) {
                throw invalidInputGeometryException(invalidInputs(left, right, leftValid, rightValid), failure, retryFailure);
            }
        }
    }

    /**
     * Whether {@link #LEGACY_LENIENT_OVERLAY_PROPERTY} is enabled.
     */
    public static boolean legacyLenientOverlay()
    {
        return LEGACY_LENIENT_OVERLAY;
    }

    static boolean parseLegacyLenientOverlay(String value)
    {
        if (value == null || value.equals("false")) {
            return false;
        }
        if (value.equals("true")) {
            return true;
        }
        throw new IllegalArgumentException("System property %s must be 'true' or 'false', but was: %s"
                .formatted(LEGACY_LENIENT_OVERLAY_PROPERTY, value));
    }

    public static TrinoException invalidInputGeometryException(List<Geometry> invalidInputs, TopologyException failure)
    {
        return new TrinoException(INVALID_FUNCTION_ARGUMENT, invalidInputGeometryMessage(invalidInputs), failure);
    }

    public static TrinoException invalidInputGeometryException(List<Geometry> invalidInputs, TopologyException failure, RuntimeException retryFailure)
    {
        failure.addSuppressed(retryFailure);
        return invalidInputGeometryException(invalidInputs, failure);
    }

    private static String invalidInputGeometryMessage(List<Geometry> invalidInputs)
    {
        String reasons = invalidInputs.stream()
                .limit(3)
                .map(GeometryUtils::describeInvalidity)
                .collect(joining("; "));
        if (invalidInputs.size() > 3) {
            reasons += " (and %s more invalid inputs)".formatted(invalidInputs.size() - 3);
        }
        return "Invalid input geometry: " + reasons;
    }

    private static List<Geometry> invalidInputs(Geometry left, Geometry right, boolean leftValid, boolean rightValid)
    {
        List<Geometry> invalidInputs = new ArrayList<>();
        if (!leftValid) {
            invalidInputs.add(left);
        }
        if (!rightValid) {
            invalidInputs.add(right);
        }
        return invalidInputs;
    }

    private static String describeInvalidity(Geometry geometry)
    {
        TopologyValidationError error = new IsValidOp(geometry).getValidationError();
        if (error == null) {
            return "unknown validity error";
        }
        Coordinate coordinate = error.getCoordinate();
        if (coordinate == null) {
            return error.getMessage();
        }
        return "%s at or near (%s %s)".formatted(error.getMessage(), coordinate.getX(), coordinate.getY());
    }

    /**
     * Returns the geometry with -0.0 X and Y ordinates replaced by 0.0, or the geometry itself
     * when it has none. {@code RelateNG} keys points by {@link Coordinate#hashCode()}, which
     * tells -0.0 from 0.0, so equal points would otherwise compare as different.
     */
    public static Geometry normalizeSignedZeros(Geometry geometry)
    {
        NegativeZeroFilter finder = NegativeZeroFilter.finder();
        geometry.apply(finder);
        if (!finder.found) {
            return geometry;
        }
        // Copy, since the input may be a constant shared across threads
        Geometry normalized = geometry.copy();
        normalized.apply(NegativeZeroFilter.replacer());
        return normalized;
    }

    private static final class NegativeZeroFilter
            implements CoordinateSequenceFilter
    {
        private final boolean replace;
        private boolean found;

        private NegativeZeroFilter(boolean replace)
        {
            this.replace = replace;
        }

        private static NegativeZeroFilter finder()
        {
            return new NegativeZeroFilter(false);
        }

        private static NegativeZeroFilter replacer()
        {
            return new NegativeZeroFilter(true);
        }

        @Override
        public void filter(CoordinateSequence sequence, int index)
        {
            for (int ordinate = 0; ordinate < 2; ordinate++) {
                if (isNegativeZero(sequence.getOrdinate(index, ordinate))) {
                    found = true;
                    if (replace) {
                        sequence.setOrdinate(index, ordinate, 0.0);
                    }
                }
            }
        }

        @Override
        public boolean isDone()
        {
            return found && !replace;
        }

        @Override
        public boolean isGeometryChanged()
        {
            return replace && found;
        }

        private static boolean isNegativeZero(double value)
        {
            return Double.doubleToRawLongBits(value) == Long.MIN_VALUE;
        }
    }

    /**
     * Create a JTS Point from x/y coordinates.
     */
    public static Point createPoint(double x, double y)
    {
        Coordinate coordinate = new Coordinate(x, y);
        return GEOMETRY_FACTORY.createPoint(coordinate);
    }

    private static void flattenGeometry(Geometry geometry, List<Geometry> output)
    {
        if (geometry.isEmpty()) {
            return;
        }
        if (geometry instanceof GeometryCollection gc) {
            for (int i = 0; i < gc.getNumGeometries(); i++) {
                flattenGeometry(gc.getGeometryN(i), output);
            }
        }
        else {
            output.add(geometry);
        }
    }

    private static long getCoordinateSequenceMemorySize(CoordinateSequence coordinateSequence)
    {
        return COORDINATE_ARRAY_SEQUENCE_INSTANCE_SIZE +
                sizeOfObjectArray(coordinateSequence.size()) +
                (long) coordinateSequence.size() * COORDINATE_INSTANCE_SIZE;
    }
}
