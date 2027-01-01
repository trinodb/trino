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
package io.trino.plugin.geospatial;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Joiner;
import com.google.common.base.VerifyException;
import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.trino.geospatial.GeometryType;
import io.trino.geospatial.KdbTree;
import io.trino.geospatial.Rectangle;
import io.trino.geospatial.epsg.EpsgCoordinateTransforms;
import io.trino.geospatial.epsg.EpsgException;
import io.trino.geospatial.serde.EsriShapeReader;
import io.trino.geospatial.serde.JtsGeometrySerde;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.SqlRow;
import io.trino.spi.function.Description;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.StandardTypes;
import org.locationtech.jts.algorithm.MinimumBoundingCircle;
import org.locationtech.jts.algorithm.MinimumDiameter;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.CoordinateSequence;
import org.locationtech.jts.geom.CoordinateSequenceFilter;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryCollection;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.IntersectionMatrix;
import org.locationtech.jts.geom.LineString;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.MultiLineString;
import org.locationtech.jts.geom.MultiPoint;
import org.locationtech.jts.geom.MultiPolygon;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.geom.PrecisionModel;
import org.locationtech.jts.geom.TopologyException;
import org.locationtech.jts.geom.impl.CoordinateArraySequence;
import org.locationtech.jts.geom.util.GeometryFixer;
import org.locationtech.jts.io.ParseException;
import org.locationtech.jts.io.WKTReader;
import org.locationtech.jts.io.WKTWriter;
import org.locationtech.jts.io.kml.KMLReader;
import org.locationtech.jts.linearref.LengthIndexedLine;
import org.locationtech.jts.operation.distance.DistanceOp;
import org.locationtech.jts.operation.linemerge.LineMerger;
import org.locationtech.jts.operation.overlayng.OverlayNG;
import org.locationtech.jts.operation.overlayng.OverlayNGRobust;
import org.locationtech.jts.operation.polygonize.Polygonizer;
import org.locationtech.jts.operation.relateng.RelateNG;
import org.locationtech.jts.operation.union.UnaryUnionOp;
import org.locationtech.jts.operation.valid.IsValidOp;
import org.locationtech.jts.operation.valid.TopologyValidationError;
import org.locationtech.jts.precision.GeometryPrecisionReducer;
import org.locationtech.jts.triangulate.VoronoiDiagramBuilder;
import org.opengis.referencing.operation.MathTransform;
import org.opengis.referencing.operation.TransformException;
import org.opengis.util.FactoryException;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.NoSuchElementException;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.geospatial.GeometryType.GEOMETRY_COLLECTION;
import static io.trino.geospatial.GeometryType.LINE_STRING;
import static io.trino.geospatial.GeometryType.MULTI_LINE_STRING;
import static io.trino.geospatial.GeometryType.MULTI_POINT;
import static io.trino.geospatial.GeometryType.MULTI_POLYGON;
import static io.trino.geospatial.GeometryType.POINT;
import static io.trino.geospatial.GeometryType.POLYGON;
import static io.trino.geospatial.GeometryUtils.expandByDistance;
import static io.trino.geospatial.GeometryUtils.hasNaNBound;
import static io.trino.geospatial.GeometryUtils.invalidInputGeometryException;
import static io.trino.geospatial.GeometryUtils.jsonFromJtsGeometry;
import static io.trino.geospatial.GeometryUtils.jtsGeometryFromJson;
import static io.trino.geospatial.GeometryUtils.legacyLenientOverlay;
import static io.trino.geospatial.GeometryUtils.normalizeSignedZeros;
import static io.trino.geospatial.GeometryUtils.toFiniteEnvelope;
import static io.trino.geospatial.serde.JtsGeometrySerde.hasZ;
import static io.trino.geospatial.serde.JtsGeometrySerde.serializeWithoutSrid;
import static io.trino.geospatial.serde.JtsGeometrySerde.validateAndGetSrid;
import static io.trino.plugin.geospatial.GeometryType.GEOMETRY;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.block.RowValueBuilder.buildRowValue;
import static io.trino.spi.type.StandardTypes.BIGINT;
import static io.trino.spi.type.StandardTypes.BOOLEAN;
import static io.trino.spi.type.StandardTypes.DOUBLE;
import static io.trino.spi.type.StandardTypes.INTEGER;
import static io.trino.spi.type.StandardTypes.TINYINT;
import static io.trino.spi.type.StandardTypes.VARBINARY;
import static io.trino.spi.type.StandardTypes.VARCHAR;
import static java.lang.Double.isInfinite;
import static java.lang.Double.isNaN;
import static java.lang.Math.PI;
import static java.lang.Math.abs;
import static java.lang.Math.atan2;
import static java.lang.Math.cos;
import static java.lang.Math.sin;
import static java.lang.Math.sqrt;
import static java.lang.Math.toIntExact;
import static java.lang.Math.toRadians;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static org.locationtech.jts.simplify.TopologyPreservingSimplifier.simplify;

public final class GeoFunctions
{
    private static final Joiner OR_JOINER = Joiner.on(" or ");
    private static final GeometryFactory GEOMETRY_FACTORY = new GeometryFactory();
    private static final double EARTH_RADIUS_KM = 6371.01;
    private static final double EARTH_RADIUS_M = EARTH_RADIUS_KM * 1000.0;
    private static final Block EMPTY_ARRAY_OF_INTS = IntegerType.INTEGER.createFixedSizeBlockBuilder(0).build();

    private static final float MIN_LATITUDE = -90;
    private static final float MAX_LATITUDE = 90;
    private static final float MIN_LONGITUDE = -180;
    private static final float MAX_LONGITUDE = 180;

    // A block holds less than 2^31 bytes, and a serialized point takes up to 33 bytes (3D with SRID)
    private static final int MAX_INTERPOLATED_POINTS = 65_000_000;

    private static final double MAX_JTS_SCALED_ORDINATE = 0x1p63;

    private static final int HADOOP_SHAPE_SIZE_WKID = 4;
    private static final int HADOOP_SHAPE_SIZE_TYPE = 1;

    private static final Set<String> VALID_SPHERICAL_GEOGRAPHY_LEAF_TYPES = Set.of(
            "Point", "LineString", "LinearRing", "Polygon");

    private static final EnumSet<GeometryType> VALID_TYPES_FOR_ST_POINTS = EnumSet.of(
            LINE_STRING, POLYGON, POINT, MULTI_POINT, MULTI_LINE_STRING, MULTI_POLYGON, GEOMETRY_COLLECTION);

    private GeoFunctions() {}

    @Description("Returns a Geometry type LineString object from Well-Known Text representation (WKT)")
    @ScalarFunction("ST_LineFromText")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry parseLine(@SqlType(VARCHAR) Slice input)
    {
        Geometry geometry = geometryFromText(input);
        validateType("ST_LineFromText", geometry, EnumSet.of(LINE_STRING));
        return geometry;
    }

    @Description("Returns a LineString from an array of points")
    @ScalarFunction("ST_LineString")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stLineString(@SqlType("array(" + StandardTypes.GEOMETRY + ")") Block input)
    {
        List<Coordinate> coordinates = new ArrayList<>();
        Coordinate previousCoordinate = null;
        int srid = 0;
        for (int i = 0; i < input.getPositionCount(); i++) {
            Slice slice = GEOMETRY.getSlice(input, i);

            if (slice.getInput().available() == 0) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("Invalid input to ST_LineString: null point at index %s", i + 1));
            }

            Geometry geometry = JtsGeometrySerde.deserialize(slice);
            if (!(geometry instanceof Point point)) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("ST_LineString takes only an array of valid points, %s was passed", geometry.getGeometryType()));
            }

            if (point.isEmpty()) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("Invalid input to ST_LineString: empty point at index %s", i + 1));
            }
            srid = accumulateSrid(srid, point.getSRID());

            Coordinate coordinate = point.getCoordinate();
            if (previousCoordinate != null && coordinate.equals3D(previousCoordinate)) {
                throw new TrinoException(
                        INVALID_FUNCTION_ARGUMENT,
                        format("Invalid input to ST_LineString: consecutive duplicate points at index %s", i + 1));
            }
            coordinates.add(coordinate);
            previousCoordinate = coordinate;
        }
        // A linestring needs 0 or >= 2 points; single point returns empty
        if (coordinates.size() == 1) {
            return withSrid(GEOMETRY_FACTORY.createLineString(), srid);
        }
        return withSrid(GEOMETRY_FACTORY.createLineString(coordinates.toArray(new Coordinate[0])), srid);
    }

    @Description("Returns a Geometry type Point object with the given coordinate values")
    @ScalarFunction("ST_Point")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stPoint(@SqlType(DOUBLE) double x, @SqlType(DOUBLE) double y)
    {
        return GEOMETRY_FACTORY.createPoint(new Coordinate(x, y));
    }

    @Description("Returns a Geometry type Point object with the given coordinate values and SRID")
    @ScalarFunction("ST_Point")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stPoint(@SqlType(DOUBLE) double x, @SqlType(DOUBLE) double y, @SqlType(INTEGER) long srid)
    {
        return withSrid(stPoint(x, y), toIntExact(srid));
    }

    @Description("Returns a Geometry type Point object with the given X, Y, and Z coordinate values")
    @ScalarFunction("ST_Point")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stPoint(@SqlType(DOUBLE) double x, @SqlType(DOUBLE) double y, @SqlType(DOUBLE) double z)
    {
        validateFiniteZ(z);
        return GEOMETRY_FACTORY.createPoint(new Coordinate(x, y, z));
    }

    @Description("Returns a Geometry type Point object with the given X, Y, and Z coordinate values and SRID")
    @ScalarFunction("ST_Point")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stPoint(@SqlType(DOUBLE) double x, @SqlType(DOUBLE) double y, @SqlType(DOUBLE) double z, @SqlType(INTEGER) long srid)
    {
        return withSrid(stPoint(x, y, z), toIntExact(srid));
    }

    @Description("Returns a Geometry with Z coordinates removed")
    @ScalarFunction("ST_Force2D")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stForce2D(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        Geometry result = geometry.copy();
        result.apply(new CoordinateSequenceFilter()
        {
            @Override
            public void filter(CoordinateSequence sequence, int index)
            {
                if (sequence.getDimension() > CoordinateSequence.Z) {
                    sequence.setOrdinate(index, CoordinateSequence.Z, Double.NaN);
                }
            }

            @Override
            public boolean isDone()
            {
                return false;
            }

            @Override
            public boolean isGeometryChanged()
            {
                return true;
            }
        });
        result.setSRID(geometry.getSRID());
        return result;
    }

    @Description("Returns a Geometry with missing Z coordinates set to zero")
    @ScalarFunction("ST_Force3D")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stForce3D(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        return stForce3D(geometry, 0.0);
    }

    @Description("Returns a Geometry with missing Z coordinates set to the specified value")
    @ScalarFunction("ST_Force3D")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stForce3D(@SqlType(StandardTypes.GEOMETRY) Geometry geometry, @SqlType(DOUBLE) double z)
    {
        validateFiniteZ(z);

        Geometry result = fillMissingZ(geometry, z);
        result.setSRID(geometry.getSRID());
        return result;
    }

    // Coordinate sequences of geometries read from WKB may have no Z slot, so they cannot be updated in place.
    // GeometryEditor is not used for the rebuild because it drops empty collection members.
    private static Geometry fillMissingZ(Geometry geometry, double z)
    {
        GeometryFactory geometryFactory = geometry.getFactory();
        return switch (geometry) {
            case Point point -> geometryFactory.createPoint(fillMissingZ(point.getCoordinateSequence(), z));
            case LinearRing ring -> geometryFactory.createLinearRing(fillMissingZ(ring.getCoordinateSequence(), z));
            case LineString lineString -> geometryFactory.createLineString(fillMissingZ(lineString.getCoordinateSequence(), z));
            case Polygon polygon -> {
                LinearRing shell = geometryFactory.createLinearRing(fillMissingZ(polygon.getExteriorRing().getCoordinateSequence(), z));
                LinearRing[] holes = new LinearRing[polygon.getNumInteriorRing()];
                for (int i = 0; i < holes.length; i++) {
                    holes[i] = geometryFactory.createLinearRing(fillMissingZ(polygon.getInteriorRingN(i).getCoordinateSequence(), z));
                }
                yield geometryFactory.createPolygon(shell, holes);
            }
            case MultiPoint multiPoint -> geometryFactory.createMultiPoint(Arrays.copyOf(fillMissingZInParts(multiPoint, z), multiPoint.getNumGeometries(), Point[].class));
            case MultiLineString multiLineString -> geometryFactory.createMultiLineString(Arrays.copyOf(fillMissingZInParts(multiLineString, z), multiLineString.getNumGeometries(), LineString[].class));
            case MultiPolygon multiPolygon -> geometryFactory.createMultiPolygon(Arrays.copyOf(fillMissingZInParts(multiPolygon, z), multiPolygon.getNumGeometries(), Polygon[].class));
            case GeometryCollection collection -> geometryFactory.createGeometryCollection(fillMissingZInParts(collection, z));
            default -> throw new VerifyException("Unsupported geometry type: " + geometry.getGeometryType());
        };
    }

    private static Geometry[] fillMissingZInParts(GeometryCollection collection, double z)
    {
        Geometry[] parts = new Geometry[collection.getNumGeometries()];
        for (int i = 0; i < parts.length; i++) {
            parts[i] = fillMissingZ(collection.getGeometryN(i), z);
        }
        return parts;
    }

    private static CoordinateSequence fillMissingZ(CoordinateSequence sequence, double z)
    {
        // Rebuilding the coordinates would silently drop the measure values
        if (sequence.hasM()) {
            throw new TrinoException(NOT_SUPPORTED, "Geospatial values with measure coordinates are not supported");
        }
        Coordinate[] coordinates = new Coordinate[sequence.size()];
        for (int i = 0; i < coordinates.length; i++) {
            double currentZ = sequence.getZ(i);
            coordinates[i] = new Coordinate(sequence.getX(i), sequence.getY(i), isNaN(currentZ) ? z : currentZ);
        }
        return new CoordinateArraySequence(coordinates, 3);
    }

    @Description("Returns a Geometry collection from an array of geometries")
    @ScalarFunction("ST_Collect")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stCollect(@SqlType("array(" + StandardTypes.GEOMETRY + ")") Block input)
    {
        return stCollectGeometries(getGeometriesFromBlock(input));
    }

    @Description("Returns a LineString formed from an array of points or linestrings")
    @ScalarFunction("ST_MakeLine")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stMakeLine(@SqlType("array(" + StandardTypes.GEOMETRY + ")") Block input)
    {
        List<Coordinate> coordinates = new ArrayList<>();
        int srid = 0;
        for (int i = 0; i < input.getPositionCount(); i++) {
            if (input.isNull(i)) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("Invalid input to ST_MakeLine: null at index %s", i + 1));
            }

            Geometry geometry = (Geometry) GEOMETRY.getObject(input, i);
            srid = accumulateSrid(srid, geometry.getSRID());
            if (geometry.isEmpty()) {
                continue;
            }
            if (geometry instanceof Point point) {
                addCoordinate(coordinates, point.getCoordinate());
            }
            else if (geometry instanceof LineString lineString) {
                for (Coordinate coordinate : lineString.getCoordinates()) {
                    addCoordinate(coordinates, coordinate);
                }
            }
            else {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("ST_MakeLine only applies to POINT or LINE_STRING inputs. Input type at index %s is: %s", i + 1, GeometryType.getForJtsGeometryType(geometry.getGeometryType())));
            }
        }

        if (coordinates.size() < 2) {
            return withSrid(GEOMETRY_FACTORY.createLineString(), srid);
        }
        return withSrid(GEOMETRY_FACTORY.createLineString(coordinates.toArray(new Coordinate[0])), srid);
    }

    @Description("Returns a Polygon formed from a shell LineString")
    @ScalarFunction("ST_MakePolygon")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stMakePolygon(@SqlType(StandardTypes.GEOMETRY) Geometry shell)
    {
        return stMakePolygon(shell, null);
    }

    @Description("Returns a Polygon formed from a shell LineString and an array of hole LineStrings")
    @ScalarFunction("ST_MakePolygon")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stMakePolygon(@SqlType(StandardTypes.GEOMETRY) Geometry shell, @SqlType("array(" + StandardTypes.GEOMETRY + ")") Block holes)
    {
        validateType("ST_MakePolygon", shell, EnumSet.of(LINE_STRING));
        if (shell.isEmpty()) {
            return withSrid(GEOMETRY_FACTORY.createPolygon(), shell.getSRID());
        }

        LinearRing shellRing = makeLinearRing("shell", (LineString) shell);
        int srid = shell.getSRID();
        List<LinearRing> holeRings = new ArrayList<>();
        if (holes != null) {
            for (int i = 0; i < holes.getPositionCount(); i++) {
                if (holes.isNull(i)) {
                    throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("Invalid input to ST_MakePolygon: null hole at index %s", i + 1));
                }
                Geometry hole = (Geometry) GEOMETRY.getObject(holes, i);
                validateType("ST_MakePolygon", hole, EnumSet.of(LINE_STRING));
                srid = accumulateSrid(srid, hole.getSRID());
                if (hole.isEmpty()) {
                    continue;
                }
                holeRings.add(makeLinearRing("hole at index " + (i + 1), (LineString) hole));
            }
        }

        return withSrid(GEOMETRY_FACTORY.createPolygon(shellRing, holeRings.toArray(new LinearRing[0])), srid);
    }

    @Description("Returns a multi-geometry for Point, LineString, or Polygon inputs")
    @ScalarFunction("ST_Multi")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stMulti(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        if (geometry instanceof Point point) {
            if (point.isEmpty()) {
                return withSrid(GEOMETRY_FACTORY.createMultiPoint(), geometry.getSRID());
            }
            return withSrid(GEOMETRY_FACTORY.createMultiPoint(new Point[] {point}), geometry.getSRID());
        }
        if (geometry instanceof LineString lineString) {
            if (lineString.isEmpty()) {
                return withSrid(GEOMETRY_FACTORY.createMultiLineString(), geometry.getSRID());
            }
            return withSrid(GEOMETRY_FACTORY.createMultiLineString(new LineString[] {lineString}), geometry.getSRID());
        }
        if (geometry instanceof Polygon polygon) {
            if (polygon.isEmpty()) {
                return withSrid(GEOMETRY_FACTORY.createMultiPolygon(), geometry.getSRID());
            }
            return withSrid(GEOMETRY_FACTORY.createMultiPolygon(new Polygon[] {polygon}), geometry.getSRID());
        }
        return geometry;
    }

    @SqlNullable
    @Description("Returns a multi-point geometry formed from input points")
    @ScalarFunction("ST_MultiPoint")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stMultiPoint(@SqlType("array(" + StandardTypes.GEOMETRY + ")") Block input)
    {
        List<Point> points = new ArrayList<>();
        int srid = 0;
        for (int i = 0; i < input.getPositionCount(); i++) {
            if (input.isNull(i)) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("Invalid input to ST_MultiPoint: null at index %s", i + 1));
            }

            Slice slice = GEOMETRY.getSlice(input, i);
            Geometry geometry = JtsGeometrySerde.deserialize(slice);
            if (!(geometry instanceof Point point)) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("Invalid input to ST_MultiPoint: geometry is not a point: %s at index %s", geometry.getGeometryType(), i + 1));
            }
            if (point.isEmpty()) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("Invalid input to ST_MultiPoint: empty point at index %s", i + 1));
            }
            srid = accumulateSrid(srid, point.getSRID());

            points.add(point);
        }
        if (points.isEmpty()) {
            return null;
        }
        return withSrid(GEOMETRY_FACTORY.createMultiPoint(points.toArray(new Point[0])), srid);
    }

    @Description("Returns a Geometry type Polygon object from Well-Known Text representation (WKT)")
    @ScalarFunction("ST_Polygon")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stPolygon(@SqlType(VARCHAR) Slice input)
    {
        Geometry geometry = geometryFromText(input);
        validateType("ST_Polygon", geometry, EnumSet.of(POLYGON));
        return geometry;
    }

    @Description("Returns the 2D Euclidean area of a geometry")
    @ScalarFunction("ST_Area")
    @SqlType(DOUBLE)
    public static double stArea(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        return geometry.getArea();
    }

    @Description("Returns a Geometry type object from Well-Known Text representation (WKT)")
    @ScalarFunction("ST_GeometryFromText")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stGeometryFromText(@SqlType(VARCHAR) Slice input)
    {
        return geometryFromText(input);
    }

    @Description("Returns a Geometry type object from Extended Well-Known Text representation (EWKT)")
    @ScalarFunction("ST_GeomFromEWKT")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stGeomFromEwkt(@SqlType(VARCHAR) Slice input)
    {
        return geometryFromEwkt(input);
    }

    @Description("Returns a Geometry type object from Well-Known Binary representation (WKB or EWKB)")
    @ScalarFunction("ST_GeomFromBinary")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stGeomFromBinary(@SqlType(VARBINARY) Slice input)
    {
        // Parse the WKB/EWKB format - WKBReader handles both WKB (SRID=0) and EWKB (preserves SRID)
        try {
            return JtsGeometrySerde.deserialize(input);
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, e.getMessage(), e);
        }
    }

    @Description("Returns the spatial reference identifier for the geometry")
    @ScalarFunction("ST_SRID")
    @SqlType(INTEGER)
    public static long stSrid(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        return geometry.getSRID();
    }

    @Description("Sets the spatial reference identifier for the geometry")
    @ScalarFunction("ST_SetSRID")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stSetSrid(@SqlType(StandardTypes.GEOMETRY) Geometry geometry, @SqlType(INTEGER) long srid)
    {
        geometry.setSRID(toIntExact(srid));
        return geometry;
    }

    @Description("Transforms a geometry from its source SRID to the target SRID")
    @ScalarFunction("ST_Transform")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stTransform(@SqlType(StandardTypes.GEOMETRY) Geometry geometry, @SqlType(INTEGER) long targetSrid)
    {
        return transformGeometry(geometry, targetSrid, false);
    }

    @Description("Transforms the X and Y coordinates of a geometry while preserving Z unchanged")
    @ScalarFunction("ST_TransformXY")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stTransformXy(@SqlType(StandardTypes.GEOMETRY) Geometry geometry, @SqlType(INTEGER) long targetSrid)
    {
        return transformGeometry(geometry, targetSrid, true);
    }

    private static Geometry transformGeometry(Geometry geometry, long targetSrid, boolean preserveZ)
    {
        int sourceSrid = geometry.getSRID();
        if (sourceSrid == 0) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Cannot transform geometry with SRID 0; use ST_SetSRID to set the source SRID");
        }

        int target = toIntExact(targetSrid);
        if (target == 0) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "targetSrid must be non-zero");
        }

        Geometry result = geometry.copy();
        if (sourceSrid == target || geometry.isEmpty()) {
            result.setSRID(target);
            return result;
        }

        MathTransform transform = transform(sourceSrid, target);
        if (!preserveZ && hasZ(geometry)) {
            throw new TrinoException(
                    NOT_SUPPORTED,
                    "ST_Transform cannot transform Z coordinates using a two-dimensional CRS; use ST_TransformXY to transform X and Y while preserving Z unchanged");
        }
        result.apply(new CoordinateSequenceFilter()
        {
            private final double[] source = new double[2];
            private final double[] transformed = new double[2];

            @Override
            public void filter(CoordinateSequence sequence, int index)
            {
                source[0] = sequence.getX(index);
                source[1] = sequence.getY(index);
                try {
                    transform.transform(source, 0, transformed, 0, 1);
                }
                catch (TransformException e) {
                    throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("Cannot transform coordinate from SRID %s to %s", sourceSrid, target), e);
                }
                sequence.setOrdinate(index, 0, transformed[0]);
                sequence.setOrdinate(index, 1, transformed[1]);
            }

            @Override
            public boolean isDone()
            {
                return false;
            }

            @Override
            public boolean isGeometryChanged()
            {
                return true;
            }
        });
        result.setSRID(target);
        return result;
    }

    @Description("Returns the Extended Well-Known Binary (EWKB) representation of the geometry")
    @ScalarFunction("ST_AsEWKB")
    @SqlType(VARBINARY)
    public static Slice stAsEwkb(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        return JtsGeometrySerde.serialize(geometry);
    }

    @Description("Returns a Geometry type object from OGC KML representation")
    @ScalarFunction("ST_GeomFromKML")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stGeomFromKML(@SqlType(VARCHAR) Slice input)
    {
        return geomFromKML(input);
    }

    @Description("Returns a Geometry type object from Spatial Framework for Hadoop representation")
    @ScalarFunction("geometry_from_hadoop_shape")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry geometryFromHadoopShape(@SqlType(VARBINARY) Slice input)
    {
        requireNonNull(input, "input is null");

        // Check minimum length (SRID + type + at least some shape data)
        int minOffset = HADOOP_SHAPE_SIZE_WKID + HADOOP_SHAPE_SIZE_TYPE;
        if (input.length() <= minOffset) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Hadoop shape input is too short");
        }
        int srid = input.getInt(0);

        // Validate OGC type (valid types are 0-6)
        byte hadoopShapeType = input.getByte(HADOOP_SHAPE_SIZE_WKID);
        if (hadoopShapeType < 0 || hadoopShapeType > 6) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid Hadoop shape type: " + hadoopShapeType);
        }

        try {
            Slice shapeSlice = input.slice(minOffset, input.length() - minOffset);

            // Peek at ESRI shape type to validate it matches the OGC type
            int esriShapeType = shapeSlice.getInt(0);  // peek at first 4 bytes
            validateShapeTypeMatch(hadoopShapeType, esriShapeType);

            Geometry geometry = EsriShapeReader.read(shapeSlice);

            // For empty geometries, use the OGC type to determine the correct Multi type
            // OGC types: 0=unknown, 1=point, 2=linestring, 3=polygon, 4=multipoint, 5=multilinestring, 6=multipolygon
            if (geometry.isEmpty()) {
                geometry = switch (hadoopShapeType) {
                    case 4 -> GEOMETRY_FACTORY.createMultiPoint();
                    case 5 -> GEOMETRY_FACTORY.createMultiLineString();
                    case 6 -> GEOMETRY_FACTORY.createMultiPolygon();
                    default -> geometry;
                };
            }

            geometry.setSRID(srid);
            return geometry;
        }
        catch (IndexOutOfBoundsException | UnsupportedOperationException | IllegalArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid Hadoop shape", e);
        }
    }

    @Description("Converts a Geometry object to a SphericalGeography object")
    @ScalarFunction("to_spherical_geography")
    @SqlType(StandardTypes.SPHERICAL_GEOGRAPHY)
    public static Geometry toSphericalGeography(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        Envelope envelope = geometry.getEnvelopeInternal();
        if (!envelope.isNull()) {
            checkLatitude(envelope.getMinY());
            checkLatitude(envelope.getMaxY());
            checkLongitude(envelope.getMinX());
            checkLongitude(envelope.getMaxX());
        }

        // Check for 3D geometry
        for (Coordinate coord : geometry.getCoordinates()) {
            if (!isNaN(coord.getZ())) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Cannot convert 3D geometry to a spherical geography");
            }
        }

        // Validate geometry types
        validateSphericalGeographyTypes(geometry);

        return geometry;
    }

    private static void validateSphericalGeographyTypes(Geometry geometry)
    {
        // For collections (including MultiPoint, MultiLineString, MultiPolygon), recursively check each component
        if (geometry instanceof GeometryCollection gc) {
            for (int i = 0; i < gc.getNumGeometries(); i++) {
                validateSphericalGeographyTypes(gc.getGeometryN(i));
            }
        }
        else {
            // Leaf geometry types: Point, LineString, LinearRing, Polygon
            String type = geometry.getGeometryType();
            if (!VALID_SPHERICAL_GEOGRAPHY_LEAF_TYPES.contains(type)) {
                throw new TrinoException(
                        INVALID_FUNCTION_ARGUMENT,
                        "Cannot convert geometry of this type to spherical geography: " + type);
            }
        }
    }

    @Description("Converts a SphericalGeography object to a Geometry object.")
    @ScalarFunction("to_geometry")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry toGeometry(@SqlType(StandardTypes.SPHERICAL_GEOGRAPHY) Geometry geometry)
    {
        // Every SphericalGeography object is a valid geometry object
        return geometry;
    }

    @Description("Returns the Well-Known Text (WKT) representation of the geometry")
    @ScalarFunction("ST_AsText")
    @SqlType(VARCHAR)
    public static Slice stAsText(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        return utf8Slice(writeWkt(geometry));
    }

    @Description("Returns the Extended Well-Known Text (EWKT) representation of the geometry, including SRID")
    @ScalarFunction("ST_AsEWKT")
    @SqlType(VARCHAR)
    public static Slice stAsEwkt(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        String wkt = writeWkt(geometry);
        int srid = geometry.getSRID();
        if (srid != 0) {
            return utf8Slice("SRID=" + srid + ";" + wkt);
        }
        return utf8Slice(wkt);
    }

    @Description("Returns the Well-Known Binary (WKB) representation of the geometry")
    @ScalarFunction("ST_AsBinary")
    @SqlType(VARBINARY)
    public static Slice stAsBinary(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        // Strip SRID for WKB compatibility while preserving Z when present.
        return serializeWithoutSrid(geometry);
    }

    @SqlNullable
    @Description("Returns the geometry that represents all points whose distance from the specified geometry is less than or equal to the specified distance")
    @ScalarFunction("ST_Buffer")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stBuffer(@SqlType(StandardTypes.GEOMETRY) Geometry geometry, @SqlType(DOUBLE) double distance)
    {
        if (isNaN(distance)) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "distance is NaN");
        }

        if (distance < 0) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "distance is negative");
        }

        if (distance == 0) {
            return geometry;
        }

        if (geometry.isEmpty()) {
            return null;
        }
        Geometry result = geometry.buffer(distance);
        result.setSRID(geometry.getSRID());
        return result;
    }

    @Description("Returns the Point value that is the mathematical centroid of a Geometry")
    @ScalarFunction("ST_Centroid")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stCentroid(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        validateType("ST_Centroid", geometry, EnumSet.of(POINT, MULTI_POINT, LINE_STRING, MULTI_LINE_STRING, POLYGON, MULTI_POLYGON));
        GeometryType geometryType = GeometryType.getForJtsGeometryType(geometry.getGeometryType());
        if (geometryType == POINT) {
            return geometry;
        }

        if (geometry.isEmpty()) {
            Point result = geometry.getFactory().createPoint();
            result.setSRID(geometry.getSRID());
            return result;
        }

        Point result = geometry.getCentroid();
        result.setSRID(geometry.getSRID());
        return result;
    }

    @Description("Returns the minimum convex geometry that encloses all input geometries")
    @ScalarFunction("ST_ConvexHull")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stConvexHull(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        if (geometry.isEmpty()) {
            return geometry;
        }
        if (GeometryType.getForJtsGeometryType(geometry.getGeometryType()) == POINT) {
            return geometry;
        }
        Geometry result = geometry.convexHull();
        result.setSRID(geometry.getSRID());
        return result;
    }

    @Description("Return the coordinate dimension of the Geometry")
    @ScalarFunction("ST_CoordDim")
    @SqlType(TINYINT)
    public static long stCoordinateDimension(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        Coordinate[] coordinates = geometry.getCoordinates();
        // Check if any coordinate has a valid Z value (non-NaN)
        for (Coordinate coordinate : coordinates) {
            if (!isNaN(coordinate.getZ())) {
                return 3;
            }
        }
        return 2;
    }

    @Description("Returns the inherent dimension of this Geometry object, which must be less than or equal to the coordinate dimension")
    @ScalarFunction("ST_Dimension")
    @SqlType(TINYINT)
    public static long stDimension(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        return geometry.getDimension();
    }

    @SqlNullable
    @Description("Returns TRUE if the LineString or Multi-LineString's start and end points are coincident")
    @ScalarFunction("ST_IsClosed")
    @SqlType(BOOLEAN)
    public static Boolean stIsClosed(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        validateType("ST_IsClosed", geometry, EnumSet.of(LINE_STRING, MULTI_LINE_STRING));
        if (geometry instanceof LineString lineString) {
            return lineString.isClosed();
        }
        MultiLineString multiLineString = (MultiLineString) geometry;
        for (int i = 0; i < multiLineString.getNumGeometries(); i++) {
            if (!((LineString) multiLineString.getGeometryN(i)).isClosed()) {
                return false;
            }
        }
        return true;
    }

    @SqlNullable
    @Description("Returns TRUE if this Geometry is an empty geometrycollection, polygon, point etc")
    @ScalarFunction("ST_IsEmpty")
    @SqlType(BOOLEAN)
    public static Boolean stIsEmpty(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        return geometry.isEmpty();
    }

    @Description("Returns TRUE if this Geometry has no anomalous geometric points, such as self intersection or self tangency")
    @ScalarFunction("ST_IsSimple")
    @SqlType(BOOLEAN)
    public static boolean stIsSimple(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        return geometry.isEmpty() || geometry.isSimple();
    }

    @Description("Returns true if the input geometry is well formed")
    @ScalarFunction("ST_IsValid")
    @SqlType(BOOLEAN)
    public static boolean stIsValid(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        return new IsValidOp(geometry).isValid();
    }

    @Description("Returns the reason for why the input geometry is not valid. Returns null if the input is valid.")
    @ScalarFunction("geometry_invalid_reason")
    @SqlType(VARCHAR)
    @SqlNullable
    public static Slice invalidReason(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        IsValidOp validOp = new IsValidOp(geometry);
        if (validOp.isValid()) {
            return null;
        }

        TopologyValidationError error = validOp.getValidationError();
        if (error == null) {
            return null;
        }

        Coordinate coordinate = error.getCoordinate();
        if (coordinate != null) {
            return utf8Slice(format("%s at or near (%s %s)", error.getMessage(), coordinate.getX(), coordinate.getY()));
        }
        return utf8Slice(error.getMessage());
    }

    @Description("Returns the length of a LineString or Multi-LineString using Euclidean measurement on a 2D plane (based on spatial ref) in projected units")
    @ScalarFunction("ST_Length")
    @SqlType(DOUBLE)
    public static double stLength(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        validateType("ST_Length", geometry, EnumSet.of(LINE_STRING, MULTI_LINE_STRING));
        return geometry.getLength();
    }

    @SqlNullable
    @Description("Returns the great-circle length in meters of a linestring or multi-linestring on Earth's surface")
    @ScalarFunction("ST_Length")
    @SqlType(DOUBLE)
    public static Double stSphericalLength(@SqlType(StandardTypes.SPHERICAL_GEOGRAPHY) Geometry geometry)
    {
        if (geometry.isEmpty()) {
            return null;
        }

        validateSphericalType("ST_Length", geometry, EnumSet.of(LINE_STRING, MULTI_LINE_STRING));

        double sum = 0;

        // Handle both LineString and MultiLineString
        int numGeometries = geometry.getNumGeometries();
        for (int g = 0; g < numGeometries; g++) {
            LineString lineString = (LineString) geometry.getGeometryN(g);
            Coordinate[] coordinates = lineString.getCoordinates();
            if (coordinates.length < 2) {
                continue;
            }

            // sum up distances between adjacent points on this linestring
            for (int i = 1; i < coordinates.length; i++) {
                Coordinate previous = coordinates[i - 1];
                Coordinate next = coordinates[i];
                sum += greatCircleDistance(previous.getY(), previous.getX(), next.getY(), next.getX());
            }
        }

        return sum * 1000;
    }

    @SqlNullable
    @Description("Returns a float between 0 and 1 representing the location of the closest point on the LineString to the given Point, as a fraction of total 2d line length.")
    @ScalarFunction("line_locate_point")
    @SqlType(DOUBLE)
    public static Double lineLocatePoint(@SqlType(StandardTypes.GEOMETRY) Geometry line, @SqlType(StandardTypes.GEOMETRY) Geometry point)
    {
        GeometryType lineType = GeometryType.getForJtsGeometryType(line.getGeometryType());
        if (lineType != LINE_STRING && lineType != MULTI_LINE_STRING) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("First argument to line_locate_point must be a LineString or a MultiLineString. Got: %s", line.getGeometryType()));
        }

        GeometryType pointType = GeometryType.getForJtsGeometryType(point.getGeometryType());
        if (pointType != POINT) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("Second argument to line_locate_point must be a Point. Got: %s", point.getGeometryType()));
        }

        validateAndGetSrid(line, point);
        if (line.isEmpty() || point.isEmpty()) {
            return null;
        }

        return new LengthIndexedLine(line).indexOf(point.getCoordinate()) / line.getLength();
    }

    @SqlNullable
    @Description("Returns a Point interpolated along a LineString at the fraction given.")
    @ScalarFunction("line_interpolate_point")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry lineInterpolatePoint(
            @SqlType(StandardTypes.GEOMETRY) Geometry geometry,
            @SqlType(DOUBLE) double distanceFraction)
    {
        if (geometry.isEmpty()) {
            return null;
        }

        LineString lineString = validateLineInterpolation(geometry, distanceFraction);
        if (distanceFraction == 0) {
            return withSrid(lineString.getStartPoint(), geometry.getSRID());
        }
        if (distanceFraction == 1) {
            return withSrid(lineString.getEndPoint(), geometry.getSRID());
        }

        return interpolatePoint(new LengthIndexedLine(lineString), distanceFraction * lineString.getLength(), geometry.getSRID());
    }

    @SqlNullable
    @Description("Returns an array of Points interpolated along a LineString.")
    @ScalarFunction("line_interpolate_points")
    @SqlType("array(" + StandardTypes.GEOMETRY + ")")
    public static Block lineInterpolatePoints(
            @SqlType(StandardTypes.GEOMETRY) Geometry geometry,
            @SqlType(DOUBLE) double fractionStep)
    {
        if (geometry.isEmpty()) {
            return null;
        }

        LineString lineString = validateLineInterpolation(geometry, fractionStep);
        if (fractionStep == 0 || fractionStep == 1) {
            BlockBuilder blockBuilder = GEOMETRY.createBlockBuilder(null, 1);
            GEOMETRY.writeObject(blockBuilder, lineInterpolatePoint(geometry, fractionStep));
            return blockBuilder.build();
        }

        double pointCount = Math.floor(1 / fractionStep);
        if (pointCount > MAX_INTERPOLATED_POINTS) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "fraction is too small: the number of points must not exceed " + MAX_INTERPOLATED_POINTS);
        }

        LengthIndexedLine indexedLine = new LengthIndexedLine(lineString);
        double lineLength = lineString.getLength();
        BlockBuilder blockBuilder = GEOMETRY.createBlockBuilder(null, (int) pointCount);
        double currentFraction = fractionStep;
        for (int i = 0; i < pointCount; i++) {
            GEOMETRY.writeObject(blockBuilder, interpolatePoint(indexedLine, currentFraction * lineLength, geometry.getSRID()));
            currentFraction += fractionStep;
        }
        return blockBuilder.build();
    }

    private static LineString validateLineInterpolation(Geometry geometry, double fraction)
    {
        validateType("line_interpolate_point", geometry, EnumSet.of(LINE_STRING));
        if (isNaN(fraction) || fraction < 0 || fraction > 1) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "fraction must be between 0 and 1");
        }
        return (LineString) geometry;
    }

    private static Point interpolatePoint(LengthIndexedLine indexedLine, double distance, int srid)
    {
        return withSrid(GEOMETRY_FACTORY.createPoint(indexedLine.extractPoint(distance)), srid);
    }

    @SqlNullable
    @Description("Returns X maxima of a bounding box of a Geometry")
    @ScalarFunction("ST_XMax")
    @SqlType(DOUBLE)
    public static Double stXMax(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        Envelope envelope = geometry.getEnvelopeInternal();
        if (envelope.isNull()) {
            return null;
        }
        return envelope.getMaxX();
    }

    @SqlNullable
    @Description("Returns Y maxima of a bounding box of a Geometry")
    @ScalarFunction("ST_YMax")
    @SqlType(DOUBLE)
    public static Double stYMax(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        Envelope envelope = geometry.getEnvelopeInternal();
        if (envelope.isNull()) {
            return null;
        }
        return envelope.getMaxY();
    }

    @SqlNullable
    @Description("Returns X minima of a bounding box of a Geometry")
    @ScalarFunction("ST_XMin")
    @SqlType(DOUBLE)
    public static Double stXMin(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        Envelope envelope = geometry.getEnvelopeInternal();
        if (envelope.isNull()) {
            return null;
        }
        return envelope.getMinX();
    }

    @SqlNullable
    @Description("Returns Y minima of a bounding box of a Geometry")
    @ScalarFunction("ST_YMin")
    @SqlType(DOUBLE)
    public static Double stYMin(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        Envelope envelope = geometry.getEnvelopeInternal();
        if (envelope.isNull()) {
            return null;
        }
        return envelope.getMinY();
    }

    @SqlNullable
    @Description("Returns the cardinality of the collection of interior rings of a polygon")
    @ScalarFunction("ST_NumInteriorRing")
    @SqlType(BIGINT)
    public static Long stNumInteriorRings(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        validateType("ST_NumInteriorRing", geometry, EnumSet.of(POLYGON));
        if (geometry.isEmpty()) {
            return null;
        }
        return (long) ((Polygon) geometry).getNumInteriorRing();
    }

    @SqlNullable
    @Description("Returns an array of interior rings of a polygon")
    @ScalarFunction("ST_InteriorRings")
    @SqlType("array(" + StandardTypes.GEOMETRY + ")")
    public static Block stInteriorRings(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        validateType("ST_InteriorRings", geometry, EnumSet.of(POLYGON));
        if (geometry.isEmpty()) {
            return null;
        }

        Polygon polygon = (Polygon) geometry;
        BlockBuilder blockBuilder = GEOMETRY.createBlockBuilder(null, polygon.getNumInteriorRing());
        for (int i = 0; i < polygon.getNumInteriorRing(); i++) {
            GEOMETRY.writeObject(blockBuilder, withSrid(linearRingToLineString(polygon.getInteriorRingN(i)), geometry.getSRID()));
        }
        return blockBuilder.build();
    }

    @Description("Returns the cardinality of the geometry collection")
    @ScalarFunction("ST_NumGeometries")
    @SqlType(INTEGER)
    public static long stNumGeometries(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        if (geometry.isEmpty()) {
            return 0;
        }
        GeometryType type = GeometryType.getForJtsGeometryType(geometry.getGeometryType());
        if (!type.isMultitype()) {
            return 1;
        }
        return geometry.getNumGeometries();
    }

    @Description("Returns a geometry that represents the point set union of the input geometries.")
    @ScalarFunction("ST_Union")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stUnion(@SqlType(StandardTypes.GEOMETRY) Geometry left, @SqlType(StandardTypes.GEOMETRY) Geometry right)
    {
        return stUnionGeometries(ImmutableList.of(left, right));
    }

    @Description("Returns a geometry that represents the point set union of the input geometries.")
    @ScalarFunction("geometry_union")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry geometryUnion(@SqlType("array(" + StandardTypes.GEOMETRY + ")") Block input)
    {
        return stUnionGeometries(getGeometriesFromBlock(input));
    }

    private static Geometry stUnionGeometries(Iterable<Geometry> inputGeometries)
    {
        return stUnionGeometries(inputGeometries, legacyLenientOverlay());
    }

    @VisibleForTesting
    static Geometry stUnionGeometries(Iterable<Geometry> inputGeometries, boolean repairInvalidInputs)
    {
        List<Geometry> sourceGeometries = new ArrayList<>();
        int expectedSrid = 0;
        for (Geometry geometry : inputGeometries) {
            // Ignore null inputs
            if (geometry == null) {
                continue;
            }
            // Validate and track SRID
            int srid = geometry.getSRID();
            if (expectedSrid == 0) {
                expectedSrid = srid;
            }
            else if (srid != 0 && srid != expectedSrid) {
                throw new TrinoException(
                        INVALID_FUNCTION_ARGUMENT,
                        format("SRID mismatch: %d vs %d", expectedSrid, srid));
            }
            if (!geometry.isEmpty()) {
                sourceGeometries.add(geometry);
            }
        }

        List<Geometry> geometries = new ArrayList<>();
        sourceGeometries.forEach(geometry -> flattenGeometry(geometry, geometries));
        if (geometries.isEmpty()) {
            // Return empty geometry collection instead of null for empty inputs
            Geometry result = GEOMETRY_FACTORY.createGeometryCollection();
            result.setSRID(expectedSrid);
            return result;
        }

        // JTS UnaryUnionOp handles mixed dimensions properly
        Geometry result;
        try {
            result = UnaryUnionOp.union(geometries);
        }
        catch (TopologyException failure) {
            // isValid() builds an index, so compute it once per input and carry the result forward
            Set<Geometry> invalidSet = Collections.newSetFromMap(new IdentityHashMap<>());
            try {
                for (Geometry geometry : sourceGeometries) {
                    if (!geometry.isValid()) {
                        invalidSet.add(geometry);
                    }
                }
            }
            catch (RuntimeException validationFailure) {
                failure.addSuppressed(validationFailure);
                throw failure;
            }
            if (invalidSet.isEmpty()) {
                throw failure;
            }
            List<Geometry> invalidGeometries = sourceGeometries.stream()
                    .filter(invalidSet::contains)
                    .collect(toImmutableList());
            if (!repairInvalidInputs) {
                throw invalidInputGeometryException(invalidGeometries, failure);
            }
            List<Geometry> repairedGeometries = new ArrayList<>();
            try {
                for (Geometry geometry : sourceGeometries) {
                    // Repair the original input, not its components: an invalid MultiPolygon can consist of valid polygons
                    flattenGeometry(invalidSet.contains(geometry) ? GeometryFixer.fix(geometry) : geometry, repairedGeometries);
                }
            }
            catch (RuntimeException retryFailure) {
                throw invalidInputGeometryException(invalidGeometries, failure, retryFailure);
            }
            if (repairedGeometries.isEmpty()) {
                result = GEOMETRY_FACTORY.createGeometryCollection();
            }
            else {
                try {
                    result = UnaryUnionOp.union(repairedGeometries);
                }
                catch (RuntimeException retryFailure) {
                    throw invalidInputGeometryException(invalidGeometries, failure, retryFailure);
                }
            }
        }

        // Post-process to match ESRI behavior:
        // 1. Merge connected line segments
        // 2. Reduce homogeneous geometry collections to Multi* types
        result = postProcessUnion(result);

        result.setSRID(expectedSrid);
        return result;
    }

    /**
     * Post-processes union result to match ESRI behavior:
     * 1. Merge connected line segments
     * 2. Reduce homogeneous geometry collections to Multi* types
     */
    private static Geometry postProcessUnion(Geometry geometry)
    {
        // Handle MultiLineString specially - merge connected lines
        if (geometry instanceof MultiLineString mls) {
            LineMerger lineMerger = new LineMerger();
            lineMerger.add(mls);
            @SuppressWarnings("unchecked")
            Collection<LineString> merged = lineMerger.getMergedLineStrings();
            if (merged.size() == 1) {
                return merged.iterator().next();
            }
            return GEOMETRY_FACTORY.createMultiLineString(merged.toArray(new LineString[0]));
        }

        if (!(geometry instanceof GeometryCollection gc) ||
                geometry instanceof MultiPoint ||
                geometry instanceof MultiPolygon) {
            return geometry;
        }

        List<Point> points = new ArrayList<>();
        List<LineString> lineStrings = new ArrayList<>();
        List<Polygon> polygons = new ArrayList<>();
        List<Geometry> others = new ArrayList<>();

        for (int i = 0; i < gc.getNumGeometries(); i++) {
            Geometry g = gc.getGeometryN(i);
            if (g instanceof Point p) {
                points.add(p);
            }
            else if (g instanceof LineString ls) {
                lineStrings.add(ls);
            }
            else if (g instanceof Polygon p) {
                polygons.add(p);
            }
            else if (g instanceof MultiLineString mls) {
                for (int j = 0; j < mls.getNumGeometries(); j++) {
                    lineStrings.add((LineString) mls.getGeometryN(j));
                }
            }
            else {
                others.add(g);
            }
        }

        List<Geometry> result = new ArrayList<>();

        // Merge line strings and add to result
        if (!lineStrings.isEmpty()) {
            LineMerger lineMerger = new LineMerger();
            lineStrings.forEach(lineMerger::add);
            @SuppressWarnings("unchecked")
            Collection<LineString> merged = lineMerger.getMergedLineStrings();
            if (merged.size() == 1) {
                result.add(merged.iterator().next());
            }
            else if (merged.size() > 1) {
                result.add(GEOMETRY_FACTORY.createMultiLineString(merged.toArray(new LineString[0])));
            }
        }

        // Reduce points to MultiPoint
        if (!points.isEmpty()) {
            if (points.size() == 1) {
                result.add(points.get(0));
            }
            else {
                result.add(GEOMETRY_FACTORY.createMultiPoint(points.toArray(new Point[0])));
            }
        }

        // Reduce polygons to MultiPolygon
        if (!polygons.isEmpty()) {
            if (polygons.size() == 1) {
                result.add(polygons.get(0));
            }
            else {
                result.add(GEOMETRY_FACTORY.createMultiPolygon(polygons.toArray(new Polygon[0])));
            }
        }

        // Add any other geometry types
        result.addAll(others);

        if (result.size() == 1) {
            return result.get(0);
        }
        return GEOMETRY_FACTORY.createGeometryCollection(result.toArray(new Geometry[0]));
    }

    private static void flattenGeometry(Geometry geometry, List<Geometry> result)
    {
        if (geometry instanceof GeometryCollection gc) {
            for (int i = 0; i < gc.getNumGeometries(); i++) {
                flattenGeometry(gc.getGeometryN(i), result);
            }
        }
        else if (!geometry.isEmpty()) {
            result.add(geometry);
        }
    }

    @SqlNullable
    @Description("Returns the geometry element at the specified index (indices started with 1)")
    @ScalarFunction("ST_GeometryN")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stGeometryN(@SqlType(StandardTypes.GEOMETRY) Geometry geometry, @SqlType(INTEGER) long index)
    {
        if (geometry.isEmpty()) {
            return null;
        }
        GeometryType type = GeometryType.getForJtsGeometryType(geometry.getGeometryType());
        if (!type.isMultitype()) {
            if (index == 1) {
                return geometry;
            }
            return null;
        }
        if (index < 1 || index > geometry.getNumGeometries()) {
            return null;
        }
        Geometry result = geometry.getGeometryN((int) index - 1);
        result.setSRID(geometry.getSRID());
        return result;
    }

    @SqlNullable
    @Description("Returns the vertex of a linestring at the specified index (indices started with 1) ")
    @ScalarFunction("ST_PointN")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stPointN(@SqlType(StandardTypes.GEOMETRY) Geometry geometry, @SqlType(INTEGER) long index)
    {
        validateType("ST_PointN", geometry, EnumSet.of(LINE_STRING));

        LineString linestring = (LineString) geometry;
        if (index < 1 || index > linestring.getNumPoints()) {
            return null;
        }
        Point result = linestring.getPointN(toIntExact(index) - 1);
        result.setSRID(geometry.getSRID());
        return result;
    }

    @SqlNullable
    @Description("Returns an array of geometries in the specified collection")
    @ScalarFunction("ST_Geometries")
    @SqlType("array(" + StandardTypes.GEOMETRY + ")")
    public static Block stGeometries(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        if (geometry.isEmpty()) {
            return null;
        }

        GeometryType type = GeometryType.getForJtsGeometryType(geometry.getGeometryType());
        if (!type.isMultitype()) {
            BlockBuilder blockBuilder = GEOMETRY.createBlockBuilder(null, 1);
            GEOMETRY.writeObject(blockBuilder, geometry);
            return blockBuilder.build();
        }

        BlockBuilder blockBuilder = GEOMETRY.createBlockBuilder(null, geometry.getNumGeometries());
        for (int i = 0; i < geometry.getNumGeometries(); i++) {
            GEOMETRY.writeObject(blockBuilder, withSrid(geometry.getGeometryN(i), geometry.getSRID()));
        }
        return blockBuilder.build();
    }

    @SqlNullable
    @Description("Returns the interior ring element at the specified index (indices start at 1)")
    @ScalarFunction("ST_InteriorRingN")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stInteriorRingN(@SqlType(StandardTypes.GEOMETRY) Geometry geometry, @SqlType(INTEGER) long index)
    {
        validateType("ST_InteriorRingN", geometry, EnumSet.of(POLYGON));
        Polygon polygon = (Polygon) geometry;
        if (index < 1 || index > polygon.getNumInteriorRing()) {
            return null;
        }
        return withSrid(linearRingToLineString(polygon.getInteriorRingN(toIntExact(index) - 1)), geometry.getSRID());
    }

    @Description("Returns the number of points in a Geometry")
    @ScalarFunction("ST_NumPoints")
    @SqlType(BIGINT)
    public static long stNumPoints(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        return geometry.getNumPoints();
    }

    @SqlNullable
    @Description("Returns TRUE if and only if the line is closed and simple")
    @ScalarFunction("ST_IsRing")
    @SqlType(BOOLEAN)
    public static Boolean stIsRing(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        validateType("ST_IsRing", geometry, EnumSet.of(LINE_STRING));
        return ((LineString) geometry).isRing();
    }

    @SqlNullable
    @Description("Returns the first point of a LINESTRING geometry as a Point")
    @ScalarFunction("ST_StartPoint")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stStartPoint(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        validateType("ST_StartPoint", geometry, EnumSet.of(LINE_STRING));
        if (geometry.isEmpty()) {
            return null;
        }
        Point result = ((LineString) geometry).getStartPoint();
        result.setSRID(geometry.getSRID());
        return result;
    }

    @Description("Returns a \"simplified\" version of the given geometry")
    @ScalarFunction("simplify_geometry")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry simplifyGeometry(@SqlType(StandardTypes.GEOMETRY) Geometry geometry, @SqlType(DOUBLE) double distanceTolerance)
    {
        if (isNaN(distanceTolerance)) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "distanceTolerance is NaN");
        }

        if (distanceTolerance < 0) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "distanceTolerance is negative");
        }

        if (distanceTolerance == 0) {
            return geometry;
        }

        Geometry result = simplify(geometry, distanceTolerance);
        result.setSRID(geometry.getSRID());
        return result;
    }

    @Description("Returns the normalized form of the input geometry")
    @ScalarFunction("ST_Normalize")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stNormalize(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        Geometry result = geometry.copy();
        result.normalize();
        result.setSRID(geometry.getSRID());
        return result;
    }

    @Description("Returns a geometry with coordinates rounded to the specified grid size")
    @ScalarFunction("ST_ReducePrecision")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stReducePrecision(@SqlType(StandardTypes.GEOMETRY) Geometry geometry, @SqlType(DOUBLE) double gridSize)
    {
        if (isNaN(gridSize)) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "gridSize is NaN");
        }
        if (isInfinite(gridSize)) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "gridSize is infinite");
        }
        if (gridSize <= 0) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "gridSize must be positive");
        }

        double scale = 1.0 / gridSize;
        boolean hasLargeOrdinate = Arrays.stream(geometry.getCoordinates())
                .anyMatch(coordinate -> isLargeOrdinate(coordinate.getX(), scale) || isLargeOrdinate(coordinate.getY(), scale));
        Geometry result;
        try {
            if (hasLargeOrdinate) {
                result = reduceLargeOrdinatesPrecision(geometry, scale);
            }
            else {
                result = GeometryPrecisionReducer.reduce(geometry, new PrecisionModel(scale));
            }
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Cannot reduce geometry precision with gridSize " + gridSize, e);
        }
        result.setSRID(geometry.getSRID());
        return result;
    }

    /// JTS rounds with [Math#round(double)], which saturates when the scaled ordinate does not fit in a `long`.
    /// The grid is then finer than the spacing of doubles around that ordinate, so the ordinate is left unchanged.
    private static Geometry reduceLargeOrdinatesPrecision(Geometry geometry, double scale)
    {
        PrecisionModel precisionModel = new PrecisionModel(scale)
        {
            @Override
            public double makePrecise(double ordinate)
            {
                if (isLargeOrdinate(ordinate, scale)) {
                    return ordinate;
                }
                return super.makePrecise(ordinate);
            }
        };
        Geometry rounded = GeometryPrecisionReducer.reducePointwise(geometry, precisionModel);
        // Snap-rounding of polygons also saturates, so clean up the rounded geometry with the floating precision model
        return GeometryPrecisionReducer.reduce(rounded, new PrecisionModel());
    }

    private static boolean isLargeOrdinate(double ordinate, double scale)
    {
        return abs(ordinate * scale) > MAX_JTS_SCALED_ORDINATE;
    }

    @SqlNullable
    @Description("Returns the last point of a LINESTRING geometry as a Point")
    @ScalarFunction("ST_EndPoint")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stEndPoint(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        validateType("ST_EndPoint", geometry, EnumSet.of(LINE_STRING));
        if (geometry.isEmpty()) {
            return null;
        }
        Point result = ((LineString) geometry).getEndPoint();
        result.setSRID(geometry.getSRID());
        return result;
    }

    @SqlNullable
    @Description("Returns an array of points in a geometry")
    @ScalarFunction("ST_Points")
    @SqlType("array(" + StandardTypes.GEOMETRY + ")")
    public static Block stPoints(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        validateType("ST_Points", geometry, VALID_TYPES_FOR_ST_POINTS);
        if (geometry.isEmpty()) {
            return null;
        }

        int pointCount = geometry.getNumPoints();
        BlockBuilder blockBuilder = GEOMETRY.createBlockBuilder(null, pointCount);
        buildPointsBlock(geometry, geometry.getSRID(), blockBuilder);

        return blockBuilder.build();
    }

    private static void buildPointsBlock(Geometry geometry, int srid, BlockBuilder blockBuilder)
    {
        GeometryType type = GeometryType.getForJtsGeometryType(geometry.getGeometryType());
        if (type == POINT) {
            GEOMETRY.writeObject(blockBuilder, withSrid(geometry, srid));
        }
        else if (type == GEOMETRY_COLLECTION) {
            GeometryCollection collection = (GeometryCollection) geometry;
            for (int i = 0; i < collection.getNumGeometries(); i++) {
                Geometry entry = collection.getGeometryN(i);
                buildPointsBlock(entry, srid, blockBuilder);
            }
        }
        else {
            GeometryFactory geometryFactory = geometry.getFactory();
            Coordinate[] vertices = geometry.getCoordinates();
            for (Coordinate coordinate : vertices) {
                GEOMETRY.writeObject(blockBuilder, withSrid(geometryFactory.createPoint(coordinate), srid));
            }
        }
    }

    @SqlNullable
    @Description("Return the X coordinate of the point")
    @ScalarFunction("ST_X")
    @SqlType(DOUBLE)
    public static Double stX(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        validateType("ST_X", geometry, EnumSet.of(POINT));
        if (geometry.isEmpty()) {
            return null;
        }
        return ((Point) geometry).getX();
    }

    @SqlNullable
    @Description("Return the Y coordinate of the point")
    @ScalarFunction("ST_Y")
    @SqlType(DOUBLE)
    public static Double stY(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        validateType("ST_Y", geometry, EnumSet.of(POINT));
        if (geometry.isEmpty()) {
            return null;
        }
        return ((Point) geometry).getY();
    }

    @SqlNullable
    @Description("Return the Z coordinate of the point")
    @ScalarFunction("ST_Z")
    @SqlType(DOUBLE)
    public static Double stZ(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        validateType("ST_Z", geometry, EnumSet.of(POINT));
        if (geometry.isEmpty()) {
            return null;
        }
        double z = geometry.getCoordinate().getZ();
        if (isNaN(z)) {
            return null;
        }
        return z;
    }

    @Description("Returns the closure of the combinatorial boundary of this Geometry")
    @ScalarFunction("ST_Boundary")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stBoundary(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        Geometry result = geometry.getBoundary();
        result.setSRID(geometry.getSRID());
        // WKB format has no LinearRing type, convert to LineString for consistency
        if (result instanceof LinearRing ring) {
            return linearRingToLineString(ring);
        }
        return result;
    }

    @SqlNullable
    @Description("Returns a point guaranteed to lie on the surface of the geometry")
    @ScalarFunction("ST_PointOnSurface")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stPointOnSurface(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        if (geometry.isEmpty()) {
            return null;
        }
        return withSrid(geometry.getInteriorPoint(), geometry.getSRID());
    }

    @Description("Returns the bounding rectangular polygon of a Geometry")
    @ScalarFunction("ST_Envelope")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stEnvelope(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        Envelope envelope = geometry.getEnvelopeInternal();
        if (envelope.isNull()) {
            return withSrid(GEOMETRY_FACTORY.createPolygon(), geometry.getSRID());
        }
        Geometry envelopeGeometry;
        if (hasNaNBound(envelope)) {
            // A NaN bound cannot close a polygon ring, so the envelope is the line between its corners
            envelopeGeometry = geometry.getFactory().createLineString(new Coordinate[] {
                    new Coordinate(envelope.getMinX(), envelope.getMinY()),
                    new Coordinate(envelope.getMaxX(), envelope.getMaxY()),
            });
        }
        else {
            envelopeGeometry = geometry.getFactory().toGeometry(envelope);
        }
        envelopeGeometry.setSRID(geometry.getSRID());
        return envelopeGeometry;
    }

    @SqlNullable
    @Description("Returns the lower left and upper right corners of bounding rectangular polygon of a Geometry")
    @ScalarFunction("ST_EnvelopeAsPts")
    @SqlType("array(" + StandardTypes.GEOMETRY + ")")
    public static Block stEnvelopeAsPts(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        Envelope envelope = geometry.getEnvelopeInternal();
        if (envelope.isNull()) {
            return null;
        }
        BlockBuilder blockBuilder = GEOMETRY.createBlockBuilder(null, 2);
        Point lowerLeftCorner = GEOMETRY_FACTORY.createPoint(new Coordinate(envelope.getMinX(), envelope.getMinY()));
        Point upperRightCorner = GEOMETRY_FACTORY.createPoint(new Coordinate(envelope.getMaxX(), envelope.getMaxY()));
        GEOMETRY.writeObject(blockBuilder, withSrid(lowerLeftCorner, geometry.getSRID()));
        GEOMETRY.writeObject(blockBuilder, withSrid(upperRightCorner, geometry.getSRID()));
        return blockBuilder.build();
    }

    @Description("Returns the minimum-area rotated rectangle enclosing the geometry")
    @ScalarFunction("ST_OrientedEnvelope")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stOrientedEnvelope(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        Geometry result = MinimumDiameter.getMinimumRectangle(geometry);
        result.setSRID(geometry.getSRID());
        return result;
    }

    @Description("Returns the minimum bounding circle enclosing the geometry")
    @ScalarFunction("ST_MinimumBoundingCircle")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stMinimumBoundingCircle(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        Geometry result = new MinimumBoundingCircle(geometry).getCircle();
        result.setSRID(geometry.getSRID());
        return result;
    }

    @Description("Returns polygons formed from the input linework")
    @ScalarFunction("ST_Polygonize")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stPolygonize(@SqlType("array(" + StandardTypes.GEOMETRY + ")") Block input)
    {
        Polygonizer polygonizer = new Polygonizer();
        int srid = 0;
        for (Geometry geometry : getGeometriesFromBlock(input)) {
            if (geometry == null) {
                continue;
            }
            srid = accumulateSrid(srid, geometry.getSRID());
            polygonizer.add(geometry);
        }

        Geometry result = polygonizer.getGeometry();
        result.setSRID(srid);
        return result;
    }

    @Description("Returns Voronoi polygons from the vertices of the input geometry")
    @ScalarFunction("ST_VoronoiPolygons")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stVoronoiPolygons(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        return stVoronoiPolygons(geometry, 0.0);
    }

    @Description("Returns Voronoi polygons from the vertices of the input geometry using the specified tolerance")
    @ScalarFunction("ST_VoronoiPolygons")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stVoronoiPolygons(@SqlType(StandardTypes.GEOMETRY) Geometry geometry, @SqlType(DOUBLE) double tolerance)
    {
        if (isNaN(tolerance)) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "tolerance is NaN");
        }
        if (isInfinite(tolerance)) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "tolerance is infinite");
        }
        if (tolerance < 0) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "tolerance is negative");
        }
        if (geometry.isEmpty()) {
            return withSrid(GEOMETRY_FACTORY.createGeometryCollection(), geometry.getSRID());
        }

        VoronoiDiagramBuilder builder = new VoronoiDiagramBuilder();
        builder.setSites(geometry);
        builder.setTolerance(tolerance);
        Geometry result = builder.getDiagram(geometry.getFactory());
        result.setSRID(geometry.getSRID());
        return result;
    }

    @Description("Returns the Geometry value that represents the point set difference of two geometries")
    @ScalarFunction("ST_Difference")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stDifference(@SqlType(StandardTypes.GEOMETRY) Geometry leftGeometry, @SqlType(StandardTypes.GEOMETRY) Geometry rightGeometry)
    {
        // Use OverlayNGRobust for better handling of edge cases and invalid geometries
        Geometry result = overlayRobustly(leftGeometry, rightGeometry, OverlayNG.DIFFERENCE);
        result.setSRID(validateAndGetSrid(leftGeometry, rightGeometry));
        return result;
    }

    @SqlNullable
    @Description("Returns the 2-dimensional cartesian minimum distance (based on spatial ref) between two geometries in projected units")
    @ScalarFunction("ST_Distance")
    @SqlType(DOUBLE)
    public static Double stDistance(@SqlType(StandardTypes.GEOMETRY) Geometry leftGeometry, @SqlType(StandardTypes.GEOMETRY) Geometry rightGeometry)
    {
        validateAndGetSrid(leftGeometry, rightGeometry);
        return leftGeometry.isEmpty() || rightGeometry.isEmpty() ? null : leftGeometry.distance(rightGeometry);
    }

    @SqlNullable
    @Description("Return the closest points on the two geometries")
    @ScalarFunction("geometry_nearest_points")
    @SqlType("row(" + StandardTypes.GEOMETRY + "," + StandardTypes.GEOMETRY + ")")
    public static SqlRow geometryNearestPoints(@SqlType(StandardTypes.GEOMETRY) Geometry leftGeometry, @SqlType(StandardTypes.GEOMETRY) Geometry rightGeometry)
    {
        int srid = validateAndGetSrid(leftGeometry, rightGeometry);
        if (leftGeometry.isEmpty() || rightGeometry.isEmpty()) {
            return null;
        }

        RowType rowType = RowType.anonymous(ImmutableList.of(GEOMETRY, GEOMETRY));
        GeometryFactory geometryFactory = leftGeometry.getFactory();
        Coordinate[] nearestCoordinates = DistanceOp.nearestPoints(leftGeometry, rightGeometry);

        return buildRowValue(rowType, fieldBuilders -> {
            Point point0 = geometryFactory.createPoint(nearestCoordinates[0]);
            point0.setSRID(srid);
            GEOMETRY.writeObject(fieldBuilders.get(0), point0);
            Point point1 = geometryFactory.createPoint(nearestCoordinates[1]);
            point1.setSRID(srid);
            GEOMETRY.writeObject(fieldBuilders.get(1), point1);
        });
    }

    @SqlNullable
    @Description("Returns a line string representing the exterior ring of the POLYGON")
    @ScalarFunction("ST_ExteriorRing")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stExteriorRing(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        validateType("ST_ExteriorRing", geometry, EnumSet.of(POLYGON));
        if (geometry.isEmpty()) {
            return null;
        }
        return withSrid(linearRingToLineString(((Polygon) geometry).getExteriorRing()), geometry.getSRID());
    }

    @Description("Returns the Geometry value that represents the point set intersection of two Geometries")
    @ScalarFunction("ST_Intersection")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stIntersection(@SqlType(StandardTypes.GEOMETRY) Geometry leftGeometry, @SqlType(StandardTypes.GEOMETRY) Geometry rightGeometry)
    {
        Geometry result = overlayRobustly(leftGeometry, rightGeometry, OverlayNG.INTERSECTION);
        result.setSRID(validateAndGetSrid(leftGeometry, rightGeometry));
        return result;
    }

    @Description("Returns the Geometry value that represents the point set symmetric difference of two Geometries")
    @ScalarFunction("ST_SymDifference")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stSymmetricDifference(@SqlType(StandardTypes.GEOMETRY) Geometry leftGeometry, @SqlType(StandardTypes.GEOMETRY) Geometry rightGeometry)
    {
        // Use OverlayNGRobust for better handling of edge cases and invalid geometries
        Geometry result = overlayRobustly(leftGeometry, rightGeometry, OverlayNG.SYMDIFFERENCE);
        result.setSRID(validateAndGetSrid(leftGeometry, rightGeometry));
        return result;
    }

    /**
     * Runs an OverlayNG operation under the {@link io.trino.geospatial.GeometryUtils#LEGACY_LENIENT_OVERLAY_PROPERTY} policy.
     */
    private static Geometry overlayRobustly(Geometry left, Geometry right, int opCode)
    {
        return overlayRobustly(left, right, opCode, legacyLenientOverlay());
    }

    @VisibleForTesting
    static Geometry overlayRobustly(Geometry left, Geometry right, int opCode, boolean repairInvalidInputs)
    {
        try {
            return OverlayNGRobust.overlay(left, right, opCode);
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
            List<Geometry> invalidInputs = new ArrayList<>();
            if (!leftValid) {
                invalidInputs.add(left);
            }
            if (!rightValid) {
                invalidInputs.add(right);
            }
            if (!repairInvalidInputs) {
                throw invalidInputGeometryException(invalidInputs, failure);
            }
            try {
                return OverlayNGRobust.overlay(
                        leftValid ? left : GeometryFixer.fix(left),
                        rightValid ? right : GeometryFixer.fix(right),
                        opCode);
            }
            catch (RuntimeException retryFailure) {
                throw invalidInputGeometryException(invalidInputs, failure, retryFailure);
            }
        }
    }

    @Description("Returns merged LineStrings from the input geometry")
    @ScalarFunction("ST_LineMerge")
    @SqlType(StandardTypes.GEOMETRY)
    public static Geometry stLineMerge(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        if (!(geometry instanceof LineString) && !(geometry instanceof MultiLineString)) {
            return withSrid(GEOMETRY_FACTORY.createGeometryCollection(), geometry.getSRID());
        }
        LineMerger lineMerger = new LineMerger();
        lineMerger.add(geometry);
        @SuppressWarnings("unchecked")
        Collection<LineString> merged = lineMerger.getMergedLineStrings();
        if (merged.isEmpty()) {
            return withSrid(GEOMETRY_FACTORY.createGeometryCollection(), geometry.getSRID());
        }
        if (merged.size() == 1) {
            return withSrid(merged.iterator().next(), geometry.getSRID());
        }
        return withSrid(GEOMETRY_FACTORY.createMultiLineString(merged.toArray(new LineString[0])), geometry.getSRID());
    }

    /**
     * Convert LinearRing to LineString.
     * WKB format has no LinearRing type, so rings are always serialized as LineString.
     * This helper ensures consistent behavior when returning ring geometries.
     */
    private static LineString linearRingToLineString(LinearRing ring)
    {
        LineString lineString = GEOMETRY_FACTORY.createLineString(ring.getCoordinateSequence());
        lineString.setSRID(ring.getSRID());
        return lineString;
    }

    private static <T extends Geometry> T withSrid(T geometry, int srid)
    {
        geometry.setSRID(srid);
        return geometry;
    }

    private static MathTransform transform(int sourceSrid, int targetSrid)
    {
        try {
            return EpsgCoordinateTransforms.transform(sourceSrid, targetSrid);
        }
        catch (FactoryException | EpsgException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("Cannot transform geometry from SRID %s to %s: %s", sourceSrid, targetSrid, e.getMessage()), e);
        }
    }

    public static Geometry stCollectGeometries(Iterable<Geometry> inputGeometries)
    {
        List<Geometry> geometries = new ArrayList<>();
        int srid = 0;
        for (Geometry geometry : inputGeometries) {
            if (geometry == null) {
                continue;
            }
            srid = accumulateSrid(srid, geometry.getSRID());
            geometries.add(geometry);
        }

        if (geometries.isEmpty()) {
            return withSrid(GEOMETRY_FACTORY.createGeometryCollection(), srid);
        }

        Geometry result = GEOMETRY_FACTORY.buildGeometry(geometries);
        result.setSRID(srid);
        return result;
    }

    private static void addCoordinate(List<Coordinate> coordinates, Coordinate coordinate)
    {
        if (coordinates.isEmpty() || !coordinate.equals3D(coordinates.getLast())) {
            coordinates.add(coordinate);
        }
    }

    private static LinearRing makeLinearRing(String component, LineString lineString)
    {
        if (!lineString.isClosed()) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "ST_MakePolygon " + component + " must be closed");
        }
        if (lineString.getNumPoints() < 4) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "ST_MakePolygon " + component + " must have at least four points");
        }
        return GEOMETRY_FACTORY.createLinearRing(lineString.getCoordinateSequence());
    }

    private static int accumulateSrid(int currentSrid, int geometrySrid)
    {
        if (currentSrid == 0) {
            return geometrySrid;
        }
        if (geometrySrid == 0) {
            return currentSrid;
        }
        if (currentSrid != geometrySrid) {
            throw new TrinoException(
                    INVALID_FUNCTION_ARGUMENT,
                    format("SRID mismatch: %d vs %d", currentSrid, geometrySrid));
        }
        return currentSrid;
    }

    @SqlNullable
    @Description("Returns TRUE if and only if no points of right lie in the exterior of left, and at least one point of the interior of left lies in the interior of right")
    @ScalarFunction("ST_Contains")
    @SqlType(BOOLEAN)
    public static Boolean stContains(@SqlType(StandardTypes.GEOMETRY) Geometry leftGeometry, @SqlType(StandardTypes.GEOMETRY) Geometry rightGeometry)
    {
        validateAndGetSrid(leftGeometry, rightGeometry);
        if (!leftGeometry.getEnvelopeInternal().contains(rightGeometry.getEnvelopeInternal())) {
            return false;
        }
        // Use RelateNG for better handling of edge cases and invalid geometries
        return relate(leftGeometry, rightGeometry).isContains();
    }

    @SqlNullable
    @Description("Returns TRUE if the supplied geometries have some, but not all, interior points in common")
    @ScalarFunction("ST_Crosses")
    @SqlType(BOOLEAN)
    public static Boolean stCrosses(@SqlType(StandardTypes.GEOMETRY) Geometry leftGeometry, @SqlType(StandardTypes.GEOMETRY) Geometry rightGeometry)
    {
        validateAndGetSrid(leftGeometry, rightGeometry);
        if (!leftGeometry.getEnvelopeInternal().intersects(rightGeometry.getEnvelopeInternal())) {
            return false;
        }
        // Use RelateNG for better handling of edge cases and invalid geometries
        return relate(leftGeometry, rightGeometry).isCrosses(leftGeometry.getDimension(), rightGeometry.getDimension());
    }

    @SqlNullable
    @Description("Returns TRUE if the Geometries do not spatially intersect - if they do not share any space together")
    @ScalarFunction("ST_Disjoint")
    @SqlType(BOOLEAN)
    public static Boolean stDisjoint(@SqlType(StandardTypes.GEOMETRY) Geometry leftGeometry, @SqlType(StandardTypes.GEOMETRY) Geometry rightGeometry)
    {
        validateAndGetSrid(leftGeometry, rightGeometry);
        if (!leftGeometry.getEnvelopeInternal().intersects(rightGeometry.getEnvelopeInternal())) {
            return true;
        }
        // Use RelateNG for better handling of edge cases and invalid geometries
        return relate(leftGeometry, rightGeometry).isDisjoint();
    }

    @SqlNullable
    @Description("Returns TRUE if the given geometries represent the same geometry")
    @ScalarFunction("ST_Equals")
    @SqlType(BOOLEAN)
    public static Boolean stEquals(@SqlType(StandardTypes.GEOMETRY) Geometry leftGeometry, @SqlType(StandardTypes.GEOMETRY) Geometry rightGeometry)
    {
        validateAndGetSrid(leftGeometry, rightGeometry);
        // Use RelateNG for better handling of edge cases and invalid geometries
        return relate(leftGeometry, rightGeometry).isEquals(leftGeometry.getDimension(), rightGeometry.getDimension());
    }

    @SqlNullable
    @Description("Returns TRUE if the Geometries spatially intersect in 2D - (share any portion of space) and FALSE if they don't (they are Disjoint)")
    @ScalarFunction("ST_Intersects")
    @SqlType(BOOLEAN)
    public static Boolean stIntersects(@SqlType(StandardTypes.GEOMETRY) Geometry leftGeometry, @SqlType(StandardTypes.GEOMETRY) Geometry rightGeometry)
    {
        validateAndGetSrid(leftGeometry, rightGeometry);
        if (!leftGeometry.getEnvelopeInternal().intersects(rightGeometry.getEnvelopeInternal())) {
            return false;
        }
        // Use RelateNG for better handling of edge cases and invalid geometries
        return relate(leftGeometry, rightGeometry).isIntersects();
    }

    @SqlNullable
    @Description("Returns TRUE if the Geometries share space, are of the same dimension, but are not completely contained by each other")
    @ScalarFunction("ST_Overlaps")
    @SqlType(BOOLEAN)
    public static Boolean stOverlaps(@SqlType(StandardTypes.GEOMETRY) Geometry leftGeometry, @SqlType(StandardTypes.GEOMETRY) Geometry rightGeometry)
    {
        validateAndGetSrid(leftGeometry, rightGeometry);
        if (!leftGeometry.getEnvelopeInternal().intersects(rightGeometry.getEnvelopeInternal())) {
            return false;
        }
        // Use RelateNG for better handling of edge cases and invalid geometries
        return relate(leftGeometry, rightGeometry).isOverlaps(leftGeometry.getDimension(), rightGeometry.getDimension());
    }

    @SqlNullable
    @Description("Returns TRUE if this Geometry is spatially related to another Geometry")
    @ScalarFunction("ST_Relate")
    @SqlType(BOOLEAN)
    public static Boolean stRelate(@SqlType(StandardTypes.GEOMETRY) Geometry leftGeometry, @SqlType(StandardTypes.GEOMETRY) Geometry rightGeometry, @SqlType(VARCHAR) Slice relation)
    {
        validateAndGetSrid(leftGeometry, rightGeometry);
        // Use RelateNG for better handling of edge cases and invalid geometries
        return RelateNG.relate(normalizeSignedZeros(leftGeometry), normalizeSignedZeros(rightGeometry), relation.toStringUtf8());
    }

    @SqlNullable
    @Description("Returns TRUE if the geometries have at least one point in common, but their interiors do not intersect")
    @ScalarFunction("ST_Touches")
    @SqlType(BOOLEAN)
    public static Boolean stTouches(@SqlType(StandardTypes.GEOMETRY) Geometry leftGeometry, @SqlType(StandardTypes.GEOMETRY) Geometry rightGeometry)
    {
        validateAndGetSrid(leftGeometry, rightGeometry);
        if (!leftGeometry.getEnvelopeInternal().intersects(rightGeometry.getEnvelopeInternal())) {
            return false;
        }
        // Use RelateNG for better handling of edge cases and invalid geometries
        return relate(leftGeometry, rightGeometry).isTouches(leftGeometry.getDimension(), rightGeometry.getDimension());
    }

    @SqlNullable
    @Description("Returns TRUE if the geometry A is completely inside geometry B")
    @ScalarFunction("ST_Within")
    @SqlType(BOOLEAN)
    public static Boolean stWithin(@SqlType(StandardTypes.GEOMETRY) Geometry leftGeometry, @SqlType(StandardTypes.GEOMETRY) Geometry rightGeometry)
    {
        validateAndGetSrid(leftGeometry, rightGeometry);
        if (!rightGeometry.getEnvelopeInternal().contains(leftGeometry.getEnvelopeInternal())) {
            return false;
        }
        // Use RelateNG for better handling of edge cases and invalid geometries
        return relate(leftGeometry, rightGeometry).isWithin();
    }

    private static IntersectionMatrix relate(Geometry leftGeometry, Geometry rightGeometry)
    {
        return RelateNG.relate(normalizeSignedZeros(leftGeometry), normalizeSignedZeros(rightGeometry));
    }

    @Description("Returns the type of the geometry")
    @ScalarFunction("ST_GeometryType")
    @SqlType(VARCHAR)
    public static Slice stGeometryType(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        return GeometryType.getForJtsGeometryType(geometry.getGeometryType()).standardName();
    }

    @ScalarFunction
    @SqlNullable
    @Description("Returns an array of spatial partition IDs for a given geometry")
    @SqlType("array(integer)")
    public static Block spatialPartitions(@SqlType(StandardTypes.KDB_TREE) Object kdbTree, @SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        Envelope envelope = geometry.getEnvelopeInternal();
        if (envelope.isNull()) {
            // Empty geometry
            return null;
        }

        return spatialPartitions((KdbTree) kdbTree, envelope);
    }

    @ScalarFunction("from_geojson_geometry")
    @Description("Returns a spherical geography from a GeoJSON string")
    @SqlType(StandardTypes.SPHERICAL_GEOGRAPHY)
    public static Geometry fromGeoJsonGeometry(@SqlType(VARCHAR) Slice input)
    {
        return jtsGeometryFromJson(input.toStringUtf8());
    }

    @SqlNullable
    @ScalarFunction("to_geojson_geometry")
    @Description("Returns GeoJSON string based on the input spherical geography")
    @SqlType(VARCHAR)
    public static Slice geographyToGeoJson(@SqlType(StandardTypes.SPHERICAL_GEOGRAPHY) Geometry geometry)
    {
        return utf8Slice(jsonFromJtsGeometry(geometry));
    }

    @SqlNullable
    @ScalarFunction("to_geojson_geometry")
    @Description("Returns GeoJSON string based on the input geometry")
    @SqlType(VARCHAR)
    public static Slice geometryToGeoJson(@SqlType(StandardTypes.GEOMETRY) Geometry geometry)
    {
        return utf8Slice(jsonFromJtsGeometry(geometry));
    }

    @ScalarFunction
    @SqlNullable
    @Description("Returns an array of spatial partition IDs for a geometry representing a set of points within specified distance from the input geometry")
    @SqlType("array(integer)")
    public static Block spatialPartitions(@SqlType(StandardTypes.KDB_TREE) Object kdbTree, @SqlType(StandardTypes.GEOMETRY) Geometry geometry, @SqlType(DOUBLE) double distance)
    {
        Envelope envelope = geometry.getEnvelopeInternal();
        if (envelope.isNull()) {
            return null;
        }

        // No point is within a NaN or negative distance
        if (isNaN(distance) || distance < 0) {
            return EMPTY_ARRAY_OF_INTS;
        }

        return spatialPartitions((KdbTree) kdbTree, expandByDistance(geometry, distance));
    }

    private static Block spatialPartitions(KdbTree kdbTree, Envelope envelope)
    {
        // A NaN bound covers the whole axis
        Envelope finiteEnvelope = toFiniteEnvelope(envelope);
        // The outermost partitions take geometries outside the tree extent
        Rectangle extent = kdbTree.getRoot().getExtent();
        Rectangle clampedEnvelope = new Rectangle(
                extent.clampX(finiteEnvelope.getMinX()),
                extent.clampY(finiteEnvelope.getMinY()),
                extent.clampX(finiteEnvelope.getMaxX()),
                extent.clampY(finiteEnvelope.getMaxY()));

        Map<Integer, Rectangle> partitions = kdbTree.findIntersectingLeaves(clampedEnvelope);

        // For input rectangles that represent a single point, return at most one partition
        // by excluding right and upper sides of partition rectangles.
        boolean point = (envelope.getMinX() == envelope.getMaxX() && envelope.getMinY() == envelope.getMaxY());
        if (point) {
            for (Entry<Integer, Rectangle> partition : partitions.entrySet()) {
                if (clampedEnvelope.getXMin() < partition.getValue().getXMax() && clampedEnvelope.getYMin() < partition.getValue().getYMax()) {
                    BlockBuilder blockBuilder = IntegerType.INTEGER.createFixedSizeBlockBuilder(1);
                    IntegerType.INTEGER.writeInt(blockBuilder, partition.getKey());
                    return blockBuilder.build();
                }
            }
            throw new VerifyException(format("Cannot find half-open partition extent for a point: (%s, %s)", clampedEnvelope.getXMin(), clampedEnvelope.getYMin()));
        }

        BlockBuilder blockBuilder = IntegerType.INTEGER.createFixedSizeBlockBuilder(partitions.size());
        for (int id : partitions.keySet()) {
            IntegerType.INTEGER.writeInt(blockBuilder, id);
        }

        return blockBuilder.build();
    }

    @ScalarFunction
    @Description("Calculates the great-circle distance between two points on the Earth's surface in kilometers")
    @SqlType(DOUBLE)
    public static double greatCircleDistance(
            @SqlType(DOUBLE) double latitude1,
            @SqlType(DOUBLE) double longitude1,
            @SqlType(DOUBLE) double latitude2,
            @SqlType(DOUBLE) double longitude2)
    {
        checkLatitude(latitude1);
        checkLongitude(longitude1);
        checkLatitude(latitude2);
        checkLongitude(longitude2);

        double radianLatitude1 = toRadians(latitude1);
        double radianLatitude2 = toRadians(latitude2);

        double sin1 = sin(radianLatitude1);
        double cos1 = cos(radianLatitude1);
        double sin2 = sin(radianLatitude2);
        double cos2 = cos(radianLatitude2);

        double deltaLongitude = toRadians(longitude1) - toRadians(longitude2);
        double cosDeltaLongitude = cos(deltaLongitude);

        double t1 = cos2 * sin(deltaLongitude);
        double t2 = cos1 * sin2 - sin1 * cos2 * cosDeltaLongitude;
        double t3 = sin1 * sin2 + cos1 * cos2 * cosDeltaLongitude;
        return atan2(sqrt(t1 * t1 + t2 * t2), t3) * EARTH_RADIUS_KM;
    }

    private static void checkLatitude(double latitude)
    {
        if (isNaN(latitude) || isInfinite(latitude) || latitude < MIN_LATITUDE || latitude > MAX_LATITUDE) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Latitude must be between -90 and 90");
        }
    }

    private static void checkLongitude(double longitude)
    {
        if (isNaN(longitude) || isInfinite(longitude) || longitude < MIN_LONGITUDE || longitude > MAX_LONGITUDE) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Longitude must be between -180 and 180");
        }
    }

    private static Geometry geometryFromText(Slice input)
    {
        try {
            return new WKTReader().read(input.toStringUtf8());
        }
        catch (ParseException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid WKT: " + input.toStringUtf8(), e);
        }
    }

    private static String writeWkt(Geometry geometry)
    {
        return new WKTWriter(3).write(geometry)
                .replace(" Z(", " Z (")
                .replace(" M(", " M (")
                .replace(" ZM(", " ZM (")
                .replace(" ZEMPTY", " Z EMPTY")
                .replace(" MEMPTY", " M EMPTY")
                .replace(" ZMEMPTY", " ZM EMPTY");
    }

    private static Geometry geometryFromEwkt(Slice input)
    {
        String ewkt = input.toStringUtf8();
        if (!ewkt.regionMatches(true, 0, "SRID=", 0, "SRID=".length())) {
            return geometryFromText(input);
        }

        int separator = ewkt.indexOf(';');
        if (separator < 0) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid EWKT: " + ewkt);
        }

        int srid;
        try {
            srid = Integer.parseInt(ewkt.substring("SRID=".length(), separator));
        }
        catch (NumberFormatException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid EWKT: " + ewkt, e);
        }

        Geometry geometry = geometryFromText(utf8Slice(ewkt.substring(separator + 1)));
        geometry.setSRID(srid);
        return geometry;
    }

    private static Geometry geomFromKML(Slice input)
    {
        try {
            return new KMLReader().read(input.toStringUtf8());
        }
        catch (ParseException e) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Invalid KML: " + input.toStringUtf8(), e);
        }
    }

    private static void validateType(String function, Geometry geometry, Set<GeometryType> validTypes)
    {
        GeometryType type = GeometryType.getForJtsGeometryType(geometry.getGeometryType());
        if (!validTypes.contains(type)) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("%s only applies to %s. Input type is: %s", function, OR_JOINER.join(validTypes), type));
        }
    }

    /**
     * Validates that the ESRI shape type matches the expected OGC type from the Hadoop format.
     * OGC types: 0=unknown, 1=point, 2=linestring, 3=polygon, 4=multipoint, 5=multilinestring, 6=multipolygon
     * ESRI shape types: 0=null, 1=point, 3=polyline, 5=polygon, 8=multipoint
     */
    private static void validateShapeTypeMatch(byte ogcType, int esriShapeType)
    {
        // Map OGC type to expected ESRI shape type(s)
        int expectedEsriType = switch (ogcType) {
            case 0 -> esriShapeType; // Unknown - accept any
            case 1 -> 1;  // Point -> Point
            case 2 -> 3;  // LineString -> Polyline
            case 3 -> 5;  // Polygon -> Polygon
            case 4 -> 8;  // MultiPoint -> MultiPoint
            case 5 -> 3;  // MultiLineString -> Polyline
            case 6 -> 5;  // MultiPolygon -> Polygon
            default -> -1; // Invalid
        };

        // Allow null shape (0) for any type as it represents empty geometry
        if (esriShapeType != 0 && esriShapeType != expectedEsriType) {
            throw new IllegalArgumentException("ESRI shape type " + esriShapeType + " does not match OGC type " + ogcType);
        }
    }

    @SqlNullable
    @Description("Returns the great-circle distance in meters between two SphericalGeography points.")
    @ScalarFunction("ST_Distance")
    @SqlType(DOUBLE)
    public static Double stSphericalDistance(@SqlType(StandardTypes.SPHERICAL_GEOGRAPHY) Geometry leftGeometry, @SqlType(StandardTypes.SPHERICAL_GEOGRAPHY) Geometry rightGeometry)
    {
        if (leftGeometry.isEmpty() || rightGeometry.isEmpty()) {
            return null;
        }

        // TODO: support more SphericalGeography types.
        validateSphericalType("ST_Distance", leftGeometry, EnumSet.of(POINT));
        validateSphericalType("ST_Distance", rightGeometry, EnumSet.of(POINT));
        Point leftPoint = (Point) leftGeometry;
        Point rightPoint = (Point) rightGeometry;

        // greatCircleDistance returns distance in KM.
        return greatCircleDistance(leftPoint.getY(), leftPoint.getX(), rightPoint.getY(), rightPoint.getX()) * 1000;
    }

    private static void validateSphericalType(String function, Geometry geometry, Set<GeometryType> validTypes)
    {
        GeometryType type = GeometryType.getForJtsGeometryType(geometry.getGeometryType());
        if (!validTypes.contains(type)) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, format("When applied to SphericalGeography inputs, %s only supports %s. Input type is: %s", function, OR_JOINER.join(validTypes), type));
        }
    }

    @SqlNullable
    @Description("Returns the area of a geometry on the Earth's surface using spherical model")
    @ScalarFunction("ST_Area")
    @SqlType(DOUBLE)
    public static Double stSphericalArea(@SqlType(StandardTypes.SPHERICAL_GEOGRAPHY) Geometry geometry)
    {
        if (geometry.isEmpty()) {
            return null;
        }

        validateSphericalType("ST_Area", geometry, EnumSet.of(POLYGON, MULTI_POLYGON));

        // See https://www.movable-type.co.uk/scripts/latlong.html
        // and http://osgeo-org.1560.x6.nabble.com/Area-of-a-spherical-polygon-td3841625.html
        // and https://www.element84.com/blog/determining-if-a-spherical-polygon-contains-a-pole
        // for the underlying Maths

        double sphericalExcess = 0.0;

        // Handle both Polygon and MultiPolygon
        int numPolygons = geometry.getNumGeometries();
        for (int p = 0; p < numPolygons; p++) {
            Polygon polygon = (Polygon) geometry.getGeometryN(p);

            // Exterior ring (positive contribution)
            sphericalExcess += Math.abs(computeSphericalExcess(polygon.getExteriorRing().getCoordinates()));

            // Interior rings (negative contribution - holes)
            for (int i = 0; i < polygon.getNumInteriorRing(); i++) {
                sphericalExcess -= Math.abs(computeSphericalExcess(polygon.getInteriorRingN(i).getCoordinates()));
            }
        }

        // Math.abs is required here because for Polygons with a 2D area of 0
        // isExteriorRing returns false for the exterior ring
        return Math.abs(sphericalExcess * EARTH_RADIUS_M * EARTH_RADIUS_M);
    }

    private static double computeSphericalExcess(Coordinate[] coordinates)
    {
        int end = coordinates.length;
        int start = 0;

        // Our calculations rely on not processing the same point twice
        if (coordinates[end - 1].equals(coordinates[start])) {
            end = end - 1;
        }

        if (end - start < 3) {
            // A path with less than 3 distinct points is not valid for calculating an area
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Polygon is not valid: a loop contains less then 3 vertices.");
        }

        // Initialize the calculator with the last point
        Coordinate lastPoint = coordinates[end - 1];

        double sphericalExcess = 0;
        double courseDelta = 0;
        boolean firstPoint = true;
        double firstInitialBearing = 0;
        double previousFinalBearing = 0;
        double previousPhi = toRadians(lastPoint.getY());
        double previousCos = cos(previousPhi);
        double previousSin = sin(previousPhi);
        double previousTan = Math.tan(previousPhi / 2);
        double previousLongitude = toRadians(lastPoint.getX());

        for (int i = start; i < end; i++) {
            Coordinate point = coordinates[i];
            double phi = toRadians(point.getY());
            double tan = Math.tan(phi / 2);
            double longitude = toRadians(point.getX());

            // We need to check for that specifically
            // Otherwise calculating the bearing is not deterministic
            if (longitude == previousLongitude && phi == previousPhi) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "Polygon is not valid: it has two identical consecutive vertices");
            }

            double deltaLongitude = longitude - previousLongitude;
            sphericalExcess += 2 * atan2(Math.tan(deltaLongitude / 2) * (previousTan + tan), 1 + previousTan * tan);

            double cos = cos(phi);
            double sin = sin(phi);
            double sinOfDeltaLongitude = sin(deltaLongitude);
            double cosOfDeltaLongitude = cos(deltaLongitude);

            // Initial bearing from previous to current
            double y = sinOfDeltaLongitude * cos;
            double x = previousCos * sin - previousSin * cos * cosOfDeltaLongitude;
            double initialBearing = (atan2(y, x) + 2 * PI) % (2 * PI);

            // Final bearing from previous to current = opposite of bearing from current to previous
            double finalY = -sinOfDeltaLongitude * previousCos;
            double finalX = previousSin * cos - previousCos * sin * cosOfDeltaLongitude;
            double finalBearing = (atan2(finalY, finalX) + PI) % (2 * PI);

            // When processing our first point we don't yet have a previousFinalBearing
            if (firstPoint) {
                // So keep our initial bearing around, and we'll use it at the end
                // with the last final bearing
                firstInitialBearing = initialBearing;
                firstPoint = false;
            }
            else {
                courseDelta += (initialBearing - previousFinalBearing + 3 * PI) % (2 * PI) - PI;
            }

            courseDelta += (finalBearing - initialBearing + 3 * PI) % (2 * PI) - PI;

            previousFinalBearing = finalBearing;
            previousCos = cos;
            previousSin = sin;
            previousPhi = phi;
            previousTan = tan;
            previousLongitude = longitude;
        }

        // Now that we have our last final bearing, we can calculate the remaining course delta
        courseDelta += (firstInitialBearing - previousFinalBearing + 3 * PI) % (2 * PI) - PI;

        // The courseDelta should be 2Pi or - 2Pi, unless a pole is enclosed (and then it should be ~ 0)
        // In which case we need to correct the spherical excess by 2Pi
        if (Math.abs(courseDelta) < PI / 4) {
            sphericalExcess = Math.abs(sphericalExcess) - 2 * PI;
        }

        return sphericalExcess;
    }

    private static Iterable<Geometry> getGeometriesFromBlock(Block block)
    {
        requireNonNull(block, "block is null");
        return () -> new Iterator<>()
        {
            private int iteratorPosition;

            @Override
            public boolean hasNext()
            {
                return iteratorPosition != block.getPositionCount();
            }

            @Override
            public Geometry next()
            {
                if (!hasNext()) {
                    throw new NoSuchElementException("Geometries have been consumed");
                }
                if (block.isNull(iteratorPosition)) {
                    iteratorPosition++;
                    return null;
                }
                return (Geometry) GEOMETRY.getObject(block, iteratorPosition++);
            }
        };
    }

    private static void validateFiniteZ(double z)
    {
        if (isNaN(z)) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "z is NaN");
        }
        if (isInfinite(z)) {
            throw new TrinoException(INVALID_FUNCTION_ARGUMENT, "z is infinite");
        }
    }
}
