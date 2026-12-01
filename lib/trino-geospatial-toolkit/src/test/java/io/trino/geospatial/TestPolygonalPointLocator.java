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

import org.junit.jupiter.api.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.Location;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.io.WKTReader;
import org.locationtech.jts.operation.relateng.RelateNG;
import org.locationtech.jts.operation.relateng.RelatePredicate;

import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

final class TestPolygonalPointLocator
{
    private static final GeometryFactory GEOMETRY_FACTORY = new GeometryFactory();
    private static final WKTReader WKT_READER = new WKTReader(GEOMETRY_FACTORY);

    @Test
    void testRectangle()
            throws Exception
    {
        Geometry rectangle = WKT_READER.read("POLYGON ((0 0, 0 10, 10 10, 10 0, 0 0))");
        assertThat(PolygonalPointLocator.create(rectangle)).isEmpty();

        assertMatchesRelateNG(rectangle, 5, 5);
        assertMatchesRelateNG(rectangle, 0, 0);
        assertMatchesRelateNG(rectangle, 0, 5);
        assertMatchesRelateNG(rectangle, 10, 10);
        assertMatchesRelateNG(rectangle, -1, 5);
        assertMatchesRelateNG(rectangle, 10.0001, 5);
        assertThat(PolygonalPointLocator.locateUnindexed(rectangle, rectangle.getEnvelopeInternal(), Double.NaN, 5)).isEqualTo(Location.EXTERIOR);
    }

    @Test
    void testDegenerateRectangles()
            throws Exception
    {
        // JTS Polygon.isRectangle() returns true for this zero-area L-shaped ring
        Geometry degenerateL = WKT_READER.read("POLYGON ((0 0, 10 0, 10 10, 10 0, 0 0))");
        assertThat(degenerateL.isRectangle()).isTrue();
        assertMatchesRelateNG(degenerateL, 5, 5);
        assertMatchesRelateNG(degenerateL, 0, 0);
        assertMatchesRelateNG(degenerateL, 5, 0);
        assertMatchesRelateNG(degenerateL, 10, 5);
        assertMatchesRelateNG(degenerateL, 10, 10);

        Geometry collapsedLine = WKT_READER.read("POLYGON ((0 0, 10 0, 0 0, 10 0, 0 0))");
        assertMatchesRelateNG(collapsedLine, 5, 0);
        assertMatchesRelateNG(collapsedLine, 0, 0);
        assertMatchesRelateNG(collapsedLine, 5, 1);
    }

    @Test
    void testSmallPolygonUsesUnindexedFallback()
            throws Exception
    {
        Geometry triangle = WKT_READER.read("POLYGON ((0 0, 10 0, 5 10, 0 0))");
        assertThat(PolygonalPointLocator.create(triangle)).isEmpty();

        double[][] points = {
                {5, 3},
                {0, 0},
                {5, 0},
                {5, 10},
                {2.5, 5},
                {-1, 5},
                {5, 11},
        };
        for (double[] point : points) {
            assertMatchesRelateNG(triangle, point[0], point[1]);
        }
    }

    @Test
    void testIndexingThreshold()
            throws Exception
    {
        assertThat(PolygonalPointLocator.create(GEOMETRY_FACTORY.createPolygon(createCircleRing(0, 0, 10, 15)))).isEmpty();
        assertThat(PolygonalPointLocator.create(GEOMETRY_FACTORY.createPolygon(createCircleRing(0, 0, 10, 16)))).isPresent();

        // 16 points, but only 12 segments
        Geometry triangles = WKT_READER.read("MULTIPOLYGON (((0 0, 1 0, 0 1, 0 0)), ((5 0, 6 0, 5 1, 5 0)), ((10 0, 11 0, 10 1, 10 0)), ((15 0, 16 0, 15 1, 15 0)))");
        assertThat(triangles.getNumPoints()).isEqualTo(16);
        assertThat(PolygonalPointLocator.create(triangles)).isEmpty();
    }

    @Test
    void testHighVertexPolygonWithHolesAndEdges()
    {
        LinearRing shell = createCircleRing(0, 0, 10.0, 200);
        LinearRing hole1 = createCircleRing(-3, 0, 2.0, 60);
        LinearRing hole2 = createCircleRing(3, 0, 2.0, 60);
        Polygon polygon = GEOMETRY_FACTORY.createPolygon(shell, new LinearRing[] {hole1, hole2});

        PolygonalPointLocator locator = PolygonalPointLocator.create(polygon).orElseThrow();
        assertThat(locator.getRetainedSizeInBytes()).isGreaterThan(0);

        // Vertices are on the boundary; the horizontal rays through them pass exactly through vertices
        for (Coordinate coordinate : polygon.getCoordinates()) {
            assertMatchesRelateNG(polygon, locator, coordinate.x, coordinate.y);
            assertMatchesRelateNG(polygon, locator, coordinate.x - 0.25, coordinate.y);
            assertMatchesRelateNG(polygon, locator, coordinate.x + 0.25, coordinate.y);
        }

        Random random = new Random(42);
        for (int i = 0; i < 2000; i++) {
            double x = -12 + 24 * random.nextDouble();
            double y = -12 + 24 * random.nextDouble();
            assertMatchesRelateNG(polygon, locator, x, y);
        }
    }

    @Test
    void testConcaveAndHorizontalEdgePolygon()
            throws Exception
    {
        // Non-convex comb-like polygon with many horizontal and vertical edges (20 segments)
        Geometry comb = WKT_READER.read(
                "POLYGON ((0 0, 10 0, 10 2, 2 2, 2 4, 10 4, 10 6, 2 6, 2 8, 10 8, 10 10, 2 10, 2 12, 10 12, 10 14, 2 14, 2 16, 10 16, 10 18, 0 18, 0 0))");
        PolygonalPointLocator locator = PolygonalPointLocator.create(comb).orElseThrow();

        for (int x = -1; x <= 11; x++) {
            for (int y = -1; y <= 19; y++) {
                assertMatchesRelateNG(comb, locator, x, y);
                assertMatchesRelateNG(comb, locator, x + 0.5, y + 0.5);
                assertMatchesRelateNG(comb, locator, x + 0.5, y);
                assertMatchesRelateNG(comb, locator, x, y + 0.5);
            }
        }
    }

    @Test
    void testSelfIntersectingRingIsIndexed()
    {
        // Bowtie ring with each edge split into 5 segments: invalid, but a single ring sums crossings exactly
        Coordinate[] corners = {new Coordinate(0, 0), new Coordinate(10, 10), new Coordinate(10, 0), new Coordinate(0, 10), new Coordinate(0, 0)};
        Coordinate[] coordinates = new Coordinate[21];
        for (int edge = 0; edge < 4; edge++) {
            for (int step = 0; step < 5; step++) {
                double fraction = step / 5.0;
                coordinates[edge * 5 + step] = new Coordinate(
                        corners[edge].x + fraction * (corners[edge + 1].x - corners[edge].x),
                        corners[edge].y + fraction * (corners[edge + 1].y - corners[edge].y));
            }
        }
        coordinates[20] = coordinates[0];
        Polygon bowtie = GEOMETRY_FACTORY.createPolygon(coordinates);
        assertThat(bowtie.isValid()).isFalse();
        PolygonalPointLocator locator = PolygonalPointLocator.create(bowtie).orElseThrow();

        Random random = new Random(7);
        for (int i = 0; i < 2000; i++) {
            assertMatchesRelateNG(bowtie, locator, -1 + 12 * random.nextDouble(), -1 + 12 * random.nextDouble());
        }
        assertMatchesRelateNG(bowtie, locator, 5, 5);
        assertMatchesRelateNG(bowtie, locator, 2, 5);
        assertMatchesRelateNG(bowtie, locator, 5, 2);
    }

    @Test
    void testMultiPolygonWithIslandInHole()
    {
        LinearRing outerShell = createCircleRing(0, 0, 10.0, 100);
        LinearRing outerHole = createCircleRing(0, 0, 6.0, 100);
        Polygon outer = GEOMETRY_FACTORY.createPolygon(outerShell, new LinearRing[] {outerHole});

        LinearRing islandShell = createCircleRing(0, 0, 3.0, 100);
        Polygon island = GEOMETRY_FACTORY.createPolygon(islandShell);

        LinearRing distantShell = createCircleRing(25, 0, 4.0, 100);
        Polygon distant = GEOMETRY_FACTORY.createPolygon(distantShell);

        Geometry multiPolygon = GEOMETRY_FACTORY.createMultiPolygon(new Polygon[] {outer, island, distant});
        PolygonalPointLocator locator = PolygonalPointLocator.create(multiPolygon).orElseThrow();

        // Inside island (nested inside hole -> INTERIOR)
        assertMatchesRelateNG(multiPolygon, locator, 0, 0);
        // Inside hole outside island -> EXTERIOR
        assertMatchesRelateNG(multiPolygon, locator, 4.5, 0);
        // Inside outer ring -> INTERIOR
        assertMatchesRelateNG(multiPolygon, locator, 8.0, 0);
        // Inside distant polygon -> INTERIOR
        assertMatchesRelateNG(multiPolygon, locator, 25.0, 0);
        // On boundaries
        assertMatchesRelateNG(multiPolygon, locator, 10.0, 0);
        assertMatchesRelateNG(multiPolygon, locator, 6.0, 0);
        assertMatchesRelateNG(multiPolygon, locator, 3.0, 0);

        Random random = new Random(123);
        for (int i = 0; i < 1000; i++) {
            double x = -12 + 45 * random.nextDouble();
            double y = -12 + 24 * random.nextDouble();
            assertMatchesRelateNG(multiPolygon, locator, x, y);
        }
    }

    @Test
    void testOverlappingMultiPolygonParts()
            throws Exception
    {
        Geometry small = WKT_READER.read("MULTIPOLYGON (((0 0, 0 10, 10 10, 10 0, 0 0)), ((5 0, 5 10, 15 10, 15 0, 5 0)))");
        assertMatchesRelateNG(small, 7, 5);

        Geometry large = GEOMETRY_FACTORY.createMultiPolygon(new Polygon[] {
                GEOMETRY_FACTORY.createPolygon(createCircleRing(0, 0, 10, 100)),
                GEOMETRY_FACTORY.createPolygon(createCircleRing(5, 0, 10, 100)),
        });
        PolygonalPointLocator locator = PolygonalPointLocator.create(large).orElseThrow();
        assertMatchesRelateNG(large, 2.5, 0);
        assertMatchesRelateNG(large, locator, 2.5, 0);
        assertMatchesRelateNG(large, locator, 10, 0);
        assertMatchesRelateNG(large, locator, -10, 0);
        assertMatchesRandomPoints(large, locator);
    }

    @Test
    void testManyOverlappingParts()
    {
        // 5 rows of 8 squares, each overlapping its neighbours, with later parts lower on the Y axis
        Polygon[] parts = new Polygon[40];
        for (int i = 0; i < parts.length; i++) {
            parts[i] = (Polygon) GEOMETRY_FACTORY.toGeometry(new Envelope(8 * (i % 8), 8 * (i % 8) + 10, -8 * (i / 8), -8 * (i / 8) + 10));
        }
        Geometry geometry = GEOMETRY_FACTORY.createMultiPolygon(parts);
        PolygonalPointLocator locator = PolygonalPointLocator.create(geometry).orElseThrow();

        // On the bottom edge of part 0 and inside part 8
        assertThat(locator.locate(5, 0)).isEqualTo(Location.BOUNDARY);
        for (int x = -1; x <= 67; x++) {
            for (int y = -33; y <= 11; y++) {
                assertThat(locator.locate(x, y)).isEqualTo(PolygonalPointLocator.locateUnindexed(geometry, geometry.getEnvelopeInternal(), x, y));
                assertMatchesRelateNG(geometry, locator, x, y);
            }
        }
    }

    @Test
    void testMultiPolygonPartsSharingEdge()
            throws Exception
    {
        Geometry geometry = WKT_READER.read("MULTIPOLYGON (((0 0, 0 10, 10 10, 10 0, 0 0)), ((10 0, 10 10, 20 10, 20 0, 10 0)))");
        assertMatchesRelateNG(geometry, 10, 5);
        assertMatchesRelateNG(geometry, 5, 5);
        assertMatchesRelateNG(geometry, 15, 5);
    }

    @Test
    void testOverlappingHoles()
            throws Exception
    {
        Geometry small = WKT_READER.read("POLYGON ((0 0, 0 20, 20 20, 20 0, 0 0), (2 2, 2 10, 10 10, 10 2, 2 2), (6 6, 6 14, 14 14, 14 6, 6 6))");
        assertMatchesRelateNG(small, 8, 8);
        assertMatchesRelateNG(small, 4, 4);
        assertMatchesRelateNG(small, 12, 12);
        assertMatchesRelateNG(small, 18, 18);

        Geometry large = GEOMETRY_FACTORY.createPolygon(
                createCircleRing(0, 0, 20, 100),
                new LinearRing[] {createCircleRing(-2, 0, 5, 100), createCircleRing(2, 0, 5, 100)});
        PolygonalPointLocator locator = PolygonalPointLocator.create(large).orElseThrow();
        for (double x : new double[] {0, -5, 15, 3, -3, 7}) {
            assertMatchesRelateNG(large, x, 0);
            assertMatchesRelateNG(large, locator, x, 0);
        }
        assertMatchesRandomPoints(large, locator);
    }

    @Test
    void testNonFiniteVertices()
            throws Exception
    {
        LinearRing circle = createCircleRing(0, 0, 10, 40);
        Coordinate[] withNaN = circle.getCoordinates();
        withNaN[5] = new Coordinate(Double.NaN, withNaN[5].getY());
        Coordinate[] withInfinity = createCircleRing(25, 0, 10, 40).getCoordinates();
        withInfinity[7] = new Coordinate(Double.POSITIVE_INFINITY, withInfinity[7].getY());
        Geometry geometry = GEOMETRY_FACTORY.createMultiPolygon(new Polygon[] {
                GEOMETRY_FACTORY.createPolygon(GEOMETRY_FACTORY.createLinearRing(withNaN), new LinearRing[] {createCircleRing(0, 0, 3, 20)}),
                GEOMETRY_FACTORY.createPolygon(withInfinity),
        });
        assertMatchesRandomPoints(geometry, PolygonalPointLocator.create(geometry).orElseThrow());
    }

    private static void assertMatchesRandomPoints(Geometry geometry, PolygonalPointLocator locator)
    {
        Envelope envelope = geometry.getEnvelopeInternal();
        double minX = Double.isFinite(envelope.getMinX()) ? envelope.getMinX() : -50;
        double maxX = Double.isFinite(envelope.getMaxX()) ? envelope.getMaxX() : 50;
        Random random = new Random(42);
        for (int i = 0; i < 2000; i++) {
            double x = minX - 1 + (maxX - minX + 2) * random.nextDouble();
            double y = envelope.getMinY() - 1 + (envelope.getHeight() + 2) * random.nextDouble();
            assertMatchesRelateNG(geometry, x, y);
            assertMatchesRelateNG(geometry, locator, x, y);
        }
    }

    @Test
    void testNonPolygonalIsNotIndexed()
            throws Exception
    {
        assertThat(PolygonalPointLocator.create(WKT_READER.read("POINT (1 1)"))).isEmpty();
        assertThat(PolygonalPointLocator.create(WKT_READER.read("LINESTRING (0 0, 1 1, 2 2)"))).isEmpty();
        assertThat(PolygonalPointLocator.create(WKT_READER.read("POLYGON EMPTY"))).isEmpty();
        assertThat(PolygonalPointLocator.create(WKT_READER.read("GEOMETRYCOLLECTION (POLYGON ((0 0, 0 5, 5 5, 5 0, 0 0)))"))).isEmpty();
    }

    private static void assertMatchesRelateNG(Geometry geometry, double x, double y)
    {
        assertLocationMatchesRelateNG(geometry, PolygonalPointLocator.locateUnindexed(geometry, geometry.getEnvelopeInternal(), x, y), x, y);
    }

    private static void assertMatchesRelateNG(Geometry geometry, PolygonalPointLocator locator, double x, double y)
    {
        assertLocationMatchesRelateNG(geometry, locator.locate(x, y), x, y);
    }

    private static void assertLocationMatchesRelateNG(Geometry geometry, int location, double x, double y)
    {
        Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(x, y));
        assertThat(location == Location.INTERIOR)
                .describedAs("ST_Contains mismatch at (%s, %s)", x, y)
                .isEqualTo(RelateNG.relate(geometry, point, RelatePredicate.contains()));
        assertThat(location != Location.EXTERIOR)
                .describedAs("ST_Intersects mismatch at (%s, %s)", x, y)
                .isEqualTo(RelateNG.relate(geometry, point, RelatePredicate.intersects()));
    }

    private static LinearRing createCircleRing(double centerX, double centerY, double radius, int vertices)
    {
        Coordinate[] coordinates = new Coordinate[vertices + 1];
        for (int i = 0; i < vertices; i++) {
            double angle = 2.0 * Math.PI * i / vertices;
            coordinates[i] = new Coordinate(centerX + radius * Math.cos(angle), centerY + radius * Math.sin(angle));
        }
        coordinates[vertices] = coordinates[0];
        return GEOMETRY_FACTORY.createLinearRing(coordinates);
    }
}
