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
import com.google.common.collect.ImmutableMap;
import io.trino.geospatial.Rectangle;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalInt;
import java.util.function.IntFunction;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createDoublesBlock;
import static io.trino.block.BlockAssertions.createIntsBlock;
import static io.trino.geospatial.serde.JtsGeometrySerde.serialize;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.PagesSpatialIndex.EMPTY_INDEX;
import static io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate.BUILD_CONTAINS_PROBE;
import static io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate.BUILD_WITHIN_PROBE;
import static io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate.DISTANCE_FROM_BUILD_LESS_THAN;
import static io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate.DISTANCE_FROM_BUILD_LESS_THAN_OR_EQUAL;
import static io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate.INTERSECTS;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static org.assertj.core.api.Assertions.assertThat;

final class TestPagesSpatialIndexSupplier
{
    private static final GeometryFactory GEOMETRY_FACTORY = new GeometryFactory();
    private static final Geometry CIRCLE = createCircle(2000);

    @Test
    void testPointLocatorIsBuiltOnFirstPointProbeAndShared()
    {
        LocalMemoryContext memoryContext = newMemoryContext();
        PagesSpatialIndexSupplier containsSupplier = createSupplier(BUILD_CONTAINS_PROBE, OptionalDouble.empty(), memoryContext, CIRCLE);
        PagesSpatialIndexSupplier withinSupplier = createSupplier(BUILD_WITHIN_PROBE, OptionalDouble.empty(), newMemoryContext(), CIRCLE);
        assertThat(containsSupplier.getEstimatedSize()).isEqualTo(withinSupplier.getEstimatedSize());

        Page probe = page(GEOMETRY_FACTORY.createPoint(new Coordinate(1, 1)));
        PagesSpatialIndex first = containsSupplier.get();
        PagesSpatialIndex second = containsSupplier.get();
        assertThat(memoryContext.getBytes()).isZero();

        assertThat(first.findJoinPositions(0, probe, 0, OptionalInt.empty())).containsExactly(0);
        long locatorSize = memoryContext.getBytes();
        // About 38 bytes per segment
        assertThat(locatorSize).isGreaterThan(50_000);

        assertThat(second.findJoinPositions(0, probe, 0, OptionalInt.empty())).containsExactly(0);
        assertThat(memoryContext.getBytes()).isEqualTo(locatorSize);
    }

    @Test
    void testNonPointProbeBuildsNoPointLocator()
    {
        LocalMemoryContext memoryContext = newMemoryContext();
        PagesSpatialIndex index = createSupplier(BUILD_CONTAINS_PROBE, OptionalDouble.empty(), memoryContext, CIRCLE).get();
        Page probe = page(GEOMETRY_FACTORY.toGeometry(new Envelope(0, 1, 0, 1)));
        assertThat(index.findJoinPositions(0, probe, 0, OptionalInt.empty())).containsExactly(0);
        assertThat(memoryContext.getBytes()).isZero();
    }

    @Test
    void testPolygonProbeLocatesBuildPoints()
    {
        // A grid over the circle, with points inside, outside and on its vertices, which the probe locates with and without an index
        List<Geometry> points = new ArrayList<>();
        for (int x = -12; x <= 12; x++) {
            for (int y = -12; y <= 12; y++) {
                points.add(GEOMETRY_FACTORY.createPoint(new Coordinate(x, y)));
            }
        }
        points.add(GEOMETRY_FACTORY.createPoint(CIRCLE.getCoordinates()[7]));
        Page probe = page(CIRCLE);
        for (SpatialPredicate predicate : ImmutableList.of(BUILD_WITHIN_PROBE, INTERSECTS)) {
            PagesSpatialIndex index = createSupplier(predicate, OptionalDouble.empty(), newMemoryContext(), points.toArray(Geometry[]::new)).get();
            int[] expected = IntStream.range(0, points.size())
                    .filter(position -> predicate == INTERSECTS ? points.get(position).intersects(CIRCLE) : points.get(position).within(CIRCLE))
                    .toArray();
            assertThat(index.findJoinPositions(0, probe, 0, OptionalInt.empty())).containsExactlyInAnyOrder(expected);
        }
    }

    @Test
    void testIntersectsDegenerateRectangle()
    {
        Coordinate[] ring = {new Coordinate(0, 0), new Coordinate(10, 0), new Coordinate(10, 10), new Coordinate(10, 0), new Coordinate(0, 0)};
        Geometry degenerate = GEOMETRY_FACTORY.createPolygon(ring);
        Geometry line = GEOMETRY_FACTORY.createLineString(new Coordinate[] {new Coordinate(5, 5), new Coordinate(6, 6)});

        PagesSpatialIndex degenerateBuild = createSupplier(INTERSECTS, OptionalDouble.empty(), newMemoryContext(), degenerate).get();
        assertThat(degenerateBuild.findJoinPositions(0, page(line), 0, OptionalInt.empty())).isEmpty();

        PagesSpatialIndex degenerateProbe = createSupplier(INTERSECTS, OptionalDouble.empty(), newMemoryContext(), line).get();
        assertThat(degenerateProbe.findJoinPositions(0, page(degenerate), 0, OptionalInt.empty())).isEmpty();
    }

    @Test
    void testRadiusAccountsForSearchEnvelope()
    {
        assertThat(createSupplier(DISTANCE_FROM_BUILD_LESS_THAN, OptionalDouble.of(1), newMemoryContext(), CIRCLE).getEstimatedSize().toBytes())
                .isGreaterThan(createSupplier(BUILD_WITHIN_PROBE, OptionalDouble.empty(), newMemoryContext(), CIRCLE).getEstimatedSize().toBytes());
    }

    @Test
    void testNullGeometryAcrossPages()
    {
        PagesSpatialIndex index = createSupplier(
                ImmutableList.of(VARBINARY),
                OptionalInt.empty(),
                OptionalDouble.empty(),
                OptionalInt.empty(),
                BUILD_CONTAINS_PROBE,
                ImmutableMap.of(),
                newMemoryContext(),
                page(CIRCLE, null),
                page(),
                page(CIRCLE)).get();

        assertThat(index.findJoinPositions(0, page(point(1, 1)), 0, OptionalInt.empty())).containsExactlyInAnyOrder(0, 2);
    }

    @Test
    void testRadiusChannelAcrossPages()
    {
        PagesSpatialIndex index = createSupplier(
                ImmutableList.of(VARBINARY, DOUBLE),
                OptionalInt.of(1),
                OptionalDouble.empty(),
                OptionalInt.empty(),
                DISTANCE_FROM_BUILD_LESS_THAN,
                ImmutableMap.of(),
                newMemoryContext(),
                new Page(geometryBlock(point(0, 0), point(5, 0)), createDoublesBlock(1.0, 10.0)),
                new Page(geometryBlock(point(0, 5)), createDoublesBlock(6.0))).get();

        assertThat(index.findJoinPositions(0, page(point(3, 0)), 0, OptionalInt.empty())).containsExactlyInAnyOrder(1, 2);
        assertThat(index.findJoinPositions(0, page(point(0, 4.5)), 0, OptionalInt.empty())).containsExactlyInAnyOrder(1, 2);
    }

    @Test
    void testDistanceEqualToRadiusAfterRounding()
    {
        PagesSpatialIndex index = createSupplier(DISTANCE_FROM_BUILD_LESS_THAN_OR_EQUAL, OptionalDouble.of(1), newMemoryContext(), point(1.3, 0)).get();

        assertThat(index.findJoinPositions(0, page(point(0.3, 0)), 0, OptionalInt.empty())).containsExactly(0);
    }

    @Test
    void testDistanceRoundingWithLargeProbeOrdinates()
    {
        // The probe line has ordinates far larger than the radius and the build point's ordinates
        Geometry line = GEOMETRY_FACTORY.createLineString(new Coordinate[] {
                new Coordinate(-380.2613451072594, -8.33290765081936e-5),
                new Coordinate(2.899014361901209e-14, -1.0000000000010001e-9),
        });
        assertThat(point(0, 0).distance(line)).isLessThanOrEqualTo(1e-9);

        PagesSpatialIndex index = createSupplier(DISTANCE_FROM_BUILD_LESS_THAN_OR_EQUAL, OptionalDouble.of(1e-9), newMemoryContext(), point(0, 0)).get();
        assertThat(index.findJoinPositions(0, page(line), 0, OptionalInt.empty())).containsExactly(0);
    }

    @Test
    void testDistanceRoundingWithOrdinatesBehindInfiniteBound()
    {
        // The infinite vertex leaves the ordinates far larger than the radius out of the bounds of the line
        Geometry line = GEOMETRY_FACTORY.createLineString(new Coordinate[] {
                new Coordinate(Double.NEGATIVE_INFINITY, Double.NEGATIVE_INFINITY),
                new Coordinate(-380.2613451072594, -8.33290765081936e-5),
                new Coordinate(2.899014361901209e-14, -1.000000000004e-9),
        });
        assertThat(point(0, 0).distance(line)).isLessThanOrEqualTo(1e-9);
        assertThat(line.distance(point(0, 0))).isLessThanOrEqualTo(1e-9);

        PagesSpatialIndex pointIndex = createSupplier(DISTANCE_FROM_BUILD_LESS_THAN_OR_EQUAL, OptionalDouble.of(1e-9), newMemoryContext(), point(0, 0)).get();
        assertThat(pointIndex.findJoinPositions(0, page(line), 0, OptionalInt.empty())).containsExactly(0);

        PagesSpatialIndex lineIndex = createSupplier(DISTANCE_FROM_BUILD_LESS_THAN_OR_EQUAL, OptionalDouble.of(1e-9), newMemoryContext(), line).get();
        assertThat(lineIndex.findJoinPositions(0, page(point(0, 0)), 0, OptionalInt.empty())).containsExactly(0);
    }

    @Test
    void testDistancePointProbeInTwoPartitions()
    {
        Map<Integer, Rectangle> partitions = ImmutableMap.of(
                0, new Rectangle(0, -10, 10, 10),
                1, new Rectangle(10, -10, 20, 10));
        // The radius of the build point reaches across the split, so spatial_partitions sends it to both partitions
        PagesSpatialIndex index = createSupplier(
                ImmutableList.of(VARBINARY, INTEGER),
                OptionalInt.empty(),
                OptionalDouble.of(1),
                OptionalInt.of(1),
                DISTANCE_FROM_BUILD_LESS_THAN_OR_EQUAL,
                partitions,
                newMemoryContext(),
                new Page(geometryBlock(point(10.5, 0), point(10.5, 0)), createIntsBlock(0, 1))).get();

        // Both partitions receive the probe, but only partition 0 contains it and reports the match
        Geometry nearBoundary = point(9.999999999995, 0);
        assertThat(index.findJoinPositions(0, new Page(geometryBlock(nearBoundary), createIntsBlock(0)), 0, OptionalInt.of(1))).containsExactly(0);
        assertThat(index.findJoinPositions(0, new Page(geometryBlock(nearBoundary), createIntsBlock(1)), 0, OptionalInt.of(1))).isEmpty();
    }

    @Test
    void testNanNegativeAndInfiniteRadius()
    {
        int positionCount = 1000;
        List<Double> radiusCycle = ImmutableList.of(Double.NaN, -1.0, Double.POSITIVE_INFINITY, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0);
        // Unsorted coordinates make the R-tree build merge sorted runs
        Geometry[] points = IntStream.range(0, positionCount)
                .mapToObj(position -> point((position * 7) % positionCount, position % 17))
                .toArray(Geometry[]::new);
        List<Double> radii = IntStream.range(0, positionCount)
                .mapToObj(position -> radiusCycle.get(position % radiusCycle.size()))
                .collect(toImmutableList());
        PagesSpatialIndex index = createSupplier(
                ImmutableList.of(VARBINARY, DOUBLE),
                OptionalInt.of(1),
                OptionalDouble.empty(),
                OptionalInt.empty(),
                DISTANCE_FROM_BUILD_LESS_THAN_OR_EQUAL,
                ImmutableMap.of(),
                newMemoryContext(),
                new Page(geometryBlock(points), createDoublesBlock(radii))).get();

        int[] infiniteRadiusPositions = IntStream.range(0, positionCount)
                .filter(position -> radii.get(position) == Double.POSITIVE_INFINITY)
                .toArray();
        assertThat(index.findJoinPositions(0, page(point(-100, -100)), 0, OptionalInt.empty())).containsExactlyInAnyOrder(infiniteRadiusPositions);
        assertThat(index.findJoinPositions(0, page(point(Double.POSITIVE_INFINITY, 0)), 0, OptionalInt.empty())).containsExactlyInAnyOrder(infiniteRadiusPositions);

        assertThat(createSupplier(DISTANCE_FROM_BUILD_LESS_THAN_OR_EQUAL, OptionalDouble.of(Double.NaN), newMemoryContext(), point(0, 0)).get()).isSameAs(EMPTY_INDEX);
    }

    @Test
    void testNonFiniteBuildEnvelopes()
    {
        // Unsorted coordinates make the R-tree build merge sorted runs
        PagesSpatialIndex spanningX = createSupplier(INTERSECTS, OptionalDouble.empty(), newMemoryContext(), unsortedGeometries(position -> multiPoint(
                new Coordinate(Double.NEGATIVE_INFINITY, position % 17),
                new Coordinate(Double.POSITIVE_INFINITY, position % 17)))).get();
        assertThat(spanningX.findJoinPositions(0, page(point(7, 1)), 0, OptionalInt.empty())).containsExactly(1);
        assertThat(spanningX.findJoinPositions(0, page(point(Double.POSITIVE_INFINITY, 0)), 0, OptionalInt.empty())).containsExactlyInAnyOrder(0, 170, 340, 510, 680, 850);

        PagesSpatialIndex spanningY = createSupplier(INTERSECTS, OptionalDouble.empty(), newMemoryContext(), unsortedGeometries(position -> multiPoint(
                new Coordinate((position * 7) % 1000, Double.NEGATIVE_INFINITY),
                new Coordinate((position * 7) % 1000, Double.POSITIVE_INFINITY)))).get();
        assertThat(spanningY.findJoinPositions(0, page(point(7, 1)), 0, OptionalInt.empty())).containsExactly(1);
        assertThat(spanningY.findJoinPositions(0, page(point(70, Double.NEGATIVE_INFINITY)), 0, OptionalInt.empty())).containsExactly(10);

        Geometry[] nanFirstVertex = unsortedGeometries(position -> GEOMETRY_FACTORY.createLineString(new Coordinate[] {
                new Coordinate(Double.NaN, position % 17),
                new Coordinate(2000, position % 17),
                new Coordinate(2000 + position, position % 17),
        }));
        PagesSpatialIndex intersects = createSupplier(INTERSECTS, OptionalDouble.empty(), newMemoryContext(), nanFirstVertex).get();
        assertThat(intersects.findJoinPositions(0, page(point(7, 1)), 0, OptionalInt.empty())).containsExactly(1);
        assertThat(intersects.findJoinPositions(0, page(point(2100, 0)), 0, OptionalInt.empty())).containsExactlyInAnyOrder(170, 340, 510, 680, 850);

        PagesSpatialIndex distance = createSupplier(DISTANCE_FROM_BUILD_LESS_THAN_OR_EQUAL, OptionalDouble.of(0.5), newMemoryContext(), nanFirstVertex).get();
        assertThat(distance.findJoinPositions(0, page(point(7, 1)), 0, OptionalInt.empty())).containsExactly(1);
        assertThat(distance.findJoinPositions(0, page(point(2100, 0.25)), 0, OptionalInt.empty())).containsExactlyInAnyOrder(170, 340, 510, 680, 850);
    }

    @Test
    void testPartitionChannelAcrossPages()
    {
        Map<Integer, Rectangle> partitions = ImmutableMap.of(
                0, new Rectangle(-100, -100, 0, 100),
                1, new Rectangle(0, -100, 100, 100));
        PagesSpatialIndex index = createSupplier(
                ImmutableList.of(VARBINARY, INTEGER),
                OptionalInt.empty(),
                OptionalDouble.empty(),
                OptionalInt.of(1),
                BUILD_CONTAINS_PROBE,
                partitions,
                newMemoryContext(),
                new Page(geometryBlock(CIRCLE), createIntsBlock(0)),
                new Page(geometryBlock(CIRCLE, CIRCLE), createIntsBlock(1, 0))).get();

        Page probe = new Page(geometryBlock(point(1, 1)), createIntsBlock(1));
        assertThat(index.findJoinPositions(0, probe, 0, OptionalInt.of(1))).containsExactly(1);
    }

    @Test
    void testItemsSizeGrowsWithPages()
    {
        SpatialRTreeBuilder rtreeBuilder = new SpatialRTreeBuilder(0, OptionalInt.empty(), OptionalDouble.empty(), OptionalInt.empty());
        assertThat(rtreeBuilder.itemsSizeInBytes()).isZero();

        rtreeBuilder.addPage(page(CIRCLE), 0);
        long firstPageSize = rtreeBuilder.itemsSizeInBytes();
        // About 44 bytes per vertex
        assertThat(firstPageSize).isGreaterThan(80_000);

        rtreeBuilder.addPage(page(CIRCLE, null), 1);
        assertThat(rtreeBuilder.itemsSizeInBytes()).isEqualTo(2 * firstPageSize);
        assertThat(rtreeBuilder.build().sizeInBytes()).isGreaterThan(2 * firstPageSize);
    }

    private static Geometry point(double x, double y)
    {
        return GEOMETRY_FACTORY.createPoint(new Coordinate(x, y));
    }

    private static Geometry multiPoint(Coordinate... coordinates)
    {
        return GEOMETRY_FACTORY.createMultiPointFromCoords(coordinates);
    }

    // Returns 1000 geometries in unsorted order: points, with every tenth position taken from the given function
    private static Geometry[] unsortedGeometries(IntFunction<Geometry> everyTenth)
    {
        int positionCount = 1000;
        return IntStream.range(0, positionCount)
                .mapToObj(position -> {
                    if (position % 10 == 0) {
                        return everyTenth.apply(position);
                    }
                    return point((position * 7) % positionCount, position % 17);
                })
                .toArray(Geometry[]::new);
    }

    private static LocalMemoryContext newMemoryContext()
    {
        return newSimpleAggregatedMemoryContext().newLocalMemoryContext("test");
    }

    private static PagesSpatialIndexSupplier createSupplier(SpatialPredicate spatialPredicate, OptionalDouble constantRadius, LocalMemoryContext memoryContext, Geometry... geometries)
    {
        return createSupplier(ImmutableList.of(VARBINARY), OptionalInt.empty(), constantRadius, OptionalInt.empty(), spatialPredicate, ImmutableMap.of(), memoryContext, page(geometries));
    }

    private static PagesSpatialIndexSupplier createSupplier(
            List<Type> types,
            OptionalInt radiusChannel,
            OptionalDouble constantRadius,
            OptionalInt partitionChannel,
            SpatialPredicate spatialPredicate,
            Map<Integer, Rectangle> partitions,
            LocalMemoryContext memoryContext,
            Page... pages)
    {
        PagesIndex pagesIndex = new PagesIndex.TestingFactory(false).newPagesIndex(types, 10);
        SpatialRTreeBuilder rtreeBuilder = new SpatialRTreeBuilder(0, radiusChannel, constantRadius, partitionChannel);
        for (Page page : pages) {
            rtreeBuilder.addPage(page, pagesIndex.getPositionCount());
            pagesIndex.addPage(page);
        }
        return pagesIndex.createPagesSpatialIndex(
                TEST_SESSION,
                rtreeBuilder.build(),
                radiusChannel,
                constantRadius,
                spatialPredicate,
                Optional.empty(),
                ImmutableList.of(0),
                partitions,
                memoryContext);
    }

    private static Page page(Geometry... geometries)
    {
        return new Page(geometries.length, geometryBlock(geometries));
    }

    private static Block geometryBlock(Geometry... geometries)
    {
        BlockBuilder blockBuilder = VARBINARY.createBlockBuilder(null, geometries.length);
        for (Geometry geometry : geometries) {
            if (geometry == null) {
                blockBuilder.appendNull();
            }
            else {
                VARBINARY.writeSlice(blockBuilder, serialize(geometry));
            }
        }
        return blockBuilder.build();
    }

    private static Geometry createCircle(int vertices)
    {
        Coordinate[] coordinates = new Coordinate[vertices + 1];
        for (int i = 0; i < vertices; i++) {
            double angle = 2.0 * Math.PI * i / vertices;
            coordinates[i] = new Coordinate(10 * Math.cos(angle), 10 * Math.sin(angle));
        }
        coordinates[vertices] = coordinates[0];
        return GEOMETRY_FACTORY.createPolygon(coordinates);
    }
}
