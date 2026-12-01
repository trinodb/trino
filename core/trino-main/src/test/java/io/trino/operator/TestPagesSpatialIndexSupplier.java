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
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate;
import io.trino.spi.Page;
import io.trino.spi.block.BlockBuilder;
import org.junit.jupiter.api.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalInt;
import java.util.stream.IntStream;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.geospatial.serde.JtsGeometrySerde.serialize;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate.BUILD_CONTAINS_PROBE;
import static io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate.BUILD_WITHIN_PROBE;
import static io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate.DISTANCE_LESS_THAN;
import static io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate.INTERSECTS;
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
        assertThat(createSupplier(DISTANCE_LESS_THAN, OptionalDouble.of(1), newMemoryContext(), CIRCLE).getEstimatedSize().toBytes())
                .isGreaterThan(createSupplier(BUILD_WITHIN_PROBE, OptionalDouble.empty(), newMemoryContext(), CIRCLE).getEstimatedSize().toBytes());
    }

    private static LocalMemoryContext newMemoryContext()
    {
        return newSimpleAggregatedMemoryContext().newLocalMemoryContext("test");
    }

    private static PagesSpatialIndexSupplier createSupplier(SpatialPredicate spatialPredicate, OptionalDouble constantRadius, LocalMemoryContext memoryContext, Geometry... geometries)
    {
        PagesIndex pagesIndex = new PagesIndex.TestingFactory(false).newPagesIndex(ImmutableList.of(VARBINARY), geometries.length);
        pagesIndex.addPage(page(geometries));
        return pagesIndex.createPagesSpatialIndex(
                TEST_SESSION,
                0,
                OptionalInt.empty(),
                constantRadius,
                OptionalInt.empty(),
                spatialPredicate,
                Optional.empty(),
                ImmutableList.of(0),
                ImmutableMap.of(),
                memoryContext);
    }

    private static Page page(Geometry... geometries)
    {
        BlockBuilder blockBuilder = VARBINARY.createBlockBuilder(null, geometries.length);
        for (Geometry geometry : geometries) {
            VARBINARY.writeSlice(blockBuilder, serialize(geometry));
        }
        return new Page(blockBuilder.build());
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
