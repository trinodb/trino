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

import com.google.common.collect.ImmutableList;
import com.google.common.primitives.Ints;
import io.airlift.slice.Slice;
import io.trino.block.BlockAssertions;
import io.trino.geospatial.KdbTreeUtils;
import io.trino.geospatial.Rectangle;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.AggregationMetrics;
import io.trino.operator.aggregation.Aggregator;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.operator.aggregation.GroupedAggregator;
import io.trino.operator.aggregation.TestingAggregationFunction;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.testing.QueryRunner;
import io.trino.testing.StandaloneQueryRunner;
import org.junit.jupiter.api.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.LineString;
import org.locationtech.jts.geom.Point;

import java.util.List;
import java.util.OptionalInt;

import static com.google.common.math.DoubleMath.roundToInt;
import static io.trino.geospatial.KdbTree.buildKdbTree;
import static io.trino.geospatial.serde.JtsGeometrySerde.serialize;
import static io.trino.operator.aggregation.AggregationTestUtils.createGroupByIdBlock;
import static io.trino.operator.aggregation.AggregationTestUtils.getFinalBlock;
import static io.trino.operator.aggregation.AggregationTestUtils.getGroupValue;
import static io.trino.plugin.geospatial.GeometryType.GEOMETRY;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.math.RoundingMode.CEILING;
import static org.assertj.core.api.Assertions.assertThat;

public class TestSpatialPartitioningInternalAggregation
{
    private static final GeometryFactory GEOMETRY_FACTORY = new GeometryFactory();

    @Test
    public void test()
    {
        test(10);
        test(100);
    }

    private void test(int partitionCount)
    {
        QueryRunner runner = new StandaloneQueryRunner(testSessionBuilder().build());
        runner.installPlugin(new GeoPlugin());

        TestingAggregationFunction function = new TestingFunctionResolution(runner)
                .getAggregateFunction("spatial_partitioning", fromTypes(GEOMETRY, INTEGER));

        List<Point> geometries = makeGeometries();
        String aggregation = aggregate(function, geometries, partitionCount);

        Rectangle expectedExtent = new Rectangle(-10, -10, Math.nextUp(10.0), Math.nextUp(10.0));
        Slice expectedValue = getSpatialPartitioning(expectedExtent, geometries, partitionCount);
        assertThat(aggregation).isEqualTo(expectedValue.toStringUtf8());

        String groupedAggregation = groupedAggregate(function, geometries, partitionCount);
        assertThat(groupedAggregation).isEqualTo(expectedValue.toStringUtf8());
    }

    @Test
    public void testUsesPlanarEnvelopeForSridAndZ()
    {
        QueryRunner runner = new StandaloneQueryRunner(testSessionBuilder().build());
        runner.installPlugin(new GeoPlugin());

        TestingAggregationFunction function = new TestingFunctionResolution(runner)
                .getAggregateFunction("spatial_partitioning", fromTypes(GEOMETRY, INTEGER));

        List<Point> twoDimensionalGeometries = ImmutableList.of(
                point(0, 0),
                point(10, 5),
                point(5, 10));
        List<Point> geometriesWithMetadata = ImmutableList.of(
                pointWithSridAndZ(0, 0, 100),
                pointWithSridAndZ(10, 5, -100),
                pointWithSridAndZ(5, 10, 50));

        String aggregation = aggregate(function, geometriesWithMetadata, 2);

        Rectangle expectedExtent = new Rectangle(0, 0, Math.nextUp(10.0), Math.nextUp(10.0));
        Slice expectedValue = getSpatialPartitioning(expectedExtent, twoDimensionalGeometries, 2);
        assertThat(aggregation).isEqualTo(expectedValue.toStringUtf8());
    }

    @Test
    public void testSkipsNaNEnvelopeBounds()
    {
        QueryRunner runner = new StandaloneQueryRunner(testSessionBuilder().build());
        runner.installPlugin(new GeoPlugin());

        TestingAggregationFunction function = new TestingFunctionResolution(runner)
                .getAggregateFunction("spatial_partitioning", fromTypes(GEOMETRY, INTEGER));

        LineString nanFirstX = lineString(new Coordinate(Double.NaN, 0), new Coordinate(12, 0), new Coordinate(18, 0));
        LineString nanFirstY = lineString(new Coordinate(0, Double.NaN), new Coordinate(12, 0), new Coordinate(18, 0));
        LineString nanMiddleVertex = lineString(new Coordinate(12, 0), new Coordinate(Double.NaN, 0), new Coordinate(18, 20));
        List<Geometry> geometries = ImmutableList.of(
                nanFirstX,
                point(0, 0),
                point(Double.POSITIVE_INFINITY, 0),
                point(10, 5),
                point(0, Double.NEGATIVE_INFINITY),
                point(5, 10),
                nanFirstY,
                nanMiddleVertex);

        Rectangle expectedExtent = new Rectangle(0, Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY, Math.nextUp(20.0));
        List<Geometry> expectedSamples = ImmutableList.of(
                point(0, 0),
                point(Double.POSITIVE_INFINITY, 0),
                point(10, 5),
                point(0, Double.NEGATIVE_INFINITY),
                point(5, 10),
                nanMiddleVertex);
        Slice expectedValue = getSpatialPartitioning(expectedExtent, expectedSamples, 2);
        assertThat(aggregate(function, geometries, 2)).isEqualTo(expectedValue.toStringUtf8());
        assertThat(groupedAggregate(function, geometries, 2)).isEqualTo(expectedValue.toStringUtf8());

        List<Geometry> nanGeometries = ImmutableList.of(nanFirstX, nanFirstY);
        assertThat(aggregate(function, nanGeometries, 2)).isNull();
        assertThat(groupedAggregate(function, nanGeometries, 2)).isNull();
    }

    @Test
    public void testPositiveInfinityOnlyAxis()
    {
        QueryRunner runner = new StandaloneQueryRunner(testSessionBuilder().build());
        runner.installPlugin(new GeoPlugin());

        TestingAggregationFunction function = new TestingFunctionResolution(runner)
                .getAggregateFunction("spatial_partitioning", fromTypes(GEOMETRY, INTEGER));

        List<Point> infiniteX = ImmutableList.of(point(Double.POSITIVE_INFINITY, 0));
        Slice expectedInfiniteX = getSpatialPartitioning(new Rectangle(Double.MAX_VALUE, 0, Double.POSITIVE_INFINITY, Math.nextUp(0.0)), infiniteX, 2);
        assertThat(aggregate(function, infiniteX, 2)).isEqualTo(expectedInfiniteX.toStringUtf8());

        List<Point> infiniteY = ImmutableList.of(point(0, Double.POSITIVE_INFINITY));
        Slice expectedInfiniteY = getSpatialPartitioning(new Rectangle(0, Double.MAX_VALUE, Math.nextUp(0.0), Double.POSITIVE_INFINITY), infiniteY, 2);
        assertThat(aggregate(function, infiniteY, 2)).isEqualTo(expectedInfiniteY.toStringUtf8());
    }

    @Test
    public void testGroupedSamplesMemory()
    {
        TestingAggregationFunction function = new TestingFunctionResolution(new GeoPlugin())
                .getAggregateFunction("spatial_partitioning", fromTypes(GEOMETRY, INTEGER));
        AggregatorFactory aggregatorFactory = function.createAggregatorFactory(SINGLE, Ints.asList(0, 1), OptionalInt.empty());
        long rectangleSize = new Rectangle(0, 0, 0, 0).estimateMemorySize();

        // each group is charged its extent and each sample
        GroupedAggregator groupedAggregator = aggregatorFactory.createGroupedAggregator(new AggregationMetrics());
        long groupedEmptySize = groupedAggregator.getEstimatedSize();
        groupedAggregator.processPage(2, new int[] {0, 1}, geometryPage(ImmutableList.of(point(0, 0), point(5, 5)), 2));
        assertThat(groupedAggregator.getEstimatedSize()).isEqualTo(groupedEmptySize + 4 * rectangleSize);
        groupedAggregator.processPage(2, new int[] {0, 1, 0}, geometryPage(ImmutableList.of(point(1, 1), point(6, 6), point(2, 2)), 2));
        assertThat(groupedAggregator.getEstimatedSize()).isEqualTo(groupedEmptySize + 7 * rectangleSize);

        // the global state is charged one extent and three samples
        Aggregator aggregator = aggregatorFactory.createAggregator(new AggregationMetrics());
        long emptySize = aggregator.getEstimatedSize();
        aggregator.processPage(geometryPage(ImmutableList.of(point(0, 0), point(1, 1), point(2, 2)), 2));
        assertThat(aggregator.getEstimatedSize()).isEqualTo(emptySize + 4 * rectangleSize);
    }

    private String aggregate(TestingAggregationFunction function, List<? extends Geometry> geometries, int partitionCount)
    {
        AggregatorFactory aggregatorFactory = function.createAggregatorFactory(SINGLE, Ints.asList(0, 1), OptionalInt.empty());
        Aggregator aggregator = aggregatorFactory.createAggregator(new AggregationMetrics());
        aggregator.processPage(geometryPage(geometries, partitionCount));
        return (String) BlockAssertions.getOnlyValue(function.getFinalType(), getFinalBlock(function.getFinalType(), aggregator));
    }

    private String groupedAggregate(TestingAggregationFunction function, List<? extends Geometry> geometries, int partitionCount)
    {
        AggregatorFactory aggregatorFactory = function.createAggregatorFactory(SINGLE, Ints.asList(0, 1), OptionalInt.empty());
        GroupedAggregator groupedAggregator = aggregatorFactory.createGroupedAggregator(new AggregationMetrics());
        Page page = geometryPage(geometries, partitionCount);
        groupedAggregator.processPage(0, createGroupByIdBlock(0, page.getPositionCount()), page);
        return (String) getGroupValue(function.getFinalType(), groupedAggregator, 0);
    }

    private Page geometryPage(List<? extends Geometry> geometries, int partitionCount)
    {
        BlockBuilder blockBuilder = INTEGER.createFixedSizeBlockBuilder(1);
        INTEGER.writeInt(blockBuilder, partitionCount);
        Block partitionCountBlock = RunLengthEncodedBlock.create(blockBuilder.build(), geometries.size());
        return new Page(makeGeometryBlock(geometries), partitionCountBlock);
    }

    private List<Point> makeGeometries()
    {
        ImmutableList.Builder<Point> geometries = ImmutableList.builder();
        for (int i = 0; i < 10; i++) {
            for (int j = 0; j < 10; j++) {
                geometries.add(GEOMETRY_FACTORY.createPoint(new Coordinate(-10 + i, -10 + j)));
            }
        }

        for (int i = 0; i < 5; i++) {
            for (int j = 0; j < 5; j++) {
                geometries.add(GEOMETRY_FACTORY.createPoint(new Coordinate(-10 + 2 * i, 2 * j)));
            }
        }

        for (int i = 0; i < 4; i++) {
            for (int j = 0; j < 4; j++) {
                geometries.add(GEOMETRY_FACTORY.createPoint(new Coordinate(2.5 * i, -10 + 2.5 * j)));
            }
        }

        for (int i = 0; i < 3; i++) {
            for (int j = 0; j < 3; j++) {
                geometries.add(GEOMETRY_FACTORY.createPoint(new Coordinate(5 * i, 5 * j)));
            }
        }

        return geometries.build();
    }

    private Point point(double x, double y)
    {
        return GEOMETRY_FACTORY.createPoint(new Coordinate(x, y));
    }

    private LineString lineString(Coordinate... coordinates)
    {
        return GEOMETRY_FACTORY.createLineString(coordinates);
    }

    private Point pointWithSridAndZ(double x, double y, double z)
    {
        Point point = GEOMETRY_FACTORY.createPoint(new Coordinate(x, y, z));
        point.setSRID(4326);
        return point;
    }

    private Block makeGeometryBlock(List<? extends Geometry> geometries)
    {
        BlockBuilder builder = GEOMETRY.createBlockBuilder(null, geometries.size());
        for (Geometry geometry : geometries) {
            GEOMETRY.writeSlice(builder, serialize(geometry));
        }
        return builder.build();
    }

    private Slice getSpatialPartitioning(Rectangle extent, List<? extends Geometry> geometries, int partitionCount)
    {
        ImmutableList.Builder<Rectangle> rectangles = ImmutableList.builder();
        for (Geometry geometry : geometries) {
            Envelope envelope = geometry.getEnvelopeInternal();
            rectangles.add(new Rectangle(envelope.getMinX(), envelope.getMinY(), envelope.getMaxX(), envelope.getMaxY()));
        }

        return KdbTreeUtils.toJson(buildKdbTree(roundToInt(geometries.size() * 1.0 / partitionCount, CEILING), extent, rectangles.build()));
    }
}
