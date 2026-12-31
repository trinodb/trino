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

import io.trino.Session;
import io.trino.geospatial.KdbTree;
import io.trino.geospatial.KdbTreeUtils;
import io.trino.geospatial.Rectangle;
import io.trino.plugin.hive.HiveTableHandle;
import io.trino.plugin.hive.TestingHivePlugin;
import io.trino.sql.planner.Plan;
import io.trino.sql.planner.plan.SpatialJoinNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.query.QueryAssertions;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.SPATIAL_PARTITIONING_TABLE_NAME;
import static io.trino.geospatial.KdbTree.Node.newInternal;
import static io.trino.geospatial.KdbTree.Node.newLeaf;
import static io.trino.sql.planner.OptimizerConfig.JoinDistributionType.AUTOMATIC;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;

public class TestSpatialJoins
        extends AbstractTestQueryFramework
{
    private static final String SRID_MISMATCH_ERROR = ".*SRID mismatch: (4326 vs 3857|3857 vs 4326).*";

    // A set of polygons such that:
    // - a and c intersect;
    // - c covers b;
    private static final String POLYGONS_SQL = "VALUES " +
            "('POLYGON ((-0.5 -0.6, 1.5 0, 1 1, 0 1, -0.5 -0.6))', 'a', 1), " +
            "('POLYGON ((2 2, 3 2, 2.5 3, 2 2))', 'b', 2), " +
            "('POLYGON ((0.8 0.7, 0.8 4, 5 4, 4.5 0.8, 0.8 0.7))', 'c', 3), " +
            "('POLYGON ((7 7, 11 7, 11 11, 7 7))', 'd', 4), " +
            "('POLYGON EMPTY', 'empty', 5), " +
            "(null, 'null', 6)";

    // A set of points such that:
    // - a contains x
    // - b and c contain y
    // - d contains z
    private static final String POINTS_SQL = "VALUES " +
            "(-0.1, -0.1, 'x', 1), " +
            "(2.1, 2.1, 'y', 2), " +
            "(7.1, 7.2, 'z', 3), " +
            "(null, 1.2, 'null', 4)";

    private static final String MULTI_POINTS_SQL = "VALUES " +
            "(-0.1, -0.1, 5.1, 5.1, 'x', 1), " +
            "(7.1, 7.1, 2.1, 2.1, 'y', 2), " +
            "(7.1, 7.2, 8, 9, 'z', 3), " +
            "(null, 1.2, 4, null, 'null', 4)";

    private static final String NAN_ENVELOPE_LINES_SQL = "VALUES " +
            "('LINESTRING (NaN 0, 12 0, 18 1)', 'nan_first_x'), " +
            "('LINESTRING (0 NaN, 12 0, 18 1)', 'nan_first_y'), " +
            "('LINESTRING (15 -1, 15 1)', 'crossing'), " +
            "('LINESTRING (5 -1, 5 1)', 'apart')";

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        Session session = testSessionBuilder()
                .setSource(TestSpatialJoins.class.getSimpleName())
                .setCatalog("hive")
                .setSchema("default")
                .build();
        QueryRunner queryRunner = DistributedQueryRunner.builder(session).build();
        queryRunner.installPlugin(new GeoPlugin());

        queryRunner.installPlugin(new TestingHivePlugin(queryRunner.getCoordinator().getBaseDataDir().resolve("hive_data")));
        queryRunner.createCatalog("hive", "hive");
        queryRunner.execute("CREATE SCHEMA hive.default");

        return queryRunner;
    }

    @Test
    public void testBroadcastSpatialJoinContains()
    {
        testSpatialJoinContains(getSession());
    }

    @Test
    public void testDistributedSpatialJoinContains()
    {
        assertUpdate(format("CREATE TABLE contains_partitioning AS " +
                "SELECT spatial_partitioning(ST_GeometryFromText(wkt)) as v " +
                "FROM (%s) as a (wkt, name, id)", POLYGONS_SQL), 1);

        Session session = Session.builder(getSession())
                .setSystemProperty(SPATIAL_PARTITIONING_TABLE_NAME, "contains_partitioning")
                .build();
        testSpatialJoinContains(session);
    }

    @Test
    public void testSpatialJoinWithLargerRightSide()
    {
        assertUpdate("CREATE TABLE larger_right_points AS SELECT * FROM (" + POINTS_SQL + ") AS t (latitude, longitude, name, id)", 4);
        assertUpdate("CREATE TABLE larger_right_polygons AS SELECT * FROM (" + POLYGONS_SQL + ") AS t (wkt, name, id)", 6);

        Session session = Session.builder(getSession())
                .setSystemProperty(JOIN_DISTRIBUTION_TYPE, AUTOMATIC.name())
                .build();

        assertQuery(
                session,
                "SELECT b.name, a.name " +
                        "FROM larger_right_points a, larger_right_polygons b " +
                        "WHERE ST_Contains(ST_GeometryFromText(wkt), ST_Point(longitude, latitude))",
                "VALUES ('a', 'x'), ('b', 'y'), ('c', 'y'), ('d', 'z')",
                plan -> assertBuildSideTable(plan, "larger_right_points"));

        assertQuery(
                session,
                "SELECT a.name, b.id, a.id, b.name " +
                        "FROM larger_right_points a JOIN larger_right_polygons b " +
                        "ON ST_Within(ST_Point(longitude, latitude), ST_GeometryFromText(wkt))",
                "VALUES ('x', 1, 1, 'a'), ('y', 2, 2, 'b'), ('y', 3, 2, 'c'), ('z', 4, 3, 'd')",
                plan -> assertBuildSideTable(plan, "larger_right_points"));

        assertUpdate("DROP TABLE larger_right_points");
        assertUpdate("DROP TABLE larger_right_polygons");
    }

    private static void assertBuildSideTable(Plan plan, String tableName)
    {
        SpatialJoinNode join = (SpatialJoinNode) searchFrom(plan.getRoot())
                .where(SpatialJoinNode.class::isInstance)
                .findOnlyElement();
        List<String> buildTables = searchFrom(join.getRight())
                .where(TableScanNode.class::isInstance)
                .findAll().stream()
                .map(node -> ((HiveTableHandle) ((TableScanNode) node).getTable().connectorHandle()).getTableName())
                .collect(toImmutableList());
        assertThat(buildTables).containsExactly(tableName);
    }

    private static void assertSpatialJoin(Plan plan)
    {
        assertThat(searchFrom(plan.getRoot()).where(SpatialJoinNode.class::isInstance).matches()).isTrue();
    }

    private static void assertPartitionedSpatialJoin(Plan plan)
    {
        SpatialJoinNode join = (SpatialJoinNode) searchFrom(plan.getRoot())
                .where(SpatialJoinNode.class::isInstance)
                .findOnlyElement();
        assertThat(join.getKdbTree()).isPresent();
    }

    private void testSpatialJoinContains(Session session)
    {
        // Test ST_Contains(build, probe)
        assertQuery(
                session,
                "SELECT b.name, a.name " +
                        "FROM (" + POINTS_SQL + ") AS a (latitude, longitude, name, id), (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                        "WHERE ST_Contains(ST_GeometryFromText(wkt), ST_Point(longitude, latitude))",
                "VALUES ('a', 'x'), ('b', 'y'), ('c', 'y'), ('d', 'z')");

        assertQuery(
                session,
                "SELECT b.name, a.name " +
                        "FROM (" + POINTS_SQL + ") AS a (latitude, longitude, name, id) JOIN (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                        "ON ST_Contains(ST_GeometryFromText(wkt), ST_Point(longitude, latitude))",
                "VALUES ('a', 'x'), ('b', 'y'), ('c', 'y'), ('d', 'z')");

        assertQuery(
                session,
                "SELECT b.name, a.name " +
                        "FROM (" + POLYGONS_SQL + ") AS a (wkt, name, id), (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                        "WHERE ST_Contains(ST_GeometryFromText(b.wkt), ST_GeometryFromText(a.wkt))",
                "VALUES ('a', 'a'), ('b', 'b'), ('c', 'c'), ('d', 'd'), ('c', 'b')");

        assertQuery(
                session,
                "SELECT b.name, a.name " +
                        "FROM (" + POLYGONS_SQL + ") AS a (wkt, name, id) JOIN (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                        "ON ST_Contains(ST_GeometryFromText(b.wkt), ST_GeometryFromText(a.wkt))",
                "VALUES ('a', 'a'), ('b', 'b'), ('c', 'c'), ('d', 'd'), ('c', 'b')");

        // Test ST_Contains(probe, build)
        assertQuery(
                session,
                "SELECT b.name, a.name " +
                        "FROM (" + POLYGONS_SQL + ") AS b (wkt, name, id), (" + POINTS_SQL + ") AS a (latitude, longitude, name, id) " +
                        "WHERE ST_Contains(ST_GeometryFromText(wkt), ST_Point(longitude, latitude))",
                "VALUES ('a', 'x'), ('b', 'y'), ('c', 'y'), ('d', 'z')");

        assertQuery(
                session,
                "SELECT b.name, a.name " +
                        "FROM (" + POLYGONS_SQL + ") AS a (wkt, name, id), (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                        "WHERE ST_Contains(ST_GeometryFromText(a.wkt), ST_GeometryFromText(b.wkt))",
                "VALUES ('a', 'a'), ('b', 'b'), ('c', 'c'), ('d', 'd'), ('b', 'c')");
    }

    @Test
    public void testBroadcastSpatialJoinContainsWithExtraConditions()
    {
        assertQuery(
                "SELECT b.name, a.name " +
                        "FROM (" + POLYGONS_SQL + ") AS a (wkt, name, id), (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                        "WHERE ST_Contains(ST_GeometryFromText(b.wkt), ST_GeometryFromText(a.wkt)) AND a.name != b.name",
                "VALUES ('c', 'b')");

        assertQuery(
                "SELECT b.name, a.name " +
                        "FROM (" + POLYGONS_SQL + ") AS a (wkt, name, id) JOIN (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                        "ON ST_Contains(ST_GeometryFromText(b.wkt), ST_GeometryFromText(a.wkt)) AND a.name != b.name",
                "VALUES ('c', 'b')");
    }

    @Test
    public void testBroadcastSpatialJoinContainsWithStatefulExtraCondition()
    {
        // Generate multi-page probe input: 10K points in polygon 'a' and 10K points in polygon 'b'
        String pointsX = generatePointsSql(0, 0, 1, 1, 10_000, "x");
        String pointsY = generatePointsSql(2, 2, 2.5, 2.5, 10_000, "y");

        // Run spatial join with additional stateful filter
        assertQuery(
                "SELECT b.name, a.name " +
                        "FROM (" + pointsX + " UNION ALL " + pointsY + ") AS a (latitude, longitude, name, id), (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                        "WHERE ST_Contains(ST_GeometryFromText(wkt), ST_Point(longitude, latitude)) AND stateful_sleeping_sum(0.001, 100, a.id, b.id) <= 3",
                "VALUES ('a', 'x1'), ('a', 'x2'), ('b', 'y1')");
    }

    @Test
    public void testBroadcastSpatialJoinReadsBuildGeometry()
    {
        String polygons = "SELECT ST_GeometryFromText(wkt) AS geometry, name FROM (" + POLYGONS_SQL + ") AS t (wkt, name, id)";

        assertQuery(
                "SELECT b.name, a.name, ST_XMax(b.geometry) " +
                        "FROM (" + POINTS_SQL + ") AS a (latitude, longitude, name, id), (" + polygons + ") AS b " +
                        "WHERE ST_Contains(b.geometry, ST_Point(longitude, latitude))",
                "VALUES ('a', 'x', 1.5), ('b', 'y', 3.0), ('c', 'y', 5.0), ('d', 'z', 11.0)");

        assertQuery(
                "SELECT b.name, a.name " +
                        "FROM (" + POINTS_SQL + ") AS a (latitude, longitude, name, id), (" + polygons + ") AS b " +
                        "WHERE ST_Contains(b.geometry, ST_Point(longitude, latitude)) AND ST_Area(b.geometry) < a.id",
                "VALUES ('b', 'y')");
    }

    private static String generatePointsSql(double minX, double minY, double maxX, double maxY, int pointCount, String prefix)
    {
        return format(
                "SELECT %s + n * %f, %s + n * %f, '%s' || CAST (n AS VARCHAR), n " +
                        "FROM (SELECT sequence(1, %s) as numbers) " +
                        "CROSS JOIN UNNEST (numbers) AS t(n)",
                minX,
                (maxX - minX) / pointCount,
                minY,
                (maxY - minY) / pointCount,
                prefix,
                pointCount);
    }

    @Test
    public void testBroadcastSpatialJoinContainsWithEmptyBuildSide()
    {
        assertQueryReturnsEmptyResult("SELECT b.name, a.name " +
                "FROM (" + POLYGONS_SQL + ") AS a (wkt, name, id), (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                "WHERE b.name = 'invalid' AND ST_Contains(ST_GeometryFromText(b.wkt), ST_GeometryFromText(a.wkt))");
    }

    @Test
    public void testBroadcastSpatialJoinContainsWithEmptyProbeSide()
    {
        assertQueryReturnsEmptyResult("SELECT b.name, a.name " +
                "FROM (" + POLYGONS_SQL + ") AS a (wkt, name, id), (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                "WHERE a.name = 'invalid' AND ST_Contains(ST_GeometryFromText(b.wkt), ST_GeometryFromText(a.wkt))");
    }

    @Test
    public void testBroadcastSpatialJoinIntersects()
    {
        testSpatialJoinIntersects(getSession());
    }

    @Test
    public void tesDistributedSpatialJoinIntersects()
    {
        assertUpdate(format("CREATE TABLE intersects_partitioning AS " +
                "SELECT spatial_partitioning(ST_GeometryFromText(wkt)) as v " +
                "FROM (%s) as a (wkt, name, id)", POLYGONS_SQL), 1);

        Session session = Session.builder(getSession())
                .setSystemProperty(SPATIAL_PARTITIONING_TABLE_NAME, "intersects_partitioning")
                .build();
        testSpatialJoinIntersects(session);
    }

    private void testSpatialJoinIntersects(Session session)
    {
        // Test ST_Intersects(build, probe)
        assertQuery(
                session,
                "SELECT a.name, b.name " +
                        "FROM (" + POLYGONS_SQL + ") AS a (wkt, name, id), (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                        "WHERE ST_Intersects(ST_GeometryFromText(b.wkt), ST_GeometryFromText(a.wkt))",
                "SELECT * FROM VALUES ('a', 'a'), ('b', 'b'), ('c', 'c'), ('d', 'd'), " +
                        "('a', 'c'), ('c', 'a'), ('c', 'b'), ('b', 'c')");

        assertQuery(
                session,
                "SELECT a.name, b.name " +
                        "FROM (" + POLYGONS_SQL + ") AS a (wkt, name, id) JOIN (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                        "ON ST_Intersects(ST_GeometryFromText(b.wkt), ST_GeometryFromText(a.wkt))",
                "SELECT * FROM VALUES ('a', 'a'), ('b', 'b'), ('c', 'c'), ('d', 'd'), " +
                        "('a', 'c'), ('c', 'a'), ('c', 'b'), ('b', 'c')");

        // Test ST_Intersects(probe, build)
        assertQuery(
                session,
                "SELECT a.name, b.name " +
                        "FROM (" + POLYGONS_SQL + ") AS a (wkt, name, id), (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                        "WHERE ST_Intersects(ST_GeometryFromText(a.wkt), ST_GeometryFromText(b.wkt))",
                "SELECT * FROM VALUES ('a', 'a'), ('b', 'b'), ('c', 'c'), ('d', 'd'), " +
                        "('a', 'c'), ('c', 'a'), ('c', 'b'), ('b', 'c')");
    }

    @Test
    public void testBroadcastSpatialJoinIntersectsWithExtraConditions()
    {
        assertQuery(
                "SELECT a.name, b.name " +
                        "FROM (" + POLYGONS_SQL + ") AS a (wkt, name, id), (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                        "WHERE ST_Intersects(ST_GeometryFromText(b.wkt), ST_GeometryFromText(a.wkt)) " +
                        "   AND a.name != b.name",
                "VALUES ('a', 'c'), ('c', 'a'), ('c', 'b'), ('b', 'c')");

        assertQuery(
                "SELECT a.name, b.name " +
                        "FROM (" + POLYGONS_SQL + ") AS a (wkt, name, id) JOIN (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                        "ON ST_Intersects(ST_GeometryFromText(b.wkt), ST_GeometryFromText(a.wkt)) " +
                        "   AND a.name != b.name",
                "VALUES ('a', 'c'), ('c', 'a'), ('c', 'b'), ('b', 'c')");

        assertQuery(
                "SELECT a.name, b.name " +
                        "FROM (" + POLYGONS_SQL + ") AS a (wkt, name, id), (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                        "WHERE ST_Intersects(ST_GeometryFromText(b.wkt), ST_GeometryFromText(a.wkt)) " +
                        "   AND a.name < b.name",
                "VALUES ('a', 'c'), ('b', 'c')");
    }

    @Test
    public void testDistributedDistanceQueryOnPartitionBoundary()
    {
        Rectangle left = new Rectangle(0, -10, 10, 10);
        Rectangle right = new Rectangle(10, -10, 20, 10);
        KdbTree kdbTree = new KdbTree(newInternal(left.merge(right), newLeaf(left, 0), newLeaf(right, 1)));
        assertUpdate("CREATE TABLE boundary_partitioning AS SELECT CAST('%s' AS varchar) AS v".formatted(KdbTreeUtils.toJson(kdbTree).toStringUtf8()), 1);

        Session session = Session.builder(getSession())
                .setSystemProperty(SPATIAL_PARTITIONING_TABLE_NAME, "boundary_partitioning")
                .build();

        // geometries touching the boundary between the partitions
        String geometries = "VALUES ('POINT (10 0)', 'point'), ('LINESTRING (9 0, 11 0)', 'across'), ('LINESTRING (10 -1, 10 1)', 'along')";
        assertQuery(
                session,
                "SELECT a.name, b.name FROM (" + geometries + ") AS a (wkt, name), (" + geometries + ") AS b (wkt, name) " +
                        "WHERE ST_Distance(ST_GeometryFromText(a.wkt), ST_GeometryFromText(b.wkt)) <= 0e0",
                "VALUES ('point', 'point'), ('point', 'across'), ('point', 'along'), " +
                        "('across', 'point'), ('across', 'across'), ('across', 'along'), " +
                        "('along', 'point'), ('along', 'across'), ('along', 'along')",
                TestSpatialJoins::assertPartitionedSpatialJoin);

        // point with an infinite ordinate on the boundary between the partitions
        assertQuery(
                session,
                "SELECT a.name, b.name FROM (VALUES ('POINT (10 Infinity)', 'above'), ('POINT (10 -Infinity)', 'below'), ('POINT (5 0)', 'left'), ('POINT (15 0)', 'right'), ('POINT (10 0)', 'middle')) AS a (wkt, name), " +
                        "(VALUES ('POINT (8 0)', 'build_left'), ('POINT (12 0)', 'build_right')) AS b (wkt, name) " +
                        "WHERE ST_Distance(ST_GeometryFromText(a.wkt), ST_GeometryFromText(b.wkt)) <= infinity()",
                "VALUES ('above', 'build_left'), ('above', 'build_right'), ('below', 'build_left'), ('below', 'build_right'), ('left', 'build_left'), ('left', 'build_right'), " +
                        "('right', 'build_left'), ('right', 'build_right'), ('middle', 'build_left'), ('middle', 'build_right')",
                TestSpatialJoins::assertPartitionedSpatialJoin);

        // probe points within the rounding margin of the split
        assertQuery(
                session,
                "SELECT a.name, b.name FROM (VALUES (ST_Point(9.999999999995e0, 0), 'left'), (ST_Point(10.000000000005e0, 0), 'right')) AS a (geometry, name), " +
                        "(VALUES (ST_Point(9.5e0, 0), 'build_left'), (ST_Point(10.5e0, 0), 'build_right')) AS b (geometry, name) " +
                        "WHERE ST_Distance(a.geometry, b.geometry) <= 1e0",
                "VALUES ('left', 'build_left'), ('left', 'build_right'), ('right', 'build_left'), ('right', 'build_right')",
                TestSpatialJoins::assertPartitionedSpatialJoin);

        assertUpdate("DROP TABLE boundary_partitioning");
    }

    @Test
    public void testDistanceQueryWithPlanarAndSphericalDistance()
    {
        // The spherical distance comes first and compares columns, and stays a filter of the join on the planar distance
        String left = "(SELECT to_spherical_geography(ST_Point(longitude, 0)) AS location, x, name " +
                "FROM (VALUES (0e0, 0e0, 'a_0'), (1e0, 0.25e0, 'a_1'), (2e0, 0.25e0, 'a_2')) AS t (longitude, x, name))";
        String right = "(SELECT to_spherical_geography(ST_Point(longitude, 0)) AS location, x, name " +
                "FROM (VALUES (0.001e0, 0e0, 'b_0'), (1.001e0, 0.5e0, 'b_1'), (0.001e0, 5e0, 'b_apart')) AS t (longitude, x, name))";
        assertQuery(
                "SELECT a.name, b.name FROM " + left + " a, " + right + " b " +
                        "WHERE ST_Distance(a.location, b.location) <= 1000 AND ST_Distance(ST_Point(a.x, 0), ST_Point(b.x, 0)) <= 1",
                "VALUES ('a_0', 'b_0'), ('a_1', 'b_1')",
                TestSpatialJoins::assertSpatialJoin);
        assertQuery(
                "SELECT a.name, b.name FROM " + left + " a LEFT JOIN " + right + " b " +
                        "ON ST_Distance(a.location, b.location) <= 1000 AND ST_Distance(ST_Point(a.x, 0), ST_Point(b.x, 0)) <= 1",
                "VALUES ('a_0', 'b_0'), ('a_1', 'b_1'), ('a_2', NULL)",
                TestSpatialJoins::assertSpatialJoin);
    }

    @Test
    public void testDistributedDistanceQueryRoundingWithLargeProbeOrdinates()
    {
        // The split lies between the line and the envelope of the point expanded by the radius
        Rectangle below = new Rectangle(-1000, -10, 1000, -1.00000000000095e-9);
        Rectangle above = new Rectangle(-1000, -1.00000000000095e-9, 1000, 10);
        KdbTree kdbTree = new KdbTree(newInternal(below.merge(above), newLeaf(below, 0), newLeaf(above, 1)));
        assertUpdate("CREATE TABLE rounding_partitioning AS SELECT CAST('%s' AS varchar) AS v".formatted(KdbTreeUtils.toJson(kdbTree).toStringUtf8()), 1);

        Session session = Session.builder(getSession())
                .setSystemProperty(SPATIAL_PARTITIONING_TABLE_NAME, "rounding_partitioning")
                .build();

        String line = "ST_LineString(ARRAY[ST_Point(-380.2613451072594e0, -8.33290765081936e-5), ST_Point(2.899014361901209e-14, -1.0000000000010001e-9)])";
        assertQuery("SELECT ST_Distance(" + line + ", ST_Point(0, 0)) <= 1e-9", "VALUES true");
        // The apart rows keep each side from being a single row, which turns the join into a projection
        assertQuery(
                session,
                "SELECT a.name, b.name FROM (VALUES (" + line + ", 'line'), (ST_Point(0, 5), 'apart')) AS a (geometry, name), " +
                        "(VALUES (ST_Point(0, 0), 'point'), (ST_Point(500, 5), 'apart')) AS b (geometry, name) " +
                        "WHERE ST_Distance(a.geometry, b.geometry) <= 1e-9",
                "VALUES ('line', 'point')",
                TestSpatialJoins::assertPartitionedSpatialJoin);

        assertUpdate("DROP TABLE rounding_partitioning");
    }

    @Test
    public void testBroadcastDistanceQuery()
    {
        testDistanceQuery(getSession());
    }

    @Test
    public void testDistributedDistanceQuery()
    {
        assertUpdate("CREATE TABLE distance_partitioning AS SELECT spatial_partitioning(ST_Point(x, y)) as v " +
                "FROM (VALUES (0, 0, '0_0'), (1, 0, '1_0'), (3, 0, '3_0'), (10, 0, '10_0')) as a (x, y, name)", 1);

        Session session = Session.builder(getSession())
                .setSystemProperty(SPATIAL_PARTITIONING_TABLE_NAME, "distance_partitioning")
                .build();
        testDistanceQuery(session);
    }

    @Test
    public void testDistributedSpatialJoinOutsideKdbTreeExtent()
    {
        assertUpdate("CREATE TABLE outside_extent_partitioning AS SELECT spatial_partitioning(ST_Point(x, y)) AS v " +
                "FROM (VALUES (0, 0), (1, 0), (3, 0), (10, 0)) AS t (x, y)", 1);

        Session session = Session.builder(getSession())
                .setSystemProperty(SPATIAL_PARTITIONING_TABLE_NAME, "outside_extent_partitioning")
                .build();

        assertQuery(
                Session.builder(session)
                        .setSystemProperty(JOIN_DISTRIBUTION_TYPE, AUTOMATIC.name())
                        .build(),
                "SELECT a.name, b.name " +
                        "FROM (VALUES (0, 1, 1.5e0, '0_1'), (3, 1, 0.5e0, '3_1'), (20, -5, 1.5e0, '20_-5')) AS a (x, y, r, name), " +
                        "(VALUES (0, 0, '0_0'), (1, 0, '1_0'), (3, 0, '3_0'), (20, -6, '20_-6')) AS b (x, y, name) " +
                        "WHERE ST_Distance(ST_Point(a.x, a.y), ST_Point(b.x, b.y)) <= a.r",
                "VALUES ('0_1', '0_0'), ('0_1', '1_0'), ('20_-5', '20_-6')",
                TestSpatialJoins::assertPartitionedSpatialJoin);

        assertQuery(
                session,
                "SELECT a.name, b.name " +
                        "FROM (VALUES " +
                        "('POLYGON ((0 1, 2 1, 2 3, 0 3, 0 1))', 'a_above'), " +
                        "('POLYGON ((-1 -1, 1 -1, 1 1, -1 1, -1 -1))', 'a_origin'), " +
                        "('POLYGON ((20 -5, 22 -5, 22 -3, 20 -3, 20 -5))', 'a_right')) AS a (wkt, name), " +
                        "(VALUES " +
                        "('POLYGON ((1 2, 3 2, 3 4, 1 4, 1 2))', 'b_above'), " +
                        "('POLYGON ((0.5 -2, 5 -2, 5 2, 0.5 2, 0.5 -2))', 'b_wide'), " +
                        "('POLYGON ((21 -4, 23 -4, 23 -2, 21 -2, 21 -4))', 'b_right')) AS b (wkt, name) " +
                        "WHERE ST_Intersects(ST_GeometryFromText(a.wkt), ST_GeometryFromText(b.wkt))",
                "VALUES ('a_above', 'b_above'), ('a_above', 'b_wide'), ('a_origin', 'b_wide'), ('a_right', 'b_right')",
                TestSpatialJoins::assertPartitionedSpatialJoin);

        assertUpdate("DROP TABLE outside_extent_partitioning");
    }

    private void testDistanceQuery(Session session)
    {
        // ST_Distance(probe, build)
        assertQuery(
                session,
                "SELECT a.name, b.name " +
                        "FROM (VALUES (0, 0, '0_0'), (1, 0, '1_0'), (3, 0, '3_0'), (10, 0, '10_0')) as a (x, y, name), " +
                        "(VALUES (0, 1, '0_1'), (1, 1, '1_1'), (3, 1, '3_1'), (10, 1, '10_1')) as b (x, y, name) " +
                        "WHERE ST_Distance(ST_Point(a.x, a.y), ST_Point(b.x, b.y)) <= 1.5",
                "VALUES ('0_0', '0_1'), ('0_0', '1_1'), ('1_0', '0_1'), ('1_0', '1_1'), ('3_0', '3_1'), ('10_0', '10_1')");

        // ST_Distance(build, probe)
        assertQuery(
                session,
                "SELECT a.name, b.name " +
                        "FROM (VALUES (0, 0, '0_0'), (1, 0, '1_0'), (3, 0, '3_0'), (10, 0, '10_0')) as a (x, y, name), " +
                        "(VALUES (0, 1, '0_1'), (1, 1, '1_1'), (3, 1, '3_1'), (10, 1, '10_1')) as b (x, y, name) " +
                        "WHERE ST_Distance(ST_Point(b.x, b.y), ST_Point(a.x, a.y)) <= 1.5",
                "VALUES ('0_0', '0_1'), ('0_0', '1_1'), ('1_0', '0_1'), ('1_0', '1_1'), ('3_0', '3_1'), ('10_0', '10_1')");

        // ST_Distance(probe, build), excluding pairs exactly the radius apart
        assertQuery(
                session,
                "SELECT a.name, b.name " +
                        "FROM (VALUES (0, 0, '0_0'), (3, 0, '3_0')) as a (x, y, name), (VALUES (0, 1, '0_1'), (3, 0.5e0, '3_0.5')) as b (x, y, name) " +
                        "WHERE ST_Distance(ST_Point(a.x, a.y), ST_Point(b.x, b.y)) < 1",
                "VALUES ('3_0', '3_0.5')");

        // ST_Distance(build, probe), excluding pairs exactly the radius apart
        assertQuery(
                session,
                "SELECT a.name, b.name " +
                        "FROM (VALUES (0, 0, '0_0'), (3, 0, '3_0')) as a (x, y, name), (VALUES (0, 1, '0_1'), (3, 0.5e0, '3_0.5')) as b (x, y, name) " +
                        "WHERE ST_Distance(ST_Point(b.x, b.y), ST_Point(a.x, a.y)) < 1",
                "VALUES ('3_0', '3_0.5')");

        // The distance between these geometries rounds to either side of the radius, depending on the argument order
        String longLines = "ST_GeometryFromText('MULTILINESTRING ((18 -7e-5, 9.99998e-10 -1.000000000005e-9), (-22 -9e-5, 2e-15 -1.000000000005e-9))')";
        String shortLines = "ST_GeometryFromText('MULTILINESTRING ((0 0, 0 1e-9), (1e-9 0, 1e-9 1e-9))')";
        assertQuery(
                "SELECT ST_Distance(" + longLines + ", " + shortLines + ") <= 1e-9, ST_Distance(" + shortLines + ", " + longLines + ") <= 1e-9",
                "VALUES (false, true)");
        String roundingGeometries = "(VALUES (" + longLines + ", 'long'), (" + shortLines + ", 'short'))";
        assertQuery(
                session,
                "SELECT a.name, b.name FROM " + roundingGeometries + " AS a (geometry, name), " + roundingGeometries + " AS b (geometry, name) " +
                        "WHERE ST_Distance(a.geometry, b.geometry) <= 1e-9",
                "VALUES ('long', 'long'), ('short', 'short'), ('short', 'long')");
        assertQuery(
                session,
                "SELECT a.name, b.name FROM " + roundingGeometries + " AS a (geometry, name), " + roundingGeometries + " AS b (geometry, name) " +
                        "WHERE ST_Distance(b.geometry, a.geometry) <= 1e-9",
                "VALUES ('long', 'long'), ('short', 'short'), ('long', 'short')");

        // The infinite vertex leaves the ordinates far larger than the radius out of the bounds of the line
        String line = "ST_GeometryFromText('LINESTRING (-Infinity -Infinity, -380.2613451072594 -8.33290765081936e-5, 2.899014361901209e-14 -1.000000000004e-9)')";
        assertQuery(
                "SELECT ST_Distance(" + line + ", ST_Point(0, 0)) <= 1e-9, ST_Distance(ST_Point(0, 0), " + line + ") <= 1e-9",
                "VALUES (true, true)");
        String lines = "(VALUES (" + line + ", 'line'), (ST_Point(0, 5), 'apart'))";
        String points = "(VALUES (ST_Point(0, 0), 'point'), (ST_Point(500, 5), 'apart'))";
        assertQuery(
                session,
                "SELECT a.name, b.name FROM " + lines + " AS a (geometry, name), " + points + " AS b (geometry, name) " +
                        "WHERE ST_Distance(a.geometry, b.geometry) <= 1e-9",
                "VALUES ('line', 'point')");
        assertQuery(
                session,
                "SELECT a.name, b.name FROM " + points + " AS a (geometry, name), " + lines + " AS b (geometry, name) " +
                        "WHERE ST_Distance(a.geometry, b.geometry) <= 1e-9",
                "VALUES ('point', 'line')");

        // radius expression
        assertQuery(
                session,
                "SELECT a.name, b.name FROM (VALUES (0, 0, '0_0'), (1, 0, '1_0'), (3, 0, '3_0'), (10, 0, '10_0')) as a (x, y, name), " +
                        "(VALUES (0, 1, '0_1'), (1, 1, '1_1'), (3, 1, '3_1'), (10, 1, '10_1')) as b (x, y, name) " +
                        "WHERE ST_Distance(ST_Point(a.x, a.y), ST_Point(b.x, b.y)) <= sqrt(b.x * b.x + b.y * b.y)",
                "VALUES ('0_0', '0_1'), ('0_0', '1_1'), ('0_0', '3_1'), ('0_0', '10_1'), ('1_0', '1_1'), ('1_0', '3_1'), ('1_0', '10_1'), ('3_0', '3_1'), ('3_0', '10_1'), ('10_0', '10_1')");

        // null radius
        assertQuery(
                session,
                "SELECT a.name, b.name FROM (VALUES (0, 0, '0_0'), (1, 0, '1_0'), (3, 0, '3_0')) as a (x, y, name), " +
                        "(VALUES (0, 0, '0_0', CAST(NULL AS DOUBLE)), (1, 0, '1_0', 0.5e0), (3, 0, '3_0', 0e0)) as b (x, y, name, r) " +
                        "WHERE ST_Distance(ST_Point(a.x, a.y), ST_Point(b.x, b.y)) <= b.r",
                "VALUES ('1_0', '1_0'), ('3_0', '3_0')");

        // NaN, negative and infinite radius
        assertQuery(
                session,
                "SELECT a.name, b.name FROM (VALUES (0, 0, '0_0'), (1, 0, '1_0'), (3, 0, '3_0')) as a (x, y, name), " +
                        "(VALUES (0, 0, '0_0', nan()), (1, 0, '1_0', -1e0), (3, 0, '3_0', infinity())) as b (x, y, name, r) " +
                        "WHERE ST_Distance(ST_Point(a.x, a.y), ST_Point(b.x, b.y)) <= b.r",
                "VALUES ('0_0', '3_0'), ('1_0', '3_0'), ('3_0', '3_0')");

        // constant negative and infinite radius
        assertQueryReturnsEmptyResult(
                session,
                "SELECT a.name, b.name FROM (VALUES (0, 0, '0_0'), (1, 0, '1_0')) as a (x, y, name), (VALUES (0, 0, '0_0'), (1, 0, '1_0')) as b (x, y, name) " +
                        "WHERE ST_Distance(ST_Point(a.x, a.y), ST_Point(b.x, b.y)) <= -1e0");
        assertQuery(
                session,
                "SELECT a.name, b.name FROM (VALUES (0, 0, '0_0'), (1, 0, '1_0')) as a (x, y, name), (VALUES (0, 0, '0_0'), (1, 0, '1_0')) as b (x, y, name) " +
                        "WHERE ST_Distance(ST_Point(a.x, a.y), ST_Point(b.x, b.y)) <= infinity()",
                "VALUES ('0_0', '0_0'), ('0_0', '1_0'), ('1_0', '0_0'), ('1_0', '1_0')");

        // distance between points equal to the radius after rounding
        assertQuery(
                session,
                "SELECT a.name, b.name FROM (VALUES (0.3e0, '0.3'), (1.3e0, '1.3')) as a (x, name), " +
                        "(VALUES (0.3e0, '0.3'), (1.3e0, '1.3')) as b (x, name) " +
                        "WHERE ST_Distance(ST_Point(a.x, 0), ST_Point(b.x, 0)) <= 1e0",
                "VALUES ('0.3', '0.3'), ('0.3', '1.3'), ('1.3', '0.3'), ('1.3', '1.3')");

        // distance between a polygon and a point equal to the radius after rounding
        assertQuery(
                session,
                "SELECT a.name, b.name FROM (VALUES ('POLYGON ((1.3 0, 2.3 0, 2.3 1, 1.3 1, 1.3 0))', 'polygon'), ('POINT (0.3 0)', 'point')) as a (wkt, name), " +
                        "(VALUES ('POLYGON ((1.3 0, 2.3 0, 2.3 1, 1.3 1, 1.3 0))', 'polygon'), ('POINT (0.3 0)', 'point')) as b (wkt, name) " +
                        "WHERE ST_Distance(ST_GeometryFromText(a.wkt), ST_GeometryFromText(b.wkt)) <= 1e0",
                "VALUES ('polygon', 'polygon'), ('polygon', 'point'), ('point', 'polygon'), ('point', 'point')");
    }

    @Test
    public void testBroadcastSpatialJoinSridMismatch()
    {
        testSpatialJoinSridMismatch(getSession());
    }

    @Test
    public void testDistributedSpatialJoinSridMismatch()
    {
        assertUpdate(
                "CREATE TABLE srid_mismatch_partitioning AS " +
                        "SELECT spatial_partitioning(g) AS v " +
                        "FROM (VALUES " +
                        "(ST_SetSRID(ST_GeometryFromText('POLYGON ((0 0, 0 2, 2 2, 2 0, 0 0))'), 4326)), " +
                        "(ST_SetSRID(ST_Point(1, 1), 4326))) AS a (g)",
                1);

        Session session = Session.builder(getSession())
                .setSystemProperty(SPATIAL_PARTITIONING_TABLE_NAME, "srid_mismatch_partitioning")
                .build();
        testSpatialJoinSridMismatch(session);
    }

    private void testSpatialJoinSridMismatch(Session session)
    {
        assertQueryFails(
                session,
                "SELECT a.g, b.g " +
                        "FROM (VALUES (ST_SetSRID(ST_GeometryFromText('POLYGON ((0 0, 0 2, 2 2, 2 0, 0 0))'), 4326))) AS a (g) " +
                        "JOIN (VALUES (ST_SetSRID(ST_Point(1, 1), 3857))) AS b (g) " +
                        "ON ST_Contains(a.g, b.g)",
                SRID_MISMATCH_ERROR);

        assertQueryFails(
                session,
                "SELECT a.g, b.g " +
                        "FROM (VALUES (ST_SetSRID(ST_GeometryFromText('POLYGON ((0 0, 0 2, 2 2, 2 0, 0 0))'), 4326))) AS a (g) " +
                        "JOIN (VALUES (ST_SetSRID(ST_Point(1, 1), 3857))) AS b (g) " +
                        "ON ST_Within(b.g, a.g)",
                SRID_MISMATCH_ERROR);

        assertQueryFails(
                session,
                "SELECT a.g, b.g " +
                        "FROM (VALUES (ST_SetSRID(ST_GeometryFromText('POLYGON ((0 0, 0 2, 2 2, 2 0, 0 0))'), 4326))) AS a (g) " +
                        "JOIN (VALUES (ST_SetSRID(ST_Point(1, 1), 3857))) AS b (g) " +
                        "ON ST_Intersects(a.g, b.g)",
                SRID_MISMATCH_ERROR);

        assertQueryFails(
                session,
                "SELECT a.g, b.g " +
                        "FROM (VALUES (ST_SetSRID(ST_Point(0, 0), 4326))) AS a (g) " +
                        "JOIN (VALUES (ST_SetSRID(ST_Point(0, 1), 3857))) AS b (g) " +
                        "ON ST_Distance(a.g, b.g) <= 2",
                SRID_MISMATCH_ERROR);

        assertQueryFails(
                session,
                "SELECT a.g, b.g " +
                        "FROM (VALUES (ST_SetSRID(ST_GeometryFromText('POLYGON ((0 0, 0 2, 2 2, 2 0, 0 0))'), 4326))) AS a (g) " +
                        "JOIN (VALUES (ST_SetSRID(ST_Point(100, 100), 3857))) AS b (g) " +
                        "ON ST_Contains(a.g, b.g)",
                SRID_MISMATCH_ERROR);

        assertQueryFails(
                session,
                "SELECT a.g, b.g " +
                        "FROM (VALUES (ST_SetSRID(ST_Point(0, 0), 4326))) AS a (g) " +
                        "JOIN (VALUES (ST_SetSRID(ST_Point(100, 100), 3857))) AS b (g) " +
                        "ON ST_Distance(a.g, b.g) <= 1",
                SRID_MISMATCH_ERROR);

        assertQueryReturnsEmptyResult(
                session,
                "SELECT a.g, b.g " +
                        "FROM (VALUES (ST_SetSRID(ST_Point(0, 0), 4326))) AS a (g) " +
                        "JOIN (VALUES (ST_Point(100, 100))) AS b (g) " +
                        "ON ST_Distance(a.g, b.g) <= 1");
    }

    @Test
    public void testBroadcastSpatialJoinWithZAndSrid()
    {
        testSpatialJoinWithZAndSrid(getSession());
    }

    @Test
    public void testDistributedSpatialJoinWithZAndSrid()
    {
        assertUpdate(
                "CREATE TABLE z_srid_partitioning AS " +
                        "SELECT spatial_partitioning(g) AS v " +
                        "FROM (VALUES " +
                        "(ST_SetSRID(ST_GeometryFromText('POLYGON Z ((0 0 1, 0 5 2, 5 5 3, 5 0 4, 0 0 1))'), 4326)), " +
                        "(ST_SetSRID(ST_GeometryFromText('POLYGON Z ((4 4 10, 4 10 20, 10 10 30, 10 4 40, 4 4 10))'), 4326))) AS a (g)",
                1);

        Session session = Session.builder(getSession())
                .setSystemProperty(SPATIAL_PARTITIONING_TABLE_NAME, "z_srid_partitioning")
                .build();
        testSpatialJoinWithZAndSrid(session);
    }

    private void testSpatialJoinWithZAndSrid(Session session)
    {
        assertQuery(
                session,
                "SELECT point_name, polygon_name " +
                        "FROM (VALUES " +
                        "(ST_SetSRID(ST_GeometryFromText('POINT Z (1 1 99)'), 4326), 'x'), " +
                        "(ST_SetSRID(ST_GeometryFromText('POINT Z (4.5 4.5 -7)'), 4326), 'y'), " +
                        "(ST_SetSRID(ST_GeometryFromText('POINT Z (6 6 123)'), 4326), 'z'), " +
                        "(ST_SetSRID(ST_GeometryFromText('POINT Z (20 20 0)'), 4326), 'w')) AS points(g, point_name) " +
                        "JOIN (VALUES " +
                        "(ST_SetSRID(ST_GeometryFromText('POLYGON Z ((0 0 1, 0 5 2, 5 5 3, 5 0 4, 0 0 1))'), 4326), 'A'), " +
                        "(ST_SetSRID(ST_GeometryFromText('POLYGON Z ((4 4 10, 4 10 20, 10 10 30, 10 4 40, 4 4 10))'), 4326), 'B')) AS polygons(g, polygon_name) " +
                        "ON ST_Contains(polygons.g, points.g)",
                "VALUES ('x', 'A'), ('y', 'A'), ('y', 'B'), ('z', 'B')");

        assertQuery(
                session,
                "SELECT probe_name, build_name " +
                        "FROM (VALUES " +
                        "(ST_SetSRID(ST_GeometryFromText('POINT Z (0 1 -100)'), 4326), '0_1'), " +
                        "(ST_SetSRID(ST_GeometryFromText('POINT Z (1 1 -200)'), 4326), '1_1'), " +
                        "(ST_SetSRID(ST_GeometryFromText('POINT Z (3 1 -300)'), 4326), '3_1'), " +
                        "(ST_SetSRID(ST_GeometryFromText('POINT Z (10 1 -400)'), 4326), '10_1')) AS probe(g, probe_name) " +
                        "JOIN (VALUES " +
                        "(ST_SetSRID(ST_GeometryFromText('POINT Z (0 0 100)'), 4326), '0_0'), " +
                        "(ST_SetSRID(ST_GeometryFromText('POINT Z (1 0 200)'), 4326), '1_0'), " +
                        "(ST_SetSRID(ST_GeometryFromText('POINT Z (3 0 300)'), 4326), '3_0'), " +
                        "(ST_SetSRID(ST_GeometryFromText('POINT Z (10 0 400)'), 4326), '10_0')) AS build(g, build_name) " +
                        "ON ST_Distance(probe.g, build.g) <= 1.5",
                "VALUES ('0_1', '0_0'), ('0_1', '1_0'), ('1_1', '0_0'), ('1_1', '1_0'), ('3_1', '3_0'), ('10_1', '10_0')");
    }

    @Test
    public void testBroadcastSpatialLeftJoin()
    {
        // Test ST_Intersects(build, probe)
        assertQuery(
                "SELECT a.name, b.name " +
                        "FROM (" + POLYGONS_SQL + ") AS a (wkt, name, id) LEFT JOIN (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                        "ON ST_Intersects(ST_GeometryFromText(b.wkt), ST_GeometryFromText(a.wkt))",
                "SELECT * FROM VALUES ('a', 'a'), ('b', 'b'), ('c', 'c'), ('d', 'd'), " +
                        "('a', 'c'), ('c', 'a'), ('c', 'b'), ('b', 'c'), ('empty', null), ('null', null)");

        // Empty build side
        assertQuery(
                "SELECT a.name, b.name " +
                        "FROM (" + POLYGONS_SQL + ") AS a (wkt, name, id) LEFT JOIN (VALUES (null, 'null', 1)) AS b (wkt, name, id) " +
                        "ON ST_Intersects(ST_GeometryFromText(b.wkt), ST_GeometryFromText(a.wkt))",
                "VALUES ('a', null), ('b', null), ('c', null), ('d', null), ('empty', null), ('null', null)");

        // Extra condition
        assertQuery(
                "SELECT a.name, b.name " +
                        "FROM (" + POLYGONS_SQL + ") AS a (wkt, name, id) LEFT JOIN (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                        "ON a.name > b.name AND ST_Intersects(ST_GeometryFromText(b.wkt), ST_GeometryFromText(a.wkt))",
                "VALUES ('a', null), ('b', null), ('c', 'a'), ('c', 'b'), ('d', null), ('empty', null), ('null', null)");
    }

    @Test
    public void testBroadcastSpatialRightJoin()
    {
        // Test ST_Intersects(build, probe)
        assertQuery(
                "SELECT a.name, b.name " +
                        "FROM (" + POLYGONS_SQL + ") AS a (wkt, name, id) RIGHT JOIN (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                        "ON ST_Intersects(ST_GeometryFromText(b.wkt), ST_GeometryFromText(a.wkt))",
                "VALUES ('a', 'a'), ('b', 'b'), ('c', 'c'), ('d', 'd'), ('a', 'c'), ('c', 'a'), ('c', 'b'), ('b', 'c'), (null, 'empty'), (null, 'null')");

        // Empty build side
        assertQuery(
                "SELECT a.name, b.name " +
                        "FROM (" + POLYGONS_SQL + ") AS a (wkt, name, id) RIGHT JOIN (VALUES (null, 'null', 1)) AS b (wkt, name, id) " +
                        "ON ST_Intersects(ST_GeometryFromText(b.wkt), ST_GeometryFromText(a.wkt))",
                "VALUES (null, 'null')");

        // Extra condition
        assertQuery(
                "SELECT a.name, b.name " +
                        "FROM (" + POLYGONS_SQL + ") AS a (wkt, name, id) RIGHT JOIN (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                        "ON a.name > b.name AND ST_Intersects(ST_GeometryFromText(b.wkt), ST_GeometryFromText(a.wkt))",
                "VALUES (null, 'c'), (null, 'd'), ('c', 'a'), ('c', 'b'), (null, 'empty'), (null, 'null')");
    }

    @Test
    public void testSpatialJoinOverRightJoin()
    {
        assertQuery(
                "SELECT a.name, b.name, c.name " +
                        "FROM (" + POINTS_SQL + ") AS a (latitude, longitude, name, id) " +
                        "RIGHT JOIN (" + POINTS_SQL + ") AS b (latitude, longitude, name, id) ON a.latitude = b.latitude AND a.longitude = b.longitude AND a.latitude > 0 " +
                        "JOIN (" + POINTS_SQL + ") AS c (latitude, longitude, name, id) ON ST_Distance(ST_Point(a.latitude, b.longitude), ST_Point(c.latitude, c.longitude)) < 1 ",
                "VALUES ('y', 'y', 'y'), ('z', 'z', 'z')");
    }

    @Test
    public void testSpatialJoinOverLeftJoinWithOrPredicate()
    {
        assertQuery(
                "SELECT a.name, b.name " +
                        "FROM (" + MULTI_POINTS_SQL + ") AS a (latitude1, longitude1, latitude2, longitude2, name, id) " +
                        "LEFT JOIN (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                        "ON ST_Contains(ST_GeometryFromText(b.wkt), ST_Point(a.latitude1, a.longitude1)) OR ST_Contains(ST_GeometryFromText(b.wkt), ST_Point(a.latitude2, a.longitude2))",
                "VALUES ('x', 'a'), ('y', 'b') , ('y', 'c'), ('z', NULL), ('null', NULL)");
    }

    @Test
    public void testSpatialJoinOverRightJoinWithOrPredicate()
    {
        assertQuery(
                "SELECT a.name, b.name " +
                        "FROM (" + MULTI_POINTS_SQL + ") AS a (latitude1, longitude1, latitude2, longitude2, name, id) " +
                        "RIGHT JOIN (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                        "ON ST_Contains(ST_GeometryFromText(b.wkt), ST_Point(a.latitude1, a.longitude1)) OR ST_Contains(ST_GeometryFromText(b.wkt), ST_Point(a.latitude2, a.longitude2))",
                "VALUES ('x', 'a'), ('y', 'b') , ('y', 'c'), (NULL, 'd'), (NULL, 'empty'), (NULL, 'null')");
    }

    @Test
    public void testSpatialJoinOverInnerJoinWithOrPredicate()
    {
        assertQuery(
                "SELECT a.name, b.name " +
                        "FROM (" + MULTI_POINTS_SQL + ") AS a (latitude1, longitude1, latitude2, longitude2, name, id) " +
                        "INNER JOIN (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                        "ON ST_Contains(ST_GeometryFromText(b.wkt), ST_Point(a.latitude1, a.longitude1)) OR ST_Contains(ST_GeometryFromText(b.wkt), ST_Point(a.latitude2, a.longitude2))",
                "VALUES ('x', 'a'), ('y', 'b') , ('y', 'c')");
    }

    @Test
    public void testSpatialJoinOverFullJoinWithOrPredicate()
    {
        assertQuery(
                "SELECT a.name, b.name " +
                        "FROM (" + MULTI_POINTS_SQL + ") AS a (latitude1, longitude1, latitude2, longitude2, name, id) " +
                        "FULL JOIN (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                        "ON ST_Contains(ST_GeometryFromText(b.wkt), ST_Point(a.latitude1, a.longitude1)) OR ST_Contains(ST_GeometryFromText(b.wkt), ST_Point(a.latitude2, a.longitude2))",
                "VALUES ('x', 'a'), ('y', 'b'), ('y', 'c'), (NULL, 'd'), (NULL, 'empty'), ('z', NULL), (NULL, 'null'), ('null', NULL)");
    }

    @Test
    public void testLeftJoin()
    {
        assertThat(new QueryAssertions(getQueryRunner()).query(
                """
                WITH
                    points(lat, lon) AS ( VALUES (0.5, 0.5), (2, 2) ),
                    polygons(id, x) AS ( VALUES (1, ST_GeometryFromText('POLYGON ((0 0, 0 1, 1 1, 1 0, 0 0))')) )
                SELECT id, lat, lon
                FROM points LEFT JOIN polygons ON st_contains(x, ST_Point(lat, lon))
                """))
                .matches(
                        """
                        VALUES
                            (1, 0.5, 0.5),
                            (NULL, 2, 2)
                        """);
    }

    @Test
    public void testSpatialJoinWithinBothOrders()
    {
        // ST_Within(probe, build) - canonicalized to BUILD_CONTAINS_PROBE
        assertQuery(
                "SELECT b.name, a.name " +
                        "FROM (" + POINTS_SQL + ") AS a (latitude, longitude, name, id), (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                        "WHERE ST_Within(ST_Point(longitude, latitude), ST_GeometryFromText(wkt))",
                "VALUES ('a', 'x'), ('b', 'y'), ('c', 'y'), ('d', 'z')");

        // ST_Within(build, probe) - BUILD_WITHIN_PROBE
        assertQuery(
                "SELECT b.name, a.name " +
                        "FROM (" + POLYGONS_SQL + ") AS a (wkt, name, id), (" + POLYGONS_SQL + ") AS b (wkt, name, id) " +
                        "WHERE ST_Within(ST_GeometryFromText(b.wkt), ST_GeometryFromText(a.wkt))",
                "VALUES ('a', 'a'), ('b', 'b'), ('c', 'c'), ('d', 'd'), ('b', 'c')");
    }

    @Test
    public void testSpatialJoinHighVertexPolygonBoundaryAndHole()
    {
        String circleWithHole =
                """
                SELECT
                    'ring' AS name,
                    ST_GeometryFromText(
                        'POLYGON(('
                        || array_join(transform(sequence(0, 199) || ARRAY[0], k ->
                            format('%.9f %.9f', 10 * cos(2 * pi() * k / 200), 10 * sin(2 * pi() * k / 200))), ',')
                        || '),('
                        || array_join(transform(sequence(0, 99) || ARRAY[0], k ->
                            format('%.9f %.9f', 4 * cos(2 * pi() * k / 100), 4 * sin(2 * pi() * k / 100))), ',')
                        || '))') AS geom
                """;
        String probePoints =
                """
                VALUES
                    ('in_ring', ST_Point(7.0, 0.0)),
                    ('in_hole', ST_Point(0.0, 0.0)),
                    ('on_outer_boundary', ST_Point(10.0, 0.0)),
                    ('on_hole_boundary', ST_Point(4.0, 0.0)),
                    ('outside', ST_Point(15.0, 0.0))
                """;

        assertQuery(
                "SELECT p.name FROM (" + probePoints + ") AS p(name, g) JOIN (" + circleWithHole + ") AS b ON ST_Contains(b.geom, p.g)",
                "VALUES ('in_ring')");
        assertQuery(
                "SELECT p.name FROM (" + probePoints + ") AS p(name, g) JOIN (" + circleWithHole + ") AS b ON ST_Within(p.g, b.geom)",
                "VALUES ('in_ring')");
        assertQuery(
                "SELECT p.name FROM (" + probePoints + ") AS p(name, g) JOIN (" + circleWithHole + ") AS b ON ST_Intersects(b.geom, p.g)",
                "VALUES ('in_ring'), ('on_outer_boundary'), ('on_hole_boundary')");
    }

    @Test
    public void testSpatialJoinGeometryCollectionAndLineString()
    {
        String buildGeometries =
                """
                VALUES
                    ('gc', ST_GeometryFromText('GEOMETRYCOLLECTION (POLYGON ((0 0, 0 4, 4 4, 4 0, 0 0)), POINT (10 10))')),
                    ('line', ST_GeometryFromText('LINESTRING (20 0, 21 0, 22 0, 23 0, 24 0, 25 0, 26 0, 27 0, 28 0, 29 0, 30 0, 31 0, 32 0, 33 0, 34 0, 35 0, 36 0, 37 0)'))
                """;
        String probePoints =
                """
                VALUES
                    ('in_poly', ST_Point(2, 2)),
                    ('on_gc_point', ST_Point(10, 10)),
                    ('on_line', ST_Point(25, 0)),
                    ('outside', ST_Point(50, 50))
                """;

        assertQuery(
                "SELECT b.name, p.name FROM (" + probePoints + ") AS p(name, g) JOIN (" + buildGeometries + ") AS b(name, g) ON ST_Intersects(b.g, p.g)",
                "VALUES ('gc', 'in_poly'), ('gc', 'on_gc_point'), ('line', 'on_line')");
        assertQuery(
                "SELECT b.name, p.name FROM (" + probePoints + ") AS p(name, g) JOIN (" + buildGeometries + ") AS b(name, g) ON ST_Contains(b.g, p.g)",
                "VALUES ('gc', 'in_poly'), ('gc', 'on_gc_point'), ('line', 'on_line')");
        assertQuery(
                "SELECT b.name, p.name FROM (" + probePoints + ") AS p(name, g) JOIN (" + buildGeometries + ") AS b(name, g) ON ST_Within(p.g, b.g)",
                "VALUES ('gc', 'in_poly'), ('gc', 'on_gc_point'), ('line', 'on_line')");
    }

    @Test
    public void testSpatialJoinNegativeZeroPoint()
    {
        String buildGeometries = "VALUES ('point', ST_Point(0, 1)), ('multipoint', ST_GeometryFromText('MULTIPOINT ((0 1), (3 3))')), ('line', ST_GeometryFromText('LINESTRING (0 1, 5 5)'))";
        String probePoints = "VALUES ('negative_zero', ST_Point(-DOUBLE '0', 1)), ('far', ST_Point(50, 50))";
        assertQuery(
                "SELECT b.name FROM (" + probePoints + ") AS p(name, g) JOIN (" + buildGeometries + ") AS b(name, g) ON ST_Intersects(b.g, p.g)",
                "VALUES ('point'), ('multipoint'), ('line')");
        assertQuery(
                "SELECT b.name FROM (" + probePoints + ") AS p(name, g) JOIN (" + buildGeometries + ") AS b(name, g) ON ST_Contains(b.g, p.g)",
                "VALUES ('point'), ('multipoint')");
    }

    @Test
    public void testSpatialJoinOverlappingMultiPolygonNonPointProbes()
    {
        String buildGeometries = "VALUES ST_GeometryFromText('MULTIPOLYGON (((0 0, 0 5, 0 10, 5 10, 10 10, 10 5, 10 0, 5 0, 0 0)), ((5 0, 5 5, 5 10, 10 10, 15 10, 15 5, 15 0, 10 0, 5 0)))'), ST_GeometryFromText('POLYGON ((200 200, 200 201, 201 201, 201 200, 200 200))')";
        String probeLines = "VALUES ST_GeometryFromText('LINESTRING (6 6, 8 8)'), ST_GeometryFromText('LINESTRING (6 8, 8 6)'), ST_GeometryFromText('LINESTRING (7 6, 7 9)'), ST_GeometryFromText('LINESTRING (6 7, 9 7)'), ST_Point(500, 500)";
        assertQuery("SELECT count(*) FROM (" + probeLines + ") AS p(g) JOIN (" + buildGeometries + ") AS b(g) ON ST_Intersects(b.g, p.g)", "VALUES 4");
        assertQuery("SELECT count(*) FROM (" + probeLines + ") AS p(g) JOIN (" + buildGeometries + ") AS b(g) ON ST_Contains(b.g, p.g)", "VALUES 4");
    }

    @Test
    public void testSpatialJoinSmallNonRectangularPolygon()
    {
        String buildGeometries = "VALUES ('triangle', ST_GeometryFromText('POLYGON ((0 0, 10 0, 0 10, 0 0))')), ('far', ST_GeometryFromText('POLYGON ((200 200, 200 201, 201 201, 201 200, 200 200))'))";
        String probePoints = "VALUES ('inside', ST_Point(2, 2)), ('edge', ST_Point(5, 5)), ('outside', ST_Point(8, 8))";
        assertQuery(
                "SELECT p.name FROM (" + probePoints + ") AS p(name, g) JOIN (" + buildGeometries + ") AS b(name, g) ON ST_Contains(b.g, p.g)",
                "VALUES ('inside')");
        assertQuery(
                "SELECT p.name FROM (" + probePoints + ") AS p(name, g) JOIN (" + buildGeometries + ") AS b(name, g) ON ST_Intersects(b.g, p.g)",
                "VALUES ('inside'), ('edge')");
    }

    @Test
    public void testSpatialJoinOverlappingMultiPolygonPoints()
    {
        String buildGeometries = "VALUES ('overlapping', ST_GeometryFromText('MULTIPOLYGON (((0 0, 0 10, 10 10, 10 0, 0 0)), ((5 0, 5 10, 15 10, 15 0, 5 0)))')), ('shared_edge', ST_GeometryFromText('MULTIPOLYGON (((100 0, 100 10, 110 10, 110 0, 100 0)), ((110 0, 110 10, 120 10, 120 0, 110 0)))'))";
        String probePoints = "VALUES ('in_overlap', ST_Point(7, 5)), ('on_shared_edge', ST_Point(110, 5))";
        assertQuery(
                "SELECT b.name, p.name FROM (" + probePoints + ") AS p(name, g) JOIN (" + buildGeometries + ") AS b(name, g) ON ST_Contains(b.g, p.g)",
                "VALUES ('overlapping', 'in_overlap')");
        assertQuery(
                "SELECT b.name, p.name FROM (" + probePoints + ") AS p(name, g) JOIN (" + buildGeometries + ") AS b(name, g) ON ST_Intersects(b.g, p.g)",
                "VALUES ('overlapping', 'in_overlap'), ('shared_edge', 'on_shared_edge')");
    }

    @Test
    public void testSpatialJoinNonFiniteVertices()
    {
        String buildGeometries =
                """
                VALUES
                    ('nan_part', ST_GeometryFromText('MULTIPOLYGON (((0 0, 1 0, NaN 0.5, 1 1, 0 1, 0 0)), ((5 0, 9 0, 9 9, 5 9, 5 0)))')),
                    ('nan_hole', ST_GeometryFromText('POLYGON ((20 0, 30 0, 30 10, 20 10, 20 0), (22 2, 23 2, NaN 2.5, 23 3, 22 3, 22 2))')),
                    ('inf_part', ST_GeometryFromText('MULTIPOLYGON (((45 5, Infinity Infinity, 40 0, 41 0, 40 3, 45 5)), ((-10 -10, -5 -10, -5 10, -10 10, -10 -10)))'))
                """;
        String probePoints = "VALUES ('between_parts', ST_Point(3, 0.5)), ('beside_hole', ST_Point(25, 2.5)), ('in_second_part', ST_Point(-7.5, 5))";
        // Expected rows are those of the scalar functions
        assertQuery(
                "SELECT p.name, b.name FROM (" + probePoints + ") AS p(name, g) JOIN (" + buildGeometries + ") AS b(name, g) ON ST_Intersects(b.g, p.g)",
                "VALUES ('beside_hole', 'nan_hole'), ('in_second_part', 'inf_part')");
        assertQuery(
                "SELECT p.name, b.name FROM (" + probePoints + ") AS p(name, g) JOIN (" + buildGeometries + ") AS b(name, g) ON ST_Contains(b.g, p.g)",
                "VALUES ('beside_hole', 'nan_hole'), ('in_second_part', 'inf_part')");
    }

    @Test
    public void testDistributedSpatialJoinNaNEnvelope()
    {
        Rectangle left = new Rectangle(0, -10, 10, 10);
        Rectangle right = new Rectangle(10, -10, 20, 10);
        KdbTree kdbTree = new KdbTree(newInternal(left.merge(right), newLeaf(left, 0), newLeaf(right, 1)));
        assertUpdate("CREATE TABLE nan_envelope_partitioning AS SELECT CAST('%s' AS varchar) AS v".formatted(KdbTreeUtils.toJson(kdbTree).toStringUtf8()), 1);

        Session session = Session.builder(getSession())
                .setSystemProperty(SPATIAL_PARTITIONING_TABLE_NAME, "nan_envelope_partitioning")
                .build();
        assertNaNEnvelopeJoins(session);

        assertUpdate("DROP TABLE nan_envelope_partitioning");
    }

    @Test
    public void testDistributedSpatialJoinNonFinitePartitioningInput()
    {
        assertUpdate("CREATE TABLE non_finite_partitioning AS SELECT spatial_partitioning(ST_GeometryFromText(wkt)) AS v " +
                "FROM (" + NAN_ENVELOPE_LINES_SQL + ", ('POINT (Infinity 0)', 'infinite')) AS t (wkt, name)", 1);

        Session session = Session.builder(getSession())
                .setSystemProperty(SPATIAL_PARTITIONING_TABLE_NAME, "non_finite_partitioning")
                .build();
        assertNaNEnvelopeJoins(session);

        assertUpdate("DROP TABLE non_finite_partitioning");
    }

    private void assertNaNEnvelopeJoins(Session session)
    {
        // A first vertex with a NaN ordinate leaves NaN bounds in the envelope. Expected rows are those of the scalar functions.
        assertQuery(
                session,
                "SELECT a.name, b.name FROM (" + NAN_ENVELOPE_LINES_SQL + ") AS a (wkt, name), (" + NAN_ENVELOPE_LINES_SQL + ") AS b (wkt, name) " +
                        "WHERE ST_Intersects(ST_GeometryFromText(a.wkt), ST_GeometryFromText(b.wkt))",
                "VALUES " +
                        "('nan_first_x', 'nan_first_x'), ('nan_first_x', 'nan_first_y'), ('nan_first_x', 'crossing'), " +
                        "('nan_first_y', 'nan_first_x'), ('nan_first_y', 'nan_first_y'), ('nan_first_y', 'crossing'), ('nan_first_y', 'apart'), " +
                        "('crossing', 'nan_first_x'), ('crossing', 'nan_first_y'), ('crossing', 'crossing'), " +
                        "('apart', 'nan_first_y'), ('apart', 'apart')",
                TestSpatialJoins::assertPartitionedSpatialJoin);
        // The NaN segments put these lines at distance 0 from each other
        assertQuery(
                session,
                "SELECT a.name, b.name FROM (" + NAN_ENVELOPE_LINES_SQL + ") AS a (wkt, name), (" + NAN_ENVELOPE_LINES_SQL + ") AS b (wkt, name) " +
                        "WHERE ST_Distance(ST_GeometryFromText(a.wkt), ST_GeometryFromText(b.wkt)) <= 1e0",
                "VALUES " +
                        "('nan_first_x', 'nan_first_x'), ('nan_first_x', 'nan_first_y'), ('nan_first_x', 'crossing'), ('nan_first_x', 'apart'), " +
                        "('nan_first_y', 'nan_first_x'), ('nan_first_y', 'nan_first_y'), ('nan_first_y', 'crossing'), ('nan_first_y', 'apart'), " +
                        "('crossing', 'nan_first_x'), ('crossing', 'nan_first_y'), ('crossing', 'crossing'), " +
                        "('apart', 'nan_first_x'), ('apart', 'nan_first_y'), ('apart', 'apart')",
                TestSpatialJoins::assertPartitionedSpatialJoin);
    }

    @Test
    public void testSpatialJoinRectangles()
    {
        String rectangles =
                """
                VALUES
                    ('square', ST_GeometryFromText('POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))')),
                    ('degenerate', ST_GeometryFromText('POLYGON ((20 0, 30 0, 30 10, 30 0, 20 0))'))
                """;
        String probes =
                """
                VALUES
                    ('crossing_line', ST_GeometryFromText('LINESTRING (5 -1, 5 11)')),
                    ('inner_line', ST_GeometryFromText('LINESTRING (2 2, 3 3)')),
                    ('edge_line', ST_GeometryFromText('LINESTRING (0 2, 0 8)')),
                    ('inner_box', ST_GeometryFromText('POLYGON ((1 1, 2 1, 2 2, 1 2, 1 1))')),
                    ('zero_area_on_edge', ST_GeometryFromText('POLYGON ((0 0, 5 0, 5 5, 5 0, 0 0))')),
                    ('degenerate_line', ST_GeometryFromText('LINESTRING (25 -1, 25 1)')),
                    ('far_box', ST_GeometryFromText('POLYGON ((50 50, 51 50, 51 51, 50 51, 50 50))'))
                """;
        assertQuery(
                "SELECT p.name, b.name FROM (" + probes + ") AS p(name, g) JOIN (" + rectangles + ") AS b(name, g) ON ST_Intersects(b.g, p.g)",
                "VALUES ('crossing_line', 'square'), ('inner_line', 'square'), ('edge_line', 'square'), ('inner_box', 'square'), ('zero_area_on_edge', 'square'), ('degenerate_line', 'degenerate')");
        assertQuery(
                "SELECT p.name, b.name FROM (" + probes + ") AS p(name, g) JOIN (" + rectangles + ") AS b(name, g) ON ST_Contains(b.g, p.g)",
                "VALUES ('inner_line', 'square'), ('inner_box', 'square')");

        // Rectangle probes
        String polygons = "VALUES ('triangle', ST_GeometryFromText('POLYGON ((1 1, 3 1, 1 3, 1 1))')), ('far', ST_GeometryFromText('POLYGON ((50 50, 51 50, 50 51, 50 50))'))";
        String boxes = "VALUES ('big_box', ST_GeometryFromText('POLYGON ((0 0, 5 0, 5 5, 0 5, 0 0))')), ('touching_box', ST_GeometryFromText('POLYGON ((3 1, 4 1, 4 2, 3 2, 3 1))'))";
        assertQuery(
                "SELECT p.name, b.name FROM (" + boxes + ") AS p(name, g) JOIN (" + polygons + ") AS b(name, g) ON ST_Intersects(b.g, p.g)",
                "VALUES ('big_box', 'triangle'), ('touching_box', 'triangle')");
        assertQuery(
                "SELECT p.name, b.name FROM (" + boxes + ") AS p(name, g) JOIN (" + polygons + ") AS b(name, g) ON ST_Within(b.g, p.g)",
                "VALUES ('big_box', 'triangle')");
    }

    @Test
    public void testSpatialJoinRectangleEmptyMemberAndNaN()
    {
        String rectangle = "('rectangle', ST_GeometryFromText('POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))'))";
        String far = "('far', ST_GeometryFromText('POLYGON ((200 200, 200 201, 201 201, 201 200, 200 200))'))";
        String others = "('empty_member', ST_GeometryFromText('MULTIPOINT (EMPTY, (2 2))')), ('nan_vertex', ST_GeometryFromText('LINESTRING (2 2, 3 3, NaN NaN)'))";
        assertQuery(
                "SELECT p.name FROM (VALUES " + others + ") AS p(name, g) JOIN (VALUES " + rectangle + ", " + far + ") AS b(name, g) ON ST_Contains(b.g, p.g)",
                "VALUES ('empty_member')");
        assertQuery(
                "SELECT b.name FROM (VALUES " + rectangle + ", " + far + ") AS p(name, g) JOIN (VALUES " + others + ") AS b(name, g) ON ST_Within(b.g, p.g)",
                "VALUES ('empty_member')");
        // Matches the scalar function
        assertQuery(
                "SELECT p.name FROM (VALUES " + others + ") AS p(name, g) WHERE ST_Intersects(ST_GeometryFromText('POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))'), p.g)",
                "VALUES ('empty_member'), ('nan_vertex')");
        assertQuery(
                "SELECT p.name FROM (VALUES " + others + ") AS p(name, g) JOIN (VALUES " + rectangle + ", " + far + ") AS b(name, g) ON ST_Intersects(b.g, p.g)",
                "VALUES ('empty_member'), ('nan_vertex')");
        assertQuery(
                "SELECT b.name FROM (VALUES " + rectangle + ", " + far + ") AS p(name, g) JOIN (VALUES " + others + ") AS b(name, g) ON ST_Intersects(b.g, p.g)",
                "VALUES ('empty_member'), ('nan_vertex')");
    }
}
