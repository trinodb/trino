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
import com.google.common.collect.ImmutableMap;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.assertions.PlanMatchPattern;
import io.trino.sql.planner.iterative.rule.ExtractSpatialJoins.ExtractSpatialInnerJoin;
import io.trino.sql.planner.iterative.rule.test.RuleBuilder;
import io.trino.sql.planner.iterative.rule.test.RuleTester;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.Test;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.plugin.geospatial.GeometryType.GEOMETRY;
import static io.trino.plugin.geospatial.SphericalGeographyType.SPHERICAL_GEOGRAPHY;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.NOT_EQUAL;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.OptimizerConfig.JoinDistributionType.BROADCAST;
import static io.trino.sql.planner.assertions.PlanMatchPattern.expression;
import static io.trino.sql.planner.assertions.PlanMatchPattern.project;
import static io.trino.sql.planner.assertions.PlanMatchPattern.spatialJoin;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static io.trino.sql.planner.plan.JoinType.INNER;

public class TestExtractSpatialInnerJoin
        extends AbstractTestExtractSpatial
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution(new GeoPlugin());
    private static final ResolvedFunction ST_CONTAINS = FUNCTIONS.resolveFunction("st_contains", fromTypes(GEOMETRY, GEOMETRY));
    private static final ResolvedFunction ST_DISTANCE = FUNCTIONS.resolveFunction("st_distance", fromTypes(GEOMETRY, GEOMETRY));
    private static final ResolvedFunction ST_POINT = FUNCTIONS.resolveFunction("st_point", fromTypes(DOUBLE, DOUBLE));
    private static final ResolvedFunction ST_GEOMETRY_FROM_TEXT = FUNCTIONS.resolveFunction("st_geometryfromtext", fromTypes(VARCHAR));

    @Test
    public void testDoesNotFire()
    {
        // scalar expression
        assertRuleApplication()
                .on(p ->
                        p.filter(
                                containsCall(geometryFromTextCall("POLYGON ..."), p.symbol("b", GEOMETRY).toSymbolReference()),
                                p.join(INNER,
                                        p.values(),
                                        p.values(p.symbol("b", GEOMETRY)))))
                .doesNotFire();

        // OR operand
        assertRuleApplication()
                .on(p -> {
                    Symbol wkt = p.symbol("wkt", VARCHAR);
                    Symbol point = p.symbol("point", GEOMETRY);
                    Symbol name1 = p.symbol("name_1", BIGINT);
                    Symbol name2 = p.symbol("name_2", BIGINT);
                    return p.filter(
                            Logical.or(
                                    containsCall(geometryFromTextCall(wkt), point.toSymbolReference()),
                                    comparison(NOT_EQUAL, name1.toSymbolReference(), name2.toSymbolReference())),
                            p.join(INNER, p.values(wkt, name1), p.values(point, name2)));
                })
                .doesNotFire();

        // NOT operator
        assertRuleApplication()
                .on(p -> {
                    Symbol wkt = p.symbol("wkt", VARCHAR);
                    Symbol point = p.symbol("point", GEOMETRY);
                    Symbol name1 = p.symbol("name_1", BIGINT);
                    Symbol name2 = p.symbol("name_2", BIGINT);
                    return p.filter(
                            not(FUNCTIONS.getMetadata(), getCharVarcharCoercion(TEST_SESSION), containsCall(geometryFromTextCall(wkt), point.toSymbolReference())),
                            p.join(INNER,
                                    p.values(wkt, name1),
                                    p.values(point, name2)));
                })
                .doesNotFire();

        // ST_Distance(...) > r
        assertRuleApplication()
                .on(p -> {
                    Symbol a = p.symbol("a", GEOMETRY);
                    Symbol b = p.symbol("b", GEOMETRY);
                    return p.filter(
                            comparison(GREATER_THAN, distanceCall(a.toSymbolReference(), b.toSymbolReference()), new Constant(DOUBLE, 5.0)),
                            p.join(INNER,
                                    p.values(a),
                                    p.values(b)));
                })
                .doesNotFire();

        // SphericalGeography operand
        assertRuleApplication()
                .on(p -> {
                    Symbol a = p.symbol("a", SPHERICAL_GEOGRAPHY);
                    Symbol b = p.symbol("b", SPHERICAL_GEOGRAPHY);
                    return p.filter(
                            comparison(LESS_THAN, sphericalDistanceCall(a.toSymbolReference(), b.toSymbolReference()), new Constant(DOUBLE, 5.0)),
                            p.join(INNER,
                                    p.values(a),
                                    p.values(b)));
                })
                .doesNotFire();

        // to_spherical_geography() operand
        assertRuleApplication()
                .on(p -> {
                    Symbol wkt = p.symbol("wkt", VARCHAR);
                    Symbol point = p.symbol("point", SPHERICAL_GEOGRAPHY);
                    return p.filter(
                            comparison(LESS_THAN, sphericalDistanceCall(toSphericalGeographyCall(wkt), point.toSymbolReference()), new Constant(DOUBLE, 5.0)),
                            p.join(INNER,
                                    p.values(wkt),
                                    p.values(point)));
                })
                .doesNotFire();

        // non-deterministic radius
        assertRuleApplication()
                .on(p -> {
                    Symbol a = p.symbol("a", GEOMETRY);
                    Symbol b = p.symbol("b", GEOMETRY);
                    return p.filter(
                            comparison(LESS_THAN, distanceCall(a.toSymbolReference(), b.toSymbolReference()), randomCall()),
                            p.join(INNER,
                                    p.values(a),
                                    p.values(b)));
                })
                .doesNotFire();

        // non-deterministic geometry
        assertRuleApplication()
                .on(p -> {
                    Symbol a = p.symbol("a", GEOMETRY);
                    Symbol y = p.symbol("y", DOUBLE);
                    return p.filter(
                            containsCall(a.toSymbolReference(), toPointCall(randomCall(), y.toSymbolReference())),
                            p.join(INNER,
                                    p.values(a),
                                    p.values(y)));
                })
                .doesNotFire();
    }

    @Test
    public void testConvertToSpatialJoin()
    {
        // symbols
        assertRuleApplication()
                .on(p -> {
                    Symbol a = p.symbol("a", GEOMETRY);
                    Symbol b = p.symbol("b", GEOMETRY);
                    return p.filter(
                            containsCall(a.toSymbolReference(), b.toSymbolReference()),
                            p.join(INNER,
                                    p.values(a),
                                    p.values(b)));
                })
                .matches(
                        spatialJoin(
                                new Call(ST_CONTAINS, ImmutableList.of(new Reference(GEOMETRY, "a"), new Reference(GEOMETRY, "b"))),
                                values(ImmutableMap.of("a", 0)),
                                values(ImmutableMap.of("b", 0))));

        // AND
        assertRuleApplication()
                .on(p -> {
                    Symbol a = p.symbol("a", GEOMETRY);
                    Symbol b = p.symbol("b", GEOMETRY);
                    Symbol name1 = p.symbol("name_1", VARCHAR);
                    Symbol name2 = p.symbol("name_2", VARCHAR);
                    return p.filter(
                            Logical.and(
                                    comparison(NOT_EQUAL, name1.toSymbolReference(), name2.toSymbolReference()),
                                    containsCall(a.toSymbolReference(), b.toSymbolReference())),
                            p.join(INNER,
                                    p.values(a, name1),
                                    p.values(b, name2)));
                })
                .matches(
                        spatialJoin(
                                new Logical(AND, ImmutableList.of(comparison(NOT_EQUAL, new Reference(VARCHAR, "name_1"), new Reference(VARCHAR, "name_2")), new Call(ST_CONTAINS, ImmutableList.of(new Reference(GEOMETRY, "a"), new Reference(GEOMETRY, "b"))))),
                                values(ImmutableMap.of("a", 0, "name_1", 1)),
                                values(ImmutableMap.of("b", 0, "name_2", 1))));

        // AND
        assertRuleApplication()
                .on(p -> {
                    Symbol a1 = p.symbol("a1", GEOMETRY);
                    Symbol a2 = p.symbol("a2", GEOMETRY);
                    Symbol b1 = p.symbol("b1", GEOMETRY);
                    Symbol b2 = p.symbol("b2", GEOMETRY);
                    return p.filter(
                            Logical.and(
                                    containsCall(a1.toSymbolReference(), b1.toSymbolReference()),
                                    containsCall(a2.toSymbolReference(), b2.toSymbolReference())),
                            p.join(INNER,
                                    p.values(a1, a2),
                                    p.values(b1, b2)));
                })
                .matches(
                        spatialJoin(
                                new Logical(AND, ImmutableList.of(new Call(ST_CONTAINS, ImmutableList.of(new Reference(GEOMETRY, "a1"), new Reference(GEOMETRY, "b1"))), new Call(ST_CONTAINS, ImmutableList.of(new Reference(GEOMETRY, "a2"), new Reference(GEOMETRY, "b2"))))),
                                values(ImmutableMap.of("a1", 0, "a2", 1)),
                                values(ImmutableMap.of("b1", 0, "b2", 1))));

        // non-deterministic spatial function next to a deterministic one
        assertRuleApplication()
                .on(p -> {
                    Symbol a = p.symbol("a", GEOMETRY);
                    Symbol b = p.symbol("b", GEOMETRY);
                    Symbol y = p.symbol("y", DOUBLE);
                    return p.filter(
                            Logical.and(
                                    containsCall(a.toSymbolReference(), toPointCall(randomCall(), y.toSymbolReference())),
                                    containsCall(a.toSymbolReference(), b.toSymbolReference())),
                            p.join(INNER,
                                    p.values(a),
                                    p.values(b, y)));
                })
                .matches(
                        spatialJoin(
                                new Logical(AND, ImmutableList.of(
                                        new Call(ST_CONTAINS, ImmutableList.of(new Reference(GEOMETRY, "a"), new Call(ST_POINT, ImmutableList.of(randomCall(), new Reference(DOUBLE, "y"))))),
                                        new Call(ST_CONTAINS, ImmutableList.of(new Reference(GEOMETRY, "a"), new Reference(GEOMETRY, "b"))))),
                                values(ImmutableMap.of("a", 0)),
                                values(ImmutableMap.of("b", 0, "y", 1))));
    }

    @Test
    public void testPushDownFirstArgument()
    {
        assertRuleApplication()
                .on(p -> {
                    Symbol wkt = p.symbol("wkt", VARCHAR);
                    Symbol point = p.symbol("point", GEOMETRY);
                    return p.filter(
                            containsCall(geometryFromTextCall(wkt), point.toSymbolReference()),
                            p.join(INNER,
                                    p.values(wkt),
                                    p.values(point)));
                })
                .matches(
                        spatialJoin(
                                new Call(ST_CONTAINS, ImmutableList.of(new Reference(GEOMETRY, "st_geometryfromtext"), new Reference(GEOMETRY, "point"))),
                                project(ImmutableMap.of("st_geometryfromtext", expression(new Call(ST_GEOMETRY_FROM_TEXT, ImmutableList.of(new Reference(VARCHAR, "wkt"))))),
                                        values(ImmutableMap.of("wkt", 0))),
                                values(ImmutableMap.of("point", 0))));

        assertRuleApplication()
                .on(p -> {
                    Symbol wkt = p.symbol("wkt", VARCHAR);
                    return p.filter(
                            containsCall(geometryFromTextCall(wkt), toPointCall(new Constant(DOUBLE, 0.0), new Constant(DOUBLE, 0.0))),
                            p.join(INNER,
                                    p.values(wkt),
                                    p.values()));
                })
                .doesNotFire();
    }

    @Test
    public void testPushDownSecondArgument()
    {
        assertRuleApplication()
                .on(p -> {
                    Symbol polygon = p.symbol("polygon", GEOMETRY);
                    Symbol lat = p.symbol("lat", DOUBLE);
                    Symbol lng = p.symbol("lng", DOUBLE);
                    return p.filter(
                            containsCall(polygon.toSymbolReference(), toPointCall(lng.toSymbolReference(), lat.toSymbolReference())),
                            p.join(INNER,
                                    p.values(polygon),
                                    p.values(lat, lng)));
                })
                .matches(
                        spatialJoin(
                                new Call(ST_CONTAINS, ImmutableList.of(new Reference(GEOMETRY, "polygon"), new Reference(GEOMETRY, "st_point"))),
                                values(ImmutableMap.of("polygon", 0)),
                                project(ImmutableMap.of("st_point", expression(new Call(ST_POINT, ImmutableList.of(new Reference(DOUBLE, "lng"), new Reference(DOUBLE, "lat"))))),
                                        values(ImmutableMap.of("lat", 0, "lng", 1)))));

        assertRuleApplication()
                .on(p -> {
                    Symbol lat = p.symbol("lat", DOUBLE);
                    Symbol lng = p.symbol("lng", DOUBLE);
                    return p.filter(
                            containsCall(geometryFromTextCall("POLYGON ..."), toPointCall(lng.toSymbolReference(), lat.toSymbolReference())),
                            p.join(INNER,
                                    p.values(),
                                    p.values(lat, lng)));
                })
                .doesNotFire();
    }

    @Test
    public void testPushDownBothArguments()
    {
        assertRuleApplication()
                .on(p -> {
                    Symbol wkt = p.symbol("wkt", VARCHAR);
                    Symbol lat = p.symbol("lat", DOUBLE);
                    Symbol lng = p.symbol("lng", DOUBLE);
                    return p.filter(
                            containsCall(geometryFromTextCall(wkt), toPointCall(lng.toSymbolReference(), lat.toSymbolReference())),
                            p.join(INNER,
                                    p.values(wkt),
                                    p.values(lat, lng)));
                })
                .matches(
                        spatialJoin(
                                new Call(ST_CONTAINS, ImmutableList.of(new Reference(GEOMETRY, "st_geometryfromtext"), new Reference(GEOMETRY, "st_point"))),
                                project(ImmutableMap.of("st_geometryfromtext", expression(new Call(ST_GEOMETRY_FROM_TEXT, ImmutableList.of(new Reference(VARCHAR, "wkt"))))),
                                        values(ImmutableMap.of("wkt", 0))),
                                project(ImmutableMap.of("st_point", expression(new Call(ST_POINT, ImmutableList.of(new Reference(DOUBLE, "lng"), new Reference(DOUBLE, "lat"))))),
                                        values(ImmutableMap.of("lat", 0, "lng", 1)))));
    }

    @Test
    public void testPushDownOppositeOrder()
    {
        assertRuleApplication()
                .on(p -> {
                    Symbol lat = p.symbol("lat", DOUBLE);
                    Symbol lng = p.symbol("lng", DOUBLE);
                    Symbol wkt = p.symbol("wkt", VARCHAR);
                    return p.filter(
                            containsCall(geometryFromTextCall(wkt), toPointCall(lng.toSymbolReference(), lat.toSymbolReference())),
                            p.join(INNER,
                                    p.values(lat, lng),
                                    p.values(wkt)));
                })
                .matches(
                        spatialJoin(new Call(ST_CONTAINS, ImmutableList.of(new Reference(GEOMETRY, "st_geometryfromtext"), new Reference(GEOMETRY, "st_point"))),
                                project(ImmutableMap.of("st_point", expression(new Call(ST_POINT, ImmutableList.of(new Reference(DOUBLE, "lng"), new Reference(DOUBLE, "lat"))))),
                                        values(ImmutableMap.of("lat", 0, "lng", 1))),
                                project(ImmutableMap.of("st_geometryfromtext", expression(new Call(ST_GEOMETRY_FROM_TEXT, ImmutableList.of(new Reference(VARCHAR, "wkt"))))),
                                        values(ImmutableMap.of("wkt", 0)))));
    }

    @Test
    public void testPushDownAnd()
    {
        assertRuleApplication()
                .on(p -> {
                    Symbol wkt = p.symbol("wkt", VARCHAR);
                    Symbol lat = p.symbol("lat", DOUBLE);
                    Symbol lng = p.symbol("lng", DOUBLE);
                    Symbol name1 = p.symbol("name_1", VARCHAR);
                    Symbol name2 = p.symbol("name_2", VARCHAR);
                    return p.filter(
                            Logical.and(
                                    comparison(NOT_EQUAL, name1.toSymbolReference(), name2.toSymbolReference()),
                                    containsCall(geometryFromTextCall(wkt), toPointCall(lng.toSymbolReference(), lat.toSymbolReference()))),
                            p.join(INNER,
                                    p.values(wkt, name1),
                                    p.values(lat, lng, name2)));
                })
                .matches(
                        spatialJoin(
                                new Logical(AND, ImmutableList.of(comparison(NOT_EQUAL, new Reference(VARCHAR, "name_1"), new Reference(VARCHAR, "name_2")), new Call(ST_CONTAINS, ImmutableList.of(new Reference(GEOMETRY, "st_geometryfromtext"), new Reference(GEOMETRY, "st_point"))))),
                                project(ImmutableMap.of("st_geometryfromtext", expression(new Call(ST_GEOMETRY_FROM_TEXT, ImmutableList.of(new Reference(VARCHAR, "wkt"))))),
                                        values(ImmutableMap.of("wkt", 0, "name_1", 1))),
                                project(ImmutableMap.of("st_point", expression(new Call(ST_POINT, ImmutableList.of(new Reference(DOUBLE, "lng"), new Reference(DOUBLE, "lat"))))),
                                        values(ImmutableMap.of("lat", 0, "lng", 1, "name_2", 2)))));

        // Multiple spatial functions - only the first one is being processed
        assertRuleApplication()
                .on(p -> {
                    Symbol wkt1 = p.symbol("wkt1", VARCHAR);
                    Symbol wkt2 = p.symbol("wkt2", VARCHAR);
                    Symbol geometry1 = p.symbol("geometry1", GEOMETRY);
                    Symbol geometry2 = p.symbol("geometry2", GEOMETRY);
                    return p.filter(
                            Logical.and(
                                    containsCall(geometryFromTextCall(wkt1), geometry1.toSymbolReference()),
                                    containsCall(geometryFromTextCall(wkt2), geometry2.toSymbolReference())),
                            p.join(INNER,
                                    p.values(wkt1, wkt2),
                                    p.values(geometry1, geometry2)));
                })
                .matches(
                        spatialJoin(
                                new Logical(AND, ImmutableList.of(new Call(ST_CONTAINS, ImmutableList.of(new Reference(GEOMETRY, "st_geometryfromtext"), new Reference(GEOMETRY, "geometry1"))), new Call(ST_CONTAINS, ImmutableList.of(new Call(ST_GEOMETRY_FROM_TEXT, ImmutableList.of(new Reference(VARCHAR, "wkt2"))), new Reference(GEOMETRY, "geometry2"))))),
                                project(ImmutableMap.of("st_geometryfromtext", expression(new Call(ST_GEOMETRY_FROM_TEXT, ImmutableList.of(new Reference(VARCHAR, "wkt1"))))),
                                        values(ImmutableMap.of("wkt1", 0, "wkt2", 1))),
                                values(ImmutableMap.of("geometry1", 0, "geometry2", 1))));
    }

    @Test
    public void testLargerRightSideBecomesProbe()
    {
        assertContainsJoin(
                assertRuleApplication()
                        .overrideStats("left", rowCount(10))
                        .overrideStats("right", rowCount(1000)),
                true);
    }

    @Test
    public void testKeepsOrderWithoutSizeEstimate()
    {
        assertContainsJoin(
                assertRuleApplication()
                        .overrideStats("left", PlanNodeStatsEstimate.unknown())
                        .overrideStats("right", rowCount(1000)),
                false);
    }

    @Test
    public void testKeepsOrderWithoutAutomaticJoinDistribution()
    {
        assertContainsJoin(
                assertRuleApplication()
                        .setSystemProperty(JOIN_DISTRIBUTION_TYPE, BROADCAST.name())
                        .overrideStats("left", rowCount(10))
                        .overrideStats("right", rowCount(1000)),
                false);
    }

    @Test
    public void testKeepsOrderWhenRightSideIsLessThanTwiceAsLarge()
    {
        assertContainsJoin(
                assertRuleApplication()
                        .overrideStats("left", rowCount(1000))
                        .overrideStats("right", rowCount(1500)),
                false);
    }

    @Test
    public void testFlipsWhenOnlyFlippedJoinIsEligible()
    {
        assertRuleApplication()
                .on(p -> {
                    Symbol a = p.symbol("a", GEOMETRY);
                    Symbol b = p.symbol("b", GEOMETRY);
                    Symbol radius = p.symbol("radius", DOUBLE);
                    return p.filter(
                            comparison(LESS_THAN_OR_EQUAL, distanceCall(a.toSymbolReference(), b.toSymbolReference()), radius.toSymbolReference()),
                            p.join(INNER,
                                    p.values(new PlanNodeId("left"), a, radius),
                                    p.values(new PlanNodeId("right"), b)));
                })
                .matches(
                        spatialJoin(
                                comparison(LESS_THAN_OR_EQUAL, new Call(ST_DISTANCE, ImmutableList.of(new Reference(GEOMETRY, "a"), new Reference(GEOMETRY, "b"))), new Reference(DOUBLE, "radius")),
                                values(ImmutableMap.of("b", 0)),
                                values(ImmutableMap.of("a", 0, "radius", 1))));

        assertRuleApplication()
                .setSystemProperty(JOIN_DISTRIBUTION_TYPE, BROADCAST.name())
                .on(p -> {
                    Symbol a = p.symbol("a", GEOMETRY);
                    Symbol b = p.symbol("b", GEOMETRY);
                    Symbol radius = p.symbol("radius", DOUBLE);
                    return p.filter(
                            comparison(LESS_THAN_OR_EQUAL, distanceCall(a.toSymbolReference(), b.toSymbolReference()), radius.toSymbolReference()),
                            p.join(INNER,
                                    p.values(new PlanNodeId("left"), a, radius),
                                    p.values(new PlanNodeId("right"), b)));
                })
                .doesNotFire();
    }

    @Test
    public void testPrefersSmallerBuildSideOverFirstCondition()
    {
        assertRuleApplication()
                .overrideStats("left", rowCount(10))
                .overrideStats("right", rowCount(1000))
                .on(p -> {
                    Symbol aPoint = p.symbol("a_point", GEOMETRY);
                    Symbol aShape = p.symbol("a_shape", GEOMETRY);
                    Symbol bPoint = p.symbol("b_point", GEOMETRY);
                    Symbol bShape = p.symbol("b_shape", GEOMETRY);
                    Symbol bRadius = p.symbol("b_radius", DOUBLE);
                    return p.filter(
                            Logical.and(
                                    comparison(LESS_THAN_OR_EQUAL, distanceCall(aPoint.toSymbolReference(), bPoint.toSymbolReference()), bRadius.toSymbolReference()),
                                    comparison(LESS_THAN_OR_EQUAL, distanceCall(aShape.toSymbolReference(), bShape.toSymbolReference()), new Constant(DOUBLE, 1000.0))),
                            p.join(INNER,
                                    p.values(new PlanNodeId("left"), aPoint, aShape),
                                    p.values(new PlanNodeId("right"), bPoint, bShape, bRadius)));
                })
                .matches(
                        spatialJoin(
                                new Logical(AND, ImmutableList.of(
                                        comparison(LESS_THAN_OR_EQUAL, new Call(ST_DISTANCE, ImmutableList.of(new Reference(GEOMETRY, "a_point"), new Reference(GEOMETRY, "b_point"))), new Reference(DOUBLE, "b_radius")),
                                        comparison(LESS_THAN_OR_EQUAL, new Call(ST_DISTANCE, ImmutableList.of(new Reference(GEOMETRY, "a_shape"), new Reference(GEOMETRY, "b_shape"))), new Reference(DOUBLE, "radius")))),
                                values(ImmutableMap.of("b_point", 0, "b_shape", 1, "b_radius", 2)),
                                project(ImmutableMap.of("radius", expression(new Constant(DOUBLE, 1000.0))),
                                        values(ImmutableMap.of("a_point", 0, "a_shape", 1)))));
    }

    @Test
    public void testKeepsOrderWhenRadiusComesFromRightSide()
    {
        assertRuleApplication()
                .overrideStats("left", rowCount(10))
                .overrideStats("right", rowCount(1000))
                .on(p -> {
                    Symbol a = p.symbol("a", GEOMETRY);
                    Symbol b = p.symbol("b", GEOMETRY);
                    Symbol radius = p.symbol("radius", DOUBLE);
                    return p.filter(
                            comparison(LESS_THAN_OR_EQUAL, distanceCall(a.toSymbolReference(), b.toSymbolReference()), radius.toSymbolReference()),
                            p.join(INNER,
                                    p.values(new PlanNodeId("left"), a),
                                    p.values(new PlanNodeId("right"), b, radius)));
                })
                .matches(
                        spatialJoin(
                                comparison(LESS_THAN_OR_EQUAL, new Call(ST_DISTANCE, ImmutableList.of(new Reference(GEOMETRY, "a"), new Reference(GEOMETRY, "b"))), new Reference(DOUBLE, "radius")),
                                values(ImmutableMap.of("a", 0)),
                                values(ImmutableMap.of("b", 0, "radius", 1))));
    }

    @Test
    public void testLargerRightSideBecomesProbeWithConstantRadius()
    {
        assertRuleApplication()
                .overrideStats("left", rowCount(10))
                .overrideStats("right", rowCount(1000))
                .on(p -> {
                    Symbol a = p.symbol("a", GEOMETRY);
                    Symbol b = p.symbol("b", GEOMETRY);
                    return p.filter(
                            comparison(LESS_THAN_OR_EQUAL, distanceCall(a.toSymbolReference(), b.toSymbolReference()), new Constant(DOUBLE, 5.0)),
                            p.join(INNER,
                                    p.values(new PlanNodeId("left"), a),
                                    p.values(new PlanNodeId("right"), b)));
                })
                .matches(
                        spatialJoin(
                                comparison(LESS_THAN_OR_EQUAL, new Call(ST_DISTANCE, ImmutableList.of(new Reference(GEOMETRY, "a"), new Reference(GEOMETRY, "b"))), new Reference(DOUBLE, "radius")),
                                values(ImmutableMap.of("b", 0)),
                                project(ImmutableMap.of("radius", expression(new Constant(DOUBLE, 5.0))),
                                        values(ImmutableMap.of("a", 0)))));
    }

    @Test
    public void testLargerRightSideBecomesProbeWithResidualFilter()
    {
        assertRuleApplication()
                .overrideStats("left", rowCount(10))
                .overrideStats("right", rowCount(1000))
                .on(p -> {
                    Symbol a = p.symbol("a", GEOMETRY);
                    Symbol b = p.symbol("b", GEOMETRY);
                    Symbol name1 = p.symbol("name_1", VARCHAR);
                    Symbol name2 = p.symbol("name_2", VARCHAR);
                    return p.filter(
                            Logical.and(
                                    comparison(NOT_EQUAL, name1.toSymbolReference(), name2.toSymbolReference()),
                                    containsCall(a.toSymbolReference(), b.toSymbolReference())),
                            p.join(INNER,
                                    p.values(new PlanNodeId("left"), a, name1),
                                    p.values(new PlanNodeId("right"), b, name2)));
                })
                .matches(
                        spatialJoin(
                                new Logical(AND, ImmutableList.of(comparison(NOT_EQUAL, new Reference(VARCHAR, "name_1"), new Reference(VARCHAR, "name_2")), new Call(ST_CONTAINS, ImmutableList.of(new Reference(GEOMETRY, "a"), new Reference(GEOMETRY, "b"))))),
                                values(ImmutableMap.of("b", 0, "name_2", 1)),
                                values(ImmutableMap.of("a", 0, "name_1", 1))));
    }

    private void assertContainsJoin(RuleBuilder ruleBuilder, boolean flipped)
    {
        PlanMatchPattern probe = values(ImmutableMap.of("a", 0));
        PlanMatchPattern build = values(ImmutableMap.of("b", 0));
        if (flipped) {
            probe = values(ImmutableMap.of("b", 0));
            build = values(ImmutableMap.of("a", 0));
        }
        ruleBuilder
                .on(p -> {
                    Symbol a = p.symbol("a", GEOMETRY);
                    Symbol b = p.symbol("b", GEOMETRY);
                    return p.filter(
                            containsCall(a.toSymbolReference(), b.toSymbolReference()),
                            p.join(INNER,
                                    p.values(new PlanNodeId("left"), a),
                                    p.values(new PlanNodeId("right"), b)));
                })
                .matches(
                        spatialJoin(
                                new Call(ST_CONTAINS, ImmutableList.of(new Reference(GEOMETRY, "a"), new Reference(GEOMETRY, "b"))),
                                probe,
                                build));
    }

    private static PlanNodeStatsEstimate rowCount(double rows)
    {
        return PlanNodeStatsEstimate.builder()
                .setOutputRowCount(rows)
                .build();
    }

    private RuleBuilder assertRuleApplication()
    {
        RuleTester tester = tester();
        return tester.assertThat(new ExtractSpatialInnerJoin(tester.getPlannerContext(), tester.getSplitManager(), tester.getPageSourceManager()));
    }
}
