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
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.ExceededMemoryLimitException;
import io.trino.RowPagesBuilder;
import io.trino.geospatial.KdbTree;
import io.trino.geospatial.KdbTreeUtils;
import io.trino.geospatial.Rectangle;
import io.trino.operator.Driver;
import io.trino.operator.DriverContext;
import io.trino.operator.Operator;
import io.trino.operator.OperatorFactory;
import io.trino.operator.PagesIndex;
import io.trino.operator.PagesIndex.TestingFactory;
import io.trino.operator.PagesSpatialIndex;
import io.trino.operator.PagesSpatialIndexFactory;
import io.trino.operator.PipelineContext;
import io.trino.operator.SpatialIndexBuilderOperator.SpatialIndexBuilderOperatorFactory;
import io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate;
import io.trino.operator.SpatialJoinOperator.SpatialJoinOperatorFactory;
import io.trino.operator.TaskContext;
import io.trino.operator.ValuesOperator;
import io.trino.operator.join.InternalJoinFilterFunction;
import io.trino.operator.join.StandardJoinFilterFunction;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.sql.gen.JoinFilterFunctionCompiler;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.SpatialJoinNode.Type;
import io.trino.testing.MaterializedResult;
import io.trino.testing.TestingTaskContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.LinearRing;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalInt;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicInteger;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.geospatial.KdbTree.Node.newInternal;
import static io.trino.geospatial.KdbTree.Node.newLeaf;
import static io.trino.operator.OperatorAssertion.assertOperatorEquals;
import static io.trino.operator.OperatorAssertion.toPages;
import static io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate.BUILD_CONTAINS_PROBE;
import static io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate.BUILD_WITHIN_PROBE;
import static io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate.DISTANCE_FROM_BUILD_LESS_THAN_OR_EQUAL;
import static io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate.INTERSECTS;
import static io.trino.plugin.geospatial.GeoFunctions.stGeometryFromText;
import static io.trino.plugin.geospatial.GeoFunctions.stPoint;
import static io.trino.plugin.geospatial.GeoFunctions.stSetSrid;
import static io.trino.plugin.geospatial.GeometryType.GEOMETRY;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.plan.SpatialJoinNode.Type.INNER;
import static io.trino.sql.planner.plan.SpatialJoinNode.Type.LEFT;
import static io.trino.testing.MaterializedResult.resultBuilder;
import static java.util.Collections.emptyIterator;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
public class TestSpatialJoinOperator
{
    private static final Slice KDB_TREE_JSON = KdbTreeUtils.toJson(
            new KdbTree(newInternal(new Rectangle(-2, -2, 15, 15),
                    newInternal(new Rectangle(-2, -2, 6, 15),
                            newLeaf(new Rectangle(-2, -2, 6, 1), 1),
                            newLeaf(new Rectangle(-2, 1, 6, 15), 2)),
                    newLeaf(new Rectangle(6, -2, 15, 15), 0))));

    //  2 intersecting polygons: A and B
    private static final Geometry POLYGON_A = stGeometryFromText(Slices.utf8Slice("POLYGON ((0 0, -0.5 2.5, 0 5, 2.5 5.5, 5 5, 5.5 2.5, 5 0, 2.5 -0.5, 0 0))"));
    private static final Geometry POLYGON_B = stGeometryFromText(Slices.utf8Slice("POLYGON ((4 4, 3.5 7, 4 10, 7 10.5, 10 10, 10.5 7, 10 4, 7 3.5, 4 4))"));

    // A set of points: X in A, Y in A and B, Z in B, W outside of A and B
    private static final Geometry POINT_X = stPoint(1, 1);
    private static final Geometry POINT_Y = stPoint(4.5, 4.5);
    private static final Geometry POINT_Z = stPoint(6, 6);
    private static final Geometry POINT_W = stPoint(20, 20);
    private static final long TEST_SRID = 4326;
    private static final long OTHER_TEST_SRID = 3857;

    private ExecutorService executor;
    private ScheduledExecutorService scheduledExecutor;

    @BeforeEach
    public void setUp()
    {
        // Before/AfterMethod is chosen here because the executor needs to be shutdown
        // after every single test case to terminate outstanding threads, if any.

        // The line below is the same as newCachedThreadPool(daemonThreadsNamed(...)) except RejectionExecutionHandler.
        // RejectionExecutionHandler is set to DiscardPolicy (instead of the default AbortPolicy) here.
        // Otherwise, a large number of RejectedExecutionException will flood logging, resulting in Travis failure.
        executor = new ThreadPoolExecutor(
                0,
                Integer.MAX_VALUE,
                60L,
                SECONDS,
                new SynchronousQueue<>(),
                daemonThreadsNamed("test-executor-%s"),
                new ThreadPoolExecutor.DiscardPolicy());
        scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));
    }

    @AfterEach
    public void tearDown()
    {
        executor.shutdownNow();
        scheduledExecutor.shutdownNow();
    }

    @Test
    public void testSpatialJoin()
    {
        TaskContext taskContext = createTaskContext();
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(POLYGON_A, "A")
                .row(null, "null")
                .pageBreak()
                .row(POLYGON_B, "B");

        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(POINT_X, "x")
                .row(null, "null")
                .row(POINT_Y, "y")
                .pageBreak()
                .row(POINT_Z, "z")
                .pageBreak()
                .row(POINT_W, "w");

        MaterializedResult expected = resultBuilder(ImmutableList.of(VARCHAR, VARCHAR))
                .row("x", "A")
                .row("y", "A")
                .row("y", "B")
                .row("z", "B")
                .build();

        assertSpatialJoin(taskContext, INNER, buildPages, probePages, expected);
    }

    @Test
    public void testSpatialJoinUsesPlanarIndexForZValues()
    {
        TaskContext taskContext = createTaskContext();
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(srid("POLYGON Z ((0 0 1, 0 5 2, 5 5 3, 5 0 4, 0 0 1))"), "A")
                .row(srid("POLYGON Z ((4 4 10, 4 10 20, 10 10 30, 10 4 40, 4 4 10))"), "B");

        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(srid("POINT Z (1 1 99)"), "x")
                .row(srid("POINT Z (4.5 4.5 -7)"), "y")
                .row(srid("POINT Z (6 6 123)"), "z")
                .row(srid("POINT Z (20 20 0)"), "w");

        MaterializedResult expected = resultBuilder(ImmutableList.of(VARCHAR, VARCHAR))
                .row("x", "A")
                .row("y", "A")
                .row("y", "B")
                .row("z", "B")
                .build();

        assertSpatialJoin(taskContext, INNER, buildPages, probePages, expected);
    }

    @Test
    public void testSpatialJoinValidatesSridsBeforePruning()
    {
        TaskContext taskContext = createTaskContext();
        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();

        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(srid("POLYGON ((0 0, 0 5, 5 5, 5 0, 0 0))"), "A");
        PagesSpatialIndexFactory pagesSpatialIndexFactory = buildIndex(driverContext, BUILD_CONTAINS_PROBE, OptionalInt.empty(), Optional.empty(), buildPages);

        MaterializedResult expected = resultBuilder(ImmutableList.of(VARCHAR, VARCHAR)).build();
        RowPagesBuilder mismatchedProbePages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(srid("POINT (20 20)", OTHER_TEST_SRID), "w");
        OperatorFactory mismatchedProbeJoinOperatorFactory = new SpatialJoinOperatorFactory(3, new PlanNodeId("test"), INNER, mismatchedProbePages.getTypes(), Ints.asList(1), 0, OptionalInt.empty(), pagesSpatialIndexFactory);
        assertThatThrownBy(() -> assertOperatorEquals(mismatchedProbeJoinOperatorFactory, driverContext, mismatchedProbePages.build(), expected))
                .isInstanceOf(TrinoException.class)
                .hasMessageMatching("SRID mismatch: (4326 vs 3857|3857 vs 4326)");
    }

    @Test
    public void testSpatialJoinAllowsZeroSridProbeForMixedBuildSrids()
    {
        TaskContext taskContext = createTaskContext();

        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(srid("POLYGON ((0 0, 0 5, 5 5, 5 0, 0 0))", TEST_SRID), "A")
                .row(srid("POLYGON ((10 10, 10 15, 15 15, 15 10, 10 10))", OTHER_TEST_SRID), "B");

        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(stPoint(1, 1), "x")
                .row(stPoint(11, 11), "y");
        MaterializedResult expected = resultBuilder(ImmutableList.of(VARCHAR, VARCHAR))
                .row("x", "A")
                .row("y", "B")
                .build();

        assertSpatialJoin(taskContext, INNER, buildPages, probePages, expected);
    }

    @Test
    public void testSpatialJoinRejectsNonZeroProbeForMixedBuildSrids()
    {
        TaskContext taskContext = createTaskContext();
        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();

        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(srid("POLYGON ((0 0, 0 5, 5 5, 5 0, 0 0))", TEST_SRID), "A")
                .row(srid("POLYGON ((10 10, 10 15, 15 15, 15 10, 10 10))", OTHER_TEST_SRID), "B");
        PagesSpatialIndexFactory pagesSpatialIndexFactory = buildIndex(driverContext, BUILD_CONTAINS_PROBE, OptionalInt.empty(), Optional.empty(), buildPages);

        MaterializedResult expected = resultBuilder(ImmutableList.of(VARCHAR, VARCHAR)).build();
        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(srid("POINT (20 20)", TEST_SRID), "w");
        OperatorFactory joinOperatorFactory = new SpatialJoinOperatorFactory(4, new PlanNodeId("test"), INNER, probePages.getTypes(), Ints.asList(1), 0, OptionalInt.empty(), pagesSpatialIndexFactory);

        assertThatThrownBy(() -> assertOperatorEquals(joinOperatorFactory, driverContext, probePages.build(), expected))
                .isInstanceOf(TrinoException.class)
                .hasMessageMatching("SRID mismatch: (4326 vs 3857|3857 vs 4326)");
    }

    @Test
    public void testSpatialJoinAllowsNonZeroProbeForZeroSridBuild()
    {
        TaskContext taskContext = createTaskContext();
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(stGeometryFromText(Slices.utf8Slice("POLYGON ((0 0, 0 5, 5 5, 5 0, 0 0))")), "A");
        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(srid("POINT (1 1)", TEST_SRID), "x");
        MaterializedResult expected = resultBuilder(ImmutableList.of(VARCHAR, VARCHAR))
                .row("x", "A")
                .build();

        assertSpatialJoin(taskContext, INNER, buildPages, probePages, expected);
    }

    @Test
    public void testSpatialLeftJoin()
    {
        TaskContext taskContext = createTaskContext();
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(POLYGON_A, "A")
                .row(null, "null")
                .pageBreak()
                .row(POLYGON_B, "B");

        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(POINT_X, "x")
                .row(null, "null")
                .row(POINT_Y, "y")
                .pageBreak()
                .row(POINT_Z, "z")
                .pageBreak()
                .row(POINT_W, "w");
        MaterializedResult expected = resultBuilder(ImmutableList.of(VARCHAR, VARCHAR))
                .row("x", "A")
                .row("null", null)
                .row("y", "A")
                .row("y", "B")
                .row("z", "B")
                .row("w", null)
                .build();

        assertSpatialJoin(taskContext, LEFT, buildPages, probePages, expected);
    }

    private void assertSpatialJoin(TaskContext taskContext, Type joinType, RowPagesBuilder buildPages, RowPagesBuilder probePages, MaterializedResult expected)
    {
        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
        PagesSpatialIndexFactory pagesSpatialIndexFactory = buildIndex(driverContext, BUILD_CONTAINS_PROBE, OptionalInt.empty(), Optional.empty(), buildPages);
        OperatorFactory joinOperatorFactory = new SpatialJoinOperatorFactory(2, new PlanNodeId("test"), joinType, probePages.getTypes(), Ints.asList(1), 0, OptionalInt.empty(), pagesSpatialIndexFactory);
        assertOperatorEquals(joinOperatorFactory, driverContext, probePages.build(), expected);
    }

    @Test
    public void testEmptyBuild()
    {
        TaskContext taskContext = createTaskContext();
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR));

        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(POINT_X, "x")
                .row(null, "null")
                .row(POINT_Y, "y")
                .pageBreak()
                .row(POINT_Z, "z")
                .pageBreak()
                .row(POINT_W, "w");

        MaterializedResult expected = resultBuilder(ImmutableList.of(VARCHAR, VARCHAR)).build();

        assertSpatialJoin(taskContext, INNER, buildPages, probePages, expected);
    }

    @Test
    public void testEmptyBuildLeftJoin()
    {
        TaskContext taskContext = createTaskContext();
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR));

        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(POINT_X, "x")
                .row(null, "null")
                .row(POINT_Y, "y")
                .pageBreak()
                .row(POINT_Z, "z")
                .pageBreak()
                .row(POINT_W, "w");

        MaterializedResult expected = resultBuilder(ImmutableList.of(VARCHAR, VARCHAR))
                .row("x", null)
                .row("null", null)
                .row("y", null)
                .row("z", null)
                .row("w", null)
                .build();

        assertSpatialJoin(taskContext, LEFT, buildPages, probePages, expected);
    }

    @Test
    public void testEmptyProbe()
    {
        TaskContext taskContext = createTaskContext();
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(POLYGON_A, "A")
                .row(null, "null")
                .pageBreak()
                .row(POLYGON_B, "B");

        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR));

        MaterializedResult expected = resultBuilder(ImmutableList.of(VARCHAR, VARCHAR)).build();

        assertSpatialJoin(taskContext, INNER, buildPages, probePages, expected);
    }

    @Test
    public void testYield()
    {
        // create a filter function that yields for every probe match
        // verify we will yield #match times totally

        TaskContext taskContext = createTaskContext();
        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();

        // force a yield for every match
        AtomicInteger filterFunctionCalls = new AtomicInteger();
        InternalJoinFilterFunction filterFunction = new TestInternalJoinFilterFunction(
                (_, _, _, _) -> {
                    filterFunctionCalls.incrementAndGet();
                    driverContext.getYieldSignal().forceYieldForTesting();
                    return true;
                });

        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(POLYGON_A, "A")
                .pageBreak()
                .row(POLYGON_B, "B");
        PagesSpatialIndexFactory pagesSpatialIndexFactory = buildIndex(driverContext, BUILD_CONTAINS_PROBE, OptionalInt.empty(), Optional.of(filterFunction), buildPages);

        // 10 points in polygon A (x0...x9)
        // 10 points in polygons A and B (y0...y9)
        // 10 points in polygon B (z0...z9)
        // 40 total matches
        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR));
        for (int i = 0; i < 10; i++) {
            probePages.row(stPoint(1 + 0.1 * i, 1 + 0.1 * i), "x" + i);
        }
        for (int i = 0; i < 10; i++) {
            probePages.row(stPoint(4.5 + 0.01 * i, 4.5 + 0.01 * i), "y" + i);
        }
        for (int i = 0; i < 10; i++) {
            probePages.row(stPoint(6 + 0.1 * i, 6 + 0.1 * i), "z" + i);
        }
        Page probeInput = probePages.buildPage();

        OperatorFactory joinOperatorFactory = new SpatialJoinOperatorFactory(2, new PlanNodeId("test"), INNER, probePages.getTypes(), Ints.asList(1), 0, OptionalInt.empty(), pagesSpatialIndexFactory);

        Operator operator = joinOperatorFactory.createOperator(driverContext);
        assertThat(operator.needsInput()).isTrue();
        operator.addInput(probeInput);
        operator.finish();

        // we will yield 40 times due to filterFunction
        for (int i = 0; i < 40; i++) {
            assertThat(operator.getOutput()).isNull();
            assertThat(filterFunctionCalls.get())
                    .describedAs("Expected join to stop processing (yield) after calling filter function once")
                    .isEqualTo(i + 1);
            driverContext.getYieldSignal().resetYieldForTesting();
        }
        Page output = operator.getOutput();
        assertThat(output).isNotNull();

        // make sure we have 40 matches
        assertThat(output.getPositionCount()).isEqualTo(40);
    }

    @Test
    public void testDuplicateProbeFactory()
            throws Exception
    {
        testDuplicateProbeFactory(true);
        testDuplicateProbeFactory(false);
    }

    private void testDuplicateProbeFactory(boolean createSecondaryOperators)
            throws Exception
    {
        TaskContext taskContext = createTaskContext();
        PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
        DriverContext probeDriver = pipelineContext.addDriverContext();
        DriverContext buildDriver = pipelineContext.addDriverContext();

        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR, DOUBLE))
                .row(stPoint(0, 0), "0_0", 1.5);
        PagesSpatialIndexFactory pagesSpatialIndexFactory = buildIndex(buildDriver, DISTANCE_FROM_BUILD_LESS_THAN_OR_EQUAL, OptionalInt.of(2), Optional.empty(), buildPages);

        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(stPoint(0, 1), "0_1");
        OperatorFactory firstFactory = new SpatialJoinOperatorFactory(2, new PlanNodeId("test"), INNER, probePages.getTypes(), Ints.asList(1), 0, OptionalInt.empty(), pagesSpatialIndexFactory);

        for (int i = 0; i < 3; i++) {
            DriverContext secondDriver = pipelineContext.addDriverContext();
            OperatorFactory secondFactory = firstFactory.duplicate();
            if (createSecondaryOperators) {
                try (Operator secondOperator = secondFactory.createOperator(secondDriver)) {
                    assertThat(toPages(secondOperator, emptyIterator())).isEqualTo(ImmutableList.of());
                }
            }
            secondFactory.noMoreOperators();
        }

        MaterializedResult expected = resultBuilder(ImmutableList.of(VARCHAR, VARCHAR))
                .row("0_1", "0_0")
                .build();
        assertOperatorEquals(firstFactory, probeDriver, probePages.build(), expected);
    }

    @Test
    public void testProbeBlockedUntilIndexIsBuilt()
            throws Exception
    {
        TaskContext taskContext = createTaskContext();
        PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
        DriverContext buildDriverContext = pipelineContext.addDriverContext();

        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(POLYGON_A, "A");
        ValuesOperator.ValuesOperatorFactory valuesOperatorFactory = new ValuesOperator.ValuesOperatorFactory(0, new PlanNodeId("test"), buildPages.build());
        SpatialIndexBuilderOperatorFactory buildOperatorFactory = new SpatialIndexBuilderOperatorFactory(
                1,
                new PlanNodeId("test"),
                buildPages.getTypes(),
                Ints.asList(1),
                0,
                true,
                OptionalInt.empty(),
                OptionalDouble.empty(),
                OptionalInt.empty(),
                BUILD_CONTAINS_PROBE,
                Optional.empty(),
                Optional.empty(),
                10_000,
                new TestingFactory(false));
        Driver buildDriver = Driver.createDriver(
                buildDriverContext,
                valuesOperatorFactory.createOperator(buildDriverContext),
                buildOperatorFactory.createOperator(buildDriverContext));

        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR));
        OperatorFactory joinOperatorFactory = new SpatialJoinOperatorFactory(2, new PlanNodeId("test"), INNER, probePages.getTypes(), Ints.asList(1), 0, OptionalInt.empty(), buildOperatorFactory.getPagesSpatialIndexFactory());
        try (Operator probeOperator = joinOperatorFactory.createOperator(pipelineContext.addDriverContext());
                Operator finishingProbeOperator = joinOperatorFactory.createOperator(pipelineContext.addDriverContext())) {
            ListenableFuture<Void> probeBlocked = probeOperator.isBlocked();
            assertThat(probeBlocked.isDone()).isFalse();
            assertThat(probeOperator.needsInput()).isFalse();

            finishingProbeOperator.finish();
            assertThat(finishingProbeOperator.isBlocked().isDone()).isTrue();
            assertThat(finishingProbeOperator.getOutput()).isNull();
            assertThat(finishingProbeOperator.isFinished()).isTrue();

            while (!probeOperator.isBlocked().isDone()) {
                buildDriver.processUntilBlocked();
            }
            assertThat(probeBlocked.isDone()).isTrue();
            assertThat(probeOperator.needsInput()).isTrue();
        }
        joinOperatorFactory.noMoreOperators();
        runDriverInThread(executor, buildDriver);
    }

    @Test
    public void testBuildOverMemoryLimitFailsWhileAddingInput()
            throws Exception
    {
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(POLYGON_A, "A")
                .row(POLYGON_B, "B");
        Page buildPage = buildPages.buildPage();
        PagesIndex pagesIndex = new TestingFactory(false).newPagesIndex(buildPages.getTypes(), 10_000);
        pagesIndex.addPage(buildPage);

        // The limit fits the pages index and leaves no room for the R-tree
        DataSize memoryLimit = pagesIndex.getEstimatedSize();
        DriverContext driverContext = TestingTaskContext.createTaskContext(executor, scheduledExecutor, TEST_SESSION, memoryLimit)
                .addPipelineContext(0, true, true, false)
                .addDriverContext();
        try (Operator buildOperator = createBuildOperator(buildPages, false, driverContext)) {
            assertThatThrownBy(() -> buildOperator.addInput(buildPage))
                    .isInstanceOf(ExceededMemoryLimitException.class);
        }
    }

    @Test
    public void testDiscardedGeometryBlocksAreNotStored()
            throws Exception
    {
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(POLYGON_A, "A")
                .row(POLYGON_B, "B");
        Page buildPage = buildPages.buildPage();
        Block nullGeometryBlock = RunLengthEncodedBlock.create(GEOMETRY.createNullBlock(), buildPage.getPositionCount());

        assertThat(memoryReservedByInput(buildPages, false) - memoryReservedByInput(buildPages, true))
                .isEqualTo(buildPage.getBlock(0).getRetainedSizeInBytes() - nullGeometryBlock.getRetainedSizeInBytes());
    }

    private long memoryReservedByInput(RowPagesBuilder buildPages, boolean discardGeometryBlocks)
            throws Exception
    {
        DriverContext driverContext = createTaskContext().addPipelineContext(0, true, true, false).addDriverContext();
        try (Operator buildOperator = createBuildOperator(buildPages, discardGeometryBlocks, driverContext)) {
            buildOperator.addInput(buildPages.buildPage());
            return driverContext.getMemoryUsage();
        }
    }

    private static Operator createBuildOperator(RowPagesBuilder buildPages, boolean discardGeometryBlocks, DriverContext driverContext)
    {
        SpatialIndexBuilderOperatorFactory buildOperatorFactory = new SpatialIndexBuilderOperatorFactory(
                0,
                new PlanNodeId("test"),
                buildPages.getTypes(),
                Ints.asList(1),
                0,
                discardGeometryBlocks,
                OptionalInt.empty(),
                OptionalDouble.empty(),
                OptionalInt.empty(),
                BUILD_CONTAINS_PROBE,
                Optional.empty(),
                Optional.empty(),
                10_000,
                new TestingFactory(false));
        return buildOperatorFactory.createOperator(driverContext);
    }

    @Test
    public void testDistanceQuery()
    {
        TaskContext taskContext = createTaskContext();
        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();

        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR, DOUBLE))
                .row(stPoint(0, 0), "0_0", 1.5)
                .row(null, "null", 1.5)
                .row(stPoint(1, 0), "1_0", 1.5)
                .pageBreak()
                .row(stPoint(3, 0), "3_0", 1.5)
                .pageBreak()
                .row(stPoint(10, 0), "10_0", 1.5);
        PagesSpatialIndexFactory pagesSpatialIndexFactory = buildIndex(driverContext, DISTANCE_FROM_BUILD_LESS_THAN_OR_EQUAL, OptionalInt.of(2), Optional.empty(), buildPages);

        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(stPoint(0, 1), "0_1")
                .row(null, "null")
                .row(stPoint(1, 1), "1_1")
                .pageBreak()
                .row(stPoint(3, 1), "3_1")
                .pageBreak()
                .row(stPoint(10, 1), "10_1");
        OperatorFactory joinOperatorFactory = new SpatialJoinOperatorFactory(2, new PlanNodeId("test"), INNER, probePages.getTypes(), Ints.asList(1), 0, OptionalInt.empty(), pagesSpatialIndexFactory);

        MaterializedResult expected = resultBuilder(ImmutableList.of(VARCHAR, VARCHAR))
                .row("0_1", "0_0")
                .row("0_1", "1_0")
                .row("1_1", "0_0")
                .row("1_1", "1_0")
                .row("3_1", "3_0")
                .row("10_1", "10_0")
                .build();

        assertOperatorEquals(joinOperatorFactory, driverContext, probePages.build(), expected);
    }

    @Test
    public void testDistanceQueryUsesPlanarIndexForZValues()
    {
        TaskContext taskContext = createTaskContext();
        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();

        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR, DOUBLE))
                .row(srid("POINT Z (0 0 100)"), "0_0", 1.5)
                .row(srid("POINT Z (1 0 200)"), "1_0", 1.5)
                .row(srid("POINT Z (3 0 300)"), "3_0", 1.5)
                .row(srid("POINT Z (10 0 400)"), "10_0", 1.5);
        PagesSpatialIndexFactory pagesSpatialIndexFactory = buildIndex(driverContext, DISTANCE_FROM_BUILD_LESS_THAN_OR_EQUAL, OptionalInt.of(2), Optional.empty(), buildPages);

        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(srid("POINT Z (0 1 -100)"), "0_1")
                .row(srid("POINT Z (1 1 -200)"), "1_1")
                .row(srid("POINT Z (3 1 -300)"), "3_1")
                .row(srid("POINT Z (10 1 -400)"), "10_1");
        OperatorFactory joinOperatorFactory = new SpatialJoinOperatorFactory(2, new PlanNodeId("test"), INNER, probePages.getTypes(), Ints.asList(1), 0, OptionalInt.empty(), pagesSpatialIndexFactory);

        MaterializedResult expected = resultBuilder(ImmutableList.of(VARCHAR, VARCHAR))
                .row("0_1", "0_0")
                .row("0_1", "1_0")
                .row("1_1", "0_0")
                .row("1_1", "1_0")
                .row("3_1", "3_0")
                .row("10_1", "10_0")
                .build();

        assertOperatorEquals(joinOperatorFactory, driverContext, probePages.build(), expected);
    }

    @Test
    public void testDistributedSpatialJoin()
    {
        TaskContext taskContext = createTaskContext();
        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, true).addDriverContext();

        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR, INTEGER))
                .row(POLYGON_A, "A", 1)
                .row(POLYGON_A, "A", 2)
                .row(null, "null", null)
                .pageBreak()
                .row(POLYGON_B, "B", 0)
                .row(POLYGON_B, "B", 2);

        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR, INTEGER))
                .row(POINT_X, "x", 2)
                .row(null, "null", null)
                .row(POINT_Y, "y", 2)
                .pageBreak()
                .row(POINT_Z, "z", 0);

        MaterializedResult expected = resultBuilder(ImmutableList.of(VARCHAR, VARCHAR))
                .row("x", "A")
                .row("y", "A")
                .row("y", "B")
                .row("z", "B")
                .build();

        PagesSpatialIndexFactory pagesSpatialIndexFactory = buildIndex(driverContext, BUILD_CONTAINS_PROBE, OptionalInt.empty(), OptionalInt.of(2), Optional.of(KDB_TREE_JSON), Optional.empty(), buildPages);
        OperatorFactory joinOperatorFactory = new SpatialJoinOperatorFactory(2, new PlanNodeId("test"), INNER, probePages.getTypes(), Ints.asList(1), 0, OptionalInt.of(2), pagesSpatialIndexFactory);
        assertOperatorEquals(joinOperatorFactory, driverContext, probePages.build(), expected);
    }

    @Test
    public void testDistributedSpatialJoinUsesPlanarIndexForZValues()
    {
        TaskContext taskContext = createTaskContext();
        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, true).addDriverContext();

        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR, INTEGER))
                .row(srid("POLYGON Z ((0 0 1, 0 5 2, 5 5 3, 5 0 4, 0 0 1))"), "A", 1)
                .row(srid("POLYGON Z ((0 0 1, 0 5 2, 5 5 3, 5 0 4, 0 0 1))"), "A", 2)
                .row(srid("POLYGON Z ((4 4 10, 4 10 20, 10 10 30, 10 4 40, 4 4 10))"), "B", 0)
                .row(srid("POLYGON Z ((4 4 10, 4 10 20, 10 10 30, 10 4 40, 4 4 10))"), "B", 2);

        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR, INTEGER))
                .row(srid("POINT Z (1 1 99)"), "x", 2)
                .row(srid("POINT Z (4.5 4.5 -7)"), "y", 2)
                .row(srid("POINT Z (6 6 123)"), "z", 0);

        MaterializedResult expected = resultBuilder(ImmutableList.of(VARCHAR, VARCHAR))
                .row("x", "A")
                .row("y", "A")
                .row("y", "B")
                .row("z", "B")
                .build();

        PagesSpatialIndexFactory pagesSpatialIndexFactory = buildIndex(driverContext, BUILD_CONTAINS_PROBE, OptionalInt.empty(), OptionalInt.of(2), Optional.of(KDB_TREE_JSON), Optional.empty(), buildPages);
        OperatorFactory joinOperatorFactory = new SpatialJoinOperatorFactory(2, new PlanNodeId("test"), INNER, probePages.getTypes(), Ints.asList(1), 0, OptionalInt.of(2), pagesSpatialIndexFactory);
        assertOperatorEquals(joinOperatorFactory, driverContext, probePages.build(), expected);
    }

    @Test
    public void testDistributedSpatialSelfJoin()
    {
        TaskContext taskContext = createTaskContext();
        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, true).addDriverContext();

        RowPagesBuilder pages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR, INTEGER))
                .row(POLYGON_A, "A", 1)
                .row(POLYGON_A, "A", 2)
                .row(null, "null", null)
                .pageBreak()
                .row(POLYGON_B, "B", 0)
                .row(POLYGON_B, "B", 2);

        MaterializedResult expected = resultBuilder(ImmutableList.of(VARCHAR, VARCHAR))
                .row("A", "A")
                .row("A", "B")
                .row("B", "A")
                .row("B", "B")
                .build();

        PagesSpatialIndexFactory pagesSpatialIndexFactory = buildIndex(driverContext, INTERSECTS, OptionalInt.empty(), OptionalInt.of(2), Optional.of(KDB_TREE_JSON), Optional.empty(), pages);
        OperatorFactory joinOperatorFactory = new SpatialJoinOperatorFactory(2, new PlanNodeId("test"), INNER, pages.getTypes(), Ints.asList(1), 0, OptionalInt.of(2), pagesSpatialIndexFactory);
        assertOperatorEquals(joinOperatorFactory, driverContext, pages.build(), expected);
    }

    @Test
    public void testConcurrentProbeDriversHighVertexPolygons()
            throws Exception
    {
        GeometryFactory geometryFactory = new GeometryFactory();
        Geometry donut = geometryFactory.createPolygon(
                createCircleRing(geometryFactory, 0, 0, 10.0, 200),
                new LinearRing[] {createCircleRing(geometryFactory, 0, 0, 4.0, 100)});
        Geometry shiftedCircle = geometryFactory.createPolygon(
                createCircleRing(geometryFactory, 16, 0, 5.0, 200));

        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(donut, "donut")
                .row(shiftedCircle, "circle");

        RowPagesBuilder pointProbePages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(stPoint(7, 0), "in_donut")
                .row(stPoint(0, 0), "in_hole")
                .row(stPoint(10, 0), "on_outer_boundary")
                .row(stPoint(4, 0), "on_hole_boundary")
                .row(stPoint(16, 0), "in_circle")
                .row(stPoint(100, 100), "outside");

        assertConcurrentSpatialJoin(
                BUILD_CONTAINS_PROBE,
                buildPages,
                pointProbePages,
                resultBuilder(ImmutableList.of(VARCHAR, VARCHAR))
                        .row("in_donut", "donut")
                        .row("in_circle", "circle")
                        .build());

        assertConcurrentSpatialJoin(
                INTERSECTS,
                buildPages,
                pointProbePages,
                resultBuilder(ImmutableList.of(VARCHAR, VARCHAR))
                        .row("in_donut", "donut")
                        .row("on_outer_boundary", "donut")
                        .row("on_hole_boundary", "donut")
                        .row("in_circle", "circle")
                        .build());

        // Polygon probes go through RelateNG, and the rectangle probe through the rectangle predicates
        Geometry smallBoxInDonut = stGeometryFromText(Slices.utf8Slice("POLYGON ((5 -1, 5 1, 8 1, 8 -1, 5 -1))"));
        Geometry hugeBox = stGeometryFromText(Slices.utf8Slice("POLYGON ((-30 -30, -30 30, 30 30, 30 -30, -30 -30))"));
        RowPagesBuilder polygonProbePages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(smallBoxInDonut, "box")
                .row(hugeBox, "huge");

        assertConcurrentSpatialJoin(
                BUILD_CONTAINS_PROBE,
                buildPages,
                polygonProbePages,
                resultBuilder(ImmutableList.of(VARCHAR, VARCHAR))
                        .row("box", "donut")
                        .build());

        assertConcurrentSpatialJoin(
                BUILD_WITHIN_PROBE,
                buildPages,
                polygonProbePages,
                resultBuilder(ImmutableList.of(VARCHAR, VARCHAR))
                        .row("huge", "donut")
                        .row("huge", "circle")
                        .build());
    }

    @Test
    public void testPointBuildPolygonProbe()
    {
        TaskContext taskContext = createTaskContext();
        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();

        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(stPoint(2, 2), "inside")
                .row(stPoint(5, 5), "on_edge")
                .row(stPoint(8, 8), "outside");
        // The probe with a NaN vertex is not located; RelateNG skips its NaN edge
        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(stGeometryFromText(Slices.utf8Slice("POLYGON ((0 0, 10 0, 0 10, 0 0))")), "triangle")
                .row(stGeometryFromText(Slices.utf8Slice("POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))")), "square")
                .row(stGeometryFromText(Slices.utf8Slice("MULTIPOLYGON (((0 0, 1 0, NaN 0.5, 1 1, 0 1, 0 0)), ((7 7, 9 7, 9 9, 7 9, 7 7)))")), "nan");

        OperatorFactory withinFactory = new SpatialJoinOperatorFactory(
                2,
                new PlanNodeId("test"),
                INNER,
                probePages.getTypes(),
                Ints.asList(1),
                0,
                OptionalInt.empty(),
                buildIndex(driverContext, BUILD_WITHIN_PROBE, OptionalInt.empty(), Optional.empty(), buildPages));
        assertOperatorEquals(withinFactory, driverContext, probePages.build(), resultBuilder(ImmutableList.of(VARCHAR, VARCHAR))
                .row("triangle", "inside")
                .row("square", "inside")
                .row("square", "on_edge")
                .row("square", "outside")
                .row("nan", "outside")
                .build());

        DriverContext intersectsDriverContext = createTaskContext().addPipelineContext(0, true, true, false).addDriverContext();
        OperatorFactory intersectsFactory = new SpatialJoinOperatorFactory(
                2,
                new PlanNodeId("test"),
                INNER,
                probePages.getTypes(),
                Ints.asList(1),
                0,
                OptionalInt.empty(),
                buildIndex(intersectsDriverContext, INTERSECTS, OptionalInt.empty(), Optional.empty(), buildPages));
        assertOperatorEquals(intersectsFactory, intersectsDriverContext, probePages.build(), resultBuilder(ImmutableList.of(VARCHAR, VARCHAR))
                .row("triangle", "inside")
                .row("triangle", "on_edge")
                .row("square", "inside")
                .row("square", "on_edge")
                .row("square", "outside")
                .row("nan", "outside")
                .build());
    }

    @Test
    public void testPointProbeWithNaNCoordinateIsEmpty()
    {
        TaskContext taskContext = createTaskContext();
        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(POLYGON_A, "A");
        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR))
                .row(new GeometryFactory().createPoint(new Coordinate(Double.NaN, 1)), "nan")
                .row(POINT_X, "x");
        OperatorFactory joinOperatorFactory = new SpatialJoinOperatorFactory(
                2,
                new PlanNodeId("test"),
                LEFT,
                probePages.getTypes(),
                Ints.asList(1),
                0,
                OptionalInt.empty(),
                buildIndex(driverContext, INTERSECTS, OptionalInt.empty(), Optional.empty(), buildPages));
        assertOperatorEquals(joinOperatorFactory, driverContext, probePages.build(), resultBuilder(ImmutableList.of(VARCHAR, VARCHAR))
                .row("nan", null)
                .row("x", "A")
                .build());
    }

    @Test
    public void testDistributedDistanceJoinAcrossPartitions()
    {
        TaskContext taskContext = createTaskContext();
        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, true).addDriverContext();

        // Build rows are assigned to every partition their envelope expanded by the radius reaches
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR, DOUBLE, INTEGER))
                .row(stGeometryFromText(Slices.utf8Slice("POLYGON ((4 4, 5 4, 5 5, 4 5, 4 4))")), "box", 2.0, 2)
                .row(stGeometryFromText(Slices.utf8Slice("POLYGON ((4 4, 5 4, 5 5, 4 5, 4 4))")), "box", 2.0, 0)
                .row(stPoint(5.5, 5), "point", 0.9, 2)
                .row(stPoint(5.5, 5), "point", 0.9, 0);
        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR, INTEGER))
                // envelope disjoint from the box, but within its radius
                .row(stGeometryFromText(Slices.utf8Slice("POLYGON ((6.5 4.5, 7 4.5, 7 5, 6.5 5, 6.5 4.5))")), "near_box", 0)
                // spans two partitions, as the point within the radius does
                .row(stGeometryFromText(Slices.utf8Slice("POLYGON ((5.8 4.6, 6.2 4.6, 6.2 5.4, 5.8 5.4, 5.8 4.6))")), "near_point", 2)
                .row(stGeometryFromText(Slices.utf8Slice("POLYGON ((5.8 4.6, 6.2 4.6, 6.2 5.4, 5.8 5.4, 5.8 4.6))")), "near_point", 0);

        PagesSpatialIndexFactory pagesSpatialIndexFactory = buildIndex(driverContext, DISTANCE_FROM_BUILD_LESS_THAN_OR_EQUAL, OptionalInt.of(2), OptionalInt.of(3), Optional.of(KDB_TREE_JSON), Optional.empty(), buildPages);
        OperatorFactory joinOperatorFactory = new SpatialJoinOperatorFactory(2, new PlanNodeId("test"), INNER, probePages.getTypes(), Ints.asList(1), 0, OptionalInt.of(2), pagesSpatialIndexFactory);
        assertOperatorEquals(joinOperatorFactory, driverContext, probePages.build(), resultBuilder(ImmutableList.of(VARCHAR, VARCHAR))
                .row("near_box", "box")
                .row("near_point", "box")
                .row("near_point", "point")
                .build());
    }

    @Test
    public void testDistributedSpatialJoinOutsideKdbTreeExtent()
    {
        TaskContext taskContext = createTaskContext();
        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, true).addDriverContext();

        // Rows outside the extent of the partitions belong to the closest partitions
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR, INTEGER))
                .row(stGeometryFromText(Slices.utf8Slice("POLYGON ((10 10, 20 10, 20 20, 10 20, 10 10))")), "upper_right", 0)
                .row(stGeometryFromText(Slices.utf8Slice("POLYGON ((-6 0, -3 0, -3 3, -6 3, -6 0))")), "left", 1)
                .row(stGeometryFromText(Slices.utf8Slice("POLYGON ((-6 0, -3 0, -3 3, -6 3, -6 0))")), "left", 2);
        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(GEOMETRY, VARCHAR, INTEGER))
                .row(stGeometryFromText(Slices.utf8Slice("POLYGON ((18 18, 19 18, 19 19, 18 19, 18 18))")), "beyond_upper_right", 0)
                .row(stGeometryFromText(Slices.utf8Slice("POLYGON ((-5 0.5, -4 0.5, -4 2, -5 2, -5 0.5))")), "beyond_left", 1)
                .row(stGeometryFromText(Slices.utf8Slice("POLYGON ((-5 0.5, -4 0.5, -4 2, -5 2, -5 0.5))")), "beyond_left", 2);

        PagesSpatialIndexFactory pagesSpatialIndexFactory = buildIndex(driverContext, INTERSECTS, OptionalInt.empty(), OptionalInt.of(2), Optional.of(KDB_TREE_JSON), Optional.empty(), buildPages);
        OperatorFactory joinOperatorFactory = new SpatialJoinOperatorFactory(2, new PlanNodeId("test"), INNER, probePages.getTypes(), Ints.asList(1), 0, OptionalInt.of(2), pagesSpatialIndexFactory);
        assertOperatorEquals(joinOperatorFactory, driverContext, probePages.build(), resultBuilder(ImmutableList.of(VARCHAR, VARCHAR))
                .row("beyond_upper_right", "upper_right")
                .row("beyond_left", "left")
                .build());
    }

    private void assertConcurrentSpatialJoin(
            SpatialPredicate predicate,
            RowPagesBuilder buildPages,
            RowPagesBuilder probePages,
            MaterializedResult expected)
            throws Exception
    {
        TaskContext taskContext = createTaskContext();
        PipelineContext pipelineContext = taskContext.addPipelineContext(0, true, true, false);
        DriverContext buildDriverContext = pipelineContext.addDriverContext();
        PagesSpatialIndexFactory pagesSpatialIndexFactory = buildIndex(buildDriverContext, predicate, OptionalInt.empty(), Optional.empty(), buildPages);
        OperatorFactory joinOperatorFactory = new SpatialJoinOperatorFactory(2, new PlanNodeId("test"), INNER, probePages.getTypes(), Ints.asList(1), 0, OptionalInt.empty(), pagesSpatialIndexFactory);

        List<Page> inputPages = probePages.build();
        int concurrency = 8;
        List<Future<?>> futures = new ArrayList<>(concurrency);
        for (int i = 0; i < concurrency; i++) {
            DriverContext probeDriverContext = pipelineContext.addDriverContext();
            OperatorFactory duplicatedFactory = joinOperatorFactory.duplicate();
            futures.add(executor.submit(() -> {
                assertOperatorEquals(duplicatedFactory, probeDriverContext, inputPages, expected);
                duplicatedFactory.noMoreOperators();
            }));
        }
        for (Future<?> future : futures) {
            future.get();
        }
        joinOperatorFactory.noMoreOperators();
    }

    private static LinearRing createCircleRing(GeometryFactory geometryFactory, double centerX, double centerY, double radius, int vertices)
    {
        Coordinate[] coordinates = new Coordinate[vertices + 1];
        for (int i = 0; i < vertices; i++) {
            double angle = 2.0 * Math.PI * i / vertices;
            coordinates[i] = new Coordinate(centerX + radius * Math.cos(angle), centerY + radius * Math.sin(angle));
        }
        coordinates[vertices] = coordinates[0];
        return geometryFactory.createLinearRing(coordinates);
    }

    private PagesSpatialIndexFactory buildIndex(DriverContext driverContext, SpatialPredicate spatialPredicate, OptionalInt radiusChannel, Optional<InternalJoinFilterFunction> filterFunction, RowPagesBuilder buildPages)
    {
        return buildIndex(driverContext, spatialPredicate, radiusChannel, OptionalInt.empty(), Optional.empty(), filterFunction, buildPages);
    }

    private PagesSpatialIndexFactory buildIndex(DriverContext driverContext, SpatialPredicate spatialPredicate, OptionalInt radiusChannel, OptionalInt partitionChannel, Optional<Slice> kdbTreeJson, Optional<InternalJoinFilterFunction> filterFunction, RowPagesBuilder buildPages)
    {
        Optional<JoinFilterFunctionCompiler.JoinFilterFunctionFactory> filterFunctionFactory = filterFunction
                .map(function -> (_, addresses, pages) -> new StandardJoinFilterFunction(function, addresses, pages));

        ValuesOperator.ValuesOperatorFactory valuesOperatorFactory = new ValuesOperator.ValuesOperatorFactory(0, new PlanNodeId("test"), buildPages.build());
        SpatialIndexBuilderOperatorFactory buildOperatorFactory = new SpatialIndexBuilderOperatorFactory(
                1,
                new PlanNodeId("test"),
                buildPages.getTypes(),
                Ints.asList(1),
                0,
                true,
                radiusChannel,
                OptionalDouble.empty(),
                partitionChannel,
                spatialPredicate,
                kdbTreeJson,
                filterFunctionFactory,
                10_000,
                new TestingFactory(false));

        Driver driver = Driver.createDriver(
                driverContext,
                valuesOperatorFactory.createOperator(driverContext),
                buildOperatorFactory.createOperator(driverContext));

        PagesSpatialIndexFactory pagesSpatialIndexFactory = buildOperatorFactory.getPagesSpatialIndexFactory();
        ListenableFuture<PagesSpatialIndex> pagesSpatialIndex = pagesSpatialIndexFactory.createPagesSpatialIndex();

        while (!pagesSpatialIndex.isDone()) {
            driver.processUntilBlocked();
        }

        runDriverInThread(executor, driver);
        return pagesSpatialIndexFactory;
    }

    /**
     * Runs Driver in another thread until it is finished
     */
    private static void runDriverInThread(ExecutorService executor, Driver driver)
    {
        executor.execute(() -> {
            if (!driver.isFinished()) {
                try {
                    driver.processUntilBlocked();
                }
                catch (TrinoException e) {
                    driver.getDriverContext().failed(e);
                    throw e;
                }
                runDriverInThread(executor, driver);
            }
        });
    }

    private TaskContext createTaskContext()
    {
        return TestingTaskContext.createTaskContext(executor, scheduledExecutor, TEST_SESSION);
    }

    private static Geometry srid(String wkt)
    {
        return srid(wkt, TEST_SRID);
    }

    private static Geometry srid(String wkt, long srid)
    {
        return stSetSrid(stGeometryFromText(Slices.utf8Slice(wkt)), srid);
    }

    private static class TestInternalJoinFilterFunction
            implements InternalJoinFilterFunction
    {
        public interface Lambda
        {
            boolean filter(int leftPosition, Page leftPage, int rightPosition, Page rightPage);
        }

        private final TestInternalJoinFilterFunction.Lambda lambda;

        private TestInternalJoinFilterFunction(TestInternalJoinFilterFunction.Lambda lambda)
        {
            this.lambda = lambda;
        }

        @Override
        public boolean filter(int leftPosition, Page leftPage, int rightPosition, Page rightPage)
        {
            return lambda.filter(leftPosition, leftPage, rightPosition, rightPage);
        }
    }
}
