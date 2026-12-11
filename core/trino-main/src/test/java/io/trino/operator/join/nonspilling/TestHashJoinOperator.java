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
package io.trino.operator.join.nonspilling;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.primitives.Ints;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.ExceededMemoryLimitException;
import io.trino.RowPagesBuilder;
import io.trino.connector.CatalogServiceProvider;
import io.trino.operator.Driver;
import io.trino.operator.DriverContext;
import io.trino.operator.JoinOperatorType;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.Operator;
import io.trino.operator.OperatorFactory;
import io.trino.operator.TaskContext;
import io.trino.operator.join.InternalJoinFilterFunction;
import io.trino.operator.join.JoinBridgeManager;
import io.trino.operator.join.JoinOperatorFactory;
import io.trino.operator.join.JoinOperatorInfo;
import io.trino.operator.join.LookupSource;
import io.trino.operator.join.nonspilling.JoinTestUtils.BuildSideSetup;
import io.trino.operator.join.nonspilling.JoinTestUtils.TestInternalJoinFilterFunction;
import io.trino.spi.Page;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.MaterializedResult;
import io.trino.testing.TestingTaskContext;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.operator.JoinOperatorType.fullOuterJoin;
import static io.trino.operator.JoinOperatorType.innerJoin;
import static io.trino.operator.JoinOperatorType.lookupOuterJoin;
import static io.trino.operator.JoinOperatorType.probeOuterJoin;
import static io.trino.operator.OperatorAssertion.assertOperatorEquals;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.operator.OperatorAssertion.toPages;
import static io.trino.operator.OperatorFactories.join;
import static io.trino.operator.join.BuildDriverWakeUp.assertBuildDriverFinishesWhenProbeFinishes;
import static io.trino.operator.join.nonspilling.JoinTestUtils.buildLookupSource;
import static io.trino.operator.join.nonspilling.JoinTestUtils.innerJoinOperatorFactory;
import static io.trino.operator.join.nonspilling.JoinTestUtils.instantiateBuildDrivers;
import static io.trino.operator.join.nonspilling.JoinTestUtils.setupBuildSide;
import static io.trino.operator.project.PageProcessor.MAX_BATCH_SIZE;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static java.util.Collections.nCopies;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestHashJoinOperator
{
    private static final NullSafeHashCompiler HASH_COMPILER = new NullSafeHashCompiler(new TypeOperators());

    private final ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-executor-%s"));
    private final ExecutorService notificationExecutor = newCachedThreadPool(daemonThreadsNamed("test-notification-executor-%s"));
    private final ScheduledExecutorService scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));
    private final PartitionFunctionProvider partitionFunctionProvider = new PartitionFunctionProvider(
            HASH_COMPILER,
            CatalogServiceProvider.fail());

    @AfterAll
    public void tearDown()
            throws InterruptedException
    {
        executor.shutdown();
        try {
            assertThat(executor.awaitTermination(10, SECONDS))
                    .describedAs("Build drivers did not finish within 10 seconds; check for an unclosed probe operator factory")
                    .isTrue();
        }
        finally {
            executor.shutdownNow();
            notificationExecutor.shutdownNow();
            scheduledExecutor.shutdownNow();
        }
    }

    @Test
    public void testInnerJoin()
    {
        testInnerJoin(false);
        testInnerJoin(true);
    }

    private void testInnerJoin(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(VARCHAR, BIGINT, BIGINT))
                .addSequencePage(10, 20, 30, 40);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty());
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(VARCHAR, BIGINT, BIGINT));
        List<Page> probeInput = probePages
                .addSequencePage(1000, 0, 1000, 2000)
                .build();
        OperatorFactory joinOperatorFactory = innerJoinOperatorFactory(lookupSourceFactory, probePages, Ints.asList(0), false);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probePages.getTypes(), buildPages.getTypes()))
                .row("20", 1020L, 2020L, "20", 30L, 40L)
                .row("21", 1021L, 2021L, "21", 31L, 41L)
                .row("22", 1022L, 2022L, "22", 32L, 42L)
                .row("23", 1023L, 2023L, "23", 33L, 43L)
                .row("24", 1024L, 2024L, "24", 34L, 44L)
                .row("25", 1025L, 2025L, "25", 35L, 45L)
                .row("26", 1026L, 2026L, "26", 36L, 46L)
                .row("27", 1027L, 2027L, "27", 37L, 47L)
                .row("28", 1028L, 2028L, "28", 38L, 48L)
                .row("29", 1029L, 2029L, "29", 39L, 49L)
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected, true);
    }

    @Test
    public void testInnerJoinWithRunLengthEncodedProbe()
    {
        testInnerJoinWithRunLengthEncodedProbe(false, false);
        testInnerJoinWithRunLengthEncodedProbe(false, true);
        testInnerJoinWithRunLengthEncodedProbe(true, false);
        testInnerJoinWithRunLengthEncodedProbe(true, true);
    }

    private void testInnerJoinWithRunLengthEncodedProbe(boolean withFilter, boolean singleBigintLookupSource)
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(VARCHAR, BIGINT))
                .row("20", 1L)
                .row("21", 2L)
                .row("21", 3L);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, false, taskContext, buildPages, Ints.asList(0), Optional.empty(), singleBigintLookupSource);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        RowPagesBuilder probePagesBuilder = rowPagesBuilder(ImmutableList.of(VARCHAR, BIGINT))
                .addBlocksPage(
                        RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice("20"), 2),
                        createLongsBlock(42, 43))
                .addBlocksPage(
                        RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice("-1"), 2),
                        createLongsBlock(52, 53))
                .addBlocksPage(
                        RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice("21"), 2),
                        createLongsBlock(62, 63));
        OperatorFactory joinOperatorFactory = innerJoinOperatorFactory(lookupSourceFactory, probePagesBuilder, Ints.asList(0), withFilter);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
        List<Page> pages = toPages(joinOperatorFactory, driverContext, probePagesBuilder.build(), true, true);

        assertThat(pages).hasSize(2);
        if (withFilter) {
            assertThat(pages.get(0).getBlock(2)).isInstanceOf(VariableWidthBlock.class);
            assertThat(pages.get(0).getBlock(3)).isInstanceOf(LongArrayBlock.class);
        }
        else {
            assertThat(pages.get(0).getBlock(2)).isInstanceOf(RunLengthEncodedBlock.class);
            assertThat(pages.get(0).getBlock(3)).isInstanceOf(RunLengthEncodedBlock.class);
        }
        assertThat(pages.get(1).getBlock(2)).isInstanceOf(VariableWidthBlock.class);

        assertThat(getJoinOperatorInfo(driverContext).getRleProbes()).isEqualTo(withFilter ? 0 : 2);
        assertThat(getJoinOperatorInfo(driverContext).getTotalProbes()).isEqualTo(3);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probePagesBuilder.getTypes(), buildPages.getTypes()))
                .row("20", 42L, "20", 1L)
                .row("20", 43L, "20", 1L)
                .row("21", 62L, "21", 3L)
                .row("21", 62L, "21", 2L)
                .row("21", 63L, "21", 3L)
                .row("21", 63L, "21", 2L)
                .build();
        MaterializedResult actual = toMaterializedResult(expected.getTypes(), pages);
        assertThat(actual).containsExactlyElementsOf(expected);
    }

    @Test
    public void testInnerJoinWithNullableRunLengthEncodedAndDictionaryProbe()
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(VARCHAR, BIGINT))
                .row("20", 1L)
                .row("21", 2L)
                .row("21", 3L);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, false, taskContext, buildPages, Ints.asList(0), Optional.empty(), true);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        RowPagesBuilder probePagesBuilder = rowPagesBuilder(ImmutableList.of(VARCHAR, BIGINT))
                .addBlocksPage(
                        RunLengthEncodedBlock.create(VARCHAR, null, 2),
                        createLongsBlock(42, 43))
                .addBlocksPage(
                        DictionaryBlock.create(2, createStringsBlock("-1", null), new int[] {0, 0}),
                        createLongsBlock(52, 53))
                .addBlocksPage(
                        createStringsBlock("21", null),
                        createLongsBlock(62, 63));
        OperatorFactory joinOperatorFactory = innerJoinOperatorFactory(lookupSourceFactory, probePagesBuilder, Ints.asList(0), true);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
        List<Page> pages = toPages(joinOperatorFactory, driverContext, probePagesBuilder.build(), true, true);

        assertThat(pages).hasSize(1);
        assertThat(pages.get(0).getBlock(2)).isInstanceOf(VariableWidthBlock.class);
        assertThat(pages.get(0).getBlock(3)).isInstanceOf(LongArrayBlock.class);
        assertThat(getJoinOperatorInfo(driverContext).getTotalProbes()).isEqualTo(3);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probePagesBuilder.getTypes(), buildPages.getTypes()))
                .row("21", 62L, "21", 3L)
                .row("21", 62L, "21", 2L)
                .build();
        MaterializedResult actual = toMaterializedResult(expected.getTypes(), pages);
        assertThat(actual).containsExactlyElementsOf(expected);
    }

    @Test
    public void testOuterJoinWithRunLengthEncodedNullProbeAndWideProbeRows()
    {
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(VARCHAR, BIGINT))
                .row("20", 1L);

        // each probe row fills an output page on its own
        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(VARCHAR, VARCHAR))
                .addBlocksPage(
                        RunLengthEncodedBlock.create(VARCHAR, null, 3),
                        createStringsBlock(wideValue('a'), wideValue('b'), wideValue('c')));

        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probePages.getTypes(), buildPages.getTypes()))
                .row(null, wideValue('a'), null, null)
                .row(null, wideValue('b'), null, null)
                .row(null, wideValue('c'), null, null)
                .build();
        List<Page> pages = assertRunLengthEncodedProbeJoin(probeOuterJoin(false), buildPages, probePages, expected, 1);

        assertThat(pages).hasSize(1);
        assertThat(pages.get(0).getBlock(2)).isInstanceOf(RunLengthEncodedBlock.class);
        assertThat(pages.get(0).getBlock(3)).isInstanceOf(RunLengthEncodedBlock.class);
    }

    @Test
    public void testInnerJoinWithRunLengthEncodedProbeAndWideBuildRow()
    {
        // single match
        testInnerJoinWithRunLengthEncodedProbeAndWideBuildRow(false, 1);
        // multiple matches, but only the first one is output
        testInnerJoinWithRunLengthEncodedProbeAndWideBuildRow(true, 2);
    }

    private void testInnerJoinWithRunLengthEncodedProbeAndWideBuildRow(boolean outputSingleMatch, int buildRows)
    {
        // the output page is full after the first build row
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(VARCHAR, VARCHAR));
        for (int i = 0; i < buildRows; i++) {
            buildPages.row("20", wideValue('a'));
        }

        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(VARCHAR, BIGINT))
                .addBlocksPage(
                        RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice("20"), 3),
                        createLongsBlock(42, 43, 44));

        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probePages.getTypes(), buildPages.getTypes()))
                .row("20", 42L, "20", wideValue('a'))
                .row("20", 43L, "20", wideValue('a'))
                .row("20", 44L, "20", wideValue('a'))
                .build();
        List<Page> pages = assertRunLengthEncodedProbeJoin(innerJoin(outputSingleMatch, false), buildPages, probePages, expected, 1);

        assertThat(pages).hasSize(1);
        assertThat(pages.get(0).getBlock(2)).isInstanceOf(RunLengthEncodedBlock.class);
        assertThat(pages.get(0).getBlock(3)).isInstanceOf(RunLengthEncodedBlock.class);
    }

    @Test
    public void testRunLengthEncodedProbeWithFirstPositionSpanningOutputPages()
    {
        // the output page fills by size after the first match, leaving one match for the next page, or after the last match
        testRunLengthEncodedProbeWithFirstPositionSpanningOutputPages(ImmutableList.of(wideValue('a'), "b"));
        testRunLengthEncodedProbeWithFirstPositionSpanningOutputPages(ImmutableList.of("a", wideValue('b')));

        // the output page reaches the maximum position count, leaving either no matches or a single match for the next page
        testRunLengthEncodedProbeWithFirstPositionSpanningOutputPages(nCopies(MAX_BATCH_SIZE, "x"));
        testRunLengthEncodedProbeWithFirstPositionSpanningOutputPages(nCopies(MAX_BATCH_SIZE + 1, "x"));
    }

    private void testRunLengthEncodedProbeWithFirstPositionSpanningOutputPages(List<String> buildValues)
    {
        // all build rows match the probe join key
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(VARCHAR, BIGINT, VARCHAR));
        for (int i = 0; i < buildValues.size(); i++) {
            buildPages.row("20", (long) i, buildValues.get(i));
        }

        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(VARCHAR, BIGINT))
                .addBlocksPage(
                        RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice("20"), 3),
                        createLongsBlock(42, 43, 44));

        MaterializedResult.Builder expected = MaterializedResult.resultBuilder(concat(probePages.getTypes(), buildPages.getTypes()));
        for (long probeValue : new long[] {42, 43, 44}) {
            for (int i = 0; i < buildValues.size(); i++) {
                expected.row("20", probeValue, "20", (long) i, buildValues.get(i));
            }
        }
        assertRunLengthEncodedProbeJoin(innerJoin(false, false), buildPages, probePages, expected.build(), 0);
    }

    @Test
    public void testRunLengthEncodedProbeFollowedByPlainProbe()
    {
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(VARCHAR, BIGINT))
                .row("20", 1L);

        // the first row of the plain page fills the output page, so the page is joined in two steps
        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(VARCHAR, VARCHAR))
                .addBlocksPage(
                        RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice("20"), 2),
                        createStringsBlock("a", "b"))
                .addBlocksPage(
                        createStringsBlock("20", "20"),
                        createStringsBlock(wideValue('c'), "d"));

        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probePages.getTypes(), buildPages.getTypes()))
                .row("20", "a", "20", 1L)
                .row("20", "b", "20", 1L)
                .row("20", wideValue('c'), "20", 1L)
                .row("20", "d", "20", 1L)
                .build();
        assertRunLengthEncodedProbeJoin(innerJoin(false, false), buildPages, probePages, expected, 1);
    }

    private List<Page> assertRunLengthEncodedProbeJoin(
            JoinOperatorType joinType,
            RowPagesBuilder buildPages,
            RowPagesBuilder probePages,
            MaterializedResult expected,
            long expectedRleProbes)
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, false, taskContext, buildPages, Ints.asList(0), Optional.empty());
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        OperatorFactory joinOperatorFactory = join(
                joinType,
                true,
                0,
                new PlanNodeId("test"),
                lookupSourceFactory,
                false,
                probePages.getTypes(),
                Ints.asList(0),
                Optional.empty(),
                HASH_COMPILER);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
        List<Page> pages = toPages(joinOperatorFactory, driverContext, probePages.build(), true, true);

        assertEqualsIgnoreOrder(compactRows(toMaterializedResult(expected.getTypes(), pages)), compactRows(expected));
        assertThat(getJoinOperatorInfo(driverContext).getRleProbes()).isEqualTo(expectedRleProbes);
        assertThat(getJoinOperatorInfo(driverContext).getTotalProbes()).isEqualTo(probePages.build().size());
        return pages;
    }

    /**
     * A value which fills an output page on its own
     */
    private static String wideValue(char character)
    {
        return String.valueOf(character).repeat(DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
    }

    /**
     * Replaces wide strings with their first character and length to keep assertion failure messages readable
     */
    private static List<List<Object>> compactRows(MaterializedResult result)
    {
        return result.getMaterializedRows().stream()
                .map(row -> row.getFields().stream()
                        .map(TestHashJoinOperator::compactValue)
                        .toList())
                .collect(toImmutableList());
    }

    private static Object compactValue(Object value)
    {
        if (value instanceof String string && string.length() > 100) {
            return string.charAt(0) + "*" + string.length();
        }
        return value;
    }

    private JoinOperatorInfo getJoinOperatorInfo(DriverContext driverContext)
    {
        return (JoinOperatorInfo) getOnlyElement(driverContext.getOperatorStats()).getInfo();
    }

    @Test
    public void testYield()
            throws Exception
    {
        testYield(false);
        testYield(true);
    }

    private void testYield(boolean singleBigintLookupSource)
            throws Exception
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

        // build with 40 entries
        int entries = 40;
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(BIGINT))
                .addSequencePage(entries, 42);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, true, taskContext, buildPages, Ints.asList(0), Optional.of(filterFunction), singleBigintLookupSource);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe matching the above 40 entries
        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(BIGINT));
        Page probeInput = probePages.addSequencePage(100, 0).buildPage();
        OperatorFactory joinOperatorFactory = join(
                innerJoin(false, false),
                true,
                0,
                new PlanNodeId("test"),
                lookupSourceFactory,
                true,
                probePages.getTypes(),
                Ints.asList(0),
                Optional.empty(),
                HASH_COMPILER);

        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);
        try (Operator operator = joinOperatorFactory.createOperator(driverContext)) {
            joinOperatorFactory.noMoreOperators();
            assertThat(operator.needsInput()).isTrue();
            operator.addInput(probeInput);
            operator.finish();

            // we will yield 40 times due to filterFunction
            for (int i = 0; i < entries; i++) {
                filterFunctionCalls.set(0);
                assertThat(operator.getOutput()).isNull();
                assertThat(filterFunctionCalls.get())
                        .describedAs("Expected join to stop processing (yield) after calling filter function once")
                        .isEqualTo(1);
                driverContext.getYieldSignal().resetYieldForTesting();
            }
            // expect output page to be produced within few calls to getOutput(), e.g. to facilitate spill
            Page output = null;
            for (int i = 0; output == null && i < 5; i++) {
                output = operator.getOutput();
            }
            assertThat(output).isNotNull();

            // make sure we have all 4 entries
            assertThat(output.getPositionCount()).isEqualTo(entries);
        }
    }

    @Test
    public void testInnerJoinWithNullProbe()
    {
        testInnerJoinWithNullProbe(false, false);
        testInnerJoinWithNullProbe(false, true);
        testInnerJoinWithNullProbe(true, false);
        testInnerJoinWithNullProbe(true, true);
    }

    private void testInnerJoinWithNullProbe(boolean parallelBuild, boolean singleBigintLookupSource)
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        List<Type> buildTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes)
                .row(1L)
                .row(2L)
                .row(3L);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), singleBigintLookupSource);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row(1L)
                .row((String) null)
                .row((String) null)
                .row(1L)
                .row(2L)
                .build();
        OperatorFactory joinOperatorFactory = innerJoinOperatorFactory(lookupSourceFactory, probePages, Ints.asList(0), false);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildPages.getTypes()))
                .row(1L, 1L)
                .row(1L, 1L)
                .row(2L, 2L)
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected, true);
    }

    @Test
    public void testInnerJoinWithOutputSingleMatch()
    {
        testInnerJoinWithOutputSingleMatch(false, false);
        testInnerJoinWithOutputSingleMatch(false, true);
        testInnerJoinWithOutputSingleMatch(true, false);
        testInnerJoinWithOutputSingleMatch(true, true);
    }

    private void testInnerJoinWithOutputSingleMatch(boolean parallelBuild, boolean singleBigintLookupSource)
    {
        TaskContext taskContext = createTaskContext();
        // build factory
        List<Type> buildTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes)
                .row(1L)
                .row(1L)
                .row(2L);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), singleBigintLookupSource);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row(1L)
                .row(2L)
                .row(3L)
                .build();
        OperatorFactory joinOperatorFactory = innerJoinOperatorFactory(lookupSourceFactory, probePages, Ints.asList(0), true, false);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row(1L, 1L)
                .row(2L, 2L)
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected, true);
    }

    @Test
    public void testInnerJoinWithNullBuild()
    {
        testInnerJoinWithNullBuild(false);
        testInnerJoinWithNullBuild(true);
    }

    private void testInnerJoinWithNullBuild(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        List<Type> buildTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes)
                .row(1L)
                .row((String) null)
                .row((String) null)
                .row(1L)
                .row(2L);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty());
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row(1L)
                .row(2L)
                .row(3L)
                .build();
        OperatorFactory joinOperatorFactory = innerJoinOperatorFactory(lookupSourceFactory, probePages, Ints.asList(0), false);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row(1L, 1L)
                .row(1L, 1L)
                .row(2L, 2L)
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected, true);
    }

    @Test
    public void testInnerJoinWithNullOnBothSides()
    {
        testInnerJoinWithNullOnBothSides(false);
        testInnerJoinWithNullOnBothSides(true);
    }

    private void testInnerJoinWithNullOnBothSides(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        List<Type> buildTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes)
                .row(1L)
                .row((String) null)
                .row((String) null)
                .row(1L)
                .row(2L);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty());
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row(1L)
                .row(2L)
                .row((String) null)
                .row(3L)
                .build();
        OperatorFactory joinOperatorFactory = innerJoinOperatorFactory(lookupSourceFactory, probePages, Ints.asList(0), false);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row(1L, 1L)
                .row(1L, 1L)
                .row(2L, 2L)
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected, true);
    }

    @Test
    public void testInnerJoinWithVarcharNullBuild()
    {
        testInnerJoinWithVarcharNullBuild(false);
        testInnerJoinWithVarcharNullBuild(true);
    }

    private void testInnerJoinWithVarcharNullBuild(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        // Single VARCHAR hash channel routes through DefaultPagesHash (not BigintPagesHash).
        // Multiple pages exercise the per-page offset accumulation in the constructor.
        List<Type> buildTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes)
                .row("a")
                .row((String) null)
                .pageBreak()
                .row("b")
                .row((String) null)
                .row("a")
                .pageBreak()
                .row("c");
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty());
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        List<Type> probeTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row("a")
                .row("b")
                .row("c")
                .row("d")
                .build();
        OperatorFactory joinOperatorFactory = innerJoinOperatorFactory(lookupSourceFactory, probePages, Ints.asList(0), false);

        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row("a", "a")
                .row("a", "a")
                .row("b", "b")
                .row("c", "c")
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected, true);
    }

    @Test
    public void testInnerJoinWithMultiColumnBuildHash()
    {
        testInnerJoinWithMultiColumnBuildHash(false);
        testInnerJoinWithMultiColumnBuildHash(true);
    }

    private void testInnerJoinWithMultiColumnBuildHash(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        // Multi-column hashChannels exercise DefaultPagesHash with joinBlocks.length > 1.
        // No nulls on the build side: every page hits the all-non-null fast path.
        List<Type> buildTypes = ImmutableList.of(VARCHAR, BIGINT);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes)
                .row("a", 1L)
                .row("b", 2L)
                .pageBreak()
                .row("a", 1L)
                .row("a", 2L)
                .pageBreak()
                .row("c", 3L);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0, 1), Optional.empty());
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        List<Type> probeTypes = ImmutableList.of(VARCHAR, BIGINT);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row("a", 1L)
                .row("b", 1L)
                .row("c", 3L)
                .row("a", 2L)
                .build();
        OperatorFactory joinOperatorFactory = innerJoinOperatorFactory(lookupSourceFactory, probePages, Ints.asList(0, 1), false);

        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row("a", 1L, "a", 1L)
                .row("a", 1L, "a", 1L)
                .row("c", 3L, "c", 3L)
                .row("a", 2L, "a", 2L)
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected, true);
    }

    @Test
    public void testInnerJoinWithMultiColumnBuildHashAndNullBuild()
    {
        testInnerJoinWithMultiColumnBuildHashAndNullBuild(false);
        testInnerJoinWithMultiColumnBuildHashAndNullBuild(true);
    }

    private void testInnerJoinWithMultiColumnBuildHashAndNullBuild(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        // Multi-column hashChannels with nulls in either column exercise DefaultPagesHash with
        // multiple nullableBlocks and getNonNullPositions returning a non-empty result.
        List<Type> buildTypes = ImmutableList.of(VARCHAR, BIGINT);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes)
                .row("a", 1L)
                .row(null, 1L)
                .row("a", null)
                .pageBreak()
                .row("b", 2L)
                .row("a", 1L)
                .pageBreak()
                .row(null, null)
                .row("c", 3L);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0, 1), Optional.empty());
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        List<Type> probeTypes = ImmutableList.of(VARCHAR, BIGINT);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row("a", 1L)
                .row("a", 2L)
                .row("b", 2L)
                .row("c", 3L)
                .row(null, 1L)
                .build();
        OperatorFactory joinOperatorFactory = innerJoinOperatorFactory(lookupSourceFactory, probePages, Ints.asList(0, 1), false);

        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // Build rows with nulls in any hash column do not match probe rows.
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row("a", 1L, "a", 1L)
                .row("a", 1L, "a", 1L)
                .row("b", 2L, "b", 2L)
                .row("c", 3L, "c", 3L)
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected, true);
    }

    @Test
    public void testInnerJoinWithEncodedNullBuild()
    {
        testInnerJoinWithEncodedNullBuild(false);
        testInnerJoinWithEncodedNullBuild(true);
    }

    private void testInnerJoinWithEncodedNullBuild(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        // Build pages with dictionary and RLE hash blocks holding nulls, including pages where every row is null.
        List<Type> buildTypes = ImmutableList.of(VARCHAR, BIGINT);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes)
                .addBlocksPage(
                        DictionaryBlock.create(5, createStringsBlock("a", null, "b"), new int[] {0, 1, 2, 0, 1}),
                        RunLengthEncodedBlock.create(BIGINT, 1L, 5))
                .addBlocksPage(
                        RunLengthEncodedBlock.create(VARCHAR, null, 2),
                        createLongsBlock(1L, 2L))
                .addBlocksPage(
                        createStringsBlock("c", "a"),
                        RunLengthEncodedBlock.create(BIGINT, null, 2))
                .addBlocksPage(
                        createStringsBlock("c", "c", "b"),
                        DictionaryBlock.create(3, createLongsBlock(3L, null, 2L), new int[] {0, 1, 2}));
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0, 1), Optional.empty());
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        List<Type> probeTypes = ImmutableList.of(VARCHAR, BIGINT);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row("a", 1L)
                .row("b", 1L)
                .row("b", 2L)
                .row("c", 3L)
                .row(null, 1L)
                .build();
        OperatorFactory joinOperatorFactory = innerJoinOperatorFactory(lookupSourceFactory, probePages, Ints.asList(0, 1), false);

        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row("a", 1L, "a", 1L)
                .row("a", 1L, "a", 1L)
                .row("b", 1L, "b", 1L)
                .row("b", 2L, "b", 2L)
                .row("c", 3L, "c", 3L)
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected, true);
    }

    @Test
    public void testProbeOuterJoin()
    {
        testProbeOuterJoin(false);
        testProbeOuterJoin(true);
    }

    private void testProbeOuterJoin(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        List<Type> buildTypes = ImmutableList.of(VARCHAR, BIGINT, BIGINT);
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(VARCHAR, BIGINT, BIGINT))
                .addSequencePage(10, 20, 30, 40);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty());
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(VARCHAR, BIGINT, BIGINT);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .addSequencePage(15, 20, 1020, 2020)
                .build();
        OperatorFactory joinOperatorFactory = probeOuterJoinOperatorFactory(lookupSourceFactory, probePages, false);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row("20", 1020L, 2020L, "20", 30L, 40L)
                .row("21", 1021L, 2021L, "21", 31L, 41L)
                .row("22", 1022L, 2022L, "22", 32L, 42L)
                .row("23", 1023L, 2023L, "23", 33L, 43L)
                .row("24", 1024L, 2024L, "24", 34L, 44L)
                .row("25", 1025L, 2025L, "25", 35L, 45L)
                .row("26", 1026L, 2026L, "26", 36L, 46L)
                .row("27", 1027L, 2027L, "27", 37L, 47L)
                .row("28", 1028L, 2028L, "28", 38L, 48L)
                .row("29", 1029L, 2029L, "29", 39L, 49L)
                .row("30", 1030L, 2030L, null, null, null)
                .row("31", 1031L, 2031L, null, null, null)
                .row("32", 1032L, 2032L, null, null, null)
                .row("33", 1033L, 2033L, null, null, null)
                .row("34", 1034L, 2034L, null, null, null)
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected, true);
    }

    @Test
    public void testProbeOuterJoinWithFilterFunction()
    {
        testProbeOuterJoinWithFilterFunction(false);
        testProbeOuterJoinWithFilterFunction(true);
    }

    private void testProbeOuterJoinWithFilterFunction(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        InternalJoinFilterFunction filterFunction = new TestInternalJoinFilterFunction(
                (_, _, rightPosition, rightPage) -> BIGINT.getLong(rightPage.getBlock(1), rightPosition) >= 1025);

        // build factory
        List<Type> buildTypes = ImmutableList.of(VARCHAR, BIGINT, BIGINT);
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(VARCHAR, BIGINT, BIGINT))
                .addSequencePage(10, 20, 30, 40);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.of(filterFunction));
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(VARCHAR, BIGINT, BIGINT);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .addSequencePage(15, 20, 1020, 2020)
                .build();
        OperatorFactory joinOperatorFactory = probeOuterJoinOperatorFactory(lookupSourceFactory, probePages, true);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row("20", 1020L, 2020L, null, null, null)
                .row("21", 1021L, 2021L, null, null, null)
                .row("22", 1022L, 2022L, null, null, null)
                .row("23", 1023L, 2023L, null, null, null)
                .row("24", 1024L, 2024L, null, null, null)
                .row("25", 1025L, 2025L, "25", 35L, 45L)
                .row("26", 1026L, 2026L, "26", 36L, 46L)
                .row("27", 1027L, 2027L, "27", 37L, 47L)
                .row("28", 1028L, 2028L, "28", 38L, 48L)
                .row("29", 1029L, 2029L, "29", 39L, 49L)
                .row("30", 1030L, 2030L, null, null, null)
                .row("31", 1031L, 2031L, null, null, null)
                .row("32", 1032L, 2032L, null, null, null)
                .row("33", 1033L, 2033L, null, null, null)
                .row("34", 1034L, 2034L, null, null, null)
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected, true);
    }

    @Test
    public void testOuterJoinWithNullProbe()
    {
        testOuterJoinWithNullProbe(false, false);
        testOuterJoinWithNullProbe(false, true);
        testOuterJoinWithNullProbe(true, false);
        testOuterJoinWithNullProbe(true, true);
    }

    private void testOuterJoinWithNullProbe(boolean parallelBuild, boolean singleBigintLookupSource)
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        List<Type> buildTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes)
                .row(1L)
                .row(2L)
                .row(3L);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), singleBigintLookupSource);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row(1L)
                .row((String) null)
                .row((String) null)
                .row(1L)
                .row(2L)
                .build();
        OperatorFactory joinOperatorFactory = probeOuterJoinOperatorFactory(lookupSourceFactory, probePages, false);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row(1L, 1L)
                .row(null, null)
                .row(null, null)
                .row(1L, 1L)
                .row(2L, 2L)
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected, true);
    }

    @Test
    public void testOuterJoinWithNullProbeAndFilterFunction()
    {
        testOuterJoinWithNullProbeAndFilterFunction(false, false);
        testOuterJoinWithNullProbeAndFilterFunction(false, true);
        testOuterJoinWithNullProbeAndFilterFunction(true, false);
        testOuterJoinWithNullProbeAndFilterFunction(true, true);
    }

    private void testOuterJoinWithNullProbeAndFilterFunction(boolean parallelBuild, boolean singleBigintLookupSource)
    {
        TaskContext taskContext = createTaskContext();

        InternalJoinFilterFunction filterFunction = new TestInternalJoinFilterFunction(
                (_, _, rightPosition, rightPage) -> BIGINT.getLong(rightPage.getBlock(0), rightPosition) == 1L);

        // build factory
        List<Type> buildTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes)
                .row(1L)
                .row(2L)
                .row(3L);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.of(filterFunction), singleBigintLookupSource);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row(1L)
                .row((String) null)
                .row((String) null)
                .row(1L)
                .row(2L)
                .build();
        OperatorFactory joinOperatorFactory = probeOuterJoinOperatorFactory(lookupSourceFactory, probePages, true);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row(1L, 1L)
                .row(null, null)
                .row(null, null)
                .row(1L, 1L)
                .row(2L, null)
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected, true);
    }

    @Test
    public void testOuterJoinWithNullBuild()
    {
        testOuterJoinWithNullBuild(false, false);
        testOuterJoinWithNullBuild(false, true);
        testOuterJoinWithNullBuild(true, false);
        testOuterJoinWithNullBuild(true, true);
    }

    private void testOuterJoinWithNullBuild(boolean parallelBuild, boolean singleBigintLookupSource)
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        List<Type> buildTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(BIGINT))
                .row(1L)
                .row((String) null)
                .row((String) null)
                .row(1L)
                .row(2L);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), singleBigintLookupSource);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row(1L)
                .row(2L)
                .row(3L)
                .build();
        OperatorFactory joinOperatorFactory = probeOuterJoinOperatorFactory(lookupSourceFactory, probePages, false);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row(1L, 1L)
                .row(1L, 1L)
                .row(2L, 2L)
                .row(3L, null)
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected, true);
    }

    @Test
    public void testOuterJoinWithNullBuildAndFilterFunction()
    {
        testOuterJoinWithNullBuildAndFilterFunction(false, false);
        testOuterJoinWithNullBuildAndFilterFunction(false, true);
        testOuterJoinWithNullBuildAndFilterFunction(true, false);
        testOuterJoinWithNullBuildAndFilterFunction(true, true);
    }

    private void testOuterJoinWithNullBuildAndFilterFunction(boolean parallelBuild, boolean singleBigintLookupSource)
    {
        TaskContext taskContext = createTaskContext();

        InternalJoinFilterFunction filterFunction = new TestInternalJoinFilterFunction(
                (_, _, rightPosition, rightPage) ->
                        ImmutableSet.of(1L, 3L).contains(BIGINT.getLong(rightPage.getBlock(0), rightPosition)));

        // build factory
        List<Type> buildTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(BIGINT))
                .row(1L)
                .row((String) null)
                .row((String) null)
                .row(1L)
                .row(2L);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.of(filterFunction), singleBigintLookupSource);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row(1L)
                .row(2L)
                .row(3L)
                .build();
        OperatorFactory joinOperatorFactory = probeOuterJoinOperatorFactory(lookupSourceFactory, probePages, true);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row(1L, 1L)
                .row(1L, 1L)
                .row(2L, null)
                .row(3L, null)
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected, true);
    }

    @Test
    public void testOuterJoinWithNullOnBothSides()
    {
        testOuterJoinWithNullOnBothSides(false, false);
        testOuterJoinWithNullOnBothSides(false, true);
        testOuterJoinWithNullOnBothSides(true, false);
        testOuterJoinWithNullOnBothSides(true, true);
    }

    private void testOuterJoinWithNullOnBothSides(boolean parallelBuild, boolean singleBigintLookupSource)
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(BIGINT))
                .row(1L)
                .row((String) null)
                .row((String) null)
                .row(1L)
                .row(2L);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), singleBigintLookupSource);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row(1L)
                .row(2L)
                .row((String) null)
                .row(3L)
                .build();
        OperatorFactory joinOperatorFactory = probeOuterJoinOperatorFactory(lookupSourceFactory, probePages, false);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildPages.getTypes()))
                .row(1L, 1L)
                .row(1L, 1L)
                .row(2L, 2L)
                .row(null, null)
                .row(3L, null)
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected, true);
    }

    @Test
    public void testOuterJoinWithNullOnBothSidesAndFilterFunction()
    {
        testOuterJoinWithNullOnBothSidesAndFilterFunction(false, false);
        testOuterJoinWithNullOnBothSidesAndFilterFunction(false, true);
        testOuterJoinWithNullOnBothSidesAndFilterFunction(true, false);
        testOuterJoinWithNullOnBothSidesAndFilterFunction(true, true);
    }

    private void testOuterJoinWithNullOnBothSidesAndFilterFunction(boolean parallelBuild, boolean singleBigintLookupSource)
    {
        TaskContext taskContext = createTaskContext();

        InternalJoinFilterFunction filterFunction = new TestInternalJoinFilterFunction(
                (_, _, rightPosition, rightPage) ->
                        ImmutableSet.of(1L, 3L).contains(BIGINT.getLong(rightPage.getBlock(0), rightPosition)));

        // build factory
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(BIGINT))
                .row(1L)
                .row((String) null)
                .row((String) null)
                .row(1L)
                .row(2L);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.of(filterFunction), singleBigintLookupSource);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row(1L)
                .row(2L)
                .row((String) null)
                .row(3L)
                .build();
        OperatorFactory joinOperatorFactory = probeOuterJoinOperatorFactory(lookupSourceFactory, probePages, true);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildPages.getTypes()))
                .row(1L, 1L)
                .row(1L, 1L)
                .row(2L, null)
                .row(null, null)
                .row(3L, null)
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected, true);
    }

    @Test
    public void testMemoryLimit()
    {
        testMemoryLimit(false);
        testMemoryLimit(true);
    }

    private void testMemoryLimit(boolean parallelBuild)
    {
        TaskContext taskContext = TestingTaskContext.createTaskContext(notificationExecutor, scheduledExecutor, TEST_SESSION, DataSize.ofBytes(100));

        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(VARCHAR, BIGINT, BIGINT))
                .addSequencePage(10, 20, 30, 40);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty());
        innerJoinOperatorFactory(buildSideSetup.getLookupSourceFactoryManager(), buildPages, Ints.asList(0), false);
        instantiateBuildDrivers(buildSideSetup, taskContext);

        assertThatThrownBy(() -> buildLookupSource(executor, buildSideSetup))
                .isInstanceOf(ExceededMemoryLimitException.class)
                .hasMessageMatching("Query exceeded per-node memory limit of.*");
    }

    @Test
    public void testBatchedOutputWithEmptyPartitions()
    {
        TaskContext taskContext = createTaskContext();

        // a single key leaves all but one of the partitions without build rows
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(BIGINT, VARCHAR))
                .row(7L, "build");
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, true, taskContext, buildPages, Ints.asList(0), Optional.empty());
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();
        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(BIGINT))
                .addSequencePage(20, 0);
        OperatorFactory joinOperatorFactory = innerJoinOperatorFactory(lookupSourceFactory, probePages, Ints.asList(0), false);

        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        try (LookupSource lookupSource = getFutureValue(lookupSourceFactory.getJoinBridge().createLookupSource())) {
            assertThat(lookupSource.hasFilter()).isFalse();
            assertThat(lookupSource.hasPositionLinks()).isFalse();
            assertThat(lookupSource.batchedOutput()).isNotNull();
        }

        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probePages.getTypes(), buildPages.getTypes()))
                .row(7L, 7L, "build")
                .build();
        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probePages.build(), expected, true);
    }

    @Test
    public void testLookupOuterJoinWithMultipleProbeDrivers()
            throws Exception
    {
        testLookupOuterJoinWithMultipleProbeDrivers(false);
        // fewer keys than partitions leaves at least one partition without build rows
        testLookupOuterJoinWithMultipleProbeDrivers(true);
    }

    private void testLookupOuterJoinWithMultipleProbeDrivers(boolean parallelBuild)
            throws Exception
    {
        TaskContext taskContext = createTaskContext();
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(BIGINT, VARCHAR))
                .row(7L, "a")
                .row(8L, "b")
                .row(9L, "c");
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), true, true);
        List<Type> probeTypes = ImmutableList.of(BIGINT);
        OperatorFactory joinOperatorFactory = join(
                lookupOuterJoin(false),
                true,
                0,
                new PlanNodeId("test"),
                buildSideSetup.getLookupSourceFactoryManager(),
                false,
                probeTypes,
                Ints.asList(0),
                Optional.empty(),
                HASH_COMPILER);
        OperatorFactory outerOperatorFactory = ((JoinOperatorFactory) joinOperatorFactory).createOuterOperatorFactory().orElseThrow();

        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        try (Operator firstProbe = joinOperatorFactory.createOperator(taskContext.addPipelineContext(0, true, true, false).addDriverContext());
                Operator secondProbe = joinOperatorFactory.createOperator(taskContext.addPipelineContext(2, true, true, false).addDriverContext())) {
            joinOperatorFactory.noMoreOperators();
            pages.addAll(toPages(firstProbe, rowPagesBuilder(probeTypes).row(7L).row(1L).build().iterator()));
            pages.addAll(toPages(secondProbe, rowPagesBuilder(probeTypes).row(2L).row(8L).build().iterator()));
        }
        // build rows matched by either of the probe drivers are not output again
        pages.addAll(toPages(outerOperatorFactory, taskContext.addPipelineContext(3, true, true, false).addDriverContext(), ImmutableList.of()));

        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildPages.getTypes()))
                .row(7L, 7L, "a")
                .row(8L, 8L, "b")
                .row(null, 9L, "c")
                .build();
        assertEqualsIgnoreOrder(toMaterializedResult(expected.getTypes(), pages.build()), expected);
    }

    @Test
    public void testInnerJoinWithEmptyLookupSource()
            throws Exception
    {
        testInnerJoinWithEmptyLookupSource(false, false);
        testInnerJoinWithEmptyLookupSource(false, true);
        testInnerJoinWithEmptyLookupSource(true, false);
        testInnerJoinWithEmptyLookupSource(true, true);
    }

    private void testInnerJoinWithEmptyLookupSource(boolean parallelBuild, boolean singleBigintLookupSource)
            throws Exception
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        List<Type> buildTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), singleBigintLookupSource);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        OperatorFactory joinOperatorFactory = join(
                innerJoin(false, false),
                true,
                0,
                new PlanNodeId("test"),
                lookupSourceFactoryManager,
                false,
                probePages.getTypes(),
                Ints.asList(0),
                Optional.empty(),
                HASH_COMPILER);

        // drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);
        try (Operator operator = joinOperatorFactory.createOperator(taskContext.addPipelineContext(0, true, true, false).addDriverContext())) {
            joinOperatorFactory.noMoreOperators();
            operator.addInput(probePages.row(1L).buildPage());
            Page outputPage = operator.getOutput();
            assertThat(outputPage).isNull();
        }
    }

    @Test
    public void testLookupOuterJoinWithEmptyLookupSource()
            throws Exception
    {
        testLookupOuterJoinWithEmptyLookupSource(false, false);
        testLookupOuterJoinWithEmptyLookupSource(false, true);
        testLookupOuterJoinWithEmptyLookupSource(true, false);
        testLookupOuterJoinWithEmptyLookupSource(true, true);
    }

    private void testLookupOuterJoinWithEmptyLookupSource(boolean parallelBuild, boolean singleBigintLookupSource)
            throws Exception
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        List<Type> buildTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), singleBigintLookupSource);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        OperatorFactory joinOperatorFactory = join(
                lookupOuterJoin(false),
                true,
                0,
                new PlanNodeId("test"),
                lookupSourceFactoryManager,
                false,
                probePages.getTypes(),
                Ints.asList(0),
                Optional.empty(),
                HASH_COMPILER);

        // drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);
        try (Operator operator = joinOperatorFactory.createOperator(taskContext.addPipelineContext(0, true, true, false).addDriverContext())) {
            joinOperatorFactory.noMoreOperators();
            operator.addInput(probePages.row(1L).buildPage());
            Page outputPage = operator.getOutput();
            assertThat(outputPage).isNull();
        }
    }

    @Test
    public void testProbeOuterJoinWithEmptyLookupSource()
    {
        testProbeOuterJoinWithEmptyLookupSource(false, false);
        testProbeOuterJoinWithEmptyLookupSource(false, true);
        testProbeOuterJoinWithEmptyLookupSource(true, false);
        testProbeOuterJoinWithEmptyLookupSource(true, true);
    }

    private void testProbeOuterJoinWithEmptyLookupSource(boolean parallelBuild, boolean singleBigintLookupSource)
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        List<Type> buildTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), singleBigintLookupSource);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row(1L)
                .row(2L)
                .row((String) null)
                .row(3L)
                .build();
        OperatorFactory joinOperatorFactory = join(
                probeOuterJoin(false),
                true,
                0,
                new PlanNodeId("test"),
                lookupSourceFactoryManager,
                false,
                probePages.getTypes(),
                Ints.asList(0),
                Optional.empty(),
                HASH_COMPILER);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row(1L, null)
                .row(2L, null)
                .row(null, null)
                .row(3L, null)
                .build();
        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected, true);
    }

    @Test
    public void testFullOuterJoinWithEmptyLookupSource()
    {
        testFullOuterJoinWithEmptyLookupSource(false, false);
        testFullOuterJoinWithEmptyLookupSource(false, true);
        testFullOuterJoinWithEmptyLookupSource(true, false);
        testFullOuterJoinWithEmptyLookupSource(true, true);
    }

    private void testFullOuterJoinWithEmptyLookupSource(boolean parallelBuild, boolean singleBigintLookupSource)
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        List<Type> buildTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), singleBigintLookupSource);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row(1L)
                .row(2L)
                .row((String) null)
                .row(3L)
                .build();
        OperatorFactory joinOperatorFactory = join(
                fullOuterJoin(),
                true,
                0,
                new PlanNodeId("test"),
                lookupSourceFactoryManager,
                false,
                probePages.getTypes(),
                Ints.asList(0),
                Optional.empty(),
                HASH_COMPILER);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row(1L, null)
                .row(2L, null)
                .row(null, null)
                .row(3L, null)
                .build();
        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected, true);
    }

    @Test
    public void testInnerJoinWithNonEmptyLookupSourceAndEmptyProbe()
    {
        testInnerJoinWithNonEmptyLookupSourceAndEmptyProbe(false, false);
        testInnerJoinWithNonEmptyLookupSourceAndEmptyProbe(false, true);
        testInnerJoinWithNonEmptyLookupSourceAndEmptyProbe(true, false);
        testInnerJoinWithNonEmptyLookupSourceAndEmptyProbe(true, true);
    }

    private void testInnerJoinWithNonEmptyLookupSourceAndEmptyProbe(boolean parallelBuild, boolean singleBigintLookupSource)
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        List<Type> buildTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes)
                .row(1L)
                .row(2L)
                .row((String) null)
                .row(3L);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), singleBigintLookupSource);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages.build();
        OperatorFactory joinOperatorFactory = join(
                innerJoin(false, false),
                true,
                0,
                new PlanNodeId("test"),
                lookupSourceFactoryManager,
                false,
                probePages.getTypes(),
                Ints.asList(0),
                Optional.empty(),
                HASH_COMPILER);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes)).build();
        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected, true);
    }

    @Test
    public void testInnerJoinWithBlockingLookupSourceAndEmptyProbe()
            throws Exception
    {
        testInnerJoinWithBlockingLookupSourceAndEmptyProbe(false);
        testInnerJoinWithBlockingLookupSourceAndEmptyProbe(true);
    }

    private void testInnerJoinWithBlockingLookupSourceAndEmptyProbe(boolean parallelBuild)
            throws Exception
    {
        // join that waits for build side to be collected
        TaskContext taskContext = createTaskContext();
        OperatorFactory joinOperatorFactory = createJoinOperatorFactoryWithBlockingLookupSource(taskContext, parallelBuild, true);
        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
        try (Operator joinOperator = joinOperatorFactory.createOperator(driverContext)) {
            joinOperatorFactory.noMoreOperators();
            assertThat(joinOperator.needsInput()).isFalse();
            joinOperator.finish();
            assertThat(joinOperator.getOutput()).isNull();
            assertThat(joinOperator.getOutput()).isNull();
            assertThat(joinOperator.isBlocked().isDone()).isTrue();
            assertThat(joinOperator.isFinished()).isTrue();
        }

        // join that waits for build side to be collected, without short-circuit
        taskContext = createTaskContext();
        joinOperatorFactory = createJoinOperatorFactoryWithBlockingLookupSource(taskContext, parallelBuild, true, false);
        driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
        try (Operator joinOperator = joinOperatorFactory.createOperator(driverContext)) {
            joinOperatorFactory.noMoreOperators();
            assertThat(joinOperator.needsInput()).isFalse();
            joinOperator.finish();
            assertThat(joinOperator.getOutput()).isNull();
            assertThat(joinOperator.isBlocked().isDone()).isFalse();
            assertThat(joinOperator.isFinished()).isFalse();
        }

        // join that doesn't wait for build side to be collected
        taskContext = createTaskContext();
        joinOperatorFactory = createJoinOperatorFactoryWithBlockingLookupSource(taskContext, parallelBuild, false);
        driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
        try (Operator joinOperator = joinOperatorFactory.createOperator(driverContext)) {
            joinOperatorFactory.noMoreOperators();
            assertThat(joinOperator.needsInput()).isTrue();
            joinOperator.finish();
            assertThat(joinOperator.getOutput()).isNull();

            // lookup join operator will yield once before finishing
            assertThat(joinOperator.getOutput()).isNull();
            assertThat(joinOperator.isBlocked().isDone()).isTrue();
            assertThat(joinOperator.isFinished()).isTrue();
        }
    }

    @Test
    public void testInnerJoinWithBlockingLookupSource()
            throws Exception
    {
        testInnerJoinWithBlockingLookupSource(false);
        testInnerJoinWithBlockingLookupSource(true);
    }

    private void testInnerJoinWithBlockingLookupSource(boolean parallelBuild)
            throws Exception
    {
        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(VARCHAR));
        Page probePage = probePages.addSequencePage(1, 0).buildPage();

        // join that waits for build side to be collected
        TaskContext taskContext = createTaskContext();
        OperatorFactory joinOperatorFactory = createJoinOperatorFactoryWithBlockingLookupSource(taskContext, parallelBuild, true);
        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
        try (Operator joinOperator = joinOperatorFactory.createOperator(driverContext)) {
            joinOperatorFactory.noMoreOperators();
            assertThat(joinOperator.needsInput()).isFalse();
            assertThat(joinOperator.getOutput()).isNull();

            // lookup join operator got blocked waiting for build side
            assertThat(joinOperator.isBlocked().isDone()).isFalse();
            assertThat(joinOperator.isFinished()).isFalse();
        }

        // join that doesn't wait for build side to be collected
        taskContext = createTaskContext();
        joinOperatorFactory = createJoinOperatorFactoryWithBlockingLookupSource(taskContext, parallelBuild, false);
        driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
        try (Operator joinOperator = joinOperatorFactory.createOperator(driverContext)) {
            joinOperatorFactory.noMoreOperators();
            assertThat(joinOperator.needsInput()).isTrue();
            assertThat(joinOperator.getOutput()).isNull();

            // join needs input page
            assertThat(joinOperator.isBlocked().isDone()).isTrue();
            assertThat(joinOperator.isFinished()).isFalse();
            joinOperator.addInput(probePage);
            assertThat(joinOperator.getOutput()).isNull();

            // lookup join operator got blocked waiting for build side
            assertThat(joinOperator.isBlocked().isDone()).isFalse();
            assertThat(joinOperator.isFinished()).isFalse();
        }
    }

    private OperatorFactory createJoinOperatorFactoryWithBlockingLookupSource(TaskContext taskContext, boolean parallelBuild, boolean waitForBuild)
    {
        return createJoinOperatorFactoryWithBlockingLookupSource(taskContext, parallelBuild, waitForBuild, true);
    }

    private OperatorFactory createJoinOperatorFactoryWithBlockingLookupSource(TaskContext taskContext, boolean parallelBuild, boolean waitForBuild, boolean shortCircuit)
    {
        // build factory
        List<Type> buildTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty());
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        OperatorFactory joinOperatorFactory = join(
                innerJoin(false, waitForBuild),
                shortCircuit,
                0,
                new PlanNodeId("test"),
                lookupSourceFactoryManager,
                false,
                probePages.getTypes(),
                Ints.asList(0),
                Optional.empty(),
                HASH_COMPILER);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);

        return joinOperatorFactory;
    }

    private TaskContext createTaskContext()
    {
        return TestingTaskContext.createTaskContext(notificationExecutor, scheduledExecutor, TEST_SESSION);
    }

    @Test
    public void testEmptyBuildFinishesProbe()
            throws Exception
    {
        for (boolean parallelBuild : ImmutableList.of(false, true)) {
            assertEmptyBuildFinishesProbe(parallelBuild, innerJoin(false, false), true, true);
            assertEmptyBuildFinishesProbe(parallelBuild, JoinOperatorType.lookupOuterJoin(false), true, true);
            assertEmptyBuildFinishesProbe(parallelBuild, JoinOperatorType.probeOuterJoin(false), true, false);
            assertEmptyBuildFinishesProbe(parallelBuild, JoinOperatorType.fullOuterJoin(), true, false);
            assertEmptyBuildFinishesProbe(parallelBuild, innerJoin(false, false), false, false);
        }
    }

    private void assertEmptyBuildFinishesProbe(boolean parallelBuild, JoinOperatorType joinType, boolean finishOnEmptyBuild, boolean expectFinished)
            throws Exception
    {
        TaskContext taskContext = createTaskContext();

        List<Type> types = ImmutableList.of(BIGINT);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, rowPagesBuilder(types), Ints.asList(0), Optional.empty());
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager = buildSideSetup.getLookupSourceFactoryManager();
        OperatorFactory joinOperatorFactory = join(joinType, finishOnEmptyBuild, 0, new PlanNodeId("test"), lookupSourceFactoryManager, false, types, Ints.asList(0), Optional.empty(), HASH_COMPILER);

        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);
        try (Operator operator = joinOperatorFactory.createOperator(taskContext.addPipelineContext(0, true, true, false).addDriverContext())) {
            joinOperatorFactory.noMoreOperators();
            for (int i = 0; i < 3 && !operator.isFinished(); i++) {
                assertThat(operator.getOutput()).isNull();
            }
            assertThat(operator.isFinished()).isEqualTo(expectFinished);
            assertThat(operator.needsInput()).isEqualTo(!expectFinished);
        }
    }

    @Test
    public void testBuildFinishesWhenProbeFinishes()
    {
        testBuildFinishesWhenProbeFinishes(false);
        testBuildFinishesWhenProbeFinishes(true);
    }

    private void testBuildFinishesWhenProbeFinishes(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        List<Type> types = ImmutableList.of(BIGINT);
        RowPagesBuilder buildPages = rowPagesBuilder(types)
                .addSequencePage(10, 20);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty());
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager = buildSideSetup.getLookupSourceFactoryManager();
        OperatorFactory joinOperatorFactory = innerJoinOperatorFactory(lookupSourceFactoryManager, buildPages, Ints.asList(0), false);
        instantiateBuildDrivers(buildSideSetup, taskContext);

        // the probe side finishes without creating any operator
        joinOperatorFactory.noMoreOperators();

        assertThat(lookupSourceFactoryManager.getJoinBridge().isDestroyed().isDone()).isTrue();
        for (Driver buildDriver : buildSideSetup.getBuildDrivers()) {
            buildDriver.processForNumberOfIterations(1);
            assertThat(buildDriver.isFinished()).isTrue();
        }
    }

    @Test
    public void testBuildDriverFinishesWhenWokenUpByProbeFinishing()
            throws Exception
    {
        TaskContext taskContext = createTaskContext();
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(BIGINT))
                .addSequencePage(10, 20);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, false, taskContext, buildPages, Ints.asList(0), Optional.empty());
        OperatorFactory joinOperatorFactory = innerJoinOperatorFactory(buildSideSetup.getLookupSourceFactoryManager(), buildPages, Ints.asList(0), false);
        DriverContext buildDriverContext = taskContext.addPipelineContext(1, true, true, false).addDriverContext();
        HashBuilderOperator buildOperator = buildSideSetup.getBuildOperatorFactory().createOperator(buildDriverContext);

        assertBuildDriverFinishesWhenProbeFinishes(buildDriverContext, buildOperator, joinOperatorFactory::noMoreOperators);
    }

    private OperatorFactory probeOuterJoinOperatorFactory(
            JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager,
            RowPagesBuilder probePages,
            boolean hasFilter)
    {
        return join(
                probeOuterJoin(false),
                true,
                0,
                new PlanNodeId("test"),
                lookupSourceFactoryManager,
                hasFilter,
                probePages.getTypes(),
                Ints.asList(0),
                Optional.empty(),
                HASH_COMPILER);
    }

    private static <T> List<T> concat(List<T> initialElements, List<T> moreElements)
    {
        return ImmutableList.copyOf(Iterables.concat(initialElements, moreElements));
    }
}
