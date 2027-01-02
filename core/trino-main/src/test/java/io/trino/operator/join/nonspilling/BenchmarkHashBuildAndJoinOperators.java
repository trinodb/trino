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
import com.google.common.collect.Lists;
import com.google.common.primitives.Ints;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.units.DataSize;
import io.trino.RowPagesBuilder;
import io.trino.Session;
import io.trino.operator.DriverContext;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.Operator;
import io.trino.operator.OperatorFactory;
import io.trino.operator.PagesIndex;
import io.trino.operator.PartitionFunction;
import io.trino.operator.TaskContext;
import io.trino.operator.exchange.LocalPartitionGenerator;
import io.trino.operator.join.JoinBridgeManager;
import io.trino.operator.join.LookupSource;
import io.trino.operator.join.nonspilling.HashBuilderOperator.HashBuilderOperatorFactory;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.TestingTaskContext;
import org.junit.jupiter.api.Test;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.RunnerException;

import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.operator.HashArraySizeSupplier.incrementalLoadFactorHashArraySizeSupplier;
import static io.trino.operator.InterpretedHashGenerator.createChannelsHashGenerator;
import static io.trino.operator.JoinOperatorType.innerJoin;
import static io.trino.operator.OperatorFactories.join;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.String.format;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.openjdk.jmh.annotations.Mode.AverageTime;

@SuppressWarnings("MethodMayBeStatic")
@State(Scope.Benchmark)
@Threads(Threads.MAX)
@OutputTimeUnit(MILLISECONDS)
@BenchmarkMode(AverageTime)
@Fork(3)
@Warmup(iterations = 5)
@Measurement(iterations = 10, time = 2, timeUnit = SECONDS)
public class BenchmarkHashBuildAndJoinOperators
{
    private static final int HASH_BUILD_OPERATOR_ID = 1;
    private static final int HASH_JOIN_OPERATOR_ID = 2;
    private static final PlanNodeId TEST_PLAN_NODE_ID = new PlanNodeId("test");
    private static final NullSafeHashCompiler HASH_COMPILER = new NullSafeHashCompiler(new TypeOperators());

    @State(Scope.Benchmark)
    public static class BuildContext
    {
        protected static final int ROWS_PER_PAGE = 1024;

        @Param({"varchar", "bigint", "all"})
        protected String hashColumns = "bigint";

        @Param({"1", "5"})
        protected int buildRowsRepetition = 1;

        @Param({"10", "100", "10000", "100000", "1000000", "8000000"})
        protected int buildRowsNumber = 8_000_000;

        // A "compact" page holds only its rows. A "region" or "dictionary" page holds the same rows the way a filter leaves them,
        // as a view of a larger source page that it retains. A "sharedDictionary" page is a dictionary view of a source page that
        // it shares with other pages, the way a reader of dictionary encoded data leaves them.
        // Run those with -p buildPagesLayout=region,dictionary,sharedDictionary
        @Param("compact")
        protected String buildPagesLayout = "compact";

        // The percentage of the rows of its source page that a "region", "dictionary" or "sharedDictionary" page keeps
        @Param("50")
        protected int keptRowsPercent = 50;

        protected ExecutorService executor;
        protected ScheduledExecutorService scheduledExecutor;
        protected List<Page> buildPages;
        protected List<Type> types;
        protected List<Integer> hashChannels;

        @Setup
        public void setup()
        {
            switch (hashColumns) {
                case "varchar" -> hashChannels = Ints.asList(0);
                case "bigint" -> hashChannels = Ints.asList(1);
                case "all" -> hashChannels = Ints.asList(0, 1, 2);
                default -> throw new UnsupportedOperationException(format("Unknown hashColumns value [%s]", hashColumns));
            }
            executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
            scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));

            initializeBuildPages();
        }

        public Session getSession()
        {
            return TEST_SESSION;
        }

        public TaskContext createTaskContext()
        {
            return TestingTaskContext.createTaskContext(executor, scheduledExecutor, getSession(), DataSize.of(2, GIGABYTE));
        }

        public List<Integer> getHashChannels()
        {
            return hashChannels;
        }

        public List<Type> getTypes()
        {
            return types;
        }

        public List<Page> getBuildPages()
        {
            return buildPages;
        }

        protected void initializeBuildPages()
        {
            RowPagesBuilder buildPagesBuilder = rowPagesBuilder(ImmutableList.of(VARCHAR, BIGINT, BIGINT));

            int maxValue = buildRowsNumber / buildRowsRepetition + 40;
            int rows = 0;
            while (rows < buildRowsNumber) {
                int newRows = Math.min(buildRowsNumber - rows, ROWS_PER_PAGE);
                buildPagesBuilder.addSequencePage(newRows, (rows + 20) % maxValue, (rows + 30) % maxValue, (rows + 40) % maxValue);
                buildPagesBuilder.pageBreak();
                rows += newRows;
            }

            types = buildPagesBuilder.getTypes();
            List<Page> pages = buildPagesBuilder.build();
            if (buildPagesLayout.equals("sharedDictionary")) {
                buildPages = shareSourcePages(pages);
            }
            else {
                buildPages = pages.stream()
                        .map(this::applyLayout)
                        .collect(toImmutableList());
            }
        }

        private Page applyLayout(Page page)
        {
            if (buildPagesLayout.equals("compact")) {
                return page;
            }

            int rowCount = page.getPositionCount();
            int sourceRowCount = rowCount * 100 / keptRowsPercent;
            // the source row that holds each row of the page
            int[] keptRows = new int[rowCount];
            for (int row = 0; row < rowCount; row++) {
                keptRows[row] = switch (buildPagesLayout) {
                    // the filter keeps a run of rows
                    case "region" -> row;
                    // the filter keeps rows spread evenly over the source page
                    case "dictionary" -> (int) ((long) row * sourceRowCount / rowCount);
                    default -> throw new UnsupportedOperationException(format("Unknown buildPagesLayout value [%s]", buildPagesLayout));
                };
            }
            // each source row that the filter drops repeats the kept row before it
            int[] sourceRows = new int[sourceRowCount];
            for (int row = 0; row < rowCount; row++) {
                int nextKeptRow = (row + 1 < rowCount) ? keptRows[row + 1] : sourceRowCount;
                Arrays.fill(sourceRows, keptRows[row], nextKeptRow, row);
            }

            Page sourcePage = page.copyPositions(sourceRows, 0, sourceRowCount);
            if (buildPagesLayout.equals("region")) {
                return sourcePage.getRegion(0, rowCount);
            }
            return sourcePage.getPositions(keptRows, 0, rowCount);
        }

        private List<Page> shareSourcePages(List<Page> pages)
        {
            checkArgument(100 % keptRowsPercent == 0, "keptRowsPercent must divide 100 for the sharedDictionary layout: %s", keptRowsPercent);
            // each page keeps keptRowsPercent of a source page that holds the rows of all the pages that share it
            int pagesPerSourcePage = 100 / keptRowsPercent;

            ImmutableList.Builder<Page> result = ImmutableList.builder();
            for (List<Page> pagesOfSourcePage : Lists.partition(pages, pagesPerSourcePage)) {
                int sourceRowCount = pagesOfSourcePage.stream()
                        .mapToInt(Page::getPositionCount)
                        .sum();
                PageBuilder sourcePageBuilder = new PageBuilder(sourceRowCount, types);
                for (Page page : pagesOfSourcePage) {
                    for (int row = 0; row < page.getPositionCount(); row++) {
                        appendRow(sourcePageBuilder, types, page, row);
                    }
                }
                Page sourcePage = sourcePageBuilder.build();
                // drop the unused capacity of the builders, so that the source page retains only its rows
                sourcePage.compact();

                int firstKeptRow = 0;
                for (Page page : pagesOfSourcePage) {
                    int rowCount = page.getPositionCount();
                    int[] keptRows = IntStream.range(firstKeptRow, firstKeptRow + rowCount).toArray();
                    result.add(sourcePage.getPositions(keptRows, 0, rowCount));
                    firstKeptRow += rowCount;
                }
            }
            return result.build();
        }
    }

    @State(Scope.Benchmark)
    public static class JoinContext
            extends BuildContext
    {
        protected static final int PROBE_ROWS_NUMBER = 1_400_000;

        @Param({"0.1", "1", "2"})
        protected double matchRate = 1;

        @Param({"bigint", "all"})
        protected String outputColumns = "bigint";

        @Param({"1", "16"})
        protected int partitionCount = 1;

        protected List<Page> probePages;
        protected List<Integer> outputChannels;

        protected OperatorFactory joinOperatorFactory;

        @Override
        @Setup
        public void setup()
        {
            super.setup();

            switch (outputColumns) {
                case "varchar" -> outputChannels = Ints.asList(0);
                case "bigint" -> outputChannels = Ints.asList(1);
                case "all" -> outputChannels = Ints.asList(0, 1, 2);
                default -> throw new UnsupportedOperationException(format("Unknown outputColumns value [%s]", hashColumns));
            }

            JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = getLookupSourceFactoryManager(this, outputChannels, partitionCount);
            joinOperatorFactory = join(
                    innerJoin(false, false),
                    true,
                    HASH_JOIN_OPERATOR_ID,
                    TEST_PLAN_NODE_ID,
                    lookupSourceFactory,
                    false,
                    types,
                    hashChannels,
                    Optional.of(outputChannels),
                    HASH_COMPILER);
            buildHash(this, lookupSourceFactory, outputChannels, partitionCount);
            initializeProbePages();
        }

        public OperatorFactory getJoinOperatorFactory()
        {
            return joinOperatorFactory;
        }

        public List<Page> getProbePages()
        {
            return probePages;
        }

        protected void initializeProbePages()
        {
            RowPagesBuilder probePagesBuilder = rowPagesBuilder(ImmutableList.of(VARCHAR, BIGINT, BIGINT));

            Random random = new Random(42);
            int remainingRows = PROBE_ROWS_NUMBER;
            int rowsInPage = 0;
            while (remainingRows > 0) {
                double roll = random.nextDouble();

                int columnA = 20 + (remainingRows % buildRowsNumber);
                int columnB = 30 + (remainingRows % buildRowsNumber);
                int columnC = 40 + (remainingRows % buildRowsNumber);

                int rowsCount = 1;
                if (matchRate < 1) {
                    // each row has matchRate chance to join
                    if (roll > matchRate) {
                        // generate not matched row
                        columnA *= -1;
                        columnB *= -1;
                        columnC *= -1;
                    }
                }
                else if (matchRate > 1) {
                    // each row has will be repeated between one and 2*matchRate times
                    roll = roll * 2 * matchRate + 1;
                    // example for matchRate == 2:
                    // roll is within [0, 5) range
                    // rowsCount is within [0, 4] range, where each value has same probability
                    // so expected rowsCount is 2
                    rowsCount = (int) Math.floor(roll);
                }

                for (int i = 0; i < rowsCount; i++) {
                    if (rowsInPage >= ROWS_PER_PAGE) {
                        probePagesBuilder.pageBreak();
                        rowsInPage = 0;
                    }
                    probePagesBuilder.row(format("%d", columnA), columnB, columnC);
                    --remainingRows;
                    rowsInPage++;
                }
            }
            probePages = probePagesBuilder.build();
        }
    }

    @Benchmark
    public JoinBridgeManager<PartitionedLookupSourceFactory> benchmarkBuildHash(BuildContext buildContext)
    {
        List<Integer> outputChannels = ImmutableList.of(0, 1, 2);
        JoinBridgeManager<PartitionedLookupSourceFactory> joinBridgeManager = getLookupSourceFactoryManager(buildContext, outputChannels, 1);
        joinBridgeManager.incrementProbeFactoryCount();
        buildHash(buildContext, joinBridgeManager, outputChannels, 1);
        return joinBridgeManager;
    }

    private static JoinBridgeManager<PartitionedLookupSourceFactory> getLookupSourceFactoryManager(BuildContext buildContext, List<Integer> outputChannels, int partitionCount)
    {
        PartitionedLookupSourceFactory factory = new PartitionedLookupSourceFactory(
                buildContext.getTypes(),
                outputChannels.stream()
                        .map(buildContext.getTypes()::get)
                        .collect(toImmutableList()),
                buildContext.getHashChannels().stream()
                        .map(buildContext.getTypes()::get)
                        .collect(toImmutableList()),
                partitionCount,
                false,
                HASH_COMPILER);
        return new JoinBridgeManager<>(
                false,
                true,
                factory,
                factory.getOutputTypes());
    }

    private static void buildHash(BuildContext buildContext, JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager, List<Integer> outputChannels, int partitionCount)
    {
        HashBuilderOperatorFactory hashBuilderOperatorFactory = new HashBuilderOperatorFactory(
                HASH_BUILD_OPERATOR_ID,
                TEST_PLAN_NODE_ID,
                lookupSourceFactoryManager,
                outputChannels,
                buildContext.getHashChannels(),
                Optional.empty(),
                OptionalInt.empty(),
                ImmutableList.of(),
                10_000,
                new PagesIndex.TestingFactory(false),
                incrementalLoadFactorHashArraySizeSupplier(buildContext.getSession()));

        Operator[] operators = IntStream.range(0, partitionCount)
                .mapToObj(_ -> buildContext.createTaskContext()
                        .addPipelineContext(0, true, true, partitionCount > 1)
                        .addDriverContext())
                .map(hashBuilderOperatorFactory::createOperator)
                .toArray(Operator[]::new);

        if (partitionCount == 1) {
            for (Page page : buildContext.getBuildPages()) {
                operators[0].addInput(page);
            }
        }
        else {
            PartitionFunction partitionGenerator = new LocalPartitionGenerator(
                    createChannelsHashGenerator(
                            buildContext.getHashChannels().stream()
                                    .map(channel -> buildContext.getTypes().get(channel))
                                    .collect(toImmutableList()),
                            Ints.toArray(buildContext.getHashChannels()),
                            HASH_COMPILER),
                    partitionCount);

            for (Page page : buildContext.getBuildPages()) {
                Page[] partitionedPages = partitionPages(page, buildContext.getTypes(), partitionCount, partitionGenerator);

                for (int i = 0; i < partitionCount; i++) {
                    operators[i].addInput(partitionedPages[i]);
                }
            }
        }

        PartitionedLookupSourceFactory lookupSourceFactory = lookupSourceFactoryManager.getJoinBridge();
        ListenableFuture<LookupSource> lookupSource = lookupSourceFactory.createLookupSource();
        for (Operator operator : operators) {
            operator.finish();
        }
        if (!lookupSource.isDone()) {
            throw new AssertionError("Expected lookup source provider to be ready");
        }
        getFutureValue(lookupSource).close();
    }

    private static Page[] partitionPages(Page page, List<Type> types, int partitionCount, PartitionFunction partitionGenerator)
    {
        PageBuilder[] builders = new PageBuilder[partitionCount];

        for (int i = 0; i < partitionCount; i++) {
            builders[i] = new PageBuilder(types);
        }

        for (int i = 0; i < page.getPositionCount(); i++) {
            int partition = partitionGenerator.getPartition(page, i);
            appendRow(builders[partition], types, page, i);
        }

        return Arrays.stream(builders)
                .map(PageBuilder::build)
                .toArray(Page[]::new);
    }

    private static void appendRow(PageBuilder pageBuilder, List<Type> types, Page page, int position)
    {
        pageBuilder.declarePosition();

        for (int channel = 0; channel < types.size(); channel++) {
            Block block = page.getBlock(channel);
            pageBuilder.getBlockBuilder(channel).append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(position));
        }
    }

    @Benchmark
    public List<Page> benchmarkJoinHash(JoinContext joinContext)
            throws Exception
    {
        DriverContext driverContext = joinContext.createTaskContext().addPipelineContext(0, true, true, false).addDriverContext();
        Operator joinOperator = joinContext.getJoinOperatorFactory().createOperator(driverContext);

        Iterator<Page> input = joinContext.getProbePages().iterator();
        ImmutableList.Builder<Page> outputPages = ImmutableList.builder();

        boolean finishing = false;
        for (int loops = 0; !joinOperator.isFinished() && loops < 1_000_000; loops++) {
            if (joinOperator.needsInput()) {
                if (input.hasNext()) {
                    Page inputPage = input.next();
                    joinOperator.addInput(inputPage);
                }
                else if (!finishing) {
                    joinOperator.finish();
                    finishing = true;
                }
            }

            Page outputPage = joinOperator.getOutput();
            if (outputPage != null) {
                outputPages.add(outputPage);
            }
        }

        joinOperator.close();

        return outputPages.build();
    }

    @Test
    public void testBenchmarkJoinHash()
            throws Exception
    {
        JoinContext joinContext = new JoinContext();
        joinContext.setup();
        benchmarkJoinHash(joinContext);
        // ensure that build side hash table is not freed
        List<Page> pages = benchmarkJoinHash(joinContext);

        // assert that there are any rows
        checkState(!pages.isEmpty());
        checkState(pages.getFirst().getPositionCount() > 0);
    }

    @Test
    public void testBenchmarkBuildHash()
    {
        BuildContext buildContext = new BuildContext();
        buildContext.setup();
        benchmarkBuildHash(buildContext);
    }

    @Test
    public void testBenchmarkBuildHashFromFilteredPages()
    {
        for (String buildPagesLayout : ImmutableList.of("region", "dictionary", "sharedDictionary")) {
            BuildContext buildContext = new BuildContext();
            buildContext.buildRowsNumber = 100_000;
            buildContext.buildPagesLayout = buildPagesLayout;
            buildContext.setup();
            benchmarkBuildHash(buildContext);
        }
    }

    static void main()
            throws RunnerException
    {
        benchmark(BenchmarkHashBuildAndJoinOperators.class).run();
    }
}
