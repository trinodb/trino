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
import io.airlift.units.DataSize;
import io.trino.ExceededMemoryLimitException;
import io.trino.RowPagesBuilder;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.ChannelSet.ChannelSetBuilder;
import io.trino.operator.SetBuilderOperator.SetBuilderOperatorFactory;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.JoinCompiler;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.MaterializedResult;
import io.trino.testing.services.junit.SequentialMethods;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;

import static com.google.common.collect.Iterables.concat;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.concurrent.MoreFutures.getDone;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createStringSequenceBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.MaterializedResult.resultBuilder;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
@SequentialMethods
public class TestHashSemiJoinOperator
{
    private ExecutorService executor;
    private ScheduledExecutorService scheduledExecutor;
    private TaskContext taskContext;
    private TypeOperators typeOperators;

    @BeforeEach
    public void setUp()
    {
        executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
        scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));
        taskContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION);
        typeOperators = new TypeOperators();
    }

    @AfterEach
    public void tearDown()
    {
        executor.shutdownNow();
        scheduledExecutor.shutdownNow();
    }

    @Test
    public void testSemiJoin()
    {
        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();

        // build
        OperatorContext operatorContext = driverContext.addOperatorContext(0, new PlanNodeId("test"), ValuesOperator.class.getSimpleName());
        RowPagesBuilder rowPagesBuilder = rowPagesBuilder(BIGINT);
        Operator buildOperator = new ValuesOperator(operatorContext, rowPagesBuilder
                .row(10L)
                .row(30L)
                .row(30L)
                .row(35L)
                .row(36L)
                .row(37L)
                .row(50L)
                .build());
        SetBuilderOperatorFactory setBuilderOperatorFactory = new SetBuilderOperatorFactory(
                1,
                new PlanNodeId("test"),
                getOnlyElement(rowPagesBuilder.getTypes()),
                0,
                10,
                new JoinCompiler(typeOperators),
                typeOperators);
        Operator setBuilderOperator = setBuilderOperatorFactory.createOperator(driverContext);

        Driver driver = Driver.createDriver(driverContext, buildOperator, setBuilderOperator);
        while (!driver.isFinished()) {
            driver.processUntilBlocked();
        }

        // probe
        List<Type> probeTypes = ImmutableList.of(BIGINT, BIGINT);
        RowPagesBuilder rowPagesBuilderProbe = rowPagesBuilder(BIGINT, BIGINT);
        List<Page> probeInput = rowPagesBuilderProbe
                .addSequencePage(10, 30, 0)
                .build();
        OperatorFactory joinOperatorFactory = HashSemiJoinOperator.createOperatorFactory(
                2,
                new PlanNodeId("test"),
                setBuilderOperatorFactory.getSetProvider(),
                rowPagesBuilderProbe.getTypes(),
                0);

        // expected
        MaterializedResult expected = resultBuilder(concat(probeTypes, ImmutableList.of(BOOLEAN)))
                .row(30L, 0L, true)
                .row(31L, 1L, false)
                .row(32L, 2L, false)
                .row(33L, 3L, false)
                .row(34L, 4L, false)
                .row(35L, 5L, true)
                .row(36L, 6L, true)
                .row(37L, 7L, true)
                .row(38L, 8L, false)
                .row(39L, 9L, false)
                .build();

        OperatorAssertion.assertOperatorEquals(joinOperatorFactory, driverContext, probeInput, expected);
    }

    @Test
    public void testSemiJoinOnVarcharType()
    {
        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();

        // build
        OperatorContext operatorContext = driverContext.addOperatorContext(0, new PlanNodeId("test"), ValuesOperator.class.getSimpleName());
        RowPagesBuilder rowPagesBuilder = rowPagesBuilder(VARCHAR);
        Operator buildOperator = new ValuesOperator(operatorContext, rowPagesBuilder
                .row("10")
                .row("30")
                .row("30")
                .row("35")
                .row("36")
                .row("37")
                .row("50")
                .build());
        SetBuilderOperatorFactory setBuilderOperatorFactory = new SetBuilderOperatorFactory(
                1,
                new PlanNodeId("test"),
                getOnlyElement(rowPagesBuilder.getTypes()),
                0,
                10,
                new JoinCompiler(typeOperators),
                typeOperators);
        Operator setBuilderOperator = setBuilderOperatorFactory.createOperator(driverContext);

        Driver driver = Driver.createDriver(driverContext, buildOperator, setBuilderOperator);
        while (!driver.isFinished()) {
            driver.processUntilBlocked();
        }

        // probe
        List<Type> probeTypes = ImmutableList.of(VARCHAR, BIGINT);
        RowPagesBuilder rowPagesBuilderProbe = rowPagesBuilder(VARCHAR, BIGINT);
        List<Page> probeInput = rowPagesBuilderProbe
                .addSequencePage(10, 30, 0)
                .build();
        OperatorFactory joinOperatorFactory = HashSemiJoinOperator.createOperatorFactory(
                2,
                new PlanNodeId("test"),
                setBuilderOperatorFactory.getSetProvider(),
                rowPagesBuilderProbe.getTypes(),
                0);

        // expected
        MaterializedResult expected = resultBuilder(concat(probeTypes, ImmutableList.of(BOOLEAN)))
                .row("30", 0L, true)
                .row("31", 1L, false)
                .row("32", 2L, false)
                .row("33", 3L, false)
                .row("34", 4L, false)
                .row("35", 5L, true)
                .row("36", 6L, true)
                .row("37", 7L, true)
                .row("38", 8L, false)
                .row("39", 9L, false)
                .build();

        OperatorAssertion.assertOperatorEquals(joinOperatorFactory, driverContext, probeInput, expected);
    }

    @Test
    public void testBuildSideNulls()
    {
        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();

        // build
        OperatorContext operatorContext = driverContext.addOperatorContext(0, new PlanNodeId("test"), ValuesOperator.class.getSimpleName());
        Type buildType = BIGINT;
        RowPagesBuilder rowPagesBuilder = rowPagesBuilder(buildType);
        Operator buildOperator = new ValuesOperator(operatorContext, rowPagesBuilder
                .row(0L)
                .row(1L)
                .row(2L)
                .row(2L)
                .row(3L)
                .row((Object) null)
                .build());
        SetBuilderOperatorFactory setBuilderOperatorFactory = new SetBuilderOperatorFactory(
                1,
                new PlanNodeId("test"),
                buildType,
                0,
                10,
                new JoinCompiler(typeOperators),
                typeOperators);
        Operator setBuilderOperator = setBuilderOperatorFactory.createOperator(driverContext);

        Driver driver = Driver.createDriver(driverContext, buildOperator, setBuilderOperator);
        while (!driver.isFinished()) {
            driver.processUntilBlocked();
        }

        // probe
        List<Type> probeTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder rowPagesBuilderProbe = rowPagesBuilder(probeTypes);
        List<Page> probeInput = rowPagesBuilderProbe
                .addSequencePage(4, 1)
                .build();
        OperatorFactory joinOperatorFactory = HashSemiJoinOperator.createOperatorFactory(
                2,
                new PlanNodeId("test"),
                setBuilderOperatorFactory.getSetProvider(),
                rowPagesBuilderProbe.getTypes(),
                0);

        // expected
        MaterializedResult expected = resultBuilder(concat(probeTypes, ImmutableList.of(BOOLEAN)))
                .row(1L, true)
                .row(2L, true)
                .row(3L, true)
                .row(4L, null)
                .build();

        OperatorAssertion.assertOperatorEquals(joinOperatorFactory, driverContext, probeInput, expected);
    }

    @Test
    public void testProbeSideNulls()
    {
        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();

        // build
        OperatorContext operatorContext = driverContext.addOperatorContext(0, new PlanNodeId("test"), ValuesOperator.class.getSimpleName());
        Type buildType = BIGINT;
        RowPagesBuilder rowPagesBuilder = rowPagesBuilder(buildType);
        Operator buildOperator = new ValuesOperator(operatorContext, rowPagesBuilder
                .row(0L)
                .row(1L)
                .row(3L)
                .build());
        SetBuilderOperatorFactory setBuilderOperatorFactory = new SetBuilderOperatorFactory(
                1,
                new PlanNodeId("test"),
                buildType,
                0,
                10,
                new JoinCompiler(typeOperators),
                typeOperators);
        Operator setBuilderOperator = setBuilderOperatorFactory.createOperator(driverContext);

        Driver driver = Driver.createDriver(driverContext, buildOperator, setBuilderOperator);
        while (!driver.isFinished()) {
            driver.processUntilBlocked();
        }

        // probe
        List<Type> probeTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder rowPagesBuilderProbe = rowPagesBuilder(probeTypes);
        List<Page> probeInput = rowPagesBuilderProbe
                .row(0L)
                .row((Object) null)
                .row(1L)
                .row(2L)
                .build();
        OperatorFactory joinOperatorFactory = HashSemiJoinOperator.createOperatorFactory(
                2,
                new PlanNodeId("test"),
                setBuilderOperatorFactory.getSetProvider(),
                rowPagesBuilderProbe.getTypes(),
                0);

        // expected
        MaterializedResult expected = resultBuilder(concat(probeTypes, ImmutableList.of(BOOLEAN)))
                .row(0L, true)
                .row(null, null)
                .row(1L, true)
                .row(2L, false)
                .build();

        OperatorAssertion.assertOperatorEquals(joinOperatorFactory, driverContext, probeInput, expected);
    }

    @Test
    public void testProbeAndBuildNulls()
    {
        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();

        // build
        OperatorContext operatorContext = driverContext.addOperatorContext(0, new PlanNodeId("test"), ValuesOperator.class.getSimpleName());
        Type buildType = BIGINT;
        RowPagesBuilder rowPagesBuilder = rowPagesBuilder(buildType);
        Operator buildOperator = new ValuesOperator(operatorContext, rowPagesBuilder
                .row(0L)
                .row(1L)
                .row((Object) null)
                .row(3L)
                .build());
        SetBuilderOperatorFactory setBuilderOperatorFactory = new SetBuilderOperatorFactory(
                1,
                new PlanNodeId("test"),
                buildType,
                0,
                10,
                new JoinCompiler(typeOperators),
                typeOperators);
        Operator setBuilderOperator = setBuilderOperatorFactory.createOperator(driverContext);

        Driver driver = Driver.createDriver(driverContext, buildOperator, setBuilderOperator);
        while (!driver.isFinished()) {
            driver.processUntilBlocked();
        }

        // probe
        List<Type> probeTypes = ImmutableList.of(BIGINT);
        RowPagesBuilder rowPagesBuilderProbe = rowPagesBuilder(probeTypes);
        List<Page> probeInput = rowPagesBuilderProbe
                .row(0L)
                .row((Object) null)
                .row(1L)
                .row(2L)
                .build();
        OperatorFactory joinOperatorFactory = HashSemiJoinOperator.createOperatorFactory(
                2,
                new PlanNodeId("test"),
                setBuilderOperatorFactory.getSetProvider(),
                rowPagesBuilderProbe.getTypes(),
                0);

        // expected
        MaterializedResult expected = resultBuilder(concat(probeTypes, ImmutableList.of(BOOLEAN)))
                .row(0L, true)
                .row(null, null)
                .row(1L, true)
                .row(2L, null)
                .build();

        OperatorAssertion.assertOperatorEquals(joinOperatorFactory, driverContext, probeInput, expected);
    }

    @Test
    public void testMemoryLimit()
    {
        assertThatThrownBy(() -> {
            DriverContext driverContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION, DataSize.ofBytes(100))
                    .addPipelineContext(0, true, true, false)
                    .addDriverContext();

            OperatorContext operatorContext = driverContext.addOperatorContext(0, new PlanNodeId("test"), ValuesOperator.class.getSimpleName());
            Type buildType = BIGINT;
            RowPagesBuilder rowPagesBuilder = rowPagesBuilder(buildType);
            Operator buildOperator = new ValuesOperator(operatorContext, rowPagesBuilder
                    .addSequencePage(10000, 20)
                    .build());
            SetBuilderOperatorFactory setBuilderOperatorFactory = new SetBuilderOperatorFactory(
                    1,
                    new PlanNodeId("test"),
                    buildType,
                    0,
                    10,
                    new JoinCompiler(typeOperators),
                    typeOperators);
            Operator setBuilderOperator = setBuilderOperatorFactory.createOperator(driverContext);

            Driver driver = Driver.createDriver(driverContext, buildOperator, setBuilderOperator);
            while (!driver.isFinished()) {
                driver.processUntilBlocked();
            }
        })
                .isInstanceOf(ExceededMemoryLimitException.class)
                .hasMessageMatching("Query exceeded per-node memory limit of.*");
    }

    @Test
    public void testSetGrowthReservesOldAndNewTables()
    {
        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
        SetBuilderOperatorFactory setBuilderOperatorFactory = new SetBuilderOperatorFactory(
                1,
                new PlanNodeId("test"),
                BIGINT,
                0,
                10,
                new JoinCompiler(typeOperators),
                typeOperators);
        Operator setBuilderOperator = setBuilderOperatorFactory.createOperator(driverContext);
        OperatorContext operatorContext = setBuilderOperator.getOperatorContext();

        // the set grows when it is 15/16 full, so 959 values fit in 1,024 slots and 1,919 values grow it once more, to 2,048 slots
        setBuilderOperator.addInput(new Page(createLongSequenceBlock(0, 959)));
        long before = operatorContext.getOperatorStats().getUserMemoryReservation().toBytes();
        setBuilderOperator.addInput(new Page(createLongSequenceBlock(959, 1919)));
        long after = operatorContext.getOperatorStats().getUserMemoryReservation().toBytes();

        // while copying, the set holds both the old and the new tables, but only one set instance
        long expectedPeak = before + after - instanceSize(FlatSet.class);
        assertThat(operatorContext.getOperatorStats().getPeakUserMemoryReservation().toBytes()).isEqualTo(expectedPeak);

        // the published set is the one the reservation counts
        setBuilderOperator.finish();
        assertThat(operatorContext.getOperatorStats().getUserMemoryReservation().toBytes()).isEqualTo(after);
        assertThat(getDone(setBuilderOperatorFactory.getSetProvider().getChannelSet()).getEstimatedSizeInBytes()).isEqualTo(after);
    }

    @Test
    public void testRefusedSetGrowthAllocatesNothing()
    {
        // in one page, the set grows to 1,024 slots, then needs about 28 kB while growing to 2,048 slots
        assertRefusedSetGrowth(BIGINT, createLongSequenceBlock(0, 960), 24_000);
        // the value would need a new 128 kB chunk
        assertRefusedSetGrowth(VARCHAR, createStringsBlock("x".repeat(4096)), 64 * 1024);
    }

    private void assertRefusedSetGrowth(Type type, Block values, long memoryLimit)
    {
        LocalMemoryContext memoryContext = createLimitedMemoryContext(memoryLimit);
        ChannelSetBuilder channelSetBuilder = new ChannelSetBuilder(type, typeOperators, memoryContext);

        assertThatThrownBy(() -> channelSetBuilder.addAll(values))
                .isInstanceOf(ExceededMemoryLimitException.class)
                .hasMessageMatching("Query exceeded per-node memory limit of.*");
        // the set did not allocate the refused tables or chunk
        assertThat(channelSetBuilder.build().getEstimatedSizeInBytes()).isEqualTo(memoryContext.getBytes());
    }

    @Test
    public void testSetUsableAfterRefusedChunk()
    {
        LocalMemoryContext memoryContext = createLimitedMemoryContext(64 * 1024);
        ChannelSetBuilder channelSetBuilder = new ChannelSetBuilder(VARCHAR, typeOperators, memoryContext);
        assertThatThrownBy(() -> channelSetBuilder.addAll(createStringsBlock("x".repeat(4096))))
                .isInstanceOf(ExceededMemoryLimitException.class);

        // 20 values grow the set past 16 slots, which copies every published slot
        channelSetBuilder.addAll(createStringSequenceBlock(0, 20));
        ChannelSet channelSet = channelSetBuilder.build();
        assertThat(channelSet.size()).isEqualTo(20);
        assertThat(channelSet.contains(createStringsBlock(""), 0)).isFalse();
    }

    private LocalMemoryContext createLimitedMemoryContext(long memoryLimit)
    {
        return createTaskContext(executor, scheduledExecutor, TEST_SESSION, DataSize.ofBytes(memoryLimit))
                .addPipelineContext(0, true, true, false)
                .addDriverContext()
                .addOperatorContext(0, new PlanNodeId("test"), SetBuilderOperator.class.getSimpleName())
                .localUserMemoryContext();
    }
}
