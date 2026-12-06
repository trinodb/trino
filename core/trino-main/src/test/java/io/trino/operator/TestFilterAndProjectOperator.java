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
import io.airlift.testing.TestingTicker;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.SqlScalarFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.project.InputChannels;
import io.trino.operator.project.PageProcessor;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.SelectedPositions;
import io.trino.operator.scalar.ChoicesSpecializedSqlScalarFunction;
import io.trino.operator.scalar.SpecializedSqlScalarFunction;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.Signature;
import io.trino.sql.PlannerContext;
import io.trino.sql.gen.ExpressionCompiler;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.MaterializedResult;
import io.trino.testing.PageConsumerOperator;
import io.trino.transaction.TransactionManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.lang.invoke.MethodHandle;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.operator.OperatorAssertion.assertOperatorEquals;
import static io.trino.operator.OperatorAssertion.finishOperator;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.EQUAL;
import static io.trino.spi.function.OperatorType.LESS_THAN_OR_EQUAL;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.gen.PageFunctionCompiler.INTERRUPT_CHECK_INTERVAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.TestingPlannerContext.plannerContextBuilder;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static io.trino.transaction.InMemoryTransactionManager.createTestTransactionManager;
import static io.trino.util.Reflection.methodHandle;
import static java.lang.invoke.MethodHandles.insertArguments;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
public class TestFilterAndProjectOperator
{
    private ExecutorService executor;
    private ScheduledExecutorService scheduledExecutor;
    private DriverContext driverContext;

    @BeforeEach
    public void setUp()
    {
        executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
        scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));

        driverContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION)
                .addPipelineContext(0, true, true, false)
                .addDriverContext();
    }

    @AfterEach
    public void tearDown()
    {
        executor.shutdownNow();
        scheduledExecutor.shutdownNow();
    }

    @Test
    public void test()
    {
        List<Page> input = rowPagesBuilder(VARCHAR, BIGINT)
                .addSequencePage(100, 0, 0)
                .build();

        TestingFunctionResolution functionResolution = new TestingFunctionResolution();

        Reference col0 = new Reference(VARCHAR, "$col_0");
        Reference col1 = new Reference(BIGINT, "$col_1");
        Map<Symbol, Integer> layout = ImmutableMap.of(
                new Symbol(VARCHAR, "$col_0"), 0,
                new Symbol(BIGINT, "$col_1"), 1);

        Expression filter = call(
                functionResolution.resolveOperator(LESS_THAN_OR_EQUAL, ImmutableList.of(BIGINT, BIGINT)),
                col1,
                new Constant(BIGINT, 9L));

        Expression field0 = col0;
        Expression add5 = call(
                functionResolution.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT)),
                col1,
                new Constant(BIGINT, 5L));

        ExpressionCompiler compiler = functionResolution.getExpressionCompiler();
        Supplier<PageProcessor> processor = compiler.compilePageProcessor(TEST_SESSION, Optional.of(filter), ImmutableList.of(field0, add5), layout);

        OperatorFactory operatorFactory = FilterAndProjectOperator.createOperatorFactory(
                0,
                new PlanNodeId("test"),
                processor,
                ImmutableList.of(VARCHAR, BIGINT),
                DataSize.ofBytes(0),
                0);

        MaterializedResult expected = MaterializedResult.resultBuilder(VARCHAR, BIGINT)
                .row("0", 5L)
                .row("1", 6L)
                .row("2", 7L)
                .row("3", 8L)
                .row("4", 9L)
                .row("5", 10L)
                .row("6", 11L)
                .row("7", 12L)
                .row("8", 13L)
                .row("9", 14L)

                .build();

        assertOperatorEquals(operatorFactory, driverContext, input, expected);
    }

    @Test
    public void testMergeOutput()
    {
        List<Page> input = rowPagesBuilder(VARCHAR, BIGINT)
                .addSequencePage(100, 0, 0)
                .addSequencePage(100, 0, 0)
                .addSequencePage(100, 0, 0)
                .addSequencePage(100, 0, 0)
                .build();

        TestingFunctionResolution functionResolution = new TestingFunctionResolution();

        Reference col1 = new Reference(BIGINT, "$col_1");
        Map<Symbol, Integer> layout = ImmutableMap.of(
                new Symbol(BIGINT, "$col_1"), 1);

        Expression filter = call(
                functionResolution.resolveOperator(EQUAL, ImmutableList.of(BIGINT, BIGINT)),
                col1,
                new Constant(BIGINT, 10L));

        ExpressionCompiler compiler = functionResolution.getExpressionCompiler();
        Supplier<PageProcessor> processor = compiler.compilePageProcessor(TEST_SESSION, Optional.of(filter), ImmutableList.of(col1), layout);

        OperatorFactory operatorFactory = FilterAndProjectOperator.createOperatorFactory(
                0,
                new PlanNodeId("test"),
                processor,
                ImmutableList.of(BIGINT),
                DataSize.of(64, KILOBYTE),
                2);

        List<Page> expected = rowPagesBuilder(BIGINT)
                .row(10L)
                .row(10L)
                .row(10L)
                .row(10L)
                .build();

        assertOperatorEquals(operatorFactory, ImmutableList.of(BIGINT), driverContext, input, expected);
    }

    @Test
    public void testDriverInterruptDuringProjection()
            throws Exception
    {
        AtomicInteger invocations = new AtomicInteger();
        CountDownLatch started = new CountDownLatch(1);
        // Preceding batches (1, 2, 4, ..., INTERRUPT_CHECK_INTERVAL) evaluate 2 * INTERRUPT_CHECK_INTERVAL - 1 rows;
        // the next batch of size 2 * INTERRUPT_CHECK_INTERVAL parks on its first row and aborts at the end of its first strip.
        int rowsBeforeMultiStripBatch = (INTERRUPT_CHECK_INTERVAL * 2) - 1;
        int totalRows = rowsBeforeMultiStripBatch + (INTERRUPT_CHECK_INTERVAL * 3);
        TestingFunctionResolution functionResolution = createBlockingFunctionResolution(rowsBeforeMultiStripBatch + 1, invocations, started);
        ResolvedFunction slowFunction = functionResolution.resolveFunction("test_park_until_interrupted", fromTypes(BIGINT));

        Reference col0 = new Reference(BIGINT, "$col_0");
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0);
        Supplier<PageProcessor> processor = functionResolution.getExpressionCompiler()
                .compilePageProcessor(TEST_SESSION, Optional.empty(), ImmutableList.of(call(slowFunction, col0)), layout);

        List<Page> input = rowPagesBuilder(BIGINT)
                .addSequencePage(totalRows, 0)
                .build();
        ValuesOperator source = new ValuesOperator(driverContext.addOperatorContext(0, new PlanNodeId("source"), "values"), input);
        OperatorFactory filterAndProjectFactory = FilterAndProjectOperator.createOperatorFactory(
                1,
                new PlanNodeId("project"),
                processor,
                ImmutableList.of(BIGINT),
                DataSize.of(64, KILOBYTE),
                totalRows);
        Operator filterAndProject = filterAndProjectFactory.createOperator(driverContext);
        PageConsumerOperator sink = new PageConsumerOperator(driverContext.addOperatorContext(2, new PlanNodeId("sink"), "sink"), _ -> {}, page -> page);

        Driver driver = Driver.createDriver(driverContext, source, filterAndProject, sink);
        Future<?> processFuture = executor.submit(() -> driver.processForDuration(new Duration(10, SECONDS)));

        assertThat(started.await(10, SECONDS)).isTrue();
        driver.close();

        assertThatThrownBy(() -> processFuture.get(10, SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCause(new TrinoException(GENERIC_INTERNAL_ERROR, "Driver was interrupted"));
        assertThat(invocations.get()).isEqualTo(rowsBeforeMultiStripBatch + INTERRUPT_CHECK_INTERVAL);
        assertThat(driver.getDestroyedFuture().isDone()).isTrue();
    }

    @Test
    public void testDriverInterruptDuringFilter()
            throws Exception
    {
        AtomicInteger invocations = new AtomicInteger();
        CountDownLatch started = new CountDownLatch(1);
        int totalRows = INTERRUPT_CHECK_INTERVAL * 3;
        TestingFunctionResolution functionResolution = createBlockingFunctionResolution(1, invocations, started);
        ResolvedFunction slowFunction = functionResolution.resolveFunction("test_park_until_interrupted", fromTypes(BIGINT));

        Reference col0 = new Reference(BIGINT, "$col_0");
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0);
        Expression filter = comparison(GREATER_THAN, call(slowFunction, col0), new Constant(BIGINT, 0L));
        Supplier<PageProcessor> processor = functionResolution.getExpressionCompiler()
                .compilePageProcessor(TEST_SESSION, Optional.of(filter), ImmutableList.of(col0), layout);

        List<Page> input = rowPagesBuilder(BIGINT)
                .addSequencePage(totalRows, 0)
                .build();
        ValuesOperator source = new ValuesOperator(driverContext.addOperatorContext(0, new PlanNodeId("source"), "values"), input);
        OperatorFactory filterAndProjectFactory = FilterAndProjectOperator.createOperatorFactory(
                1,
                new PlanNodeId("filter"),
                processor,
                ImmutableList.of(BIGINT),
                DataSize.of(64, KILOBYTE),
                totalRows);
        Operator filterAndProject = filterAndProjectFactory.createOperator(driverContext);
        PageConsumerOperator sink = new PageConsumerOperator(driverContext.addOperatorContext(2, new PlanNodeId("sink"), "sink"), _ -> {}, page -> page);

        Driver driver = Driver.createDriver(driverContext, source, filterAndProject, sink);
        Future<?> processFuture = executor.submit(() -> driver.processForDuration(new Duration(10, SECONDS)));

        assertThat(started.await(10, SECONDS)).isTrue();
        driver.close();

        assertThatThrownBy(() -> processFuture.get(10, SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCause(new TrinoException(GENERIC_INTERNAL_ERROR, "Driver was interrupted"));
        assertThat(invocations.get()).isEqualTo(INTERRUPT_CHECK_INTERVAL);
        assertThat(driver.getDestroyedFuture().isDone()).isTrue();
    }

    @Test
    public void testYieldingBetweenSlowSmallBatches()
            throws Exception
    {
        TestingTicker ticker = new TestingTicker();
        AtomicInteger evaluatedRows = new AtomicInteger();
        PageProjection slowSmallProjection = new PageProjection()
        {
            @Override
            public boolean isDeterministic()
            {
                return false;
            }

            @Override
            public InputChannels getInputChannels()
            {
                return new InputChannels(0);
            }

            @Override
            public Block project(ConnectorSession session, SourcePage page, SelectedPositions selectedPositions)
            {
                page.getBlock(0);
                if (evaluatedRows.addAndGet(selectedPositions.size()) == 1) {
                    driverContext.getYieldSignal().forceYieldForTesting();
                }
                ticker.increment(200, MILLISECONDS);
                BlockBuilder builder = BOOLEAN.createFixedSizeBlockBuilder(selectedPositions.size());
                for (int i = 0; i < selectedPositions.size(); i++) {
                    BOOLEAN.writeBoolean(builder, true);
                }
                return builder.build();
            }
        };

        PageProcessor pageProcessor = new PageProcessor(
                Optional.empty(),
                Optional.empty(),
                ImmutableList.of(slowSmallProjection),
                OptionalInt.of(1),
                ticker);
        OperatorFactory operatorFactory = FilterAndProjectOperator.createOperatorFactory(
                0,
                new PlanNodeId("test"),
                () -> pageProcessor,
                ImmutableList.of(BOOLEAN),
                DataSize.of(64, KILOBYTE),
                10);

        try (Operator operator = operatorFactory.createOperator(driverContext)) {
            operator.addInput(rowPagesBuilder(BIGINT).addSequencePage(10, 0).build().get(0));

            // Yields after the first 1-row batch even though MergePages wants 10 rows
            assertThat(operator.getOutput()).isNull();
            assertThat(evaluatedRows.get()).isEqualTo(1);

            driverContext.getYieldSignal().resetYieldForTesting();
            List<Page> remainingPages = finishOperator(operator);
            assertThat(evaluatedRows.get()).isEqualTo(10);
            assertThat(remainingPages).extracting(Page::getPositionCount).containsExactly(10);
        }
    }

    public static long parkUntilInterrupted(int interruptOnInvocation, AtomicInteger invocations, CountDownLatch started, long value)
    {
        if (invocations.incrementAndGet() == interruptOnInvocation) {
            started.countDown();
            long deadline = System.nanoTime() + SECONDS.toNanos(10);
            while (!Thread.currentThread().isInterrupted() && System.nanoTime() < deadline) {
                LockSupport.parkNanos(MILLISECONDS.toNanos(1));
            }
        }
        return value + 1;
    }

    private static TestingFunctionResolution createBlockingFunctionResolution(int interruptOnInvocation, AtomicInteger invocations, CountDownLatch started)
    {
        MethodHandle handle = insertArguments(
                methodHandle(TestFilterAndProjectOperator.class, "parkUntilInterrupted", int.class, AtomicInteger.class, CountDownLatch.class, long.class),
                0,
                interruptOnInvocation,
                invocations,
                started);
        SqlScalarFunction scalarFunction = new SqlScalarFunction(FunctionMetadata.scalarBuilder("test_park_until_interrupted")
                .signature(Signature.builder()
                        .returnType(BIGINT)
                        .argumentType(BIGINT)
                        .build())
                .hidden()
                .description("test blocking scalar function")
                .build())
        {
            @Override
            public SpecializedSqlScalarFunction specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies)
            {
                return new ChoicesSpecializedSqlScalarFunction(boundSignature, FAIL_ON_NULL, ImmutableList.of(NEVER_NULL), handle);
            }
        };

        TransactionManager transactionManager = createTestTransactionManager();
        PlannerContext plannerContext = plannerContextBuilder()
                .withTransactionManager(transactionManager)
                .addFunctions(InternalFunctionBundle.builder().function(scalarFunction).build())
                .build();
        return new TestingFunctionResolution(transactionManager, plannerContext);
    }
}
