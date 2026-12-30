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
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.SqlScalarFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.project.InputPageProjection;
import io.trino.operator.project.PageProcessor;
import io.trino.operator.scalar.ChoicesSpecializedSqlScalarFunction;
import io.trino.operator.scalar.SpecializedSqlScalarFunction;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.Signature;
import io.trino.sql.gen.ExpressionCompiler;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.MaterializedResult;
import io.trino.testing.PageConsumerOperator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.lang.invoke.MethodHandle;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Function;
import java.util.function.Supplier;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.operator.OperatorAssertion.assertOperatorEquals;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.EQUAL;
import static io.trino.spi.function.OperatorType.LESS_THAN_OR_EQUAL;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.gen.PageFunctionCompiler.INTERRUPT_CHECK_INTERVAL;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.testing.TestingTaskContext.createTaskContext;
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
                0,
                OptionalLong.empty());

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
    public void testFlushAtDownstreamLimit()
            throws Exception
    {
        OperatorFactory factory = FilterAndProjectOperator.createOperatorFactory(
                0,
                new PlanNodeId("test"),
                () -> new PageProcessor(Optional.empty(), ImmutableList.of(new InputPageProjection(0))),
                ImmutableList.of(BIGINT),
                DataSize.of(64, KILOBYTE),
                256,
                OptionalLong.of(2));

        try (Operator operator = factory.duplicate().createOperator(driverContext)) {
            operator.addInput(rowPagesBuilder(BIGINT).row(1L).buildPage());
            assertThat(operator.getOutput()).isNull();

            // Flush before finish, leaving truncation to the limit operator.
            operator.addInput(rowPagesBuilder(BIGINT).row(2L).row(3L).buildPage());
            Page expected = rowPagesBuilder(BIGINT).row(1L).row(2L).row(3L).buildPage();
            assertPageEquals(ImmutableList.of(BIGINT), operator.getOutput(), expected);
        }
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
                2,
                OptionalLong.empty());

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
        int totalRows = INTERRUPT_CHECK_INTERVAL * 3;
        MethodHandle handle = insertArguments(
                methodHandle(TestFilterAndProjectOperator.class, "parkUntilInterrupted", AtomicInteger.class, CountDownLatch.class, long.class),
                0,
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
        TestingFunctionResolution functionResolution = new TestingFunctionResolution(
                InternalFunctionBundle.builder()
                        .function(scalarFunction)
                        .build());
        ResolvedFunction slowFunction = functionResolution.resolveFunction("test_park_until_interrupted", fromTypes(BIGINT));

        Reference col0 = new Reference(BIGINT, "$col_0");
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0);
        Function<DynamicFilter, PageProcessor> processorFactory = functionResolution.getExpressionCompiler()
                .compilePageProcessor(
                        getCharVarcharCoercion(TEST_SESSION),
                        true,
                        true,
                        true,
                        false,
                        Optional.empty(),
                        Optional.empty(),
                        ImmutableList.of(call(slowFunction, col0)),
                        layout,
                        Optional.empty(),
                        OptionalInt.of(totalRows));
        Supplier<PageProcessor> processor = () -> processorFactory.apply(DynamicFilter.EMPTY);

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
                totalRows,
                OptionalLong.empty());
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

    public static long parkUntilInterrupted(AtomicInteger invocations, CountDownLatch started, long value)
    {
        if (invocations.incrementAndGet() == 1) {
            started.countDown();
            long deadline = System.nanoTime() + SECONDS.toNanos(10);
            while (!Thread.currentThread().isInterrupted() && System.nanoTime() < deadline) {
                LockSupport.parkNanos(MILLISECONDS.toNanos(1));
            }
        }
        return value + 1;
    }
}
