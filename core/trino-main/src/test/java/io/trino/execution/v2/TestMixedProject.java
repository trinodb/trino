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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.DriverContext;
import io.trino.operator.TaskContext;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import io.trino.sql.gen.PageFunctionCompiler;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.v2.V2DriverHarness.v2TaskContext;
import static io.trino.metadata.InternalFunctionBundle.extractFunctions;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.stream.IntStream.range;
import static org.assertj.core.api.Assertions.assertThat;

@Timeout(30)
final class TestMixedProject
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution(extractFunctions(Functions.class));
    private static final PageFunctionCompiler COMPILER = FUNCTIONS.getPageFunctionCompiler(100);
    private static final PlanNodeId ID = new PlanNodeId("mixed");
    private static final ThreadLocal<Counts> COUNTS = ThreadLocal.withInitial(Counts::new);

    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-mixed-project-%s"));
    private final TaskContext task = v2TaskContext(directExecutor(), executor, TEST_SESSION);
    private final DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();

    @AfterEach
    void tearDown()
    {
        executor.shutdownNow();
        assertThat(driver.getMemoryUsage()).isZero();
        assertThat(driver.getRevocableMemoryUsage()).isZero();
        var pool = task.getQueryContext().getMemoryPool();
        assertThat(pool.getReservedBytes()).isZero();
        assertThat(pool.getReservedRevocableBytes()).isZero();
    }

    private enum Layout
    {
        APPEND,
        COMPUTED_FIRST,
        DROP_ALTERNATE,
        REPEATED,
    }

    @ParameterizedTest
    @CsvSource({
            "APPEND, 2",
            "COMPUTED_FIRST, 2",
            "DROP_ALTERNATE, 2",
            "REPEATED, 2",
            "APPEND, 4096",
            "COMPUTED_FIRST, 4096",
            "DROP_ALTERNATE, 4096",
            "REPEATED, 4096",
    })
    void testWideProject(Layout layout, int rows)
            throws Exception
    {
        int width = 128;
        int pages = 4;
        // Negative entries denote the same safe conversion of the first input.
        int[] order = switch (layout) {
            case APPEND -> IntStream.concat(range(0, width), IntStream.of(-1)).toArray();
            case COMPUTED_FIRST -> IntStream.concat(IntStream.of(-1), range(0, width)).toArray();
            case DROP_ALTERNATE -> IntStream.concat(range(0, width / 2).map(i -> i * 2), IntStream.of(-1)).toArray();
            case REPEATED -> new int[] {-1, 127, 3, 127, -1, 0, 3};
        };
        Expression computed = function("mixed_value", 0);
        var projections = IntStream.of(order)
                .mapToObj(channel -> channel < 0 ? computed : symbol(channel).toSymbolReference())
                .collect(toImmutableList());
        var reads = new AtomicInteger();
        var delivered = new AtomicInteger();
        Source source = output -> {
            for (int page = 0; page < pages; page++) {
                int start = page * rows;
                Batch batch = Batch.source(rows, width, _ -> false, channel -> {
                    reads.incrementAndGet();
                    int first = channel * 100_000 + start;
                    return createLongSequenceBlock(first, first + rows);
                });
                try {
                    assertThat(output.emitFinal(batch)).isTrue();
                }
                finally {
                    batch.release();
                }
            }
        };
        Sink sink = batch -> {
            int start = delivered.getAndIncrement() * rows;
            assertThat(batch.channelCount()).isEqualTo(order.length);
            assertThat(batch.positionCount()).isEqualTo(rows);
            assertThat(COUNTS.get().values).isEqualTo(start);
            for (int channel = order.length - 1; channel >= 0; channel--) {
                Block block = batch.block(channel);
                for (int row = 0; row < rows; row++) {
                    long expected = order[channel] < 0 ? ~(start + row) : order[channel] * 100_000L + start + row;
                    if (block.isNull(row) || BIGINT.getLong(block, row) != expected) {
                        throw new AssertionError("Wrong result at channel %s, row %s".formatted(channel, start + row));
                    }
                }
            }
            assertThat(COUNTS.get().values).isEqualTo(start + rows);
            return true;
        };
        run(source, ImmutableList.of(project(width, projections)), sink);
        assertThat(delivered).hasValue(pages);
        int distinctInputs = (int) IntStream.of(order).map(channel -> Math.max(0, channel)).distinct().count();
        assertThat(reads).hasValue(pages * distinctInputs);
    }

    @ParameterizedTest
    @CsvSource({"3, 2", "2, 3"})
    void testPartialLayout(int bound, int actual)
            throws Exception
    {
        var project = project(bound, ImmutableList.of(symbol(0).toSymbolReference(), symbol(1).toSymbolReference(), function("mixed_value", 1)));
        run(output -> output.emitFinal(Batch.source(1, actual, _ -> false, channel -> createLongsBlock(channel + 7))), ImmutableList.of(project), batch -> {
            assertThat(batch.channelCount()).isEqualTo(3);
            assertThat(BIGINT.getLong(batch.block(2), 0)).isEqualTo(~8L);
            assertThat(BIGINT.getLong(batch.block(1), 0)).isEqualTo(8);
            return true;
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testAliasesAndVolatileCallsBeforeLimit(boolean accepts)
            throws Exception
    {
        var width = new AtomicInteger(4);
        var payloadRows = new AtomicInteger();
        Source source = output -> {
            Batch input = Batch.source(4, 3, positions -> {
                assertThat(positions.size()).isOne();
                if (accepts) {
                    width.set(1);
                }
                return accepts;
            }, channel -> switch (channel) {
                case 0 -> createLongSequenceBlock(10, 10 + width.get());
                case 1 -> {
                    payloadRows.addAndGet(width.get());
                    yield createLongSequenceBlock(20, 20 + width.get());
                }
                default -> throw new AssertionError("unused input");
            });
            try {
                Batch aliases = input.project(1, 0, 1, 2, 0);
                assertThat(output.emitFinal(aliases)).isFalse();
            }
            finally {
                input.release();
            }
        };
        Expression next = function("mixed_next", 4);
        Expression value = function("mixed_value", 0);
        var project = project(5, ImmutableList.of(next, value, symbol(4).toSymbolReference(), next, symbol(2).toSymbolReference(), value, symbol(3).toSymbolReference()));
        run(source, ImmutableList.of(project, limit()), batch -> {
            assertThat(batch.positionCount()).isOne();
            assertThat(COUNTS.get().sequence).isEqualTo(8);
            assertThat(COUNTS.get().values).isZero();
            assertThat(payloadRows).hasValue(0);
            assertThat(BIGINT.getLong(batch.block(3), 0)).isEqualTo(5);
            assertThat(BIGINT.getLong(batch.block(0), 0)).isOne();
            assertThat(BIGINT.getLong(batch.block(2), 0)).isEqualTo(10);
            assertThat(BIGINT.getLong(batch.block(4), 0)).isEqualTo(20);
            assertThat(BIGINT.getLong(batch.block(5), 0)).isEqualTo(~20L);
            assertThat(batch.block(1)).isSameAs(batch.block(5));
            assertThat(COUNTS.get().values).isOne();
            assertThat(COUNTS.get().sequence).isEqualTo(8);
            return true;
        });
        assertThat(payloadRows).hasValue(accepts ? 1 : 4);
    }

    @Test
    void testOrdinaryDeliveryPreservesWiderAlias()
            throws Exception
    {
        var deliveries = new AtomicInteger();
        Source source = output -> {
            Batch input = Batch.source(4, 3, _ -> {
                throw new AssertionError("reader narrowed before last use");
            }, channel -> createLongSequenceBlock(channel * 10, channel * 10 + 4));
            try {
                Batch aliases = input.project(0, 1, 2, 2);
                assertThat(output.emit(aliases.select(positionsRange(1, 2)))).isTrue();
                assertThat(output.emitFinal(aliases)).isTrue();
            }
            finally {
                input.release();
            }
        };
        var project = project(4, ImmutableList.of(function("mixed_value", 3), symbol(1).toSymbolReference(), symbol(3).toSymbolReference()));
        run(source, ImmutableList.of(project), batch -> {
            boolean first = deliveries.getAndIncrement() == 0;
            assertThat(batch.positionCount()).isEqualTo(first ? 2 : 4);
            assertThat(BIGINT.getLong(batch.block(0), 0)).isEqualTo(first ? ~21L : ~20L);
            assertThat(BIGINT.getLong(batch.block(1), 0)).isEqualTo(first ? 11 : 10);
            assertThat(BIGINT.getLong(batch.block(2), batch.positionCount() - 1)).isEqualTo(first ? 22 : 23);
            return true;
        });
        assertThat(deliveries).hasValue(2);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testWideProjectionSlicesWithinMemoryLimit(boolean eager)
            throws Exception
    {
        int rows = 5_000;
        int widthBytes = 2_000;
        var cappedTask = v2TaskContext(directExecutor(), executor, TEST_SESSION, DataSize.of(4, MEGABYTE), DataSize.of(1, GIGABYTE));
        var cappedDriver = cappedTask.addPipelineContext(0, true, true, false).addDriverContext();
        var col = new Symbol(eager ? VARCHAR : BIGINT, "c0");
        Expression expr = eager
                ? rpad(col, new Constant(BIGINT, (long) widthBytes), "x")
                : FUNCTIONS.functionCallBuilder("mixed_pad").addArgument(BIGINT, col.toSymbolReference()).build();
        var operator = ProjectOperator.createOperatorFactory(1, ID, COMPILER, FUNCTIONS.getPlannerContext(), TEST_SESSION, ImmutableList.of(expr), new ChannelLayout(ImmutableList.of(col)).channels());
        Block inputBlock = eager
                ? createStringsBlock(IntStream.range(0, rows).mapToObj(_ -> "a").collect(toImmutableList()))
                : createLongsBlock(IntStream.range(0, rows).map(_ -> widthBytes).toArray());
        var deliveries = new AtomicInteger();
        var deliveredRows = new AtomicInteger();
        runOn(cappedDriver, output -> output.emitFinal(Batch.stable(new Page(inputBlock))), ImmutableList.of(operator), batch -> {
            deliveries.incrementAndGet();
            Block out = batch.block(0);
            for (int i = 0; i < batch.positionCount(); i++) {
                assertThat(VARCHAR.getSlice(out, i).length()).isEqualTo(widthBytes);
            }
            deliveredRows.addAndGet(batch.positionCount());
            return true;
        });
        assertThat(deliveredRows).hasValue(rows);
        assertThat(deliveries.get()).isGreaterThan(1);
        assertThat(cappedTask.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
    }

    @Test
    void testVolatileExpressionDoesNotRerunOnOverflow()
            throws Exception
    {
        int pageRows = 2_048;
        var lenSym = new Symbol(BIGINT, "c0");
        var textSym = new Symbol(VARCHAR, "c1");
        Expression next = FUNCTIONS.functionCallBuilder("mixed_next").addArgument(BIGINT, lenSym.toSymbolReference()).build();
        Expression padX = rpad(textSym, lenSym.toSymbolReference(), "x");
        Expression padY = rpad(textSym, lenSym.toSymbolReference(), "y");
        var operator = ProjectOperator.createOperatorFactory(1, ID, COMPILER, FUNCTIONS.getPlannerContext(), TEST_SESSION, ImmutableList.of(next, padX, padY), new ChannelLayout(ImmutableList.of(lenSym, textSym)).channels());
        int[] narrowLengths = IntStream.range(0, pageRows).map(_ -> 8).toArray();
        int[] skewedLengths = IntStream.range(0, pageRows).map(i -> i < pageRows / 2 ? 8 : 5_000).toArray();
        Block texts = createStringsBlock(IntStream.range(0, pageRows).mapToObj(_ -> "a").collect(toImmutableList()));
        var deliveries = new AtomicInteger();
        var seen = new AtomicInteger();
        var volatileCalls = new AtomicInteger();
        runOn(driver, output -> {
            assertThat(output.emitFinal(Batch.stable(new Page(createLongsBlock(narrowLengths), texts)))).isTrue();
            assertThat(output.emitFinal(Batch.stable(new Page(createLongsBlock(skewedLengths), texts)))).isTrue();
            volatileCalls.set(COUNTS.get().sequence);
        }, ImmutableList.of(operator), batch -> {
            deliveries.incrementAndGet();
            for (int i = 0; i < batch.positionCount(); i++) {
                int row = seen.getAndIncrement();
                int expectedLen = row >= pageRows + pageRows / 2 ? 5_000 : 8;
                assertThat(BIGINT.getLong(batch.block(0), i)).isEqualTo(row + 1L);
                assertThat(VARCHAR.getSlice(batch.block(1), i).length()).isEqualTo(expectedLen);
                assertThat(VARCHAR.getSlice(batch.block(2), i).length()).isEqualTo(expectedLen);
            }
            return true;
        });
        assertThat(seen).hasValue(pageRows * 2);
        assertThat(volatileCalls).hasValue(pageRows * 2);
        assertThat(deliveries.get()).isGreaterThan(2);
    }

    private void run(Source source, List<OperatorFactory> operators, Sink sink)
            throws Exception
    {
        runOn(driver, source, operators, sink);
    }

    private void runOn(DriverContext targetDriver, Source source, List<OperatorFactory> operators, Sink sink)
            throws Exception
    {
        try (var scheduler = FairScheduler.newInstance(1);
                var reader = new EndpointFactory<Source>(0, ID, "reader", _ -> output -> {
                    try {
                        source.produce(output);
                    }
                    finally {
                        COUNTS.remove();
                    }
                });
                var output = new EndpointFactory<Sink>(operators.size() + 1, ID, "output", _ -> sink)) {
            var running = TestingExchangeDriver.submit(scheduler, targetDriver, reader, operators, output, () -> {});
            getFutureValue(running.done());
        }
        var project = targetDriver.getOperatorStats().get(1);
        assertThat(project.getOperatorType()).isEqualTo("ProjectOperator");
        assertThat(project.getInputPositions()).isPositive();
        assertThat(project.getOutputPositions()).isEqualTo(project.getInputPositions());
    }

    private static OperatorFactory limit()
    {
        return new OperatorFactory(2, ID, "limit", _ -> new LimitOperator(1));
    }

    private static Symbol symbol(int channel)
    {
        return new Symbol(BIGINT, "c" + channel);
    }

    private static OperatorFactory project(int width, List<Expression> expressions)
    {
        var layout = new ChannelLayout(range(0, width).mapToObj(TestMixedProject::symbol).collect(toImmutableList()));
        return ProjectOperator.createOperatorFactory(1, ID, COMPILER, FUNCTIONS.getPlannerContext(), TEST_SESSION, expressions, layout.channels());
    }

    private static Expression function(String name, int channel)
    {
        return FUNCTIONS.functionCallBuilder(name).addArgument(BIGINT, symbol(channel).toSymbolReference()).build();
    }

    private static Expression rpad(Symbol text, Expression length, String pad)
    {
        return FUNCTIONS.functionCallBuilder("rpad")
                .addArgument(VARCHAR, text.toSymbolReference())
                .addArgument(BIGINT, length)
                .addArgument(VARCHAR, new Constant(VARCHAR, Slices.utf8Slice(pad)))
                .build();
    }

    private static final class Counts
    {
        private int sequence;
        private int values;
    }

    public static final class Functions
    {
        private Functions() {}

        @ScalarFunction(value = "mixed_value", neverFails = true)
        @SqlType(StandardTypes.BIGINT)
        public static long value(@SqlType(StandardTypes.BIGINT) long value)
        {
            COUNTS.get().values++;
            return ~value;
        }

        @ScalarFunction(value = "mixed_next", deterministic = false, neverFails = true)
        @SqlType(StandardTypes.BIGINT)
        public static long next(@SqlType(StandardTypes.BIGINT) long value)
        {
            return ++COUNTS.get().sequence;
        }

        @ScalarFunction(value = "mixed_pad", neverFails = true)
        @SqlType(StandardTypes.VARCHAR)
        public static Slice pad(@SqlType(StandardTypes.BIGINT) long length)
        {
            COUNTS.get().values++;
            return Slices.utf8Slice("x".repeat((int) length));
        }
    }
}
