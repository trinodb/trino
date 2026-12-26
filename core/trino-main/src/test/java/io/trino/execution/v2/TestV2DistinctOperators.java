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
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.ExceededMemoryLimitException;
import io.trino.operator.DistinctLimitOperator.DistinctLimitOperatorFactory;
import io.trino.operator.DriverContext;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.MarkDistinctOperator.MarkDistinctOperatorFactory;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.OperatorContext;
import io.trino.operator.TaskContext;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createEmptyLongsBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.v2.TestingBatches.batchOf;
import static io.trino.execution.v2.V2DriverHarness.collect;
import static io.trino.execution.v2.V2DriverHarness.sink;
import static io.trino.execution.v2.V2DriverHarness.source;
import static io.trino.execution.v2.V2DriverHarness.values;
import static io.trino.operator.OperatorAssertion.toPages;
import static io.trino.operator.PageAssertions.assertSameDataInOrder;
import static io.trino.spi.StandardErrorCode.EXCEEDED_LOCAL_MEMORY_LIMIT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static org.assertj.core.api.Assertions.assertThat;

@Timeout(30)
final class TestV2DistinctOperators
{
    private static final PlanNodeId NODE_ID = new PlanNodeId("distinct");
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final FlatHashStrategyCompiler HASH_STRATEGY_COMPILER =
            new FlatHashStrategyCompiler(TYPE_OPERATORS, new NullSafeHashCompiler(TYPE_OPERATORS));

    private final V2DriverHarness harness = V2DriverHarness.create(DataSize.of(16, MEGABYTE));

    @AfterEach
    void tearDown()
    {
        harness.close();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testMarkDistinctParityWithStock(boolean singleBigint)
            throws Exception
    {
        List<Type> sourceTypes = singleBigint ? ImmutableList.of(BIGINT, VARCHAR) : ImmutableList.of(VARCHAR, BIGINT, BIGINT);
        List<Integer> distinctChannels = singleBigint ? ImmutableList.of(0) : ImmutableList.of(0, 1);
        List<Type> distinctTypes = singleBigint ? ImmutableList.of(BIGINT) : ImmutableList.of(VARCHAR, BIGINT);
        List<Type> outputTypes = ImmutableList.<Type>builder().addAll(sourceTypes).add(BOOLEAN).build();

        List<Page> input = singleBigint
                ? ImmutableList.of(
                new Page(createEmptyLongsBlock(), createStringsBlock()),
                new Page(createLongsBlock(10L, 20L, null, 10L, null), createStringsBlock("p0", "p1", "p2", "p3", "p4")),
                new Page(createLongsBlock(30L, 40L), createStringsBlock("p5", "p6")),
                new Page(RunLengthEncodedBlock.create(BIGINT, 10L, 3), createStringsBlock("p7", "p8", "p9")))
                : ImmutableList.of(
                new Page(createStringsBlock(), createEmptyLongsBlock(), createEmptyLongsBlock()),
                new Page(createStringsBlock("a", "a", null, null, "b"), createLongsBlock(1L, 1L, null, 2L, 1L), createLongsBlock(0L, 1L, 2L, 3L, 4L)),
                new Page(createStringsBlock("c", "d"), createLongsBlock(3L, 4L), createLongsBlock(5L, 6L)),
                new Page(createStringsBlock("a", null), createLongsBlock(1L, null), createLongsBlock(7L, 8L)));

        DriverContext stockDriver = harness.newDriver();
        List<Page> expected = toPages(
                new MarkDistinctOperatorFactory(1, NODE_ID, sourceTypes, distinctChannels, HASH_STRATEGY_COMPILER),
                stockDriver,
                input);
        stockDriver.getOperatorContexts().forEach(OperatorContext::destroy);
        List<Page> actual = harness.run(
                input,
                MarkDistinctOperator.createOperatorFactory(1, NODE_ID, distinctTypes, distinctChannels, HASH_STRATEGY_COMPILER));

        assertSameDataInOrder(outputTypes, actual, expected);
        harness.assertReservation(0);
    }

    @Test
    void testMarkDistinctBorrowedBatchKeepsNonDistinctUnloadedAndSafeAcrossMutation()
            throws Exception
    {
        byte[] backing = new byte[32];
        Batch.Column unused = _ -> {
            throw new AssertionError("Unexpected payload load");
        };
        List<Boolean> marks = new ArrayList<>();
        OperatorFactory operator = MarkDistinctOperator.createOperatorFactory(1, NODE_ID, ImmutableList.of(VARCHAR), ImmutableList.of(0), HASH_STRATEGY_COMPILER);

        harness.submit(
                source(_ -> output -> {
                    Block first = mutableStrings(backing, "alpha", "beta", "alpha");
                    assertThat(output.emitFinal(batchOf(3, Batch.Column.fixed(first), unused))).isTrue();
                    Arrays.fill(backing, (byte) 'X');
                    Block second = mutableStrings(backing, "alpha", "gamma", "beta");
                    assertThat(output.emitFinal(batchOf(3, Batch.Column.fixed(second), unused))).isTrue();
                }),
                ImmutableList.of(operator),
                sink(2, _ -> batch -> {
                    Block mask = batch.block(2);
                    for (int i = 0; i < mask.getPositionCount(); i++) {
                        marks.add(BOOLEAN.getBoolean(mask, i));
                    }
                    return true;
                })).awaitSuccess();

        assertThat(marks).containsExactly(true, true, false, false, true, false);
        harness.assertReservation(0);
    }

    @Test
    void testMarkDistinctEarlyStopAndHardCap()
            throws Exception
    {
        OperatorFactory operator = MarkDistinctOperator.createOperatorFactory(1, NODE_ID, ImmutableList.of(BIGINT), ImmutableList.of(0), HASH_STRATEGY_COMPILER);
        List<Page> stopped = new ArrayList<>();
        harness.submit(
                ImmutableList.of(new Page(createLongsBlock(1L, 2L, 1L)), new Page(createLongsBlock(3L, 4L))),
                ImmutableList.of(operator),
                _ -> batch -> {
                    stopped.add(TestingBatches.copy(batch));
                    return false;
                }).awaitSuccess();
        assertThat(stopped).hasSize(1);
        harness.assertReservation(0);

        assertExceedsMemoryLimit(
                MarkDistinctOperator.createOperatorFactory(1, NODE_ID, ImmutableList.of(BIGINT), ImmutableList.of(0), HASH_STRATEGY_COMPILER),
                ImmutableList.of(new Page(createLongSequenceBlock(0, 8192))));
    }

    @ParameterizedTest
    @ValueSource(longs = {0L, 2L, 3L, 10L})
    void testDistinctLimitParityWithStock(long limit)
            throws Exception
    {
        List<Type> sourceTypes = ImmutableList.of(VARCHAR, BIGINT, BIGINT);
        List<Integer> distinctChannels = ImmutableList.of(0, 1);
        List<Type> distinctTypes = ImmutableList.of(VARCHAR, BIGINT);
        List<Page> input = ImmutableList.of(
                new Page(createStringsBlock(), createEmptyLongsBlock(), createEmptyLongsBlock()),
                new Page(createStringsBlock("a", "a", null, "b"), createLongsBlock(1L, 1L, null, 2L), createLongsBlock(10L, 11L, 12L, 13L)),
                new Page(createStringsBlock("b", "c", "d"), createLongsBlock(2L, 3L, 4L), createLongsBlock(14L, 15L, 16L)));

        if (limit == 0) {
            AtomicBoolean produced = new AtomicBoolean();
            List<Page> actual = new ArrayList<>();
            harness.submit(
                    source(_ -> output -> {
                        produced.set(true);
                        output.emitPage(input.get(1));
                    }),
                    ImmutableList.of(DistinctLimitOperator.createOperatorFactory(1, NODE_ID, distinctTypes, distinctChannels, 0, HASH_STRATEGY_COMPILER)),
                    collect(2, actual)).awaitSuccess();
            assertThat(produced).isFalse();
            assertThat(actual).isEmpty();
            harness.assertReservation(0);
            return;
        }

        DriverContext stockDriver = harness.newDriver();
        List<Page> expected = toPages(
                new DistinctLimitOperatorFactory(1, NODE_ID, sourceTypes, distinctChannels, limit, HASH_STRATEGY_COMPILER),
                stockDriver,
                input);
        stockDriver.getOperatorContexts().forEach(OperatorContext::destroy);
        List<Page> actual = harness.run(
                input,
                DistinctLimitOperator.createOperatorFactory(1, NODE_ID, distinctTypes, distinctChannels, limit, HASH_STRATEGY_COMPILER));

        assertSameDataInOrder(distinctTypes, actual, expected);
        harness.assertReservation(0);
    }

    @Test
    void testDistinctLimitBorrowedBatchReleasesHashBeforeFinalEmitAndHardCap()
            throws Exception
    {
        byte[] backing = new byte[32];
        Batch.Column unused = _ -> {
            throw new AssertionError("Unexpected payload load");
        };
        List<String> outputValues = new ArrayList<>();
        AtomicLong operatorBytesOnFinalEmit = new AtomicLong(-1);
        AtomicLong operatorBytesOnFirstEmit = new AtomicLong(-1);
        OperatorFactory operator = DistinctLimitOperator.createOperatorFactory(1, NODE_ID, ImmutableList.of(VARCHAR), ImmutableList.of(0), 3, HASH_STRATEGY_COMPILER);

        DriverContext driver = harness.newDriver();
        harness.submit(
                driver,
                source(_ -> output -> {
                    Block first = mutableStrings(backing, "alpha", "beta", "alpha");
                    assertThat(output.emitFinal(batchOf(3, Batch.Column.fixed(first), unused))).isTrue();
                    Arrays.fill(backing, (byte) 'X');
                    Block second = mutableStrings(backing, "alpha", "gamma", "delta");
                    assertThat(output.emitFinal(batchOf(3, Batch.Column.fixed(second), unused))).isFalse();
                }),
                ImmutableList.of(operator),
                sink(2, _ -> batch -> {
                    long operatorBytes = driver.getV2Accounting().operators().get(1).operatorMemory().usedBytesOpaque();
                    if (operatorBytesOnFirstEmit.get() < 0) {
                        operatorBytesOnFirstEmit.set(operatorBytes);
                    }
                    else {
                        operatorBytesOnFinalEmit.set(operatorBytes);
                    }
                    Block values = batch.block(0);
                    for (int i = 0; i < values.getPositionCount(); i++) {
                        outputValues.add(VARCHAR.getSlice(values, i).toStringUtf8());
                    }
                    return true;
                }),
                Optional.empty()).awaitSuccess();

        assertThat(outputValues).containsExactly("alpha", "beta", "gamma");
        assertThat(operatorBytesOnFirstEmit.get()).isGreaterThan(1024L);
        assertThat(operatorBytesOnFinalEmit.get()).isLessThan(1024L);
        harness.assertReservation(0);

        // Downstream early stop before limit releases hash memory cleanly.
        List<Page> stopped = new ArrayList<>();
        harness.submit(
                ImmutableList.of(new Page(createLongsBlock(1L, 2L)), new Page(createLongsBlock(3L, 4L))),
                ImmutableList.of(DistinctLimitOperator.createOperatorFactory(1, NODE_ID, ImmutableList.of(BIGINT), ImmutableList.of(0), 100, HASH_STRATEGY_COMPILER)),
                _ -> batch -> {
                    stopped.add(TestingBatches.copy(batch));
                    return false;
                }).awaitSuccess();
        assertThat(stopped).hasSize(1);
        harness.assertReservation(0);

        assertExceedsMemoryLimit(
                DistinctLimitOperator.createOperatorFactory(1, NODE_ID, ImmutableList.of(BIGINT), ImmutableList.of(0), 50_000, HASH_STRATEGY_COMPILER),
                ImmutableList.of(new Page(createLongSequenceBlock(0, 8192))));
    }

    private static Block mutableStrings(byte[] backing, String... values)
    {
        int[] offsets = new int[values.length + 1];
        int offset = 0;
        for (int i = 0; i < values.length; i++) {
            byte[] encoded = values[i].getBytes(UTF_8);
            System.arraycopy(encoded, 0, backing, offset, encoded.length);
            offset += encoded.length;
            offsets[i + 1] = offset;
        }
        return new VariableWidthBlock(values.length, Slices.wrappedBuffer(backing), offsets, Optional.empty());
    }

    private static void assertExceedsMemoryLimit(OperatorFactory operator, List<Page> input)
    {
        ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-v2-distinct-limit-%s"));
        try {
            TaskContext task = V2DriverHarness.v2TaskContext(
                    directExecutor(),
                    executor,
                    TEST_SESSION,
                    DataSize.of(16, KILOBYTE),
                    DataSize.of(16, KILOBYTE));
            DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
            var src = values(input);
            var snk = sink(2, _ -> _ -> true);
            try (src; snk) {
                assertTrinoExceptionThrownBy(() -> Driver.run(driver, V2DriverHarness.syncControl(), src, ImmutableList.of(operator), snk, Optional.empty(), () -> {}))
                        .isInstanceOf(ExceededMemoryLimitException.class)
                        .hasErrorCode(EXCEEDED_LOCAL_MEMORY_LIMIT);
            }
            assertThat(driver.getMemoryUsage()).isZero();
            assertThat(task.getMemoryReservation().toBytes()).isZero();
        }
        finally {
            executor.shutdownNow();
        }
    }
}
