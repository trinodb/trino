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
import io.airlift.units.DataSize;
import io.trino.operator.DriverContext;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.MarkDistinctOperator.MarkDistinctOperatorFactory;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.OperatorContext;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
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
import java.util.concurrent.atomic.AtomicLong;

import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.block.BlockAssertions.createEmptyLongsBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.v2.TestV2DistinctLimitOperator.assertExceedsMemoryLimit;
import static io.trino.execution.v2.TestV2DistinctLimitOperator.mutableStrings;
import static io.trino.execution.v2.TestingBatches.batchOf;
import static io.trino.execution.v2.TestingBatches.collectPages;
import static io.trino.execution.v2.TestingBatches.fromPage;
import static io.trino.execution.v2.V2DriverHarness.sink;
import static io.trino.execution.v2.V2DriverHarness.source;
import static io.trino.operator.OperatorAssertion.toPages;
import static io.trino.operator.PageAssertions.assertSameDataInOrder;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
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
    void testMarkDistinctChargesCopiedKeys()
            throws Exception
    {
        int rows = 16_384;
        long copiedKeysBytes = new LongArrayBlock(rows, Optional.empty(), new long[rows]).getRetainedSizeInBytes();
        var retained = new AtomicLong();
        List<Page> output = new ArrayList<>();
        var running = harness.submit(
                source(context -> out -> {
                    // Too far apart for a dense table, so the hash has its full size from the first batch on
                    assertThat(out.emitFinal(fromPage(new Page(createLongsBlock(0L, 1_000_000L))))).isTrue();
                    retained.set(context.driverContext().getV2Accounting().operators().get(1).operatorMemory().usedBytesOpaque());
                    // The keys are known, so this batch adds nothing but its group ids and the hash's copy of its keys
                    assertThat(out.emitFinal(fromPage(new Page(DictionaryBlock.create(rows, createLongsBlock(0L, 1_000_000L), new int[rows]))))).isTrue();
                }),
                ImmutableList.of(MarkDistinctOperator.createOperatorFactory(1, NODE_ID, ImmutableList.of(BIGINT), ImmutableList.of(0), HASH_STRATEGY_COMPILER)),
                sink(2, _ -> collectPages(output)));
        running.awaitSuccess();

        assertThat(output.stream().mapToInt(Page::getPositionCount).sum()).isEqualTo(2 + rows);
        assertThat(running.driver().getOperatorStats().get(1).getPeakUserMemoryReservation().toBytes())
                .isEqualTo(retained.get() + sizeOfIntArray(rows) + copiedKeysBytes);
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
                ImmutableList.of(new Page(createLongsBlock(0L, 1_000_000L))));
    }
}
