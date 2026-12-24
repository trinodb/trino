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
import com.google.common.primitives.Ints;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.array.LongBigArray;
import io.trino.execution.v2.scheduler.DriverGate;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.GroupedTopNBuilder;
import io.trino.operator.GroupedTopNRankBuilder;
import io.trino.operator.GroupedTopNRowNumberBuilder;
import io.trino.operator.NoChannelGroupByHash;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.PageOrdering;
import io.trino.operator.SimplePageWithPositionEqualsAndHash;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.TopNRankingNode.RankingType;
import io.trino.type.BlockTypeOperators;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.allocate;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.MAX_PARTIAL_TOP_N_MEMORY;
import static io.trino.block.BlockAssertions.createIntsBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createRepeatedValuesBlock;
import static io.trino.block.BlockAssertions.createShortDecimalsBlock;
import static io.trino.block.BlockAssertions.createStringSequenceBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.v2.TestingBatches.collectPages;
import static io.trino.execution.v2.V2DriverHarness.batches;
import static io.trino.execution.v2.V2DriverHarness.collect;
import static io.trino.operator.GroupByHash.createGroupByHash;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.operator.UpdateMemory.NOOP;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.plan.TopNRankingNode.RankingType.DENSE_RANK;
import static io.trino.sql.planner.plan.TopNRankingNode.RankingType.RANK;
import static io.trino.sql.planner.plan.TopNRankingNode.RankingType.ROW_NUMBER;
import static io.trino.testing.MaterializedResult.resultBuilder;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(30)
final class TestV2TopNRankingOperator
{
    private static final List<Type> TYPES = ImmutableList.of(BIGINT, VARCHAR, BIGINT);
    private static final List<Type> OUTPUT_TYPES = ImmutableList.of(BIGINT, VARCHAR, BIGINT, BIGINT);
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final OrderingCompiler ORDERING = new OrderingCompiler(TYPE_OPERATORS);
    private static final FlatHashStrategyCompiler HASH = new FlatHashStrategyCompiler(TYPE_OPERATORS, new NullSafeHashCompiler(TYPE_OPERATORS));
    private static final BlockTypeOperators BLOCK_OPERATORS = new BlockTypeOperators(TYPE_OPERATORS);
    private static final Session SESSION = Session.builder(TEST_SESSION)
            .setSystemProperty(MAX_PARTIAL_TOP_N_MEMORY, "1B")
            .build();

    private final V2DriverHarness harness = V2DriverHarness.create(DataSize.of(32, MEGABYTE), SESSION);

    @AfterEach
    void tearDown()
    {
        harness.close();
    }

    @ParameterizedTest
    @EnumSource(value = RankingType.class, names = {"ROW_NUMBER", "RANK"})
    void testPartialAndFinal(RankingType ranking)
            throws Exception
    {
        // The final key breaks ties only for row_number. Rank keeps every peer
        // at the cutoff and skips the ranks occupied by earlier ties.
        List<Page> input = rowPagesBuilder(TYPES)
                .row(5L, "A", 1L)
                .row(9L, "A", 2L)
                .row(null, null, 3L)
                .row(7L, "B", 4L)
                .row(9L, "A", 5L)
                .row(null, "B", 6L)
                .row(4L, "A", 15L)
                .pageBreak()
                .row(7L, "A", 7L)
                .row(5L, "A", 8L)
                .row(10L, "B", 9L)
                .row(3L, null, 10L)
                .row(null, null, 11L)
                .row(7L, "A", 12L)
                .row(7L, "B", 13L)
                .row(6L, "B", 14L)
                .build();

        List<Page> candidates = run(harness, input, factory(ranking, true));
        // The one-byte threshold forces independent flushes of both input pages.
        assertThat(candidates).hasSize(2).allSatisfy(page -> assertThat(page.getChannelCount()).isEqualTo(TYPES.size()));
        assertThat(candidates).extracting(Page::getPositionCount).containsExactly(6, 8);

        List<Page> results = run(harness, candidates, factory(ranking, false));
        assertThat(results).singleElement().satisfies(page -> assertThat(page.getChannelCount()).isEqualTo(OUTPUT_TYPES.size()));
        var expected = resultBuilder(OUTPUT_TYPES)
                .row(9L, "A", 2L, 1L)
                .row(9L, "A", 5L, ranking == RANK ? 1L : 2L)
                .row(7L, "A", 7L, 3L)
                .row(10L, "B", 9L, 1L)
                .row(7L, "B", 4L, 2L)
                .row(7L, "B", 13L, ranking == RANK ? 2L : 3L)
                .row(3L, null, 10L, 1L)
                .row(null, null, 3L, 2L)
                .row(null, null, 11L, ranking == RANK ? 2L : 3L);
        if (ranking == RANK) {
            expected.row(7L, "A", 12L, 3L);
        }
        assertEqualsIgnoreOrder(toMaterializedResult(OUTPUT_TYPES, results).getMaterializedRows(), expected.build().getMaterializedRows());
    }

    @ParameterizedTest
    @EnumSource(value = SortOrder.class, names = {"ASC_NULLS_LAST", "DESC_NULLS_LAST"})
    void testGlobalRank(SortOrder order)
            throws Exception
    {
        var profit = createDecimalType(7, 2);
        List<Type> types = ImmutableList.of(INTEGER, profit);
        List<Integer> sortChannels = ImmutableList.of(1);
        var ordering = ORDERING.compilePageOrdering(ImmutableList.of(profit), sortChannels, ImmutableList.of(order));
        var partial = TopNRankingOperator.createOperatorFactory(
                1, new PlanNodeId("partial"), RANK, types, ImmutableList.of(), sortChannels, 10, true, HASH, ordering, BLOCK_OPERATORS);
        var ranking = TopNRankingOperator.createOperatorFactory(
                1, new PlanNodeId("final"), RANK, types, ImmutableList.of(), sortChannels, 10, false, HASH, ordering, BLOCK_OPERATORS);

        // The first partial flushes twice. Both zeroes start at local rank 1.
        List<Page> first = ImmutableList.of(
                new Page(createIntsBlock(21, 22), createShortDecimalsBlock("0.00", null)),
                new Page(createIntsBlock(23, 24), createShortDecimalsBlock(null, "0.00")));
        List<Page> candidates = new ArrayList<>(run(harness, first, partial));

        // A second driver has nine rows on either side of zero. Both local
        // peers at rank 10 must survive, even though that takes eleven rows.
        Page input = new Page(
                createIntsBlock(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20),
                createShortDecimalsBlock(
                        "-1.50",
                        "-1.50",
                        "-1.50",
                        "-1.25",
                        "-1.25",
                        "-1.25",
                        "-1.25",
                        "-1.25",
                        "-1.25",
                        "0.00",
                        "0.00",
                        "1.25",
                        "1.25",
                        "1.25",
                        "1.25",
                        "1.25",
                        "1.50",
                        "1.50",
                        "1.50",
                        "1.50"));
        candidates.addAll(run(harness, ImmutableList.of(input), partial));
        assertThat(candidates).extracting(Page::getPositionCount).containsExactly(2, 2, 11);
        assertThat(candidates).allSatisfy(page -> assertThat(page.getChannelCount()).isEqualTo(2));

        List<RankedItem> results = new ArrayList<>();
        harness.submit(candidates, ImmutableList.of(ranking), _ -> batch -> {
            Page page = requireNonNull(batch.stablePage());
            assertThat(page.getChannelCount()).isEqualTo(3);
            for (int position = 0; position < page.getPositionCount(); position++) {
                assertThat(page.getBlock(1).isNull(position)).isFalse();
                results.add(new RankedItem(
                        INTEGER.getInt(page.getBlock(0), position),
                        profit.getLong(page.getBlock(1), position),
                        BIGINT.getLong(page.getBlock(2), position)));
            }
            return true;
        }).awaitSuccess();

        var expected = ImmutableList.<RankedItem>builder()
                .add(new RankedItem(10, 0, 10), new RankedItem(11, 0, 10), new RankedItem(21, 0, 10), new RankedItem(24, 0, 10));
        if (order == ASC_NULLS_LAST) {
            expected.add(new RankedItem(1, -150, 1), new RankedItem(2, -150, 1), new RankedItem(3, -150, 1));
            for (int item = 4; item <= 9; item++) {
                expected.add(new RankedItem(item, -125, 4));
            }
        }
        else {
            expected.add(new RankedItem(17, 150, 1), new RankedItem(18, 150, 1), new RankedItem(19, 150, 1), new RankedItem(20, 150, 1));
            for (int item = 12; item <= 16; item++) {
                expected.add(new RankedItem(item, 125, 5));
            }
        }
        assertEqualsIgnoreOrder(results, expected.build());
    }

    private record RankedItem(int item, long cents, long rank) {}

    @Test
    void testPartialWithoutEarlyFlush()
            throws Exception
    {
        Session session = Session.builder(TEST_SESSION).setSystemProperty(MAX_PARTIAL_TOP_N_MEMORY, "0B").build();
        // The first page has enough unused backing storage for the row
        // manager to compact it, even though all three rows qualify.
        var scores = createLongSequenceBlock(0, 10_000).getRegion(0, 3);
        var partition = RunLengthEncodedBlock.create(VARCHAR, null, 3);
        Page first = new Page(scores, partition, createLongSequenceBlock(0, 3));
        Page second = new Page(createLongSequenceBlock(3, 6), partition, createLongSequenceBlock(3, 6));

        try (var noFlush = V2DriverHarness.create(DataSize.of(32, MEGABYTE), session)) {
            List<Page> output = run(noFlush, ImmutableList.of(first, second), factory(ROW_NUMBER, true));
            assertThat(first.getBlock(0)).isSameAs(scores);
            assertThat(output).hasSize(1);
            assertThat(toMaterializedResult(TYPES, output).getMaterializedRows()).containsExactlyElementsOf(resultBuilder(TYPES)
                    .row(5L, null, 5L)
                    .row(4L, null, 4L)
                    .row(3L, null, 3L)
                    .build().getMaterializedRows());
        }
    }

    @Test
    void testEmptyAndUnsupported()
            throws Exception
    {
        harness.submit(ImmutableList.of(), ImmutableList.of(factory(ROW_NUMBER, false)), _ -> _ -> {
            throw new AssertionError("Unexpected output");
        }).awaitSuccess();
        harness.submit(ImmutableList.of(), ImmutableList.of(factory(RANK, false, ImmutableList.of())), _ -> _ -> {
            throw new AssertionError("Unexpected global rank");
        }).awaitSuccess();
        harness.submit(ImmutableList.of(), ImmutableList.of(factory(ROW_NUMBER, false, ImmutableList.of())), _ -> _ -> {
            throw new AssertionError("Unexpected global row_number");
        }).awaitSuccess();
        assertThatThrownBy(() -> factory(DENSE_RANK, false)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> factory(DENSE_RANK, false, ImmutableList.of())).isInstanceOf(IllegalArgumentException.class);

        // Unpartitioned ROW_NUMBER keeps the global top N rows across pages.
        List<Page> input = rowPagesBuilder(TYPES)
                .row(10L, "a", 1L)
                .row(30L, "b", 2L)
                .pageBreak()
                .row(20L, "a", 3L)
                .row(40L, "c", 4L)
                .build();
        List<Page> partial = run(harness, input, factory(ROW_NUMBER, true, ImmutableList.of()));
        List<Page> ranked = run(harness, partial, factory(ROW_NUMBER, false, ImmutableList.of()));
        assertThat(toMaterializedResult(OUTPUT_TYPES, ranked).getMaterializedRows()).containsExactlyElementsOf(resultBuilder(OUTPUT_TYPES)
                .row(40L, "c", 4L, 1L)
                .row(30L, "b", 2L, 2L)
                .row(20L, "a", 3L, 3L)
                .build().getMaterializedRows());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testStopDuringFlush(boolean partial)
            throws Exception
    {
        Page input = peers(4096, 512);
        List<Page> output = new ArrayList<>();
        var running = harness.submit(ImmutableList.of(input, input), ImmutableList.of(factory(RANK, partial)), _ -> batch -> {
            output.add(requireNonNull(batch.stablePage()));
            return false;
        });
        running.awaitSuccess();
        assertThat(output).singleElement().satisfies(page -> {
            assertThat(page.getPositionCount()).isBetween(1, input.getPositionCount() - 1);
            assertThat(page.getChannelCount()).isEqualTo(partial ? 3 : 4);
        });
        assertThat(running.driver().getOperatorStats().getFirst().getOutputPositions()).isEqualTo(partial ? 4096 : 8192);
    }

    @ParameterizedTest
    @CsvSource({"true, true", "true, false", "false, true", "false, false"})
    void testPartitionGrowth(boolean partial, boolean cancel)
            throws Exception
    {
        int rows = 6000;
        Page input = new Page(createLongSequenceBlock(0, rows), createStringSequenceBlock(0, rows), createLongSequenceBlock(0, rows));
        // A partial finishes the page and drops the old hash table before it waits. A final waits as the table grows.
        var hash = createGroupByHash(SESSION, ImmutableList.of(VARCHAR), false, 1000, HASH, () -> partial);
        var reference = new GroupedTopNRowNumberBuilder(TYPES, ordering(ROW_NUMBER), 3, !partial, new int[] {1}, hash);
        assertThat(reference.processPage(input).process()).isEqualTo(partial);
        long expected = reference.getEstimatedSizeInBytes();

        var pool = harness.memoryPool();
        var pressure = harness.task().aggregateUserMemoryContext().newLocalMemoryContext("pressure");
        pressure.setBytes(pool.getFreeBytes() - input.getRetainedSizeInBytes() - expected);
        try {
            List<Page> output = new ArrayList<>();
            var running = harness.submit(ImmutableList.of(input), ImmutableList.of(factory(ROW_NUMBER, partial)), _ -> collectPages(output));
            running.assertBlocked(MEMORY);
            assertThat(output).isEmpty();
            assertThat(running.operatorBytes(1)).isEqualTo(expected);
            assertThat(pool.getFreeBytes()).isZero();
            if (cancel) {
                running.cancel();
                assertThat(output).isEmpty();
            }
            else {
                pressure.setBytes(0);
                running.awaitSuccess();
                assertThat(output).singleElement().satisfies(page -> {
                    assertThat(page.getPositionCount()).isEqualTo(rows);
                    assertThat(page.getChannelCount()).isEqualTo(partial ? 3 : 4);
                    for (int position = 0; position < rows; position++) {
                        assertThat(BIGINT.getLong(page.getBlock(0), position)).isEqualTo(position);
                        if (!partial) {
                            assertThat(BIGINT.getLong(page.getBlock(3), position)).isOne();
                        }
                    }
                });
            }
            assertThat(pool.getReservedBytes()).isEqualTo(pressure.getBytes());
        }
        finally {
            pressure.close();
        }
    }

    @ParameterizedTest
    @EnumSource(value = RankingType.class, names = {"ROW_NUMBER", "RANK"})
    void testResultBuffersWithNullColumns(RankingType ranking)
    {
        int positions = 3072;
        Page input = new Page(
                RunLengthEncodedBlock.create(BIGINT, null, positions),
                RunLengthEncodedBlock.create(VARCHAR, null, positions),
                createLongSequenceBlock(0, positions));
        var hash = createGroupByHash(SESSION, ImmutableList.of(VARCHAR), false, 1000, HASH, NOOP);
        GroupedTopNBuilder builder;
        if (ranking == ROW_NUMBER) {
            builder = new GroupedTopNRowNumberBuilder(TYPES, ordering(ranking), positions, true, new int[] {1}, hash);
        }
        else {
            builder = new GroupedTopNRankBuilder(TYPES, ordering(ranking), peerStrategy(), 3, true, new int[] {1}, hash);
        }

        assertThat(builder.processPage(input).process()).isTrue();
        var pages = builder.buildResult();
        Page page = pages.next();
        assertThat(page.getPositionCount()).isEqualTo(positions);
        assertThat(page.getBlock(0)).isInstanceOf(RunLengthEncodedBlock.class);
        assertThat(page.getBlock(1)).isInstanceOf(RunLengthEncodedBlock.class);
        long draining = builder.getEstimatedSizeInBytes();
        assertThat(pages.hasNext()).isFalse();
        // All-null columns collapse to tiny output blocks. Their old work
        // arrays must already be gone while the caller holds the page.
        var buffer = new LongBigArray();
        buffer.ensureCapacity(positions);
        long scratch = buffer.sizeOf() * (ranking == RANK ? 2 : 1);
        assertThat(draining - builder.getEstimatedSizeInBytes()).isEqualTo(scratch + new PageBuilder(OUTPUT_TYPES).getRetainedSizeInBytes());
    }

    private enum Outcome
    {
        CANCEL_RETAINED,
        CANCEL_RESULT_MEMORY,
        CANCEL_OUTPUT,
        DRAIN,
    }

    @ParameterizedTest
    @EnumSource(Outcome.class)
    void testLastPageAndTiedRows(Outcome outcome)
            throws Exception
    {
        assertLastPageAndTiedRows(outcome, ImmutableList.of(1));
        assertLastPageAndTiedRows(outcome, ImmutableList.of());
    }

    private void assertLastPageAndTiedRows(Outcome outcome, List<Integer> partitionChannels)
            throws Exception
    {
        // All rows are peers at rank 1. The drain arrays grow beyond the rank
        // bound, and the repeated string expands to fill the result.
        int positions = 2048;
        Page input = peers(positions, 384);
        var reference = new GroupedTopNRankBuilder(
                TYPES,
                ordering(RANK),
                peerStrategy(),
                3,
                true,
                Ints.toArray(partitionChannels),
                partitionChannels.isEmpty() ? new NoChannelGroupByHash() : createGroupByHash(SESSION, ImmutableList.of(VARCHAR), false, 1000, HASH, NOOP));
        assertThat(reference.processPage(input).process()).isTrue();
        long retained = input.getRetainedSizeInBytes() + reference.getEstimatedSizeInBytes();
        var pages = reference.buildResult();
        Page expected = pages.next();
        long draining = reference.getEstimatedSizeInBytes();
        long result = draining + expected.getRetainedSizeInBytes();
        assertThat(result).isGreaterThan(retained);
        assertThat(pages.hasNext()).isFalse();

        var gate = new DriverGate();
        var ranking = factory(RANK, false, partitionChannels);
        var gated = new OperatorFactory(ranking.operatorId(), ranking.planNodeId(), ranking.name(), context ->
                ranking.createOperator(new ExecutionContext(context.driverContext(), context.stats(), gate.bind(context.control()))));
        var pool = harness.memoryPool();
        var pressure = harness.task().aggregateUserMemoryContext().newLocalMemoryContext("pressure");
        boolean retaining = outcome == Outcome.CANCEL_RETAINED;
        pressure.setBytes(pool.getFreeBytes() - (retaining ? retained : result));
        var accepted = harness.task().aggregateUserMemoryContext().newLocalMemoryContext("accepted");
        var pending = new AtomicReference<Page>();
        var credit = SettableFuture.<Void>create();
        try {
            var running = harness.submit(ImmutableList.of(input), ImmutableList.of(gated), context -> batch -> {
                Page page = requireNonNull(batch.stablePage());
                pending.set(page);
                context.await(credit, OUTPUT);
                assertThat(page.getPositionCount()).isEqualTo(positions);
                for (int position = 0; position < positions; position++) {
                    assertThat(BIGINT.getLong(page.getBlock(3), position)).isOne();
                }
                accepted.setBytes(page.getRetainedSizeInBytes());
                gate.pause();
                return true;
            });
            running.assertBlocked(MEMORY);
            var driver = running.driver();
            var operators = driver.getV2Accounting().operators();
            assertThat(pending).hasValue(null);
            assertThat(pool.getFreeBytes()).isZero();
            assertThat(driver.getMemoryUsage()).isEqualTo(retaining ? retained : result);
            assertThat(running.operatorBytes(0)).isEqualTo(retaining ? input.getRetainedSizeInBytes() : 0);
            assertThat(operators.get(1).outputPositions()).isZero();

            if (outcome == Outcome.CANCEL_OUTPUT || outcome == Outcome.DRAIN) {
                pressure.setBytes(0);
                running.assertBlocked(OUTPUT);
                assertThat(pending.get().getRetainedSizeInBytes()).isEqualTo(expected.getRetainedSizeInBytes());
                assertThat(operators.getLast().operatorMemory().primarySlotBytesOpaque()).isZero();
                assertThat(running.emittingOperatorBytes(1)).isEqualTo(expected.getRetainedSizeInBytes());
                assertThat(running.operatorBytes(1)).isEqualTo(result);
                harness.assertReservation(result);
            }

            if (outcome == Outcome.DRAIN) {
                credit.set(null);
                running.assertBlocked(OPERATOR);
                // After delivery only the reusable drain buffers and live state
                // remain charged, even when paused before the next pull.
                harness.runPeer(() -> {
                    assertThat(running.emittingOperatorBytes(1)).isZero();
                    assertThat(running.operatorBytes(1)).isEqualTo(draining);
                    assertThat(accepted.getBytes()).isEqualTo(expected.getRetainedSizeInBytes());
                    assertThat(pool.getReservedBytes()).isEqualTo(result);
                });
                gate.resume();
                running.awaitSuccess();
                assertThat(pool.getReservedBytes()).isEqualTo(accepted.getBytes());
                pending.set(null);
                accepted.setBytes(0);
            }
            else {
                running.cancel();
                credit.set(null);
            }
            assertThat(pool.getReservedBytes()).isEqualTo(pressure.getBytes());
        }
        finally {
            gate.resume();
            accepted.close();
            pressure.close();
        }
    }

    @Test
    void testBorrowedBatchDetachesBeforeOverwrite()
            throws Exception
    {
        // Keep every row (3 per partition) so RowReferencePageManager retains the
        // page without compacting; overwriting the backing arrays then exposes any
        // un-detached borrowed block.
        int rows = 6;
        long[] scores = IntStream.range(0, rows).mapToLong(i -> i + 1L).toArray();
        long[] tieBreakers = IntStream.range(0, rows).mapToLong(i -> 100L + i).toArray();
        Block partitionDictionary = createStringsBlock("A", "B");
        Block partitions = DictionaryBlock.create(rows, partitionDictionary, IntStream.range(0, rows).map(i -> i % 2).toArray());
        Page page = new Page(
                new LongArrayBlock(rows, Optional.empty(), scores),
                partitions,
                new LongArrayBlock(rows, Optional.empty(), tieBreakers));

        var source = TestingBatchSource.of(page)
                .assertDemand(Long.MAX_VALUE)
                .overwriteLongsOnRelease(-1L, scores)
                .overwriteLongsOnRelease(-2L, tieBreakers);
        List<Page> results = new ArrayList<>();
        harness.submit(batches(source), ImmutableList.of(factory(ROW_NUMBER, false)), collect(2, results)).awaitSuccess();

        var expected = resultBuilder(OUTPUT_TYPES)
                .row(5L, "A", 104L, 1L)
                .row(3L, "A", 102L, 2L)
                .row(1L, "A", 100L, 3L)
                .row(6L, "B", 105L, 1L)
                .row(4L, "B", 103L, 2L)
                .row(2L, "B", 101L, 3L)
                .build();
        assertEqualsIgnoreOrder(toMaterializedResult(OUTPUT_TYPES, results).getMaterializedRows(), expected.getMaterializedRows());
    }

    @Test
    void testBorrowedBatchChargesDetachedPageDuringPartitionGrowth()
            throws Exception
    {
        int rows = 6000;
        Page input = new Page(createLongSequenceBlock(0, rows), createStringSequenceBlock(0, rows), createLongSequenceBlock(0, rows));
        Batch probe = Batch.source(rows, 3, _ -> false, input::getBlock);
        Batch.CopiedPage referenceCopy;
        try {
            referenceCopy = probe.copyPage(_ -> {}, true);
        }
        finally {
            probe.release();
        }
        long copiedBytes = referenceCopy.retainedBytes();

        var hash = createGroupByHash(SESSION, ImmutableList.of(VARCHAR), false, 1000, HASH, () -> false);
        var reference = new GroupedTopNRowNumberBuilder(TYPES, ordering(ROW_NUMBER), 3, true, new int[] {1}, hash);
        assertThat(reference.processPage(referenceCopy.page()).process()).isFalse();
        long expected = reference.getEstimatedSizeInBytes();
        long pausedBytes = expected + copiedBytes;

        var pool = harness.memoryPool();
        var pressure = harness.task().aggregateUserMemoryContext().newLocalMemoryContext("pressure");
        pressure.setBytes(pool.getFreeBytes() - pausedBytes);
        try {
            List<Page> output = new ArrayList<>();
            var running = harness.submit(batches(TestingBatchSource.of(input)), ImmutableList.of(factory(ROW_NUMBER, false)), collect(2, output));
            running.assertBlocked(MEMORY);
            assertThat(output).isEmpty();
            assertThat(running.operatorBytes(1)).isEqualTo(pausedBytes);
            assertThat(pool.getFreeBytes()).isZero();

            pressure.setBytes(0);
            running.awaitSuccess();
            assertThat(output.stream().mapToInt(Page::getPositionCount).sum()).isEqualTo(rows);
            assertThat(pool.getReservedBytes()).isZero();
        }
        finally {
            pressure.close();
        }
    }

    private static SimplePageWithPositionEqualsAndHash peerStrategy()
    {
        return new SimplePageWithPositionEqualsAndHash(ImmutableList.of(BIGINT), ImmutableList.of(0), BLOCK_OPERATORS);
    }

    private static Page peers(int positions, int keyBytes)
    {
        return new Page(
                createRepeatedValuesBlock(7L, positions),
                RunLengthEncodedBlock.create(VARCHAR, allocate(keyBytes), positions),
                createLongSequenceBlock(0, positions));
    }

    private static List<Page> run(V2DriverHarness target, List<Page> input, OperatorFactory operator)
            throws Exception
    {
        List<Page> output = new ArrayList<>();
        target.submit(input, ImmutableList.of(operator), _ -> collectPages(output)).awaitSuccess();
        return output;
    }

    private static OperatorFactory factory(RankingType ranking, boolean partial)
    {
        return factory(ranking, partial, ImmutableList.of(1));
    }

    private static OperatorFactory factory(RankingType ranking, boolean partial, List<Integer> partitionChannels)
    {
        return TopNRankingOperator.createOperatorFactory(
                1, new PlanNodeId("ranking"), ranking, TYPES, partitionChannels, sortChannels(ranking), 3, partial, HASH, ordering(ranking), BLOCK_OPERATORS);
    }

    private static List<Integer> sortChannels(RankingType ranking)
    {
        return ranking == ROW_NUMBER ? ImmutableList.of(0, 2) : ImmutableList.of(0);
    }

    private static PageOrdering ordering(RankingType ranking)
    {
        List<Integer> channels = sortChannels(ranking);
        return ORDERING.compilePageOrdering(
                channels.stream().map(TYPES::get).collect(toImmutableList()),
                channels,
                ranking == ROW_NUMBER ? ImmutableList.of(DESC_NULLS_LAST, ASC_NULLS_LAST) : ImmutableList.of(DESC_NULLS_LAST));
    }
}
