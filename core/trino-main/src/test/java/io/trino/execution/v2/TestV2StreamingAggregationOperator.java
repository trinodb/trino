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
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.DriverContext;
import io.trino.operator.FlatSortCodecCompiler;
import io.trino.operator.PagesIndex;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.operator.aggregation.OrderedAccumulatorFactory;
import io.trino.operator.aggregation.TestingAggregationFunction;
import io.trino.plugin.base.metrics.DurationTiming;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.JoinCompiler;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.MaterializedRow;
import io.trino.type.BlockTypeOperators;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicInteger;

import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.block.BlockAssertions.createBooleansBlock;
import static io.trino.block.BlockAssertions.createEmptyLongsBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.v2.TestingBatches.collectPages;
import static io.trino.execution.v2.V2DriverHarness.sink;
import static io.trino.execution.v2.V2DriverHarness.source;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.operator.OperatorAssertion.toPages;
import static io.trino.operator.PageAssertions.assertSameDataInOrder;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

@Timeout(30)
final class TestV2StreamingAggregationOperator
{
    private static final PlanNodeId ID = new PlanNodeId("streaming-agg");
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final BlockTypeOperators BLOCK_TYPE_OPERATORS = new BlockTypeOperators(TYPE_OPERATORS);
    private static final JoinCompiler JOIN_COMPILER = new JoinCompiler(TYPE_OPERATORS);
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final TestingAggregationFunction BOOL_OR = FUNCTIONS.getAggregateFunction("bool_or", fromTypes(BOOLEAN));

    private final V2DriverHarness harness = V2DriverHarness.create(DataSize.of(8, MEGABYTE));

    @AfterEach
    void tearDown()
    {
        harness.close();
    }

    @Test
    void testKeyOnlyStreamingDistinctMatchesStock()
            throws Exception
    {
        List<Type> sourceTypes = ImmutableList.of(VARCHAR, DOUBLE, BIGINT);
        List<Type> keyTypes = ImmutableList.of(VARCHAR, DOUBLE, BIGINT);
        List<Integer> keyChannels = ImmutableList.of(0, 1, 2);
        OperatorFactory operator = StreamingAggregationOperator.createOperatorFactory(1, ID, keyTypes, keyChannels, ImmutableList.of(), BLOCK_TYPE_OPERATORS, false);

        Block dictStrings = DictionaryBlock.create(4, createStringsBlock("a", "b", null), new int[] {0, 0, 2, 1});
        Block rleTailKeys = DictionaryBlock.create(2, createLongsBlock(5L, 6L), new int[] {0, 1});
        List<Page> input = ImmutableList.of(
                new Page(0, createStringsBlock(), RunLengthEncodedBlock.create(DOUBLE, 0.0, 0), createEmptyLongsBlock()),
                rowPagesBuilder(sourceTypes)
                        .row("a", 1.0, 1L)
                        .row("a", 1.0, 1L)
                        .row(null, Double.NaN, 2L)
                        .build().getFirst(),
                rowPagesBuilder(sourceTypes)
                        .row(null, Double.NaN, 2L)
                        .row("a", 3.0, 3L)
                        .build().getFirst(),
                new Page(dictStrings, RunLengthEncodedBlock.create(DOUBLE, 4.0, 4), createLongsBlock(4L, 4L, 4L, 4L)),
                new Page(createStringsBlock("z", "z"), RunLengthEncodedBlock.create(DOUBLE, 5.0, 2), rleTailKeys));

        List<Page> actual = compareWithStock(sourceTypes, keyTypes, keyChannels, ImmutableList.of(), input, operator);
        List<List<Object>> rows = toMaterializedResult(keyTypes, actual).getMaterializedRows().stream().map(MaterializedRow::getFields).toList();
        assertThat(rows).containsExactly(
                asNullableList("a", 1.0, 1L),
                asNullableList(null, Double.NaN, 2L),
                asNullableList("a", 3.0, 3L),
                asNullableList("a", 4.0, 4L),
                asNullableList(null, 4.0, 4L),
                asNullableList("b", 4.0, 4L),
                asNullableList("z", 5.0, 5L),
                asNullableList("z", 5.0, 6L));
    }

    @Test
    void testBoolOrStreamingAggregationMatchesStock()
            throws Exception
    {
        List<Type> sourceTypes = ImmutableList.of(VARCHAR, BIGINT, BOOLEAN);
        List<Type> keyTypes = ImmutableList.of(VARCHAR, BIGINT);
        List<Integer> keyChannels = ImmutableList.of(0, 1);
        List<AggregatorFactory> factories = ImmutableList.of(BOOL_OR.createAggregatorFactory(SINGLE, ImmutableList.of(2), OptionalInt.empty()));
        OperatorFactory operator = StreamingAggregationOperator.createOperatorFactory(1, ID, keyTypes, keyChannels, factories, BLOCK_TYPE_OPERATORS, false);

        // Exercises all-NULL group (LEFT join miss), false+null -> false, false+true+null -> true,
        // and groups spanning multiple pages.
        List<Page> input = rowPagesBuilder(sourceTypes)
                .row("unmatched", 1L, null)
                .row("all_false", 2L, false)
                .row("all_false", 2L, null)
                .pageBreak()
                .row("all_false", 2L, false)
                .row("mixed_true", 3L, null)
                .row("mixed_true", 3L, false)
                .pageBreak()
                .row("mixed_true", 3L, true)
                .row("null_key", null, null)
                .row("null_key", null, true)
                .build();

        List<Page> actual = compareWithStock(sourceTypes, keyTypes, keyChannels, factories, input, operator);
        List<Type> outputTypes = ImmutableList.of(VARCHAR, BIGINT, BOOLEAN);
        List<List<Object>> rows = toMaterializedResult(outputTypes, actual).getMaterializedRows().stream().map(MaterializedRow::getFields).toList();
        assertThat(rows).containsExactly(
                asNullableList("unmatched", 1L, null),
                asNullableList("all_false", 2L, false),
                asNullableList("mixed_true", 3L, true),
                asNullableList("null_key", null, true));
    }

    /**
     * Only the keys and aggregate arguments of a borrowed batch are read, and
     * a group open across batches survives the reader reusing its buffers.
     */
    @Test
    void testReadsOnlyKeysAndArgumentsOfBorrowedBatches()
            throws Exception
    {
        List<AggregatorFactory> factories = ImmutableList.of(BOOL_OR.createAggregatorFactory(SINGLE, ImmutableList.of(1), OptionalInt.empty()));
        OperatorFactory operator = StreamingAggregationOperator.createOperatorFactory(1, ID, ImmutableList.of(BIGINT), ImmutableList.of(2), factories, BLOCK_TYPE_OPERATORS, false);
        long[] keys = new long[2];
        Source input = output -> {
            for (long[] batch : new long[][] {{1, 2}, {2, 3}}) {
                System.arraycopy(batch, 0, keys, 0, keys.length);
                Block values = createBooleansBlock(batch[0] == 2, false);
                assertThat(output.emitFinal(Batch.source(keys.length, 3, _ -> false, channel -> switch (channel) {
                    case 1 -> values;
                    case 2 -> new LongArrayBlock(keys.length, Optional.empty(), keys);
                    default -> throw new AssertionError("Unexpected payload load");
                }))).isTrue();
            }
        };
        var results = new ArrayList<Page>();
        harness.submit(source(_ -> input), ImmutableList.of(operator), sink(2, _ -> collectPages(results))).awaitSuccess();
        assertThat(toMaterializedResult(ImmutableList.of(BIGINT, BOOLEAN), results).getMaterializedRows())
                .extracting(MaterializedRow::getFields)
                .containsExactly(ImmutableList.of(1L, false), ImmutableList.of(2L, true), ImmutableList.of(3L, false));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testEmptyInputProducesNoRows(boolean withEmptyPage)
            throws Exception
    {
        List<Type> sourceTypes = ImmutableList.of(BIGINT, BOOLEAN);
        List<Type> keyTypes = ImmutableList.of(BIGINT);
        List<Integer> keyChannels = ImmutableList.of(0);
        List<AggregatorFactory> factories = ImmutableList.of(BOOL_OR.createAggregatorFactory(SINGLE, ImmutableList.of(1), OptionalInt.empty()));
        OperatorFactory operator = StreamingAggregationOperator.createOperatorFactory(1, ID, keyTypes, keyChannels, factories, BLOCK_TYPE_OPERATORS, false);

        List<Page> input = withEmptyPage
                ? ImmutableList.of(new Page(0, createEmptyLongsBlock(), RunLengthEncodedBlock.create(BOOLEAN, false, 0)))
                : ImmutableList.of();
        assertThat(compareWithStock(sourceTypes, keyTypes, keyChannels, factories, input, operator)).isEmpty();
    }

    @Test
    void testTrulyStreamingMemoryStaysBoundedAcrossManyGroups()
            throws Exception
    {
        // 40,000 distinct unique-id groups carrying 200-byte strings (~8 MiB total keys)
        // must stream cleanly under a 2 MiB memory pool (impossible for a hash aggregation).
        List<Type> keyTypes = ImmutableList.of(VARCHAR, BIGINT);
        List<Integer> keyChannels = ImmutableList.of(0, 1);
        List<AggregatorFactory> factories = ImmutableList.of(BOOL_OR.createAggregatorFactory(SINGLE, ImmutableList.of(2), OptionalInt.empty()));
        OperatorFactory operator = StreamingAggregationOperator.createOperatorFactory(1, ID, keyTypes, keyChannels, factories, BLOCK_TYPE_OPERATORS, false);

        String payload = "x".repeat(200);
        int pagesCount = 40;
        int rowsPerPage = 1_000;
        var input = source(_ -> output -> {
            for (int index = 0; index < pagesCount; index++) {
                String[] strings = new String[rowsPerPage];
                long[] ids = new long[rowsPerPage];
                for (int i = 0; i < rowsPerPage; i++) {
                    long id = (long) index * rowsPerPage + i;
                    strings[i] = payload + id;
                    ids[i] = id;
                }
                if (!output.emitPage(new Page(
                        createStringsBlock(strings),
                        new LongArrayBlock(rowsPerPage, Optional.empty(), ids),
                        RunLengthEncodedBlock.create(BOOLEAN, true, rowsPerPage)))) {
                    return;
                }
            }
        });

        AtomicInteger emittedRows = new AtomicInteger();
        var countSink = sink(2, _ -> batch -> {
            emittedRows.addAndGet(batch.positionCount());
            return true;
        });

        try (var tight = V2DriverHarness.create(DataSize.of(2, MEGABYTE))) {
            tight.submit(input, ImmutableList.of(operator), countSink).awaitSuccess();
        }
        assertThat(emittedRows.get()).isEqualTo(pagesCount * rowsPerPage);
    }

    @Test
    void testRefusedOutputStopsAggregation()
            throws Exception
    {
        List<Type> keyTypes = ImmutableList.of(VARCHAR, BIGINT);
        List<Integer> keyChannels = ImmutableList.of(0, 1);
        OperatorFactory operator = StreamingAggregationOperator.createOperatorFactory(1, ID, keyTypes, keyChannels, ImmutableList.of(), BLOCK_TYPE_OPERATORS, false);

        String payload = "y".repeat(512);
        String[] strings = new String[3_000];
        long[] ids = new long[3_000];
        for (int i = 0; i < strings.length; i++) {
            strings[i] = payload + i;
            ids[i] = i;
        }
        Page bigPage = new Page(createStringsBlock(strings), new LongArrayBlock(ids.length, Optional.empty(), ids));
        AtomicInteger pagesEmitted = new AtomicInteger();
        harness.submit(ImmutableList.of(bigPage, bigPage), ImmutableList.of(operator), _ -> _ -> {
            pagesEmitted.incrementAndGet();
            return false;
        }).awaitSuccess();
        assertThat(pagesEmitted.get()).isEqualTo(1);
    }

    @Test
    void testDetachBorrowedInputPreservesValues()
    {
        var arrayAgg = FUNCTIONS.getAggregateFunction("array_agg", fromTypes(VARCHAR));
        var minVarchar = FUNCTIONS.getAggregateFunction("min", fromTypes(VARCHAR));
        List<AggregatorFactory> factories = ImmutableList.of(
                arrayAgg.createAggregatorFactory(SINGLE, ImmutableList.of(1), OptionalInt.empty()),
                minVarchar.createAggregatorFactory(SINGLE, ImmutableList.of(1), OptionalInt.empty()));
        OperatorFactory factory = StreamingAggregationOperator.createOperatorFactory(
                1, ID, ImmutableList.of(BIGINT), ImmutableList.of(0), factories, BLOCK_TYPE_OPERATORS, true);

        long[] keys = new long[2];
        byte[] backing = new byte[10];
        Slice slice = Slices.wrappedBuffer(backing);
        int[] offsets = new int[] {0, 5, 10};
        long[][] keyBatches = {{1L, 1L}, {1L, 2L}};
        String[][] valBatches = {{"first", "secon"}, {"third", "fourt"}};
        List<Page> results = new ArrayList<>();
        DriverContext driver = harness.newDriver();
        ExecutionContext context = V2DriverHarness.executionContext(driver, 1, ID, StreamingAggregationOperator.class.getSimpleName(), V2DriverHarness.syncControl());
        try (StreamingAggregationOperator operator = (StreamingAggregationOperator) factory.createOperator(context)) {
            for (int b = 0; b < keyBatches.length; b++) {
                System.arraycopy(keyBatches[b], 0, keys, 0, 2);
                System.arraycopy(valBatches[b][0].getBytes(UTF_8), 0, backing, 0, 5);
                System.arraycopy(valBatches[b][1].getBytes(UTF_8), 0, backing, 5, 5);
                Batch borrowed = Batch.source(2, 2, _ -> false, channel -> switch (channel) {
                    case 0 -> new LongArrayBlock(2, Optional.empty(), keys);
                    case 1 -> new VariableWidthBlock(2, slice, offsets, Optional.empty());
                    default -> throw new AssertionError();
                });
                assertThat(operator.process(borrowed, batch -> results.add(TestingBatches.copy(batch)))).isTrue();
                Arrays.fill(backing, (byte) 'X');
                assertThat(driver.getMemoryUsage()).isPositive();
            }
            operator.finish(batch -> results.add(TestingBatches.copy(batch)));
            operator.verifyReleased();
        }
        V2DriverHarness.closeLeaseAfterRelease(context);
        assertThat(driver.getMemoryUsage()).isZero();
        List<Type> outputTypes = ImmutableList.of(BIGINT, new ArrayType(VARCHAR), VARCHAR);
        assertThat(toMaterializedResult(outputTypes, results).getMaterializedRows())
                .extracting(MaterializedRow::getFields)
                .containsExactly(
                        ImmutableList.of(1L, ImmutableList.of("first", "secon", "third"), "first"),
                        ImmutableList.of(2L, ImmutableList.of("fourt"), "fourt"));
    }

    @Test
    void testChargesOpenGroupKeyWhileSortingItsArguments()
    {
        // array_agg(value ORDER BY value) sorts when its group ends, and reports the memory of the sort first
        var arrayAgg = FUNCTIONS.getAggregateFunction("array_agg", fromTypes(BIGINT));
        var ordered = new OrderedAccumulatorFactory(
                arrayAgg.getFactory(),
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                ImmutableList.of(0),
                ImmutableList.of(ASC_NULLS_LAST),
                new PagesIndex.TestingFactory(false),
                true,
                new FlatSortCodecCompiler(TYPE_OPERATORS));
        List<AggregatorFactory> factories = ImmutableList.of(new AggregatorFactory(
                ordered,
                SINGLE,
                arrayAgg.getIntermediateType(),
                arrayAgg.getFinalType(),
                ImmutableList.of(1),
                OptionalInt.empty(),
                false,
                ImmutableList.of()));
        OperatorFactory factory = StreamingAggregationOperator.createOperatorFactory(1, ID, ImmutableList.of(VARCHAR), ImmutableList.of(0), factories, BLOCK_TYPE_OPERATORS, false);

        // Enough rows for a sort that uses extra memory, which is still less than the key
        int rows = 5_000;
        Page input = new Page(RunLengthEncodedBlock.create(createStringsBlock("k".repeat(500_000)), rows), createLongSequenceBlock(0, rows));
        DriverContext driver = harness.newDriver();
        ExecutionContext context = V2DriverHarness.executionContext(driver, 1, ID, StreamingAggregationOperator.class.getSimpleName(), V2DriverHarness.syncControl());
        long openGroup;
        try (Operator operator = factory.createOperator(context)) {
            assertThat(operator.process(TestingBatches.fromPage(input), _ -> true)).isTrue();
            openGroup = driver.getMemoryUsage();
            operator.finish(batch -> batch.positionCount() == 1);
        }
        V2DriverHarness.closeLeaseAfterRelease(context);
        assertThat(driver.getOperatorStats().getFirst().getPeakUserMemoryReservation().toBytes()).isGreaterThan(openGroup);
        assertThat(((DurationTiming) driver.getOperatorStats().getFirst().getMetrics().getMetrics().get("Accumulator update CPU time")).getDuration()).isPositive();
    }

    private List<Page> compareWithStock(
            List<Type> sourceTypes,
            List<Type> keyTypes,
            List<Integer> keyChannels,
            List<AggregatorFactory> factories,
            List<Page> input,
            OperatorFactory v2Operator)
            throws Exception
    {
        var stock = io.trino.operator.StreamingAggregationOperator.createOperatorFactory(
                0, ID, sourceTypes, keyTypes, keyChannels, factories, JOIN_COMPILER);
        List<Page> expected = toPages(stock, harness.newDriver(), input);
        List<Page> actual = new ArrayList<>();
        harness.submit(input, ImmutableList.of(v2Operator), _ -> collectPages(actual)).awaitSuccess();

        List<Type> outputTypes = ImmutableList.<Type>builder()
                .addAll(keyTypes)
                .addAll(factories.stream().map(AggregatorFactory::getOutputType).toList())
                .build();
        assertSameDataInOrder(outputTypes, actual, expected);
        assertThat(actual).allSatisfy(page -> assertThat(page.getPositionCount()).isPositive());
        return actual;
    }

    private static List<Object> asNullableList(Object... values)
    {
        List<Object> list = new ArrayList<>(values.length);
        for (Object value : values) {
            list.add(value);
        }
        return list;
    }
}
