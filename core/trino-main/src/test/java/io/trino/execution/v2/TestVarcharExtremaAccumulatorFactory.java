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
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.AggregationMetrics;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.aggregation.AccumulatorFactory;
import io.trino.operator.aggregation.AggregationMask;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.operator.aggregation.GroupedAccumulator;
import io.trino.operator.aggregation.GroupedAggregator;
import io.trino.operator.aggregation.TestingAggregationFunction;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.type.VarcharType;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicInteger;

import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createBooleansBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.v2.BatchAssertions.assertPagesEqual;
import static io.trino.execution.v2.TestingBatches.fromPage;
import static io.trino.execution.v2.TestingHashAggregation.hashAggregation;
import static io.trino.execution.v2.V2DriverHarness.batches;
import static io.trino.execution.v2.V2DriverHarness.collect;
import static io.trino.execution.v2.V2DriverHarness.source;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestVarcharExtremaAccumulatorFactory
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final FlatHashStrategyCompiler HASH_STRATEGY_COMPILER =
            new FlatHashStrategyCompiler(TYPE_OPERATORS, new NullSafeHashCompiler(TYPE_OPERATORS));
    private static final VarcharType VARCHAR_12 = createVarcharType(12);
    private static final VarcharType VARCHAR_16 = createVarcharType(16);

    private final V2DriverHarness harness = V2DriverHarness.create();

    @AfterEach
    void tearDown()
    {
        harness.close();
    }

    @Test
    void testFunctionResolutionAndGroupedOnlyGuard()
    {
        for (String name : ImmutableList.of("min", "max", "any_value", "arbitrary")) {
            for (VarcharType type : ImmutableList.of(VARCHAR, VARCHAR_12)) {
                ResolvedFunction resolved = FUNCTIONS.resolveFunction(name, fromTypes(type));
                AccumulatorFactory factory = VarcharExtremaAccumulatorFactory.forFunction(resolved).orElseThrow();
                assertThat(factory).isInstanceOf(VarcharExtremaAccumulatorFactory.class);
                assertThat(factory.getLambdaInterfaces()).isEmpty();
                assertThatThrownBy(() -> factory.createAccumulator(ImmutableList.of()))
                        .isInstanceOf(UnsupportedOperationException.class);
                assertThatThrownBy(() -> factory.createIntermediateAccumulator(ImmutableList.of()))
                        .isInstanceOf(UnsupportedOperationException.class);
            }
        }

        assertThat(VarcharExtremaAccumulatorFactory.forFunction(FUNCTIONS.resolveFunction("count", fromTypes(VARCHAR)))).isEmpty();
        assertThat(VarcharExtremaAccumulatorFactory.forFunction(FUNCTIONS.resolveFunction("min", fromTypes(BIGINT)))).isEmpty();
        assertThat(VarcharExtremaAccumulatorFactory.forFunction(FUNCTIONS.resolveFunction("min", fromTypes(VARBINARY)))).isEmpty();
        assertThat(VarcharExtremaAccumulatorFactory.forFunction(FUNCTIONS.resolveFunction("min", fromTypes(createCharType(4))))).isEmpty();
        assertThat(VarcharExtremaAccumulatorFactory.forFunction(FUNCTIONS.resolveFunction("min_by", fromTypes(VARCHAR, BIGINT)))).isEmpty();
    }

    private static List<Arguments> functionAndTypeCases()
    {
        ImmutableList.Builder<Arguments> cases = ImmutableList.builder();
        for (String name : ImmutableList.of("min", "max", "any_value")) {
            cases.add(Arguments.of(name, VARCHAR));
            cases.add(Arguments.of(name, VARCHAR_12));
        }
        return cases.build();
    }

    @ParameterizedTest
    @MethodSource("functionAndTypeCases")
    void testUnsignedByteOrderAndBlockEncodingsMatchStock(String functionName, VarcharType type)
    {
        TestingAggregationFunction stock = FUNCTIONS.getAggregateFunction(functionName, fromTypes(type));
        AccumulatorFactory custom = customFactory(functionName, type);

        // Groups cover:
        // 0: mixed lengths, shared prefixes ("ab" < "abc" < "abcd"), non-ASCII multibyte UTF-8 ("z" < "é" < "€" < "😀")
        // 1: empty string vs non-empty string and NULLs ("" is smallest non-null)
        // 2: all-NULL group
        // 3: masked-out non-null values leaving only allowed rows
        // 4: dictionary-encoded input with embedded null entry and shared prefixes
        // 5: run-length encoded non-null input
        // 6: run-length encoded all-null input
        int groupCount = 7;
        Block plainValues = createStringsBlock(
                "abcd",
                "abc",
                "ab",
                "z",
                "\u00e9",
                "\u20ac",
                "\uD83D\uDE00",
                "nonempty",
                null,
                "",
                "a",
                null,
                null,
                "excluded_min",
                "kept_mid",
                "excluded_max",
                "kept_late");
        Block mask = createBooleansBlock(
                true,
                true,
                true,
                true,
                true,
                true,
                true,
                true,
                true,
                true,
                true,
                true,
                true,
                false,
                true,
                null,
                true);
        int[] plainGroups = {
                0, 0, 0, 0, 0, 0, 0,
                1, 1, 1, 1,
                2, 2,
                3, 3, 3, 3,
        };

        Block dictValues = DictionaryBlock.create(
                5,
                createStringsBlock("prefix", null, "prefix_long", "pre"),
                new int[] {0, 1, 2, 3, 1});
        Block dictMask = createBooleansBlock(true, true, true, true, true);
        int[] dictGroups = {4, 4, 4, 4, 4};

        Block rleNonNull = RunLengthEncodedBlock.create(createStringsBlock("rle_val"), 3);
        Block rleMask = createBooleansBlock(true, false, true);
        int[] rleGroups = {5, 5, 5};

        Block rleNull = RunLengthEncodedBlock.create(createStringsBlock((String) null), 2);
        Block rleNullMask = createBooleansBlock(true, true);
        int[] rleNullGroups = {6, 6};

        GroupedAggregator stockAgg = stock.createAggregatorFactory(PARTIAL, ImmutableList.of(0), OptionalInt.of(1)).createGroupedAggregator(new AggregationMetrics());
        GroupedAggregator customAgg = new AggregatorFactory(custom, PARTIAL, type, type, ImmutableList.of(0), OptionalInt.of(1), true, ImmutableList.of())
                .createGroupedAggregator(new AggregationMetrics());

        for (GroupedAggregator agg : ImmutableList.of(stockAgg, customAgg)) {
            agg.processPage(groupCount, plainGroups, new Page(plainValues, mask));
            agg.processPage(groupCount, dictGroups, new Page(dictValues, dictMask));
            agg.processPage(groupCount, rleGroups, new Page(rleNonNull, rleMask));
            agg.processPage(groupCount, rleNullGroups, new Page(rleNull, rleNullMask));
        }

        Block stockOut = evaluateAll(type, stockAgg, groupCount);
        Block customOut = evaluateAll(type, customAgg, groupCount);
        assertBlockEquals(type, customOut, stockOut);

        // Explicitly confirm unsigned UTF-8 byte order on group 0 and empty string on group 1.
        if (functionName.equals("min")) {
            assertThat(type.getSlice(customOut, 0)).isEqualTo(utf8Slice("ab"));
            assertThat(type.getSlice(customOut, 1)).isEqualTo(Slices.EMPTY_SLICE);
            assertThat(customOut.isNull(2)).isTrue();
            assertThat(type.getSlice(customOut, 3)).isEqualTo(utf8Slice("kept_late"));
            assertThat(type.getSlice(customOut, 4)).isEqualTo(utf8Slice("pre"));
            assertThat(type.getSlice(customOut, 5)).isEqualTo(utf8Slice("rle_val"));
            assertThat(customOut.isNull(6)).isTrue();
        }
        else if (functionName.equals("max")) {
            assertThat(type.getSlice(customOut, 0)).isEqualTo(utf8Slice("\uD83D\uDE00"));
            assertThat(type.getSlice(customOut, 1)).isEqualTo(utf8Slice("nonempty"));
            assertThat(customOut.isNull(2)).isTrue();
            assertThat(type.getSlice(customOut, 3)).isEqualTo(utf8Slice("kept_mid"));
            assertThat(type.getSlice(customOut, 4)).isEqualTo(utf8Slice("prefix_long"));
            assertThat(type.getSlice(customOut, 5)).isEqualTo(utf8Slice("rle_val"));
            assertThat(customOut.isNull(6)).isTrue();
        }
        else {
            assertThat(customOut.isNull(2)).isTrue();
            assertThat(customOut.isNull(6)).isTrue();
            assertThat(type.getSlice(customOut, 5)).isEqualTo(utf8Slice("rle_val"));
        }
    }

    @ParameterizedTest
    @MethodSource("functionAndTypeCases")
    void testInterchangeableWithStock(String functionName, VarcharType type)
    {
        TestingAggregationFunction stock = FUNCTIONS.getAggregateFunction(functionName, fromTypes(type));
        assertThat(stock.getIntermediateType()).isEqualTo(type);
        assertThat(stock.getFinalType()).isEqualTo(type);
        AccumulatorFactory custom = customFactory(functionName, type);

        // Two partial workers over the same 5 groups (including empty string, multibyte UTF-8,
        // shared prefixes, and an all-NULL group 4).
        int groups = 5;
        Page worker1 = new Page(createStringsBlock("beta", "abc", "", "\u00e9", null));
        Page worker2 = new Page(createStringsBlock("alpha", "abcd", "x", "\u20ac", null));
        int[] workerGroups = {0, 1, 2, 3, 4};

        Block stockPartial1 = runAggregator(PARTIAL, type, stock.getFactory(), groups, workerGroups, worker1);
        Block stockPartial2 = runAggregator(PARTIAL, type, stock.getFactory(), groups, workerGroups, worker2);
        Block customPartial1 = runAggregator(PARTIAL, type, custom, groups, workerGroups, worker1);
        Block customPartial2 = runAggregator(PARTIAL, type, custom, groups, workerGroups, worker2);

        // Reference: stock PARTIAL -> stock FINAL
        Block stockFinal = runAggregator(FINAL, type, stock.getFactory(), groups, workerGroups, new Page(stockPartial1), new Page(stockPartial2));

        // Direction 1: batch PARTIAL -> stock FINAL
        Block batchPartialToStockFinal = runAggregator(FINAL, type, stock.getFactory(), groups, workerGroups, new Page(customPartial1), new Page(customPartial2));
        assertBlockEquals(type, batchPartialToStockFinal, stockFinal);

        // Direction 2: stock PARTIAL -> batch FINAL (including dictionary and RLE intermediates)
        Block stockPartialToBatchFinal = runAggregator(FINAL, type, custom, groups, workerGroups, new Page(stockPartial1), new Page(stockPartial2));
        assertBlockEquals(type, stockPartialToBatchFinal, stockFinal);

        // Also test dictionary-encoded and RLE intermediates into batch FINAL against stock FINAL.
        Block dictIntermediate = DictionaryBlock.create(groups, stockPartial1, new int[] {0, 1, 2, 3, 4});
        Block rleNullIntermediate = RunLengthEncodedBlock.create(createStringsBlock((String) null), groups);
        Block rleValueIntermediate = RunLengthEncodedBlock.create(createStringsBlock("mid"), 2);
        int[] twoGroups = {0, 4};

        GroupedAggregator stockEncodedFinal = new AggregatorFactory(stock.getFactory(), FINAL, type, type, ImmutableList.of(0), OptionalInt.empty(), true, ImmutableList.of())
                .createGroupedAggregator(new AggregationMetrics());
        GroupedAggregator batchEncodedFinal = new AggregatorFactory(custom, FINAL, type, type, ImmutableList.of(0), OptionalInt.empty(), true, ImmutableList.of())
                .createGroupedAggregator(new AggregationMetrics());
        for (GroupedAggregator agg : ImmutableList.of(stockEncodedFinal, batchEncodedFinal)) {
            agg.processPage(groups, workerGroups, new Page(dictIntermediate));
            agg.processPage(groups, workerGroups, new Page(rleNullIntermediate));
            agg.processPage(groups, twoGroups, new Page(rleValueIntermediate));
        }
        assertBlockEquals(type, evaluateAll(type, batchEncodedFinal, groups), evaluateAll(type, stockEncodedFinal, groups));
    }

    @Test
    void testExactRetainedBytesAcrossReplacements()
    {
        // MIN: insert -> non-winner -> shorter replacement -> longer replacement -> empty string
        GroupedAccumulator min = customFactory("min", VARCHAR).createGroupedAccumulator(ImmutableList.of());
        min.setGroupCount(2);
        long minBase = min.getEstimatedSize();

        feedSingle(min, 0, "zzzzzzzz");
        long size8 = Slices.allocate(8).getRetainedSize();
        assertThat(min.getEstimatedSize()).isEqualTo(minBase + size8);

        // Non-winning value leaves retained bytes untouched.
        feedSingle(min, 0, "zzzzzzzzzzzz");
        assertThat(min.getEstimatedSize()).isEqualTo(minBase + size8);

        // Shorter winning replacement subtracts old 8-byte slice before adding 2-byte slice.
        feedSingle(min, 0, "mm");
        long size2 = Slices.allocate(2).getRetainedSize();
        assertThat(min.getEstimatedSize()).isEqualTo(minBase + size2);

        // Longer winning replacement subtracts old 2-byte slice before adding 12-byte slice.
        feedSingle(min, 0, "aaaaaaaaaaaa");
        long size12 = Slices.allocate(12).getRetainedSize();
        assertThat(min.getEstimatedSize()).isEqualTo(minBase + size12);

        // Empty string replacement drops the retained slice completely (EMPTY_SLICE adds 0).
        feedSingle(min, 0, "");
        assertThat(min.getEstimatedSize()).isEqualTo(minBase);

        // Group 1 independent insert adds its own slice bytes.
        feedSingle(min, 1, "hello");
        long size5 = Slices.allocate(5).getRetainedSize();
        assertThat(min.getEstimatedSize()).isEqualTo(minBase + size5);

        // MAX: empty string -> non-empty -> longer -> shorter
        GroupedAccumulator max = customFactory("max", VARCHAR).createGroupedAccumulator(ImmutableList.of());
        max.setGroupCount(1);
        long maxBase = max.getEstimatedSize();

        feedSingle(max, 0, "");
        assertThat(max.getEstimatedSize()).isEqualTo(maxBase);

        feedSingle(max, 0, "a");
        long size1 = Slices.allocate(1).getRetainedSize();
        assertThat(max.getEstimatedSize()).isEqualTo(maxBase + size1);

        feedSingle(max, 0, "bbbbb");
        assertThat(max.getEstimatedSize()).isEqualTo(maxBase + size5);

        feedSingle(max, 0, "z");
        assertThat(max.getEstimatedSize()).isEqualTo(maxBase + size1);

        // ANY_VALUE: retains first non-null and ignores subsequent values without growing.
        GroupedAccumulator anyValue = customFactory("any_value", VARCHAR).createGroupedAccumulator(ImmutableList.of());
        anyValue.setGroupCount(1);
        long anyBase = anyValue.getEstimatedSize();

        feedSingle(anyValue, 0, "first_value");
        long size11 = Slices.allocate(11).getRetainedSize();
        assertThat(anyValue.getEstimatedSize()).isEqualTo(anyBase + size11);

        feedSingle(anyValue, 0, "much_longer_ignored_value");
        assertThat(anyValue.getEstimatedSize()).isEqualTo(anyBase + size11);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testBorrowedBufferOverwriteDoesNotCorruptState(boolean flush)
            throws Exception
    {
        // Two batches share one mutable VariableWidthBlock backing buffer. After each emitFinal
        // the source overwrites the entire raw slice with 'X'. Any accumulator keeping a slice
        // view into the borrowed batch buffer will corrupt its retained results.
        Page batch1 = rowPagesBuilder(BIGINT, VARCHAR, VARCHAR_16)
                .row(1L, "gamma_val", "zeta_b")
                .row(1L, "alpha_val", "beta_b")
                .row(2L, "", "mid_b")
                .row(2L, "\u20ac_euro", "\u00e9_acute")
                .row(3L, null, null)
                .buildPage();
        Page batch2 = rowPagesBuilder(BIGINT, VARCHAR, VARCHAR_16)
                .row(1L, "omega_val", "alpha_b")
                .row(2L, "z_ascii", "\uD83D\uDE00_grin")
                .row(3L, null, null)
                .buildPage();
        Slice raw1 = ((VariableWidthBlock) batch1.getBlock(1)).getRawSlice();
        Slice raw1Bounded = ((VariableWidthBlock) batch1.getBlock(2)).getRawSlice();
        Slice raw2 = ((VariableWidthBlock) batch2.getBlock(1)).getRawSlice();
        Slice raw2Bounded = ((VariableWidthBlock) batch2.getBlock(2)).getRawSlice();
        long[] keys1 = ((LongArrayBlock) batch1.getBlock(0)).getRawValues();
        long[] keys2 = ((LongArrayBlock) batch2.getBlock(0)).getRawValues();

        var partial = hashAggregation(
                1,
                new PlanNodeId("varchar_extrema_partial"),
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                PARTIAL,
                extremaAggregators(PARTIAL, 1, 1, 1, 2, 2),
                4,
                flush ? DataSize.ofBytes(1) : DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER);

        List<Page> partials = new ArrayList<>();
        var partialSource = source(context -> output -> {
            try (var memory = OperatorMemory.create(context);
                    var _ = memory.charge(batch1.getRetainedSizeInBytes() + batch2.getRetainedSizeInBytes())) {
                assertThat(output.emitFinal(fromPage(batch1))).isTrue();
                raw1.fill((byte) 'X');
                raw1Bounded.fill((byte) 'X');
                keys1[0] = 999L;

                assertThat(output.emitFinal(fromPage(batch2))).isTrue();
                raw2.fill((byte) 'Y');
                raw2Bounded.fill((byte) 'Y');
                keys2[0] = 888L;
            }
        });
        harness.submit(partialSource, ImmutableList.of(partial), collect(2, partials)).awaitSuccess();
        assertThat(partials).hasSize(flush ? 2 : 1);

        // Combine partials through FINAL HashAggregationOperator and verify exact results.
        var finalAgg = hashAggregation(
                1,
                new PlanNodeId("varchar_extrema_final"),
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                FINAL,
                extremaAggregators(FINAL, 1, 2, 3, 4, 5),
                4,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER);

        List<Page> results = new ArrayList<>();
        AtomicInteger released = new AtomicInteger();
        var finalSource = TestingBatchSource.of(partials).onRelease(() -> {
            Page page = partials.get(released.getAndIncrement());
            for (int channel = 1; channel < page.getChannelCount(); channel++) {
                ((VariableWidthBlock) page.getBlock(channel).getUnderlyingValueBlock()).getRawSlice().fill((byte) 'Z');
            }
        });
        harness.submit(batches(finalSource), ImmutableList.of(finalAgg), collect(2, results)).awaitSuccess();

        List<Type> outputTypes = ImmutableList.of(BIGINT, VARCHAR, VARCHAR, VARCHAR, VARCHAR_16, VARCHAR_16);
        assertPagesEqual(outputTypes, results, rowPagesBuilder(outputTypes)
                .row(1L, "alpha_val", "omega_val", "gamma_val", "alpha_b", "zeta_b")
                .row(2L, "", "\u20ac_euro", "", "mid_b", "\uD83D\uDE00_grin")
                .row(3L, null, null, null, null, null));
    }

    private static List<AggregatorFactory> extremaAggregators(Step step, int min, int max, int any, int minBounded, int maxBounded)
    {
        return ImmutableList.of(
                new AggregatorFactory(customFactory("min", VARCHAR), step, VARCHAR, VARCHAR, ImmutableList.of(min), OptionalInt.empty(), true, ImmutableList.of()),
                new AggregatorFactory(customFactory("max", VARCHAR), step, VARCHAR, VARCHAR, ImmutableList.of(max), OptionalInt.empty(), true, ImmutableList.of()),
                new AggregatorFactory(customFactory("any_value", VARCHAR), step, VARCHAR, VARCHAR, ImmutableList.of(any), OptionalInt.empty(), true, ImmutableList.of()),
                new AggregatorFactory(customFactory("min", VARCHAR_16), step, VARCHAR_16, VARCHAR_16, ImmutableList.of(minBounded), OptionalInt.empty(), true, ImmutableList.of()),
                new AggregatorFactory(customFactory("max", VARCHAR_16), step, VARCHAR_16, VARCHAR_16, ImmutableList.of(maxBounded), OptionalInt.empty(), true, ImmutableList.of()));
    }

    private static AccumulatorFactory customFactory(String functionName, VarcharType type)
    {
        return VarcharExtremaAccumulatorFactory.forFunction(FUNCTIONS.resolveFunction(functionName, fromTypes(type))).orElseThrow();
    }

    private static Block runAggregator(Step step, VarcharType type, AccumulatorFactory factory, int groups, int[] groupIds, Page... pages)
    {
        GroupedAggregator aggregator = new AggregatorFactory(factory, step, type, type, ImmutableList.of(0), OptionalInt.empty(), true, ImmutableList.of())
                .createGroupedAggregator(new AggregationMetrics());
        for (Page page : pages) {
            aggregator.processPage(groups, groupIds, page);
        }
        return evaluateAll(type, aggregator, groups);
    }

    private static Block evaluateAll(VarcharType type, GroupedAggregator aggregator, int groups)
    {
        BlockBuilder builder = type.createBlockBuilder(null, groups);
        for (int groupId = 0; groupId < groups; groupId++) {
            aggregator.evaluate(groupId, builder);
        }
        return builder.build();
    }

    private static void feedSingle(GroupedAccumulator accumulator, int groupId, String value)
    {
        accumulator.addInput(new int[] {groupId}, new Page(createStringsBlock(value)), AggregationMask.createSelectAll(1));
    }
}
