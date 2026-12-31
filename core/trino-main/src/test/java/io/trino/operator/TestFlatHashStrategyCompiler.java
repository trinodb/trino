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
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.IntStream;

import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.operator.HashGenerator.INITIAL_HASH_VALUE;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.HyperLogLogType.HYPER_LOG_LOG;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.RowType.anonymousRow;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.util.StructuralTestUtil.arrayBlockOf;
import static io.trino.util.StructuralTestUtil.mapType;
import static java.lang.Float.intBitsToFloat;
import static java.lang.invoke.MethodHandles.filterReturnValue;
import static java.lang.invoke.MethodHandles.insertArguments;
import static java.lang.invoke.MethodType.methodType;
import static java.util.Arrays.asList;
import static java.util.Collections.nCopies;
import static java.util.Collections.singletonList;
import static java.util.Collections.singletonMap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestFlatHashStrategyCompiler
{
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    // a variable-width type that is stored in its flat format, unlike varchar and varbinary
    private static final Type CHAR_TYPE = createCharType(20);

    @Test
    void testCacheOwnership()
    {
        FlatHashStrategyCompiler firstCompiler = new FlatHashStrategyCompiler(TYPE_OPERATORS, new NullSafeHashCompiler(TYPE_OPERATORS));
        FlatHashStrategyCompiler secondCompiler = new FlatHashStrategyCompiler(TYPE_OPERATORS, new NullSafeHashCompiler(TYPE_OPERATORS));
        assertThat(firstCompiler.getFlatHashStrategy(nCopies(2, BIGINT)))
                .isSameAs(firstCompiler.getFlatHashStrategy(nCopies(2, BIGINT)))
                .isNotSameAs(secondCompiler.getFlatHashStrategy(nCopies(2, BIGINT)));
        assertThat(firstCompiler.getFlatJoinKeyStrategy(nCopies(2, BIGINT)))
                .isSameAs(firstCompiler.getFlatJoinKeyStrategy(nCopies(2, BIGINT)))
                .isNotSameAs(secondCompiler.getFlatJoinKeyStrategy(nCopies(2, BIGINT)));
        assertThat(firstCompiler.getFlatRowCodec(nCopies(2, BIGINT)))
                .isSameAs(firstCompiler.getFlatRowCodec(nCopies(2, BIGINT)))
                .isNotSameAs(secondCompiler.getFlatRowCodec(nCopies(2, BIGINT)))
                .isNotSameAs(firstCompiler.getFlatJoinKeyStrategy(nCopies(2, BIGINT)));
    }

    @Test
    void testEmptyKeyStrategy()
    {
        FlatHashStrategy strategy = FlatHashStrategyCompiler.compileFlatHashStrategy(List.of(), TYPE_OPERATORS);
        assertThat(strategy.usesVariableWidthData()).isFalse();
        assertThat(strategy.usesSharedPointer()).isFalse();
        assertThat(strategy.getTotalFlatFixedLength()).isZero();
        assertThat(strategy.getTotalVariableWidth(new Block[0], 0)).isZero();

        byte[] fixedChunk = new byte[0];
        strategy.writeFlat(new Block[0], 0, fixedChunk, 0, null, null, 0);
        strategy.readFlat(fixedChunk, 0, null, null, 0, new BlockBuilder[0]);
        assertThat(strategy.valueIdentical(fixedChunk, 0, null, null, 0, new Block[0], 0)).isTrue();
        assertThat(strategy.hash(new Block[0], 0)).isEqualTo(INITIAL_HASH_VALUE);
        assertThat(strategy.hash(fixedChunk, 0, null, null, 0)).isEqualTo(INITIAL_HASH_VALUE);
    }

    @Test
    void testNonZeroedFixedChunkOverwritesNullFlag()
    {
        Block longValue = createLongsBlock(42L);
        Block longNull = BIGINT.createBlockBuilder(null, 1).appendNull().buildValueBlock();
        Block stringValue = createStringsBlock("hello");
        Block stringNull = VARCHAR.createBlockBuilder(null, 1).appendNull().buildValueBlock();

        // Unrolled mixed-width fields (< LOOP_THRESHOLD)
        assertNonZeroedBufferRoundTrip(
                List.of(BIGINT, VARCHAR),
                new Block[] {longValue, stringValue},
                new Block[] {longNull, stringNull});
        // Looped fixed-width run (>= LOOP_THRESHOLD)
        assertNonZeroedBufferRoundTrip(
                nCopies(6, BIGINT),
                nCopies(6, longValue).toArray(Block[]::new),
                nCopies(6, longNull).toArray(Block[]::new));
        // Looped variable-width run (>= LOOP_THRESHOLD), with too many strings for slots
        assertNonZeroedBufferRoundTrip(
                nCopies(6, VARCHAR),
                nCopies(6, stringValue).toArray(Block[]::new),
                nCopies(6, stringNull).toArray(Block[]::new));
    }

    @Test
    void testLoopThresholdAndWideRoundTrip()
    {
        // Below LOOP_THRESHOLD (unrolled), above LOOP_THRESHOLD (looped), and wide round trip
        for (int columns : new int[] {3, 5, 512}) {
            testMixedWidthColumns(columns);
            testVariableWidthColumns(columns);
            testStringSlotColumns(columns);
            testFixedWidthColumns(columns);
        }
    }

    @Test
    void testValueIdenticalEvaluationOrderAndShortCircuit()
    {
        TrackingTypeOperators typeOperators = new TrackingTypeOperators();
        FlatHashStrategy strategy = FlatHashStrategyCompiler.compileFlatHashStrategy(nCopies(3, BIGINT), typeOperators);
        Block equalValue = createLongsBlock(37L);
        Block differentValue = createLongsBlock(38L);
        Block nullValue = BIGINT.createBlockBuilder(null, 1).appendNull().buildValueBlock();
        Block[] leftBlocks = {equalValue, equalValue, equalValue};
        byte[] fixedChunk = new byte[strategy.getTotalFlatFixedLength()];
        strategy.writeFlat(leftBlocks, 0, fixedChunk, 0, null, null, 0);

        assertThat(strategy.valueIdentical(fixedChunk, 0, null, null, 0, new Block[] {differentValue, equalValue, equalValue}, 0)).isFalse();
        assertThat(typeOperators.calls()).containsExactly(0);

        typeOperators.calls().clear();
        assertThat(strategy.valueIdentical(fixedChunk, 0, null, null, 0, new Block[] {nullValue, equalValue, equalValue}, 0)).isFalse();
        assertThat(typeOperators.calls()).isEmpty();

        typeOperators.calls().clear();
        assertThat(strategy.valueIdentical(fixedChunk, 0, null, null, 0, leftBlocks, 0)).isTrue();
        // columns of the same type share the operator of the first
        assertThat(typeOperators.calls()).containsExactly(0, 0, 0);
    }

    @Test
    void testValueIdenticalLoopEvaluationAndShortCircuit()
    {
        TrackingTypeOperators fixedTypeOperators = new TrackingTypeOperators();
        FlatHashStrategy fixedStrategy = FlatHashStrategyCompiler.compileFlatHashStrategy(nCopies(4, BIGINT), fixedTypeOperators);
        Block equalValue = createLongsBlock(37L);
        Block differentValue = createLongsBlock(38L);
        Block zeroValue = createLongsBlock(0L);
        Block nullValue = BIGINT.createBlockBuilder(null, 1).appendNull().buildValueBlock();
        Block[] leftBlocks = {equalValue, equalValue, equalValue, equalValue};
        byte[] fixedChunk = new byte[fixedStrategy.getTotalFlatFixedLength()];
        fixedStrategy.writeFlat(leftBlocks, 0, fixedChunk, 0, null, null, 0);

        assertThat(fixedStrategy.valueIdentical(fixedChunk, 0, null, null, 0, new Block[] {differentValue, equalValue, equalValue, equalValue}, 0)).isFalse();
        assertThat(fixedTypeOperators.calls()).containsExactly(0);

        fixedTypeOperators.calls().clear();
        assertThat(fixedStrategy.valueIdentical(fixedChunk, 0, null, null, 0, new Block[] {nullValue, equalValue, equalValue, equalValue}, 0)).isFalse();
        assertThat(fixedTypeOperators.calls()).isEmpty();

        fixedTypeOperators.calls().clear();
        assertThat(fixedStrategy.valueIdentical(fixedChunk, 0, null, null, 0, leftBlocks, 0)).isTrue();
        assertThat(fixedTypeOperators.calls()).containsExactly(0, 0, 0, 0);

        fixedTypeOperators.calls().clear();
        Block[] nullAndZeros = {nullValue, zeroValue, zeroValue, zeroValue};
        fixedStrategy.writeFlat(nullAndZeros, 0, fixedChunk, 0, null, null, 0);
        assertThat(fixedStrategy.valueIdentical(fixedChunk, 0, null, null, 0, new Block[] {zeroValue, zeroValue, zeroValue, zeroValue}, 0)).isFalse();
        assertThat(fixedTypeOperators.calls()).isEmpty();

        // Variable-width ForLoop short-circuit
        TrackingTypeOperators variableTypeOperators = new TrackingTypeOperators();
        FlatHashStrategy variableStrategy = FlatHashStrategyCompiler.compileFlatHashStrategy(nCopies(4, CHAR_TYPE), variableTypeOperators);
        Block equalString = createStringsBlock("alpha");
        Block differentString = createStringsBlock("beta");
        Block nullString = CHAR_TYPE.createBlockBuilder(null, 1).appendNull().buildValueBlock();
        Block[] leftStrings = {equalString, equalString, equalString, equalString};
        byte[] stringFixed = new byte[variableStrategy.getTotalFlatFixedLength()];
        byte[] stringVariable = new byte[variableStrategy.getTotalVariableWidth(leftStrings, 0)];
        variableStrategy.writeFlat(leftStrings, 0, stringFixed, 0, null, stringVariable, 0);

        assertThat(variableStrategy.valueIdentical(stringFixed, 0, null, stringVariable, 0, new Block[] {differentString, equalString, equalString, equalString}, 0)).isFalse();
        assertThat(variableTypeOperators.calls()).containsExactly(0);

        variableTypeOperators.calls().clear();
        assertThat(variableStrategy.valueIdentical(stringFixed, 0, null, stringVariable, 0, new Block[] {nullString, equalString, equalString, equalString}, 0)).isFalse();
        assertThat(variableTypeOperators.calls()).isEmpty();

        variableTypeOperators.calls().clear();
        assertThat(variableStrategy.valueIdentical(stringFixed, 0, null, stringVariable, 0, leftStrings, 0)).isTrue();
        assertThat(variableTypeOperators.calls()).containsExactly(0, 0, 0, 0);
    }

    @Test
    void testWideMixedWidthValueIdenticalShortCircuit()
    {
        int columns = 2_001;
        List<Type> types = new ArrayList<>(columns);
        Block equalString = createStringsBlock("test string");
        Block differentString = createStringsBlock("different string");
        Block equalLong = createLongsBlock(37L);
        Block differentLong = createLongsBlock(38L);
        Block[] leftBlocks = new Block[columns];
        for (int i = 0; i < columns; i++) {
            boolean isChar = i % 2 == 0;
            types.add(isChar ? CHAR_TYPE : BIGINT);
            leftBlocks[i] = isChar ? equalString : equalLong;
        }

        TrackingTypeOperators typeOperators = new TrackingTypeOperators();
        FlatHashStrategy strategy = FlatHashStrategyCompiler.compileFlatHashStrategy(types, typeOperators);
        byte[] fixedChunk = new byte[strategy.getTotalFlatFixedLength()];
        Arrays.fill(fixedChunk, (byte) 0xFF);
        byte[] variableChunk = new byte[strategy.getTotalVariableWidth(leftBlocks, 0)];
        strategy.writeFlat(leftBlocks, 0, fixedChunk, 0, null, variableChunk, 0);

        // Mismatch on column 0 must return false immediately without visiting column 1
        Block[] firstMismatch = Arrays.copyOf(leftBlocks, columns);
        firstMismatch[0] = differentString;
        assertThat(strategy.valueIdentical(fixedChunk, 0, null, variableChunk, 0, firstMismatch, 0)).isFalse();
        assertThat(typeOperators.calls()).containsExactly(0);

        // Mismatch on column 1 must stop after columns 0 and 1
        typeOperators.calls().clear();
        Block[] secondMismatch = Arrays.copyOf(leftBlocks, columns);
        secondMismatch[1] = differentLong;
        assertThat(strategy.valueIdentical(fixedChunk, 0, null, variableChunk, 0, secondMismatch, 0)).isFalse();
        assertThat(typeOperators.calls()).containsExactly(0, 1);

        // Columns of the same type share the operator of the first
        List<Integer> everyColumn = IntStream.range(0, columns).map(column -> column % 2).boxed().toList();

        // Mismatch on the last column visits every column in order and returns false
        typeOperators.calls().clear();
        Block[] lastMismatch = Arrays.copyOf(leftBlocks, columns);
        lastMismatch[columns - 1] = differentString;
        assertThat(strategy.valueIdentical(fixedChunk, 0, null, variableChunk, 0, lastMismatch, 0)).isFalse();
        assertThat(typeOperators.calls()).containsExactlyElementsOf(everyColumn);

        // Matching row visits every column in order and returns true
        typeOperators.calls().clear();
        assertThat(strategy.valueIdentical(fixedChunk, 0, null, variableChunk, 0, leftBlocks, 0)).isTrue();
        assertThat(typeOperators.calls()).containsExactlyElementsOf(everyColumn);

        // Negative variable width offset is rejected
        assertThatThrownBy(() -> strategy.valueIdentical(fixedChunk, 0, null, variableChunk, -1, leftBlocks, 0))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void testJoinStoresStringsInFlatFormat()
    {
        for (int columns = 1; columns <= FlatHashStrategyCompiler.MAX_STRING_SLOTS; columns++) {
            List<Type> types = nCopies(columns, VARCHAR);
            Block[] blocks = nCopies(columns, createStringsBlock("a string too long to be stored in the record")).toArray(Block[]::new);

            FlatHashStrategy hashStrategy = FlatHashStrategyCompiler.compileFlatHashStrategy(types, TYPE_OPERATORS);
            assertThat(hashStrategy.getTotalFlatFixedLength()).isEqualTo(columns * FlatStringSlot.SIZE);
            assertThat(hashStrategy.usesSharedPointer()).isFalse();

            // a join row has one pointer, to the bytes of all its strings
            for (FlatRowCodec codec : List.of(FlatHashStrategyCompiler.compileFlatJoinKeyStrategy(types, TYPE_OPERATORS), FlatHashStrategyCompiler.compileFlatRowCodec(types, TYPE_OPERATORS))) {
                assertThat(codec.getTotalFlatFixedLength()).isEqualTo(columns * (1 + VARCHAR.getFlatFixedSize()));
                assertThat(codec.isAnyVariableWidth()).isTrue();
                assertThat(codec.getTotalVariableWidth(blocks, 0)).isEqualTo(columns * VARCHAR.getFlatVariableWidthSize(blocks[0], 0));
            }
        }
    }

    @Test
    void testValueEqual()
    {
        // = never matches NaN, while IS NOT DISTINCT FROM does
        assertKeyComparison(List.of(DOUBLE), List.of(Double.NaN), List.of(Double.NaN), false, true);
        assertKeyComparison(List.of(REAL), List.of(Float.NaN), List.of(Float.NaN), false, true);
        // NaNs with different payloads hash the same, as IS NOT DISTINCT FROM requires
        assertKeyComparison(List.of(REAL), List.of(Float.NaN), List.of(intBitsToFloat(0x7FC0_0001)), false, true);
        assertKeyComparison(List.of(new ArrayType(DOUBLE)), List.of(List.of(Double.NaN)), List.of(List.of(Double.NaN)), false, true);

        // both match zeros of either sign
        assertKeyComparison(List.of(DOUBLE), List.of(0.0), List.of(-0.0), true, true);
        assertKeyComparison(List.of(REAL), List.of(0.0f), List.of(-0.0f), true, true);

        // a nested NULL makes = NULL, which is not a match, while IS NOT DISTINCT FROM matches it
        assertKeyComparison(List.of(anonymousRow(BIGINT, BIGINT)), List.of(asList(1L, null)), List.of(asList(1L, null)), false, true);
        assertKeyComparison(List.of(new ArrayType(BIGINT)), List.of(asList(1L, null)), List.of(asList(1L, null)), false, true);
        assertKeyComparison(List.of(mapType(BIGINT, BIGINT)), List.of(singletonMap(1L, null)), List.of(singletonMap(1L, null)), false, true);
        assertKeyComparison(List.of(new ArrayType(BIGINT)), List.of(asList(1L, null)), List.of(asList(2L, null)), false, false);

        // a top-level NULL never matches under =
        assertKeyComparison(List.of(BIGINT), singletonList(null), singletonList(null), false, true);
        assertKeyComparison(List.of(VARCHAR), singletonList(null), singletonList(null), false, true);

        // values without NULL or NaN compare the same under both
        assertKeyComparison(List.of(BIGINT), List.of(5L), List.of(5L), true, true);
        assertKeyComparison(List.of(BIGINT), List.of(5L), List.of(6L), false, false);
        assertKeyComparison(List.of(anonymousRow(BIGINT, DOUBLE)), List.of(List.of(1L, 2.0)), List.of(List.of(1L, 2.0)), true, true);
        assertKeyComparison(List.of(mapType(BIGINT, VARCHAR)), List.of(singletonMap(1L, "a")), List.of(singletonMap(1L, "a")), true, true);

        // variable width keys of mixed lengths, where each comparison must find the next key's variable width data
        List<Type> mixedTypes = List.of(VARCHAR, BIGINT, VARCHAR, VARCHAR, DOUBLE);
        String longValue = "a value long enough to be stored in the variable width chunk";
        assertKeyComparison(mixedTypes, List.of(longValue, 1L, "", "short", 1.5), List.of(longValue, 1L, "", "short", 1.5), true, true);
        assertKeyComparison(mixedTypes, List.of(longValue, 1L, "", "short", 1.5), List.of(longValue, 1L, "", "shorT", 1.5), false, false);
        assertKeyComparison(mixedTypes, List.of(longValue, 1L, "", "short", Double.NaN), List.of(longValue, 1L, "", "short", Double.NaN), false, true);

        // enough consecutive keys of one type are compared in a loop, which steps both rows from key to key
        List<Type> runTypes = nCopies(5, VARCHAR);
        String otherLongValue = "a longer value that is also stored in the variable width chunk";
        assertKeyComparison(runTypes, List.of(longValue, "", otherLongValue, "short", longValue), List.of(longValue, "", otherLongValue, "short", longValue), true, true);
        assertKeyComparison(runTypes, List.of(longValue, "", otherLongValue, "short", longValue), List.of(longValue, "", otherLongValue, "short", longValue.replace("chunk", "chunK")), false, false);
        assertKeyComparison(runTypes, asList(longValue, "", otherLongValue, null, longValue), List.of(longValue, "", otherLongValue, "short", longValue), false, false);
        assertKeyComparison(runTypes, List.of(longValue, "", otherLongValue, "short", longValue), asList(longValue, "", otherLongValue, null, longValue), false, false);
        assertKeyComparison(runTypes, asList(longValue, "", otherLongValue, null, longValue), asList(longValue, "", otherLongValue, null, longValue), false, true);
    }

    @Test
    void testRowCodecForNonComparableTypes()
    {
        // a join stores payload columns of any type, including types that cannot be hashed or compared
        List<Type> types = List.of(HYPER_LOG_LOG, BIGINT);
        FlatRowCodec codec = FlatHashStrategyCompiler.compileFlatRowCodec(types, TYPE_OPERATORS);
        Block[] blocks = createSingleRowBlocks(types, List.of(new byte[] {1, 2, 3}, 5L));
        FlatRow row = FlatRow.write(codec, blocks, 0, 0);

        BlockBuilder[] blockBuilders = types.stream().map(type -> type.createBlockBuilder(null, 1)).toArray(BlockBuilder[]::new);
        codec.readFlat(row.fixedChunk(), 0, row.variableChunk(), 0, blockBuilders);
        for (int i = 0; i < types.size(); i++) {
            assertBlockEquals(types.get(i), blockBuilders[i].build(), blocks[i]);
        }

        assertThatThrownBy(() -> FlatHashStrategyCompiler.compileFlatJoinKeyStrategy(types, TYPE_OPERATORS))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("is not comparable");
    }

    private static void assertKeyComparison(List<Type> types, List<?> left, List<?> right, boolean equal, boolean identical)
    {
        Block[] leftBlocks = createSingleRowBlocks(types, left);
        Block[] rightBlocks = createSingleRowBlocks(types, right);

        FlatHashStrategy hashStrategy = FlatHashStrategyCompiler.compileFlatHashStrategy(types, TYPE_OPERATORS);
        AppendOnlyVariableWidthData variableWidthData = new AppendOnlyVariableWidthData();
        byte[] fixedChunk = new byte[hashStrategy.getTotalFlatFixedLength()];
        byte[] variableChunk = new byte[hashStrategy.getTotalVariableWidth(leftBlocks, 0)];
        hashStrategy.writeFlat(leftBlocks, 0, fixedChunk, 0, variableWidthData, variableChunk, 0);
        assertThat(hashStrategy.valueIdentical(fixedChunk, 0, variableWidthData, variableChunk, 0, rightBlocks, 0)).isEqualTo(identical);

        FlatJoinKeyStrategy joinKeyStrategy = FlatHashStrategyCompiler.compileFlatJoinKeyStrategy(types, TYPE_OPERATORS);
        FlatRow leftFlat = FlatRow.write(joinKeyStrategy, leftBlocks, 0, 0);
        // the right row sits at other offsets, so each side must track its own variable width data
        FlatRow rightFlat = FlatRow.write(joinKeyStrategy, rightBlocks, 3, 7);
        assertThat(joinKeyStrategy.valueEqual(leftFlat.fixedChunk(), 0, leftFlat.variableChunk(), 0, rightBlocks, 0)).isEqualTo(equal);
        assertThat(joinKeyStrategy.flatValueEqual(leftFlat.fixedChunk(), 0, leftFlat.variableChunk(), 0, rightFlat.fixedChunk(), 3, rightFlat.variableChunk(), 7)).isEqualTo(equal);

        // a hash table finds a match by hash, so rows that match must hash the same
        if (identical) {
            assertThat(hashStrategy.hash(rightBlocks, 0)).isEqualTo(hashStrategy.hash(fixedChunk, 0, variableWidthData, variableChunk, 0));
        }
        if (equal) {
            assertThat(joinKeyStrategy.hash(rightBlocks, 0)).isEqualTo(joinKeyStrategy.hash(leftFlat.fixedChunk(), 0, leftFlat.variableChunk(), 0));
            assertThat(joinKeyStrategy.hash(rightFlat.fixedChunk(), 3, rightFlat.variableChunk(), 7)).isEqualTo(joinKeyStrategy.hash(leftFlat.fixedChunk(), 0, leftFlat.variableChunk(), 0));
        }
    }

    private static Block[] createSingleRowBlocks(List<Type> types, List<?> values)
    {
        ImmutableList.Builder<Block> blocks = ImmutableList.builder();
        for (int i = 0; i < types.size(); i++) {
            blocks.add(arrayBlockOf(types.get(i), values.get(i)));
        }
        return blocks.build().toArray(Block[]::new);
    }

    private static void assertNonZeroedBufferRoundTrip(List<Type> types, Block[] nonNullBlocks, Block[] nullBlocks)
    {
        FlatHashStrategy strategy = FlatHashStrategyCompiler.compileFlatHashStrategy(types, TYPE_OPERATORS);
        byte[] fixedChunk = new byte[strategy.getTotalFlatFixedLength()];
        Arrays.fill(fixedChunk, (byte) 0xFF);
        int variableWidth = strategy.getTotalVariableWidth(nonNullBlocks, 0);
        AppendOnlyVariableWidthData variableWidthData = strategy.usesVariableWidthData() ? new AppendOnlyVariableWidthData() : null;
        byte[] variableChunk = strategy.usesSharedPointer() ? new byte[variableWidth] : null;
        if (variableChunk != null) {
            Arrays.fill(variableChunk, (byte) 0xFF);
        }

        strategy.writeFlat(nonNullBlocks, 0, fixedChunk, 0, variableWidthData, variableChunk, 0);
        assertThat(strategy.valueIdentical(fixedChunk, 0, variableWidthData, variableChunk, 0, nonNullBlocks, 0)).isTrue();
        assertThat(strategy.valueIdentical(fixedChunk, 0, variableWidthData, variableChunk, 0, nullBlocks, 0)).isFalse();
        assertThat(strategy.hash(fixedChunk, 0, variableWidthData, variableChunk, 0)).isEqualTo(strategy.hash(nonNullBlocks, 0));

        BlockBuilder[] builders = types.stream().map(type -> type.createBlockBuilder(null, 1)).toArray(BlockBuilder[]::new);
        strategy.readFlat(fixedChunk, 0, variableWidthData, variableChunk, 0, builders);
        Block[] readBlocks = Arrays.stream(builders).map(BlockBuilder::build).toArray(Block[]::new);
        assertPageEquals(types, new Page(readBlocks), new Page(nonNullBlocks));

        // Reuse the same fixedChunk: write nulls, then overwrite with non-nulls again
        strategy.writeFlat(nullBlocks, 0, fixedChunk, 0, variableWidthData, variableChunk, 0);
        assertThat(strategy.valueIdentical(fixedChunk, 0, variableWidthData, variableChunk, 0, nullBlocks, 0)).isTrue();
        assertThat(strategy.valueIdentical(fixedChunk, 0, variableWidthData, variableChunk, 0, nonNullBlocks, 0)).isFalse();

        strategy.writeFlat(nonNullBlocks, 0, fixedChunk, 0, variableWidthData, variableChunk, 0);
        assertThat(strategy.valueIdentical(fixedChunk, 0, variableWidthData, variableChunk, 0, nonNullBlocks, 0)).isTrue();
    }

    private static void testMixedWidthColumns(int columns)
    {
        Block longValue = createLongsBlock((long) Integer.MAX_VALUE + 1);
        Block longNull = BIGINT.createBlockBuilder(null, 1).appendNull().buildValueBlock();
        Block stringNull = VARCHAR.createBlockBuilder(null, 1).appendNull().buildValueBlock();
        List<Type> types = new ArrayList<>(columns);
        Block[] blocks = new Block[columns];
        // Group consecutive identical types in runs of 5 (>= LOOP_THRESHOLD) so mixed-width
        // tables exercise looped multi-column runs as well as unrolled tails.
        int runLength = 5;
        for (int i = 0; i < columns; i++) {
            boolean variableWidth = (i / runLength) % 2 == 0;
            boolean isNull = i % 3 == 0;
            types.add(variableWidth ? VARCHAR : BIGINT);
            blocks[i] = variableWidth ? (isNull ? stringNull : createStringsBlock("a different string in column " + i)) : (isNull ? longNull : longValue);
        }

        assertStrategyWorks(types, blocks, true, columns > FlatHashStrategyCompiler.MAX_STRING_SLOTS);
    }

    private static void testVariableWidthColumns(int columns)
    {
        Block stringNull = VARCHAR.createBlockBuilder(null, 1).appendNull().buildValueBlock();
        Block[] blocks = new Block[columns];
        for (int i = 0; i < columns; i++) {
            blocks[i] = i % 2 == 0 ? stringNull : createStringsBlock("a different string in column " + i);
        }
        assertStrategyWorks(nCopies(columns, VARCHAR), blocks, true, columns > FlatHashStrategyCompiler.MAX_STRING_SLOTS);
    }

    private static void testStringSlotColumns(int columns)
    {
        Block longValue = createLongsBlock((long) Integer.MAX_VALUE + 1);
        Block longNull = BIGINT.createBlockBuilder(null, 1).appendNull().buildValueBlock();
        // Few enough strings for each to have a slot
        Set<Integer> slotColumns = Set.of(0, columns / 2, columns - 1);
        List<Type> types = new ArrayList<>(columns);
        Block[] blocks = new Block[columns];
        for (int i = 0; i < columns; i++) {
            boolean slot = slotColumns.contains(i);
            types.add(slot ? VARCHAR : BIGINT);
            blocks[i] = slot ? createStringsBlock("a different string in column " + i) : (i % 2 == 0 ? longValue : longNull);
        }
        assertStrategyWorks(types, blocks, true, false);
    }

    private static void testFixedWidthColumns(int columns)
    {
        Block longValue = createLongsBlock((long) Integer.MAX_VALUE + 1);
        Block longNull = BIGINT.createBlockBuilder(null, 1).appendNull().buildValueBlock();
        Block[] blocks = new Block[columns];
        for (int i = 0; i < columns; i++) {
            blocks[i] = i % 2 == 0 ? longNull : longValue;
        }
        assertStrategyWorks(nCopies(columns, BIGINT), blocks, false, false);
    }

    private static void assertStrategyWorks(List<Type> types, Block[] blocks, boolean usesVariableWidthData, boolean usesSharedPointer)
    {
        FlatHashStrategy hashStrategy = FlatHashStrategyCompiler.compileFlatHashStrategy(types, TYPE_OPERATORS);
        assertThat(hashStrategy.usesVariableWidthData()).isEqualTo(usesVariableWidthData);
        assertThat(hashStrategy.usesSharedPointer()).isEqualTo(usesSharedPointer);
        byte[] fixedChunk = new byte[hashStrategy.getTotalFlatFixedLength()];
        Arrays.fill(fixedChunk, (byte) 0xFF);
        int variableWidth = hashStrategy.getTotalVariableWidth(blocks, 0);
        AppendOnlyVariableWidthData variableWidthData = usesVariableWidthData ? new AppendOnlyVariableWidthData() : null;
        byte[] variableChunk = usesSharedPointer ? new byte[variableWidth] : null;
        hashStrategy.writeFlat(blocks, 0, fixedChunk, 0, variableWidthData, variableChunk, 0);
        assertThat(hashStrategy.valueIdentical(fixedChunk, 0, variableWidthData, variableChunk, 0, blocks, 0)).isTrue();

        long blocksHash = hashStrategy.hash(blocks, 0);
        assertThat(hashStrategy.hash(fixedChunk, 0, variableWidthData, variableChunk, 0)).isEqualTo(blocksHash);

        BlockBuilder[] blockBuilders = types.stream().map(type -> type.createBlockBuilder(null, 1)).toArray(BlockBuilder[]::new);
        hashStrategy.readFlat(fixedChunk, 0, variableWidthData, variableChunk, 0, blockBuilders);
        Block[] readBlocks = Arrays.stream(blockBuilders).map(BlockBuilder::build).toArray(Block[]::new);
        assertPageEquals(types, new Page(readBlocks), new Page(blocks));
    }

    private static boolean recordIdenticalCall(List<Integer> calls, int index, boolean result)
    {
        calls.add(index);
        return result;
    }

    private record FlatRow(byte[] fixedChunk, byte[] variableChunk)
    {
        static FlatRow write(FlatRowCodec codec, Block[] blocks, int fixedOffset, int variableOffset)
        {
            byte[] fixedChunk = new byte[fixedOffset + codec.getTotalFlatFixedLength()];
            byte[] variableChunk = new byte[variableOffset + codec.getTotalVariableWidth(blocks, 0)];
            codec.writeFlat(blocks, 0, fixedChunk, fixedOffset, variableChunk, variableOffset);
            return new FlatRow(fixedChunk, variableChunk);
        }
    }

    private static final class TrackingTypeOperators
            extends TypeOperators
    {
        private final List<Integer> calls = new ArrayList<>();
        private int nextIndex;

        @Override
        public MethodHandle getIdenticalOperator(Type type, InvocationConvention callingConvention)
        {
            MethodHandle operator = super.getIdenticalOperator(type, callingConvention);
            try {
                MethodHandle recorder = MethodHandles.lookup().findStatic(
                        TestFlatHashStrategyCompiler.class,
                        "recordIdenticalCall",
                        methodType(boolean.class, List.class, int.class, boolean.class));
                recorder = insertArguments(recorder, 0, calls, nextIndex++);
                return filterReturnValue(operator, recorder);
            }
            catch (ReflectiveOperationException e) {
                throw new AssertionError(e);
            }
        }

        public List<Integer> calls()
        {
            return calls;
        }
    }
}
