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
package io.trino.operator.output;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slices;
import io.trino.block.BlockAssertions;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.RowType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createArrayBigintBlock;
import static io.trino.block.BlockAssertions.createBooleansBlock;
import static io.trino.block.BlockAssertions.createDoublesBlock;
import static io.trino.block.BlockAssertions.createIntsBlock;
import static io.trino.block.BlockAssertions.createLongDecimalsBlock;
import static io.trino.block.BlockAssertions.createLongTimestampBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createRandomDictionaryBlock;
import static io.trino.block.BlockAssertions.createSlicesBlock;
import static io.trino.block.BlockAssertions.createSmallintsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.block.BlockAssertions.createTinyintsBlock;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RowType.anonymousRow;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_PICOS;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createUnboundedVarcharType;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

public class TestPositionsAppender
{
    private static final PositionsAppenderFactory POSITIONS_APPENDER_FACTORY = new PositionsAppenderFactory();
    // values no wider than an id and rows are flattened rather than kept in a local dictionary
    private static final Set<TestType> FLATTENED_TYPES = ImmutableSet.of(
            TestType.BOOLEAN,
            TestType.INTEGER,
            TestType.SMALLINT,
            TestType.TINYINT,
            TestType.ROW_BIGINT_VARCHAR);

    @Test
    public void testMixedBlockTypes()
    {
        for (TestType type : TestType.values()) {
            List<BlockView> input = ImmutableList.of(
                    input(emptyBlock(type)),
                    input(nullBlock(type, 3), 0, 2),
                    input(notNullBlock(type, 3), 1, 2),
                    input(partiallyNullBlock(type, 4), 0, 1, 2, 3),
                    input(partiallyNullBlock(type, 4)), // empty position list
                    input(rleBlock(type, 4), 0, 2),
                    input(rleBlock(type, 2), 0, 1), // rle all positions
                    input(nullRleBlock(type, 4), 1, 2),
                    input(dictionaryBlock(type, 4, 2, 0), 0, 3), // dict not null
                    input(dictionaryBlock(type, 8, 4, 0.5f), 1, 3, 5), // dict mixed
                    input(dictionaryBlock(type, 8, 4, 1), 1, 3, 5), // dict null
                    input(rleBlock(dictionaryBlock(type, 1, 2, 0), 3), 2), // rle -> dict
                    input(rleBlock(dictionaryBlock(notNullBlock(type, 2), new int[] {1}), 3), 2), // rle -> dict with position 0 mapped to > 0
                    input(rleBlock(dictionaryBlock(rleBlock(type, 4), 1), 3), 1), // rle -> dict -> rle
                    input(dictionaryBlock(dictionaryBlock(type, 5, 4, 0.5f), 3), 2), // dict -> dict
                    input(dictionaryBlock(dictionaryBlock(dictionaryBlock(type, 5, 4, 0.5f), 3), 3), 2), // dict -> dict -> dict
                    input(dictionaryBlock(rleBlock(type, 4), 3), 0, 2), // dict -> rle
                    input(notNullBlock(type, 4).getRegion(2, 2), 0, 1), // not null block with offset
                    input(partiallyNullBlock(type, 4).getRegion(2, 2), 0, 1), // nullable block with offset
                    input(dictionaryBlock(type, 8, 4, 0.5f).getRegion(2, 5), 0, 2, 4), // dict with ids offset
                    input(rleBlock(notNullBlock(type, 4).getRegion(2, 1), 3), 1)); // rle block with offset

            testAppend(type, input);
        }
    }

    @Test
    public void testNullRle()
    {
        for (TestType type : TestType.values()) {
            testNullRle(type.getType(), nullBlock(type, 2));
            testNullRle(type.getType(), nullRleBlock(type, 2));
            testNullRle(type.getType(), createRandomBlockForType(type, 4, 0.5f));
        }
    }

    @Test
    public void testRleSwitchToFlat()
    {
        DictionarySealScratch scratch = new DictionarySealScratch();
        for (TestType type : TestType.values()) {
            List<BlockView> inputs = ImmutableList.of(
                    input(rleBlock(type, 3), 0, 1),
                    input(notNullBlock(type, 2), 0, 1));
            testAppend(type, inputs);

            List<BlockView> dictionaryInputs = ImmutableList.of(
                    input(rleBlock(type, 3), 0, 1),
                    input(dictionaryBlock(type, 2, 4, 0), 0, 1));
            if (FLATTENED_TYPES.contains(type)) {
                testAppend(type, dictionaryInputs);
            }
            else {
                // RLE followed by a sealable dictionary stays in a local dictionary when the runs save space
                int[] twentyPositions = IntStream.range(0, 20).toArray();
                List<BlockView> encodedInputs = ImmutableList.of(
                        input(rleBlock(type, 20), twentyPositions),
                        input(dictionaryBlock(type, 20, 2, 0), twentyPositions));
                UnnestingPositionsAppender positionsAppender = POSITIONS_APPENDER_FACTORY.create(type.getType(), 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
                for (BlockView input : encodedInputs) {
                    positionsAppender.append(input.positions(), 0, input.positions().length, input.block());
                }
                positionsAppender.finishLocalDictionary(scratch);
                Block actual = positionsAppender.build();
                assertThat(actual).as(type.name()).isInstanceOf(DictionaryBlock.class);
                assertBlockEquals(type.getType(), actual, appendInputs(type.getType(), encodedInputs).build());
                testAppendSingle(type, dictionaryInputs);
            }
        }
    }

    @Test
    public void testFlatAppendRle()
    {
        for (TestType type : TestType.values()) {
            List<BlockView> inputs = ImmutableList.of(
                    input(notNullBlock(type, 2), 0, 1),
                    input(rleBlock(type, 3), 0, 1));
            testAppend(type, inputs);

            List<BlockView> dictionaryInputs = ImmutableList.of(
                    input(dictionaryBlock(type, 2, 4, 0), 0, 1),
                    input(rleBlock(type, 3), 0, 1));
            testAppend(type, dictionaryInputs);
        }
    }

    @Test
    public void testMultipleRleBlocksWithDifferentValues()
    {
        testMultipleRleBlocksWithDifferentValues(TestType.BIGINT, createLongsBlock(0), createLongsBlock(1));
        testMultipleRleBlocksWithDifferentValues(TestType.BOOLEAN, createBooleansBlock(true), createBooleansBlock(false));
        testMultipleRleBlocksWithDifferentValues(TestType.INTEGER, createIntsBlock(0), createIntsBlock(1));
        testMultipleRleBlocksWithDifferentValues(TestType.CHAR_10, createStringsBlock("0"), createStringsBlock("1"));
        testMultipleRleBlocksWithDifferentValues(TestType.VARCHAR, createStringsBlock("0"), createStringsBlock("1"));
        testMultipleRleBlocksWithDifferentValues(TestType.DOUBLE, createDoublesBlock(0.0), createDoublesBlock(1.0));
        testMultipleRleBlocksWithDifferentValues(TestType.SMALLINT, createSmallintsBlock(0), createSmallintsBlock(1));
        testMultipleRleBlocksWithDifferentValues(TestType.TINYINT, createTinyintsBlock(0), createTinyintsBlock(1));
        testMultipleRleBlocksWithDifferentValues(TestType.VARBINARY, createSlicesBlock(Slices.allocate(Long.BYTES)), createSlicesBlock(Slices.allocate(Long.BYTES).getOutput().appendLong(1).slice()));
        testMultipleRleBlocksWithDifferentValues(TestType.LONG_DECIMAL, createLongDecimalsBlock("0"), createLongDecimalsBlock("1"));
        testMultipleRleBlocksWithDifferentValues(TestType.ARRAY_BIGINT, createArrayBigintBlock(ImmutableList.of(ImmutableList.of(0L))), createArrayBigintBlock(ImmutableList.of(ImmutableList.of(1L))));
        testMultipleRleBlocksWithDifferentValues(TestType.LONG_TIMESTAMP, createLongTimestampBlock(createTimestampType(9), new LongTimestamp(0, 0)), createLongTimestampBlock(createTimestampType(9), new LongTimestamp(1, 0)));
        testMultipleRleBlocksWithDifferentValues(TestType.VARCHAR_WITH_TEST_BLOCK, adapt(createStringsBlock("0")), adapt(createStringsBlock("1")));
    }

    private void testMultipleRleBlocksWithDifferentValues(TestType type, Block value1, Block value2)
    {
        List<BlockView> input = ImmutableList.of(
                input(rleBlock(value1, 3), 0, 1),
                input(rleBlock(value2, 3), 0, 1));
        if (FLATTENED_TYPES.contains(type)) {
            testAppend(type, input);
            return;
        }

        // types that allow a local dictionary keep the two RLE entries plus 4 ids
        long expectedEncodedSize = value1.getSizeInBytes() + value2.getSizeInBytes() + 4L * Integer.BYTES;
        Block expected = appendInputs(type.getType(), input).build();
        for (boolean range : List.of(false, true)) {
            UnnestingPositionsAppender positionsAppender = POSITIONS_APPENDER_FACTORY.create(type.getType(), 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
            long initialRetainedSize = positionsAppender.getRetainedSizeInBytes();
            for (BlockView view : input) {
                if (range) {
                    positionsAppender.appendRange(view.block(), 0, view.positions().length);
                }
                else {
                    positionsAppender.append(view.positions(), 0, view.positions().length, view.block());
                }
            }
            assertThat(positionsAppender.getSizeInBytes()).isEqualTo(expectedEncodedSize);
            assertThat(positionsAppender.getRetainedSizeInBytes()).isGreaterThanOrEqualTo(expectedEncodedSize);
            Block actual = positionsAppender.build();
            assertThat(actual).as(type.name()).isInstanceOf(DictionaryBlock.class);
            assertBlockEquals(type.getType(), actual, expected);
            assertThat(positionsAppender.getSizeInBytes()).isEqualTo(0);
            assertThat(positionsAppender.getRetainedSizeInBytes()).isEqualTo(initialRetainedSize);
        }
        testAppendSingle(type, input);
    }

    @Test
    public void testRleDoesNotMergeEqualValuesWithDifferentRepresentation()
    {
        // TIMESTAMP WITH TIME ZONE values representing the same instant in different zones must not merge
        long epochMillis = 1_704_070_800_000L; // 2024-01-01 01:00:00 UTC / 02:00:00 Europe/Warsaw
        ValueBlock utcBlock = createLongsBlock(packDateTimeWithZone(epochMillis, UTC_KEY));
        ValueBlock warsawBlock = createLongsBlock(packDateTimeWithZone(epochMillis, getTimeZoneKey("Europe/Warsaw")));

        UnnestingPositionsAppender tzAppender = POSITIONS_APPENDER_FACTORY.create(TIMESTAMP_TZ_MILLIS, 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
        tzAppender.appendRange(rleBlock(utcBlock, 10), 0, 10);
        tzAppender.appendRange(rleBlock(warsawBlock, 10), 0, 10);
        tzAppender.finishLocalDictionary(new DictionarySealScratch());
        Block tzActual = tzAppender.build();
        assertThat(tzActual).isInstanceOf(DictionaryBlock.class);
        assertThat(TIMESTAMP_TZ_MILLIS.getObjectValue(tzActual, 0)).isEqualTo(TIMESTAMP_TZ_MILLIS.getObjectValue(utcBlock, 0));
        assertThat(TIMESTAMP_TZ_MILLIS.getObjectValue(tzActual, 10)).isEqualTo(TIMESTAMP_TZ_MILLIS.getObjectValue(warsawBlock, 0));
        assertThat(TIMESTAMP_TZ_MILLIS.getObjectValue(tzActual, 0)).isNotEqualTo(TIMESTAMP_TZ_MILLIS.getObjectValue(tzActual, 10));

        // TIMESTAMP(12) WITH TIME ZONE uses Fixed12Block: values differing only in time zone or fractional picoseconds must not merge
        BlockBuilder utcPicosBuilder = TIMESTAMP_TZ_PICOS.createBlockBuilder(null, 1);
        TIMESTAMP_TZ_PICOS.writeObject(utcPicosBuilder, LongTimestampWithTimeZone.fromEpochMillisAndFraction(epochMillis, 123_456, UTC_KEY));
        Block utcPicosBlock = utcPicosBuilder.build();

        BlockBuilder warsawPicosBuilder = TIMESTAMP_TZ_PICOS.createBlockBuilder(null, 1);
        TIMESTAMP_TZ_PICOS.writeObject(warsawPicosBuilder, LongTimestampWithTimeZone.fromEpochMillisAndFraction(epochMillis, 123_456, getTimeZoneKey("Europe/Warsaw")));
        Block warsawPicosBlock = warsawPicosBuilder.build();

        UnnestingPositionsAppender longTzAppender = POSITIONS_APPENDER_FACTORY.create(TIMESTAMP_TZ_PICOS, 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
        longTzAppender.appendRange(rleBlock(utcPicosBlock, 10), 0, 10);
        longTzAppender.appendRange(rleBlock(warsawPicosBlock, 10), 0, 10);
        longTzAppender.finishLocalDictionary(new DictionarySealScratch());
        Block longTzActual = longTzAppender.build();
        assertThat(longTzActual).isInstanceOf(DictionaryBlock.class);
        assertThat(TIMESTAMP_TZ_PICOS.getObjectValue(longTzActual, 0)).isEqualTo(TIMESTAMP_TZ_PICOS.getObjectValue(utcPicosBlock, 0));
        assertThat(TIMESTAMP_TZ_PICOS.getObjectValue(longTzActual, 10)).isEqualTo(TIMESTAMP_TZ_PICOS.getObjectValue(warsawPicosBlock, 0));
        assertThat(TIMESTAMP_TZ_PICOS.getObjectValue(longTzActual, 0)).isNotEqualTo(TIMESTAMP_TZ_PICOS.getObjectValue(longTzActual, 10));

        BlockBuilder otherPicosBuilder = TIMESTAMP_TZ_PICOS.createBlockBuilder(null, 1);
        TIMESTAMP_TZ_PICOS.writeObject(otherPicosBuilder, LongTimestampWithTimeZone.fromEpochMillisAndFraction(epochMillis, 123_457, UTC_KEY));
        Block otherPicosBlock = otherPicosBuilder.build();

        UnnestingPositionsAppender picosAppender = POSITIONS_APPENDER_FACTORY.create(TIMESTAMP_TZ_PICOS, 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
        picosAppender.appendRange(rleBlock(utcPicosBlock, 10), 0, 10);
        picosAppender.appendRange(rleBlock(otherPicosBlock, 10), 0, 10);
        picosAppender.finishLocalDictionary(new DictionarySealScratch());
        Block picosActual = picosAppender.build();
        assertThat(picosActual).isInstanceOf(DictionaryBlock.class);
        assertThat(TIMESTAMP_TZ_PICOS.getObjectValue(picosActual, 0)).isEqualTo(TIMESTAMP_TZ_PICOS.getObjectValue(utcPicosBlock, 0));
        assertThat(TIMESTAMP_TZ_PICOS.getObjectValue(picosActual, 10)).isEqualTo(TIMESTAMP_TZ_PICOS.getObjectValue(otherPicosBlock, 0));

        // long DECIMAL uses Int128ArrayBlock: values differing only in the high word must not merge
        DecimalType longDecimalType = createDecimalType(38, 0);
        BlockBuilder high1Builder = longDecimalType.createBlockBuilder(null, 1);
        longDecimalType.writeObject(high1Builder, Int128.valueOf(1, 42));
        Block high1Block = high1Builder.build();

        BlockBuilder high2Builder = longDecimalType.createBlockBuilder(null, 1);
        longDecimalType.writeObject(high2Builder, Int128.valueOf(2, 42));
        Block high2Block = high2Builder.build();

        UnnestingPositionsAppender decimalAppender = POSITIONS_APPENDER_FACTORY.create(longDecimalType, 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
        decimalAppender.appendRange(rleBlock(high1Block, 10), 0, 10);
        decimalAppender.appendRange(rleBlock(high2Block, 10), 0, 10);
        decimalAppender.finishLocalDictionary(new DictionarySealScratch());
        Block decimalActual = decimalAppender.build();
        assertThat(decimalActual).isInstanceOf(DictionaryBlock.class);
        assertThat(longDecimalType.getObjectValue(decimalActual, 0)).isEqualTo(longDecimalType.getObjectValue(high1Block, 0));
        assertThat(longDecimalType.getObjectValue(decimalActual, 10)).isEqualTo(longDecimalType.getObjectValue(high2Block, 0));

        // +0.0 and -0.0 compare IDENTICAL but have distinct IEEE 754 bit representations
        ValueBlock positiveZero = createDoublesBlock(0.0);
        ValueBlock negativeZero = createDoublesBlock(-0.0);

        UnnestingPositionsAppender doubleAppender = POSITIONS_APPENDER_FACTORY.create(DOUBLE, 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
        doubleAppender.appendRange(rleBlock(positiveZero, 10), 0, 10);
        doubleAppender.appendRange(rleBlock(negativeZero, 10), 0, 10);
        doubleAppender.finishLocalDictionary(new DictionarySealScratch());
        Block doubleActual = doubleAppender.build();
        assertThat(doubleActual).isInstanceOf(DictionaryBlock.class);
        assertThat(Double.doubleToRawLongBits((double) DOUBLE.getObjectValue(doubleActual, 0)))
                .isEqualTo(Double.doubleToRawLongBits(0.0));
        assertThat(Double.doubleToRawLongBits((double) DOUBLE.getObjectValue(doubleActual, 10)))
                .isEqualTo(Double.doubleToRawLongBits(-0.0));
    }

    @Test
    public void testRleMergesEqualValuesInSeparateBlocks()
    {
        // separate blocks with identical raw bits or slice bytes merge into one RLE run and reuse the last local dictionary entry
        assertSeparateRleBlocksMerge(DATE, createIntsBlock(19723), createIntsBlock(19723));
        assertSeparateRleBlocksMerge(BIGINT, createLongsBlock(42L), createLongsBlock(42L));
        assertSeparateRleBlocksMerge(VARCHAR, createStringsBlock("same-value"), createStringsBlock("same-value"));
        assertSeparateRleBlocksMerge(BooleanType.BOOLEAN, createBooleansBlock(true), createBooleansBlock(true));
        assertSeparateRleBlocksMerge(TinyintType.TINYINT, createTinyintsBlock(7), createTinyintsBlock(7));
        assertSeparateRleBlocksMerge(SmallintType.SMALLINT, createSmallintsBlock(7), createSmallintsBlock(7));
        assertSeparateRleBlocksMerge(createTimestampType(9), createLongTimestampBlock(createTimestampType(9), new LongTimestamp(123, 456_000)), createLongTimestampBlock(createTimestampType(9), new LongTimestamp(123, 456_000)));
        assertSeparateRleBlocksMerge(createDecimalType(Decimals.MAX_SHORT_PRECISION + 1), createLongDecimalsBlock("1234567890123456789"), createLongDecimalsBlock("1234567890123456789"));
        assertSeparateRleBlocksMerge(
                VARCHAR,
                new VariableWidthBlock(1, EMPTY_SLICE, new int[] {0, 0}, Optional.of(new long[1])),
                new VariableWidthBlock(1, EMPTY_SLICE, new int[] {0, 0}, Optional.of(new long[1])));

        // local dictionary reuses the last entry when an equal value arrives in a separate block
        UnnestingPositionsAppender appender = POSITIONS_APPENDER_FACTORY.create(VARCHAR, 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
        appender.appendRange(rleBlock(createStringsBlock("first".repeat(20)), 20), 0, 20);
        appender.appendRange(rleBlock(createStringsBlock("second".repeat(20)), 20), 0, 20);
        appender.appendRange(rleBlock(createStringsBlock("second".repeat(20)), 20), 0, 20);
        appender.finishLocalDictionary(new DictionarySealScratch());
        Block actual = appender.build();
        assertThat(actual).isInstanceOf(DictionaryBlock.class);
        assertThat(((DictionaryBlock) actual).getDictionary().getPositionCount()).isEqualTo(2);

        // non-null complex types stay reference-only and do not merge separate blocks
        UnnestingPositionsAppender arrayAppender = POSITIONS_APPENDER_FACTORY.create(TestType.ARRAY_BIGINT.getType(), 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
        arrayAppender.appendRange(rleBlock(createArrayBigintBlock(ImmutableList.of(ImmutableList.of(1L))), 10), 0, 10);
        arrayAppender.appendRange(rleBlock(createArrayBigintBlock(ImmutableList.of(ImmutableList.of(1L))), 10), 0, 10);
        arrayAppender.finishLocalDictionary(new DictionarySealScratch());
        assertThat(arrayAppender.build()).isInstanceOf(DictionaryBlock.class);
    }

    private static void assertSeparateRleBlocksMerge(Type type, Block firstValue, Block secondValue)
    {
        assertThat(firstValue).isNotSameAs(secondValue);
        UnnestingPositionsAppender appender = POSITIONS_APPENDER_FACTORY.create(type, 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
        appender.appendRange(rleBlock(firstValue, 10), 0, 10);
        appender.appendRange(rleBlock(secondValue, 5), 0, 5);
        Block actual = appender.build();
        assertThat(actual).isInstanceOf(RunLengthEncodedBlock.class);
        assertThat(actual.getPositionCount()).isEqualTo(15);
        assertBlockEquals(type, actual, RunLengthEncodedBlock.create(firstValue, 15));
    }

    @Test
    public void testMultipleRleWithTheSameValueProduceRle()
    {
        for (TestType type : TestType.values()) {
            UnnestingPositionsAppender positionsAppender = POSITIONS_APPENDER_FACTORY.create(type.getType(), 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);

            Block value = notNullBlock(type, 1);
            positionsAppender.append(allPositions(3), 0, 3, rleBlock(value, 3));
            positionsAppender.append(allPositions(2), 0, 2, rleBlock(value, 2));

            Block actual = positionsAppender.build();
            assertThat(actual.getPositionCount()).isEqualTo(5);
            assertThat(actual).isInstanceOf(RunLengthEncodedBlock.class);
        }
    }

    @Test
    public void testRleAppendForComplexTypeWithNullElement()
    {
        testRleAppendForComplexTypeWithNullElement(TestType.ROW_BIGINT_VARCHAR, RowBlock.fromFieldBlocks(1, new Block[] {nullBlock(BIGINT, 1), nullBlock(VARCHAR, 1)}));
        testRleAppendForComplexTypeWithNullElement(TestType.ARRAY_BIGINT, ArrayBlock.fromElementBlock(1, Optional.empty(), new int[] {0, 1}, nullBlock(BIGINT, 1)));
    }

    private void testRleAppendForComplexTypeWithNullElement(TestType type, Block value)
    {
        checkArgument(value.getPositionCount() == 1);
        UnnestingPositionsAppender positionsAppender = POSITIONS_APPENDER_FACTORY.create(type.getType(), 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);

        positionsAppender.append(allPositions(3), 0, 3, rleBlock(value, 3));
        positionsAppender.append(allPositions(2), 0, 2, rleBlock(value, 2));

        Block actual = positionsAppender.build();
        assertThat(actual.getPositionCount()).isEqualTo(5);
        assertThat(actual).isInstanceOf(RunLengthEncodedBlock.class);
        assertBlockEquals(type.getType(), actual, RunLengthEncodedBlock.create(value, 5));
    }

    @Test
    public void testSinglePositionOfSameRleProducesRle()
    {
        for (TestType type : TestType.values()) {
            UnnestingPositionsAppender positionsAppender = POSITIONS_APPENDER_FACTORY.create(type.getType(), 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);

            Block value = notNullBlock(type, 1);
            positionsAppender.append(allPositions(3), 0, 3, rleBlock(value, 3));
            positionsAppender.append(allPositions(2), 0, 2, rleBlock(value, 2));
            positionsAppender.append(0, rleBlock(value, 2));

            Block actual = positionsAppender.build();
            assertThat(actual.getPositionCount()).isEqualTo(6);
            assertThat(actual).isInstanceOf(RunLengthEncodedBlock.class);
            assertBlockEquals(type.getType(), actual, RunLengthEncodedBlock.create(value, 6));

            // starting from an empty appender with single-position appends goes direct rather than starting an RLE run
            positionsAppender.append(0, rleBlock(value, 2));
            positionsAppender.append(1, rleBlock(value, 2));
            Block direct = positionsAppender.build();
            assertThat(direct.getPositionCount()).isEqualTo(2);
            assertThat(direct).isInstanceOf(ValueBlock.class);
        }
    }

    @Test
    public void testSinglePositionOfSameDictionaryProducesDictionary()
    {
        for (TestType type : TestType.values()) {
            UnnestingPositionsAppender positionsAppender = POSITIONS_APPENDER_FACTORY.create(type.getType(), 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);

            Block dictionary = createRandomBlockForType(type, 4, 0);
            positionsAppender.append(allPositions(3), 0, 3, createRandomDictionaryBlock(dictionary, 3));
            DictionaryBlock source = (DictionaryBlock) createRandomDictionaryBlock(dictionary, 2);
            positionsAppender.append(1, source);

            Block actual = positionsAppender.build();
            assertThat(actual.getPositionCount()).isEqualTo(4);
            assertThat(actual).isInstanceOf(DictionaryBlock.class);
            assertThat(((DictionaryBlock) actual).getDictionary()).isEqualTo(dictionary);
            assertThat(((DictionaryBlock) actual).getId(3)).isEqualTo(source.getId(1));
        }
    }

    @Test
    public void testMultipleTheSameDictionariesProduceDictionary()
    {
        for (TestType type : TestType.values()) {
            UnnestingPositionsAppender positionsAppender = POSITIONS_APPENDER_FACTORY.create(type.getType(), 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);

            testMultipleTheSameDictionariesProduceDictionary(type, positionsAppender);
            // test if appender can accept different dictionary after a build
            testMultipleTheSameDictionariesProduceDictionary(type, positionsAppender);
        }
    }

    private static void testMultipleTheSameDictionariesProduceDictionary(TestType type, UnnestingPositionsAppender positionsAppender)
    {
        Block dictionary = createRandomBlockForType(type, 4, 0);
        positionsAppender.append(allPositions(3), 0, 3, createRandomDictionaryBlock(dictionary, 3));
        positionsAppender.append(allPositions(2), 0, 2, createRandomDictionaryBlock(dictionary, 2));

        Block actual = positionsAppender.build();
        assertThat(actual.getPositionCount()).isEqualTo(5);
        assertThat(actual).isInstanceOf(DictionaryBlock.class);
        assertThat(((DictionaryBlock) actual).getDictionary()).isEqualTo(dictionary);
    }

    @Test
    public void testRetainedSizeWithoutDictionary()
    {
        TypedPositionsAppender delegate = new TypedPositionsAppender(BIGINT, 10);
        UnnestingPositionsAppender appender = new UnnestingPositionsAppender(delegate, true, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
        int instanceSize = instanceSize(UnnestingPositionsAppender.class);
        assertThat(appender.getRetainedSizeInBytes()).isEqualTo(instanceSize + delegate.getRetainedSizeInBytes());

        ValueBlock value = createLongsBlock(11);
        appender.appendRle(value, 3);
        assertThat(appender.getRetainedSizeInBytes()).isEqualTo(instanceSize + delegate.getRetainedSizeInBytes() + value.getRetainedSizeInBytes());

        appender.append(0, value);
        assertThat(appender.getRetainedSizeInBytes()).isEqualTo(instanceSize + delegate.getRetainedSizeInBytes());
    }

    @Test
    public void testReleaseDictionaryIdsOnResetAndFlatten()
    {
        TypedPositionsAppender delegate = new TypedPositionsAppender(BIGINT, 10);
        UnnestingPositionsAppender appender = new UnnestingPositionsAppender(delegate, true, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
        long emptySize = appender.getRetainedSizeInBytes();
        Block source = dictionaryBlock(createLongsBlock(11, 22), new int[] {1, 0, 1});
        appender.appendRange(source, 0, 3);
        assertThat(appender.getRetainedSizeInBytes()).isGreaterThan(emptySize);

        appender.reset();
        assertThat(appender.getRetainedSizeInBytes()).isEqualTo(emptySize);
        assertThat(appender.getSizeInBytes()).isZero();

        appender.append(new int[] {0, 2, 1}, 0, 3, source);
        appender.flattenPendingDictionary();
        assertThat(appender.getRetainedSizeInBytes()).isEqualTo(instanceSize(UnnestingPositionsAppender.class) + delegate.getRetainedSizeInBytes());
        assertBlockEquals(BIGINT, appender.build(), createLongsBlock(22, 22, 11));
    }

    @Test
    public void testKeepDictionaryIdsCapacityAfterReset()
    {
        UnnestingPositionsAppender appender = new UnnestingPositionsAppender(new TypedPositionsAppender(BIGINT, 10), true, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
        long emptySize = appender.getRetainedSizeInBytes();
        Block source = dictionaryBlock(createLongsBlock(11, 22), new int[2000]);
        appender.appendRange(source, 0, source.getPositionCount());
        appender.reset();

        appender.appendRange(source, 0, 1);
        assertThat(appender.getRetainedSizeInBytes()).isGreaterThanOrEqualTo(emptySize + sizeOfIntArray(2500));
    }

    @Test
    public void testDictionarySwitchToFlat()
    {
        for (TestType type : TestType.values()) {
            List<BlockView> inputs = ImmutableList.of(
                    input(dictionaryBlock(type, 3, 4, 0), 0, 1),
                    input(notNullBlock(type, 2), 0, 1));
            testAppend(type, inputs);
        }
    }

    @Test
    public void testFlatAppendDictionary()
    {
        for (TestType type : TestType.values()) {
            List<BlockView> inputs = ImmutableList.of(
                    input(notNullBlock(type, 2), 0, 1),
                    input(dictionaryBlock(type, 3, 4, 0), 0, 1));
            testAppend(type, inputs);
        }
    }

    @Test
    public void testDictionaryAppendDifferentDictionary()
    {
        for (TestType type : TestType.values()) {
            List<BlockView> dictionaryInputs = ImmutableList.of(
                    input(dictionaryBlock(type, 3, 4, 0), 0, 1),
                    input(dictionaryBlock(type, 2, 4, 0), 0, 1));
            testAppend(type, dictionaryInputs);
        }
    }

    @Test
    public void testLocalDictionary()
    {
        DictionarySealScratch scratch = new DictionarySealScratch();
        int[] allPositions = IntStream.range(0, 100).toArray();
        for (TestType type : TestType.values()) {
            // each switch to another dictionary seals the run of the one before into the local dictionary, and the 100 rows of
            // each run reference at most 4 entries, so the local dictionary saves more than a tenth of the flat size
            BlockView firstNullRun = input(dictionaryBlock(type, 100, 3, 1), allPositions);
            BlockView secondNullRun = input(dictionaryBlock(type, 100, 3, 1), allPositions);
            BlockView mixedRun = input(dictionaryBlock(type, 100, 4, 0.5f), allPositions);
            UnnestingPositionsAppender positionsAppender = POSITIONS_APPENDER_FACTORY.create(type.getType(), 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
            long initialRetainedSize = positionsAppender.getRetainedSizeInBytes();

            List<BlockView> inputs = ImmutableList.of(firstNullRun, secondNullRun, mixedRun);
            appendSealingStaleDictionaries(positionsAppender, inputs, scratch);
            positionsAppender.finishLocalDictionary(scratch);
            Block actual = positionsAppender.build();
            if (FLATTENED_TYPES.contains(type)) {
                assertThat(actual).as(type.name()).isInstanceOf(ValueBlock.class);
            }
            else {
                assertThat(actual).as(type.name()).isInstanceOf(DictionaryBlock.class);
            }
            assertBlockEquals(type.getType(), actual, appendInputs(type.getType(), inputs).build());

            // a flat block flattens the sealed rows, here a local dictionary of only nulls
            inputs = ImmutableList.of(input(dictionaryBlock(type, 4, 3, 1), 0, 1, 3), input(dictionaryBlock(type, 4, 3, 1), 1, 2), input(notNullBlock(type, 2), 0, 1));
            appendSealingStaleDictionaries(positionsAppender, inputs, scratch);
            assertBuildResult(type, inputs, positionsAppender, initialRetainedSize);
        }
    }

    @Test
    public void testRleLocalDictionary()
    {
        DictionarySealScratch scratch = new DictionarySealScratch();
        int[] allPositions = IntStream.range(0, 100).toArray();
        for (TestType type : TestType.values()) {
            Block firstRun = nullRleBlock(type, 100);
            Block secondValue = notNullBlock(type, 1);
            Block secondRun = rleBlock(secondValue, 100);
            // shares secondValue to cover consecutive entry reuse in the local dictionary
            Block repeatedSecondRun = rleBlock(secondValue, 100);
            List<BlockView> inputs = ImmutableList.of(
                    input(firstRun, allPositions),
                    input(secondRun, allPositions),
                    input(repeatedSecondRun, allPositions));

            UnnestingPositionsAppender positionsAppender = POSITIONS_APPENDER_FACTORY.create(type.getType(), 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
            for (BlockView input : inputs) {
                positionsAppender.append(input.positions(), 0, input.positions().length, input.block());
            }
            positionsAppender.finishLocalDictionary(scratch);
            Block actual = positionsAppender.build();
            if (FLATTENED_TYPES.contains(type)) {
                assertThat(actual).as(type.name()).isInstanceOf(ValueBlock.class);
                if (actual instanceof RowBlock rowBlock) {
                    for (Block fieldBlock : rowBlock.getFieldBlocks()) {
                        assertThat(fieldBlock).isInstanceOf(ValueBlock.class);
                    }
                }
            }
            else {
                assertThat(actual).as(type.name()).isInstanceOf(DictionaryBlock.class);
                assertThat(((DictionaryBlock) actual).getDictionary().getPositionCount()).as(type.name()).isEqualTo(2);
            }
            assertBlockEquals(type.getType(), actual, appendInputs(type.getType(), inputs).build());

            // a flat block flattens RLE runs held in a local dictionary
            List<BlockView> flattenedInputs = ImmutableList.of(
                    input(nullRleBlock(type, 4), 0, 1, 2),
                    input(rleBlock(type, 4), 0, 1),
                    input(notNullBlock(type, 2), 0, 1));
            testAppend(type, flattenedInputs);
        }
    }

    private static void appendSealingStaleDictionaries(UnnestingPositionsAppender positionsAppender, List<BlockView> inputs, DictionarySealScratch scratch)
    {
        for (int i = 0; i < inputs.size(); i++) {
            BlockView input = inputs.get(i);
            positionsAppender.sealStaleDictionaries(input.block(), scratch);
            int[] positions = input.positions();
            int offset = 0;
            if (i > 0) {
                // after a seal, the first position takes the single position path of small pages, which opens the next run
                positionsAppender.append(positions[0], input.block());
                offset = 1;
            }
            positionsAppender.append(positions, offset, positions.length - offset, input.block());
        }
    }

    @Test
    public void testDictionarySingleThenFlat()
    {
        for (TestType type : TestType.values()) {
            BlockView firstInput = input(dictionaryBlock(type, 1, 4, 0), 0);
            BlockView secondInput = input(dictionaryBlock(type, 2, 4, 0), 0, 1);
            UnnestingPositionsAppender positionsAppender = POSITIONS_APPENDER_FACTORY.create(type.getType(), 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
            long initialRetainedSize = positionsAppender.getRetainedSizeInBytes();

            for (int position : firstInput.positions()) {
                positionsAppender.append(position, firstInput.block());
            }
            positionsAppender.append(secondInput.positions(), 0, secondInput.positions().length, secondInput.block());

            assertBuildResult(type, ImmutableList.of(firstInput, secondInput), positionsAppender, initialRetainedSize);
        }
    }

    @Test
    public void testConsecutiveBuilds()
    {
        for (TestType type : TestType.values()) {
            UnnestingPositionsAppender positionsAppender = POSITIONS_APPENDER_FACTORY.create(type.getType(), 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);

            // empty block
            positionsAppender.append(new int[0], 0, 0, emptyBlock(type));
            assertThat(positionsAppender.build().getPositionCount()).isEqualTo(0);

            Block block = createRandomBlockForType(type, 2, 0.5f);
            // append only null position
            int nullPosition = block.isNull(0) ? 0 : 1;
            positionsAppender.append(new int[] {nullPosition}, 0, 1, block);
            Block actualNullBlock = positionsAppender.build();
            assertThat(actualNullBlock.getPositionCount()).isEqualTo(1);
            assertThat(actualNullBlock.isNull(0)).isTrue();

            // append null and not null position
            positionsAppender.append(allPositions(2), 0, 2, block);
            assertBlockEquals(type.getType(), positionsAppender.build(), block);

            // append not null rle
            Block rleBlock = rleBlock(type, 10);
            positionsAppender.append(allPositions(10), 0, 10, rleBlock);
            assertBlockEquals(type.getType(), positionsAppender.build(), rleBlock);

            // append null rle
            Block nullRleBlock = nullRleBlock(type, 10);
            positionsAppender.append(allPositions(10), 0, 10, nullRleBlock);
            assertBlockEquals(type.getType(), positionsAppender.build(), nullRleBlock);

            // append dictionary
            Block dictionaryBlock = dictionaryBlock(type, 10, 5, 0);
            positionsAppender.append(allPositions(10), 0, 10, dictionaryBlock);
            assertBlockEquals(type.getType(), positionsAppender.build(), dictionaryBlock);

            // just build to confirm appender was reset
            assertThat(positionsAppender.build().getPositionCount()).isEqualTo(0);
        }
    }

    @Test
    public void testSliceRle()
    {
        UnnestingPositionsAppender positionsAppender = POSITIONS_APPENDER_FACTORY.create(VARCHAR, 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);

        // first append some not empty value to avoid RleAwarePositionsAppender for the empty value
        positionsAppender.appendRle(singleValueBlock("some value"), 1);
        // append empty value multiple times to trigger jit compilation
        ValueBlock emptyStringBlock = singleValueBlock("");
        for (int i = 0; i < 1000; i++) {
            positionsAppender.appendRle(emptyStringBlock, 2000);
        }
    }

    @Test
    public void testRowWithNestedFields()
    {
        RowType type = anonymousRow(BIGINT, BIGINT, VARCHAR);
        Block rowBLock = RowBlock.fromFieldBlocks(2, new Block[] {
                notNullBlock(TestType.BIGINT, 2),
                dictionaryBlock(TestType.BIGINT, 2, 2, 0.5f),
                rleBlock(TestType.VARCHAR, 2),
        });

        UnnestingPositionsAppender positionsAppender = POSITIONS_APPENDER_FACTORY.create(type, 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);

        positionsAppender.append(allPositions(2), 0, 2, rowBLock);
        Block actual = positionsAppender.build();

        assertBlockEquals(type, actual, rowBLock);
    }

    @Test
    public void testRowPositionListAppendBackfillsValidity()
    {
        RowType type = anonymousRow(BIGINT, VARCHAR);

        long[] rowIsValid = new long[wordsForBits(2)];
        set(rowIsValid, 0, 0);

        BlockBuilder bigintBuilder = BIGINT.createBlockBuilder(null, 2);
        BIGINT.writeLong(bigintBuilder, 11);
        bigintBuilder.appendNull();

        BlockBuilder varcharBuilder = VARCHAR.createBlockBuilder(null, 2);
        VARCHAR.writeString(varcharBuilder, "value");
        varcharBuilder.appendNull();

        Block rowBlock = RowBlock.fromNotNullSuppressedFieldBlocks(
                2,
                Optional.of(rowIsValid),
                new Block[] {bigintBuilder.build(), varcharBuilder.build()});

        UnnestingPositionsAppender positionsAppender = POSITIONS_APPENDER_FACTORY.create(type, 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
        positionsAppender.append(allPositions(2), 0, 2, rowBlock);

        assertBlockEquals(type, positionsAppender.build(), rowBlock);
    }

    private static ValueBlock singleValueBlock(String value)
    {
        BlockBuilder blockBuilder = VARCHAR.createBlockBuilder(null, 1);
        VARCHAR.writeSlice(blockBuilder, Slices.utf8Slice(value));
        return blockBuilder.buildValueBlock();
    }

    private static int[] allPositions(int count)
    {
        return IntStream.range(0, count).toArray();
    }

    private static BlockView input(Block block, int... positions)
    {
        return new BlockView(block, positions);
    }

    private static Block dictionaryBlock(Block dictionary, int positionCount)
    {
        return createRandomDictionaryBlock(dictionary, positionCount);
    }

    private static Block dictionaryBlock(Block dictionary, int[] ids)
    {
        return DictionaryBlock.create(ids.length, dictionary, ids);
    }

    private static Block dictionaryBlock(TestType type, int positionCount, int dictionarySize, float nullRate)
    {
        Block dictionary = createRandomBlockForType(type, dictionarySize, nullRate);
        return createRandomDictionaryBlock(dictionary, positionCount);
    }

    private static RunLengthEncodedBlock rleBlock(Block value, int positionCount)
    {
        checkArgument(positionCount >= 2);
        return (RunLengthEncodedBlock) RunLengthEncodedBlock.create(value, positionCount);
    }

    private static RunLengthEncodedBlock rleBlock(TestType type, int positionCount)
    {
        checkArgument(positionCount >= 2);
        Block rleValue = createRandomBlockForType(type, 1, 0);
        return (RunLengthEncodedBlock) RunLengthEncodedBlock.create(rleValue, positionCount);
    }

    private static RunLengthEncodedBlock nullRleBlock(TestType type, int positionCount)
    {
        checkArgument(positionCount >= 2);
        Block rleValue = nullBlock(type, 1);
        return (RunLengthEncodedBlock) RunLengthEncodedBlock.create(rleValue, positionCount);
    }

    private static Block partiallyNullBlock(TestType type, int positionCount)
    {
        return createRandomBlockForType(type, positionCount, 0.5f);
    }

    private static Block notNullBlock(TestType type, int positionCount)
    {
        return createRandomBlockForType(type, positionCount, 0);
    }

    private static Block nullBlock(TestType type, int positionCount)
    {
        BlockBuilder blockBuilder = type.getType().createBlockBuilder(null, positionCount);
        for (int i = 0; i < positionCount; i++) {
            blockBuilder.appendNull();
        }
        return type.adapt(blockBuilder.build());
    }

    private static Block nullBlock(Type type, int positionCount)
    {
        BlockBuilder blockBuilder = type.createBlockBuilder(null, positionCount);
        for (int i = 0; i < positionCount; i++) {
            blockBuilder.appendNull();
        }
        return blockBuilder.build();
    }

    private static Block emptyBlock(TestType type)
    {
        return type.adapt(type.getType().createBlockBuilder(null, 0).build());
    }

    private static Block createRandomBlockForType(TestType type, int positionCount, float nullRate)
    {
        return type.adapt(BlockAssertions.createRandomBlockForType(type.getType(), positionCount, nullRate));
    }

    private static void testNullRle(Type type, Block source)
    {
        UnnestingPositionsAppender positionsAppender = POSITIONS_APPENDER_FACTORY.create(type, 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
        // extract null positions
        IntArrayList positions = new IntArrayList(source.getPositionCount());
        for (int i = 0; i < source.getPositionCount(); i++) {
            if (source.isNull(i)) {
                positions.add(i);
            }
        }
        // append twice to trigger RleAwarePositionsAppender.equalOperator call
        positionsAppender.append(positions.elements(), 0, positions.size(), source);
        positionsAppender.append(positions.elements(), 0, positions.size(), source);
        Block actual = positionsAppender.build();
        assertThat(actual.isNull(0)).isTrue();
        assertThat(actual.getPositionCount()).isEqualTo(positions.size() * 2);
        assertThat(actual).isInstanceOf(RunLengthEncodedBlock.class);
    }

    private static void testAppend(TestType type, List<BlockView> inputs)
    {
        testAppendBatch(type, inputs);
        testAppendSingle(type, inputs);
        testAppendRange(type, inputs);
    }

    private static void testAppendBatch(TestType type, List<BlockView> inputs)
    {
        UnnestingPositionsAppender positionsAppender = POSITIONS_APPENDER_FACTORY.create(type.getType(), 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
        long initialRetainedSize = positionsAppender.getRetainedSizeInBytes();

        for (BlockView input : inputs) {
            // pass the positions as a slice of a larger array, as the partitioner does, with a position outside the block on each side
            int[] positions = input.positions();
            int[] paddedPositions = new int[positions.length + 2];
            Arrays.fill(paddedPositions, -1);
            System.arraycopy(positions, 0, paddedPositions, 1, positions.length);
            positionsAppender.append(paddedPositions, 1, positions.length, input.block());
        }
        assertBuildResult(type, inputs, positionsAppender, initialRetainedSize);
    }

    private static void testAppendRange(TestType type, List<BlockView> inputs)
    {
        UnnestingPositionsAppender positionsAppender = POSITIONS_APPENDER_FACTORY.create(type.getType(), 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
        long initialRetainedSize = positionsAppender.getRetainedSizeInBytes();

        inputs.forEach(input -> {
            for (PositionRange range : computeRanges(input.positions())) {
                positionsAppender.appendRange(input.block(), range.offset(), range.length());
            }
        });
        assertBuildResult(type, inputs, positionsAppender, initialRetainedSize);
    }

    private static void assertBuildResult(TestType type, List<BlockView> inputs, UnnestingPositionsAppender positionsAppender, long initialRetainedSize)
    {
        long sizeInBytes = positionsAppender.getSizeInBytes();
        assertThat(positionsAppender.getRetainedSizeInBytes()).isGreaterThanOrEqualTo(sizeInBytes);
        Block actual = positionsAppender.build();

        assertBlockIsValid(actual, sizeInBytes, type.getType(), inputs);
        // verify positionsAppender reset
        assertThat(positionsAppender.getSizeInBytes()).isEqualTo(0);
        assertThat(positionsAppender.getRetainedSizeInBytes()).isEqualTo(initialRetainedSize);
        Block secondBlock = positionsAppender.build();
        assertThat(secondBlock.getPositionCount()).isEqualTo(0);
    }

    private static void testAppendSingle(TestType type, List<BlockView> inputs)
    {
        UnnestingPositionsAppender positionsAppender = POSITIONS_APPENDER_FACTORY.create(type.getType(), 10, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
        long initialRetainedSize = positionsAppender.getRetainedSizeInBytes();

        for (BlockView input : inputs) {
            for (int position : input.positions()) {
                positionsAppender.append(position, input.block());
            }
        }
        long sizeInBytes = positionsAppender.getSizeInBytes();
        assertThat(positionsAppender.getRetainedSizeInBytes()).isGreaterThanOrEqualTo(sizeInBytes);
        Block actual = positionsAppender.build();

        assertBlockIsValid(actual, sizeInBytes, type.getType(), inputs);
        // verify positionsAppender reset
        assertThat(positionsAppender.getSizeInBytes()).isEqualTo(0);
        assertThat(positionsAppender.getRetainedSizeInBytes()).isEqualTo(initialRetainedSize);
        Block secondBlock = positionsAppender.build();
        assertThat(secondBlock.getPositionCount()).isEqualTo(0);
    }

    private static void assertBlockIsValid(Block actual, long sizeInBytes, Type type, List<BlockView> inputs)
    {
        Block expected = buildBlock(type, inputs, sizeInBytes);

        assertBlockEquals(type, actual, expected);
    }

    private static Block buildBlock(Type type, List<BlockView> inputs, long sizeInBytes)
    {
        BlockBuilder blockBuilder = appendInputs(type, inputs);
        assertThat(sizeInBytes).isEqualTo(blockBuilder.getSizeInBytes());
        return blockBuilder.build();
    }

    private static BlockBuilder appendInputs(Type type, List<BlockView> inputs)
    {
        BlockBuilder blockBuilder = type.createBlockBuilder(null, 10);
        for (BlockView input : inputs) {
            ValueBlock valueBlock = input.block().getUnderlyingValueBlock();
            for (int position : input.positions()) {
                blockBuilder.append(valueBlock, input.block().getUnderlyingValuePosition(position));
            }
        }
        return blockBuilder;
    }

    private enum TestType
    {
        BIGINT(BigintType.BIGINT),
        BOOLEAN(BooleanType.BOOLEAN),
        INTEGER(IntegerType.INTEGER),
        CHAR_10(createCharType(10)),
        VARCHAR(createUnboundedVarcharType()),
        DOUBLE(DoubleType.DOUBLE),
        SMALLINT(SmallintType.SMALLINT),
        TINYINT(TinyintType.TINYINT),
        VARBINARY(VarbinaryType.VARBINARY),
        LONG_DECIMAL(createDecimalType(Decimals.MAX_SHORT_PRECISION + 1)),
        LONG_TIMESTAMP(createTimestampType(9)),
        ROW_BIGINT_VARCHAR(anonymousRow(BigintType.BIGINT, VarcharType.VARCHAR)),
        ARRAY_BIGINT(new ArrayType(BigintType.BIGINT)),
        VARCHAR_WITH_TEST_BLOCK(VarcharType.VARCHAR, adaptation());
//        UNKNOWN(UnknownType.UNKNOWN);

        private final Type type;
        private final Function<Block, Block> blockAdaptation;

        TestType(Type type)
        {
            this(type, Function.identity());
        }

        TestType(Type type, Function<Block, Block> blockAdaptation)
        {
            this.type = requireNonNull(type, "type is null");
            this.blockAdaptation = requireNonNull(blockAdaptation, "blockAdaptation is null");
        }

        public Block adapt(Block block)
        {
            return blockAdaptation.apply(block);
        }

        public Type getType()
        {
            return type;
        }
    }

    private record BlockView(Block block, int[] positions)
    {
        private BlockView
        {
            requireNonNull(block, "block is null");
            requireNonNull(positions, "positions is null");
        }
    }

    private record PositionRange(int offset, int length)
    {
        private PositionRange
        {
            checkArgument(offset >= 0, "offset must be >= 0, found: %s", offset);
            checkArgument(length > 0, "length must be positive, found: %s", length);
        }
    }

    private static List<PositionRange> computeRanges(int[] positions)
    {
        List<PositionRange> ranges = new ArrayList<>();
        int start = 0;
        while (start < positions.length) {
            int position = positions[start];
            int length = 1;
            while (start + length < positions.length && position + length == positions[start + length]) {
                length++;
            }
            ranges.add(new PositionRange(position, length));
            start += length;
        }
        return List.copyOf(ranges);
    }

    @Test
    public void testComputeRanges()
    {
        assertThat(computeRanges(allPositions(10))).isEqualTo(List.of(new PositionRange(0, 10)));
        assertThat(computeRanges(new int[] {0, 2, 4, 6}))
                .isEqualTo(List.of(
                        new PositionRange(0, 1),
                        new PositionRange(2, 1),
                        new PositionRange(4, 1),
                        new PositionRange(6, 1)));
        assertThat(computeRanges(new int[] {1, 2, 4, 5}))
                .isEqualTo(List.of(
                        new PositionRange(1, 2),
                        new PositionRange(4, 2)));
    }

    private static Function<Block, Block> adaptation()
    {
        return TestPositionsAppender::adapt;
    }

    private static Block adapt(Block block)
    {
        if (block instanceof RunLengthEncodedBlock) {
            checkArgument(block.getPositionCount() == 0 || block.isNull(0));
            return RunLengthEncodedBlock.create(new VariableWidthBlock(1, EMPTY_SLICE, new int[] {0, 0}, Optional.of(new long[] {0})), block.getPositionCount());
        }

        VariableWidthBlock variableWidthBlock = (VariableWidthBlock) block;
        int[] offsets = new int[variableWidthBlock.getPositionCount() + 1];
        long[] valueIsValid = new long[wordsForBits(variableWidthBlock.getPositionCount())];
        boolean hasNullValue = false;
        for (int i = 0; i < variableWidthBlock.getPositionCount(); i++) {
            if (variableWidthBlock.isNull(i)) {
                hasNullValue = true;
                offsets[i + 1] = offsets[i];
            }
            else {
                set(valueIsValid, 0, i);
                offsets[i + 1] = offsets[i] + variableWidthBlock.getSliceLength(i);
            }
        }

        return new VariableWidthBlock(variableWidthBlock.getPositionCount(), variableWidthBlock.getRawSlice(), offsets, hasNullValue ? Optional.of(valueIsValid) : Optional.empty());
    }
}
