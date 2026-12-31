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
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.operator.scalar.CombineHashFunction;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.LongTimeWithTimeZone;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TrinoNumber;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import io.trino.type.LongInterval;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createArrayBigintBlock;
import static io.trino.block.BlockAssertions.createRandomBlockForType;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateTimeEncoding.packTimeWithTimeZone;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.IntervalField.DAY;
import static io.trino.spi.type.IntervalField.SECOND;
import static io.trino.spi.type.LongTimestampWithTimeZone.fromEpochMillisAndFraction;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeType.TIME_MICROS;
import static io.trino.spi.type.TimeWithTimeZoneType.TIME_TZ_MILLIS;
import static io.trino.spi.type.TimeWithTimeZoneType.TIME_TZ_PICOS;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_NANOS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_PICOS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_SECONDS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_PICOS;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.TypeUtils.writeNativeValues;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.IntervalDayTimeType.INTERVAL_DAY_TIME;
import static io.trino.type.IntervalDayTimeType.createIntervalDayTimeType;
import static io.trino.type.IntervalYearMonthType.INTERVAL_YEAR_MONTH;
import static io.trino.type.IpAddressType.IPADDRESS;
import static io.trino.type.JsonType.JSON;
import static io.trino.type.JsonType.wrapAsJson;
import static io.trino.type.UnknownType.UNKNOWN;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestFlatHashStrategy
{
    private static final int FIXED_CHUNK_OFFSET = 11;
    private static final int VARIABLE_CHUNK_OFFSET = 17;

    private final TypeOperators typeOperators = new TypeOperators();
    private final FlatHashStrategyCompiler compiler = new FlatHashStrategyCompiler(typeOperators, new NullSafeHashCompiler(typeOperators));

    @Test
    void test()
    {
        List<Type> bigTypeSet = createTestingTypes(typeOperators);
        // the most types that have a slot for each string, after which one more string moves them all to the variable chunk
        int maxStringSlotTypes = IntStream.range(0, bigTypeSet.size())
                .filter(i -> isVarcharOrVarbinary(bigTypeSet.get(i)))
                .skip(FlatHashStrategyCompiler.MAX_STRING_SLOTS)
                .findFirst()
                .orElseThrow();
        for (int typeCount : List.of(1, maxStringSlotTypes, maxStringSlotTypes + 1, 500, 501, 999, 1000, 1001, 2000, 2001)) {
            List<Type> types = bigTypeSet.subList(0, typeCount);
            boolean usesStringSlots = typeCount <= maxStringSlotTypes;
            FlatHashStrategy flatHashStrategy = compiler.getFlatHashStrategy(types);
            FlatJoinKeyStrategy joinKeyStrategy = compiler.getFlatJoinKeyStrategy(types);
            assertThat(flatHashStrategy.usesVariableWidthData()).isEqualTo(types.stream().anyMatch(Type::isFlatVariableWidth));
            assertThat(flatHashStrategy.usesSharedPointer()).isEqualTo(types.stream().anyMatch(type -> type.isFlatVariableWidth() && !(usesStringSlots && isVarcharOrVarbinary(type))));
            int flatFixedLength = flatHashStrategy.getTotalFlatFixedLength();
            int stringSize = usesStringSlots ? FlatStringSlot.SIZE : FlatStringLength.SIZE;
            assertThat(flatFixedLength).isEqualTo(types.stream().mapToInt(type -> isVarcharOrVarbinary(type) ? stringSize : 1 + type.getFlatFixedSize()).sum());

            Block[] blocks = createRandomData(types, 10, 0.0f);
            byte[] otherFixedChunk = new byte[joinKeyStrategy.getTotalFlatFixedLength()];
            byte[] otherVariableChunk = new byte[joinKeyStrategy.getTotalVariableWidth(blocks, 3)];
            joinKeyStrategy.writeFlat(blocks, 3, otherFixedChunk, 0, otherVariableChunk, 0);
            for (int position : List.of(0, 5, 9)) {
                int variableWidth = flatHashStrategy.getTotalVariableWidth(blocks, position);
                assertThat(variableWidth).isEqualTo(manualGetTotalVariableWidth(types, usesStringSlots, blocks, position));
                assertThat(flatHashStrategy.hash(blocks, position)).isEqualTo(manualHash(types, blocks, position));

                AppendOnlyVariableWidthData variableWidthData = new AppendOnlyVariableWidthData();
                byte[] fixedChunk = new byte[flatFixedLength + FIXED_CHUNK_OFFSET];
                byte[] variableChunk = new byte[variableWidth + VARIABLE_CHUNK_OFFSET];
                // Fill the region with bytes to assert that flat data works even with non-zeroed buffers
                Arrays.fill(fixedChunk, FIXED_CHUNK_OFFSET, FIXED_CHUNK_OFFSET + flatFixedLength, (byte) 0xFF);
                Arrays.fill(variableChunk, VARIABLE_CHUNK_OFFSET, VARIABLE_CHUNK_OFFSET + variableWidth, (byte) 0xFF);
                flatHashStrategy.writeFlat(blocks, position, fixedChunk, FIXED_CHUNK_OFFSET, variableWidthData, variableChunk, VARIABLE_CHUNK_OFFSET);
                assertThat(fixedChunk).startsWith(new byte[FIXED_CHUNK_OFFSET]);
                assertThat(variableChunk).startsWith(new byte[VARIABLE_CHUNK_OFFSET]);

                assertThat(flatHashStrategy.hash(fixedChunk, FIXED_CHUNK_OFFSET, variableWidthData, variableChunk, VARIABLE_CHUNK_OFFSET)).isEqualTo(manualHash(types, blocks, position));
                assertThat(flatHashStrategy.valueIdentical(fixedChunk, FIXED_CHUNK_OFFSET, variableWidthData, variableChunk, VARIABLE_CHUNK_OFFSET, blocks, position)).isTrue();
                assertThat(flatHashStrategy.valueIdentical(fixedChunk, FIXED_CHUNK_OFFSET, variableWidthData, variableChunk, VARIABLE_CHUNK_OFFSET, blocks, 3)).isFalse();

                // the random values hold no NULL or NaN, so = agrees with IS NOT DISTINCT FROM
                byte[] joinFixedChunk = new byte[joinKeyStrategy.getTotalFlatFixedLength() + FIXED_CHUNK_OFFSET];
                byte[] joinVariableChunk = new byte[joinKeyStrategy.getTotalVariableWidth(blocks, position) + VARIABLE_CHUNK_OFFSET];
                joinKeyStrategy.writeFlat(blocks, position, joinFixedChunk, FIXED_CHUNK_OFFSET, joinVariableChunk, VARIABLE_CHUNK_OFFSET);
                assertThat(joinKeyStrategy.valueEqual(joinFixedChunk, FIXED_CHUNK_OFFSET, joinVariableChunk, VARIABLE_CHUNK_OFFSET, blocks, position)).isTrue();
                assertThat(joinKeyStrategy.valueEqual(joinFixedChunk, FIXED_CHUNK_OFFSET, joinVariableChunk, VARIABLE_CHUNK_OFFSET, blocks, 3)).isFalse();
                byte[] copyFixedChunk = new byte[joinKeyStrategy.getTotalFlatFixedLength()];
                byte[] copyVariableChunk = new byte[joinKeyStrategy.getTotalVariableWidth(blocks, position)];
                joinKeyStrategy.writeFlat(blocks, position, copyFixedChunk, 0, copyVariableChunk, 0);
                assertThat(joinKeyStrategy.flatValueEqual(joinFixedChunk, FIXED_CHUNK_OFFSET, joinVariableChunk, VARIABLE_CHUNK_OFFSET, copyFixedChunk, 0, copyVariableChunk, 0)).isTrue();
                assertThat(joinKeyStrategy.flatValueEqual(joinFixedChunk, FIXED_CHUNK_OFFSET, joinVariableChunk, VARIABLE_CHUNK_OFFSET, otherFixedChunk, 0, otherVariableChunk, 0)).isFalse();
                assertThat(joinKeyStrategy.hash(joinFixedChunk, FIXED_CHUNK_OFFSET, joinVariableChunk, VARIABLE_CHUNK_OFFSET)).isEqualTo(manualHash(types, blocks, position));

                BlockBuilder[] blockBuilders = types.stream().map(type -> type.createBlockBuilder(null, 1)).toArray(BlockBuilder[]::new);
                flatHashStrategy.readFlat(fixedChunk, FIXED_CHUNK_OFFSET, variableWidthData, variableChunk, VARIABLE_CHUNK_OFFSET, blockBuilders);
                List<Block> output = Arrays.stream(blockBuilders).map(BlockBuilder::build).toList();
                Page actualPage = new Page(output.toArray(Block[]::new));
                Page expectedPage = new Page(blocks).getSingleValuePage(position);
                assertPageEquals(types, actualPage, expectedPage);
            }
        }
    }

    /**
     * The types that the random block helper does not support.
     */
    @Test
    void testOtherTypes()
    {
        testValues(DATE, -1L, 20_000L);
        testValues(TIME_MICROS, 0L, 1_000_000L);
        testValues(TIME_TZ_MILLIS, packTimeWithTimeZone(1_000_000, 0), packTimeWithTimeZone(2_000_000, 60));
        testValues(TIME_TZ_PICOS, new LongTimeWithTimeZone(1, 0), new LongTimeWithTimeZone(2, 60));
        testValues(TIMESTAMP_TZ_MILLIS, packDateTimeWithZone(-1, UTC_KEY), packDateTimeWithZone(1, UTC_KEY));
        testValues(TIMESTAMP_TZ_PICOS, fromEpochMillisAndFraction(-1, 0, UTC_KEY), fromEpochMillisAndFraction(-1, 1, UTC_KEY));
        testValues(INTERVAL_YEAR_MONTH, -1L, 12L);
        testValues(INTERVAL_DAY_TIME, -1L, 86_400_000_000L);
        testValues(createIntervalDayTimeType(DAY, SECOND, 9, 12), new LongInterval(-1, 0), new LongInterval(-1, 1));
        testValues(NUMBER, TrinoNumber.from(new BigDecimal("-1.5")), TrinoNumber.from(new BigDecimal("1e100")));
        testValues(JSON, wrapAsJson(utf8Slice("1")), wrapAsJson(utf8Slice("{\"key\": [1, 2]}")));
        testValues(UNKNOWN);
    }

    private void testValues(Type type, Object... values)
    {
        List<Type> types = List.of(type);
        FlatHashStrategy flatHashStrategy = compiler.getFlatHashStrategy(types);

        List<Object> valuesAndNull = new ArrayList<>(Arrays.asList(values));
        valuesAndNull.add(null);
        int valueCount = valuesAndNull.size();
        Block valueBlock = writeNativeValues(type, valuesAndNull);
        // the same values in other encodings
        Block dictionaryBlock = DictionaryBlock.create(valueCount, writeNativeValues(type, valuesAndNull.reversed()), IntStream.range(0, valueCount).map(i -> valueCount - 1 - i).toArray());
        List<Block> runLengthBlocks = IntStream.range(0, valueCount)
                .mapToObj(i -> RunLengthEncodedBlock.create(valueBlock.getSingleValueBlock(i), valueCount + 1))
                .toList();

        for (int i = 0; i < valueCount; i++) {
            long expectedHash = manualHash(types, new Block[] {valueBlock}, i);
            for (Block block : List.of(valueBlock, dictionaryBlock, runLengthBlocks.get(i))) {
                Block[] blocks = {block};
                assertThat(flatHashStrategy.hash(blocks, i)).isEqualTo(expectedHash);

                byte[] fixedChunk = new byte[flatHashStrategy.getTotalFlatFixedLength()];
                AppendOnlyVariableWidthData variableWidthData = new AppendOnlyVariableWidthData();
                byte[] variableChunk = new byte[flatHashStrategy.getTotalVariableWidth(blocks, i)];
                flatHashStrategy.writeFlat(blocks, i, fixedChunk, 0, variableWidthData, variableChunk, 0);
                assertThat(flatHashStrategy.hash(fixedChunk, 0, variableWidthData, variableChunk, 0)).isEqualTo(expectedHash);
                for (int other = 0; other < valueCount; other++) {
                    for (Block otherBlock : List.of(valueBlock, dictionaryBlock, runLengthBlocks.get(other))) {
                        assertThat(flatHashStrategy.valueIdentical(fixedChunk, 0, variableWidthData, variableChunk, 0, new Block[] {otherBlock}, other))
                                .describedAs("%s value %s in %s is identical to value %s in %s", type, i, block, other, otherBlock)
                                .isEqualTo(i == other);
                    }
                }

                BlockBuilder[] blockBuilders = {type.createBlockBuilder(null, 1)};
                flatHashStrategy.readFlat(fixedChunk, 0, variableWidthData, variableChunk, 0, blockBuilders);
                assertBlockEquals(type, blockBuilders[0].build(), valueBlock.getRegion(i, 1));
            }
        }
    }

    @Test
    void testStrings()
    {
        Type arrayType = new ArrayType(BIGINT);
        for (Type type : List.of(VARCHAR, VARBINARY)) {
            testStrings(List.of(type));
            testStrings(nCopies(FlatHashStrategyCompiler.MAX_STRING_SLOTS, type));
            // with one more string, a record has only the length of each
            testStrings(nCopies(FlatHashStrategyCompiler.MAX_STRING_SLOTS + 1, type));
        }
        // the data of the arrays is stored between and after the bytes of the strings
        testStrings(List.of(VARCHAR, VARBINARY, arrayType, VARCHAR, VARBINARY, arrayType));
    }

    private void testStrings(List<Type> types)
    {
        List<Slice> strings = new ArrayList<>();
        strings.add(null);
        strings.add(utf8Slice(""));
        for (int length : List.of(1, 3, 4, 7, 8, 11, 12, 13, 1000, 40_000)) {
            strings.add(utf8Slice("x".repeat(length)));
            // the same but for the last byte, or for the first byte
            strings.add(utf8Slice("x".repeat(length - 1) + "y"));
            if (length > 1) {
                strings.add(utf8Slice("y" + "x".repeat(length - 1)));
            }
        }
        // the same as the 1000 bytes above but for one in the middle
        strings.add(utf8Slice("x".repeat(500) + "y" + "x".repeat(499)));
        // 9 and 18 bytes, which differ only in the last character
        strings.addAll(List.of(utf8Slice("\u65e5\u672c\u8a9e"), utf8Slice("\u65e5\u672c\u8a9f"), utf8Slice("\u65e5\u672c\u8a9e\u65e5\u672c\u8a9e"), utf8Slice("\u65e5\u672c\u8a9e\u65e5\u672c\u8a9f")));

        // rows with the same value in every column, and rows with values of different lengths next to each other
        List<List<Integer>> rows = Stream.of(0, 7)
                .flatMap(step -> IntStream.range(0, strings.size())
                        .mapToObj(first -> IntStream.range(0, types.size())
                                .mapToObj(column -> (first + column * step) % strings.size())
                                .toList()))
                .distinct()
                .toList();
        // each row three times: flat, dictionary encoded, and run length encoded, with the value at position 1
        List<Block[]> rowBlocks = new ArrayList<>();
        for (List<Integer> row : rows) {
            Block[] valueBlocks = new Block[types.size()];
            for (int column = 0; column < valueBlocks.length; column++) {
                int value = row.get(column);
                valueBlocks[column] = isVarcharOrVarbinary(types.get(column)) ? createBlockEndingWith(strings.get(value)) : createArrayBlock(value);
            }
            rowBlocks.add(valueBlocks);
            rowBlocks.add(Arrays.stream(valueBlocks).map(block -> DictionaryBlock.create(3, block, new int[] {0, 1, 0})).toArray(Block[]::new));
            rowBlocks.add(Arrays.stream(valueBlocks).map(block -> RunLengthEncodedBlock.create(block.getSingleValueBlock(1), 2)).toArray(Block[]::new));
        }

        FlatHashStrategy flatHashStrategy = compiler.getFlatHashStrategy(types);
        int recordSize = flatHashStrategy.getTotalFlatFixedLength();
        AppendOnlyVariableWidthData variableWidthData = new AppendOnlyVariableWidthData();
        byte[] records = new byte[recordSize * rowBlocks.size()];
        Arrays.fill(records, (byte) 0xFF);
        byte[][] variableChunks = new byte[rowBlocks.size()][];
        for (int record = 0; record < rowBlocks.size(); record++) {
            Block[] blocks = rowBlocks.get(record);
            variableChunks[record] = new byte[flatHashStrategy.getTotalVariableWidth(blocks, 1)];
            flatHashStrategy.writeFlat(blocks, 1, records, record * recordSize, variableWidthData, variableChunks[record], 0);
        }

        // only now, because a write could have changed the record before or after it
        BlockBuilder[] blockBuilders = types.stream().map(type -> type.createBlockBuilder(null, rowBlocks.size())).toArray(BlockBuilder[]::new);
        for (int record = 0; record < rowBlocks.size(); record++) {
            int recordOffset = record * recordSize;
            Block[] blocks = rowBlocks.get(record);
            byte[] variableChunk = variableChunks[record];
            long expectedHash = manualHash(types, blocks, 1);
            assertThat(flatHashStrategy.hash(blocks, 1)).isEqualTo(expectedHash);
            // the chunk of a record without variable width data can be released before the record is read for output
            byte[] outputVariableChunk = variableChunk.length == 0 ? null : variableChunk;
            assertThat(flatHashStrategy.hash(records, recordOffset, variableWidthData, outputVariableChunk, 0)).isEqualTo(expectedHash);
            for (int other = 0; other < rowBlocks.size(); other++) {
                assertThat(flatHashStrategy.valueIdentical(records, recordOffset, variableWidthData, variableChunk, 0, rowBlocks.get(other), 1))
                        .describedAs("%s values %s in encoding %s are identical to values %s in encoding %s", types, rows.get(record / 3), record % 3, rows.get(other / 3), other % 3)
                        .isEqualTo(record / 3 == other / 3);
            }
            flatHashStrategy.readFlat(records, recordOffset, variableWidthData, outputVariableChunk, 0, blockBuilders);
        }
        for (int column = 0; column < types.size(); column++) {
            Block output = blockBuilders[column].build();
            for (int record = 0; record < rowBlocks.size(); record++) {
                assertBlockEquals(types.get(column), output.getRegion(record, 1), rowBlocks.get(record)[column].getRegion(1, 1));
            }
        }
    }

    /**
     * A block with an array for each value at position 1: null, an empty array, or one whose length depends on the value.
     */
    private static Block createArrayBlock(int value)
    {
        List<Long> array = switch (value) {
            case 0 -> null;
            case 1 -> List.of();
            default -> nCopies(value % 4 + 1, (long) value);
        };
        return createArrayBigintBlock(Arrays.asList(List.of(-1L), array));
    }

    @Test
    void testVariableWidthOverflow()
    {
        Block block = createStringsBlock("x".repeat(5_000_000));
        Block[] blocks = nCopies(500, block).toArray(Block[]::new);
        assertThat(compiler.getFlatHashStrategy(nCopies(400, VARCHAR)).getTotalVariableWidth(blocks, 0)).isEqualTo(2_000_000_000);
        assertThatThrownBy(() -> compiler.getFlatHashStrategy(nCopies(500, VARCHAR)).getTotalVariableWidth(blocks, 0))
                .isInstanceOf(ArithmeticException.class);
    }

    /**
     * A block with the value at position 1. The value ends exactly where the backing array ends, and the raw slice does not
     * begin where the array begins, so a read past the value or one that ignores the offset of the slice fails.
     */
    private static VariableWidthBlock createBlockEndingWith(Slice value)
    {
        int length = value == null ? 0 : value.length();
        byte[] bytes = new byte[5 + length];
        Arrays.fill(bytes, 0, 5, (byte) 'z');
        if (value != null) {
            value.getBytes(0, bytes, 5, length);
        }
        return new VariableWidthBlock(
                2,
                Slices.wrappedBuffer(bytes, 3, 2 + length),
                new int[] {0, 2, 2 + length},
                value == null ? Optional.of(new long[] {0b01}) : Optional.empty());
    }

    @Test
    void testBatchedRawHashesMatchSinglePositionHashes()
    {
        List<Type> types = createTestingTypes(typeOperators);
        FlatHashStrategy flatHashStrategy = compiler.getFlatHashStrategy(types);
        InterpretedHashGenerator hashGenerator = compiler.getInterpretedHashGenerator(types);

        int positionCount = 1024;
        Block[] blocks = createRandomData(types, positionCount, 0.25f);

        long[] hashes = new long[positionCount];
        hashGenerator.hashBlocksBatched(blocks, hashes, 0, positionCount);
        assertHashesEqual(types, blocks, hashes, flatHashStrategy);

        // Convert all blocks to RunLengthEncoded and re-check results match
        for (int i = 0; i < blocks.length; i++) {
            blocks[i] = RunLengthEncodedBlock.create(blocks[i].getSingleValueBlock(0), positionCount);
        }
        hashGenerator.hashBlocksBatched(blocks, hashes, 0, positionCount);
        assertHashesEqual(types, blocks, hashes, flatHashStrategy);

        // Ensure the formatting logic produces a real string and doesn't blow up since otherwise this code wouldn't be exercised
        assertThat(singleRowTypesAndValues(types, blocks, 0)).isNotNull();
    }

    private void assertHashesEqual(List<Type> types, Block[] blocks, long[] batchedHashes, FlatHashStrategy flatHashStrategy)
    {
        for (int position = 0; position < batchedHashes.length; position++) {
            long manualRowHash = manualHash(types, blocks, position);
            long singleRowHash = flatHashStrategy.hash(blocks, position);
            assertThat(singleRowHash).isEqualTo(manualRowHash);
            assertThat(singleRowHash).isEqualTo(batchedHashes[position]);
        }
    }

    private static Block[] createRandomData(List<Type> types, int positionCount, float nullRate)
    {
        Block[] blocks = new Block[types.size()];
        for (int i = 0; i < blocks.length; i++) {
            blocks[i] = createRandomBlockForType(types.get(i), positionCount, nullRate);
        }
        return blocks;
    }

    private static long manualGetTotalVariableWidth(List<Type> types, boolean usesStringSlots, Block[] blocks, int position)
    {
        long totalVariableWidth = 0;
        for (int i = 0; i < types.size(); i++) {
            Type type = types.get(i);
            Block block = blocks[i];
            if (type.isFlatVariableWidth() && !(usesStringSlots && isVarcharOrVarbinary(type))) {
                if (!block.isNull(position)) {
                    totalVariableWidth += isVarcharOrVarbinary(type) ? type.getSlice(block, position).length() : type.getFlatVariableWidthSize(block, position);
                }
            }
        }
        return totalVariableWidth;
    }

    private static boolean isVarcharOrVarbinary(Type type)
    {
        return type instanceof VarcharType || type instanceof VarbinaryType;
    }

    private long manualHash(List<Type> types, Block[] blocks, int position)
    {
        long manualRowHash = 0;
        for (int i = 0; i < types.size(); i++) {
            Type type = types.get(i);
            Block block = blocks[i];
            try {
                long fieldHash = 0;
                if (!block.isNull(position)) {
                    fieldHash = (long) typeOperators.getHashCodeOperator(type, simpleConvention(FAIL_ON_NULL, BLOCK_POSITION)).invoke(block, position);
                }
                manualRowHash = CombineHashFunction.getHash(manualRowHash, fieldHash);
            }
            catch (Throwable e) {
                throw new RuntimeException("Error hashing field " + type, e);
            }
        }
        return manualRowHash;
    }

    private static List<Type> createTestingTypes(TypeOperators typeOperators)
    {
        List<Type> baseTypes = List.of(
                BIGINT,
                BOOLEAN,
                createCharType(5),
                createDecimalType(18),
                createDecimalType(38),
                DOUBLE,
                INTEGER,
                IPADDRESS,
                REAL,
                SMALLINT,
                TIMESTAMP_SECONDS,
                TIMESTAMP_MILLIS,
                TIMESTAMP_MICROS,
                TIMESTAMP_NANOS,
                TIMESTAMP_PICOS,
                TINYINT,
                UUID,
                VARBINARY,
                VARCHAR);

        ImmutableList.Builder<Type> builder = ImmutableList.builder();
        builder.addAll(baseTypes);
        builder.add(RowType.anonymous(baseTypes));
        for (Type baseType : baseTypes) {
            builder.add(new ArrayType(baseType));
            builder.add(new MapType(baseType, baseType, typeOperators));
        }
        return nCopies(500, builder.build()).stream().flatMap(List::stream).limit(2001).toList();
    }

    private static String singleRowTypesAndValues(List<Type> types, Block[] blocks, int position)
    {
        StringBuilder builder = new StringBuilder();
        int column = 0;
        for (Type type : types) {
            builder.append("\n\t");
            builder.append(type);
            builder.append(": ");
            builder.append(type.getObjectValue(blocks[column], position));
            column++;
        }
        return builder.toString();
    }
}
