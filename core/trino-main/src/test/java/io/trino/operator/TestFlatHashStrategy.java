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
import io.trino.operator.scalar.CombineHashFunction;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.LongTimeWithTimeZone;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TrinoNumber;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.type.LongInterval;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createRandomBlockForType;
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
        for (int typeCount : List.of(1, 500, 501, 999, 1000, 1001, 2000, 2001)) {
            List<Type> types = bigTypeSet.subList(0, typeCount);
            FlatHashStrategy flatHashStrategy = compiler.getFlatHashStrategy(types);
            assertThat(flatHashStrategy.isAnyVariableWidth()).isEqualTo(types.stream().anyMatch(Type::isFlatVariableWidth));
            int flatFixedLength = flatHashStrategy.getTotalFlatFixedLength();
            assertThat(flatFixedLength).isEqualTo(types.stream().mapToInt(Type::getFlatFixedSize).sum() + types.size());

            Block[] blocks = createRandomData(types, 10, 0.0f);
            for (int position : List.of(0, 5, 9)) {
                int variableWidth = flatHashStrategy.getTotalVariableWidth(blocks, position);
                assertThat(variableWidth).isEqualTo(manualGetTotalVariableWidth(types, blocks, position));
                assertThat(flatHashStrategy.hash(blocks, position)).isEqualTo(manualHash(types, blocks, position));

                byte[] fixedChunk = new byte[flatFixedLength + FIXED_CHUNK_OFFSET];
                byte[] variableChunk = new byte[variableWidth + VARIABLE_CHUNK_OFFSET];
                // Fill the region with bytes to assert that flat data works even with non-zeroed buffers
                Arrays.fill(fixedChunk, FIXED_CHUNK_OFFSET, FIXED_CHUNK_OFFSET + flatFixedLength, (byte) 0xFF);
                Arrays.fill(variableChunk, VARIABLE_CHUNK_OFFSET, VARIABLE_CHUNK_OFFSET + variableWidth, (byte) 0xFF);
                flatHashStrategy.writeFlat(blocks, position, fixedChunk, FIXED_CHUNK_OFFSET, variableChunk, VARIABLE_CHUNK_OFFSET);
                assertThat(fixedChunk).startsWith(new byte[FIXED_CHUNK_OFFSET]);
                assertThat(variableChunk).startsWith(new byte[VARIABLE_CHUNK_OFFSET]);

                assertThat(flatHashStrategy.hash(fixedChunk, FIXED_CHUNK_OFFSET, variableChunk, VARIABLE_CHUNK_OFFSET)).isEqualTo(manualHash(types, blocks, position));
                assertThat(flatHashStrategy.valueIdentical(fixedChunk, FIXED_CHUNK_OFFSET, variableChunk, VARIABLE_CHUNK_OFFSET, blocks, position)).isTrue();
                assertThat(flatHashStrategy.valueIdentical(fixedChunk, FIXED_CHUNK_OFFSET, variableChunk, VARIABLE_CHUNK_OFFSET, blocks, 3)).isFalse();

                BlockBuilder[] blockBuilders = types.stream().map(type -> type.createBlockBuilder(null, 1)).toArray(BlockBuilder[]::new);
                flatHashStrategy.readFlat(fixedChunk, FIXED_CHUNK_OFFSET, variableChunk, VARIABLE_CHUNK_OFFSET, blockBuilders);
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
                byte[] variableChunk = new byte[flatHashStrategy.getTotalVariableWidth(blocks, i)];
                flatHashStrategy.writeFlat(blocks, i, fixedChunk, 0, variableChunk, 0);
                assertThat(flatHashStrategy.hash(fixedChunk, 0, variableChunk, 0)).isEqualTo(expectedHash);
                for (int other = 0; other < valueCount; other++) {
                    for (Block otherBlock : List.of(valueBlock, dictionaryBlock, runLengthBlocks.get(other))) {
                        assertThat(flatHashStrategy.valueIdentical(fixedChunk, 0, variableChunk, 0, new Block[] {otherBlock}, other))
                                .describedAs("%s value %s in %s is identical to value %s in %s", type, i, block, other, otherBlock)
                                .isEqualTo(i == other);
                    }
                }

                BlockBuilder[] blockBuilders = {type.createBlockBuilder(null, 1)};
                flatHashStrategy.readFlat(fixedChunk, 0, variableChunk, 0, blockBuilders);
                assertBlockEquals(type, blockBuilders[0].build(), valueBlock.getRegion(i, 1));
            }
        }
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

    private static long manualGetTotalVariableWidth(List<Type> types, Block[] blocks, int position)
    {
        long totalVariableWidth = 0;
        for (int i = 0; i < types.size(); i++) {
            Type type = types.get(i);
            Block block = blocks[i];
            if (type.isFlatVariableWidth()) {
                if (!block.isNull(position)) {
                    totalVariableWidth += type.getFlatVariableWidthSize(block, position);
                }
            }
        }
        return totalVariableWidth;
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
