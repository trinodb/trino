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
package io.trino.parquet.reader;

import com.google.common.collect.ImmutableList;
import com.google.common.io.Resources;
import io.trino.parquet.ParquetDataSource;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.metadata.BlockMetadata;
import io.trino.parquet.metadata.ColumnChunkMetadata;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.spi.block.Block;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.SqlDecimal;
import io.trino.spi.type.SqlVarbinary;
import io.trino.spi.type.Type;
import io.trino.spi.type.UuidType;
import org.apache.parquet.column.EncodingStats;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.File;
import java.io.IOException;
import java.math.BigInteger;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.UUID;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.parquet.ParquetTestUtils.createParquetReader;
import static io.trino.parquet.ParquetTypeUtils.paddingBigInteger;
import static io.trino.parquet.reader.TestData.longToBytes;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static org.apache.parquet.column.Encoding.BYTE_STREAM_SPLIT;
import static org.apache.parquet.column.ParquetProperties.WriterVersion.PARQUET_2_0;
import static org.apache.parquet.schema.LogicalTypeAnnotation.decimalType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.uuidType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FLOAT;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.assertj.core.api.Assertions.assertThat;

public class TestByteStreamSplitEncoding
{
    private static final int ROW_COUNT = 10_000;

    @ParameterizedTest
    @CsvSource({"PARQUET_1_0, UNCOMPRESSED", "PARQUET_2_0, SNAPPY"})
    public void testReadAllTypes(WriterVersion writerVersion, CompressionCodecName codec, @TempDir Path directory)
            throws IOException
    {
        MessageType schema = Types.buildMessage()
                .optional(INT32).named("int32")
                .optional(INT64).named("int64")
                .optional(FLOAT).named("float")
                .optional(PrimitiveTypeName.DOUBLE).named("double")
                .optional(FIXED_LEN_BYTE_ARRAY).length(5).as(decimalType(2, 10)).named("short_decimal")
                .optional(FIXED_LEN_BYTE_ARRAY).length(16).as(decimalType(2, 38)).named("long_decimal")
                .optional(FIXED_LEN_BYTE_ARRAY).length(16).as(uuidType()).named("uuid")
                .optional(FIXED_LEN_BYTE_ARRAY).length(7).named("fixed_binary")
                .named("test");
        List<TestColumn> columns = ImmutableList.of(
                new TestColumn("int32", INTEGER, (group, name, random) -> {
                    int value = random.nextInt();
                    group.append(name, value);
                    return value;
                }),
                new TestColumn("int64", BIGINT, (group, name, random) -> {
                    long value = random.nextLong();
                    group.append(name, value);
                    return value;
                }),
                new TestColumn("float", REAL, (group, name, random) -> {
                    float value = Float.intBitsToFloat(random.nextInt());
                    group.append(name, value);
                    return value;
                }),
                new TestColumn("double", DOUBLE, (group, name, random) -> {
                    double value = Double.longBitsToDouble(random.nextLong());
                    group.append(name, value);
                    return value;
                }),
                new TestColumn("short_decimal", createDecimalType(10, 2), (group, name, random) -> {
                    long unscaled = random.nextLong(-9_999_999_999L, 10_000_000_000L);
                    group.append(name, Binary.fromConstantByteArray(longToBytes(unscaled, 5)));
                    return new SqlDecimal(BigInteger.valueOf(unscaled), 10, 2);
                }),
                new TestColumn("long_decimal", createDecimalType(38, 2), (group, name, random) -> {
                    BigInteger unscaled = new BigInteger(126, random);
                    if (random.nextBoolean()) {
                        unscaled = unscaled.negate();
                    }
                    group.append(name, Binary.fromConstantByteArray(paddingBigInteger(unscaled, 16)));
                    return new SqlDecimal(unscaled, 38, 2);
                }),
                new TestColumn("uuid", UuidType.UUID, (group, name, random) -> {
                    UUID value = new UUID(random.nextLong(), random.nextLong());
                    byte[] bytes = ByteBuffer.allocate(16)
                            .putLong(value.getMostSignificantBits())
                            .putLong(value.getLeastSignificantBits())
                            .array();
                    group.append(name, Binary.fromConstantByteArray(bytes));
                    return value.toString();
                }),
                new TestColumn("fixed_binary", VARBINARY, (group, name, random) -> {
                    byte[] value = new byte[7];
                    random.nextBytes(value);
                    group.append(name, Binary.fromConstantByteArray(value));
                    return new SqlVarbinary(value);
                }));

        Path file = directory.resolve("byte_stream_split.parquet");
        ExampleParquetWriter.Builder builder = ExampleParquetWriter.builder(new LocalOutputFile(file))
                .withType(schema)
                .withWriterVersion(writerVersion)
                .withCompressionCodec(codec)
                .withDictionaryEncoding(false)
                // Small pages, so every column chunk has many BYTE_STREAM_SPLIT pages
                .withPageRowCountLimit(100);
        for (TestColumn column : columns) {
            builder.withByteStreamSplitEncoding(column.name(), true);
        }
        List<List<Object>> expectedValues = new ArrayList<>();
        for (int channel = 0; channel < columns.size(); channel++) {
            expectedValues.add(new ArrayList<>());
        }
        Random random = new Random(42);
        try (ParquetWriter<Group> writer = builder.build()) {
            SimpleGroupFactory groupFactory = new SimpleGroupFactory(schema);
            for (int row = 0; row < ROW_COUNT; row++) {
                Group group = groupFactory.newGroup();
                for (int channel = 0; channel < columns.size(); channel++) {
                    TestColumn column = columns.get(channel);
                    // Pages end at multiples of 100 rows, so the first window gives pages with no values,
                    // and the second gives pages with two values, fewer than one block of 8
                    boolean isNull = (row >= 3000 && row < 3300)
                            || (row >= 6000 && row < 6300 && row % 50 != 0)
                            || random.nextInt(10) == 0;
                    if (isNull) {
                        expectedValues.get(channel).add(null);
                    }
                    else {
                        expectedValues.get(channel).add(column.valueWriter().write(group, column.name(), random));
                    }
                }
                writer.write(group);
            }
        }

        ParquetDataSource dataSource = new FileParquetDataSource(file.toFile(), ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        for (BlockMetadata block : parquetMetadata.getBlocks()) {
            assertThat(block.columns()).hasSize(columns.size());
            for (ColumnChunkMetadata column : block.columns()) {
                assertThat(column.getCodec()).isEqualTo(codec);
                EncodingStats encodingStats = column.getEncodingStats();
                assertThat(encodingStats.usesV2Pages()).isEqualTo(writerVersion == PARQUET_2_0);
                assertThat(encodingStats.getDataEncodings()).containsExactly(BYTE_STREAM_SPLIT);
                assertThat(encodingStats.getNumDataPagesEncodedAs(BYTE_STREAM_SPLIT)).isGreaterThan(1);
            }
        }

        List<Type> types = columns.stream()
                .map(TestColumn::type)
                .collect(toImmutableList());
        List<String> columnNames = columns.stream()
                .map(TestColumn::name)
                .collect(toImmutableList());
        int rowCount = 0;
        try (ParquetReader reader = createParquetReader(dataSource, parquetMetadata, newSimpleAggregatedMemoryContext(), types, columnNames)) {
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                for (int channel = 0; channel < columns.size(); channel++) {
                    Block block = page.getBlock(channel);
                    for (int position = 0; position < block.getPositionCount(); position++) {
                        int row = rowCount + position;
                        assertThat(types.get(channel).getObjectValue(block, position))
                                .describedAs("%s at row %s", columnNames.get(channel), row)
                                .isEqualTo(expectedValues.get(channel).get(row));
                    }
                }
                rowCount += page.getPositionCount();
            }
        }
        assertThat(rowCount).isEqualTo(ROW_COUNT);
    }

    @Test
    public void testReadFloatDouble()
            throws URISyntaxException, IOException
    {
        List<String> columnNames = ImmutableList.of("columnA", "columnB");
        List<Type> types = ImmutableList.of(REAL, DOUBLE);

        ParquetDataSource dataSource = new FileParquetDataSource(
                new File(Resources.getResource("byte_stream_split_float_and_double.parquet").toURI()),
                ParquetReaderOptions.defaultOptions());
        ParquetMetadata parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
        ParquetReader reader = createParquetReader(dataSource, parquetMetadata, newSimpleAggregatedMemoryContext(), types, columnNames);

        readAndCompare(reader, getExpectedValues());
    }

    private static List<List<Double>> getExpectedValues()
    {
        ImmutableList.Builder<Double> floatsBuilder = ImmutableList.builder();
        for (int i = 0; i < 10; i++) {
            IntStream.range(0, 10)
                    .mapToDouble(j -> j * 1.3)
                    .forEach(floatsBuilder::add);
        }

        ImmutableList.Builder<Double> doublesBuilder = ImmutableList.builder();
        for (int i = 0; i < 10; i++) {
            IntStream.range(0, 10)
                    .mapToDouble(j -> j * 1.5)
                    .forEach(doublesBuilder::add);
        }
        return ImmutableList.of(floatsBuilder.build(), doublesBuilder.build());
    }

    private static void readAndCompare(ParquetReader reader, List<List<Double>> expected)
            throws IOException
    {
        int rowCount = 0;
        int pageCount = 0;
        SourcePage page = reader.nextPage();
        while (page != null) {
            assertThat(page.getChannelCount()).isEqualTo(2);
            if (pageCount % 2 == 1) { // Skip loading every alternative page
                for (int channel = 0; channel < page.getChannelCount(); channel++) {
                    Block block = page.getBlock(channel);
                    List<Double> expectedValues = expected.get(channel);
                    for (int postition = 0; postition < block.getPositionCount(); postition++) {
                        if (block instanceof IntArrayBlock) {
                            assertThat(REAL.getObjectValue(block, postition)).isEqualTo(expectedValues.get(rowCount + postition).floatValue());
                        }
                        else {
                            assertThat(DOUBLE.getObjectValue(block, postition)).isEqualTo(expectedValues.get(rowCount + postition));
                        }
                    }
                }
            }
            rowCount += page.getPositionCount();
            pageCount++;
            page = reader.nextPage();
        }
        assertThat(rowCount).isEqualTo(100);
    }

    private record TestColumn(String name, Type type, ValueWriter valueWriter) {}

    private interface ValueWriter
    {
        /**
         * Appends a random value to the group and returns the value Trino is expected to read.
         */
        Object write(Group group, String name, Random random);
    }
}
