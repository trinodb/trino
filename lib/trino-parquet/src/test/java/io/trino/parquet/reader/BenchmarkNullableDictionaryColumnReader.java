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
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.parquet.DataPage;
import io.trino.parquet.DataPageV1;
import io.trino.parquet.Page;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.PrimitiveField;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import jakarta.annotation.Nullable;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.values.ValuesWriter;
import org.apache.parquet.column.values.dictionary.DictionaryValuesWriter;
import org.apache.parquet.column.values.rle.RunLengthBitPackingHybridValuesWriter;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.parquet.ParquetEncoding.RLE;
import static io.trino.parquet.ParquetEncoding.RLE_DICTIONARY;
import static io.trino.parquet.ParquetTypeUtils.paddingBigInteger;
import static io.trino.parquet.reader.TestingColumnReader.getDictionaryPage;
import static io.trino.parquet.reader.TestingValuesWriters.getValuesWriter;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static java.lang.Math.min;
import static org.apache.parquet.format.CompressionCodec.UNCOMPRESSED;
import static org.apache.parquet.schema.LogicalTypeAnnotation.decimalType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.stringType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.joda.time.DateTimeZone.UTC;

@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Fork(2)
// With mixed column types the JIT recompiles for several seconds
@Warmup(iterations = 8, time = 1000, timeUnit = TimeUnit.MILLISECONDS)
@Measurement(iterations = 5, time = 500, timeUnit = TimeUnit.MILLISECONDS)
public class BenchmarkNullableDictionaryColumnReader
{
    private static final int PAGE_COUNT = 4;
    private static final int PAGE_VALUE_COUNT = 60_000;
    private static final int READ_BATCH_SIZE = 8192;

    private final ColumnReaderFactory columnReaderFactory = new ColumnReaderFactory(UTC, ParquetReaderOptions.defaultOptions());

    // ALL reads one batch of every column type in turn, because the JIT inlines differently when a call reads only one type.
    // The name of a type measures that type alone.
    @Param("ALL")
    public String columnTypes;

    @Param({"0", "1", "2", "10", "50", "90"})
    public int nullPercentage;

    // Number of adjacent positions that are all null or all non-null
    @Param("1")
    public int nullRunLength;

    @Param({"100", "20000"})
    public int dictionarySize;

    // Whether every page of the column chunk is dictionary encoded. Strings are then read as dictionary blocks, and otherwise as values.
    @Param("true")
    public boolean onlyDictionaryEncodedPages;

    private List<ColumnData> columns;

    @Setup
    public void setup()
            throws IOException
    {
        // A server reads columns of many types, so the JIT cannot assume the types of the measured columns
        List<ColumnData> warmupColumns = new ArrayList<>();
        for (ColumnType warmupType : ColumnType.values()) {
            for (int warmupNullPercentage : new int[] {0, 2, 50}) {
                warmupColumns.add(createColumnData(warmupType, warmupNullPercentage, 1, 1000, 1, READ_BATCH_SIZE));
            }
            warmupColumns.add(createColumnData(warmupType, 50, 16, 1000, 1, READ_BATCH_SIZE));
        }
        for (int round = 0; round < 100; round++) {
            read(warmupColumns);
        }

        columns = new ArrayList<>();
        for (ColumnType columnType : ColumnType.values()) {
            if (columnTypes.equals("ALL") || columnTypes.equals(columnType.name())) {
                columns.add(createColumnData(columnType, nullPercentage, nullRunLength, dictionarySize, PAGE_COUNT, PAGE_VALUE_COUNT));
            }
        }
    }

    @Benchmark
    @OperationsPerInvocation(PAGE_COUNT * PAGE_VALUE_COUNT)
    public int read()
    {
        return read(columns);
    }

    private int read(List<ColumnData> columns)
    {
        List<ColumnReader> columnReaders = columns.stream()
                .map(this::createColumnReader)
                .collect(toImmutableList());
        int rowCount = columns.getFirst().rowCount();
        int valuesRead = 0;
        for (int row = 0; row < rowCount; row += READ_BATCH_SIZE) {
            int batchSize = min(READ_BATCH_SIZE, rowCount - row);
            for (ColumnReader columnReader : columnReaders) {
                columnReader.prepareNextRead(batchSize);
                valuesRead += columnReader.readPrimitive().getBlock().getPositionCount();
            }
        }
        return valuesRead;
    }

    private ColumnReader createColumnReader(ColumnData columnData)
    {
        ColumnReader columnReader = columnReaderFactory.create(columnData.field(), newSimpleAggregatedMemoryContext());
        PageReader pageReader = new PageReader(
                new ParquetDataSourceId("test"),
                UNCOMPRESSED,
                columnData.pages().iterator(),
                onlyDictionaryEncodedPages,
                false,
                Optional.empty(),
                -1,
                -1);
        columnReader.setPageReader(pageReader, Optional.empty());
        return columnReader;
    }

    private static ColumnData createColumnData(ColumnType columnType, int nullPercentage, int nullRunLength, int dictionarySize, int pageCount, int pageValueCount)
            throws IOException
    {
        Random random = new Random(98_234);
        DictionaryValuesWriter valuesWriter = (DictionaryValuesWriter) getValuesWriter(RLE_DICTIONARY, columnType.typeName, columnType.typeLength);
        // The width of an id depends on the size of the dictionary, so every value must be in the dictionary before the first page
        for (int value = 0; value < dictionarySize; value++) {
            columnType.write(valuesWriter, value);
        }
        valuesWriter.getBytes();
        valuesWriter.reset();

        List<DataPage> dataPages = new ArrayList<>();
        for (int page = 0; page < pageCount; page++) {
            ValuesWriter definitionLevelWriter = new RunLengthBitPackingHybridValuesWriter(1, pageValueCount, pageValueCount, HeapByteBufferAllocator.getInstance());
            boolean isNull = false;
            for (int position = 0; position < pageValueCount; position++) {
                if (position % nullRunLength == 0) {
                    isNull = random.nextInt(100) < nullPercentage;
                }
                definitionLevelWriter.writeInteger(isNull ? 0 : 1);
                if (!isNull) {
                    columnType.write(valuesWriter, random.nextInt(dictionarySize));
                }
            }
            Slice data = Slices.wrappedBuffer(BytesInput.concat(definitionLevelWriter.getBytes(), valuesWriter.getBytes()).toByteArray());
            valuesWriter.reset();
            dataPages.add(new DataPageV1(data, pageValueCount, data.length(), OptionalLong.empty(), RLE, RLE, RLE_DICTIONARY, page));
        }
        List<Page> pages = ImmutableList.<Page>builder().add(getDictionaryPage(valuesWriter)).addAll(dataPages).build();
        return new ColumnData(columnType.createField(), pages, pageCount * pageValueCount);
    }

    private record ColumnData(PrimitiveField field, List<Page> pages, int rowCount) {}

    public enum ColumnType
    {
        INTEGER(IntegerType.INTEGER, INT32, OptionalInt.empty(), null),
        BIGINT(BigintType.BIGINT, INT64, OptionalInt.empty(), null),
        SHORT_DECIMAL(createDecimalType(7, 2), INT32, OptionalInt.empty(), decimalType(2, 7)),
        LONG_DECIMAL(createDecimalType(30, 2), FIXED_LEN_BYTE_ARRAY, OptionalInt.of(13), decimalType(2, 30)),
        VARCHAR(VarcharType.VARCHAR, BINARY, OptionalInt.empty(), stringType());

        private final Type type;
        private final PrimitiveTypeName typeName;
        private final OptionalInt typeLength;
        @Nullable
        private final LogicalTypeAnnotation logicalType;

        ColumnType(Type type, PrimitiveTypeName typeName, OptionalInt typeLength, @Nullable LogicalTypeAnnotation logicalType)
        {
            this.type = type;
            this.typeName = typeName;
            this.typeLength = typeLength;
            this.logicalType = logicalType;
        }

        private PrimitiveField createField()
        {
            PrimitiveType primitiveType = Types.optional(typeName)
                    .length(typeLength.orElse(0))
                    .as(logicalType)
                    .named("name");
            return new PrimitiveField(type, false, new ColumnDescriptor(new String[] {"test"}, primitiveType, 0, 1), 0);
        }

        private void write(ValuesWriter writer, int value)
        {
            switch (this) {
                case INTEGER, SHORT_DECIMAL -> writer.writeInteger(value);
                case BIGINT -> writer.writeLong(value);
                case LONG_DECIMAL -> writer.writeBytes(Binary.fromConstantByteArray(paddingBigInteger(BigInteger.valueOf(value), typeLength.orElseThrow())));
                case VARCHAR -> writer.writeBytes(Binary.fromString("value " + value));
            }
        }
    }

    static void main()
            throws Exception
    {
        benchmark(BenchmarkNullableDictionaryColumnReader.class)
                .withOptions(optionsBuilder -> optionsBuilder.jvmArgsAppend("-Xmx4g", "-Xms4g", "--add-modules=jdk.incubator.vector"))
                .run();
    }
}
