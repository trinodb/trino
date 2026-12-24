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
import io.trino.operator.FlatSortCodecCompiler.CompiledSort;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;
import org.openjdk.jmh.runner.RunnerException;

import java.util.Iterator;
import java.util.List;
import java.util.Random;
import java.util.function.IntFunction;
import java.util.function.Predicate;

import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.PagesIndex.TestingFactory.TYPE_OPERATORS;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static java.lang.Math.max;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.openjdk.jmh.annotations.Mode.AverageTime;

/**
 * {@link PagesIndex} sorting against {@link FlatSortBuffer}. Each has {@code ingest} (add every page),
 * {@code ingestSort} (plus sort) and {@code full} (plus consume every output page); the sort and output phases are
 * the differences. Scores are microseconds per operation; multiply by {@code 1000 / rows} for nanoseconds per row.
 * <p>
 * Heap: the largest case, WIDE30 at 4M rows, holds about 2.2 GB of input pages in the benchmark state plus about
 * 2 GB of rows and sort entries during {@code flatSortFull}, plus the output page in flight, so the forks run with a
 * fixed 16 GB heap.
 */
@SuppressWarnings("MethodMayBeStatic")
@State(Scope.Benchmark)
@OutputTimeUnit(MICROSECONDS)
@BenchmarkMode(AverageTime)
@Fork(value = 3, jvmArgsAppend = {"-Xms16g", "-Xmx16g"})
@Warmup(iterations = 5, time = 1, timeUnit = SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = SECONDS)
public class BenchmarkFlatSortBuffer
{
    private static final FlatSortCodecCompiler COMPILER = new FlatSortCodecCompiler(TYPE_OPERATORS);
    private static final int PAGE_ROWS = 4096;
    // the expected positions ORDER BY presizes its pages index for
    private static final int EXPECTED_POSITIONS = 10_000;
    private static final long SEED = 0x5EED_F1A7L;
    private static final byte[] ALPHABET = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_".getBytes(US_ASCII);
    private static final byte[] URL_PREFIX = "https://www.example.com/".getBytes(US_ASCII);
    private static final byte[] PATH_PREFIX = "s3://example-warehouse/sales/orders/region=north-america/year=2026/month=12/day=21/hour=05/part-000-".getBytes(US_ASCII);

    public enum Shape
    {
        // one BIGINT key, no payload
        BIGINT1,
        // (BIGINT, BIGINT) keys, the first with rows / 8 distinct values so the second decides most ties
        BIGINT2,
        // the sort under a window PARTITION BY p ORDER BY ts: (BIGINT with 16 values, BIGINT) keys, BIGINT, DOUBLE,
        // VARCHAR payload
        WINDOW,
        // random 4-16 byte VARCHAR key, BIGINT payload
        VARCHAR_SHORT,
        // URL-like VARCHAR key with a 24 byte common prefix, BIGINT payload
        VARCHAR_PREFIX,
        // path-like VARCHAR key with a 100 byte common prefix, BIGINT payload
        VARCHAR_LONG_PREFIX,
        // 12 TPC-H lineitem-like columns, ORDER BY shipdate, orderkey DESC
        LINEITEM,
        // 30 columns of BIGINT, DOUBLE, VARCHAR, ARRAY(BIGINT) and ROW(BIGINT, VARCHAR), ORDER BY one BIGINT
        WIDE30,
        // WIDE30's key and its other BIGINT and DOUBLE columns (18 columns)
        WIDE30_FIXED,
        // WIDE30's key and its 6 VARCHAR columns
        WIDE30_VARCHAR,
        // WIDE30's key and its 3 ARRAY(BIGINT) and 3 ROW(BIGINT, VARCHAR) columns
        WIDE30_COMPLEX,
        // BIGINT key, VARCHAR payload as a dictionary of 64 distinct 40-80 byte strings, BIGINT payload
        DICT_VARCHAR,
        // LINEITEM with about 10% nulls in every column, the sort keys included
        NULLS,
        // BIGINT key, 3 ROW(BIGINT, DOUBLE); about 5% null rows and 5% null fields
        ROW_FIXED,
        // ROW_FIXED's data with each row's fields as plain columns (null when the row is null)
        ROW_FIXED_FIELDS,
        // BIGINT key, 3 ROW(BIGINT, VARCHAR) with 16-32 byte strings; about 5% null rows and 5% null fields
        ROW_VARCHAR,
        // ROW_VARCHAR's data with each row's fields as plain columns (null when the row is null)
        ROW_VARCHAR_FIELDS,
        // BIGINT key, 3 ARRAY(BIGINT) of 0-4 elements; about 5% null arrays and 5% null elements
        ARRAY_BIGINT,
        // BIGINT key, 3 ARRAY(VARCHAR) of 0-4 8-16 byte strings; about 5% null arrays and 5% null elements
        ARRAY_VARCHAR,
        // BIGINT key, 3 MAP(BIGINT, BIGINT) of 0-4 entries
        MAP_BIGINT,
        // BIGINT key, 3 MAP(VARCHAR, BIGINT) of 0-4 entries with 8-16 byte keys; about 5% null maps and 5% null values
        MAP_VARCHAR,
        // BIGINT key, 3 ARRAY(ROW(BIGINT, VARCHAR)) of 0-4 elements with 8-16 byte strings; about 5% null arrays, 5% null
        // elements and 5% null fields
        ARRAY_ROW,
        // BIGINT key, ARRAY(INTEGER), ARRAY(BOOLEAN) and ARRAY(DECIMAL(38, 2)) of 0-4 elements; about 5% null arrays and
        // 5% null elements
        ARRAY_MIXED,
        // DICT_VARCHAR with new strings in every page
        DICT_VARCHAR_PER_PAGE,
        // BIGINT key, run-length encoded VARCHAR payload of one 40-80 byte string, BIGINT payload
        CONSTANT_VARCHAR,
        // DICT_VARCHAR_PER_PAGE near the fewest rows per value and the shortest strings that are stored once: four rows
        // per value, and strings of 4-8 bytes
        DICT_VARCHAR_SMALL_VALUES,
    }

    private record SortData(List<Type> types, List<Integer> sortChannels, List<SortOrder> sortOrders, List<Page> pages) {}

    @State(Scope.Benchmark)
    public static class Data
    {
        @Param
        protected Shape shape = Shape.BIGINT1;
        @Param({"4096", "100000", "1000000", "4000000"})
        protected int rows = 4096;

        private SortData sortData;
        private PagesIndex.Factory pagesIndexFactory;
        private CompiledSort compiledSort;

        @Setup
        public void setup()
        {
            sortData = createData(shape, rows);
            pagesIndexFactory = new PagesIndex.TestingFactory(false);
            compiledSort = COMPILER.compile(sortData.types(), sortData.sortChannels(), sortData.sortOrders()).orElseThrow();
        }
    }

    @Benchmark
    public Object pagesIndexIngest(Data data)
    {
        return ingestPagesIndex(data);
    }

    @Benchmark
    public Object pagesIndexIngestSort(Data data)
    {
        PagesIndex pagesIndex = ingestPagesIndex(data);
        sortPagesIndex(data, pagesIndex);
        return pagesIndex;
    }

    @Benchmark
    public void pagesIndexFull(Data data, Blackhole blackhole)
    {
        PagesIndex pagesIndex = ingestPagesIndex(data);
        sortPagesIndex(data, pagesIndex);
        consume(pagesIndex.getSortedPages(), blackhole);
    }

    @Benchmark
    public Object flatSortIngest(Data data)
    {
        return ingestFlatSort(data);
    }

    @Benchmark
    public Object flatSortIngestSort(Data data)
    {
        FlatSortBuffer buffer = ingestFlatSort(data);
        buffer.sort(newSimpleAggregatedMemoryContext().newLocalMemoryContext("benchmark"));
        return buffer;
    }

    @Benchmark
    public void flatSortFull(Data data, Blackhole blackhole)
    {
        FlatSortBuffer buffer = ingestFlatSort(data);
        buffer.sort(newSimpleAggregatedMemoryContext().newLocalMemoryContext("benchmark"));
        consume(buffer.sortedPages(), blackhole);
    }

    private static PagesIndex ingestPagesIndex(Data data)
    {
        PagesIndex pagesIndex = data.pagesIndexFactory.newPagesIndex(data.sortData.types(), EXPECTED_POSITIONS);
        for (Page page : data.sortData.pages()) {
            pagesIndex.addPage(page);
        }
        return pagesIndex;
    }

    private static void sortPagesIndex(Data data, PagesIndex pagesIndex)
    {
        pagesIndex.sort(data.sortData.sortChannels(), data.sortData.sortOrders(), newSimpleAggregatedMemoryContext().newLocalMemoryContext("benchmark"));
    }

    private static FlatSortBuffer ingestFlatSort(Data data)
    {
        FlatSortBuffer buffer = new FlatSortBuffer(data.compiledSort);
        for (Page page : data.sortData.pages()) {
            buffer.addPage(page);
        }
        return buffer;
    }

    private static void consume(Iterator<Page> pages, Blackhole blackhole)
    {
        while (pages.hasNext()) {
            blackhole.consume(pages.next());
        }
    }

    private static SortData createData(Shape shape, int rows)
    {
        Random random = new Random(SEED + shape.ordinal());
        return switch (shape) {
            case BIGINT1 -> {
                PagesBuilder pages = new PagesBuilder(ImmutableList.of(BIGINT));
                for (int row = 0; row < rows; row++) {
                    BIGINT.writeLong(pages.column(0), random.nextLong());
                    pages.endRow();
                }
                yield pages.build(ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST));
            }
            case BIGINT2 -> {
                long[] leading = new long[max(1, rows / 8)];
                for (int i = 0; i < leading.length; i++) {
                    leading[i] = random.nextLong();
                }
                PagesBuilder pages = new PagesBuilder(ImmutableList.of(BIGINT, BIGINT));
                for (int row = 0; row < rows; row++) {
                    BIGINT.writeLong(pages.column(0), leading[random.nextInt(leading.length)]);
                    // bounded like a timestamp: only 6 of the 30 high bits that fit in segment 0 next to the first key
                    // vary, so many ties need the next segment
                    BIGINT.writeLong(pages.column(1), random.nextLong() & ((1L << 40) - 1));
                    pages.endRow();
                }
                yield pages.build(ImmutableList.of(0, 1), ImmutableList.of(ASC_NULLS_LAST, ASC_NULLS_LAST));
            }
            case WINDOW -> {
                PagesBuilder pages = new PagesBuilder(ImmutableList.of(BIGINT, BIGINT, BIGINT, DOUBLE, VARCHAR));
                for (int row = 0; row < rows; row++) {
                    BIGINT.writeLong(pages.column(0), random.nextInt(16));
                    // about a year of microsecond timestamps
                    BIGINT.writeLong(pages.column(1), 1_700_000_000_000_000L + (random.nextLong() & ((1L << 45) - 1)));
                    BIGINT.writeLong(pages.column(2), random.nextLong());
                    DOUBLE.writeDouble(pages.column(3), random.nextDouble() * 1000);
                    writeRandomString(pages.column(4), random, 8, 16);
                    pages.endRow();
                }
                yield pages.build(ImmutableList.of(0, 1), ImmutableList.of(ASC_NULLS_LAST, ASC_NULLS_LAST));
            }
            case VARCHAR_SHORT -> {
                PagesBuilder pages = new PagesBuilder(ImmutableList.of(VARCHAR, BIGINT));
                for (int row = 0; row < rows; row++) {
                    writeRandomString(pages.column(0), random, 4, 16);
                    BIGINT.writeLong(pages.column(1), random.nextLong());
                    pages.endRow();
                }
                yield pages.build(ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST));
            }
            case VARCHAR_PREFIX -> createPrefixed(random, rows, URL_PREFIX);
            case VARCHAR_LONG_PREFIX -> createPrefixed(random, rows, PATH_PREFIX);
            case LINEITEM -> createLineitem(random, rows);
            case WIDE30 -> createWide(random, rows, _ -> true);
            case WIDE30_FIXED -> createWide(random, rows, type -> type == BIGINT || type == DOUBLE);
            case WIDE30_VARCHAR -> createWide(random, rows, type -> type == VARCHAR);
            case WIDE30_COMPLEX -> createWide(random, rows, type -> type instanceof ArrayType || type instanceof RowType);
            case DICT_VARCHAR -> {
                Block dictionary = createRandomStrings(random, 64, 40, 80);
                yield createVarcharPayload(random, rows, count -> randomDictionaryBlock(random, dictionary, count));
            }
            case NULLS -> withNulls(random, createLineitem(random, rows));
            case ROW_FIXED -> createRows(random, rows, DOUBLE, false);
            // a _FIELDS shape draws from its ROW shape's seed, so both hold the same values
            case ROW_FIXED_FIELDS -> createRows(new Random(SEED + Shape.ROW_FIXED.ordinal()), rows, DOUBLE, true);
            case ROW_VARCHAR -> createRows(random, rows, VARCHAR, false);
            case ROW_VARCHAR_FIELDS -> createRows(new Random(SEED + Shape.ROW_VARCHAR.ordinal()), rows, VARCHAR, true);
            case ARRAY_BIGINT -> createArrays(random, rows, BIGINT);
            case ARRAY_VARCHAR -> createArrays(random, rows, VARCHAR);
            case MAP_BIGINT -> createMaps(random, rows);
            case MAP_VARCHAR -> createVarcharMaps(random, rows);
            case ARRAY_ROW -> createRowArrays(random, rows);
            case ARRAY_MIXED -> createMixedArrays(random, rows);
            case DICT_VARCHAR_PER_PAGE -> createVarcharPayload(random, rows, count -> randomDictionaryBlock(random, createRandomStrings(random, 64, 40, 80), count));
            case CONSTANT_VARCHAR -> {
                Block constant = createRandomStrings(random, 1, 40, 80);
                yield createVarcharPayload(random, rows, count -> RunLengthEncodedBlock.create(constant, count));
            }
            case DICT_VARCHAR_SMALL_VALUES -> createVarcharPayload(random, rows, count -> randomDictionaryBlock(random, createRandomStrings(random, max(1, count / 4), 4, 8), count));
        };
    }

    /**
     * A VARCHAR key of {@code prefix} and 8-24 random bytes, and a BIGINT payload.
     */
    private static SortData createPrefixed(Random random, int rows, byte[] prefix)
    {
        PagesBuilder pages = new PagesBuilder(ImmutableList.of(VARCHAR, BIGINT));
        byte[] value = new byte[prefix.length + 24];
        System.arraycopy(prefix, 0, value, 0, prefix.length);
        for (int row = 0; row < rows; row++) {
            int length = prefix.length + 8 + random.nextInt(17);
            for (int i = prefix.length; i < length; i++) {
                value[i] = ALPHABET[random.nextInt(ALPHABET.length)];
            }
            ((VariableWidthBlockBuilder) pages.column(0)).writeEntry(value, 0, length);
            BIGINT.writeLong(pages.column(1), random.nextLong());
            pages.endRow();
        }
        return pages.build(ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST));
    }

    private static Block createRandomStrings(Random random, int count, int minLength, int maxLength)
    {
        BlockBuilder builder = VARCHAR.createBlockBuilder(null, count);
        for (int i = 0; i < count; i++) {
            writeRandomString(builder, random, minLength, maxLength);
        }
        return builder.build();
    }

    private static Block randomDictionaryBlock(Random random, Block dictionary, int positionCount)
    {
        int[] ids = new int[positionCount];
        for (int i = 0; i < ids.length; i++) {
            ids[i] = random.nextInt(dictionary.getPositionCount());
        }
        return DictionaryBlock.create(positionCount, dictionary, ids);
    }

    /**
     * A BIGINT key, a VARCHAR payload with a block per page from {@code strings}, given the number of rows, and a BIGINT
     * payload.
     */
    private static SortData createVarcharPayload(Random random, int rows, IntFunction<Block> strings)
    {
        PagesBuilder pages = new PagesBuilder(ImmutableList.of(BIGINT, BIGINT));
        for (int row = 0; row < rows; row++) {
            BIGINT.writeLong(pages.column(0), random.nextLong());
            BIGINT.writeLong(pages.column(1), random.nextLong());
            pages.endRow();
        }
        ImmutableList.Builder<Page> stringPages = ImmutableList.builder();
        for (Page page : pages.build(ImmutableList.of(), ImmutableList.of()).pages()) {
            stringPages.add(new Page(page.getPositionCount(), page.getBlock(0), strings.apply(page.getPositionCount()), page.getBlock(1)));
        }
        return new SortData(ImmutableList.of(BIGINT, VARCHAR, BIGINT), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST), stringPages.build());
    }

    /**
     * The data with about 10% of the values in every column replaced by null.
     */
    private static SortData withNulls(Random random, SortData data)
    {
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        for (Page page : data.pages()) {
            Block[] blocks = new Block[page.getChannelCount()];
            for (int channel = 0; channel < blocks.length; channel++) {
                Block block = page.getBlock(channel);
                BlockBuilder builder = data.types().get(channel).createBlockBuilder(null, block.getPositionCount());
                for (int position = 0; position < block.getPositionCount(); position++) {
                    if (random.nextInt(10) == 0) {
                        builder.appendNull();
                    }
                    else {
                        builder.append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(position));
                    }
                }
                blocks[channel] = builder.build();
            }
            pages.add(new Page(page.getPositionCount(), blocks));
        }
        return new SortData(data.types(), data.sortChannels(), data.sortOrders(), pages.build());
    }

    private static SortData createLineitem(Random random, int rows)
    {
        Type flagType = createVarcharType(1);
        PagesBuilder pages = new PagesBuilder(ImmutableList.of(BIGINT, BIGINT, BIGINT, INTEGER, DOUBLE, DOUBLE, DOUBLE, DOUBLE, flagType, flagType, DATE, VARCHAR));
        byte[] returnFlags = "ANR".getBytes(US_ASCII);
        byte[] lineStatuses = "OF".getBytes(US_ASCII);
        long orderKey = 0;
        int linesLeft = 0;
        int lineNumber = 0;
        int orderDate = 0;
        for (int row = 0; row < rows; row++) {
            if (linesLeft == 0) {
                orderKey += 1 + random.nextInt(4);
                linesLeft = 1 + random.nextInt(7);
                lineNumber = 0;
                // 1992-01-01 through 1998-08-02 as days since the epoch
                orderDate = 8035 + random.nextInt(2406);
            }
            linesLeft--;
            lineNumber++;
            double quantity = 1 + random.nextInt(50);
            BIGINT.writeLong(pages.column(0), orderKey);
            BIGINT.writeLong(pages.column(1), 1 + random.nextInt(2_000_000));
            BIGINT.writeLong(pages.column(2), 1 + random.nextInt(100_000));
            INTEGER.writeLong(pages.column(3), lineNumber);
            DOUBLE.writeDouble(pages.column(4), quantity);
            DOUBLE.writeDouble(pages.column(5), quantity * (900 + random.nextInt(110_000) / 100.0));
            DOUBLE.writeDouble(pages.column(6), random.nextInt(11) / 100.0);
            DOUBLE.writeDouble(pages.column(7), random.nextInt(9) / 100.0);
            ((VariableWidthBlockBuilder) pages.column(8)).writeEntry(returnFlags, random.nextInt(returnFlags.length), 1);
            ((VariableWidthBlockBuilder) pages.column(9)).writeEntry(lineStatuses, random.nextInt(lineStatuses.length), 1);
            DATE.writeLong(pages.column(10), orderDate + 1 + random.nextInt(121));
            writeRandomString(pages.column(11), random, 10, 43);
            pages.endRow();
        }
        return pages.build(ImmutableList.of(10, 0), ImmutableList.of(ASC_NULLS_LAST, DESC_NULLS_LAST));
    }

    /**
     * The WIDE30 columns of the selected types, always with the BIGINT key in channel 0; each kept column has the same
     * distribution of values as in WIDE30.
     */
    private static SortData createWide(Random random, int rows, Predicate<Type> selected)
    {
        ArrayType arrayType = new ArrayType(BIGINT);
        RowType rowType = RowType.anonymous(ImmutableList.of(BIGINT, VARCHAR));
        // 9 BIGINT, 9 DOUBLE, 6 VARCHAR, 3 ARRAY(BIGINT), 3 ROW(BIGINT, VARCHAR)
        List<Type> group = ImmutableList.of(BIGINT, DOUBLE, VARCHAR, BIGINT, DOUBLE, arrayType, BIGINT, DOUBLE, VARCHAR, rowType);
        ImmutableList.Builder<Type> types = ImmutableList.builder();
        for (int wideChannel = 0; wideChannel < 30; wideChannel++) {
            Type type = group.get(wideChannel % group.size());
            if (wideChannel == 0 || selected.test(type)) {
                types.add(type);
            }
        }
        List<Type> columnTypes = types.build();
        PagesBuilder pages = new PagesBuilder(columnTypes);
        for (int row = 0; row < rows; row++) {
            for (int channel = 0; channel < columnTypes.size(); channel++) {
                BlockBuilder column = pages.column(channel);
                Type type = columnTypes.get(channel);
                if (type == BIGINT) {
                    BIGINT.writeLong(column, random.nextLong());
                }
                else if (type == DOUBLE) {
                    DOUBLE.writeDouble(column, random.nextDouble());
                }
                else if (type == VARCHAR) {
                    writeRandomString(column, random, 16, 32);
                }
                else if (type == arrayType) {
                    int length = random.nextInt(5);
                    ((ArrayBlockBuilder) column).buildEntry(elementBuilder -> {
                        for (int i = 0; i < length; i++) {
                            BIGINT.writeLong(elementBuilder, random.nextLong());
                        }
                    });
                }
                else {
                    ((RowBlockBuilder) column).buildEntry(fieldBuilders -> {
                        BIGINT.writeLong(fieldBuilders.get(0), random.nextLong());
                        writeRandomString(fieldBuilders.get(1), random, 4, 12);
                    });
                }
            }
            pages.endRow();
        }
        return pages.build(ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST));
    }

    /**
     * A BIGINT key and 3 ROW(BIGINT, {@code secondField}) columns, or with {@code asFields} the same values as 6 plain
     * columns. About 5% of the rows and 5% of the fields are null; a null row has null fields.
     */
    private static SortData createRows(Random random, int rows, Type secondField, boolean asFields)
    {
        RowType rowType = RowType.anonymous(ImmutableList.of(BIGINT, secondField));
        ImmutableList.Builder<Type> types = ImmutableList.<Type>builder().add(BIGINT);
        for (int column = 0; column < 3; column++) {
            if (asFields) {
                types.add(BIGINT, secondField);
            }
            else {
                types.add(rowType);
            }
        }
        PagesBuilder pages = new PagesBuilder(types.build());
        for (int row = 0; row < rows; row++) {
            BIGINT.writeLong(pages.column(0), random.nextLong());
            for (int column = 0; column < 3; column++) {
                boolean nullRow = random.nextInt(20) == 0;
                if (asFields) {
                    writeRowFields(random, nullRow, secondField, pages.column(1 + 2 * column), pages.column(2 + 2 * column));
                }
                else if (nullRow) {
                    pages.column(1 + column).appendNull();
                }
                else {
                    ((RowBlockBuilder) pages.column(1 + column)).buildEntry(fieldBuilders -> writeRowFields(random, false, secondField, fieldBuilders.get(0), fieldBuilders.get(1)));
                }
            }
            pages.endRow();
        }
        return pages.build(ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST));
    }

    private static void writeRowFields(Random random, boolean nullRow, Type secondField, BlockBuilder first, BlockBuilder second)
    {
        if (nullRow || random.nextInt(20) == 0) {
            first.appendNull();
        }
        else {
            BIGINT.writeLong(first, random.nextLong());
        }
        if (nullRow || random.nextInt(20) == 0) {
            second.appendNull();
        }
        else if (secondField == DOUBLE) {
            DOUBLE.writeDouble(second, random.nextDouble());
        }
        else {
            writeRandomString(second, random, 16, 32);
        }
    }

    /**
     * A BIGINT key and 3 ARRAY({@code elementType}) columns of 0-4 elements: random BIGINT values or 8-16 byte strings.
     * About 5% of the arrays and 5% of the elements are null.
     */
    private static SortData createArrays(Random random, int rows, Type elementType)
    {
        ArrayType arrayType = new ArrayType(elementType);
        PagesBuilder pages = new PagesBuilder(ImmutableList.of(BIGINT, arrayType, arrayType, arrayType));
        for (int row = 0; row < rows; row++) {
            BIGINT.writeLong(pages.column(0), random.nextLong());
            for (int column = 1; column <= 3; column++) {
                if (random.nextInt(20) == 0) {
                    pages.column(column).appendNull();
                    continue;
                }
                int length = random.nextInt(5);
                ((ArrayBlockBuilder) pages.column(column)).buildEntry(elementBuilder -> {
                    for (int i = 0; i < length; i++) {
                        if (random.nextInt(20) == 0) {
                            elementBuilder.appendNull();
                        }
                        else if (elementType == BIGINT) {
                            BIGINT.writeLong(elementBuilder, random.nextLong());
                        }
                        else {
                            writeRandomString(elementBuilder, random, 8, 16);
                        }
                    }
                });
            }
            pages.endRow();
        }
        return pages.build(ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST));
    }

    /**
     * A BIGINT key and 3 MAP(BIGINT, BIGINT) columns of 0-4 entries with random keys and values.
     */
    private static SortData createMaps(Random random, int rows)
    {
        MapType mapType = new MapType(BIGINT, BIGINT, TYPE_OPERATORS);
        PagesBuilder pages = new PagesBuilder(ImmutableList.of(BIGINT, mapType, mapType, mapType));
        for (int row = 0; row < rows; row++) {
            BIGINT.writeLong(pages.column(0), random.nextLong());
            for (int column = 1; column <= 3; column++) {
                int length = random.nextInt(5);
                ((MapBlockBuilder) pages.column(column)).buildEntry((keyBuilder, valueBuilder) -> {
                    for (int i = 0; i < length; i++) {
                        BIGINT.writeLong(keyBuilder, random.nextLong());
                        BIGINT.writeLong(valueBuilder, random.nextLong());
                    }
                });
            }
            pages.endRow();
        }
        return pages.build(ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST));
    }

    /**
     * A BIGINT key and 3 MAP(VARCHAR, BIGINT) columns of 0-4 entries with random 8-16 byte keys and random values.
     * About 5% of the maps and 5% of the values are null.
     */
    private static SortData createVarcharMaps(Random random, int rows)
    {
        MapType mapType = new MapType(VARCHAR, BIGINT, TYPE_OPERATORS);
        PagesBuilder pages = new PagesBuilder(ImmutableList.of(BIGINT, mapType, mapType, mapType));
        for (int row = 0; row < rows; row++) {
            BIGINT.writeLong(pages.column(0), random.nextLong());
            for (int column = 1; column <= 3; column++) {
                if (random.nextInt(20) == 0) {
                    pages.column(column).appendNull();
                    continue;
                }
                int length = random.nextInt(5);
                ((MapBlockBuilder) pages.column(column)).buildEntry((keyBuilder, valueBuilder) -> {
                    for (int i = 0; i < length; i++) {
                        // random 8-16 byte keys from a 64 letter alphabet practically never repeat within a map
                        writeRandomString(keyBuilder, random, 8, 16);
                        if (random.nextInt(20) == 0) {
                            valueBuilder.appendNull();
                        }
                        else {
                            BIGINT.writeLong(valueBuilder, random.nextLong());
                        }
                    }
                });
            }
            pages.endRow();
        }
        return pages.build(ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST));
    }

    /**
     * A BIGINT key and 3 ARRAY(ROW(BIGINT, VARCHAR)) columns of 0-4 elements with random values and 8-16 byte strings.
     * About 5% of the arrays, 5% of the elements and 5% of the fields are null.
     */
    private static SortData createRowArrays(Random random, int rows)
    {
        RowType rowType = RowType.anonymous(ImmutableList.of(BIGINT, VARCHAR));
        ArrayType arrayType = new ArrayType(rowType);
        PagesBuilder pages = new PagesBuilder(ImmutableList.of(BIGINT, arrayType, arrayType, arrayType));
        for (int row = 0; row < rows; row++) {
            BIGINT.writeLong(pages.column(0), random.nextLong());
            for (int column = 1; column <= 3; column++) {
                if (random.nextInt(20) == 0) {
                    pages.column(column).appendNull();
                    continue;
                }
                int length = random.nextInt(5);
                ((ArrayBlockBuilder) pages.column(column)).buildEntry(elementBuilder -> {
                    for (int i = 0; i < length; i++) {
                        if (random.nextInt(20) == 0) {
                            elementBuilder.appendNull();
                            continue;
                        }
                        ((RowBlockBuilder) elementBuilder).buildEntry(fieldBuilders -> {
                            if (random.nextInt(20) == 0) {
                                fieldBuilders.get(0).appendNull();
                            }
                            else {
                                BIGINT.writeLong(fieldBuilders.get(0), random.nextLong());
                            }
                            if (random.nextInt(20) == 0) {
                                fieldBuilders.get(1).appendNull();
                            }
                            else {
                                writeRandomString(fieldBuilders.get(1), random, 8, 16);
                            }
                        });
                    }
                });
            }
            pages.endRow();
        }
        return pages.build(ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST));
    }

    /**
     * A BIGINT key, ARRAY(INTEGER), ARRAY(BOOLEAN) and ARRAY(DECIMAL(38, 2)) columns of 0-4 elements with random
     * values. About 5% of the arrays and 5% of the elements are null.
     */
    private static SortData createMixedArrays(Random random, int rows)
    {
        DecimalType decimalType = createDecimalType(38, 2);
        List<Type> elementTypes = ImmutableList.of(INTEGER, BOOLEAN, decimalType);
        ImmutableList.Builder<Type> types = ImmutableList.<Type>builder().add(BIGINT);
        for (Type elementType : elementTypes) {
            types.add(new ArrayType(elementType));
        }
        PagesBuilder pages = new PagesBuilder(types.build());
        for (int row = 0; row < rows; row++) {
            BIGINT.writeLong(pages.column(0), random.nextLong());
            for (int column = 1; column <= 3; column++) {
                if (random.nextInt(20) == 0) {
                    pages.column(column).appendNull();
                    continue;
                }
                Type elementType = elementTypes.get(column - 1);
                int length = random.nextInt(5);
                ((ArrayBlockBuilder) pages.column(column)).buildEntry(elementBuilder -> {
                    for (int i = 0; i < length; i++) {
                        if (random.nextInt(20) == 0) {
                            elementBuilder.appendNull();
                        }
                        else if (elementType == INTEGER) {
                            INTEGER.writeLong(elementBuilder, random.nextInt());
                        }
                        else if (elementType == BOOLEAN) {
                            BOOLEAN.writeBoolean(elementBuilder, random.nextBoolean());
                        }
                        else {
                            decimalType.writeObject(elementBuilder, Int128.valueOf(random.nextLong() >> 8));
                        }
                    }
                });
            }
            pages.endRow();
        }
        return pages.build(ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST));
    }

    private static void writeRandomString(BlockBuilder blockBuilder, Random random, int minLength, int maxLength)
    {
        byte[] value = new byte[maxLength];
        int length = minLength + random.nextInt(maxLength - minLength + 1);
        for (int i = 0; i < length; i++) {
            value[i] = ALPHABET[random.nextInt(ALPHABET.length)];
        }
        ((VariableWidthBlockBuilder) blockBuilder).writeEntry(value, 0, length);
    }

    /**
     * Pages of {@link #PAGE_ROWS} rows (fewer at the end).
     */
    private static final class PagesBuilder
    {
        private final List<Type> types;
        private final PageBuilder pageBuilder;
        private final ImmutableList.Builder<Page> pages = ImmutableList.builder();

        private PagesBuilder(List<Type> types)
        {
            this.types = types;
            this.pageBuilder = new PageBuilder(PAGE_ROWS, types);
        }

        public BlockBuilder column(int channel)
        {
            return pageBuilder.getBlockBuilder(channel);
        }

        public void endRow()
        {
            pageBuilder.declarePosition();
            if (pageBuilder.getPositionCount() == PAGE_ROWS) {
                pages.add(pageBuilder.build());
                pageBuilder.reset();
            }
        }

        public SortData build(List<Integer> sortChannels, List<SortOrder> sortOrders)
        {
            if (!pageBuilder.isEmpty()) {
                pages.add(pageBuilder.build());
                pageBuilder.reset();
            }
            return new SortData(types, sortChannels, sortOrders, pages.build());
        }
    }

    @Test
    public void testBenchmark()
    {
        Blackhole blackhole = new Blackhole("Today's password is swordfish. I understand instantiating Blackholes directly is dangerous.");
        for (Shape shape : Shape.values()) {
            Data data = new Data();
            data.shape = shape;
            data.rows = 5000;
            data.setup();
            pagesIndexIngest(data);
            pagesIndexIngestSort(data);
            pagesIndexFull(data, blackhole);
            flatSortIngest(data);
            flatSortIngestSort(data);
            flatSortFull(data, blackhole);
        }
    }

    static void main()
            throws RunnerException
    {
        benchmark(BenchmarkFlatSortBuffer.class).run();
    }
}
