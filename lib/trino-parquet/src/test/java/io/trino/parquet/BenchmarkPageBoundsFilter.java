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
package io.trino.parquet;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.WorkProcessor;
import io.trino.operator.project.PageProcessor;
import io.trino.operator.project.PageProcessorMetrics;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.parquet.reader.MetadataReader;
import io.trino.parquet.reader.ParquetReader;
import io.trino.parquet.reader.TestingParquetDataSource;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.tpch.LineItem;
import io.trino.tpch.LineItemGenerator;
import jakarta.annotation.Nullable;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.RunnerException;

import java.io.IOException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.ObjLongConsumer;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.parquet.ParquetTestUtils.createParquetReader;
import static io.trino.parquet.ParquetTestUtils.writeParquetFile;
import static io.trino.spi.function.OperatorType.LESS_THAN;
import static io.trino.spi.function.OperatorType.LESS_THAN_OR_EQUAL;
import static io.trino.spi.function.OperatorType.MULTIPLY;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.sql.ir.IrExpressions.call;
import static java.util.Objects.requireNonNull;

/**
 * Reads the columns of TPC-H query 6 from a Parquet file through the filter and projection of a scan, where
 * {@code pageBounds} controls whether the filter sees the bounds the reader declares, see
 * {@link SourcePage#getValueBounds(int)}.
 * <p>
 * With {@code readerPushdown} the ship date predicate is given to the reader in both cases, so row groups that
 * statistics rule out are never read. What the bounds add then is that row groups lying inside the predicate skip
 * the ship date filter and, with it, the decoding of the ship date column. Without {@code readerPushdown} the reader
 * knows no predicate, as with a dynamic filter that arrives after the reader was opened, and the bounds also drop
 * the row groups lying outside the predicate before any column is read.
 */
@State(Scope.Thread)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@BenchmarkMode(Mode.AverageTime)
@Fork(1)
@Warmup(iterations = 10, time = 1)
@Measurement(iterations = 10, time = 1)
public class BenchmarkPageBoundsFilter
{
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();

    private static final int SHIP_DATE_CHANNEL = 2;
    private static final List<String> COLUMN_NAMES = ImmutableList.of("extended_price", "discount", "ship_date", "quantity");
    private static final List<Type> COLUMN_TYPES = ImmutableList.of(DOUBLE, DOUBLE, DATE, DOUBLE);

    private static final Reference EXTENDED_PRICE = new Reference(DOUBLE, "extended_price");
    private static final Reference DISCOUNT = new Reference(DOUBLE, "discount");
    private static final Reference SHIP_DATE = new Reference(DATE, "ship_date");
    private static final Reference QUANTITY = new Reference(DOUBLE, "quantity");

    private static final Map<Symbol, Integer> LAYOUT = ImmutableMap.of(
            Symbol.from(EXTENDED_PRICE), 0,
            Symbol.from(DISCOUNT), 1,
            Symbol.from(SHIP_DATE), SHIP_DATE_CHANNEL,
            Symbol.from(QUANTITY), 3);

    static final long MIN_SHIP_DATE = LocalDate.parse("1994-01-01").toEpochDay();
    static final long MAX_SHIP_DATE = LocalDate.parse("1995-01-01").toEpochDay();

    private static final TupleDomain<String> SHIP_DATE_PREDICATE = TupleDomain.withColumnDomains(ImmutableMap.of(
            "ship_date", Domain.create(ValueSet.ofRanges(Range.range(DATE, MIN_SHIP_DATE, true, MAX_SHIP_DATE, false)), false)));

    @Param("1")
    public double scaleFactor;

    @Param
    public RowOrder rowOrder;

    @Param
    public Query query;

    @Param({"10000", "100000", "1000000"})
    public int rowGroupRows;

    @Param({"true", "false"})
    public boolean readerPushdown;

    @Param({"false", "true"})
    public boolean pageBounds;

    private ParquetMetadata parquetMetadata;
    private ParquetDataSource dataSource;
    private PageProcessor processor;

    public enum RowOrder
    {
        /**
         * The order of the generator, in which every row group spans all ship dates
         */
        GENERATED,
        SHIP_DATE,
    }

    public enum Query
    {
        // select extended_price where ship_date >= date '1994-01-01' and ship_date < date '1995-01-01'
        SHIP_DATE_RANGE {
            @Override
            List<Expression> filterTerms()
            {
                return ImmutableList.of(
                        call(FUNCTION_RESOLUTION.resolveOperator(LESS_THAN_OR_EQUAL, ImmutableList.of(DATE, DATE)), new Constant(DATE, MIN_SHIP_DATE), SHIP_DATE),
                        call(FUNCTION_RESOLUTION.resolveOperator(LESS_THAN, ImmutableList.of(DATE, DATE)), SHIP_DATE, new Constant(DATE, MAX_SHIP_DATE)));
            }

            @Override
            Expression projection()
            {
                return EXTENDED_PRICE;
            }
        },
        // select extended_price * discount where ship_date >= date '1994-01-01' and ship_date < date '1995-01-01'
        // and discount >= 0.05 and discount <= 0.07 and quantity < 24
        Q6 {
            @Override
            List<Expression> filterTerms()
            {
                return ImmutableList.<Expression>builder()
                        .addAll(SHIP_DATE_RANGE.filterTerms())
                        .add(call(FUNCTION_RESOLUTION.resolveOperator(LESS_THAN_OR_EQUAL, ImmutableList.of(DOUBLE, DOUBLE)), new Constant(DOUBLE, 0.05), DISCOUNT))
                        .add(call(FUNCTION_RESOLUTION.resolveOperator(LESS_THAN_OR_EQUAL, ImmutableList.of(DOUBLE, DOUBLE)), DISCOUNT, new Constant(DOUBLE, 0.07)))
                        .add(call(FUNCTION_RESOLUTION.resolveOperator(LESS_THAN, ImmutableList.of(DOUBLE, DOUBLE)), QUANTITY, new Constant(DOUBLE, 24.0)))
                        .build();
            }

            @Override
            Expression projection()
            {
                return call(FUNCTION_RESOLUTION.resolveOperator(MULTIPLY, ImmutableList.of(DOUBLE, DOUBLE)), EXTENDED_PRICE, DISCOUNT);
            }
        },
        /**/;

        abstract List<Expression> filterTerms();

        abstract Expression projection();
    }

    static final class ScanCounters
    {
        long shipDateLoads;
    }

    @Setup
    public void setup()
            throws IOException
    {
        compileProcessor();
        dataSource = new TestingParquetDataSource(
                writeParquetFile(
                        ParquetWriterOptions.builder()
                                .setMaxRowGroupRowCount(rowGroupRows)
                                .build(),
                        COLUMN_TYPES,
                        COLUMN_NAMES,
                        createPages()),
                ParquetReaderOptions.defaultOptions());
        parquetMetadata = MetadataReader.readFooter(dataSource, Optional.empty());
    }

    void compileProcessor()
    {
        processor = FUNCTION_RESOLUTION.getExpressionCompiler().compilePageProcessor(
                        TEST_SESSION,
                        Optional.of(new Logical(Logical.Operator.AND, query.filterTerms())),
                        ImmutableList.of(query.projection()),
                        LAYOUT)
                .get();
    }

    @Benchmark
    public long scan()
            throws IOException
    {
        return scan(null);
    }

    long scan(@Nullable ScanCounters counters)
            throws IOException
    {
        LocalMemoryContext context = newSimpleAggregatedMemoryContext().newLocalMemoryContext(PageProcessor.class.getSimpleName());
        PageProcessorMetrics metrics = new PageProcessorMetrics();
        long outputRows = 0;
        try (ParquetReader reader = createParquetReader(
                dataSource,
                parquetMetadata,
                ParquetReaderOptions.defaultOptions(),
                newSimpleAggregatedMemoryContext(),
                COLUMN_TYPES,
                COLUMN_NAMES,
                readerPushdown ? SHIP_DATE_PREDICATE : TupleDomain.all())) {
            for (SourcePage page = reader.nextPage(); page != null; page = reader.nextPage()) {
                WorkProcessor<Page> workProcessor = processor.createWorkProcessor(
                        null,
                        context,
                        metrics,
                        new BoundsControlSourcePage(page, pageBounds, counters));
                while (workProcessor.process() && !workProcessor.isFinished()) {
                    outputRows += workProcessor.getResult().getPositionCount();
                }
            }
        }
        return outputRows;
    }

    private List<Page> createPages()
    {
        Iterable<LineItem> lineItems;
        if (rowOrder == RowOrder.SHIP_DATE) {
            List<LineItem> sorted = new ArrayList<>();
            new LineItemGenerator(scaleFactor, 1, 1).forEach(sorted::add);
            sorted.sort(Comparator.comparingInt(LineItem::shipDate));
            lineItems = sorted;
        }
        else {
            lineItems = new LineItemGenerator(scaleFactor, 1, 1);
        }

        PageBuilder pageBuilder = new PageBuilder(COLUMN_TYPES);
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        for (LineItem lineItem : lineItems) {
            pageBuilder.declarePosition();
            DOUBLE.writeDouble(pageBuilder.getBlockBuilder(0), lineItem.extendedPrice());
            DOUBLE.writeDouble(pageBuilder.getBlockBuilder(1), lineItem.discount());
            DATE.writeLong(pageBuilder.getBlockBuilder(SHIP_DATE_CHANNEL), lineItem.shipDate());
            DOUBLE.writeDouble(pageBuilder.getBlockBuilder(3), lineItem.quantity());
            if (pageBuilder.isFull()) {
                pages.add(pageBuilder.build());
                pageBuilder.reset();
            }
        }
        if (!pageBuilder.isEmpty()) {
            pages.add(pageBuilder.build());
        }
        return pages.build();
    }

    /**
     * Passes everything through to the page of the reader, except that it can withhold the bounds. Both sides of
     * the comparison go through it, so the indirection costs them the same.
     */
    private static final class BoundsControlSourcePage
            implements SourcePage
    {
        private final SourcePage delegate;
        private final boolean exposeBounds;
        @Nullable
        private final ScanCounters counters;

        public BoundsControlSourcePage(SourcePage delegate, boolean exposeBounds, @Nullable ScanCounters counters)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
            this.exposeBounds = exposeBounds;
            this.counters = counters;
        }

        @Override
        public Optional<Domain> getValueBounds(int channel)
        {
            if (!exposeBounds) {
                return Optional.empty();
            }
            return delegate.getValueBounds(channel);
        }

        @Override
        public int getPositionCount()
        {
            return delegate.getPositionCount();
        }

        @Override
        public long getSizeInBytes()
        {
            return delegate.getSizeInBytes();
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            return delegate.getRetainedSizeInBytes();
        }

        @Override
        public void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
        {
            delegate.retainedBytesForEachPart(consumer);
        }

        @Override
        public int getChannelCount()
        {
            return delegate.getChannelCount();
        }

        @Override
        public Block getBlock(int channel)
        {
            if (counters != null && channel == SHIP_DATE_CHANNEL) {
                counters.shipDateLoads++;
            }
            return delegate.getBlock(channel);
        }

        @Override
        public Page getPage()
        {
            if (counters != null) {
                counters.shipDateLoads++;
            }
            return delegate.getPage();
        }

        @Override
        public boolean trySelectPositions(int[] positions, int offset, int size)
        {
            return delegate.trySelectPositions(positions, offset, size);
        }

        @Override
        public Page getColumns(int[] channels)
        {
            if (counters != null) {
                for (int channel : channels) {
                    if (channel == SHIP_DATE_CHANNEL) {
                        counters.shipDateLoads++;
                    }
                }
            }
            return delegate.getColumns(channels);
        }

        @Override
        public void selectPositions(int[] positions, int offset, int size)
        {
            delegate.selectPositions(positions, offset, size);
        }
    }

    static void main()
            throws RunnerException
    {
        benchmark(BenchmarkPageBoundsFilter.class)
                .withOptions(optionsBuilder -> optionsBuilder.jvmArgsAppend("-Xmx6g", "-Xms6g", "--add-modules=jdk.incubator.vector"))
                .run();
    }
}
