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
package io.trino.util;

import com.google.common.collect.ImmutableList;
import io.trino.operator.DriverYieldSignal;
import io.trino.operator.PageWithPositionComparator;
import io.trino.operator.WorkProcessor;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.type.VarcharType;
import io.trino.sql.gen.OrderingCompiler;
import org.junit.jupiter.api.Test;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.RunnerException;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.OptionalLong;
import java.util.Random;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static java.util.Collections.nCopies;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.openjdk.jmh.annotations.Mode.AverageTime;
import static org.openjdk.jmh.annotations.Scope.Thread;

/**
 * Merges sorted sources. Except for the long runs, the sources were sorted independently, so their rows interleave
 * like in a distributed sort.
 */
@State(Thread)
@OutputTimeUnit(MILLISECONDS)
@BenchmarkMode(AverageTime)
@Fork(1)
@Warmup(iterations = 4, time = 1)
@Measurement(iterations = 5, time = 1)
public class BenchmarkMergeSortedPages
{
    private static final OrderingCompiler ORDERING_COMPILER = new OrderingCompiler(new TypeOperators());

    @Param({"2", "16", "64"})
    private int sources = 16;

    @Param
    private Keys keys = Keys.BIGINT_RANDOM;

    @Param
    private Payload payload = Payload.NARROW;

    @Param("2000000")
    private int rows = 2_000_000;

    private List<Type> types;
    private PageWithPositionComparator comparator;
    private List<List<Page>> sortedPages;

    public enum Keys
    {
        /**
         * Nearly all keys differ, so with many sources consecutive output rows rarely come from the same source
         */
        BIGINT_RANDOM(BIGINT),
        /**
         * Every key repeats many times in every source
         */
        BIGINT_FEW_DISTINCT(BIGINT),
        VARCHAR_RANDOM(VARCHAR),
        /**
         * Keys differ only after their first nine bytes
         */
        VARCHAR_COMMON_PREFIX(VARCHAR),
        /**
         * The first key has few distinct values, so the second one decides most of the comparisons
         */
        BIGINT_MULTI_KEY(BIGINT, BIGINT),
        /**
         * Sources take turns in providing {@value LONG_RUN_LENGTH} consecutive output rows
         */
        BIGINT_LONG_RUNS(BIGINT);

        private static final int LONG_RUN_LENGTH = 1000;

        private final List<Type> types;

        Keys(Type... types)
        {
            this.types = ImmutableList.copyOf(types);
        }

        Object createKey(Random random, int sources, int source, int row)
        {
            return switch (this) {
                case BIGINT_RANDOM -> random.nextLong();
                case BIGINT_FEW_DISTINCT -> (long) random.nextInt(1000);
                case VARCHAR_RANDOM -> randomLetters(random, 16);
                case VARCHAR_COMMON_PREFIX -> "Customer#%09d".formatted(random.nextInt(1_000_000_000));
                case BIGINT_MULTI_KEY -> new TwoBigints(random.nextInt(100), random.nextLong());
                case BIGINT_LONG_RUNS -> {
                    long run = (row / LONG_RUN_LENGTH) * (long) sources + source;
                    yield run * LONG_RUN_LENGTH + row % LONG_RUN_LENGTH;
                }
            };
        }
    }

    private record TwoBigints(long first, long second)
            implements Comparable<TwoBigints>
    {
        private static final Comparator<TwoBigints> ORDER = Comparator.comparingLong(TwoBigints::first).thenComparingLong(TwoBigints::second);

        @Override
        public int compareTo(TwoBigints other)
        {
            return ORDER.compare(this, other);
        }
    }

    public enum Payload
    {
        NARROW(BIGINT),
        /**
         * Columns shaped like the TPC-H lineitem table, with nulls in the receipt date and the ship mode
         */
        WIDE(BIGINT,
                BIGINT,
                BIGINT,
                INTEGER,
                createDecimalType(12, 2),
                createDecimalType(12, 2),
                DOUBLE,
                DOUBLE,
                createVarcharType(1),
                createVarcharType(1),
                DATE,
                DATE,
                DATE,
                createVarcharType(10),
                createVarcharType(10),
                createVarcharType(43));

        private static final int RECEIPT_DATE = 12;
        private static final int SHIP_MODE = 14;
        private static final int COMMENT = 15;

        private final List<Type> types;

        Payload(Type... types)
        {
            this.types = ImmutableList.copyOf(types);
        }

        void appendRow(PageBuilder pageBuilder, int firstChannel, Random random)
        {
            switch (this) {
                case NARROW -> BIGINT.writeLong(pageBuilder.getBlockBuilder(firstChannel), random.nextLong());
                case WIDE -> {
                    for (int index = 0; index < types.size(); index++) {
                        appendWideValue(types.get(index), pageBuilder.getBlockBuilder(firstChannel + index), index, random);
                    }
                }
            }
        }

        private static void appendWideValue(Type type, BlockBuilder blockBuilder, int index, Random random)
        {
            boolean nullable = index == RECEIPT_DATE || index == SHIP_MODE;
            if (nullable && random.nextInt(10) == 0) {
                blockBuilder.appendNull();
                return;
            }
            switch (type) {
                case DoubleType _ -> DOUBLE.writeDouble(blockBuilder, random.nextInt(11) / 100.0);
                case VarcharType varcharType -> {
                    int length = varcharType.getBoundedLength();
                    if (index == COMMENT) {
                        length = random.nextInt(10, length + 1);
                    }
                    varcharType.writeSlice(blockBuilder, utf8Slice(randomLetters(random, length)));
                }
                default -> type.writeLong(blockBuilder, random.nextInt(10_000));
            }
        }
    }

    @Setup
    public void setup()
    {
        types = ImmutableList.<Type>builder()
                .addAll(keys.types)
                .addAll(payload.types)
                .build();
        comparator = ORDERING_COMPILER.compilePageWithPositionComparator(
                keys.types,
                IntStream.range(0, keys.types.size()).boxed().collect(toImmutableList()),
                nCopies(keys.types.size(), ASC_NULLS_LAST));

        Random random = new Random(42);
        ImmutableList.Builder<List<Page>> sortedPages = ImmutableList.builder();
        for (int source = 0; source < sources; source++) {
            Object[] sourceKeys = new Object[rows / sources];
            for (int row = 0; row < sourceKeys.length; row++) {
                sourceKeys[row] = keys.createKey(random, sources, source, row);
            }
            // strings have only ASCII characters, so they are ordered like their UTF-8 bytes
            Arrays.sort(sourceKeys);
            sortedPages.add(toPages(sourceKeys, random));
        }
        this.sortedPages = sortedPages.build();
    }

    private List<Page> toPages(Object[] sourceKeys, Random random)
    {
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        PageBuilder pageBuilder = new PageBuilder(types);
        for (Object key : sourceKeys) {
            pageBuilder.declarePosition();
            switch (key) {
                case Long value -> BIGINT.writeLong(pageBuilder.getBlockBuilder(0), value);
                case String value -> VARCHAR.writeSlice(pageBuilder.getBlockBuilder(0), utf8Slice(value));
                case TwoBigints(long first, long second) -> {
                    BIGINT.writeLong(pageBuilder.getBlockBuilder(0), first);
                    BIGINT.writeLong(pageBuilder.getBlockBuilder(1), second);
                }
                default -> throw new IllegalArgumentException("Unsupported key: " + key);
            }
            payload.appendRow(pageBuilder, keys.types.size(), random);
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

    private static String randomLetters(Random random, int length)
    {
        StringBuilder letters = new StringBuilder(length);
        for (int index = 0; index < length; index++) {
            letters.append((char) ('a' + random.nextInt(26)));
        }
        return letters.toString();
    }

    @Benchmark
    public List<Page> mergeSortedPages()
    {
        WorkProcessor<Page> mergedPages = MergeSortedPages.mergeSortedPages(
                sortedPages.stream()
                        .map(WorkProcessor::fromIterable)
                        .collect(toImmutableList()),
                comparator,
                types,
                OptionalLong.empty(),
                newSimpleAggregatedMemoryContext(),
                new DriverYieldSignal());

        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        while (true) {
            mergedPages.process();
            if (mergedPages.isFinished()) {
                return pages.build();
            }
            pages.add(mergedPages.getResult());
        }
    }

    @Test
    public void verifyMergeSortedPages()
    {
        for (Payload payload : Payload.values()) {
            for (Keys keys : Keys.values()) {
                this.payload = payload;
                this.keys = keys;
                this.sources = 3;
                this.rows = 30_000;
                setup();

                // the sort is stable, so equal rows stay in the order of their sources
                List<PagePosition> expected = sortedPages.stream()
                        .flatMap(List::stream)
                        .flatMap(BenchmarkMergeSortedPages::positions)
                        .sorted((left, right) -> comparator.compareTo(left.page(), left.position(), right.page(), right.position()))
                        .collect(toImmutableList());
                List<PagePosition> actual = mergeSortedPages().stream()
                        .flatMap(BenchmarkMergeSortedPages::positions)
                        .collect(toImmutableList());
                assertThat(expected).hasSize(rows);
                assertThat(actual).hasSize(rows);
                for (int row = 0; row < rows; row++) {
                    assertThat(toRow(actual.get(row)))
                            .as("row %s for %s keys with %s payload", row, keys, payload)
                            .isEqualTo(toRow(expected.get(row)));
                }
            }
        }
    }

    private static Stream<PagePosition> positions(Page page)
    {
        return IntStream.range(0, page.getPositionCount()).mapToObj(position -> new PagePosition(page, position));
    }

    private record PagePosition(Page page, int position) {}

    private List<Object> toRow(PagePosition pagePosition)
    {
        List<Object> row = new ArrayList<>(types.size());
        for (int channel = 0; channel < types.size(); channel++) {
            row.add(types.get(channel).getObjectValue(pagePosition.page().getBlock(channel), pagePosition.position()));
        }
        return row;
    }

    static void main()
            throws RunnerException
    {
        benchmark(BenchmarkMergeSortedPages.class).run();
    }
}
