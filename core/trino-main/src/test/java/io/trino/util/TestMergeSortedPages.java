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
import com.google.common.collect.Iterables;
import com.google.common.primitives.Ints;
import com.google.common.util.concurrent.SettableFuture;
import io.trino.RowPagesBuilder;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.operator.DriverYieldSignal;
import io.trino.operator.PageWithPositionComparator;
import io.trino.operator.SimplePageWithPositionComparator;
import io.trino.operator.WorkProcessor;
import io.trino.operator.WorkProcessor.ProcessState;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.testing.MaterializedResult;
import io.trino.testing.MaterializedRow;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;
import java.util.function.IntFunction;
import java.util.function.Supplier;
import java.util.stream.Gatherers;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.block.BlockAssertions.createIntsBlock;
import static io.trino.block.BlockAssertions.createLongDecimalsBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.operator.WorkProcessorAssertion.assertBlocks;
import static io.trino.operator.WorkProcessorAssertion.assertFinishes;
import static io.trino.operator.WorkProcessorAssertion.assertUnblocks;
import static io.trino.operator.WorkProcessorAssertion.assertYields;
import static io.trino.operator.WorkProcessorAssertion.processorFrom;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_FIRST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_FIRST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.MaterializedResult.resultBuilder;
import static java.lang.Math.max;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;

public class TestMergeSortedPages
{
    private static final TypeOperators TYPE_OPERATORS_CACHE = new TypeOperators();
    private static final OrderingCompiler ORDERING_COMPILER = new OrderingCompiler(TYPE_OPERATORS_CACHE);

    @Test
    public void testFetchWithSourcesSharingPage()
    {
        List<Type> types = ImmutableList.of(INTEGER);
        Page page = rowPagesBuilder(types).row(1).row(3).row(5).buildPage();
        AggregatedMemoryContext memory = newSimpleAggregatedMemoryContext();
        WorkProcessor<Page> merged = MergeSortedPages.mergeSortedPages(
                ImmutableList.of(WorkProcessor.of(page), WorkProcessor.of(page)),
                new SimplePageWithPositionComparator(types, ImmutableList.of(0), ImmutableList.of(ASC_NULLS_FIRST), TYPE_OPERATORS_CACHE),
                ImmutableList.of(0),
                types,
                OptionalLong.of(3),
                memory,
                new DriverYieldSignal());

        assertThat(toMaterializedResult(types, ImmutableList.copyOf(merged.iterator())))
                .containsExactlyElementsOf(resultBuilder(types).row(1).row(1).row(3).build());
        assertThat(memory.getBytes()).isZero();
    }

    @Test
    public void testFetchStopsBeforeReadingNextPage()
    {
        List<Type> types = ImmutableList.of(INTEGER);
        Page first = rowPagesBuilder(types).row(1).row(3).buildPage();
        Page second = rowPagesBuilder(types).row(2).row(4).buildPage();
        WorkProcessor<Page> pages = WorkProcessor.of(first).transform(page -> {
            if (page == null) {
                throw new AssertionError("Read past the fetch count");
            }
            return WorkProcessor.TransformationState.ofResult(page);
        });
        AggregatedMemoryContext memory = newSimpleAggregatedMemoryContext();
        WorkProcessor<Page> merged = MergeSortedPages.mergeSortedPages(
                ImmutableList.of(pages, WorkProcessor.of(second)),
                new SimplePageWithPositionComparator(types, ImmutableList.of(0), ImmutableList.of(ASC_NULLS_FIRST), TYPE_OPERATORS_CACHE),
                ImmutableList.of(0),
                types,
                OptionalLong.of(3),
                memory,
                new DriverYieldSignal());

        assertThat(toMaterializedResult(types, ImmutableList.copyOf(merged.iterator())))
                .containsExactlyElementsOf(resultBuilder(types).row(1).row(2).row(3).build());
        assertThat(memory.getBytes()).isZero();
    }

    @Test
    public void testSingleStream()
    {
        List<Type> types = ImmutableList.of(INTEGER, INTEGER);
        MaterializedResult actual = mergeSortedPages(
                types,
                ImmutableList.of(0, 1),
                ImmutableList.of(ASC_NULLS_FIRST, DESC_NULLS_FIRST),
                ImmutableList.of(
                        rowPagesBuilder(types)
                                .row(1, 4)
                                .row(2, 3)
                                .pageBreak()
                                .row(3, 2)
                                .row(4, 1)
                                .build()));
        MaterializedResult expected = resultBuilder(types)
                .row(1, 4)
                .row(2, 3)
                .row(3, 2)
                .row(4, 1)
                .build();
        assertThat(actual).containsExactlyElementsOf(expected);
    }

    @Test
    public void testSimpleTwoStreams()
    {
        List<Type> types = ImmutableList.of(INTEGER);
        MaterializedResult actual = mergeSortedPages(
                types,
                ImmutableList.of(0),
                ImmutableList.of(ASC_NULLS_FIRST),
                ImmutableList.of(
                        rowPagesBuilder(types)
                                .row(1)
                                .row(3)
                                .pageBreak()
                                .row(5)
                                .row(7)
                                .build(),
                        rowPagesBuilder(types)
                                .row(2)
                                .row(4)
                                .pageBreak()
                                .row(6)
                                .row(8)
                                .build()));
        MaterializedResult expected = resultBuilder(types)
                .row(1)
                .row(2)
                .row(3)
                .row(4)
                .row(5)
                .row(6)
                .row(7)
                .row(8)
                .build();
        assertThat(actual).containsExactlyElementsOf(expected);
    }

    @Test
    public void testMultipleStreams()
    {
        List<Type> types = ImmutableList.of(INTEGER, INTEGER, INTEGER);
        MaterializedResult actual = mergeSortedPages(
                types,
                ImmutableList.of(0, 1),
                ImmutableList.of(ASC_NULLS_FIRST, DESC_NULLS_FIRST),
                ImmutableList.of(
                        rowPagesBuilder(types)
                                .row(1, 1, 2)
                                .pageBreak()
                                .pageBreak()
                                .row(8, 1, 1)
                                .row(19, 1, 3)
                                .row(27, 1, 4)
                                .row(41, 2, 5)
                                .pageBreak()
                                .row(55, 1, 2)
                                .row(89, 1, 3)
                                .row(100, 2, 6)
                                .row(100, 2, 8)
                                .row(101, 1, 4)
                                .row(202, 1, 3)
                                .row(399, 2, 2)
                                .pageBreak()
                                .row(400, 1, 1)
                                .row(401, 1, 7)
                                .pageBreak()
                                .row(402, 1, 6)
                                .build(),
                        rowPagesBuilder(types)
                                .pageBreak()
                                .row(2, 1, 2)
                                .row(8, 1, 1)
                                .row(19, 1, 3)
                                .row(25, 1, 4)
                                .row(26, 2, 5)
                                .pageBreak()
                                .row(56, 1, 2)
                                .row(66, 1, 3)
                                .row(77, 1, 4)
                                .row(88, 1, 3)
                                .row(99, 1, 1)
                                .pageBreak()
                                .row(99, 2, 2)
                                .row(100, 1, 7)
                                .build(),
                        rowPagesBuilder(types)
                                .row(8, 1, 1)
                                .row(88, 1, 3)
                                .pageBreak()
                                .row(89, 1, 3)
                                .pageBreak()
                                .row(90, 1, 3)
                                .pageBreak()
                                .row(91, 1, 4)
                                .row(92, 2, 5)
                                .pageBreak()
                                .row(93, 1, 2)
                                .row(94, 1, 3)
                                .row(95, 1, 4)
                                .row(97, 1, 3)
                                .row(98, 2, 2)
                                .row(100, 1, 7)
                                .build()));
        MaterializedResult expected = resultBuilder(types)
                .row(1, 1, 2)
                .row(2, 1, 2)
                .row(8, 1, 1)
                .row(8, 1, 1)
                .row(8, 1, 1)
                .row(19, 1, 3)
                .row(19, 1, 3)
                .row(25, 1, 4)
                .row(26, 2, 5)
                .row(27, 1, 4)
                .row(41, 2, 5)
                .row(55, 1, 2)
                .row(56, 1, 2)
                .row(66, 1, 3)
                .row(77, 1, 4)
                .row(88, 1, 3)
                .row(88, 1, 3)
                .row(89, 1, 3)
                .row(89, 1, 3)
                .row(90, 1, 3)
                .row(91, 1, 4)
                .row(92, 2, 5)
                .row(93, 1, 2)
                .row(94, 1, 3)
                .row(95, 1, 4)
                .row(97, 1, 3)
                .row(98, 2, 2)
                .row(99, 1, 1)
                .row(99, 2, 2)
                .row(100, 2, 6)
                .row(100, 2, 8)
                .row(100, 1, 7)
                .row(100, 1, 7)
                .row(101, 1, 4)
                .row(202, 1, 3)
                .row(399, 2, 2)
                .row(400, 1, 1)
                .row(401, 1, 7)
                .row(402, 1, 6)
                .build();
        assertThat(actual).containsExactlyElementsOf(expected);
    }

    @Test
    public void testEmptyStreams()
    {
        List<Type> types = ImmutableList.of(INTEGER, BIGINT, DOUBLE);
        MaterializedResult actual = mergeSortedPages(
                types,
                ImmutableList.of(0, 1),
                ImmutableList.of(ASC_NULLS_FIRST, ASC_NULLS_FIRST),
                ImmutableList.of(
                        rowPagesBuilder(types)
                                .pageBreak()
                                .pageBreak()
                                .build(),
                        rowPagesBuilder(types)
                                .pageBreak()
                                .build(),
                        rowPagesBuilder(types)
                                .pageBreak()
                                .build(),
                        rowPagesBuilder(types)
                                .build()));
        MaterializedResult expected = resultBuilder(types)
                .build();
        assertThat(actual).containsExactlyElementsOf(expected);
    }

    @Test
    public void testDifferentTypes()
    {
        List<Type> types = ImmutableList.of(DOUBLE, VARCHAR, INTEGER);
        MaterializedResult actual = mergeSortedPages(
                types,
                ImmutableList.of(2, 0, 1),
                ImmutableList.of(DESC_NULLS_LAST, DESC_NULLS_FIRST, ASC_NULLS_FIRST),
                ImmutableList.of(
                        rowPagesBuilder(types)
                                .row(16.0, "a1", 16)
                                .row(8.0, "b1", 16)
                                .pageBreak()
                                .row(4.0, "c1", 16)
                                .row(4.0, "d1", 16)
                                .row(null, "d1", 8)
                                .row(16.0, "a1", 8)
                                .row(16.0, "b1", 8)
                                .row(16.0, "c1", 4)
                                .row(8.0, "d1", 4)
                                .row(16.0, "a1", 2)
                                .row(null, "a1", null)
                                .row(16.0, "a1", null)
                                .build(),
                        rowPagesBuilder(types)
                                .row(15.0, "a2", 17)
                                .row(9.0, "b2", 17)
                                .pageBreak()
                                .row(5.0, "c2", 17)
                                .row(5.0, "d2", 17)
                                .row(null, "d2", 8)
                                .row(17.0, "a0", 8)
                                .row(17.0, "b0", 8)
                                .row(17.0, "c0", 5)
                                .row(9.0, "d0", 5)
                                .row(17.0, "a0", 3)
                                .row(null, "a0", null)
                                .row(17.0, "a0", null)
                                .build()));
        MaterializedResult expected = resultBuilder(types)
                .row(15.0, "a2", 17)
                .row(9.0, "b2", 17)
                .row(5.0, "c2", 17)
                .row(5.0, "d2", 17)
                .row(16.0, "a1", 16)
                .row(8.0, "b1", 16)
                .row(4.0, "c1", 16)
                .row(4.0, "d1", 16)
                .row(null, "d1", 8)
                .row(null, "d2", 8)
                .row(17.0, "a0", 8)
                .row(17.0, "b0", 8)
                .row(16.0, "a1", 8)
                .row(16.0, "b1", 8)
                .row(17.0, "c0", 5)
                .row(9.0, "d0", 5)
                .row(16.0, "c1", 4)
                .row(8.0, "d1", 4)
                .row(17.0, "a0", 3)
                .row(16.0, "a1", 2)
                .row(null, "a0", null)
                .row(null, "a1", null)
                .row(17.0, "a0", null)
                .row(16.0, "a1", null)
                .build();
        assertThat(actual).containsExactlyElementsOf(expected);
    }

    @Test
    public void testSortingYields()
    {
        DriverYieldSignal yieldSignal = new DriverYieldSignal();
        yieldSignal.forceYieldForTesting();

        List<Type> types = ImmutableList.of(INTEGER);
        WorkProcessor<Page> mergedPages = MergeSortedPages.mergeSortedPages(
                ImmutableList.of(WorkProcessor.fromIterable(rowPagesBuilder(types)
                        .row(1)
                        .build())),
                new SimplePageWithPositionComparator(ImmutableList.of(types.get(0)), ImmutableList.of(0), ImmutableList.of(DESC_NULLS_LAST), TYPE_OPERATORS_CACHE),
                ImmutableList.of(0),
                types,
                OptionalLong.empty(),
                newSimpleAggregatedMemoryContext().newAggregatedMemoryContext(),
                yieldSignal);

        // yield signal is on
        assertThat(mergedPages.process()).isFalse();
        yieldSignal.resetYieldForTesting();

        // page is produced
        assertThat(mergedPages.process()).isTrue();
        assertThat(mergedPages.isFinished()).isFalse();

        Page page = mergedPages.getResult();
        assertThat(toMaterializedResult(types, ImmutableList.of(page)))
                .containsExactlyElementsOf(resultBuilder(types)
                        .row(1)
                        .build());

        // merge source finished
        assertThat(mergedPages.process()).isTrue();
        assertThat(mergedPages.isFinished()).isTrue();
    }

    @Test
    public void testMergeSortYieldingProgresses()
    {
        DriverYieldSignal yieldSignal = new DriverYieldSignal();
        yieldSignal.forceYieldForTesting();
        Type type = INTEGER;
        WorkProcessor<Page> mergedPages = MergeSortedPages.mergeSortedPages(
                ImmutableList.of(WorkProcessor.fromIterable(rowPagesBuilder(type).build())),
                new SimplePageWithPositionComparator(ImmutableList.of(type), ImmutableList.of(0), ImmutableList.of(DESC_NULLS_LAST), TYPE_OPERATORS_CACHE),
                ImmutableList.of(0),
                ImmutableList.of(type),
                OptionalLong.empty(),
                newSimpleAggregatedMemoryContext().newAggregatedMemoryContext(),
                yieldSignal);
        // yield signal is on
        assertThat(mergedPages.process()).isFalse();
        // processor finishes computations (yield signal is still on, but previous process() call yielded)
        assertThat(mergedPages.process()).isTrue();
        assertThat(mergedPages.isFinished()).isTrue();
    }

    @Test
    public void testRandomStreams()
    {
        Random random = new Random(42);
        for (int sourceCount : ImmutableList.of(1, 2, 3, 7, 16, 33)) {
            for (SortOrder sortOrder : SortOrder.values()) {
                // few distinct keys, so that many rows are equal and rows of one source are selected one after another
                assertMergesRandomStreams(random, sourceCount, sortOrder, BIGINT, () -> (long) random.nextInt(5));
                assertMergesRandomStreams(random, sourceCount, sortOrder, BIGINT, random::nextLong);
                // keys that often share more bytes than a sort key prefix holds
                assertMergesRandomStreams(random, sourceCount, sortOrder, VARCHAR, () -> "ab".repeat(random.nextInt(7)) + (char) ('a' + random.nextInt(3)));
            }
        }
    }

    private static <T extends Comparable<T>> void assertMergesRandomStreams(Random random, int sourceCount, SortOrder sortOrder, Type keyType, Supplier<T> keys)
    {
        Comparator<T> valueOrder = Comparator.naturalOrder();
        if (!sortOrder.isAscending()) {
            valueOrder = valueOrder.reversed();
        }
        Comparator<T> keyOrder = Comparator.nullsLast(valueOrder);
        if (sortOrder.isNullsFirst()) {
            keyOrder = Comparator.nullsFirst(valueOrder);
        }
        Comparator<KeyAndId<T>> rowOrder = Comparator.comparing(KeyAndId::key, keyOrder);

        List<Type> types = ImmutableList.of(keyType, BIGINT);
        ImmutableList.Builder<List<Page>> sources = ImmutableList.builder();
        List<KeyAndId<T>> expected = new ArrayList<>();
        for (int source = 0; source < sourceCount; source++) {
            List<KeyAndId<T>> rows = new ArrayList<>();
            int rowCount = random.nextInt(200);
            for (int row = 0; row < rowCount; row++) {
                T key = null;
                if (random.nextInt(10) != 0) {
                    key = keys.get();
                }
                rows.add(new KeyAndId<>(key, source * 1000L + row));
            }
            rows.sort(rowOrder);
            expected.addAll(rows);
            sources.add(toPages(random, types, rows));
        }
        // sorting is stable, so equal rows stay in the order of their sources
        expected.sort(rowOrder);

        List<PageWithPositionComparator> comparators = ImmutableList.of(
                new SimplePageWithPositionComparator(ImmutableList.of(keyType), ImmutableList.of(0), ImmutableList.of(sortOrder), TYPE_OPERATORS_CACHE),
                ORDERING_COMPILER.compilePageWithPositionComparator(ImmutableList.of(keyType), ImmutableList.of(0), ImmutableList.of(sortOrder)));
        for (PageWithPositionComparator comparator : comparators) {
            AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext().newAggregatedMemoryContext();
            WorkProcessor<Page> mergedPages = MergeSortedPages.mergeSortedPages(
                    sources.build().stream()
                            .map(WorkProcessor::fromIterable)
                            .collect(toImmutableList()),
                    comparator,
                    types,
                    OptionalLong.empty(),
                    memoryContext,
                    new DriverYieldSignal());

            List<KeyAndId<Object>> actual = new ArrayList<>();
            for (Page page : drain(mergedPages)) {
                for (int position = 0; position < page.getPositionCount(); position++) {
                    actual.add(new KeyAndId<>(keyType.getObjectValue(page.getBlock(0), position), BIGINT.getLong(page.getBlock(1), position)));
                }
            }
            assertThat(actual)
                    .as("%s sources of %s sorted %s", sourceCount, keyType, sortOrder)
                    .isEqualTo(expected);
            assertThat(memoryContext.getBytes()).isEqualTo(0L);
        }
    }

    private static <T> List<Page> toPages(Random random, List<Type> types, List<KeyAndId<T>> rows)
    {
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        PageBuilder pageBuilder = new PageBuilder(types);
        int pageSize = 1 + random.nextInt(50);
        for (KeyAndId<T> row : rows) {
            pageBuilder.declarePosition();
            writeKey(types.get(0), pageBuilder.getBlockBuilder(0), row.key());
            BIGINT.writeLong(pageBuilder.getBlockBuilder(1), row.id());
            if (pageBuilder.getPositionCount() == pageSize) {
                pages.add(pageBuilder.build());
                pageBuilder.reset();
                if (random.nextInt(4) == 0) {
                    // an empty page
                    pages.add(pageBuilder.build());
                }
            }
        }
        pages.add(pageBuilder.build());
        return pages.build();
    }

    private static void writeKey(Type type, BlockBuilder blockBuilder, Object key)
    {
        switch (key) {
            case null -> blockBuilder.appendNull();
            case Long value -> type.writeLong(blockBuilder, value);
            case String value -> type.writeSlice(blockBuilder, utf8Slice(value));
            default -> throw new IllegalArgumentException("Unsupported key: " + key);
        }
    }

    private record KeyAndId<T>(T key, long id) {}

    @Test
    public void testRunsLongerThanOutputPage()
    {
        // every source has the same three keys, so all rows of a source with the same key are selected one after another
        int sourceCount = 4;
        int rowsPerKey = 100_000;
        List<Type> types = ImmutableList.of(BIGINT, BIGINT);
        ImmutableList.Builder<WorkProcessor<Page>> sources = ImmutableList.builder();
        long largestInputPageSize = 0;
        for (int source = 0; source < sourceCount; source++) {
            ImmutableList.Builder<Page> pages = ImmutableList.builder();
            for (long key = 0; key < 3; key++) {
                BlockBuilder ids = BIGINT.createBlockBuilder(null, rowsPerKey);
                for (int row = 0; row < rowsPerKey; row++) {
                    BIGINT.writeLong(ids, source);
                }
                Page page = new Page(RunLengthEncodedBlock.create(BIGINT, key, rowsPerKey), ids.build());
                largestInputPageSize = max(largestInputPageSize, page.getSizeInBytes());
                pages.add(page);
            }
            sources.add(WorkProcessor.fromIterable(pages.build()));
        }

        List<Page> pages = drain(MergeSortedPages.mergeSortedPages(
                sources.build(),
                ORDERING_COMPILER.compilePageWithPositionComparator(ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_FIRST)),
                types,
                OptionalLong.empty(),
                newSimpleAggregatedMemoryContext(),
                new DriverYieldSignal()));

        assertThat(pages).hasSizeGreaterThan(1);
        long row = 0;
        for (Page page : pages) {
            assertThat(page.getSizeInBytes()).isLessThanOrEqualTo(DEFAULT_MAX_PAGE_SIZE_IN_BYTES + largestInputPageSize);
            for (int position = 0; position < page.getPositionCount(); position++) {
                // rows are ordered by the key and then by the source
                assertThat(BIGINT.getLong(page.getBlock(0), position)).isEqualTo(row / (sourceCount * (long) rowsPerKey));
                assertThat(BIGINT.getLong(page.getBlock(1), position)).isEqualTo((row / rowsPerKey) % sourceCount);
                row++;
            }
        }
        assertThat(row).isEqualTo(3L * sourceCount * rowsPerKey);
    }

    @Test
    public void testRowsInterleaveInPartOfOutput()
    {
        // Rows alternate between the sources, then come in long runs, and then alternate again. Each part spans
        // several output pages, one source ends before the others, and the limit is in the last part. The sources
        // block and yield before every page, and the yield signal is always on.
        int rowCount = 100_000;
        int limit = 95_000;
        List<List<Long>> sourceKeys = ImmutableList.of(new ArrayList<>(), new ArrayList<>(), new ArrayList<>());
        for (int key = 0; key < rowCount; key++) {
            int source = key % sourceKeys.size();
            if (key >= 30_000 && key < 60_000) {
                source = key / 2_000 % sourceKeys.size();
            }
            else if (key >= 80_000) {
                source = key % 2;
            }
            sourceKeys.get(source).add((long) key);
        }
        Random random = new Random(42);
        List<List<Page>> sources = sourceKeys.stream()
                .map(keys -> keys.stream()
                        .gather(Gatherers.windowFixed(3_300))
                        .map(pageKeys -> createPageWithEncodedColumns(pageKeys, random))
                        .collect(toImmutableList()))
                .collect(toImmutableList());

        List<Integer> outputChannels = ImmutableList.of(3, 0, 4, 2, 1);
        List<Type> outputTypes = ImmutableList.of(INTEGER, BIGINT, createDecimalType(30), VARCHAR, VARCHAR);
        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext().newAggregatedMemoryContext();
        DriverYieldSignal yieldSignal = new DriverYieldSignal();
        yieldSignal.forceYieldForTesting();
        WorkProcessor<Page> mergedPages = MergeSortedPages.mergeSortedPages(
                sources.stream()
                        .map(TestMergeSortedPages::blockingAndYieldingSource)
                        .collect(toImmutableList()),
                ORDERING_COMPILER.compilePageWithPositionComparator(ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_FIRST)),
                outputChannels,
                outputTypes,
                OptionalLong.of(limit),
                memoryContext,
                yieldSignal);

        List<Page> pages = new ArrayList<>();
        int yields = 0;
        while (!mergedPages.isFinished()) {
            if (mergedPages.process()) {
                if (!mergedPages.isFinished()) {
                    pages.add(mergedPages.getResult());
                }
            }
            else if (mergedPages.isBlocked()) {
                ((SettableFuture<Void>) mergedPages.getBlockedFuture()).set(null);
            }
            else {
                yields++;
            }
        }

        for (Page page : pages) {
            // a page can exceed the limit by its last run, which has at most 2,000 rows of less than 200 bytes
            assertThat(page.getSizeInBytes()).isLessThan(DEFAULT_MAX_PAGE_SIZE_IN_BYTES + 2_000 * 200);
        }
        // the merge also yields because of the yield signal, not only when its sources yield
        assertThat(yields).isGreaterThan(sources.stream().mapToInt(List::size).sum());
        List<Page> inputPages = sources.stream()
                .flatMap(List::stream)
                .map(page -> page.getColumns(Ints.toArray(outputChannels)))
                .collect(toImmutableList());
        List<MaterializedRow> expectedRows = toMaterializedResult(outputTypes, inputPages).getMaterializedRows().stream()
                .sorted(Comparator.comparingLong(row -> (long) row.getField(1)))
                .limit(limit)
                .collect(toImmutableList());
        assertThat(toMaterializedResult(outputTypes, pages).getMaterializedRows()).isEqualTo(expectedRows);
        assertThat(memoryContext.getBytes()).isEqualTo(0L);
    }

    private static WorkProcessor<Page> blockingAndYieldingSource(List<Page> pages)
    {
        return processorFrom(Stream.concat(
                        pages.stream().flatMap(page -> Stream.of(
                                ProcessState.<Page>blocked(SettableFuture.create()),
                                ProcessState.<Page>yielded(),
                                ProcessState.ofResult(page))),
                        Stream.of(ProcessState.<Page>finished()))
                .collect(toImmutableList()));
    }

    /**
     * Creates a page with the given keys in the first column. The other columns have random values and encodings.
     */
    private static Page createPageWithEncodedColumns(List<Long> keys, Random random)
    {
        int positionCount = keys.size();
        Block[] blocks = {
                createLongsBlock(keys),
                createStringsBlock("", "a", "b".repeat(100), null),
                createStringsBlock("c".repeat(50), "", "d", null),
                createIntsBlock(1, 2, 3, null),
                createLongDecimalsBlock("1", "-2", "3", null),
        };
        for (int channel = 1; channel < blocks.length; channel++) {
            Block values = blocks[channel];
            // some blocks have no nulls, and most of them start in the middle of their arrays
            int[] ids = random.ints(positionCount + 5, 0, random.nextInt(3, 5)).toArray();
            blocks[channel] = switch (random.nextInt(4)) {
                case 0 -> RunLengthEncodedBlock.create(values.getSingleValueBlock(ids[0]), positionCount);
                case 1 -> DictionaryBlock.create(ids.length, values, ids).getRegion(5, positionCount);
                default -> values.copyPositions(ids, 0, ids.length).getRegion(5, positionCount);
            };
        }
        return new Page(blocks);
    }

    @Test
    public void testPageSizeWhenInterleavedRowsGetLarger()
    {
        String smallValue = "a".repeat(20);
        String largeValue = "b".repeat(10_000);
        // the first large value of every source starts a new source page
        IntFunction<String> valueOfKey = key -> key < 32_000 ? smallValue : largeValue;
        assertMergesInterleavedRows(33_000, VARCHAR, valueOfKey, TestMergeSortedPages::createVarcharColumn, largeValue.length());
        // two dictionary encoded elements in every array
        assertMergesInterleavedRows(
                33_000,
                new ArrayType(VARCHAR),
                key -> nCopies(2, valueOfKey.apply(key)),
                (_, arrays) -> ArrayBlock.fromElementBlock(
                        arrays.size(),
                        Optional.empty(),
                        IntStream.rangeClosed(0, arrays.size()).map(row -> 2 * row).toArray(),
                        createDictionaryWithUnusedValues(arrays.stream().flatMap(List::stream).collect(toImmutableList()))),
                2 * largeValue.length());
    }

    @Test
    public void testPageSizeWhenFewInterleavedRowsAreLarge()
    {
        String smallValue = "a".repeat(20);
        String largeValue = "b".repeat(100_000);
        assertMergesInterleavedRows(50_000, VARCHAR, key -> key % 100 == 0 ? largeValue : smallValue, TestMergeSortedPages::createVarcharColumn, largeValue.length());
    }

    private static Block createVarcharColumn(int source, List<String> values)
    {
        return switch (source % 3) {
            case 0 -> DictionaryBlock.create(values.size(), createStringsBlock(values), IntStream.range(0, values.size()).toArray());
            case 1 -> createDictionaryWithUnusedValues(values);
            default -> createStringsBlock(values);
        };
    }

    /**
     * Creates a dictionary block whose dictionary starts with as many unused short values.
     */
    private static Block createDictionaryWithUnusedValues(List<String> values)
    {
        int positionCount = values.size();
        Block dictionary = createStringsBlock(Iterables.concat(nCopies(positionCount, "unused"), values));
        return DictionaryBlock.create(positionCount, dictionary, IntStream.range(positionCount, 2 * positionCount).toArray());
    }

    private static <T> void assertMergesInterleavedRows(int rowCount, Type valueType, IntFunction<T> valueOfKey, BiFunction<Integer, List<T>, Block> createColumn, int maxValueLength)
    {
        int sourceCount = 32;
        int runLength = 2;
        List<WorkProcessor<Page>> sources = IntStream.range(0, sourceCount)
                .mapToObj(source -> WorkProcessor.fromIterable(IntStream.range(0, rowCount)
                        .filter(key -> key / runLength % sourceCount == source)
                        .boxed()
                        .gather(Gatherers.windowFixed(500))
                        .map(keys -> new Page(
                                createLongsBlock(keys.stream().map(Integer::longValue).collect(toImmutableList())),
                                createColumn.apply(source, keys.stream().map(valueOfKey::apply).collect(toImmutableList())),
                                createIntsBlock(keys),
                                createIntsBlock(keys)))
                        .collect(toImmutableList())))
                .collect(toImmutableList());

        List<Page> pages = drain(MergeSortedPages.mergeSortedPages(
                sources,
                ORDERING_COMPILER.compilePageWithPositionComparator(ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_FIRST)),
                ImmutableList.of(1, 0, 2, 3),
                ImmutableList.of(valueType, BIGINT, INTEGER, INTEGER),
                OptionalLong.empty(),
                newSimpleAggregatedMemoryContext(),
                new DriverYieldSignal()));

        // the first page is not batched
        assertThat(pages).hasSizeGreaterThan(2);
        int key = 0;
        for (Page page : pages) {
            // a page can exceed the limit by its last run, and a row has less than 100 bytes besides the value
            assertThat(page.getSizeInBytes()).isLessThan(DEFAULT_MAX_PAGE_SIZE_IN_BYTES + runLength * (maxValueLength + 100));
            for (int position = 0; position < page.getPositionCount(); position++) {
                assertThat(valueType.getObjectValue(page.getBlock(0), position)).isEqualTo(valueOfKey.apply(key));
                assertThat(BIGINT.getLong(page.getBlock(1), position)).isEqualTo(key);
                assertThat(INTEGER.getInt(page.getBlock(2), position)).isEqualTo(key);
                assertThat(INTEGER.getInt(page.getBlock(3), position)).isEqualTo(key);
                key++;
            }
        }
        assertThat(key).isEqualTo(rowCount);
    }

    @Test
    public void testRunsWithWideVarcharColumn()
    {
        int sourceCount = 2;
        int keysCount = 50;
        int rowsPerPage = 100;
        String value = "a".repeat(1_000);
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR);
        ImmutableList.Builder<WorkProcessor<Page>> sources = ImmutableList.builder();
        long largestInputPageSize = 0;
        for (int source = 0; source < sourceCount; source++) {
            ImmutableList.Builder<Page> pages = ImmutableList.builder();
            for (long key = 0; key < keysCount; key++) {
                PageBuilder pageBuilder = new PageBuilder(types);
                for (int row = 0; row < rowsPerPage; row++) {
                    pageBuilder.declarePosition();
                    BIGINT.writeLong(pageBuilder.getBlockBuilder(0), key);
                    VARCHAR.writeSlice(pageBuilder.getBlockBuilder(1), utf8Slice(value));
                }
                Page page = pageBuilder.build();
                largestInputPageSize = max(largestInputPageSize, page.getSizeInBytes());
                pages.add(page);
            }
            sources.add(WorkProcessor.fromIterable(pages.build()));
        }

        List<Page> pages = drain(MergeSortedPages.mergeSortedPages(
                sources.build(),
                ORDERING_COMPILER.compilePageWithPositionComparator(ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_FIRST)),
                types,
                OptionalLong.empty(),
                newSimpleAggregatedMemoryContext(),
                new DriverYieldSignal()));

        assertThat(pages).hasSizeGreaterThan(1);
        long row = 0;
        for (Page page : pages) {
            assertThat(page.getSizeInBytes()).isLessThanOrEqualTo(DEFAULT_MAX_PAGE_SIZE_IN_BYTES + largestInputPageSize);
            for (int position = 0; position < page.getPositionCount(); position++) {
                assertThat(BIGINT.getLong(page.getBlock(0), position)).isEqualTo(row / (sourceCount * (long) rowsPerPage));
                assertThat(VARCHAR.getSlice(page.getBlock(1), position).toStringUtf8()).isEqualTo(value);
                row++;
            }
        }
        assertThat(row).isEqualTo((long) sourceCount * keysCount * rowsPerPage);
    }

    @Test
    public void testComparesOncePerTreeLevel()
    {
        int sourceCount = 13;
        int rowsPerSource = 100;
        Random random = new Random(42);
        ImmutableList.Builder<WorkProcessor<Page>> sources = ImmutableList.builder();
        for (int source = 0; source < sourceCount; source++) {
            BlockBuilder values = BIGINT.createBlockBuilder(null, rowsPerSource);
            random.longs(rowsPerSource).sorted().forEach(value -> BIGINT.writeLong(values, value));
            sources.add(WorkProcessor.fromIterable(ImmutableList.of(new Page(values.build()))));
        }

        PageWithPositionComparator comparator = new SimplePageWithPositionComparator(ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_FIRST), TYPE_OPERATORS_CACHE);
        AtomicLong comparisons = new AtomicLong();
        List<Page> pages = drain(MergeSortedPages.mergeSortedPages(
                sources.build(),
                (left, leftPosition, right, rightPosition) -> {
                    comparisons.incrementAndGet();
                    return comparator.compareTo(left, leftPosition, right, rightPosition);
                },
                ImmutableList.of(BIGINT),
                OptionalLong.empty(),
                newSimpleAggregatedMemoryContext(),
                new DriverYieldSignal()));

        assertThat(pages.stream().mapToInt(Page::getPositionCount).sum()).isEqualTo(sourceCount * rowsPerSource);
        // a match is played in every internal node to build the tree, then every returned row
        // is replaced and only the matches between its leaf and the root are replayed
        int treeHeight = Integer.SIZE - Integer.numberOfLeadingZeros(sourceCount - 1);
        assertThat(comparisons.get()).isLessThanOrEqualTo(sourceCount - 1 + (long) sourceCount * rowsPerSource * treeHeight);
    }

    @Test
    public void testBlockedAndYieldingSources()
    {
        List<Type> types = ImmutableList.of(INTEGER);
        SettableFuture<Void> blocked = SettableFuture.create();
        List<ProcessState<Page>> firstSource = ImmutableList.of(
                ProcessState.ofResult(rowPagesBuilder(types).row(1).row(3).buildPage()),
                ProcessState.blocked(blocked),
                ProcessState.ofResult(rowPagesBuilder(types).row(5).buildPage()),
                ProcessState.finished());
        List<ProcessState<Page>> secondSource = ImmutableList.of(
                ProcessState.yielded(),
                ProcessState.ofResult(rowPagesBuilder(types).row(2).row(4).row(6).buildPage()),
                ProcessState.finished());

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext().newAggregatedMemoryContext();
        WorkProcessor<Page> mergedPages = MergeSortedPages.mergeSortedPages(
                ImmutableList.of(processorFrom(firstSource), processorFrom(secondSource)),
                new SimplePageWithPositionComparator(types, ImmutableList.of(0), ImmutableList.of(ASC_NULLS_FIRST), TYPE_OPERATORS_CACHE),
                types,
                OptionalLong.empty(),
                memoryContext,
                new DriverYieldSignal());

        // the second source yields before its first page
        assertYields(mergedPages);

        // the first source is blocked after its first page
        assertBlocks(mergedPages);
        // the page of the second source is still being merged
        assertThat(memoryContext.getBytes()).isGreaterThan(0L);

        assertUnblocks(mergedPages, blocked);
        assertThat(mergedPages.process()).isTrue();
        assertThat(toMaterializedResult(types, ImmutableList.of(mergedPages.getResult())))
                .containsExactlyElementsOf(resultBuilder(types)
                        .row(1)
                        .row(2)
                        .row(3)
                        .row(4)
                        .row(5)
                        .row(6)
                        .build());

        assertFinishes(mergedPages);
        assertThat(memoryContext.getBytes()).isEqualTo(0L);
    }

    @Test
    @Timeout(30)
    public void testYieldSignalIsCheckedWhileMerging()
    {
        DriverYieldSignal yieldSignal = new DriverYieldSignal();
        yieldSignal.forceYieldForTesting();

        int rowCount = 10_000;
        BlockBuilder values = BIGINT.createBlockBuilder(null, rowCount);
        for (int row = 0; row < rowCount; row++) {
            BIGINT.writeLong(values, row);
        }
        WorkProcessor<Page> mergedPages = MergeSortedPages.mergeSortedPages(
                ImmutableList.of(WorkProcessor.fromIterable(ImmutableList.of(new Page(values.build())))),
                new SimplePageWithPositionComparator(ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_FIRST), TYPE_OPERATORS_CACHE),
                ImmutableList.of(BIGINT),
                OptionalLong.empty(),
                newSimpleAggregatedMemoryContext(),
                yieldSignal);

        // the signal stays on, so the merge keeps yielding, but every call after a yield makes progress
        int maxYields = rowCount / 100;
        int yields = 0;
        while (!mergedPages.process()) {
            assertThat(mergedPages.isBlocked()).isFalse();
            yields++;
            assertThat(yields).isLessThanOrEqualTo(maxYields);
        }
        assertThat(yields).isBetween(2, maxYields);
        assertThat(mergedPages.getResult().getPositionCount()).isEqualTo(rowCount);
    }

    @Test
    public void testPageBreakPredicate()
    {
        // without a custom predicate, these rows would be copied in runs and in batches
        int rowCount = 90;
        int rowsPerPage = 40;
        List<Type> types = ImmutableList.of(INTEGER, INTEGER, INTEGER, INTEGER);
        List<RowPagesBuilder> sources = ImmutableList.of(rowPagesBuilder(types), rowPagesBuilder(types));
        MaterializedResult.Builder expected = resultBuilder(types);
        for (int key = 0; key < rowCount; key++) {
            sources.get(key / 2 % sources.size()).row(key, key, key, key);
            expected.row(key, key, key, key);
        }

        List<Integer> testedKeys = new ArrayList<>();
        AtomicInteger pageRows = new AtomicInteger();
        WorkProcessor<Page> mergedPages = MergeSortedPages.mergeSortedPages(
                sources.stream()
                        .map(source -> WorkProcessor.fromIterable(source.build()))
                        .collect(toImmutableList()),
                new SimplePageWithPositionComparator(ImmutableList.of(INTEGER), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_FIRST), TYPE_OPERATORS_CACHE),
                ImmutableList.of(0, 1, 2, 3),
                types,
                (pageBuilder, page, position) -> {
                    testedKeys.add(INTEGER.getInt(page.getBlock(0), position));
                    // every preceding row of the current output page is already in the page builder
                    assertThat(pageBuilder.getPositionCount()).isEqualTo(pageRows.get());
                    boolean pageBreak = pageRows.get() == rowsPerPage;
                    if (pageBreak) {
                        pageRows.set(0);
                    }
                    pageRows.incrementAndGet();
                    return pageBreak;
                },
                true,
                newSimpleAggregatedMemoryContext(),
                new DriverYieldSignal());

        List<Page> pages = drain(mergedPages);
        assertThat(pages)
                .extracting(Page::getPositionCount)
                .containsExactly(40, 40, 10);
        assertThat(toMaterializedResult(types, pages)).containsExactlyElementsOf(expected.build());
        assertThat(testedKeys).isEqualTo(IntStream.range(0, rowCount).boxed().collect(toImmutableList()));
    }

    private static List<Page> drain(WorkProcessor<Page> mergedPages)
    {
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        while (true) {
            assertThat(mergedPages.process()).isTrue();
            if (mergedPages.isFinished()) {
                return pages.build();
            }
            pages.add(mergedPages.getResult());
        }
    }

    private static MaterializedResult mergeSortedPages(
            List<Type> types,
            List<Integer> sortChannels,
            List<SortOrder> sortOrder,
            List<List<Page>> sortedPages)
    {
        List<WorkProcessor<Page>> pageProducers = sortedPages.stream()
                .map(WorkProcessor::fromIterable)
                .collect(toImmutableList());
        List<Type> sortTypes = sortChannels.stream()
                .map(types::get)
                .collect(toImmutableList());
        PageWithPositionComparator comparator = new SimplePageWithPositionComparator(sortTypes, sortChannels, sortOrder, TYPE_OPERATORS_CACHE);

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext().newAggregatedMemoryContext();
        WorkProcessor<Page> mergedPages = MergeSortedPages.mergeSortedPages(
                pageProducers,
                comparator,
                types,
                OptionalLong.empty(),
                memoryContext,
                new DriverYieldSignal());

        assertThat(mergedPages.process()).isTrue();

        if (mergedPages.isFinished()) {
            return toMaterializedResult(types, ImmutableList.of());
        }

        Page page = mergedPages.getResult();
        assertThat(mergedPages.process()).isTrue();
        assertThat(mergedPages.isFinished()).isTrue();
        assertThat(memoryContext.getBytes()).isEqualTo(0L);

        return toMaterializedResult(types, ImmutableList.of(page));
    }
}
