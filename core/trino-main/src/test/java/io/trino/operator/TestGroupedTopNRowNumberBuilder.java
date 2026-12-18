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
import io.trino.RowPagesBuilder;
import io.trino.spi.Page;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.OrderingCompiler;
import org.junit.jupiter.api.Test;

import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.operator.UpdateMemory.NOOP;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_FIRST;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;

public class TestGroupedTopNRowNumberBuilder
{
    private static final TypeOperators TYPE_OPERATORS_CACHE = new TypeOperators();
    private static final OrderingCompiler ORDERING_COMPILER = new OrderingCompiler(TYPE_OPERATORS_CACHE);

    @Test
    public void testEmptyInput()
    {
        GroupedTopNBuilder groupedTopNBuilder = new GroupedTopNRowNumberBuilder(
                ImmutableList.of(BIGINT),
                PageOrdering.comparatorOnly((_, _, _, _) -> {
                    throw new UnsupportedOperationException();
                }),
                5,
                false,
                new int[0],
                new NoChannelGroupByHash());
        assertThat(groupedTopNBuilder.buildResult().hasNext()).isFalse();
    }

    @Test
    public void testMultiGroupTopN()
    {
        testMultiGroupTopN(true, false);
        testMultiGroupTopN(false, false);
        testMultiGroupTopN(true, true);
        testMultiGroupTopN(false, true);
    }

    private void testMultiGroupTopN(boolean produceRowNumbers, boolean useCompiledPrefixes)
    {
        List<Type> types = ImmutableList.of(BIGINT, DOUBLE);
        List<Page> input = rowPagesBuilder(types)
                .row(1L, 0.3)
                .row(2L, 0.2)
                .row(3L, 0.9)
                .row(3L, 0.1)
                .pageBreak()
                .row(1L, 0.4)
                .pageBreak()
                .row(1L, 0.5)
                .row(1L, 0.6)
                .row(4L, 0.6)
                .row(2L, 0.8)
                .row(2L, 0.7)
                .pageBreak()
                .row(2L, 0.9)
                .build();

        for (Page page : input) {
            page.compact();
        }

        GroupByHash groupByHash = createGroupByHash(ImmutableList.of(types.get(0)), NOOP);
        GroupedTopNBuilder groupedTopNBuilder = new GroupedTopNRowNumberBuilder(
                types,
                createOrdering(ImmutableList.of(types.get(1)), ImmutableList.of(1), ImmutableList.of(ASC_NULLS_LAST), useCompiledPrefixes),
                2,
                produceRowNumbers,
                new int[] {0},
                groupByHash);

        // add 4 rows for the first page and created three heaps with 1, 1, 2 rows respectively
        assertThat(groupedTopNBuilder.processPage(input.get(0)).process()).isTrue();

        // add 1 row for the second page and the three heaps become 2, 1, 2 rows respectively
        assertThat(groupedTopNBuilder.processPage(input.get(1)).process()).isTrue();

        // add 2 new rows for the third page (which will be compacted into two rows only) and we have four heaps with 2, 2, 2, 1 rows respectively
        assertThat(groupedTopNBuilder.processPage(input.get(2)).process()).isTrue();

        // the last page will be discarded
        assertThat(groupedTopNBuilder.processPage(input.get(3)).process()).isTrue();

        List<Page> output = ImmutableList.copyOf(groupedTopNBuilder.buildResult());
        assertThat(output).hasSize(1);

        Page expected = rowPagesBuilder(BIGINT, DOUBLE, BIGINT)
                .row(1L, 0.3, 1)
                .row(1L, 0.4, 2)
                .row(2L, 0.2, 1)
                .row(2L, 0.7, 2)
                .row(3L, 0.1, 1)
                .row(3L, 0.9, 2)
                .row(4L, 0.6, 1)
                .buildPage();
        if (produceRowNumbers) {
            assertPageEquals(ImmutableList.of(BIGINT, DOUBLE, BIGINT), getOnlyElement(output), expected);
        }
        else {
            assertPageEquals(types, getOnlyElement(output), new Page(expected.getBlock(0), expected.getBlock(1)));
        }
    }

    @Test
    public void testSingleGroupTopN()
    {
        testSingleGroupTopN(true, false);
        testSingleGroupTopN(false, false);
        testSingleGroupTopN(true, true);
        testSingleGroupTopN(false, true);
    }

    private void testSingleGroupTopN(boolean produceRowNumbers, boolean useCompiledPrefixes)
    {
        List<Type> types = ImmutableList.of(BIGINT, DOUBLE);
        List<Page> input = rowPagesBuilder(types)
                .row(1L, 0.3)
                .row(2L, 0.2)
                .row(3L, 0.9)
                .row(3L, 0.1)
                .pageBreak()
                .row(1L, 0.4)
                .pageBreak()
                .row(1L, 0.5)
                .row(1L, 0.6)
                .row(4L, 0.6)
                .row(2L, 0.8)
                .row(2L, 0.7)
                .pageBreak()
                .row(2L, 0.9)
                .build();

        for (Page page : input) {
            page.compact();
        }

        GroupedTopNBuilder groupedTopNBuilder = new GroupedTopNRowNumberBuilder(
                types,
                createOrdering(ImmutableList.of(types.get(1)), ImmutableList.of(1), ImmutableList.of(ASC_NULLS_LAST), useCompiledPrefixes),
                5,
                produceRowNumbers,
                new int[0],
                new NoChannelGroupByHash());

        // add 4 rows for the first page and created a single heap with 4 rows
        assertThat(groupedTopNBuilder.processPage(input.get(0)).process()).isTrue();

        // add 1 row for the second page and the heap is with 5 rows
        assertThat(groupedTopNBuilder.processPage(input.get(1)).process()).isTrue();

        // update 1 new row from the third page (which will be compacted into a single row only)
        assertThat(groupedTopNBuilder.processPage(input.get(2)).process()).isTrue();

        // the last page will be discarded
        assertThat(groupedTopNBuilder.processPage(input.get(3)).process()).isTrue();

        List<Page> output = ImmutableList.copyOf(groupedTopNBuilder.buildResult());
        assertThat(output).hasSize(1);

        Page expected = rowPagesBuilder(BIGINT, DOUBLE, BIGINT)
                .row(3L, 0.1, 1)
                .row(2L, 0.2, 2)
                .row(1L, 0.3, 3)
                .row(1L, 0.4, 4)
                .row(1L, 0.5, 5)
                .buildPage();
        if (produceRowNumbers) {
            assertPageEquals(ImmutableList.of(BIGINT, DOUBLE, BIGINT), getOnlyElement(output), expected);
        }
        else {
            assertPageEquals(types, getOnlyElement(output), new Page(expected.getBlock(0), expected.getBlock(1)));
        }
    }

    @Test
    public void testYield()
    {
        List<Type> types = ImmutableList.of(BIGINT, DOUBLE);
        Page input = rowPagesBuilder(types)
                .row(1L, 0.3)
                .row(1L, 0.2)
                .row(1L, 0.9)
                .row(1L, 0.1)
                .buildPage();
        input.compact();

        AtomicBoolean unblock = new AtomicBoolean();
        GroupByHash groupByHash = createGroupByHash(ImmutableList.of(types.get(0)), unblock::get);
        GroupedTopNBuilder groupedTopNBuilder = new GroupedTopNRowNumberBuilder(
                types,
                createOrdering(ImmutableList.of(types.get(1)), ImmutableList.of(1), ImmutableList.of(ASC_NULLS_LAST), true),
                5,
                false,
                new int[] {0},
                groupByHash);

        Work<?> work = groupedTopNBuilder.processPage(input);
        assertThat(work.process()).isFalse();
        assertThat(work.process()).isFalse();
        unblock.set(true);
        assertThat(work.process()).isTrue();
        List<Page> output = ImmutableList.copyOf(groupedTopNBuilder.buildResult());

        Page expected = rowPagesBuilder(types)
                .row(1L, 0.1)
                .row(1L, 0.2)
                .row(1L, 0.3)
                .row(1L, 0.9)
                .buildPage();
        assertPageEquals(types, getOnlyElement(output), expected);
    }

    @Test
    public void testLowCardinalityPrefixBailOut()
    {
        // All keys share the first 8 bytes; feed small pages so the heap is populated before the
        // cross-page sample reaches 64 keys and triggers bail-out
        List<Type> types = ImmutableList.of(VARCHAR, BIGINT);
        GroupedTopNBuilder groupedTopNBuilder = new GroupedTopNRowNumberBuilder(
                types,
                ORDERING_COMPILER.compilePageOrdering(ImmutableList.of(VARCHAR), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST)),
                3,
                false,
                new int[0],
                new NoChannelGroupByHash());

        RowPagesBuilder firstPage = rowPagesBuilder(types);
        for (int i = 100; i > 80; i--) {
            firstPage.row("https://example.com/item/%04d".formatted(i), (long) i);
        }
        assertThat(groupedTopNBuilder.processPage(firstPage.buildPage()).process()).isTrue();
        long sizeWithPrefixes = groupedTopNBuilder.getEstimatedSizeInBytes();

        for (int start = 80; start >= 1; start -= 20) {
            RowPagesBuilder pageBuilder = rowPagesBuilder(types);
            for (int i = start; i > Math.max(0, start - 20); i--) {
                pageBuilder.row("https://example.com/item/%04d".formatted(i), (long) i);
            }
            assertThat(groupedTopNBuilder.processPage(pageBuilder.buildPage()).process()).isTrue();
        }
        assertThat(groupedTopNBuilder.getEstimatedSizeInBytes()).isLessThan(sizeWithPrefixes);

        List<Page> output = ImmutableList.copyOf(groupedTopNBuilder.buildResult());
        Page expected = rowPagesBuilder(types)
                .row("https://example.com/item/0001", 1L)
                .row("https://example.com/item/0002", 2L)
                .row("https://example.com/item/0003", 3L)
                .buildPage();
        assertPageEquals(types, getOnlyElement(output), expected);
    }

    @Test
    public void testExactMultiChannelPrefixDecidesTies()
    {
        List<Type> types = ImmutableList.of(BOOLEAN, TINYINT);
        PageOrdering ordering = ORDERING_COMPILER.compilePageOrdering(types, ImmutableList.of(0, 1), ImmutableList.of(ASC_NULLS_LAST, ASC_NULLS_FIRST));
        assertThat(ordering.sortKeyPrefixDecidesTies()).isTrue();

        RowPagesBuilder firstPage = rowPagesBuilder(types);
        for (int i = 0; i < 20; i++) {
            firstPage.row(true, (byte) 2);
        }
        RowPagesBuilder secondPage = rowPagesBuilder(types);
        for (int i = 0; i < 80; i++) {
            secondPage.row(i % 2 == 0, (byte) (i % 3));
        }
        secondPage.row(false, null);

        GroupedTopNBuilder groupedTopNBuilder = new GroupedTopNRowNumberBuilder(
                types,
                ordering,
                3,
                false,
                new int[0],
                new NoChannelGroupByHash());
        assertThat(groupedTopNBuilder.processPage(firstPage.buildPage()).process()).isTrue();
        long sizeAfterFirstPage = groupedTopNBuilder.getEstimatedSizeInBytes();
        assertThat(groupedTopNBuilder.processPage(secondPage.buildPage()).process()).isTrue();
        // Low-cardinality exact prefixes stay enabled and are not dropped
        assertThat(groupedTopNBuilder.getEstimatedSizeInBytes()).isGreaterThanOrEqualTo(sizeAfterFirstPage);

        List<Page> output = ImmutableList.copyOf(groupedTopNBuilder.buildResult());
        Page expected = rowPagesBuilder(types)
                .row(false, null)
                .row(false, (byte) 0)
                .row(false, (byte) 0)
                .buildPage();
        assertPageEquals(types, getOnlyElement(output), expected);
    }

    @Test
    public void testEstimatedSizeCountsOutputBuffers()
    {
        // The limit covers the whole group, so the builder drains a row ID for every row
        int rowCount = 10_000;
        List<Type> types = ImmutableList.of(BIGINT);
        GroupedTopNBuilder groupedTopNBuilder = new GroupedTopNRowNumberBuilder(
                types,
                ORDERING_COMPILER.compilePageOrdering(types, ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST)),
                rowCount,
                true,
                new int[0],
                new NoChannelGroupByHash());
        assertThat(groupedTopNBuilder.processPage(new Page(createLongSequenceBlock(0, rowCount))).process()).isTrue();

        Iterator<Page> output = groupedTopNBuilder.buildResult();
        Page page = output.next();
        assertThat(page.getPositionCount()).isEqualTo(rowCount);
        long sizeWhileProducingOutput = groupedTopNBuilder.getEstimatedSizeInBytes();
        assertThat(output.hasNext()).isFalse();

        // The estimate drops by the drained row IDs, and never counted the page handed to the caller
        long drainedBytes = (long) rowCount * Long.BYTES;
        assertThat(sizeWhileProducingOutput - groupedTopNBuilder.getEstimatedSizeInBytes())
                .isGreaterThanOrEqualTo(drainedBytes)
                .isLessThan(drainedBytes + page.getRetainedSizeInBytes());
    }

    private static PageOrdering createOrdering(List<Type> sortTypes, List<Integer> sortChannels, List<SortOrder> sortOrders, boolean useCompiledPrefixes)
    {
        if (useCompiledPrefixes) {
            return ORDERING_COMPILER.compilePageOrdering(sortTypes, sortChannels, sortOrders);
        }
        return PageOrdering.comparatorOnly(new SimplePageWithPositionComparator(sortTypes, sortChannels, sortOrders, TYPE_OPERATORS_CACHE));
    }

    private static GroupByHash createGroupByHash(List<Type> partitionTypes, UpdateMemory updateMemory)
    {
        return GroupByHash.createGroupByHash(
                partitionTypes,
                GroupByHash.shouldCacheHashValue(false, partitionTypes),
                1,
                false,
                new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators())),
                updateMemory);
    }
}
