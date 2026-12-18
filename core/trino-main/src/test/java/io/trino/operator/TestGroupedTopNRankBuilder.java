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
import io.trino.type.BlockTypeOperators;
import org.junit.jupiter.api.Test;

import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.RowPageBuilder.rowPageBuilder;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.block.BlockAssertions.createLongRepeatBlock;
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

public class TestGroupedTopNRankBuilder
{
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final BlockTypeOperators BLOCK_TYPE_OPERATORS = new BlockTypeOperators(TYPE_OPERATORS);
    private static final OrderingCompiler ORDERING_COMPILER = new OrderingCompiler(TYPE_OPERATORS);

    @Test
    public void testEmptyInput()
    {
        GroupedTopNBuilder groupedTopNBuilder = new GroupedTopNRankBuilder(
                ImmutableList.of(BIGINT),
                PageOrdering.comparatorOnly((_, _, _, _) -> {
                    throw new UnsupportedOperationException();
                }),
                new PageWithPositionEqualsAndHash()
                {
                    @Override
                    public boolean equals(Page left, int leftPosition, Page right, int rightPosition)
                    {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public long hashCode(Page page, int position)
                    {
                        throw new UnsupportedOperationException();
                    }
                },
                5,
                false,
                new int[0],
                new NoChannelGroupByHash());
        assertThat(groupedTopNBuilder.buildResult().hasNext()).isFalse();
    }

    @Test
    public void testSingleGroupTopN()
    {
        testSingleGroupTopN(true, false);
        testSingleGroupTopN(false, false);
        testSingleGroupTopN(true, true);
        testSingleGroupTopN(false, true);
    }

    private void testSingleGroupTopN(boolean produceRanking, boolean useCompiledPrefixes)
    {
        TypeOperators typeOperators = new TypeOperators();
        BlockTypeOperators blockTypeOperators = new BlockTypeOperators(typeOperators);
        List<Type> types = ImmutableList.of(DOUBLE);

        GroupedTopNBuilder groupedTopNBuilder = new GroupedTopNRankBuilder(
                types,
                createOrdering(ImmutableList.of(types.get(0)), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST), typeOperators, useCompiledPrefixes),
                new SimplePageWithPositionEqualsAndHash(ImmutableList.of(types.get(0)), ImmutableList.of(0), blockTypeOperators),
                3,
                produceRanking,
                new int[0],
                new NoChannelGroupByHash());

        // Expected effect: [0.2 x 1 => rank=1, 0.3 x 2 => rank=2]
        assertThat(groupedTopNBuilder.processPage(
                rowPageBuilder(types)
                        .row(0.3)
                        .row(0.3)
                        .row(0.2)
                        .build()).process()).isTrue();

        // Page should be dropped, because single value 0.4 is too large to be considered
        assertThat(groupedTopNBuilder.processPage(
                rowPageBuilder(types)
                        .row(0.4)
                        .build()).process()).isTrue();

        // Next page should cause 0.3 values to be evicted (first page will be compacted)
        // Expected effect: [0.1 x 2 => rank 1, 0.2 x 3 => rank 3]
        assertThat(groupedTopNBuilder.processPage(
                rowPageBuilder(types)
                        .row(0.1)
                        .row(0.2)
                        .row(0.3)
                        .row(0.2)
                        .row(0.1)
                        .build()).process()).isTrue();

        List<Page> output = ImmutableList.copyOf(groupedTopNBuilder.buildResult());
        assertThat(output).hasSize(1);

        List<Type> outputTypes = ImmutableList.of(DOUBLE, BIGINT);
        Page expected = rowPageBuilder(outputTypes)
                .row(0.1, 1)
                .row(0.1, 1)
                .row(0.2, 3)
                .row(0.2, 3)
                .row(0.2, 3)
                .build();
        if (!produceRanking) {
            outputTypes = outputTypes.subList(0, outputTypes.size() - 1);
            expected = dropLastColumn(expected);
        }
        assertPageEquals(outputTypes, getOnlyElement(output), expected);
    }

    @Test
    public void testMultiGroupTopN()
    {
        testMultiGroupTopN(true, false);
        testMultiGroupTopN(false, false);
        testMultiGroupTopN(true, true);
        testMultiGroupTopN(false, true);
    }

    private void testMultiGroupTopN(boolean produceRanking, boolean useCompiledPrefixes)
    {
        TypeOperators typeOperators = new TypeOperators();
        BlockTypeOperators blockTypeOperators = new BlockTypeOperators(typeOperators);
        List<Type> types = ImmutableList.of(BIGINT, DOUBLE);

        GroupByHash groupByHash = createGroupByHash(types.get(0), NOOP, typeOperators);
        GroupedTopNBuilder groupedTopNBuilder = new GroupedTopNRankBuilder(
                types,
                createOrdering(ImmutableList.of(types.get(1)), ImmutableList.of(1), ImmutableList.of(ASC_NULLS_LAST), typeOperators, useCompiledPrefixes),
                new SimplePageWithPositionEqualsAndHash(ImmutableList.of(types.get(1)), ImmutableList.of(1), blockTypeOperators),
                3,
                produceRanking,
                new int[] {0},
                groupByHash);

        // Expected effect:
        // Group 0 [0.2 x 1 => rank=1, 0.3 x 3 => rank=2]
        // Group 1 [0.2 x 1 => rank=1]
        assertThat(groupedTopNBuilder.processPage(
                rowPageBuilder(types)
                        .row(0L, 0.3)
                        .row(0L, 0.3)
                        .row(0L, 0.3)
                        .row(0L, 0.2)
                        .row(1L, 0.2)
                        .build()).process()).isTrue();

        // Page should be dropped, because all values too large to be considered
        assertThat(groupedTopNBuilder.processPage(
                rowPageBuilder(types)
                        .row(0L, 0.4)
                        .row(1L, 0.4)
                        .build()).process()).isTrue();

        // Next page should cause evict 0.3 from group 0, which should cause the first page to be compacted
        // Expected effect:
        // Group 0 [0.1 x 1 => rank=1, 0.2 x 2 => rank=2]
        // Group 1 [0.2 x 2 => rank=1, 0.3 x 2 => rank=3]
        assertThat(groupedTopNBuilder.processPage(
                rowPageBuilder(types)
                        .row(0L, 0.1)
                        .row(1L, 0.2)
                        .row(0L, 0.3)
                        .row(0L, 0.2)
                        .row(1L, 0.5)
                        .row(1L, 0.4)
                        .row(1L, 0.3)
                        .row(1L, 0.3)
                        .build()).process()).isTrue();

        List<Page> output = ImmutableList.copyOf(groupedTopNBuilder.buildResult());
        assertThat(output).hasSize(1);

        List<Type> outputTypes = ImmutableList.of(BIGINT, DOUBLE, BIGINT);
        Page expected = rowPageBuilder(outputTypes)
                .row(0, 0.1, 1)
                .row(0, 0.2, 2)
                .row(0, 0.2, 2)
                .row(1, 0.2, 1)
                .row(1, 0.2, 1)
                .row(1, 0.3, 3)
                .row(1, 0.3, 3)
                .build();

        if (!produceRanking) {
            outputTypes = outputTypes.subList(0, outputTypes.size() - 1);
            expected = dropLastColumn(expected);
        }
        assertPageEquals(outputTypes, getOnlyElement(output), expected);
    }

    @Test
    public void testYield()
    {
        TypeOperators typeOperators = new TypeOperators();
        BlockTypeOperators blockTypeOperators = new BlockTypeOperators(typeOperators);
        List<Type> types = ImmutableList.of(BIGINT, DOUBLE);
        Page input = rowPagesBuilder(types)
                .row(1L, 0.3)
                .row(1L, 0.2)
                .row(1L, 0.9)
                .row(1L, 0.1)
                .buildPage();
        input.compact();

        AtomicBoolean unblock = new AtomicBoolean();
        GroupByHash groupByHash = createGroupByHash(types.get(0), unblock::get, typeOperators);
        GroupedTopNBuilder groupedTopNBuilder = new GroupedTopNRankBuilder(
                types,
                createOrdering(ImmutableList.of(types.get(1)), ImmutableList.of(1), ImmutableList.of(ASC_NULLS_LAST), typeOperators, true),
                new SimplePageWithPositionEqualsAndHash(ImmutableList.of(types.get(1)), ImmutableList.of(1), blockTypeOperators),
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
    public void testSignedZeroPeerGroup()
    {
        // -0.0 and 0.0 compare equal, so rank TopN with N = 1 must keep both as rank 1 peers
        List<Type> types = ImmutableList.of(DOUBLE);

        GroupedTopNBuilder groupedTopNBuilder = new GroupedTopNRankBuilder(
                types,
                ORDERING_COMPILER.compilePageOrdering(types, ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST)),
                new SimplePageWithPositionEqualsAndHash(types, ImmutableList.of(0), BLOCK_TYPE_OPERATORS),
                1,
                true,
                new int[0],
                new NoChannelGroupByHash());

        assertThat(groupedTopNBuilder.processPage(rowPageBuilder(types).row(0.0).build()).process()).isTrue();
        assertThat(groupedTopNBuilder.processPage(rowPageBuilder(types).row(-0.0).build()).process()).isTrue();

        List<Page> output = ImmutableList.copyOf(groupedTopNBuilder.buildResult());
        assertThat(output).hasSize(1);
        Page result = getOnlyElement(output);
        assertThat(result.getPositionCount()).isEqualTo(2);
        assertThat(BIGINT.getLong(result.getBlock(1), 0)).isEqualTo(1L);
        assertThat(BIGINT.getLong(result.getBlock(1), 1)).isEqualTo(1L);
    }

    @Test
    public void testLowCardinalityPrefixBailOut()
    {
        List<Type> types = ImmutableList.of(VARCHAR);
        GroupedTopNBuilder groupedTopNBuilder = new GroupedTopNRankBuilder(
                types,
                ORDERING_COMPILER.compilePageOrdering(types, ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST)),
                new SimplePageWithPositionEqualsAndHash(types, ImmutableList.of(0), BLOCK_TYPE_OPERATORS),
                2,
                true,
                new int[0],
                new NoChannelGroupByHash());

        RowPagesBuilder firstPage = rowPagesBuilder(types);
        for (int i = 100; i > 80; i--) {
            firstPage.row("https://example.com/item/%04d".formatted(i));
        }
        assertThat(groupedTopNBuilder.processPage(firstPage.buildPage()).process()).isTrue();
        long sizeWithPrefixes = groupedTopNBuilder.getEstimatedSizeInBytes();

        for (int start = 80; start >= 1; start -= 20) {
            RowPagesBuilder pageBuilder = rowPagesBuilder(types);
            for (int i = start; i > Math.max(0, start - 20); i--) {
                pageBuilder.row("https://example.com/item/%04d".formatted(i));
            }
            if (start == 20) {
                pageBuilder.row("https://example.com/item/0001");
            }
            assertThat(groupedTopNBuilder.processPage(pageBuilder.buildPage()).process()).isTrue();
        }
        assertThat(groupedTopNBuilder.getEstimatedSizeInBytes()).isLessThan(sizeWithPrefixes);

        List<Page> output = ImmutableList.copyOf(groupedTopNBuilder.buildResult());
        Page expected = rowPageBuilder(VARCHAR, BIGINT)
                .row("https://example.com/item/0001", 1L)
                .row("https://example.com/item/0001", 1L)
                .build();
        assertPageEquals(ImmutableList.of(VARCHAR, BIGINT), getOnlyElement(output), expected);
    }

    @Test
    public void testExactMultiChannelPrefixDecidesTies()
    {
        List<Type> types = ImmutableList.of(BOOLEAN, TINYINT);
        PageOrdering ordering = ORDERING_COMPILER.compilePageOrdering(types, ImmutableList.of(0, 1), ImmutableList.of(ASC_NULLS_LAST, ASC_NULLS_FIRST));
        assertThat(ordering.sortKeyPrefixDecidesTies()).isTrue();

        GroupedTopNBuilder groupedTopNBuilder = new GroupedTopNRankBuilder(
                types,
                ordering,
                new SimplePageWithPositionEqualsAndHash(types, ImmutableList.of(0, 1), BLOCK_TYPE_OPERATORS),
                2,
                true,
                new int[0],
                new NoChannelGroupByHash());

        RowPagesBuilder firstPage = rowPagesBuilder(types);
        for (int i = 0; i < 20; i++) {
            firstPage.row(true, (byte) 2);
        }
        assertThat(groupedTopNBuilder.processPage(firstPage.buildPage()).process()).isTrue();
        long sizeAfterFirstPage = groupedTopNBuilder.getEstimatedSizeInBytes();

        RowPagesBuilder secondPage = rowPagesBuilder(types);
        for (int i = 0; i < 80; i++) {
            secondPage.row(i % 2 == 0, (byte) (i % 3));
        }
        secondPage.row(false, null);
        secondPage.row(false, null);
        assertThat(groupedTopNBuilder.processPage(secondPage.buildPage()).process()).isTrue();
        assertThat(groupedTopNBuilder.getEstimatedSizeInBytes()).isGreaterThanOrEqualTo(sizeAfterFirstPage);

        List<Page> output = ImmutableList.copyOf(groupedTopNBuilder.buildResult());
        Page expected = rowPageBuilder(BOOLEAN, TINYINT, BIGINT)
                .row(false, null, 1L)
                .row(false, null, 1L)
                .build();
        assertPageEquals(ImmutableList.of(BOOLEAN, TINYINT, BIGINT), getOnlyElement(output), expected);
    }

    @Test
    public void testEstimatedSizeCountsOutputBuffers()
    {
        // All rows tie for rank 1, so despite the limit of 1 the builder drains a row ID and a rank for every row
        int rowCount = 10_000;
        List<Type> types = ImmutableList.of(BIGINT);
        GroupedTopNBuilder groupedTopNBuilder = new GroupedTopNRankBuilder(
                types,
                ORDERING_COMPILER.compilePageOrdering(types, ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST)),
                new SimplePageWithPositionEqualsAndHash(types, ImmutableList.of(0), BLOCK_TYPE_OPERATORS),
                1,
                true,
                new int[0],
                new NoChannelGroupByHash());
        assertThat(groupedTopNBuilder.processPage(new Page(createLongRepeatBlock(0, rowCount))).process()).isTrue();

        Iterator<Page> output = groupedTopNBuilder.buildResult();
        Page page = output.next();
        assertThat(page.getPositionCount()).isEqualTo(rowCount);
        long sizeWhileProducingOutput = groupedTopNBuilder.getEstimatedSizeInBytes();
        assertThat(output.hasNext()).isFalse();

        // The estimate drops by the drained row IDs and ranks, and never counted the page handed to the caller
        long drainedBytes = 2L * rowCount * Long.BYTES;
        assertThat(sizeWhileProducingOutput - groupedTopNBuilder.getEstimatedSizeInBytes())
                .isGreaterThanOrEqualTo(drainedBytes)
                .isLessThan(drainedBytes + page.getRetainedSizeInBytes());
    }

    private static PageOrdering createOrdering(
            List<Type> sortTypes,
            List<Integer> sortChannels,
            List<SortOrder> sortOrders,
            TypeOperators typeOperators,
            boolean useCompiledPrefixes)
    {
        if (useCompiledPrefixes) {
            return ORDERING_COMPILER.compilePageOrdering(sortTypes, sortChannels, sortOrders);
        }
        return PageOrdering.comparatorOnly(new SimplePageWithPositionComparator(sortTypes, sortChannels, sortOrders, typeOperators));
    }

    private GroupByHash createGroupByHash(Type partitionType, UpdateMemory updateMemory, TypeOperators typeOperators)
    {
        return GroupByHash.createGroupByHash(
                ImmutableList.of(partitionType),
                GroupByHash.shouldCacheHashValue(false, ImmutableList.of(partitionType)),
                1,
                false,
                new FlatHashStrategyCompiler(typeOperators, new NullSafeHashCompiler(typeOperators)),
                updateMemory);
    }

    private static Page dropLastColumn(Page page)
    {
        checkArgument(page.getChannelCount() > 0);
        return page.getColumns(IntStream.range(0, page.getChannelCount() - 1).toArray());
    }
}
