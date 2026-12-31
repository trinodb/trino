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
package io.trino.sql.gen;

import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.InterpretedPageSortKeyPrefixFiller;
import io.trino.operator.InterpretedSortKeyPrefixFiller;
import io.trino.operator.PageOrdering;
import io.trino.operator.PageSortKeyPrefixFiller;
import io.trino.operator.PageWithPositionComparator;
import io.trino.operator.PagesIndex;
import io.trino.operator.PagesIndexComparator;
import io.trino.operator.PagesIndexOrdering;
import io.trino.operator.SimplePageWithPositionComparator;
import io.trino.operator.SimplePagesIndexComparator;
import io.trino.operator.SortKeyPrefixFiller;
import io.trino.operator.SortKeyPrefixFiller.SortKeyPrefixLayout;
import io.trino.spi.Page;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.SimplePageWithPositionComparator.nullSortKeyPrefix;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_FIRST;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_FIRST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_LAST;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;

class TestOrderingCompiler
{
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();

    @Test
    void testSingleKeySortOrdersAndNulls()
    {
        Page page = new Page(longBlock(null, 1L, 2L));
        for (SortOrder sortOrder : SortOrder.values()) {
            OrderingCompiler compiler = new OrderingCompiler(TYPE_OPERATORS);
            PageWithPositionComparator pageComparator = compiler.compilePageWithPositionComparator(
                    List.of(BIGINT),
                    List.of(0),
                    List.of(sortOrder));
            assertThat(pageComparator).isNotInstanceOf(SimplePageWithPositionComparator.class);
            PagesIndexComparator pagesIndexComparator = compiler.internalCompilePagesIndexOrdering(
                            List.of(BIGINT),
                            List.of(0),
                            List.of(sortOrder))
                    .getComparator();
            assertThat(pagesIndexComparator).isNotInstanceOf(SimplePagesIndexComparator.class);
            PagesIndex pagesIndex = pagesIndex(List.of(BIGINT), page);

            int expectedNullToValue = sortOrder.isNullsFirst() ? -1 : 1;
            int expectedOneToTwo = sortOrder.isAscending() ? -1 : 1;
            assertComparison(pageComparator.compareTo(page, 0, page, 1), expectedNullToValue);
            assertComparison(pageComparator.compareTo(page, 1, page, 2), expectedOneToTwo);
            assertComparison(pageComparator.compareTo(page, 1, page, 1), 0);
            assertComparison(pagesIndexComparator.compareTo(pagesIndex, 0, 1), expectedNullToValue);
            assertComparison(pagesIndexComparator.compareTo(pagesIndex, 1, 2), expectedOneToTwo);
            assertComparison(pagesIndexComparator.compareTo(pagesIndex, 1, 1), 0);
        }
    }

    @Test
    void testMultipleKeysAndChannelOrder()
    {
        Page page = new Page(
                longBlock(10L, 20L, 10L),
                longBlock(7L, 7L, 8L));
        OrderingCompiler compiler = new OrderingCompiler(TYPE_OPERATORS);
        List<Integer> sortChannels = List.of(1, 0);
        List<SortOrder> sortOrders = List.of(ASC_NULLS_LAST, DESC_NULLS_FIRST);
        PageWithPositionComparator pageComparator = compiler.compilePageWithPositionComparator(
                List.of(BIGINT, BIGINT),
                sortChannels,
                sortOrders);
        assertThat(pageComparator).isNotInstanceOf(SimplePageWithPositionComparator.class);
        PagesIndexComparator pagesIndexComparator = compiler.internalCompilePagesIndexOrdering(
                        List.of(BIGINT, BIGINT),
                        sortChannels,
                        sortOrders)
                .getComparator();
        assertThat(pagesIndexComparator).isNotInstanceOf(SimplePagesIndexComparator.class);
        PagesIndex pagesIndex = pagesIndex(List.of(BIGINT, BIGINT), page);

        assertComparison(pageComparator.compareTo(page, 0, page, 1), 1);
        assertComparison(pageComparator.compareTo(page, 1, page, 2), -1);
        assertComparison(pagesIndexComparator.compareTo(pagesIndex, 0, 1), 1);
        assertComparison(pagesIndexComparator.compareTo(pagesIndex, 1, 2), -1);
    }

    @Test
    void testEmptyOrdering()
    {
        OrderingCompiler compiler = new OrderingCompiler(TYPE_OPERATORS);
        Page page = new Page(1);

        PageWithPositionComparator pageComparator = compiler.compilePageWithPositionComparator(List.of(), List.of(), List.of());
        assertThat(pageComparator.compareTo(page, 0, page, 0)).isZero();
        assertThat(pageComparator.sortKeyPrefix(page, 0)).isZero();

        PagesIndexOrdering pagesIndexOrdering = compiler.internalCompilePagesIndexOrdering(List.of(), List.of(), List.of());
        assertThat(pagesIndexOrdering.getComparator().compareTo(pagesIndex(List.of(), page), 0, 0)).isZero();

        PageOrdering pageOrdering = compiler.compilePageOrdering(List.of(), List.of(), List.of());
        assertThat(pageOrdering.hasSortKeyPrefixes()).isFalse();
        assertThat(pageOrdering.sortKeyPrefixDecidesTies()).isFalse();
        assertThat(pageOrdering.getComparator().compareTo(page, 0, page, 0)).isZero();
    }

    @Test
    void testCachesOwnKeysAndReuseGeneratedInstances()
    {
        OrderingCompiler firstCompiler = new OrderingCompiler(TYPE_OPERATORS);
        OrderingCompiler secondCompiler = new OrderingCompiler(TYPE_OPERATORS);
        List<Type> types = new ArrayList<>(List.of(BIGINT));
        List<Integer> channels = new ArrayList<>(List.of(0));
        List<SortOrder> orders = new ArrayList<>(List.of(ASC_NULLS_FIRST));

        PagesIndexOrdering ordering = firstCompiler.compilePagesIndexOrdering(types, channels, orders);
        PageWithPositionComparator pageComparator = firstCompiler.compilePageWithPositionComparator(types, channels, orders);
        PageOrdering pageOrdering = firstCompiler.compilePageOrdering(types, channels, orders);
        types.clear();
        channels.clear();
        orders.clear();

        assertThat(firstCompiler.compilePagesIndexOrdering(List.of(BIGINT), List.of(0), List.of(ASC_NULLS_FIRST)))
                .isSameAs(ordering)
                .isNotSameAs(secondCompiler.compilePagesIndexOrdering(List.of(BIGINT), List.of(0), List.of(ASC_NULLS_FIRST)));
        assertThat(firstCompiler.compilePageWithPositionComparator(List.of(BIGINT), List.of(0), List.of(ASC_NULLS_FIRST)))
                .isSameAs(pageComparator)
                .isNotSameAs(secondCompiler.compilePageWithPositionComparator(List.of(BIGINT), List.of(0), List.of(ASC_NULLS_FIRST)));
        assertThat(firstCompiler.compilePageOrdering(List.of(BIGINT), List.of(0), List.of(ASC_NULLS_FIRST)))
                .isSameAs(pageOrdering)
                .isNotSameAs(secondCompiler.compilePageOrdering(List.of(BIGINT), List.of(0), List.of(ASC_NULLS_FIRST)));
        assertThat(pageOrdering.getComparator()).isSameAs(pageComparator);

        assertThat(firstCompiler.getPagesIndexOrderingsStats().getRequestCount()).isEqualTo(2);
        assertThat(firstCompiler.getPagesIndexOrderingsStats().getLoadCount()).isEqualTo(1);
        assertThat(firstCompiler.getPageOrderingsStats().getRequestCount()).isEqualTo(2);
        assertThat(firstCompiler.getPageOrderingsStats().getLoadCount()).isEqualTo(1);
        // 2 direct requests + 1 internal lookup during the single compilePageOrdering load
        assertThat(firstCompiler.getPageWithPositionsComparatorsStats().getRequestCount()).isEqualTo(3);
        assertThat(firstCompiler.getPageWithPositionsComparatorsStats().getLoadCount()).isEqualTo(1);
    }

    @Test
    void testPageWithPositionComparatorSortKeyPrefix()
    {
        OrderingCompiler compiler = new OrderingCompiler(TYPE_OPERATORS);
        Page longPage = new Page(longBlock(null, Long.MIN_VALUE, -1L, 0L, 1L, Long.MAX_VALUE));
        Page stringPage = new Page(varcharBlock(null, "", "a", "ab", "b"));

        for (SortOrder sortOrder : SortOrder.values()) {
            PageWithPositionComparator compiledLong = compiler.compilePageWithPositionComparator(
                    List.of(BIGINT),
                    List.of(0),
                    List.of(sortOrder));
            PageWithPositionComparator interpretedLong = new SimplePageWithPositionComparator(
                    List.of(BIGINT),
                    List.of(0),
                    List.of(sortOrder),
                    TYPE_OPERATORS);

            assertThat(compiledLong.sortKeyPrefix(longPage, 0)).isEqualTo(nullSortKeyPrefix(sortOrder));
            for (int position = 0; position < longPage.getPositionCount(); position++) {
                assertThat(compiledLong.sortKeyPrefix(longPage, position))
                        .isEqualTo(interpretedLong.sortKeyPrefix(longPage, position));
            }
            for (int left = 0; left < longPage.getPositionCount(); left++) {
                for (int right = 0; right < longPage.getPositionCount(); right++) {
                    int prefixCompare = Long.compare(compiledLong.sortKeyPrefix(longPage, left), compiledLong.sortKeyPrefix(longPage, right));
                    if (prefixCompare != 0) {
                        assertComparison(prefixCompare, compiledLong.compareTo(longPage, left, longPage, right));
                    }
                }
            }

            PageWithPositionComparator compiledVarchar = compiler.compilePageWithPositionComparator(
                    List.of(VARCHAR),
                    List.of(0),
                    List.of(sortOrder));
            PageWithPositionComparator interpretedVarchar = new SimplePageWithPositionComparator(
                    List.of(VARCHAR),
                    List.of(0),
                    List.of(sortOrder),
                    TYPE_OPERATORS);
            for (int position = 0; position < stringPage.getPositionCount(); position++) {
                assertThat(compiledVarchar.sortKeyPrefix(stringPage, position))
                        .isEqualTo(interpretedVarchar.sortKeyPrefix(stringPage, position));
            }
        }

        ArrayType arrayType = new ArrayType(BIGINT);
        ArrayBlockBuilder arrayBuilder = arrayType.createBlockBuilder(null, 2);
        arrayBuilder.buildEntry(elementBuilder -> BIGINT.writeLong(elementBuilder, 1L));
        arrayBuilder.appendNull();
        Page arrayPage = new Page(arrayBuilder.build());
        PageWithPositionComparator arrayComparator = compiler.compilePageWithPositionComparator(
                List.of(arrayType),
                List.of(0),
                List.of(ASC_NULLS_FIRST));
        assertThat(arrayComparator.sortKeyPrefix(arrayPage, 0)).isZero();
        assertThat(arrayComparator.sortKeyPrefix(arrayPage, 1)).isZero();
    }

    @Test
    void testCompilePageOrdering()
    {
        OrderingCompiler compiler = new OrderingCompiler(TYPE_OPERATORS);

        // Single BIGINT channel uses 64 bits with colliding nulls -> cannot decide ties unconditionally
        PageOrdering singleBigint = compiler.compilePageOrdering(
                List.of(BIGINT),
                List.of(0),
                List.of(ASC_NULLS_FIRST));
        assertThat(singleBigint.hasSortKeyPrefixes()).isTrue();
        assertThat(singleBigint.sortKeyPrefixDecidesTies()).isFalse();

        Page bigintPage = new Page(longBlock(null, Long.MIN_VALUE, -5L, 0L, 5L, Long.MAX_VALUE));
        long[] bigintPrefixes = new long[bigintPage.getPositionCount()];
        singleBigint.fillSortKeyPrefixes(bigintPage, bigintPrefixes);
        for (int left = 0; left < bigintPage.getPositionCount(); left++) {
            for (int right = 0; right < bigintPage.getPositionCount(); right++) {
                int prefixCompare = Long.compareUnsigned(bigintPrefixes[left], bigintPrefixes[right]);
                if (prefixCompare != 0) {
                    assertComparison(prefixCompare, singleBigint.getComparator().compareTo(bigintPage, left, bigintPage, right));
                }
            }
        }

        // Two SMALLINT channels pack into 34 bits with null indicator bits -> exact and decides ties
        PageOrdering twoSmallints = compiler.compilePageOrdering(
                List.of(SMALLINT, SMALLINT),
                List.of(0, 1),
                List.of(DESC_NULLS_FIRST, ASC_NULLS_LAST));
        assertThat(twoSmallints.hasSortKeyPrefixes()).isTrue();
        assertThat(twoSmallints.sortKeyPrefixDecidesTies()).isTrue();

        Page smallintPage = new Page(
                smallintBlock(null, null, Short.MIN_VALUE, (short) 0, (short) 0, Short.MAX_VALUE),
                smallintBlock(null, (short) 1, (short) 5, null, (short) -3, (short) 7));
        long[] smallintPrefixes = new long[smallintPage.getPositionCount()];
        twoSmallints.fillSortKeyPrefixes(smallintPage, smallintPrefixes);
        for (int left = 0; left < smallintPage.getPositionCount(); left++) {
            for (int right = 0; right < smallintPage.getPositionCount(); right++) {
                int prefixCompare = Long.compareUnsigned(smallintPrefixes[left], smallintPrefixes[right]);
                int comparatorCompare = twoSmallints.getComparator().compareTo(smallintPage, left, smallintPage, right);
                assertComparison(prefixCompare, comparatorCompare);
            }
        }

        // Unsupported prefix type yields comparator-only ordering
        ArrayType arrayType = new ArrayType(BIGINT);
        PageOrdering unsupported = compiler.compilePageOrdering(
                List.of(arrayType),
                List.of(0),
                List.of(ASC_NULLS_LAST));
        assertThat(unsupported.hasSortKeyPrefixes()).isFalse();
        assertThat(unsupported.sortKeyPrefixDecidesTies()).isFalse();
    }

    @Test
    void testCompiledSortKeyPrefixFillersAndCollidingNulls()
    {
        OrderingCompiler compiler = new OrderingCompiler(TYPE_OPERATORS);
        Page singlePage = new Page(longBlock(Long.MIN_VALUE, -1L, 0L, 42L, Long.MAX_VALUE, null));
        PagesIndex singleIndex = pagesIndex(List.of(BIGINT), singlePage);

        // Single-field layout without null indicator bit (collideNullsWithValues == true)
        for (SortOrder sortOrder : SortOrder.values()) {
            SortKeyPrefixLayout layout = new SortKeyPrefixLayout(0, sortOrder, 64, false, 0);
            MethodHandle operator = TYPE_OPERATORS.getSortKeyPrefixOperator(BIGINT, sortOrder, simpleConvention(FAIL_ON_NULL, BLOCK_POSITION_NOT_NULL));

            SortKeyPrefixFiller compiledIndexFiller = compiler.sortKeyPrefixFiller(BIGINT, layout);
            assertThat(compiledIndexFiller).isNotInstanceOf(InterpretedSortKeyPrefixFiller.class);
            SortKeyPrefixFiller interpretedIndexFiller = new InterpretedSortKeyPrefixFiller(operator, layout);

            // Range without null: collidingNulls must be false
            long[] compiledNonNullKeys = new long[7];
            long[] interpretedNonNullKeys = new long[7];
            assertThat(compiledIndexFiller.fill(singleIndex, 0, 5, compiledNonNullKeys, 2)).isFalse();
            assertThat(interpretedIndexFiller.fill(singleIndex, 0, 5, interpretedNonNullKeys, 2)).isFalse();
            assertThat(compiledNonNullKeys).isEqualTo(interpretedNonNullKeys);

            // Range including null at position 5: collidingNulls must be true
            long[] compiledWithNullKeys = new long[4];
            long[] interpretedWithNullKeys = new long[4];
            assertThat(compiledIndexFiller.fill(singleIndex, 3, 6, compiledWithNullKeys, 1)).isTrue();
            assertThat(interpretedIndexFiller.fill(singleIndex, 3, 6, interpretedWithNullKeys, 1)).isTrue();
            assertThat(compiledWithNullKeys).isEqualTo(interpretedWithNullKeys);

            PageSortKeyPrefixFiller compiledPageFiller = compiler.pageSortKeyPrefixFiller(BIGINT, layout);
            assertThat(compiledPageFiller).isNotInstanceOf(InterpretedPageSortKeyPrefixFiller.class);
            PageSortKeyPrefixFiller interpretedPageFiller = new InterpretedPageSortKeyPrefixFiller(operator, layout);

            long[] compiledPageKeys = new long[singlePage.getPositionCount()];
            long[] interpretedPageKeys = new long[singlePage.getPositionCount()];
            compiledPageFiller.fill(singlePage, compiledPageKeys);
            interpretedPageFiller.fill(singlePage, interpretedPageKeys);
            assertThat(compiledPageKeys).isEqualTo(interpretedPageKeys);
        }

        // Multi-field layout with null indicator bits (exercises extractShift, valueBase, shift, descending)
        Page compositePage = new Page(
                smallintBlock(null, Short.MIN_VALUE, (short) -1, (short) 0, Short.MAX_VALUE),
                smallintBlock((short) 1, null, (short) 0, (short) 5, Short.MIN_VALUE));
        PagesIndex compositeIndex = pagesIndex(List.of(SMALLINT, SMALLINT), compositePage);

        for (SortOrder firstOrder : SortOrder.values()) {
            for (SortOrder secondOrder : List.of(ASC_NULLS_FIRST, DESC_NULLS_LAST)) {
                SortKeyPrefixLayout firstLayout = new SortKeyPrefixLayout(0, firstOrder, 16, true, 47);
                SortKeyPrefixLayout secondLayout = new SortKeyPrefixLayout(1, secondOrder, 16, true, 30);

                SortKeyPrefixFiller compiledFirst = compiler.sortKeyPrefixFiller(SMALLINT, firstLayout);
                SortKeyPrefixFiller compiledSecond = compiler.sortKeyPrefixFiller(SMALLINT, secondLayout);
                assertThat(compiledFirst).isNotInstanceOf(InterpretedSortKeyPrefixFiller.class);
                assertThat(compiledSecond).isNotInstanceOf(InterpretedSortKeyPrefixFiller.class);

                MethodHandle firstOp = TYPE_OPERATORS.getSortKeyPrefixOperator(SMALLINT, firstOrder, simpleConvention(FAIL_ON_NULL, BLOCK_POSITION_NOT_NULL));
                MethodHandle secondOp = TYPE_OPERATORS.getSortKeyPrefixOperator(SMALLINT, secondOrder, simpleConvention(FAIL_ON_NULL, BLOCK_POSITION_NOT_NULL));
                SortKeyPrefixFiller interpretedFirst = new InterpretedSortKeyPrefixFiller(firstOp, firstLayout);
                SortKeyPrefixFiller interpretedSecond = new InterpretedSortKeyPrefixFiller(secondOp, secondLayout);

                long[] compiledKeys = new long[compositePage.getPositionCount()];
                long[] interpretedKeys = new long[compositePage.getPositionCount()];
                // Null indicator bit prevents null collisions, so fill must return false even with nulls present
                assertThat(compiledFirst.fill(compositeIndex, 0, compositePage.getPositionCount(), compiledKeys, 0)).isFalse();
                assertThat(compiledSecond.fill(compositeIndex, 0, compositePage.getPositionCount(), compiledKeys, 0)).isFalse();
                assertThat(interpretedFirst.fill(compositeIndex, 0, compositePage.getPositionCount(), interpretedKeys, 0)).isFalse();
                assertThat(interpretedSecond.fill(compositeIndex, 0, compositePage.getPositionCount(), interpretedKeys, 0)).isFalse();
                assertThat(compiledKeys).isEqualTo(interpretedKeys);

                PageSortKeyPrefixFiller compiledPageFirst = compiler.pageSortKeyPrefixFiller(SMALLINT, firstLayout);
                PageSortKeyPrefixFiller compiledPageSecond = compiler.pageSortKeyPrefixFiller(SMALLINT, secondLayout);
                assertThat(compiledPageFirst).isNotInstanceOf(InterpretedPageSortKeyPrefixFiller.class);
                assertThat(compiledPageSecond).isNotInstanceOf(InterpretedPageSortKeyPrefixFiller.class);

                long[] compiledPageKeys = new long[compositePage.getPositionCount()];
                compiledPageFirst.fill(compositePage, compiledPageKeys);
                compiledPageSecond.fill(compositePage, compiledPageKeys);
                assertThat(compiledPageKeys).isEqualTo(interpretedKeys);
            }
        }

        // End-to-end PagesIndexOrdering sort using compiled fillers (128 rows >= MIN_SORT_KEY_PREFIX_POSITIONS)
        int rowCount = 128;
        Short[] col0 = new Short[rowCount];
        Short[] col1 = new Short[rowCount];
        for (int i = 0; i < rowCount; i++) {
            col0[i] = i % 16 == 0 ? null : (short) (rowCount - (i / 4));
            col1[i] = i % 9 == 0 ? null : (short) ((i * 7) % 31 - 15);
        }
        Page sortPage = new Page(smallintBlock(col0), smallintBlock(col1));
        PagesIndex sortIndex = pagesIndex(List.of(SMALLINT, SMALLINT), sortPage);
        PagesIndexOrdering ordering = compiler.compilePagesIndexOrdering(
                List.of(SMALLINT, SMALLINT),
                List.of(0, 1),
                List.of(ASC_NULLS_FIRST, DESC_NULLS_LAST));
        LocalMemoryContext memoryContext = newSimpleAggregatedMemoryContext().newLocalMemoryContext("test");
        ordering.sort(sortIndex, 0, rowCount, memoryContext);
        assertThat(memoryContext.getBytes()).isZero();
        for (int i = 1; i < rowCount; i++) {
            assertThat(ordering.getComparator().compareTo(sortIndex, i - 1, i)).isLessThanOrEqualTo(0);
        }
    }

    @Test
    void testWideSortKeys()
    {
        OrderingCompiler compiler = new OrderingCompiler(TYPE_OPERATORS);
        int keyCount = 500;
        List<Type> sortTypes = new ArrayList<>(keyCount);
        List<Integer> sortChannels = new ArrayList<>(keyCount);
        List<SortOrder> sortOrders = new ArrayList<>(keyCount);
        Block[] lastDiffBlocks = new Block[keyCount];
        for (int i = 0; i < keyCount; i++) {
            boolean isVarchar = i % 2 == 1;
            sortTypes.add(isVarchar ? VARCHAR : BIGINT);
            sortChannels.add(i);
            sortOrders.add(ASC_NULLS_FIRST);
            if (i == keyCount - 1) {
                lastDiffBlocks[i] = isVarchar ? varcharBlock("a", "b") : longBlock(1L, 2L);
            }
            else {
                lastDiffBlocks[i] = isVarchar ? varcharBlock("same", "same") : longBlock(42L, 42L);
            }
        }

        PageWithPositionComparator pageComparator = compiler.compilePageWithPositionComparator(sortTypes, sortChannels, sortOrders);
        PagesIndexComparator pagesIndexComparator = compiler.internalCompilePagesIndexOrdering(sortTypes, sortChannels, sortOrders).getComparator();
        assertThat(pageComparator).isNotInstanceOf(SimplePageWithPositionComparator.class);
        assertThat(pagesIndexComparator).isNotInstanceOf(SimplePagesIndexComparator.class);

        Page lastDiffPage = new Page(lastDiffBlocks);
        PagesIndex lastDiffIndex = pagesIndex(sortTypes, lastDiffPage);
        assertComparison(pageComparator.compareTo(lastDiffPage, 0, lastDiffPage, 1), -1);
        assertComparison(pageComparator.compareTo(lastDiffPage, 1, lastDiffPage, 0), 1);
        assertComparison(pageComparator.compareTo(lastDiffPage, 0, lastDiffPage, 0), 0);
        assertComparison(pagesIndexComparator.compareTo(lastDiffIndex, 0, 1), -1);
        assertComparison(pagesIndexComparator.compareTo(lastDiffIndex, 1, 0), 1);
        assertComparison(pagesIndexComparator.compareTo(lastDiffIndex, 0, 0), 0);

        // Also verify immediate short-circuit when the first key differs
        Block[] firstDiffBlocks = Arrays.copyOf(lastDiffBlocks, keyCount);
        firstDiffBlocks[0] = longBlock(100L, 50L);
        Page firstDiffPage = new Page(firstDiffBlocks);
        PagesIndex firstDiffIndex = pagesIndex(sortTypes, firstDiffPage);
        assertComparison(pageComparator.compareTo(firstDiffPage, 0, firstDiffPage, 1), 1);
        assertComparison(pagesIndexComparator.compareTo(firstDiffIndex, 0, 1), 1);
    }

    private static PagesIndex pagesIndex(List<Type> types, Page page)
    {
        PagesIndex pagesIndex = new PagesIndex.TestingFactory(true).newPagesIndex(
                types.isEmpty() ? nCopies(page.getChannelCount(), BIGINT) : types,
                page.getPositionCount());
        pagesIndex.addPage(page);
        return pagesIndex;
    }

    private static Block longBlock(Long... values)
    {
        BlockBuilder builder = BIGINT.createFixedSizeBlockBuilder(values.length);
        for (Long value : values) {
            if (value == null) {
                builder.appendNull();
            }
            else {
                BIGINT.writeLong(builder, value);
            }
        }
        return builder.build();
    }

    private static Block smallintBlock(Short... values)
    {
        BlockBuilder builder = SMALLINT.createFixedSizeBlockBuilder(values.length);
        for (Short value : values) {
            if (value == null) {
                builder.appendNull();
            }
            else {
                SMALLINT.writeLong(builder, value);
            }
        }
        return builder.build();
    }

    private static Block varcharBlock(String... values)
    {
        BlockBuilder builder = VARCHAR.createBlockBuilder(null, values.length);
        for (String value : values) {
            if (value == null) {
                builder.appendNull();
            }
            else {
                VARCHAR.writeSlice(builder, utf8Slice(value));
            }
        }
        return builder.build();
    }

    private static void assertComparison(int actual, int expected)
    {
        assertThat(Integer.signum(actual)).isEqualTo(Integer.signum(expected));
    }
}
