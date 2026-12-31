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
import com.google.common.primitives.Ints;
import io.trino.FeaturesConfig;
import io.trino.RowPagesBuilder;
import io.trino.spi.Page;
import io.trino.spi.PageSortBuffer;
import io.trino.spi.PageSorter;
import io.trino.spi.block.Block;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Type;
import io.trino.testing.MaterializedResult;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

import static io.trino.block.BlockAssertions.createArrayBigintBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createRowBlock;
import static io.trino.operator.FlatSortPageSorter.createTestingPageSorter;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.operator.PagesIndex.TestingFactory.TYPE_OPERATORS;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_FIRST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RowType.anonymousRow;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestPageSorter
{
    private static final PagesIndexPageSorter PAGES_INDEX_PAGE_SORTER = new PagesIndexPageSorter(new PagesIndex.TestingFactory(false));
    private static final List<PageSorter> PAGE_SORTERS = ImmutableList.of(
            PAGES_INDEX_PAGE_SORTER,
            createTestingPageSorter());

    @Test
    public void testPageSorter()
    {
        List<Type> types = ImmutableList.of(BIGINT, DOUBLE, VARCHAR);
        List<Integer> sortChannels = Ints.asList(0);
        List<SortOrder> sortOrders = ImmutableList.of(ASC_NULLS_FIRST);

        List<Page> inputPages = RowPagesBuilder.rowPagesBuilder(types)
                .row(2L, 1.1, "d")
                .row(1L, 2.2, "c")
                .pageBreak()
                .row(-2L, 2.2, "b")
                .row(-12L, 2.2, "a")
                .build();

        List<Page> expectedPages = RowPagesBuilder.rowPagesBuilder(types)
                .row(-12L, 2.2, "a")
                .row(-2L, 2.2, "b")
                .pageBreak()
                .row(1L, 2.2, "c")
                .row(2L, 1.1, "d")
                .build();

        assertSorted(inputPages, expectedPages, types, sortChannels, sortOrders, 100);
    }

    @Test
    public void testPageSorterMultipleChannels()
    {
        List<Type> types = ImmutableList.of(BIGINT, DOUBLE, VARCHAR);
        List<Integer> sortChannels = Ints.asList(0, 1, 2);
        List<SortOrder> sortOrders = Collections.nCopies(sortChannels.size(), ASC_NULLS_FIRST);

        List<Page> inputPages = RowPagesBuilder.rowPagesBuilder(types)
                .row(2L, 1.1, "d")
                .row(1L, 2.2, "c")
                .pageBreak()
                .row(1L, 2.2, "b")
                .row(1L, 2.2, "a")
                .pageBreak()
                .row(1L, 2.2, null)
                .row(1L, null, "z")
                .row(1L, null, null)
                .build();

        List<Page> expectedPages = RowPagesBuilder.rowPagesBuilder(types)
                .row(1L, null, null)
                .row(1L, null, "z")
                .row(1L, 2.2, null)
                .row(1L, 2.2, "a")
                .row(1L, 2.2, "b")
                .row(1L, 2.2, "c")
                .row(2L, 1.1, "d")
                .build();
        assertSorted(inputPages, expectedPages, types, sortChannels, sortOrders, 100);
    }

    @Test
    public void testPageSorterSorted()
    {
        List<Type> types = ImmutableList.of(BIGINT, DOUBLE, VARCHAR);
        List<Integer> sortChannels = Ints.asList(0);
        List<SortOrder> sortOrders = ImmutableList.of(ASC_NULLS_FIRST);

        List<Page> inputPages = RowPagesBuilder.rowPagesBuilder(types)
                .row(-12L, 2.2, "a")
                .row(-2L, 2.2, "b")
                .pageBreak()
                .row(1L, 2.2, "d")
                .row(2L, 1.1, "c")
                .build();

        List<Page> expectedPages = RowPagesBuilder.rowPagesBuilder(types)
                .row(-12L, 2.2, "a")
                .row(-2L, 2.2, "b")
                .row(1L, 2.2, "d")
                .row(2L, 1.1, "c")
                .build();

        assertSorted(inputPages, expectedPages, types, sortChannels, sortOrders, 100);
    }

    @Test
    public void testPageSorterForceExpansion()
    {
        List<Type> types = ImmutableList.of(BIGINT, DOUBLE, VARCHAR);
        List<Integer> sortChannels = Ints.asList(0);
        List<SortOrder> sortOrders = ImmutableList.of(ASC_NULLS_FIRST);

        List<Page> inputPages = RowPagesBuilder.rowPagesBuilder(types)
                .row(2L, 1.1, "c")
                .row(1L, 2.2, "d")
                .pageBreak()
                .row(-2L, 2.2, "b")
                .row(-12L, 2.2, "a")
                .build();

        List<Page> expectedPages = RowPagesBuilder.rowPagesBuilder(types)
                .row(-12L, 2.2, "a")
                .row(-2L, 2.2, "b")
                .pageBreak()
                .row(1L, 2.2, "d")
                .row(2L, 1.1, "c")
                .build();

        assertSorted(inputPages, expectedPages, types, sortChannels, sortOrders, 2);
    }

    @Test
    public void testSortBufferIsUsedOnce()
    {
        for (PageSorter sorter : PAGE_SORTERS) {
            PageSortBuffer buffer = sorter.createSortBuffer(ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_FIRST));
            Page page = new Page(createLongsBlock(1L));
            buffer.addPage(page);
            buffer.sort();

            assertThatThrownBy(() -> buffer.addPage(page))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("buffer is already sorted");
            assertThatThrownBy(buffer::sort)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("buffer is already sorted");
        }
    }

    @Test
    public void testFlatSortFallsBackToPagesIndex()
    {
        PageSorter disabledFlatSort = new FlatSortPageSorter(PAGES_INDEX_PAGE_SORTER, new FlatSortCodecCompiler(TYPE_OPERATORS), new FeaturesConfig().setFlatSortBufferEnabled(false));
        assertFallsBackToPagesIndex(disabledFlatSort, BIGINT, createLongsBlock(3L, 1L, 2L));
        // a ROW or ARRAY sort key has no flat sort
        assertFallsBackToPagesIndex(createTestingPageSorter(), anonymousRow(BIGINT), createRowBlock(ImmutableList.of(BIGINT), new Object[][] {{3L}, {1L}, {2L}}));
        assertFallsBackToPagesIndex(createTestingPageSorter(), new ArrayType(BIGINT), createArrayBigintBlock(ImmutableList.of(ImmutableList.of(3L), ImmutableList.of(1L), ImmutableList.of(2L))));
    }

    private static void assertFallsBackToPagesIndex(PageSorter sorter, Type keyType, Block keys)
    {
        List<Type> types = ImmutableList.of(keyType, BIGINT);
        PageSortBuffer buffer = sorter.createSortBuffer(types, ImmutableList.of(0), ImmutableList.of(ASC_NULLS_FIRST));
        assertThat(buffer).hasSameClassAs(PAGES_INDEX_PAGE_SORTER.createSortBuffer(types, ImmutableList.of(0), ImmutableList.of(ASC_NULLS_FIRST)));
        buffer.addPage(new Page(keys, createLongsBlock(30L, 10L, 20L)));
        assertThat(toMaterializedResult(types, ImmutableList.copyOf(buffer.sort())).getMaterializedRows())
                .extracting(row -> row.getField(1))
                .containsExactly(10L, 20L, 30L);
    }

    private static void assertSorted(List<Page> inputPages, List<Page> expectedPages, List<Type> types, List<Integer> sortChannels, List<SortOrder> sortOrders, int expectedPositions)
    {
        MaterializedResult expected = toMaterializedResult(types, expectedPages);
        for (PageSorter sorter : PAGE_SORTERS) {
            List<Page> outputPages = ImmutableList.copyOf(sorter.sort(types, inputPages, sortChannels, sortOrders, expectedPositions));
            assertThat(toMaterializedResult(types, outputPages).getMaterializedRows()).isEqualTo(expected.getMaterializedRows());

            PageSortBuffer buffer = sorter.createSortBuffer(types, sortChannels, sortOrders);
            inputPages.forEach(buffer::addPage);
            assertThat(toMaterializedResult(types, ImmutableList.copyOf(buffer.sort())).getMaterializedRows()).isEqualTo(expected.getMaterializedRows());
        }
    }
}
