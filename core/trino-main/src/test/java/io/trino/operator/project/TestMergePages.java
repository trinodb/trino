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
package io.trino.operator.project;

import com.google.common.collect.ImmutableList;
import io.trino.operator.WorkProcessor;
import io.trino.spi.Page;
import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.OptionalLong;

import static io.trino.SequencePageBuilder.createSequencePage;
import static io.trino.execution.buffer.PageSplitterUtil.splitPage;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.operator.WorkProcessor.ProcessState.finished;
import static io.trino.operator.WorkProcessor.ProcessState.ofResult;
import static io.trino.operator.WorkProcessor.ProcessState.yielded;
import static io.trino.operator.WorkProcessorAssertion.assertFinishes;
import static io.trino.operator.WorkProcessorAssertion.assertYields;
import static io.trino.operator.WorkProcessorAssertion.processorFrom;
import static io.trino.operator.WorkProcessorAssertion.validateResult;
import static io.trino.operator.project.MergePages.mergePages;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RealType.REAL;
import static java.lang.Math.toIntExact;
import static org.assertj.core.api.Assertions.assertThat;

public class TestMergePages
{
    private static final List<Type> TYPES = ImmutableList.of(BIGINT, REAL, DOUBLE);

    @Test
    public void testMinPageSizeThreshold()
    {
        Page page = createSequencePage(TYPES, 10);

        WorkProcessor<Page> mergePages = mergePages(
                TYPES,
                page.getSizeInBytes(),
                Integer.MAX_VALUE,
                Integer.MAX_VALUE,
                OptionalLong.empty(),
                pagesSource(page),
                newSimpleAggregatedMemoryContext());

        validateResult(mergePages, actualPage -> assertPageEquals(TYPES, actualPage, page));
        assertFinishes(mergePages);
    }

    @Test
    public void testMinRowCountThreshold()
    {
        Page page = createSequencePage(TYPES, 10);

        WorkProcessor<Page> mergePages = mergePages(
                TYPES,
                1024 * 1024,
                page.getPositionCount(),
                Integer.MAX_VALUE,
                OptionalLong.empty(),
                pagesSource(page),
                newSimpleAggregatedMemoryContext());

        validateResult(mergePages, actualPage -> assertPageEquals(TYPES, actualPage, page));
        assertFinishes(mergePages);
    }

    @Test
    public void testBufferSmallPages()
    {
        int singlePageRowCount = 10;
        Page page = createSequencePage(TYPES, singlePageRowCount * 2);
        List<Page> splits = splitPage(page, page.getSizeInBytes() / 2);

        WorkProcessor<Page> mergePages = mergePages(
                TYPES,
                page.getSizeInBytes() + 1,
                page.getPositionCount() + 1,
                Integer.MAX_VALUE,
                OptionalLong.empty(),
                pagesSource(splits.get(0), splits.get(1)),
                newSimpleAggregatedMemoryContext());

        validateResult(mergePages, actualPage -> assertPageEquals(TYPES, actualPage, page));
        assertFinishes(mergePages);
    }

    @Test
    public void testFlushOnBigPage()
    {
        Page smallPage = createSequencePage(TYPES, 10);
        Page bigPage = createSequencePage(TYPES, 100);

        WorkProcessor<Page> mergePages = mergePages(
                TYPES,
                bigPage.getSizeInBytes(),
                bigPage.getPositionCount(),
                Integer.MAX_VALUE,
                OptionalLong.empty(),
                pagesSource(smallPage, bigPage),
                newSimpleAggregatedMemoryContext());

        validateResult(mergePages, actualPage -> assertPageEquals(TYPES, actualPage, smallPage));
        validateResult(mergePages, actualPage -> assertPageEquals(TYPES, actualPage, bigPage));
        assertFinishes(mergePages);
    }

    @Test
    public void testFlushOnFullPage()
    {
        int singlePageRowCount = 10;
        List<Type> types = ImmutableList.of(BIGINT);
        Page page = createSequencePage(types, singlePageRowCount * 2);
        List<Page> splits = splitPage(page, page.getSizeInBytes() / 2);

        WorkProcessor<Page> mergePages = mergePages(
                types,
                page.getSizeInBytes() / 2 + 1,
                page.getPositionCount() / 2 + 1,
                toIntExact(page.getSizeInBytes()),
                OptionalLong.empty(),
                pagesSource(splits.get(0), splits.get(1), splits.get(0), splits.get(1)),
                newSimpleAggregatedMemoryContext());

        validateResult(mergePages, actualPage -> assertPageEquals(types, actualPage, page));
        validateResult(mergePages, actualPage -> assertPageEquals(types, actualPage, page));
        assertFinishes(mergePages);
    }

    @Test
    public void testFlushAtDownstreamLimit()
    {
        Page page = createSequencePage(TYPES, 10);

        // small pages reaching the limit are returned without reading more input
        WorkProcessor<Page> mergePages = mergePages(
                TYPES,
                1024 * 1024,
                4,
                Integer.MAX_VALUE,
                OptionalLong.of(3),
                processorFrom(ImmutableList.of(ofResult(page.getRegion(0, 2)), ofResult(page.getRegion(2, 1)))),
                newSimpleAggregatedMemoryContext());

        validateResult(mergePages, actualPage -> assertPageEquals(TYPES, actualPage, page.getRegion(0, 3)));

        // a big page returned as is counts toward the limit once, although it is presented again after the buffered rows
        mergePages = mergePages(
                TYPES,
                1024 * 1024,
                4,
                Integer.MAX_VALUE,
                OptionalLong.of(8),
                processorFrom(ImmutableList.of(
                        ofResult(page.getRegion(0, 1)),
                        ofResult(page.getRegion(1, 5)),
                        ofResult(page.getRegion(6, 1)),
                        ofResult(page.getRegion(7, 1)))),
                newSimpleAggregatedMemoryContext());

        validateResult(mergePages, actualPage -> assertPageEquals(TYPES, actualPage, page.getRegion(0, 1)));
        validateResult(mergePages, actualPage -> assertPageEquals(TYPES, actualPage, page.getRegion(1, 5)));
        validateResult(mergePages, actualPage -> assertPageEquals(TYPES, actualPage, page.getRegion(6, 2)));
    }

    @Test
    public void testFlushPositionCountAtDownstreamLimit()
    {
        // Flush the buffered positions before returning the page that reaches the limit.
        WorkProcessor<Page> mergePages = mergePages(
                ImmutableList.of(),
                0,
                256,
                OptionalLong.of(257),
                processorFrom(ImmutableList.of(ofResult(new Page(1)), ofResult(new Page(256)))),
                newSimpleAggregatedMemoryContext());

        validateResult(mergePages, actualPage -> assertThat(actualPage.getPositionCount()).isEqualTo(1));
        validateResult(mergePages, actualPage -> assertThat(actualPage.getPositionCount()).isEqualTo(256));
    }

    @Test
    public void testPositionCountOverflow()
    {
        // The limit needs both pages. Neither may wait for more input.
        WorkProcessor<Page> mergePages = mergePages(
                ImmutableList.of(),
                0,
                256,
                OptionalLong.of(Integer.MAX_VALUE + 1L),
                processorFrom(ImmutableList.of(ofResult(new Page(1)), ofResult(new Page(Integer.MAX_VALUE)), yielded(), finished())),
                newSimpleAggregatedMemoryContext());

        validateResult(mergePages, actualPage -> assertThat(actualPage.getPositionCount()).isEqualTo(1));
        validateResult(mergePages, actualPage -> assertThat(actualPage.getPositionCount()).isEqualTo(Integer.MAX_VALUE));
        assertYields(mergePages);
        assertFinishes(mergePages);
    }

    @Test
    public void testPositionCountOverflowBelowThreshold()
    {
        // Even two pages below the configured threshold can overflow an int.
        WorkProcessor<Page> mergePages = mergePages(
                ImmutableList.of(),
                0,
                Integer.MAX_VALUE,
                OptionalLong.empty(),
                pagesSource(new Page(2), new Page(Integer.MAX_VALUE - 1)),
                newSimpleAggregatedMemoryContext());

        validateResult(mergePages, actualPage -> assertThat(actualPage.getPositionCount()).isEqualTo(Integer.MAX_VALUE - 1));
        validateResult(mergePages, actualPage -> assertThat(actualPage.getPositionCount()).isEqualTo(2));
        assertFinishes(mergePages);
    }

    private static WorkProcessor<Page> pagesSource(Page... pages)
    {
        return WorkProcessor.fromIterable(ImmutableList.copyOf(pages));
    }
}
