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
package io.trino.execution;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.execution.buffer.ArbitraryOutputBuffer;
import io.trino.execution.buffer.OutputBufferStateMachine;
import io.trino.execution.buffer.PageSerializer;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.memory.context.SimpleLocalMemoryContext;
import io.trino.plugin.base.util.Lazy;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;
import io.trino.spi.type.Type;
import io.trino.testing.MaterializedResult;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SequencePageBuilder.createSequencePage;
import static io.trino.execution.buffer.PageSplitterUtil.splitAndSerializePage;
import static io.trino.execution.buffer.PageSplitterUtil.splitPage;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestPageSplitterUtil
{
    @Test
    public void testSplitPage()
    {
        int positionCount = 10;
        int maxPageSizeInBytes = 100;
        List<Type> types = ImmutableList.of(BIGINT, BIGINT, BIGINT);

        Page largePage = createSequencePage(types, positionCount, 0, 1, 1);
        List<Page> pages = splitPage(largePage, maxPageSizeInBytes);

        assertThat(pages).hasSizeGreaterThan(1);
        assertPageSize(pages, maxPageSizeInBytes);
        assertPositionCount(pages, positionCount);
        MaterializedResult actual = toMaterializedResult(types, pages);
        MaterializedResult expected = toMaterializedResult(types, ImmutableList.of(largePage));
        assertThat(actual).containsExactlyElementsOf(expected);
    }

    @Test
    public void testSerializedPagesAreConsumedAsProduced()
    {
        Page page = createSequencePage(ImmutableList.of(BIGINT), 1_000_000, 0);
        List<String> events = new ArrayList<>();

        splitAndSerializePage(page, new RecordingPageSerializer(events), _ -> events.add("consume"));

        assertThat(events).hasSizeGreaterThan(2);
        assertThat(events).containsExactlyElementsOf(IntStream.range(0, events.size() / 2).boxed()
                .flatMap(_ -> Stream.of("serialize", "consume"))
                .collect(toImmutableList()));
    }

    @Test
    public void testConsumerFailureStopsSerialization()
    {
        Page page = createSequencePage(ImmutableList.of(BIGINT), 1_000_000, 0);
        List<String> events = new ArrayList<>();

        assertThatThrownBy(() -> splitAndSerializePage(page, new RecordingPageSerializer(events), _ -> {
            throw new IllegalStateException("consumer failed");
        }))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("consumer failed");

        assertThat(events).containsExactly("serialize");
    }

    @Test
    public void testOutputBufferReservesMemoryBeforeNextPageIsSerialized()
    {
        Page page = createSequencePage(ImmutableList.of(BIGINT), 1_000_000, 0);
        LocalMemoryContext memoryContext = new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test");
        ArbitraryOutputBuffer outputBuffer = new ArbitraryOutputBuffer(
                0,
                new OutputBufferStateMachine(new TaskId(new StageId(new QueryId("query"), 0), 0, 0), directExecutor()),
                DataSize.of(32, MEGABYTE),
                Lazy.from(() -> memoryContext),
                directExecutor());
        PageSerializer delegate = createTestingPagesSerdeFactory().createSerializer(Optional.empty());
        List<Long> reservedBytesBeforeSerialize = new ArrayList<>();
        PageSerializer serializer = new PageSerializer()
        {
            @Override
            public Slice serialize(Page page)
            {
                reservedBytesBeforeSerialize.add(memoryContext.getBytes());
                return delegate.serialize(page);
            }

            @Override
            public long getRetainedSizeInBytes()
            {
                return delegate.getRetainedSizeInBytes();
            }
        };

        splitAndSerializePage(page, serializer, serializedPage -> outputBuffer.enqueue(ImmutableList.of(serializedPage)));

        assertThat(reservedBytesBeforeSerialize)
                .hasSizeGreaterThan(1)
                .startsWith(0L)
                .doesNotHaveDuplicates()
                .isSorted();
    }

    private static void assertPageSize(List<Page> pages, long maxPageSizeInBytes)
    {
        for (Page page : pages) {
            assertThat(page.getSizeInBytes()).isLessThanOrEqualTo(maxPageSizeInBytes);
        }
    }

    private static void assertPositionCount(List<Page> pages, int positionCount)
    {
        int totalPositionCount = 0;
        for (Page page : pages) {
            totalPositionCount += page.getPositionCount();
        }
        assertThat(totalPositionCount).isEqualTo(positionCount);
    }

    @Test
    public void testSplitPageWithOnlyRepeatedValue()
    {
        int positionCount = 100;
        int maxPageSizeInBytes = 1;
        List<Type> types = ImmutableList.of(VARCHAR);

        Slice expectedValue = wrappedBuffer("test".getBytes(UTF_8));
        VariableWidthBlockBuilder blockBuilder = VARCHAR.createBlockBuilder(null, 1, expectedValue.length());
        blockBuilder.writeEntry(expectedValue);
        Block rleBlock = RunLengthEncodedBlock.create(blockBuilder.build(), positionCount);
        Page initialPage = new Page(rleBlock);
        List<Page> pages = splitPage(initialPage, maxPageSizeInBytes);

        // the page is not split as both halves would repeat the value
        assertThat(pages).containsExactly(initialPage);
        assertThat((int) initialPage.getSizeInBytes()).isGreaterThan(maxPageSizeInBytes);
        MaterializedResult actual = toMaterializedResult(types, pages);
        MaterializedResult expected = toMaterializedResult(types, ImmutableList.of(initialPage));
        assertThat(actual).containsExactlyElementsOf(expected);
    }

    @Test
    public void testSplitPageWithLargeRepeatedValue()
    {
        int positionCount = 1024;
        List<Type> types = ImmutableList.of(VARCHAR, BIGINT);
        Page page = new Page(
                createRepeatedValueBlock(100_000, positionCount),
                createSequencePage(ImmutableList.of(BIGINT), positionCount, 0).getBlock(0));

        List<Page> pages = splitPage(page, 10_000);

        assertThat(pages).containsExactly(page);
        MaterializedResult actual = toMaterializedResult(types, pages);
        MaterializedResult expected = toMaterializedResult(types, ImmutableList.of(page));
        assertThat(actual).containsExactlyElementsOf(expected);
    }

    @Test
    public void testSplitPageWithRepeatedValueAndLargeColumn()
    {
        int positionCount = 1024;
        long maxPageSizeInBytes = 100;
        List<Type> types = ImmutableList.of(VARCHAR, BIGINT);
        Page page = new Page(
                createRepeatedValueBlock(1_000, positionCount),
                createSequencePage(ImmutableList.of(BIGINT), positionCount, 0).getBlock(0));

        List<Page> pages = splitPage(page, maxPageSizeInBytes);

        assertThat(pages).hasSize(128);
        for (Page splitPage : pages) {
            assertThat(splitPage.getPositionCount()).isEqualTo(8);
            assertThat(splitPage.getBlock(1).getSizeInBytes()).isLessThanOrEqualTo(maxPageSizeInBytes);
        }
        MaterializedResult actual = toMaterializedResult(types, pages);
        MaterializedResult expected = toMaterializedResult(types, ImmutableList.of(page));
        assertThat(actual).containsExactlyElementsOf(expected);
    }

    @Test
    public void testSplitPageWithMultipleRepeatedValues()
    {
        int positionCount = 1024;
        long maxPageSizeInBytes = 100;
        List<Type> types = ImmutableList.of(VARCHAR, VARCHAR, BIGINT);
        Page page = new Page(
                createRepeatedValueBlock(1_000, positionCount),
                createRepeatedValueBlock(2_000, positionCount),
                createSequencePage(ImmutableList.of(BIGINT), positionCount, 0).getBlock(0));

        List<Page> pages = splitPage(page, maxPageSizeInBytes);

        assertThat(pages).hasSize(128);
        for (Page splitPage : pages) {
            assertThat(splitPage.getPositionCount()).isEqualTo(8);
        }
        MaterializedResult actual = toMaterializedResult(types, pages);
        MaterializedResult expected = toMaterializedResult(types, ImmutableList.of(page));
        assertThat(actual).containsExactlyElementsOf(expected);
    }

    @Test
    public void testSplitPageWithRepeatedValueAndDictionary()
    {
        int positionCount = 1000;
        long maxPageSizeInBytes = 1_500;
        List<Type> types = ImmutableList.of(VARCHAR, VARCHAR);
        Page page = new Page(
                createRepeatedValueBlock(10_000, positionCount),
                createDictionaryPage(2, positionCount).getBlock(0));

        List<Page> pages = splitPage(page, maxPageSizeInBytes);

        assertThat(pages).hasSize(4);
        for (Page splitPage : pages) {
            DictionaryBlock dictionaryBlock = (DictionaryBlock) splitPage.getBlock(1);
            assertThat(dictionaryBlock.getDictionary().getSizeInBytes() + Integer.BYTES * (long) dictionaryBlock.getPositionCount()).isLessThanOrEqualTo(maxPageSizeInBytes);
        }
        assertPositionCount(pages, positionCount);
        MaterializedResult actual = toMaterializedResult(types, pages);
        MaterializedResult expected = toMaterializedResult(types, ImmutableList.of(page));
        assertThat(actual).containsExactlyElementsOf(expected);
    }

    @Test
    public void testSplitPageCountsSmallDictionaryAndIds()
    {
        List<Type> types = ImmutableList.of(VARCHAR);
        Page dictionaryPage = createDictionaryPage(2, 1000);
        long maxPageSizeInBytes = 10_000;
        assertThat(dictionaryPage.getSizeInBytes()).isGreaterThan(maxPageSizeInBytes);

        List<Page> pages = splitPage(dictionaryPage, maxPageSizeInBytes);

        assertThat(pages).containsExactly(dictionaryPage);
        MaterializedResult actual = toMaterializedResult(types, pages);
        MaterializedResult expected = toMaterializedResult(types, ImmutableList.of(dictionaryPage));
        assertThat(actual).containsExactlyElementsOf(expected);
    }

    @Test
    public void testSplitPageCountsLargeDictionaryFlattened()
    {
        List<Type> types = ImmutableList.of(VARCHAR);
        Page dictionaryPage = createDictionaryPage(1000, 10);
        long maxPageSizeInBytes = 2_000;
        assertThat(((DictionaryBlock) dictionaryPage.getBlock(0)).getDictionary().getSizeInBytes()).isGreaterThan(maxPageSizeInBytes);

        List<Page> pages = splitPage(dictionaryPage, maxPageSizeInBytes);

        assertThat(pages).containsExactly(dictionaryPage);
        MaterializedResult actual = toMaterializedResult(types, pages);
        MaterializedResult expected = toMaterializedResult(types, ImmutableList.of(dictionaryPage));
        assertThat(actual).containsExactlyElementsOf(expected);
    }

    @Test
    public void testSplitDictionaryPage()
    {
        List<Type> types = ImmutableList.of(VARCHAR);
        Page dictionaryPage = createDictionaryPage(2, 1000);
        long maxPageSizeInBytes = 1_500;

        List<Page> pages = splitPage(dictionaryPage, maxPageSizeInBytes);

        assertThat(pages).hasSize(4);
        for (Page page : pages) {
            DictionaryBlock dictionaryBlock = (DictionaryBlock) page.getBlock(0);
            assertThat(dictionaryBlock.getDictionary().getSizeInBytes() + Integer.BYTES * (long) dictionaryBlock.getPositionCount()).isLessThanOrEqualTo(maxPageSizeInBytes);
        }
        assertPositionCount(pages, 1000);
        MaterializedResult actual = toMaterializedResult(types, pages);
        MaterializedResult expected = toMaterializedResult(types, ImmutableList.of(dictionaryPage));
        assertThat(actual).containsExactlyElementsOf(expected);
    }

    private static Page createDictionaryPage(int dictionarySize, int positionCount)
    {
        VariableWidthBlockBuilder dictionaryBuilder = VARCHAR.createBlockBuilder(null, dictionarySize, dictionarySize * 100);
        for (int entry = 0; entry < dictionarySize; entry++) {
            dictionaryBuilder.writeEntry(wrappedBuffer(String.valueOf(entry % 10).repeat(100).getBytes(UTF_8)));
        }
        int[] ids = new int[positionCount];
        for (int position = 0; position < positionCount; position++) {
            ids[position] = position % dictionarySize;
        }
        return new Page(DictionaryBlock.create(positionCount, dictionaryBuilder.build(), ids));
    }

    private static Block createRepeatedValueBlock(int valueSize, int positionCount)
    {
        VariableWidthBlockBuilder blockBuilder = VARCHAR.createBlockBuilder(null, 1, valueSize);
        blockBuilder.writeEntry(wrappedBuffer("x".repeat(valueSize).getBytes(UTF_8)));
        return RunLengthEncodedBlock.create(blockBuilder.build(), positionCount);
    }

    private static class RecordingPageSerializer
            implements PageSerializer
    {
        private final List<String> events;

        private RecordingPageSerializer(List<String> events)
        {
            this.events = events;
        }

        @Override
        public Slice serialize(Page page)
        {
            events.add("serialize");
            return EMPTY_SLICE;
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            return 0;
        }
    }
}
