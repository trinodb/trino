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
package io.trino.plugin.hive;

import com.google.common.collect.ImmutableList;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.SourcePage;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.function.ObjLongConsumer;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.trino.spi.block.RowBlock.getRowFieldsFromBlock;
import static io.trino.spi.type.BigintType.BIGINT;
import static org.assertj.core.api.Assertions.assertThat;

public class TestTransformConnectorPageSource
{
    @Test
    public void testSelectedPositionsRemapLoadedBlockWithoutRetainingCallerArray()
    {
        SourcePage inputPage = new SelectingSourcePage(new LongArrayBlock(5, Optional.empty(), new long[] {10, 11, 12, 13, 14}));
        ConnectorPageSource pageSource = TransformConnectorPageSource.builder()
                .transform(0, block -> block)
                .build(new SinglePageSource(inputPage));

        SourcePage page = pageSource.getNextSourcePage();
        assertThat(page.getBlock(0).getPositionCount()).isEqualTo(5);

        int[] positions = {99, 3, 1, 99};
        assertThat(page.trySelectPositions(positions, 1, 2)).isTrue();
        positions[1] = 0;
        positions[2] = 0;

        assertThat(page.getPositionCount()).isEqualTo(2);
        assertThat(BIGINT.getLong(page.getBlock(0), 0)).isEqualTo(13);
        assertThat(BIGINT.getLong(page.getBlock(0), 1)).isEqualTo(11);
    }

    @Test
    public void testRetainedSizeCountsTransformedBlocks()
    {
        Block input = new LongArrayBlock(3, Optional.empty(), new long[] {10, 11, 12});
        // a larger backing array than the input's, so charging the wrong block changes the size
        Block coerced = new LongArrayBlock(3, Optional.empty(), new long[] {20, 21, 22, 23, 24, 25});
        ConnectorPageSource pageSource = TransformConnectorPageSource.builder()
                .transform(0, _ -> coerced)
                .transform(0, block -> RowBlock.fromFieldBlocks(block.getPositionCount(), new Block[] {block}))
                .build(new SinglePageSource(new SelectingSourcePage(input)));

        SourcePage page = pageSource.getNextSourcePage();
        assertThat(page.getBlock(0)).isSameAs(coerced);
        Block row = page.getBlock(1);
        assertThat(getRowFieldsFromBlock(row)).singleElement().isSameAs(input);

        // the row reports the input block as one whole part before the input page walks it part by part,
        // and the row's retained size already includes the shared input block
        long expectedSize = instanceSize(page.getClass()) + sizeOfObjectArray(2) + coerced.getRetainedSizeInBytes() + row.getRetainedSizeInBytes();
        assertThat(page.getRetainedSizeInBytes()).isEqualTo(expectedSize);
    }

    @Test
    public void testRetainedSizeCountsDereferencedFieldOnce()
    {
        Block field = new LongArrayBlock(3, Optional.empty(), new long[] {10, 11, 12});
        Block row = RowBlock.fromFieldBlocks(3, new Block[] {field});
        ConnectorPageSource pageSource = TransformConnectorPageSource.builder()
                .dereferenceField(ImmutableList.of(0, 0))
                .build(new SinglePageSource(new SelectingSourcePage(row)));

        SourcePage page = pageSource.getNextSourcePage();
        assertThat(page.getBlock(0)).isSameAs(field);

        // the dereferenced channel walks the field part by part before the input row reports it as one whole part,
        // and the row's retained size already includes the field
        long expectedSize = instanceSize(page.getClass()) + sizeOfObjectArray(1) + row.getRetainedSizeInBytes();
        assertThat(page.getRetainedSizeInBytes()).isEqualTo(expectedSize);
    }

    private static final class SelectingSourcePage
            implements SourcePage
    {
        private Block block;

        private SelectingSourcePage(Block block)
        {
            this.block = block;
        }

        @Override
        public int getPositionCount()
        {
            return block.getPositionCount();
        }

        @Override
        public long getSizeInBytes()
        {
            return block.getSizeInBytes();
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            return block.getRetainedSizeInBytes();
        }

        @Override
        public void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
        {
            block.retainedBytesForEachPart(consumer);
        }

        @Override
        public int getChannelCount()
        {
            return 1;
        }

        @Override
        public Block getBlock(int channel)
        {
            return block;
        }

        @Override
        public Page getPage()
        {
            return new Page(block);
        }

        @Override
        public boolean trySelectPositions(int[] positions, int offset, int size)
        {
            block = block.copyPositions(positions, offset, size);
            return true;
        }

        @Override
        public void selectPositions(int[] positions, int offset, int size)
        {
            block = block.copyPositions(positions, offset, size);
        }
    }

    private static final class SinglePageSource
            implements ConnectorPageSource
    {
        private SourcePage page;

        private SinglePageSource(SourcePage page)
        {
            this.page = page;
        }

        @Override
        public long getCompletedBytes()
        {
            return 0;
        }

        @Override
        public long getReadTimeNanos()
        {
            return 0;
        }

        @Override
        public boolean isFinished()
        {
            return page == null;
        }

        @Override
        public SourcePage getNextSourcePage()
        {
            SourcePage result = page;
            page = null;
            return result;
        }

        @Override
        public void close() {}
    }
}
