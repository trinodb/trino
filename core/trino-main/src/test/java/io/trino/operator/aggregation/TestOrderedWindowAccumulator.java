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
package io.trino.operator.aggregation;

import com.google.common.collect.ImmutableList;
import io.trino.operator.PagesIndex;
import io.trino.operator.window.PagesWindowIndex;
import io.trino.spi.Page;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.WindowAccumulator;
import io.trino.spi.function.WindowIndex;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static org.assertj.core.api.Assertions.assertThat;

public class TestOrderedWindowAccumulator
{
    @Test
    public void testEmptyInputKeepsSortedFrame()
    {
        PagesIndex.Factory pagesIndexFactory = new PagesIndex.TestingFactory(false);
        PagesIndex pagesIndex = pagesIndexFactory.newPagesIndex(ImmutableList.of(BIGINT), 3);
        pagesIndex.addPage(new Page(createLongsBlock(3, 1, 2)));
        WindowIndex windowIndex = new PagesWindowIndex(pagesIndex, 0, 3);

        AtomicInteger replayedPositions = new AtomicInteger();
        WindowAccumulator accumulator = new OrderedWindowAccumulator(
                pagesIndexFactory,
                new CountingWindowAccumulator(replayedPositions),
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                ImmutableList.of(ASC_NULLS_LAST));

        accumulator.addInput(windowIndex, 0, 2);
        assertThat(outputPositionCount(accumulator)).isEqualTo(3);

        // a whole partition frame adds an empty range for each later row
        accumulator.addInput(windowIndex, 3, 2);
        assertThat(outputPositionCount(accumulator)).isEqualTo(3);
        assertThat(replayedPositions.get()).isEqualTo(3);
    }

    private static long outputPositionCount(WindowAccumulator accumulator)
    {
        BlockBuilder blockBuilder = BIGINT.createBlockBuilder(null, 1);
        accumulator.output(blockBuilder);
        return BIGINT.getLong(blockBuilder.build(), 0);
    }

    // Outputs the number of positions it holds, and counts the positions added to it and to all of its copies
    private static class CountingWindowAccumulator
            implements WindowAccumulator
    {
        private final AtomicInteger addedPositions;
        private int positionCount;

        public CountingWindowAccumulator(AtomicInteger addedPositions)
        {
            this.addedPositions = addedPositions;
        }

        @Override
        public long getEstimatedSize()
        {
            return 0;
        }

        @Override
        public WindowAccumulator copy()
        {
            CountingWindowAccumulator copy = new CountingWindowAccumulator(addedPositions);
            copy.positionCount = positionCount;
            return copy;
        }

        @Override
        public void addInput(WindowIndex index, int startPosition, int endPosition)
        {
            int count = endPosition - startPosition + 1;
            positionCount += count;
            addedPositions.addAndGet(count);
        }

        @Override
        public void output(BlockBuilder blockBuilder)
        {
            BIGINT.writeLong(blockBuilder, positionCount);
        }
    }
}
