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
import io.trino.spi.type.Type;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static org.assertj.core.api.Assertions.assertThat;

public class TestOrderedWindowAccumulator
{
    @Test
    public void testUnchangedFrameIsNotReplayed()
    {
        ImmutableList<Type> types = ImmutableList.of(BIGINT);
        int positions = 100;
        PagesIndex pagesIndex = new PagesIndex.TestingFactory(false).newPagesIndex(types, positions);
        pagesIndex.addPage(new Page(createLongSequenceBlock(0, positions)));
        WindowIndex windowIndex = new PagesWindowIndex(pagesIndex, 0, positions);

        AtomicLong delegateInputPositions = new AtomicLong();
        OrderedWindowAccumulator ordered = new OrderedWindowAccumulator(
                new PagesIndex.TestingFactory(false),
                new CountingWindowAccumulator(delegateInputPositions),
                types,
                ImmutableList.of(0),
                ImmutableList.of(ASC_NULLS_LAST));

        ordered.addInput(windowIndex, 0, positions - 1);
        ordered.output(BIGINT.createBlockBuilder(null, 1));
        for (int row = 1; row < positions; row++) {
            ordered.addInput(windowIndex, positions, positions - 1);
            ordered.output(BIGINT.createBlockBuilder(null, 1));
        }

        assertThat(delegateInputPositions.get()).isEqualTo(positions);
    }

    private record CountingWindowAccumulator(AtomicLong inputPositions)
            implements WindowAccumulator
    {
        @Override
        public long getEstimatedSize()
        {
            return 0;
        }

        @Override
        public WindowAccumulator copy()
        {
            return new CountingWindowAccumulator(inputPositions);
        }

        @Override
        public void addInput(WindowIndex index, int startPosition, int endPosition)
        {
            inputPositions.addAndGet(endPosition - startPosition + 1);
        }

        @Override
        public void output(BlockBuilder blockBuilder)
        {
            blockBuilder.appendNull();
        }
    }
}
