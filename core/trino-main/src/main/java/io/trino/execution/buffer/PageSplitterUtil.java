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
package io.trino.execution.buffer;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;

import java.util.List;
import java.util.function.Consumer;
import java.util.function.ToLongFunction;

import static com.google.common.base.Preconditions.checkArgument;
import static java.lang.Math.min;

public final class PageSplitterUtil
{
    private static final int PAGE_SPLIT_THRESHOLD_IN_BYTES = 2 * 1024 * 1024;

    private PageSplitterUtil() {}

    /**
     * Splits the page and passes each serialized page to the consumer before the next one is serialized.
     */
    public static void splitAndSerializePage(Page page, PageSerializer serializer, Consumer<Slice> consumer)
    {
        for (Page inputPage : splitPage(page, PAGE_SPLIT_THRESHOLD_IN_BYTES)) {
            consumer.accept(serializer.serialize(inputPage));
        }
    }

    /**
     * Splits the page in halves until each page is within the limit or has a single position.
     * RLE values do not count towards the limit, as every split page serializes its own copy of them.
     */
    public static List<Page> splitPage(Page page, long maxPageSizeInBytes)
    {
        return splitPage(page, maxPageSizeInBytes, PageSplitterUtil::getSplittableSizeInBytes);
    }

    /**
     * Splits the page in halves until the given size of each page is within the limit or it has a single position.
     */
    public static List<Page> splitPage(Page page, long maxPageSizeInBytes, ToLongFunction<Page> pageSizeInBytes)
    {
        checkArgument(page.getPositionCount() > 0, "page is empty");
        checkArgument(maxPageSizeInBytes > 0, "maxPageSizeInBytes must be > 0");

        if (pageSizeInBytes.applyAsLong(page) <= maxPageSizeInBytes || page.getPositionCount() == 1) {
            return ImmutableList.of(page);
        }

        ImmutableList.Builder<Page> outputPages = ImmutableList.builder();
        int positionCount = page.getPositionCount();
        int half = positionCount / 2;

        Page leftHalf = page.getRegion(0, half);
        outputPages.addAll(splitPage(leftHalf, maxPageSizeInBytes, pageSizeInBytes));

        Page rightHalf = page.getRegion(half, positionCount - half);
        outputPages.addAll(splitPage(rightHalf, maxPageSizeInBytes, pageSizeInBytes));

        return outputPages.build();
    }

    /**
     * Returns the estimated serialized size of the page in bytes.
     * Unlike {@link Page#getSizeInBytes()}, an RLE block counts only its underlying value block,
     * so an RLE-only page with many positions is not split into many small pages.
     * A dictionary block counts at most its dictionary plus its ids, which bounds its serialized size.
     * The ids count only the block's own positions, so each region is smaller than its parent.
     */
    static long estimateSerializedSizeInBytes(Page page)
    {
        long size = 0;
        for (int channel = 0; channel < page.getChannelCount(); channel++) {
            size += estimateSerializedSizeInBytes(page.getBlock(channel));
        }
        return size;
    }

    private static long getSplittableSizeInBytes(Page page)
    {
        long size = 0;
        for (int channel = 0; channel < page.getChannelCount(); channel++) {
            Block block = page.getBlock(channel);
            if (!(block instanceof RunLengthEncodedBlock)) {
                size += estimateSerializedSizeInBytes(block);
            }
        }
        return size;
    }

    private static long estimateSerializedSizeInBytes(Block block)
    {
        return switch (block) {
            case RunLengthEncodedBlock rleBlock -> rleBlock.getUnderlyingValueBlock().getSizeInBytes();
            case DictionaryBlock dictionaryBlock -> getDictionaryBlockSizeForSplit(dictionaryBlock);
            case ValueBlock _ -> block.getSizeInBytes();
        };
    }

    private static long getDictionaryBlockSizeForSplit(DictionaryBlock dictionaryBlock)
    {
        long valuesSizeInBytes = min(dictionaryBlock.getSizeInBytes(), dictionaryBlock.getDictionary().getSizeInBytes());
        return valuesSizeInBytes + Integer.BYTES * (long) dictionaryBlock.getPositionCount();
    }
}
