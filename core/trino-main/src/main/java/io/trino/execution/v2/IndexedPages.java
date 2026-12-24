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
package io.trino.execution.v2;

import io.trino.operator.PagesIndex;
import io.trino.spi.Page;
import io.trino.spi.block.Block;

import static java.lang.Math.addExact;

/// Shared by the operators that buffer their input in a PagesIndex: the
/// order by, the window and the table function.
final class IndexedPages
{
    private static final int COMPACTION_MAX_SLACK_DIVISOR = 8;
    private static final long COMPACTION_MIN_SLACK_BYTES = 4 * 1024;

    private IndexedPages() {}

    /// Copies only the blocks that retain significant unused backing storage,
    /// without modifying the producer's page.
    static Page compactExcessSlack(Page page)
    {
        int channels = page.getChannelCount();
        if (channels == 0) {
            return page;
        }
        Block[] compacted = null;
        for (int i = 0; i < channels; i++) {
            Block block = page.getBlock(i);
            if (hasExcessSlack(block)) {
                if (compacted == null) {
                    compacted = new Block[channels];
                    for (int j = 0; j < i; j++) {
                        compacted[j] = page.getBlock(j);
                    }
                }
                compacted[i] = block.copyRegion(0, block.getPositionCount());
            }
            else if (compacted != null) {
                compacted[i] = block;
            }
        }
        return compacted == null ? page : new Page(page.getPositionCount(), compacted);
    }

    /// Returns how many bytes the index estimate counts twice for a copied
    /// page it just added: blocks of the copy can share leaves, which the
    /// index measures once per block.
    static long sharedLeafBytes(PagesIndex index, Page page, long copiedRetainedBytes)
    {
        if (page.getChannelCount() == 0) {
            return 0;
        }
        long blockRetained = 0;
        int pageIndex = index.getChannel(0).size() - 1;
        for (int i = 0; i < page.getChannelCount(); i++) {
            Block block = page.getBlock(i);
            if (index.getChannel(i).get(pageIndex) != block) {
                return 0;
            }
            blockRetained = addExact(blockRetained, block.getRetainedSizeInBytes());
        }
        long deduplicatedBlocks = copiedRetainedBytes - Page.getInstanceSizeInBytes(page.getChannelCount());
        return Math.max(blockRetained - deduplicatedBlocks, 0);
    }

    private static boolean hasExcessSlack(Block block)
    {
        long size = block.getSizeInBytes();
        long slack = block.getRetainedSizeInBytes() - size;
        return slack > Math.max(size / COMPACTION_MAX_SLACK_DIVISOR, COMPACTION_MIN_SLACK_BYTES);
    }
}
