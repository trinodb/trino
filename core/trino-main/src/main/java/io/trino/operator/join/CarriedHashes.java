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
package io.trino.operator.join;

import io.trino.spi.Page;
import io.trino.spi.block.Block;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.stream.IntStream;

/**
 * The key hashes a local exchange carries in a channel that follows the build channels of each
 * page, held for the pages of a build index until its lookup source is built. The index never
 * stores them.
 */
public final class CarriedHashes
{
    // without a carried channel, pages pass through and nothing is held
    private static final CarriedHashes NONE = new CarriedHashes();

    @Nullable
    private final int[] indexChannels;
    private final int hashChannel;
    @Nullable
    private List<Block> hashBlocks;
    private long retainedSizeInBytes;

    public static CarriedHashes create(OptionalInt carriedHashChannel)
    {
        if (carriedHashChannel.isEmpty()) {
            return NONE;
        }
        return new CarriedHashes(carriedHashChannel.orElseThrow());
    }

    private CarriedHashes()
    {
        indexChannels = null;
        hashChannel = -1;
    }

    private CarriedHashes(int hashChannel)
    {
        this.indexChannels = IntStream.range(0, hashChannel).toArray();
        this.hashChannel = hashChannel;
        this.hashBlocks = new ArrayList<>();
    }

    /**
     * Holds the hashes of a page bound for the index, and returns the page without them. The
     * index skips empty pages, so the hashes stay one block per index page.
     */
    public Page addIndexPage(Page page)
    {
        if (hashBlocks != null && page.getPositionCount() > 0) {
            Block hashBlock = page.getBlock(hashChannel);
            hashBlocks.add(hashBlock);
            retainedSizeInBytes += hashBlock.getRetainedSizeInBytes();
        }
        return strip(page);
    }

    /**
     * Returns the page without its hashes, for a page that bypasses the index.
     */
    public Page strip(Page page)
    {
        if (indexChannels == null) {
            return page;
        }
        return page.getColumns(indexChannels);
    }

    public long getRetainedSizeInBytes()
    {
        return retainedSizeInBytes;
    }

    /**
     * Returns the held hashes and drops them. Once the hashes are dropped, the lookup source
     * hashes the index rows itself.
     */
    public Optional<List<Block>> take()
    {
        Optional<List<Block>> hashes = Optional.ofNullable(hashBlocks);
        drop();
        return hashes;
    }

    public void drop()
    {
        if (hashBlocks != null) {
            hashBlocks = null;
            retainedSizeInBytes = 0;
        }
    }
}
