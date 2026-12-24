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
package io.trino.execution.v2.join;

import io.trino.spi.Page;
import jakarta.annotation.Nullable;

import static io.airlift.slice.SizeOf.sizeOfIntArray;

/**
 * Per-driver staging scratch for {@link UnchainedJoinTable.Builder} and {@link JoinRowFormat}.
 * <p>
 * Holds reusable tile buffers and per-page variable-width sizes so {@code bytesToAdd} and
 * {@code addPage} compute variable-width sizes and packed-pointer feasibility once per page.
 * Cached plans are guarded by the target builder's identity and monotonic {@code stateEpoch}, so
 * any intervening append, clear, detach, or wide promotion safely invalidates the plan.
 * <p>
 * Callers must invoke {@link #clearPage()} (for example in a {@code finally} block around a
 * single staging step) so borrowed {@link Page} references are never retained across returns.
 */
public final class StagingScratch
{
    private static final int[] EMPTY_INTS = new int[0];

    // Lazily allocated tile buffers, one int for each of a tile's 128 rows
    int[] entryOffsets = EMPTY_INTS;
    int[] variableOffsets = EMPTY_INTS;
    // Variable-width bytes of each row of the page, so it grows to the largest page's position count
    int[] entrySizes = EMPTY_INTS;

    @Nullable
    private Page preparedPage;
    @Nullable
    private JoinRowFormat preparedFormat;
    @Nullable
    private UnchainedJoinTable.Builder preparedBuilder;
    private long preparedEpoch;
    private boolean preparedFitsPacked;
    private int preparedFirstChunkSize = -1;
    private boolean preparedHasVariableSizes;

    public long retainedSizeInBytes()
    {
        long bytes = 0;
        if (entryOffsets.length > 0) {
            bytes += sizeOfIntArray(entryOffsets.length);
        }
        if (variableOffsets.length > 0) {
            bytes += sizeOfIntArray(variableOffsets.length);
        }
        if (entrySizes.length > 0) {
            bytes += sizeOfIntArray(entrySizes.length);
        }
        return bytes;
    }

    /**
     * Drops any transient {@link Page}, {@link JoinRowFormat}, and {@link UnchainedJoinTable.Builder}
     * references while keeping the reusable primitive arrays allocated for subsequent pages.
     */
    public void clearPage()
    {
        preparedPage = null;
        preparedFormat = null;
        preparedBuilder = null;
        preparedEpoch = 0;
        preparedFitsPacked = false;
        preparedFirstChunkSize = -1;
        preparedHasVariableSizes = false;
    }

    /**
     * Drops transient references and releases all scratch arrays so {@link #retainedSizeInBytes()} returns 0.
     */
    public void reset()
    {
        clearPage();
        entryOffsets = EMPTY_INTS;
        variableOffsets = EMPTY_INTS;
        entrySizes = EMPTY_INTS;
    }

    int[] ensureEntrySizes(int positionCount)
    {
        if (entrySizes.length < positionCount) {
            entrySizes = new int[positionCount];
        }
        return entrySizes;
    }

    int[] ensureEntryOffsets()
    {
        if (entryOffsets.length < JoinRowFormat.TILE_ROWS) {
            entryOffsets = new int[JoinRowFormat.TILE_ROWS];
        }
        return entryOffsets;
    }

    int[] ensureVariableOffsets()
    {
        if (variableOffsets.length < JoinRowFormat.TILE_ROWS) {
            variableOffsets = new int[JoinRowFormat.TILE_ROWS];
        }
        return variableOffsets;
    }

    void prepare(
            Page page,
            JoinRowFormat format,
            UnchainedJoinTable.Builder builder,
            long stateEpoch,
            boolean fitsPacked,
            int firstChunkSize,
            boolean hasVariableSizes)
    {
        this.preparedPage = page;
        this.preparedFormat = format;
        this.preparedBuilder = builder;
        this.preparedEpoch = stateEpoch;
        this.preparedFitsPacked = fitsPacked;
        this.preparedFirstChunkSize = firstChunkSize;
        this.preparedHasVariableSizes = hasVariableSizes;
        if (hasVariableSizes) {
            // Allocate the fixed 128-row tile buffers during planning so addPage does not grow scratch memory
            ensureVariableOffsets();
            if (format.overflow()) {
                ensureEntryOffsets();
            }
        }
    }

    boolean matchesBuilder(Page page, UnchainedJoinTable.Builder builder, long stateEpoch)
    {
        return preparedPage == page && preparedBuilder == builder && preparedEpoch == stateEpoch;
    }

    boolean hasSizesFor(Page page, JoinRowFormat format)
    {
        return preparedHasVariableSizes
                && preparedPage == page
                && preparedFormat != null
                && preparedFormat.sameVariableLayout(format);
    }

    boolean preparedFitsPacked()
    {
        return preparedFitsPacked;
    }

    int preparedFirstChunkSize()
    {
        return preparedFirstChunkSize;
    }
}
