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

import io.airlift.slice.SizeOf;
import io.trino.spi.Page;
import jakarta.annotation.Nullable;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.operator.PagesIndexOrdering.CARDINALITY_SAMPLE_POSITIONS;
import static io.trino.operator.PagesIndexOrdering.MIN_SORT_KEY_PREFIX_POSITIONS;
import static io.trino.operator.PagesIndexOrdering.sampleCardinalityTooLow;
import static java.util.Objects.requireNonNull;

/**
 * Per-operator buffer for filling sort key prefixes from incoming pages and abandoning them when
 * the leading sample shows low prefix cardinality (unless prefixes decide ties).
 */
final class PageSortKeyPrefixBuffer
{
    private static final long INSTANCE_SIZE = instanceSize(PageSortKeyPrefixBuffer.class);

    private final PageOrdering ordering;
    private boolean usePrefixes;
    private boolean cardinalityChecked;
    private long[] prefixBuffer = new long[0];
    private long[] sampleBuffer = new long[0];
    private int sampleCount;

    PageSortKeyPrefixBuffer(PageOrdering ordering)
    {
        this.ordering = requireNonNull(ordering, "ordering is null");
        this.usePrefixes = ordering.hasSortKeyPrefixes();
        // exact tie-deciding prefixes settle comparisons even at low cardinality, so never bail out
        this.cardinalityChecked = !usePrefixes || ordering.sortKeyPrefixDecidesTies();
    }

    public boolean isEnabled()
    {
        return usePrefixes;
    }

    public long sizeOf()
    {
        return INSTANCE_SIZE + SizeOf.sizeOf(prefixBuffer) + SizeOf.sizeOf(sampleBuffer);
    }

    @Nullable
    public long[] fill(Page page, Runnable onDisable)
    {
        if (!usePrefixes) {
            return null;
        }
        int positionCount = page.getPositionCount();
        if (prefixBuffer.length < positionCount) {
            prefixBuffer = new long[positionCount];
        }
        ordering.fillSortKeyPrefixes(page, prefixBuffer);
        if (!cardinalityChecked && positionCount > 0) {
            if (sampleCount == 0 && positionCount >= MIN_SORT_KEY_PREFIX_POSITIONS) {
                cardinalityChecked = true;
                if (sampleCardinalityTooLow(prefixBuffer, Math.min(positionCount, CARDINALITY_SAMPLE_POSITIONS))) {
                    disable(onDisable);
                    return null;
                }
            }
            else {
                if (sampleBuffer.length == 0) {
                    sampleBuffer = new long[MIN_SORT_KEY_PREFIX_POSITIONS];
                }
                int toCopy = Math.min(positionCount, MIN_SORT_KEY_PREFIX_POSITIONS - sampleCount);
                System.arraycopy(prefixBuffer, 0, sampleBuffer, sampleCount, toCopy);
                sampleCount += toCopy;
                if (sampleCount == MIN_SORT_KEY_PREFIX_POSITIONS) {
                    cardinalityChecked = true;
                    boolean tooLow = sampleCardinalityTooLow(sampleBuffer, sampleCount);
                    sampleBuffer = new long[0];
                    if (tooLow) {
                        disable(onDisable);
                        return null;
                    }
                }
            }
        }
        return prefixBuffer;
    }

    private void disable(Runnable onDisable)
    {
        usePrefixes = false;
        prefixBuffer = new long[0];
        sampleBuffer = new long[0];
        onDisable.run();
    }
}
