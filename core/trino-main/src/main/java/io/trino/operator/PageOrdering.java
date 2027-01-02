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

import com.google.common.collect.ImmutableList;
import io.trino.spi.Page;

import java.util.Arrays;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;

/**
 * Ordering over {@link Page} positions combining a {@link PageWithPositionComparator} with
 * optional compiled sort key prefix fillers.
 * <p>
 * Filled prefixes compare unsigned ({@link Long#compareUnsigned}), unlike
 * {@link PageWithPositionComparator#sortKeyPrefix} which compares signed. When
 * {@link #sortKeyPrefixDecidesTies()} is true, equal prefixes imply equal rows under the
 * comparator across all pages without null collisions; otherwise callers break equal prefixes
 * with the comparator.
 */
public class PageOrdering
{
    private final PageWithPositionComparator comparator;
    private final List<PageSortKeyPrefixFiller> prefixFillers;
    private final boolean sortKeyPrefixDecidesTies;
    private final boolean singleSortKeyPrefixExact;

    /**
     * @param singleSortKeyPrefixExact whether there is one sort key, and values with equal prefixes are equal.
     *         Nulls can have the prefix of the smallest or largest value.
     */
    public PageOrdering(PageWithPositionComparator comparator, List<PageSortKeyPrefixFiller> prefixFillers, boolean sortKeyPrefixDecidesTies, boolean singleSortKeyPrefixExact)
    {
        this.comparator = requireNonNull(comparator, "comparator is null");
        this.prefixFillers = ImmutableList.copyOf(requireNonNull(prefixFillers, "prefixFillers is null"));
        checkArgument(!sortKeyPrefixDecidesTies || !this.prefixFillers.isEmpty(), "sortKeyPrefixDecidesTies requires prefix fillers");
        this.sortKeyPrefixDecidesTies = sortKeyPrefixDecidesTies;
        this.singleSortKeyPrefixExact = singleSortKeyPrefixExact;
    }

    public static PageOrdering comparatorOnly(PageWithPositionComparator comparator)
    {
        return new PageOrdering(comparator, ImmutableList.of(), false, false);
    }

    public PageWithPositionComparator getComparator()
    {
        return comparator;
    }

    public boolean hasSortKeyPrefixes()
    {
        return !prefixFillers.isEmpty();
    }

    public boolean sortKeyPrefixDecidesTies()
    {
        return sortKeyPrefixDecidesTies;
    }

    public void fillSortKeyPrefixes(Page page, long[] prefixes)
    {
        Arrays.fill(prefixes, 0, page.getPositionCount(), 0L);
        for (PageSortKeyPrefixFiller prefixFiller : prefixFillers) {
            prefixFiller.fill(page, prefixes);
        }
    }

    /**
     * Fill prefixes of the first sort key alone, reading no other channel of the page. They compare
     * unsigned like the prefixes of all sort keys, but not with those. Equal prefixes decide nothing,
     * except for those that {@link #firstSortKeyPrefixDecidesTies} accepts.
     */
    public void fillFirstSortKeyPrefixes(Page page, long[] prefixes)
    {
        checkState(hasSortKeyPrefixes(), "Ordering has no sort key prefixes");
        Arrays.fill(prefixes, 0, page.getPositionCount(), 0L);
        prefixFillers.getFirst().fill(page, prefixes);
    }

    /**
     * Whether all rows with this prefix of the first sort key are equal under the comparator.
     */
    public boolean firstSortKeyPrefixDecidesTies(long prefix)
    {
        // A null has prefix 0 or -1, which the smallest or largest value can have too
        return singleSortKeyPrefixExact && prefix != 0 && prefix != -1;
    }
}
