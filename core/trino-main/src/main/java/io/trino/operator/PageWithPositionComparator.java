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

import io.trino.spi.Page;

public interface PageWithPositionComparator
{
    int compareTo(Page left, int leftPosition, Page right, int rightPosition);

    /**
     * Returns a signed {@code long} that orders rows consistently with {@link #compareTo}: when
     * the prefixes of two rows differ, the row with the smaller signed prefix ({@code <}) comes
     * first (unlike {@link PageOrdering#fillSortKeyPrefixes}, which produces unsigned prefixes).
     * Rows with equal prefixes have to be compared with {@link #compareTo}. A comparator that
     * cannot derive such a value returns the same prefix for every row.
     */
    default long sortKeyPrefix(Page page, int position)
    {
        return 0;
    }
}
