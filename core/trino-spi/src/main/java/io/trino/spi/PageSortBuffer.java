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
package io.trino.spi;

import java.util.Iterator;

/**
 * Collects pages of rows and sorts them. A buffer is used once: pages are added, then the rows are sorted, and
 * afterwards the buffer accepts no more pages and cannot be sorted again. A buffer is not thread safe, and its memory
 * is freed by dropping the references to it and to the iterator returned by {@link #sort()}.
 */
public interface PageSortBuffer
{
    /**
     * Adds the rows of a page. The buffer may keep the page or copy its rows, so use {@link #getRetainedSizeInBytes()}
     * for the memory it holds rather than the sizes of the added pages.
     */
    void addPage(Page page);

    /**
     * Returns the memory held by the buffer, plus the working memory that {@link #sort()} will need, as far as the
     * buffer accounts for it in advance. That matters because a caller cannot report memory while the sort runs, so
     * working memory that is left out of this size goes unreported.
     */
    long getRetainedSizeInBytes();

    /**
     * Sorts the added rows. This can be called only once.
     *
     * @return Iterator of sorted pages.
     */
    Iterator<Page> sort();
}
