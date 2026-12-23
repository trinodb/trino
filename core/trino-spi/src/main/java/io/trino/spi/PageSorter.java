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

import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.Type;

import java.util.Iterator;
import java.util.List;

public interface PageSorter
{
    /**
     * Creates an empty buffer that sorts rows of the given types. Each page added to the buffer must have one channel per
     * type.
     *
     * @param types the types of the channels of the added pages
     * @param sortChannels the channels to sort by, as indexes into {@code types}, in order of precedence
     * @param sortOrders the order of each of the {@code sortChannels}, one to one
     */
    PageSortBuffer createSortBuffer(List<Type> types, List<Integer> sortChannels, List<SortOrder> sortOrders);

    /**
     * @return Iterator of sorted pages.
     * @deprecated Use {@link #createSortBuffer(List, List, List)}, which reports the memory used by the rows and the sort.
     */
    @Deprecated
    Iterator<Page> sort(List<Type> types, List<Page> pages, List<Integer> sortChannels, List<SortOrder> sortOrders, int expectedPositions);
}
