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

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import jakarta.annotation.Nullable;

import java.nio.ByteBuffer;
import java.util.function.IntConsumer;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.execution.buffer.PagesSerdeUtil.SERIALIZED_PAGE_COMPRESSED_SIZE_OFFSET;
import static io.trino.execution.buffer.PagesSerdeUtil.SERIALIZED_PAGE_HEADER_SIZE;
import static java.lang.Math.min;

/**
 * Reassembles serialized pages, one at a time, from content chunks as they arrive, copying each page once into its own array.
 */
final class SerializedPageAssembler
{
    private static final int MAX_ARRAY_SIZE = Integer.MAX_VALUE - 8;

    private final byte[] pageHeader = new byte[SERIALIZED_PAGE_HEADER_SIZE];
    private int headerPosition;
    @Nullable
    private byte[] page;
    private int pagePosition;

    /**
     * Consumes bytes of the current page from the content. Returns the page once it is complete, or null if the
     * content ran out first. The full serialized size of the page is passed to {@code sizeCheck} before its array
     * is allocated, so a check that throws prevents the allocation.
     */
    @Nullable
    public Slice read(ByteBuffer content, IntConsumer sizeCheck)
    {
        if (page == null) {
            int count = min(content.remaining(), pageHeader.length - headerPosition);
            content.get(pageHeader, headerPosition, count);
            headerPosition += count;
            if (headerPosition < pageHeader.length) {
                return null;
            }
            headerPosition = 0;
            int compressedSize = Slices.wrappedBuffer(pageHeader).getInt(SERIALIZED_PAGE_COMPRESSED_SIZE_OFFSET);
            checkState(compressedSize >= 0 && compressedSize <= MAX_ARRAY_SIZE - SERIALIZED_PAGE_HEADER_SIZE, "Invalid serialized page size: %s", compressedSize);
            sizeCheck.accept(SERIALIZED_PAGE_HEADER_SIZE + compressedSize);
            page = new byte[SERIALIZED_PAGE_HEADER_SIZE + compressedSize];
            System.arraycopy(pageHeader, 0, page, 0, SERIALIZED_PAGE_HEADER_SIZE);
            pagePosition = SERIALIZED_PAGE_HEADER_SIZE;
        }
        int count = min(content.remaining(), page.length - pagePosition);
        content.get(page, pagePosition, count);
        pagePosition += count;
        if (pagePosition < page.length) {
            return null;
        }
        Slice completePage = Slices.wrappedBuffer(page);
        page = null;
        return completePage;
    }

    /**
     * Returns true if part of a page has been read.
     */
    public boolean hasPartialPage()
    {
        return headerPosition > 0 || page != null;
    }
}
