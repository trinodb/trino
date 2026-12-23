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
import io.airlift.http.client.ResponseTooLargeException;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;

import java.io.EOFException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.trino.server.PagesInputStreamFactory.SERIALIZED_PAGES_MAGIC;
import static java.lang.String.format;

/**
 * Decodes a serialized pages response from body chunks as they arrive, copying each page once into its own array.
 * A page whose declared size takes the response past the content length limit fails before its array is allocated.
 */
public class SerializedPagesDecoder
{
    private static final int CHECKSUM_OFFSET = Integer.BYTES;
    private static final int PAGES_COUNT_OFFSET = CHECKSUM_OFFSET + Long.BYTES;
    private static final int RESPONSE_HEADER_SIZE = PAGES_COUNT_OFFSET + Integer.BYTES;

    private final long maxResponseContentLength;
    private final byte[] responseHeader = new byte[RESPONSE_HEADER_SIZE];
    private final SerializedPageAssembler pageAssembler = new SerializedPageAssembler();
    private final ImmutableList.Builder<Slice> pages = ImmutableList.builder();

    private boolean responseHeaderRead;
    private long checksum;
    private int pagesCount;
    private long responseContentLength;
    private int headerPosition;

    public SerializedPagesDecoder(long maxResponseContentLength)
    {
        checkArgument(maxResponseContentLength > 0, "maxResponseContentLength must be positive: %s", maxResponseContentLength);
        this.maxResponseContentLength = maxResponseContentLength;
    }

    /**
     * Consumes all remaining bytes of the content.
     */
    public void decode(ByteBuffer content)
    {
        while (content.hasRemaining()) {
            if (!responseHeaderRead) {
                if (fillResponseHeader(content)) {
                    readResponseHeader();
                }
                continue;
            }
            Slice page = pageAssembler.read(content, this::addResponseContentLength);
            if (page != null) {
                pages.add(page);
            }
        }
    }

    private boolean fillResponseHeader(ByteBuffer content)
    {
        int count = Math.min(content.remaining(), responseHeader.length - headerPosition);
        content.get(responseHeader, headerPosition, count);
        headerPosition += count;
        if (headerPosition < responseHeader.length) {
            return false;
        }
        headerPosition = 0;
        return true;
    }

    private void readResponseHeader()
    {
        Slice header = Slices.wrappedBuffer(responseHeader);
        int magic = header.getInt(0);
        if (magic != SERIALIZED_PAGES_MAGIC) {
            throw new IllegalStateException(format("Invalid stream header, expected 0x%08x, but was 0x%08x", SERIALIZED_PAGES_MAGIC, magic));
        }
        checksum = header.getLong(CHECKSUM_OFFSET);
        pagesCount = header.getInt(PAGES_COUNT_OFFSET);
        addResponseContentLength(RESPONSE_HEADER_SIZE);
        responseHeaderRead = true;
    }

    private void addResponseContentLength(long length)
    {
        responseContentLength += length;
        if (responseContentLength > maxResponseContentLength) {
            throw new UncheckedIOException(new ResponseTooLargeException(format("Serialized pages response of at least %s bytes exceeds the limit of %s bytes", responseContentLength, maxResponseContentLength)));
        }
    }

    /**
     * Returns the decoded pages after the whole response has been consumed.
     */
    public List<Slice> finish()
    {
        if (!responseHeaderRead || pageAssembler.hasPartialPage()) {
            throw new UncheckedIOException(new EOFException("Serialized pages response ended in the middle of a header or page"));
        }
        return pages.build();
    }

    public long getChecksum()
    {
        checkState(responseHeaderRead, "response header not read");
        return checksum;
    }

    public int getPagesCount()
    {
        checkState(responseHeaderRead, "response header not read");
        return pagesCount;
    }
}
