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
package io.trino.server.protocol.spooling.encoding;

import io.airlift.slice.DynamicSliceOutput;
import io.trino.client.spooling.DataAttributes;
import io.trino.server.protocol.spooling.QueryDataEncoder;
import io.trino.spi.Page;

import java.io.IOException;
import java.io.OutputStream;
import java.util.List;

import static io.trino.client.spooling.DataAttribute.SEGMENT_SIZE;
import static io.trino.client.spooling.DataAttribute.UNCOMPRESSED_SIZE;
import static java.lang.Math.clamp;
import static java.util.Objects.requireNonNull;

public abstract class CompressedQueryDataEncoder
        implements QueryDataEncoder
{
    private static final int MIN_INITIAL_BUFFER_SIZE = 256;
    private static final int MAX_INITIAL_BUFFER_SIZE = 64 * 1024 * 1024;

    protected final QueryDataEncoder delegate;
    private final int compressionThreshold;

    protected CompressedQueryDataEncoder(QueryDataEncoder delegate, int compressionThreshold)
    {
        this.delegate = requireNonNull(delegate, "delegate is null");
        this.compressionThreshold = compressionThreshold;
    }

    @Override
    public DataAttributes encodeTo(OutputStream output, List<Page> pages)
            throws IOException
    {
        DynamicSliceOutput buffer = new DynamicSliceOutput(initialBufferSize(pages));
        DataAttributes attributes = delegate.encodeTo(buffer, pages);
        int uncompressedSize = attributes.get(SEGMENT_SIZE, Integer.class);
        byte[] bytes = buffer.getUnderlyingSlice().byteArray();

        // Do not compress data if below threshold
        if (uncompressedSize < compressionThreshold) {
            output.write(bytes, 0, uncompressedSize);
            return attributes;
        }

        return attributes
                .toBuilder()
                // Compress directly from the backing array (only the first uncompressedSize bytes are read) to avoid copying the whole segment
                .set(SEGMENT_SIZE, compress(bytes, uncompressedSize, output)) // actual size of compressed data
                .set(UNCOMPRESSED_SIZE, uncompressedSize) // expected by the decoder if the data is compressed
                .build();
    }

    @Override
    public void close()
    {
        delegate.close();
    }

    protected abstract int compress(byte[] buffer, int uncompressedSize, OutputStream output)
            throws IOException;

    protected static int initialBufferSize(List<Page> pages)
    {
        long totalSize = 0;
        for (int i = 0; i < pages.size(); i++) {
            totalSize += pages.get(i).getSizeInBytes();
        }
        return (int) clamp(totalSize, MIN_INITIAL_BUFFER_SIZE, MAX_INITIAL_BUFFER_SIZE);
    }
}
