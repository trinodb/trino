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
package io.trino.client.spooling.encoding;

import com.google.common.io.ByteStreams;
import io.trino.client.CloseableIterator;
import io.trino.client.QueryDataDecoder;
import io.trino.client.spooling.DataAttributes;

import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Optional;

import static io.trino.client.spooling.DataAttribute.SEGMENT_SIZE;
import static io.trino.client.spooling.DataAttribute.UNCOMPRESSED_SIZE;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

public abstract class CompressedQueryDataDecoder
        implements QueryDataDecoder
{
    protected final QueryDataDecoder delegate;

    public CompressedQueryDataDecoder(QueryDataDecoder delegate)
    {
        this.delegate = requireNonNull(delegate, "delegate is null");
    }

    /**
     * @return the number of bytes written to {@code output}
     */
    abstract int decompress(byte[] input, byte[] output);

    @Override
    public CloseableIterator<List<Object>> decode(InputStream stream, DataAttributes metadata)
            throws IOException
    {
        Optional<Integer> uncompressedSize = metadata.getOptional(UNCOMPRESSED_SIZE, Integer.class);
        if (uncompressedSize.isEmpty()) {
            // Data not compressed - below threshold
            return delegate.decode(stream, metadata);
        }
        byte[] input;
        try (InputStream inputStream = stream) {
            int segmentSize = metadata.get(SEGMENT_SIZE, Integer.class);
            input = new byte[segmentSize];
            int read = ByteStreams.read(inputStream, input, 0, segmentSize);
            if (read == segmentSize && inputStream.read() != -1) {
                read++;
            }
            checkSize("compressed", segmentSize, read);
        }
        return decompressAndDecode(input, uncompressedSize.get(), metadata);
    }

    @Override
    public CloseableIterator<List<Object>> decode(byte[] input, DataAttributes metadata)
            throws IOException
    {
        Optional<Integer> uncompressedSize = metadata.getOptional(UNCOMPRESSED_SIZE, Integer.class);
        if (uncompressedSize.isEmpty()) {
            // Data not compressed - below threshold
            return delegate.decode(input, metadata);
        }
        checkSize("compressed", metadata.get(SEGMENT_SIZE, Integer.class), input.length);
        return decompressAndDecode(input, uncompressedSize.get(), metadata);
    }

    private CloseableIterator<List<Object>> decompressAndDecode(byte[] input, int uncompressedSize, DataAttributes metadata)
            throws IOException
    {
        byte[] output = new byte[uncompressedSize];
        checkSize("decompressed", uncompressedSize, decompress(input, output));
        return delegate.decode(output, metadata);
    }

    private static void checkSize(String kind, int expected, int actual)
            throws IOException
    {
        if (actual != expected) {
            // Readers stop at the first byte past the expected size, so a larger count is only a lower bound
            throw new IOException(format("Expected %s size %d bytes, got %s", kind, expected, actual > expected ? "more" : String.valueOf(actual)));
        }
    }
}
