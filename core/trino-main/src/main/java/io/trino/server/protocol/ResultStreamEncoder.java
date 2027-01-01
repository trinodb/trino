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
package io.trino.server.protocol;

import com.google.common.collect.ListMultimap;
import io.airlift.compress.v3.Compressor;
import io.airlift.compress.v3.lz4.Lz4Compressor;
import io.airlift.compress.v3.zstd.ZstdCompressor;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.Session;
import io.trino.client.QueryResults;
import io.trino.client.ResultStreamFormat.Compression;
import io.trino.server.protocol.ResultStreamOptions.Encoding;
import io.trino.server.protocol.arrow.ArrowBatch;
import io.trino.server.protocol.arrow.ArrowEncoder;
import io.trino.server.protocol.columnar.ColumnarEncoder;
import io.trino.server.protocol.columnar.ColumnarOutput;
import io.trino.spi.Page;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Optional;

import static io.trino.client.ResultStreamFormat.FRAME_HEADER_SIZE;
import static io.trino.client.ResultStreamFormat.HEADERS;
import static io.trino.client.ResultStreamFormat.RESULT;
import static io.trino.client.ResultStreamFormat.ROWS;
import static java.util.Objects.requireNonNull;

/// Encodes messages of a [io.trino.client.ResultStreamFormat].
final class ResultStreamEncoder
{
    // Fewer bytes rarely take fewer packets when compressed
    private static final int MIN_COMPRESSED_SIZE = 4096;

    private final JsonMapper mapper;
    private final Encoding encoding;
    private final Compression compression;
    private final Optional<Compressor> compressor;

    // Reused, because each buffer is as large as the largest message
    private ColumnarOutput output = new ColumnarOutput(0);
    private byte[] compressed = new byte[0];
    private ColumnarEncoder columnarEncoder;
    private ArrowEncoder arrowEncoder;
    private ArrowBatch arrowBatch;
    private DynamicSliceOutput arrowOutput;

    public ResultStreamEncoder(JsonMapper mapper, Encoding encoding, Compression compression)
    {
        this.mapper = requireNonNull(mapper, "mapper is null");
        this.encoding = requireNonNull(encoding, "encoding is null");
        this.compression = requireNonNull(compression, "compression is null");
        this.compressor = switch (compression) {
            case NONE -> Optional.empty();
            case LZ4 -> Optional.of(Lz4Compressor.create());
            case ZSTD -> Optional.of(ZstdCompressor.create());
        };
    }

    public byte[] encodeResult(QueryResults results, ListMultimap<String, String> headers)
    {
        return encode(Optional.empty(), results, headers);
    }

    public byte[] encodeRows(Session session, List<OutputColumn> columns, List<Page> pages, QueryResults results, ListMultimap<String, String> headers)
    {
        int rowCount = pages.stream()
                .mapToInt(Page::getPositionCount)
                .sum();
        Frame rows = switch (encoding) {
            case COLUMNAR -> encodeColumnar(session, columns, pages, rowCount);
            case ARROW -> encodeArrow(session, columns, pages, rowCount);
        };
        return encode(Optional.of(rows), results, headers);
    }

    /// Whether the rows have a schema of their own, which a client should also get when there are no rows.
    public boolean needsSchema()
    {
        return encoding == Encoding.ARROW && arrowEncoder == null;
    }

    private Frame encodeColumnar(Session session, List<OutputColumn> columns, List<Page> pages, int rowCount)
    {
        if (columnarEncoder == null) {
            columnarEncoder = new ColumnarEncoder(session, columns, mapper);
        }
        output.reset();
        columnarEncoder.encode(pages, output);
        return compress(rowCount);
    }

    private Frame encodeArrow(Session session, List<OutputColumn> columns, List<Page> pages, int rowCount)
    {
        if (arrowEncoder == null) {
            arrowEncoder = new ArrowEncoder(session, columns, mapper);
            arrowBatch = new ArrowBatch(compression, MIN_COMPRESSED_SIZE);
            arrowOutput = new DynamicSliceOutput(0);
        }
        arrowOutput.reset();
        try {
            arrowEncoder.encode(pages, arrowBatch, arrowOutput);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        Slice payload = arrowOutput.slice();
        return new Frame(ROWS, Compression.NONE, payload, payload.length(), rowCount);
    }

    /// Frees the buffers. They are allocated again if there is another message.
    public void release()
    {
        output = new ColumnarOutput(0);
        compressed = new byte[0];
        columnarEncoder = null;
        arrowEncoder = null;
        arrowBatch = null;
        arrowOutput = null;
    }

    private Frame compress(int rowCount)
    {
        int size = output.size();
        if (compressor.isPresent() && size >= MIN_COMPRESSED_SIZE) {
            int maxCompressedLength = compressor.get().maxCompressedLength(size);
            if (compressed.length < maxCompressedLength) {
                compressed = new byte[maxCompressedLength];
            }
            int compressedSize = compressor.get().compress(output.slice().byteArray(), 0, size, compressed, 0, compressed.length);
            if (compressedSize < size) {
                return new Frame(ROWS, compression, Slices.wrappedBuffer(compressed, 0, compressedSize), size, rowCount);
            }
        }
        return new Frame(ROWS, Compression.NONE, output.slice().slice(0, size), size, rowCount);
    }

    private byte[] encode(Optional<Frame> rows, QueryResults results, ListMultimap<String, String> headers)
    {
        Optional<Frame> headersFrame = Optional.empty();
        if (!headers.isEmpty()) {
            headersFrame = Optional.of(jsonFrame(HEADERS, headers.asMap()));
        }
        Frame resultFrame = jsonFrame(RESULT, results);

        Slice message = Slices.allocate(rows.map(Frame::size).orElse(0) + headersFrame.map(Frame::size).orElse(0) + resultFrame.size());
        int offset = 0;
        if (rows.isPresent()) {
            offset = rows.get().writeTo(message, offset);
        }
        if (headersFrame.isPresent()) {
            offset = headersFrame.get().writeTo(message, offset);
        }
        resultFrame.writeTo(message, offset);
        return message.byteArray();
    }

    private Frame jsonFrame(byte type, Object value)
    {
        Slice json = Slices.wrappedBuffer(mapper.writeValueAsBytes(value));
        return new Frame(type, Compression.NONE, json, json.length(), 0);
    }

    record Frame(byte type, Compression compression, Slice payload, int uncompressedSize, int rows)
    {
        Frame
        {
            requireNonNull(compression, "compression is null");
            requireNonNull(payload, "payload is null");
        }

        public int size()
        {
            return FRAME_HEADER_SIZE + payload.length();
        }

        /// Returns the offset after the frame.
        public int writeTo(Slice output, int offset)
        {
            output.setByte(offset, type);
            output.setByte(offset + 1, compression.ordinal());
            output.setShort(offset + 2, 0);
            output.setInt(offset + 4, payload.length());
            output.setInt(offset + 8, uncompressedSize);
            output.setInt(offset + 12, rows);
            output.setBytes(offset + FRAME_HEADER_SIZE, payload);
            return offset + size();
        }
    }
}
