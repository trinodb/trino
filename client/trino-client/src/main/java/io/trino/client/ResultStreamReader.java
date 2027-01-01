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
package io.trino.client;

import com.google.common.io.ByteStreams;
import io.trino.client.ResultStreamFormat.Compression;
import jakarta.annotation.Nullable;
import okhttp3.Headers;
import okhttp3.MediaType;
import okhttp3.Response;

import java.io.ByteArrayInputStream;
import java.io.Closeable;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.client.ResultStreamFormat.ACKNOWLEDGE_PARAMETER;
import static io.trino.client.ResultStreamFormat.COMPRESSION_PARAMETER;
import static io.trino.client.ResultStreamFormat.FRAME_HEADER_SIZE;
import static io.trino.client.ResultStreamFormat.HEADERS;
import static io.trino.client.ResultStreamFormat.MAGIC;
import static io.trino.client.ResultStreamFormat.PADDING;
import static io.trino.client.ResultStreamFormat.RESULT;
import static io.trino.client.ResultStreamFormat.RESULT_STREAM;
import static io.trino.client.ResultStreamFormat.ROWS;
import static io.trino.client.ResultStreamFormat.VERSION;
import static io.trino.client.ResultStreamFormat.VERSION_PARAMETER;
import static io.trino.client.TrinoJsonCodec.jsonCodec;
import static io.trino.client.spooling.encoding.DecompressionUtils.decompressLZ4;
import static io.trino.client.spooling.encoding.DecompressionUtils.decompressZstd;
import static java.lang.String.format;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;

/**
 * Reads the messages of a response in the {@link ResultStreamFormat}.
 */
final class ResultStreamReader
        implements Closeable
{
    private static final Compression[] COMPRESSIONS = Compression.values();
    private static final TrinoJsonCodec<Map<String, List<String>>> HEADERS_CODEC = headersCodec();

    private final Response response;
    private final InputStream input;
    private final byte[] frameHeader = new byte[FRAME_HEADER_SIZE];
    private final TrinoJsonCodec<QueryResults> resultsCodec;
    private final Runnable keepaliveListener;
    private boolean started;

    /**
     * @param keepaliveListener called when something arrives that is not a part of a message
     */
    public ResultStreamReader(Response response, TrinoJsonCodec<QueryResults> resultsCodec, Runnable keepaliveListener)
    {
        this.response = requireNonNull(response, "response is null");
        this.input = response.body().byteStream();
        this.resultsCodec = requireNonNull(resultsCodec, "resultsCodec is null");
        this.keepaliveListener = requireNonNull(keepaliveListener, "keepaliveListener is null");
    }

    /**
     * Accepts a result stream, and JSON from a server that does not know result streams.
     */
    public static String acceptHeader(Compression compression)
    {
        return format(
                "%s;%s=%s;%s=%s;%s=true, application/json;q=0.5",
                RESULT_STREAM,
                VERSION_PARAMETER,
                VERSION,
                COMPRESSION_PARAMETER,
                compression.name().toLowerCase(ENGLISH),
                ACKNOWLEDGE_PARAMETER);
    }

    public static boolean isResultStream(Response response)
    {
        MediaType type = response.body().contentType();
        return type != null && RESULT_STREAM.equals(type.type() + "/" + type.subtype());
    }

    /**
     * Waits for the next message. Returns nothing at the end of the stream.
     */
    public synchronized Optional<Message> next()
            throws IOException
    {
        if (!started) {
            int magic = ByteBuffer.wrap(readPayload(Integer.BYTES)).order(LITTLE_ENDIAN).getInt();
            if (magic != MAGIC) {
                throw new IOException(format("Response is not a result stream, it starts with %08x", magic));
            }
            started = true;
        }

        Rows rows = null;
        Headers headers = Headers.of();
        long size = 0;
        while (true) {
            int headerBytes = ByteStreams.read(input, frameHeader, 0, FRAME_HEADER_SIZE);
            if (headerBytes == 0 && rows == null) {
                return Optional.empty();
            }
            if (headerBytes < FRAME_HEADER_SIZE) {
                throw new EOFException("Result stream ended within a message");
            }
            ByteBuffer header = ByteBuffer.wrap(frameHeader).order(LITTLE_ENDIAN);
            byte type = header.get();
            byte compression = header.get();
            header.getShort();
            int payloadSize = header.getInt();
            int uncompressedSize = header.getInt();
            int rowCount = header.getInt();
            size += FRAME_HEADER_SIZE + payloadSize;
            switch (type) {
                case PADDING:
                    ByteStreams.skipFully(input, payloadSize);
                    keepaliveListener.run();
                    break;
                case ROWS:
                    rows = new Rows(decompress(compression, readPayload(payloadSize), uncompressedSize), rowCount);
                    break;
                case HEADERS:
                    headers = toHeaders(HEADERS_CODEC.fromJson(new ByteArrayInputStream(readPayload(payloadSize))));
                    break;
                case RESULT:
                    return Optional.of(new Message(headers, resultsCodec.fromJson(new ByteArrayInputStream(readPayload(payloadSize))), rows, size));
                default:
                    throw new IOException("Unknown type of result stream frame: " + type);
            }
        }
    }

    private byte[] readPayload(int size)
            throws IOException
    {
        byte[] payload = new byte[size];
        ByteStreams.readFully(input, payload);
        return payload;
    }

    private static byte[] decompress(byte compression, byte[] payload, int uncompressedSize)
            throws IOException
    {
        checkArgument(compression >= 0 && compression < COMPRESSIONS.length, "Unknown compression of result stream frame: %s", compression);
        if (COMPRESSIONS[compression] == Compression.NONE) {
            return payload;
        }
        byte[] output = new byte[uncompressedSize];
        int size = decompress(COMPRESSIONS[compression], payload, output);
        if (size != uncompressedSize) {
            throw new IOException(format("Expected %s bytes of rows, but got %s", uncompressedSize, size));
        }
        return output;
    }

    private static int decompress(Compression compression, byte[] payload, byte[] output)
            throws IOException
    {
        switch (compression) {
            case LZ4:
                return decompressLZ4(payload, output);
            case ZSTD:
                return decompressZstd(payload, output);
            case NONE:
                break;
        }
        throw new IllegalArgumentException("Not a compression: " + compression);
    }

    private static Headers toHeaders(Map<String, List<String>> values)
    {
        Headers.Builder headers = new Headers.Builder();
        values.forEach((name, list) -> list.forEach(value -> headers.addUnsafeNonAscii(name, value)));
        return headers.build();
    }

    @SuppressWarnings("unchecked")
    private static TrinoJsonCodec<Map<String, List<String>>> headersCodec()
    {
        return (TrinoJsonCodec<Map<String, List<String>>>) (TrinoJsonCodec<?>) jsonCodec(Map.class);
    }

    /**
     * Waits while another thread reads, which can take as long as the query. Cancel the call first to avoid that.
     */
    @Override
    public synchronized void close()
    {
        response.close();
    }

    static final class Message
    {
        private final Headers headers;
        private final QueryResults results;
        @Nullable
        private final Rows rows;
        private final long size;

        private Message(Headers headers, QueryResults results, @Nullable Rows rows, long size)
        {
            this.headers = requireNonNull(headers, "headers is null");
            this.results = requireNonNull(results, "results is null");
            this.rows = rows;
            this.size = size;
        }

        public Headers getHeaders()
        {
            return headers;
        }

        public QueryResults getResults()
        {
            return results;
        }

        public Optional<Rows> getRows()
        {
            return Optional.ofNullable(rows);
        }

        /**
         * The number of bytes the message took in the stream.
         */
        public long getSize()
        {
            return size;
        }
    }

    /**
     * Rows in the {@link io.trino.client.columnar.ColumnarFormat}.
     */
    static final class Rows
    {
        private final byte[] data;
        private final long count;

        private Rows(byte[] data, long count)
        {
            this.data = requireNonNull(data, "data is null");
            this.count = count;
        }

        public byte[] getData()
        {
            return data;
        }

        public long getCount()
        {
            return count;
        }
    }
}
