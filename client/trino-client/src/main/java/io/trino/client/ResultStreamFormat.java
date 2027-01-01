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

/**
 * The format of a result stream: one HTTP response that carries the whole result of a query.
 * <p>
 * A stream is the four bytes of {@link #MAGIC} followed by frames. A frame is a header of 16 bytes and a payload. All
 * numbers are little-endian:
 * <pre>
 * frame = type:int8 compression:int8 reserved:int16 payloadSize:int32 uncompressedSize:int32 rows:int32 payload
 * </pre>
 * The frames form messages. A message is an optional {@link #ROWS} frame, an optional {@link #HEADERS} frame, and a
 * {@link #RESULT} frame that ends it. It stands for one response of the JSON protocol, and its result has the
 * {@code nextUri} from which the client can continue if the stream ends before a result without one. A client must not
 * hand out rows before it has the result frame of their message, because it would get them again after continuing.
 */
public final class ResultStreamFormat
{
    /**
     * The media type a client accepts to get a result stream. The {@link #VERSION_PARAMETER} is required, and the
     * {@link #COMPRESSION_PARAMETER} names a compression the client can read. The {@link #ENCODING_PARAMETER} is the format
     * of the rows, {@code columnar} without one. With an {@link #ACKNOWLEDGE_PARAMETER} of {@code true}, the client
     * promises to acknowledge messages with a {@code POST} to the URI of the message followed by {@code /ack}, at least
     * every few seconds while it receives something.
     */
    public static final String RESULT_STREAM = "application/x-trino-result-stream";
    public static final String VERSION_PARAMETER = "version";
    public static final String VERSION = "1";
    public static final String COMPRESSION_PARAMETER = "compression";
    public static final String ENCODING_PARAMETER = "encoding";
    public static final String ACKNOWLEDGE_PARAMETER = "ack";

    public static final int MAGIC = 0x31535254; // "TRS1"
    public static final int FRAME_HEADER_SIZE = 16;

    /**
     * Has no meaning, and any payload. It fills buffers on the way to the client that would hold back a short message, and
     * keeps the connection open while the server waits for acknowledgements.
     */
    public static final byte PADDING = 0;
    /**
     * Rows in the {@link io.trino.client.columnar.ColumnarFormat}, or in the encoding that the client asked for. Only
     * these frames may be compressed. The {@code arrow} encoding has the compression inside the payload instead, which is a
     * complete Arrow IPC stream.
     */
    public static final byte ROWS = 1;
    /**
     * JSON object of the response headers the JSON protocol would send, as lists of values.
     */
    public static final byte HEADERS = 2;
    /**
     * JSON of the {@link QueryResults}. Its data is missing when the message has a {@link #ROWS} frame.
     */
    public static final byte RESULT = 3;

    private ResultStreamFormat() {}

    /**
     * The compressions of a frame. The ordinal is the number in the frame header.
     */
    public enum Compression
    {
        NONE,
        LZ4,
        ZSTD,
    }
}
