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
package io.trino.server.protocol.arrow;

import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.client.ResultStreamFormat.Compression;
import io.trino.server.protocol.arrow.FlatBufferWriter.LongPairs;
import io.trino.server.protocol.arrow.FlatBufferWriter.Table;
import io.trino.server.protocol.arrow.FlatBufferWriter.Tables;
import io.trino.server.protocol.arrow.FlatBufferWriter.Value;

import java.util.List;
import java.util.Optional;

import static io.trino.server.protocol.arrow.FlatBufferWriter.Scalar.int16;
import static io.trino.server.protocol.arrow.FlatBufferWriter.Scalar.int64;
import static io.trino.server.protocol.arrow.FlatBufferWriter.Scalar.int8;
import static io.trino.server.protocol.arrow.FlatBufferWriter.writeFlatBuffer;

/// Creates messages of the [Arrow IPC streaming format](https://arrow.apache.org/docs/format/Columnar.html#ipc-streaming-format).
///
/// The numbers of fields and constants are from `Message.fbs` of the Arrow format.
final class ArrowMessages
{
    private static final int CONTINUATION = 0xFFFF_FFFF;
    private static final int PREFIX_SIZE = 2 * Integer.BYTES;

    private static final int METADATA_VERSION_5 = 4;
    private static final int SCHEMA_HEADER = 1;
    private static final int RECORD_BATCH_HEADER = 3;

    private static final int LZ4_FRAME_CODEC = 0;
    private static final int ZSTD_CODEC = 1;

    private ArrowMessages() {}

    public static Slice schemaMessage(List<Table> fields)
    {
        return message(SCHEMA_HEADER, new Table(ImmutableMap.of(1, new Tables(fields))), 0);
    }

    /// Creates the message that comes before the body of a batch.
    ///
    /// @param nodes the number of rows and nulls of each array
    /// @param buffers the offset and length of each buffer in the body
    public static Slice recordBatchMessage(int rows, long[] nodes, long[] buffers, Compression compression, long bodyLength)
    {
        ImmutableMap.Builder<Integer, Value> recordBatch = ImmutableMap.<Integer, Value>builder()
                .put(0, int64(rows))
                .put(1, new LongPairs(nodes))
                .put(2, new LongPairs(buffers));
        codec(compression).ifPresent(codec -> recordBatch.put(3, new Table(ImmutableMap.of(0, int8(codec)))));
        return message(RECORD_BATCH_HEADER, new Table(recordBatch.buildOrThrow()), bodyLength);
    }

    public static Slice endOfStream()
    {
        Slice message = Slices.allocate(PREFIX_SIZE);
        message.setInt(0, CONTINUATION);
        return message;
    }

    private static Optional<Integer> codec(Compression compression)
    {
        return switch (compression) {
            case NONE -> Optional.empty();
            case LZ4 -> Optional.of(LZ4_FRAME_CODEC);
            case ZSTD -> Optional.of(ZSTD_CODEC);
        };
    }

    private static Slice message(int headerType, Table header, long bodyLength)
    {
        Slice metadata = writeFlatBuffer(new Table(ImmutableMap.of(
                0, int16(METADATA_VERSION_5),
                1, int8(headerType),
                2, header,
                3, int64(bodyLength))));
        Slice message = Slices.allocate(PREFIX_SIZE + metadata.length());
        message.setInt(0, CONTINUATION);
        message.setInt(Integer.BYTES, metadata.length());
        message.setBytes(PREFIX_SIZE, metadata);
        return message;
    }
}
