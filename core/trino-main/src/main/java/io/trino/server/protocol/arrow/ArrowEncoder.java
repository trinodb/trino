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

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.trino.Session;
import io.trino.server.protocol.OutputColumn;
import io.trino.server.protocol.arrow.FlatBufferWriter.Table;
import io.trino.spi.Page;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.OutputStream;
import java.util.List;

import static io.trino.SystemSessionProperties.isArrowStrictTypes;
import static io.trino.SystemSessionProperties.isArrowVariantAsJson;
import static io.trino.server.protocol.arrow.ArrowMessages.endOfStream;
import static io.trino.server.protocol.arrow.ArrowMessages.schemaMessage;
import static io.trino.server.protocol.arrow.ArrowVectorEncoder.encodeVector;

/// Encodes pages in the [Arrow IPC streaming format](https://arrow.apache.org/docs/format/Columnar.html#ipc-streaming-format).
///
/// Blocks already have the layout of Arrow arrays, so most columns are copied as whole buffers. [ArrowTypeMapping] has
/// the Arrow type for each type. An encoder can be used by several threads, each with a batch of its own.
public final class ArrowEncoder
{
    public static final String ARROW = "arrow";

    private final Slice schema;
    private final List<ArrowVectorEncoder> encoders;
    private final int[] channels;

    public ArrowEncoder(Session session, List<OutputColumn> columns, JsonMapper mapper)
    {
        ArrowTypeMapping typeMapping = new ArrowTypeMapping(mapper, isArrowStrictTypes(session), isArrowVariantAsJson(session));
        ImmutableList.Builder<Table> fields = ImmutableList.builder();
        ImmutableList.Builder<ArrowVectorEncoder> encoders = ImmutableList.builder();
        for (OutputColumn column : columns) {
            ArrowType type = typeMapping.map(column.type());
            fields.add(type.field(column.columnName(), true));
            encoders.add(type.encoder());
        }
        this.schema = schemaMessage(fields.build());
        this.encoders = encoders.build();
        this.channels = columns.stream()
                .mapToInt(OutputColumn::sourcePageChannel)
                .toArray();
    }

    /// Writes a complete stream: the schema, one batch for each page, and the end of the stream. Returns its size.
    ///
    /// @param batch the memory for the batches
    public long encode(List<Page> pages, ArrowBatch batch, OutputStream output)
            throws IOException
    {
        long size = write(schema, output);
        for (Page page : pages) {
            batch.reset();
            for (int i = 0; i < channels.length; i++) {
                encodeVector(encoders.get(i), page.getBlock(channels[i]), batch);
            }
            size += batch.writeTo(page.getPositionCount(), output);
        }
        return size + write(endOfStream(), output);
    }

    private static int write(Slice message, OutputStream output)
            throws IOException
    {
        output.write(message.byteArray(), message.byteArrayOffset(), message.length());
        return message.length();
    }
}
