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

import com.google.inject.Inject;
import io.trino.Session;
import io.trino.client.ResultStreamFormat.Compression;
import io.trino.client.spooling.DataAttributes;
import io.trino.server.protocol.OutputColumn;
import io.trino.server.protocol.arrow.ArrowBatch;
import io.trino.server.protocol.arrow.ArrowEncoder;
import io.trino.server.protocol.spooling.QueryDataEncoder;
import io.trino.server.protocol.spooling.QueryDataEncodingConfig;
import io.trino.spi.Page;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.OutputStream;
import java.util.List;

import static com.google.common.base.Verify.verify;
import static io.trino.client.spooling.DataAttribute.SEGMENT_SIZE;
import static io.trino.server.protocol.arrow.ArrowEncoder.ARROW;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

/// Encodes each segment as a complete Arrow IPC stream. Arrow compresses the buffers inside the stream, so a segment is
/// not compressed as a whole, and an Arrow library can read it as it is.
public class ArrowQueryDataEncoder
        implements QueryDataEncoder
{
    private final ArrowEncoder encoder;
    private final Compression compression;
    private final int compressionThreshold;
    private final String encoding;
    private boolean closed;

    private ArrowQueryDataEncoder(ArrowEncoder encoder, Compression compression, int compressionThreshold, String encoding)
    {
        this.encoder = requireNonNull(encoder, "encoder is null");
        this.compression = requireNonNull(compression, "compression is null");
        this.compressionThreshold = compressionThreshold;
        this.encoding = requireNonNull(encoding, "encoding is null");
    }

    @Override
    public DataAttributes encodeTo(OutputStream output, List<Page> pages)
            throws IOException
    {
        verify(!closed, "ArrowQueryDataEncoder is already closed");
        // All drivers of a task share the encoder
        ArrowBatch batch = new ArrowBatch(compression, compressionThreshold);
        return DataAttributes.builder()
                .set(SEGMENT_SIZE, toIntExact(encoder.encode(pages, batch, output)))
                .build();
    }

    @Override
    public void close()
    {
        closed = true;
    }

    @Override
    public String encoding()
    {
        return encoding;
    }

    public static class Factory
            implements QueryDataEncoder.Factory
    {
        private final JsonMapper mapper;
        private final Compression compression;
        private final int compressionThreshold;
        private final String encoding;

        @Inject
        public Factory(QueryDataEncodingConfig config, JsonMapper mapper)
        {
            this(config, mapper, Compression.NONE, ARROW);
        }

        protected Factory(QueryDataEncodingConfig config, JsonMapper mapper, Compression compression, String encoding)
        {
            this.mapper = requireNonNull(mapper, "mapper is null");
            this.compression = requireNonNull(compression, "compression is null");
            this.compressionThreshold = toIntExact(config.getCompressionThreshold().toBytes());
            this.encoding = requireNonNull(encoding, "encoding is null");
        }

        @Override
        public QueryDataEncoder create(Session session, List<OutputColumn> columns)
        {
            return new ArrowQueryDataEncoder(new ArrowEncoder(session, columns, mapper), compression, compressionThreshold, encoding);
        }

        @Override
        public String encoding()
        {
            return encoding;
        }
    }

    public static class ZstdFactory
            extends Factory
    {
        @Inject
        public ZstdFactory(QueryDataEncodingConfig config, JsonMapper mapper)
        {
            super(config, mapper, Compression.ZSTD, ARROW + "+zstd");
        }
    }

    public static class Lz4Factory
            extends Factory
    {
        @Inject
        public Lz4Factory(QueryDataEncodingConfig config, JsonMapper mapper)
        {
            super(config, mapper, Compression.LZ4, ARROW + "+lz4");
        }
    }
}
