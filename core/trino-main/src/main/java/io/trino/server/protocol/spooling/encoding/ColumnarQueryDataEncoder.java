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
import io.trino.client.spooling.DataAttributes;
import io.trino.server.protocol.OutputColumn;
import io.trino.server.protocol.columnar.ColumnarEncoder;
import io.trino.server.protocol.columnar.ColumnarOutput;
import io.trino.server.protocol.spooling.QueryDataEncoder;
import io.trino.server.protocol.spooling.QueryDataEncodingConfig;
import io.trino.spi.Page;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.OutputStream;
import java.util.List;

import static com.google.common.base.Verify.verify;
import static io.trino.client.columnar.ColumnarFormat.COLUMNAR;
import static io.trino.client.spooling.DataAttribute.SEGMENT_SIZE;
import static io.trino.server.protocol.spooling.encoding.CompressedQueryDataEncoder.initialBufferSize;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

public class ColumnarQueryDataEncoder
        implements QueryDataEncoder
{
    private final ColumnarEncoder encoder;
    private boolean closed;

    public ColumnarQueryDataEncoder(Session session, List<OutputColumn> columns, JsonMapper mapper)
    {
        encoder = new ColumnarEncoder(session, columns, mapper);
    }

    @Override
    public DataAttributes encodeTo(OutputStream output, List<Page> pages)
            throws IOException
    {
        verify(!closed, "ColumnarQueryDataEncoder is already closed");
        ColumnarOutput encoded = new ColumnarOutput(initialBufferSize(pages));
        encoder.encode(pages, encoded);
        encoded.writeTo(output);
        return DataAttributes.builder()
                .set(SEGMENT_SIZE, encoded.size())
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
        return COLUMNAR;
    }

    public static class Factory
            implements QueryDataEncoder.Factory
    {
        protected final JsonMapper mapper;

        @Inject
        public Factory(JsonMapper mapper)
        {
            this.mapper = requireNonNull(mapper, "mapper is null");
        }

        @Override
        public QueryDataEncoder create(Session session, List<OutputColumn> columns)
        {
            return new ColumnarQueryDataEncoder(session, columns, mapper);
        }

        @Override
        public String encoding()
        {
            return COLUMNAR;
        }
    }

    public static class ZstdFactory
            extends Factory
    {
        private final int compressionThreshold;

        @Inject
        public ZstdFactory(QueryDataEncodingConfig config, JsonMapper mapper)
        {
            super(mapper);
            this.compressionThreshold = toIntExact(config.getCompressionThreshold().toBytes());
        }

        @Override
        public QueryDataEncoder create(Session session, List<OutputColumn> columns)
        {
            return new ZstdQueryDataEncoder(super.create(session, columns), compressionThreshold);
        }

        @Override
        public String encoding()
        {
            return super.encoding() + "+zstd";
        }
    }

    public static class Lz4Factory
            extends Factory
    {
        private final int compressionThreshold;

        @Inject
        public Lz4Factory(QueryDataEncodingConfig config, JsonMapper mapper)
        {
            super(mapper);
            this.compressionThreshold = toIntExact(config.getCompressionThreshold().toBytes());
        }

        @Override
        public QueryDataEncoder create(Session session, List<OutputColumn> columns)
        {
            return new Lz4QueryDataEncoder(super.create(session, columns), compressionThreshold);
        }

        @Override
        public String encoding()
        {
            return super.encoding() + "+lz4";
        }
    }
}
