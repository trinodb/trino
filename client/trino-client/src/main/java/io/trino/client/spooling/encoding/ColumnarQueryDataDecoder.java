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

import io.trino.client.CloseableIterator;
import io.trino.client.Column;
import io.trino.client.QueryDataDecoder;
import io.trino.client.columnar.ColumnarDecoder;
import io.trino.client.spooling.DataAttributes;

import java.io.IOException;
import java.io.InputStream;
import java.util.List;

import static io.trino.client.columnar.ColumnarFormat.COLUMNAR;
import static java.util.Objects.requireNonNull;

public class ColumnarQueryDataDecoder
        implements QueryDataDecoder
{
    private final ColumnarDecoder decoder;

    ColumnarQueryDataDecoder(ColumnarDecoder decoder)
    {
        this.decoder = requireNonNull(decoder, "decoder is null");
    }

    @Override
    public CloseableIterator<List<Object>> decode(InputStream stream, DataAttributes segmentAttributes)
            throws IOException
    {
        try (InputStream input = stream) {
            byte[] data = input.readAllBytes();
            return decoder.decode(data, data.length);
        }
    }

    @Override
    public String encoding()
    {
        return COLUMNAR;
    }

    public static class Factory
            implements QueryDataDecoder.Factory
    {
        @Override
        public QueryDataDecoder create(List<Column> columns, DataAttributes queryAttributes, boolean supportsVariantBinary)
        {
            return new ColumnarQueryDataDecoder(new ColumnarDecoder(columns, supportsVariantBinary));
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
        @Override
        public QueryDataDecoder create(List<Column> columns, DataAttributes queryAttributes, boolean supportsVariantBinary)
        {
            return new ZstdQueryDataDecoder(super.create(columns, queryAttributes, supportsVariantBinary));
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
        @Override
        public QueryDataDecoder create(List<Column> columns, DataAttributes queryAttributes, boolean supportsVariantBinary)
        {
            return new Lz4QueryDataDecoder(super.create(columns, queryAttributes, supportsVariantBinary));
        }

        @Override
        public String encoding()
        {
            return super.encoding() + "+lz4";
        }
    }
}
