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

import com.google.common.collect.ImmutableList;
import io.airlift.compress.Compressor;
import io.airlift.compress.lz4.Lz4Compressor;
import io.airlift.compress.zstd.ZstdCompressor;
import io.trino.client.ClientTypeSignature;
import io.trino.client.CloseableIterator;
import io.trino.client.Column;
import io.trino.client.QueryDataDecoder;
import io.trino.client.spooling.DataAttributes;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.function.Supplier;

import static io.trino.client.CloseableIterator.closeable;
import static io.trino.client.spooling.DataAttribute.SEGMENT_SIZE;
import static io.trino.client.spooling.DataAttribute.UNCOMPRESSED_SIZE;
import static java.lang.String.format;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

class TestCompressedQueryDataDecoder
{
    private static final List<List<Object>> SAMPLE_VALUES = ImmutableList.of(ImmutableList.of("hello", "world"));
    private static final List<Column> COLUMNS = ImmutableList.of(
            new Column("id", "integer", new ClientTypeSignature("integer")),
            new Column("val", "varchar", new ClientTypeSignature("varchar")));
    private static final QueryDataDecoder JSON = new JsonQueryDataDecoder.Factory().create(COLUMNS, DataAttributes.empty(), false);

    @Test
    public void testDelegatesClosingIfUncompressed()
            throws IOException
    {
        CloseTrackingInputStream stream = new CloseTrackingInputStream("not compressed".getBytes(UTF_8));
        QueryDataDecoder decoder = new TestQueryDataDecoder(expecting("not compressed"));

        assertThat(stream.isClosed()).isFalse();
        assertThat(decoder.decode(stream, DataAttributes.builder()
                .set(SEGMENT_SIZE, "not compressed".length())
                .build()))
                .toIterable()
                .containsAll(SAMPLE_VALUES);
        assertThat(stream.isClosed()).isTrue();
    }

    @Test
    public void testDecompressesArrayWithoutCopying()
            throws IOException
    {
        byte[] compressed = "compressed".getBytes(UTF_8);
        TestQueryDataDecoder decoder = new TestQueryDataDecoder(expecting("decompressed"));
        decoder.decode(compressed, DataAttributes.builder()
                .set(UNCOMPRESSED_SIZE, "decompressed".length())
                .set(SEGMENT_SIZE, compressed.length)
                .build());
        assertThat(decoder.compressedInput).isSameAs(compressed);
    }

    @Test
    public void testDecodesCompressedSegments()
            throws IOException
    {
        byte[] raw = jsonRows();
        for (Compression compression : Compression.values()) {
            byte[] compressed = compression.compress(raw);
            CloseTrackingInputStream stream = new CloseTrackingInputStream(compressed);
            try (CloseableIterator<List<Object>> iterator = compression.decoder.decode(stream, attributes(compressed.length, raw.length))) {
                // The compressed bytes are read up front, so the stream is closed before the first row is decoded
                assertThat(stream.isClosed()).as(compression.name()).isTrue();
                assertThat(ImmutableList.copyOf(iterator)).as(compression.name()).isEqualTo(decodeJson(raw));
            }
            try (CloseableIterator<List<Object>> iterator = compression.decoder.decode(compressed, attributes(compressed.length, raw.length))) {
                assertThat(ImmutableList.copyOf(iterator)).as(compression.name()).isEqualTo(decodeJson(raw));
            }
        }
    }

    @Test
    public void testJavaDecompressors()
    {
        // Tests run with the native decompressors, which the clients do not ship
        byte[] raw = jsonRows();

        byte[] output = new byte[raw.length];
        assertThat(DecompressionUtils.decompressLZ4Java(Compression.LZ4.compress(raw), output)).isEqualTo(raw.length);
        assertThat(output).isEqualTo(raw);

        output = new byte[raw.length];
        assertThat(DecompressionUtils.decompressZstdJava(Compression.ZSTD.compress(raw), output)).isEqualTo(raw.length);
        assertThat(output).isEqualTo(raw);
    }

    @Test
    public void testRejectsCompressedSizeMismatch()
    {
        byte[] raw = jsonRows();
        for (Compression compression : Compression.values()) {
            byte[] compressed = compression.compress(raw);
            byte[] truncated = Arrays.copyOf(compressed, compressed.length / 2);
            byte[] extended = Arrays.copyOf(compressed, compressed.length + 10);
            QueryDataDecoder decoder = compression.decoder;
            DataAttributes attributes = attributes(compressed.length, raw.length);
            String tooShort = format("Expected compressed size %s bytes, got %s", compressed.length, truncated.length);
            String tooLong = format("Expected compressed size %s bytes, got more", compressed.length);

            CloseTrackingInputStream stream = new CloseTrackingInputStream(truncated);
            assertDecodeFails(() -> decoder.decode(stream, attributes), tooShort);
            assertThat(stream.isClosed()).isTrue();
            assertDecodeFails(() -> decoder.decode(new ByteArrayInputStream(extended), attributes), tooLong);
            assertDecodeFails(() -> decoder.decode(truncated, attributes), tooShort);
            assertDecodeFails(() -> decoder.decode(extended, attributes), tooLong);
        }
    }

    @Test
    public void testClosesStreamWhenSegmentSizeIsNegative()
    {
        CloseTrackingInputStream stream = new CloseTrackingInputStream(new byte[0]);
        assertThat(catchThrowable(() -> Compression.ZSTD.decoder.decode(stream, attributes(-1, 10)))).isNotNull();
        assertThat(stream.isClosed()).isTrue();
    }

    @Test
    public void testRejectsDecompressedSizeMismatch()
    {
        byte[] raw = jsonRows();
        for (Compression compression : Compression.values()) {
            byte[] compressed = compression.compress(raw);
            // The decompressed data ends where the declared size says more follows
            assertDecodeFails(
                    () -> compression.decoder.decode(compressed, attributes(compressed.length, raw.length + 5)),
                    format("Expected decompressed size %s bytes, got %s", raw.length + 5, raw.length));
        }
    }

    @Test
    public void testJsonRejectsTrailingContent()
    {
        assertDecodeFails(() -> JSON.decode("[[1,\"alpha\"]] [2,\"extra\"]".getBytes(UTF_8), DataAttributes.empty()), "Expected end of JSON content");
        // No rows
        assertDecodeFails(() -> JSON.decode("[] [1]".getBytes(UTF_8), DataAttributes.empty()), "Expected end of JSON content");
    }

    private static QueryDataDecoder expecting(String content)
    {
        return new QueryDataDecoder()
        {
            @Override
            public CloseableIterator<List<Object>> decode(InputStream input, DataAttributes segmentAttributes)
                    throws IOException
            {
                assertThat(new String(input.readAllBytes(), UTF_8)).isEqualTo(content);
                input.close(); // Closes input stream according to the contract
                return closeable(SAMPLE_VALUES.iterator());
            }

            @Override
            public String encoding()
            {
                return "test";
            }
        };
    }

    private static void assertDecodeFails(Decoding decoding, String message)
    {
        assertThatThrownBy(() -> {
            try (CloseableIterator<List<Object>> iterator = decoding.decode()) {
                ImmutableList.copyOf(iterator);
            }
        }).hasMessageContaining(message);
    }

    private static DataAttributes attributes(int segmentSize, int uncompressedSize)
    {
        return DataAttributes.builder()
                .set(SEGMENT_SIZE, segmentSize)
                .set(UNCOMPRESSED_SIZE, uncompressedSize)
                .build();
    }

    private static byte[] jsonRows()
    {
        Random random = new Random(42);
        StringBuilder json = new StringBuilder("[");
        for (int i = 0; i < 100; i++) {
            if (i > 0) {
                json.append(',');
            }
            json.append('[').append(i).append(",\"").append(Long.toHexString(random.nextLong())).append("\"]");
        }
        return json.append(']').toString().getBytes(UTF_8);
    }

    private static List<List<Object>> decodeJson(byte[] json)
            throws IOException
    {
        try (CloseableIterator<List<Object>> iterator = JSON.decode(json, DataAttributes.empty())) {
            return ImmutableList.copyOf(iterator);
        }
    }

    private enum Compression
    {
        LZ4(Lz4Compressor::new, new JsonQueryDataDecoder.Lz4Factory()),
        ZSTD(ZstdCompressor::new, new JsonQueryDataDecoder.ZstdFactory());

        private final Supplier<Compressor> compressor;
        private final QueryDataDecoder decoder;

        Compression(Supplier<Compressor> compressor, QueryDataDecoder.Factory factory)
        {
            this.compressor = compressor;
            this.decoder = factory.create(COLUMNS, DataAttributes.empty(), false);
        }

        public byte[] compress(byte[] raw)
        {
            // Compressors keep state, and tests run in parallel
            Compressor compressor = this.compressor.get();
            byte[] buffer = new byte[compressor.maxCompressedLength(raw.length)];
            return Arrays.copyOf(buffer, compressor.compress(raw, 0, raw.length, buffer, 0, buffer.length));
        }
    }

    private interface Decoding
    {
        CloseableIterator<List<Object>> decode()
                throws IOException;
    }

    private static class CloseTrackingInputStream
            extends ByteArrayInputStream
    {
        private boolean closed;

        public CloseTrackingInputStream(byte[] bytes)
        {
            super(bytes);
        }

        @Override
        public void close()
        {
            closed = true;
        }

        public boolean isClosed()
        {
            return closed;
        }
    }

    private static class TestQueryDataDecoder
            extends CompressedQueryDataDecoder
    {
        private byte[] compressedInput;

        public TestQueryDataDecoder(QueryDataDecoder delegate)
        {
            super(delegate);
        }

        @Override
        int decompress(byte[] bytes, byte[] output)
        {
            assertThat(new String(bytes, UTF_8))
                    .isEqualTo("compressed");
            compressedInput = bytes;

            byte[] uncompressed = "decompressed".getBytes(UTF_8);
            System.arraycopy(uncompressed, 0, output, 0, uncompressed.length);
            return uncompressed.length;
        }

        @Override
        public String encoding()
        {
            return "test";
        }
    }
}
