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
package io.trino.parquet;

import io.airlift.compress.v3.Compressor;
import io.airlift.compress.v3.lz4.Lz4Compressor;
import io.airlift.slice.Slice;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.foreign.MemorySegment;
import java.nio.charset.StandardCharsets;

import static io.airlift.slice.Slices.wrappedBuffer;
import static org.apache.parquet.format.CompressionCodec.BROTLI;
import static org.apache.parquet.format.CompressionCodec.LZ4_RAW;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestParquetCompressionUtils
{
    private static final ParquetDataSourceId DATA_SOURCE_ID = new ParquetDataSourceId("test");

    @Test
    public void testDecompressLz4Raw()
            throws IOException
    {
        byte[] data = "hello LZ4_RAW parquet page, hello LZ4_RAW parquet page".getBytes(StandardCharsets.UTF_8);
        Compressor compressor = Lz4Compressor.create();
        byte[] compressed = new byte[compressor.maxCompressedLength(data.length)];
        int compressedSize = compressor.compress(MemorySegment.ofArray(data), MemorySegment.ofArray(compressed));

        Slice decompressed = ParquetCompressionUtils.decompress(DATA_SOURCE_ID, LZ4_RAW, wrappedBuffer(compressed, 0, compressedSize), data.length);

        assertThat(decompressed.getBytes()).isEqualTo(data);
    }

    @Test
    public void testDecompressBrotliIsNotReportedAsCorruption()
    {
        assertThatThrownBy(() -> ParquetCompressionUtils.decompress(DATA_SOURCE_ID, BROTLI, wrappedBuffer(new byte[] {1, 2, 3}), 3))
                .isInstanceOf(IOException.class)
                .isNotInstanceOf(ParquetCorruptionException.class)
                .hasMessageContaining("Codec not supported in Parquet: BROTLI");
    }
}
