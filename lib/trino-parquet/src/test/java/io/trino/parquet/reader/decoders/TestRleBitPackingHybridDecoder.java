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
package io.trino.parquet.reader.decoders;

import io.airlift.slice.Slices;
import io.trino.parquet.reader.SimpleSliceInputStream;
import org.apache.parquet.io.ParquetDecodingException;
import org.junit.jupiter.api.Test;

import static io.trino.parquet.reader.decoders.IntBitUnpackers.getIntBitUnpacker;
import static io.trino.parquet.reader.decoders.RleBitPackingHybridDecoder.createUnpacker;
import static io.trino.parquet.reader.decoders.Vector128IntBitUnpackers.getVector128IntBitUnpacker;
import static io.trino.parquet.reader.decoders.VectorIntBitUnpackers.getVectorIntBitUnpacker;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestRleBitPackingHybridDecoder
{
    @Test
    public void testUnpackerSelection()
    {
        // Vectorized decoding disabled or unsupported
        assertThat(createUnpacker(5, false, 256)).isSameAs(getIntBitUnpacker(5));
        // Graviton 4 and 5
        assertThat(createUnpacker(5, true, 128)).isSameAs(getVector128IntBitUnpacker(5));
        // x86 with AVX2, Graviton 3
        assertThat(createUnpacker(5, true, 256)).isSameAs(getVectorIntBitUnpacker(5));
        // x86 with AVX-512
        assertThat(createUnpacker(5, true, 512)).isSameAs(getVectorIntBitUnpacker(5));
    }

    @Test
    public void testBitPackedRunLengthLimit()
    {
        // The most groups of 8 values that fit in the limit of 2^31 - 1 values per run
        int[] values = new int[8];
        createDecoder(new byte[] {(byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x01, (byte) 0b1010_0101}).read(values, 0, 8);
        assertThat(values).containsExactly(1, 0, 1, 0, 0, 1, 0, 1);

        // One more group
        assertRunTooLong(new byte[] {(byte) 0x81, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x02, (byte) 0b1010_0101}, 268_435_456);
        // The number of values overflows to 8
        assertRunTooLong(new byte[] {(byte) 0x83, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x04, (byte) 0b1010_0101}, 536_870_913);
    }

    private static void assertRunTooLong(byte[] encoded, int groupCount)
    {
        RleBitPackingHybridDecoder decoder = createDecoder(encoded);
        assertThatThrownBy(() -> decoder.read(new int[8], 0, 8))
                .isInstanceOf(ParquetDecodingException.class)
                .hasMessage("Corrupted Parquet file: bit-packed run of %s groups of 8 values is too long", groupCount);
    }

    private static RleBitPackingHybridDecoder createDecoder(byte[] encoded)
    {
        RleBitPackingHybridDecoder decoder = new RleBitPackingHybridDecoder(1, false);
        decoder.init(new SimpleSliceInputStream(Slices.wrappedBuffer(encoded)));
        return decoder;
    }
}
