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

import org.junit.jupiter.api.Test;

import static io.trino.parquet.reader.decoders.IntBitUnpackers.getIntBitUnpacker;
import static io.trino.parquet.reader.decoders.RleBitPackingHybridDecoder.createUnpacker;
import static io.trino.parquet.reader.decoders.Vector128IntBitUnpackers.getVector128IntBitUnpacker;
import static io.trino.parquet.reader.decoders.VectorIntBitUnpackers.getVectorIntBitUnpacker;
import static org.assertj.core.api.Assertions.assertThat;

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
}
