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

import static io.trino.parquet.reader.decoders.VectorizedDecodingSupport.isVectorizedDecodingSupported;
import static org.assertj.core.api.Assertions.assertThat;

public class TestVectorizedDecodingSupport
{
    @Test
    public void testVectorizedDecodingSupport()
    {
        // x86 with AVX2 or AVX-512, Graviton 3
        assertThat(isVectorizedDecodingSupported(256, false)).isTrue();
        assertThat(isVectorizedDecodingSupported(512, false)).isTrue();
        // Graviton 4 and 5
        assertThat(isVectorizedDecodingSupported(128, true)).isTrue();
        // Graviton 2, x86 without AVX2
        assertThat(isVectorizedDecodingSupported(128, false)).isFalse();
        assertThat(isVectorizedDecodingSupported(64, false)).isFalse();
    }
}
