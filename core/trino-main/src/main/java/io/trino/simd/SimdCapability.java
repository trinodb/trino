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
package io.trino.simd;

/**
 * A single vector operation that is worth using when the underlying hardware
 * advertises native support for it.
 */
public enum SimdCapability
{
    COMPRESS_BYTE,
    EXPAND_BYTE,
    COMPRESS_SHORT,
    EXPAND_SHORT,
    COMPRESS_INT,
    EXPAND_INT,
    COMPRESS_LONG,
    EXPAND_LONG,
    /**
     * Moves the positions that a filter selects to the front of an int vector. This pays off on more hardware than {@link #COMPRESS_INT},
     * which also has to beat the scalar loops of the block encodings.
     */
    COMPRESS_POSITIONS,
}
