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
package io.trino.operator;

import io.trino.spi.block.Block;

/**
 * Hashes and compares join keys in the flat layout. Keys compare with SQL {@code =}, as a join
 * matches them, rather than {@code IS NOT DISTINCT FROM}: a key that compares false or NULL,
 * because of a NULL at any level or a NaN, makes the rows not equal. Keys that are equal hash
 * the same.
 */
public interface FlatJoinKeyStrategy
        extends FlatRowCodec
{
    boolean valueEqual(
            byte[] leftFixedChunk,
            int leftFixedOffset,
            byte[] leftVariableChunk,
            int leftVariableOffset,
            Block[] rightBlocks,
            int rightPosition);

    boolean flatValueEqual(
            byte[] leftFixedChunk,
            int leftFixedOffset,
            byte[] leftVariableChunk,
            int leftVariableOffset,
            byte[] rightFixedChunk,
            int rightFixedOffset,
            byte[] rightVariableChunk,
            int rightVariableOffset);

    long hash(Block[] blocks, int position);

    long hash(byte[] fixedChunk, int fixedOffset, byte[] variableChunk, int variableOffset);
}
