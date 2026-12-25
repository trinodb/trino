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
import io.trino.spi.block.BlockBuilder;

public interface FlatHashStrategy
{
    /**
     * Whether any key field can store data outside the fixed size chunk. If not, the variable width data passed to the
     * other methods is not used and can be null.
     */
    boolean usesVariableWidthData();

    /**
     * Whether any key field uses the shared pointer, the one pointer that the owner of the records keeps for each record to
     * its variable width data. It points to the variable chunk and offset passed to the other methods, where the data of all
     * such fields of the record is stored back to back. In a key with few varchar and varbinary fields, those do not use it:
     * each is a {@link FlatStringSlot} with its own pointer. In any other key, each is a {@link FlatStringLength} and uses it.
     * If no field uses it, a record needs no shared pointer, and the variable chunk and offset are ignored.
     */
    boolean usesSharedPointer();

    int getTotalFlatFixedLength();

    /**
     * The length required in the variable chunk by the fields that use the shared pointer.
     */
    int getTotalVariableWidth(Block[] blocks, int position);

    void readFlat(byte[] fixedChunk, int fixedOffset, AppendOnlyVariableWidthData variableWidthData, byte[] variableChunk, int variableOffset, BlockBuilder[] blockBuilders);

    void writeFlat(Block[] blocks, int position, byte[] fixedChunk, int fixedOffset, AppendOnlyVariableWidthData variableWidthData, byte[] variableChunk, int variableOffset);

    boolean valueIdentical(
            byte[] leftFixedChunk,
            int leftFixedOffset,
            AppendOnlyVariableWidthData variableWidthData,
            byte[] leftVariableChunk,
            int leftVariableOffset,
            Block[] rightBlocks,
            int rightPosition);

    long hash(Block[] blocks, int position);

    long hash(byte[] fixedChunk, int fixedOffset, AppendOnlyVariableWidthData variableWidthData, byte[] variableChunk, int variableOffset);
}
