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
package io.trino.operator.output;

import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.ValueBlock;

public sealed interface PositionsAppender
        permits RowPositionsAppender, TypedPositionsAppender
{
    /**
     * Appends the {@code length} positions starting at {@code offset} in the array, in the specified order. Implementations
     * are not permitted to modify the contents of the array as it may be passed directly from {@link DictionaryBlock#getRawIds()}
     * without a defensive copy, nor to retain it after returning, because callers reuse it.
     */
    void append(int[] positions, int offset, int length, ValueBlock source);

    void appendRange(ValueBlock block, int offset, int length);

    /**
     * Appends the value at position 0 of {@code value} {@code rlePositionCount} times.
     * The result is the same as calling {@link #append(int, ValueBlock)} with position 0 that many times,
     * but with possible performance optimizations.
     */
    void appendRle(ValueBlock value, int rlePositionCount);

    /**
     * Appends single position. The implementation must be conceptually equal to
     * {@code append(new int[] {position}, 0, 1, source)} but may be optimized.
     * Caller should avoid using this method if {@link #append(int[], int, int, ValueBlock)} can be used
     * as appending positions one by one can be significantly slower and may not support features
     * like pushing RLE through the appender.
     */
    void append(int position, ValueBlock source);

    /**
     * Creates the block from the appender data.
     * After this, appender is reset to the initial state, and it is ready to build a new block.
     */
    Block build();

    /**
     * Reset this appender without creating a block.
     */
    void reset();

    /**
     * Returns number of bytes retained by this instance in memory including over-allocations.
     */
    long getRetainedSizeInBytes();

    /**
     * Returns the size of memory in bytes used by this appender.
     */
    long getSizeInBytes();
}
