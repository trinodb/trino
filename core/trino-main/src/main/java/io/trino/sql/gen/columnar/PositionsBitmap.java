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
package io.trino.sql.gen.columnar;

import io.trino.operator.project.SelectedPositions;

import java.util.Arrays;

import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.spi.block.Bitmap.setBits;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.sql.gen.columnar.ColumnarFilterUtils.filterSetBitsRange;
import static io.trino.sql.gen.columnar.ColumnarFilterUtils.filterUnsetBitsRange;

/**
 * A reusable set of page positions that splits positions into those in the set and those not in it.
 * <p>
 * The cost of every method depends on the size of its argument and not on the size of the page, because a filter
 * may be left with a few positions of a large page. The exception is growing for the first pages. Positions lists
 * must be in ascending order.
 */
final class PositionsBitmap
{
    private long[] words = new long[0];
    private int[] outputPositions = new int[0];

    /**
     * Removes all of {@code positions} from the set. Other positions may keep stale bits, so the calls that follow
     * must only pass positions that are in {@code positions}.
     */
    void clear(SelectedPositions positions)
    {
        if (positions.isEmpty()) {
            return;
        }
        int requiredWords = wordsForBits(positions.position(positions.size() - 1) + 1);
        if (words.length < requiredWords) {
            words = new long[requiredWords];
            return;
        }
        if (positions.isList()) {
            long[] words = this.words;
            int[] list = positions.getPositions();
            int end = positions.getOffset() + positions.size();
            for (int index = positions.getOffset(); index < end; index++) {
                words[list[index] >>> 6] = 0;
            }
        }
        else {
            Arrays.fill(words, positions.getOffset() >>> 6, requiredWords, 0);
        }
    }

    void add(SelectedPositions positions)
    {
        if (positions.isEmpty()) {
            return;
        }
        if (!positions.isList()) {
            setBits(words, 0, positions.getOffset(), positions.size());
            return;
        }

        long[] words = this.words;
        int[] list = positions.getPositions();
        int end = positions.getOffset() + positions.size();
        // Collects the bits of a word before storing it, because updating the same word in memory for every position is slow
        int wordIndex = list[positions.getOffset()] >>> 6;
        long word = 0;
        for (int index = positions.getOffset(); index < end; index++) {
            int position = list[index];
            if (position >>> 6 != wordIndex) {
                words[wordIndex] |= word;
                wordIndex = position >>> 6;
                word = 0;
            }
            word |= 1L << position;
        }
        words[wordIndex] |= word;
    }

    /**
     * Returns the positions from {@code positions} that are in the set. The result is valid until the next call
     * that returns positions.
     */
    SelectedPositions selected(SelectedPositions positions)
    {
        ensureOutputCapacity(positions.size());
        int outputCount;
        if (positions.isList()) {
            outputCount = filterList(positions, true);
        }
        else {
            outputCount = filterSetBitsRange(words, 0, positions.getOffset(), positions.size(), outputPositions);
        }
        return positionsList(outputPositions, 0, outputCount);
    }

    /**
     * Returns the positions from {@code positions} that are not in the set. The argument may be the result of the
     * previous call. The result is valid until the next call that returns positions.
     */
    SelectedPositions unselected(SelectedPositions positions)
    {
        ensureOutputCapacity(positions.size());
        int outputCount;
        if (positions.isList()) {
            outputCount = filterList(positions, false);
        }
        else {
            outputCount = filterUnsetBitsRange(words, 0, positions.getOffset(), positions.size(), outputPositions);
        }
        return positionsList(outputPositions, 0, outputCount);
    }

    private void ensureOutputCapacity(int size)
    {
        if (outputPositions.length < size) {
            outputPositions = new int[size];
        }
    }

    // The list may be outputPositions itself, because a position is never written ahead of where it is read
    private int filterList(SelectedPositions positions, boolean selected)
    {
        long[] words = this.words;
        int[] outputPositions = this.outputPositions;
        int[] list = positions.getPositions();
        int end = positions.getOffset() + positions.size();
        int excludedBit = selected ? 0 : 1;
        int outputCount = 0;
        for (int index = positions.getOffset(); index < end; index++) {
            int position = list[index];
            outputPositions[outputCount] = position;
            outputCount += ((int) (words[position >>> 6] >>> position) & 1) ^ excludedBit;
        }
        return outputCount;
    }
}
