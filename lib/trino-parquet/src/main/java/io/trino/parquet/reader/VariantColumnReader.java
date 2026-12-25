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
package io.trino.parquet.reader;

import jakarta.annotation.Nullable;

import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.block.Bitmap.wordsForBits;

final class VariantColumnReader
{
    private VariantColumnReader() {}

    /// Identifies the positions of a shredded value in the levels of its columns. All columns of a variant have the same
    /// positions, one per variant, except that the columns below a shredded array have one per array element.
    ///
    /// A position starts at each entry up to the repetition level. An entry below the minimum definition level is not a position,
    /// because the row, array, or map around the variant is null or empty.
    ///
    /// @param parentDefinitionLevel the level from which the parent has a value: the variant is not null, or the shredded
    ///         object with this field is present
    public record Positions(int repetitionLevel, int minimumDefinitionLevel, int parentDefinitionLevel)
    {
        public Positions withParentDefinitionLevel(int parentDefinitionLevel)
        {
            return new Positions(repetitionLevel, minimumDefinitionLevel, parentDefinitionLevel);
        }

        private boolean isPosition(int definitionLevel, int repetitionLevel)
        {
            return repetitionLevel <= this.repetitionLevel && definitionLevel >= minimumDefinitionLevel;
        }
    }

    public static int countPositions(Positions positions, int[] definitionLevels, int[] repetitionLevels)
    {
        int count = 0;
        for (int i = 0; i < definitionLevels.length; i++) {
            if (positions.isPosition(definitionLevels[i], repetitionLevels[i])) {
                count++;
            }
        }
        return count;
    }

    /// Returns the positions with a value, using the [io.trino.spi.block.Bitmap] encoding.
    ///
    /// @param valueDefinitionLevel the level from which the value is present
    public static long[] calculatePresence(Positions positions, int valueDefinitionLevel, int positionCount, int[] definitionLevels, int[] repetitionLevels)
    {
        long[] isPresent = new long[wordsForBits(positionCount)];
        int position = 0;
        for (int i = 0; i < definitionLevels.length; i++) {
            if (positions.isPosition(definitionLevels[i], repetitionLevels[i])) {
                if (definitionLevels[i] >= valueDefinitionLevel) {
                    set(isPresent, 0, position);
                }
                position++;
            }
        }
        return isPresent;
    }

    /// Returns the positions with a shredded object or array, or null if every position whose parent has a value is one.
    ///
    /// @param containerDefinitionLevel the level from which the object or array is present
    @Nullable
    public static long[] calculateContainerPresence(Positions positions, int containerDefinitionLevel, int positionCount, int[] definitionLevels, int[] repetitionLevels)
    {
        for (int i = 0; i < definitionLevels.length; i++) {
            if (positions.isPosition(definitionLevels[i], repetitionLevels[i]) &&
                    definitionLevels[i] >= positions.parentDefinitionLevel() &&
                    definitionLevels[i] < containerDefinitionLevel) {
                return calculatePresence(positions, containerDefinitionLevel, positionCount, definitionLevels, repetitionLevels);
            }
        }
        return null;
    }

    /// Returns the offsets of the elements of shredded arrays. Unlike [ListColumnReader], this includes the positions where
    /// an object around the array is missing.
    ///
    /// @param arrayDefinitionLevel the level at which an array is present but empty
    /// @param definitionLevels the levels of any column below the array
    public static int[] calculateArrayOffsets(Positions positions, int arrayDefinitionLevel, int positionCount, int[] definitionLevels, int[] repetitionLevels)
    {
        int elementRepetitionLevel = positions.repetitionLevel() + 1;
        int[] offsets = new int[positionCount + 1];
        int position = 0;
        int elementCount = 0;
        for (int i = 0; i < definitionLevels.length; i++) {
            if (positions.isPosition(definitionLevels[i], repetitionLevels[i])) {
                offsets[position] = elementCount;
                position++;
            }
            // Higher repetition levels belong to an inner array
            if (repetitionLevels[i] <= elementRepetitionLevel && definitionLevels[i] > arrayDefinitionLevel) {
                elementCount++;
            }
        }
        offsets[positionCount] = elementCount;
        return offsets;
    }

    public static boolean containsLevel(int[] definitionLevels, int level)
    {
        for (int definitionLevel : definitionLevels) {
            if (definitionLevel == level) {
                return true;
            }
        }
        return false;
    }
}
