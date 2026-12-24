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

import com.google.common.collect.ImmutableList;
import io.trino.operator.project.SelectedPositions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Random;
import java.util.stream.IntStream;

import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static org.assertj.core.api.Assertions.assertThat;

final class TestPositionsBitmap
{
    private static final Random RANDOM = new Random(9183);

    @Test
    void testReuse()
    {
        PositionsBitmap bitmap = new PositionsBitmap();
        for (int iteration = 0; iteration < 1000; iteration++) {
            // Pages grow and shrink, and share one bitmap
            int offset = RANDOM.nextInt(200);
            int size = RANDOM.nextInt(1, 500);
            int selectedOffset = offset + RANDOM.nextInt(size);
            int selectedSize = RANDOM.nextInt(offset + size - selectedOffset + 1);
            int listPercentage = RANDOM.nextInt(1, 101);
            for (SelectedPositions positions : ImmutableList.of(positionsRange(offset, size), randomList(offset, size, listPercentage))) {
                // Only positions of the input can be selected
                SelectedPositions range = positionsRange(selectedOffset, positions.isList() ? 0 : selectedSize);
                int[] listed = Arrays.stream(toArray(positions)).filter(_ -> RANDOM.nextInt(100) < listPercentage).toArray();

                bitmap.clear(positions);
                bitmap.add(range);
                bitmap.add(withLeadingEntries(listed));

                int[] selected = IntStream.concat(Arrays.stream(toArray(range)), Arrays.stream(listed)).sorted().distinct().toArray();
                int[] unselected = Arrays.stream(toArray(positions)).filter(position -> Arrays.binarySearch(selected, position) < 0).toArray();
                assertThat(toArray(bitmap.selected(positions))).containsExactly(selected);
                SelectedPositions remaining = bitmap.unselected(positions);
                assertThat(toArray(remaining)).containsExactly(unselected);

                // The previous result can be narrowed further
                int[] later = Arrays.stream(unselected).filter(_ -> RANDOM.nextBoolean()).toArray();
                bitmap.add(withLeadingEntries(later));
                assertThat(toArray(bitmap.unselected(remaining)))
                        .containsExactly(Arrays.stream(unselected).filter(position -> Arrays.binarySearch(later, position) < 0).toArray());
                assertThat(toArray(bitmap.selected(positions)))
                        .containsExactly(IntStream.concat(Arrays.stream(selected), Arrays.stream(later)).sorted().toArray());
            }
        }
    }

    private static SelectedPositions randomList(int offset, int size, int percentage)
    {
        return withLeadingEntries(IntStream.range(offset, offset + size)
                .filter(_ -> RANDOM.nextInt(100) < percentage)
                .toArray());
    }

    private static SelectedPositions withLeadingEntries(int[] positions)
    {
        int leadingEntries = 70;
        int[] list = new int[leadingEntries + positions.length];
        // Not a position, so reading it fails
        Arrays.fill(list, 0, leadingEntries, -1);
        System.arraycopy(positions, 0, list, leadingEntries, positions.length);
        return positionsList(list, leadingEntries, positions.length);
    }

    private static int[] toArray(SelectedPositions positions)
    {
        return IntStream.range(0, positions.size()).map(positions::position).toArray();
    }
}
