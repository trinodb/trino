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
package io.trino.operator.project;

import io.trino.spi.block.Block;
import io.trino.spi.block.IntArrayBlock;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Optional;

import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.type.IntegerType.INTEGER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestSelectedPositions
{
    @Test
    public void testIsAllPositions()
    {
        assertThat(positionsRange(0, 0).isAllPositions(0)).isTrue();
        assertThat(positionsRange(0, 3).isAllPositions(3)).isTrue();
        assertThat(positionsRange(0, 2).isAllPositions(3)).isFalse();
        assertThat(positionsRange(1, 3).isAllPositions(3)).isFalse();
        assertThat(positionsList(new int[] {0, 1, 2}, 0, 3).isAllPositions(3)).isFalse();
    }

    @Test
    public void testPosition()
    {
        SelectedPositions list = positionsList(new int[] {0, 7, 3, 7, 4}, 1, 3);
        assertThat(list.position(0)).isEqualTo(7);
        assertThat(list.position(1)).isEqualTo(3);
        assertThat(list.position(2)).isEqualTo(7);
        assertThatThrownBy(() -> list.position(3)).isInstanceOf(IndexOutOfBoundsException.class);

        SelectedPositions range = positionsRange(4, 2);
        assertThat(range.position(1)).isEqualTo(5);
        assertThatThrownBy(() -> range.position(-1)).isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    public void testSelectDoesNotRetainPositions()
    {
        int[] positions = {0, 3, 1};
        Block selected = positionsList(positions, 1, 2).select(new IntArrayBlock(4, Optional.empty(), new int[] {10, 11, 12, 13}));
        // The caller may reuse the positions array for the next page
        Arrays.fill(positions, 2);
        assertThat(INTEGER.getInt(selected, 0)).isEqualTo(13);
        assertThat(INTEGER.getInt(selected, 1)).isEqualTo(11);
    }
}
