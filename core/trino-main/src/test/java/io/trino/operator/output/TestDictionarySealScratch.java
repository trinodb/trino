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

import io.trino.spi.block.ValueBlock;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static io.trino.block.BlockAssertions.createLongsBlock;
import static org.assertj.core.api.Assertions.assertThat;

public class TestDictionarySealScratch
{
    @Test
    public void testRestartMarksBeforeOverflow()
    {
        DictionarySealScratch scratch = new DictionarySealScratch(Integer.MAX_VALUE - 5);
        ValueBlock dictionary = createLongsBlock(10, 11, 12, 13, 14, 15, 16, 17);

        int[] ids = {0, 1, 0, 2};
        scratch.assignLocalIds(dictionary, ids, 0, ids.length, 0);
        assertThat(ids).containsExactly(0, 1, 0, 2);
        assertThat(Arrays.copyOf(scratch.newEntries(), scratch.newEntryCount())).containsExactly(0, 1, 2);

        // only 2 marks fit before the counter overflows, fewer than the 4 entries this run references, so it restarts the marks
        ids = new int[] {3, 4, 5, 6};
        scratch.assignLocalIds(dictionary, ids, 0, ids.length, 3);
        assertThat(ids).containsExactly(3, 4, 5, 6);
        assertThat(Arrays.copyOf(scratch.newEntries(), scratch.newEntryCount())).containsExactly(3, 4, 5, 6);

        // the restart cleared the first run's marks, so entry 0 is new to this run, like entry 7, which no run has marked
        ids = new int[] {0, 7, 0};
        scratch.assignLocalIds(dictionary, ids, 0, ids.length, 7);
        assertThat(ids).containsExactly(7, 8, 7);
        assertThat(Arrays.copyOf(scratch.newEntries(), scratch.newEntryCount())).containsExactly(0, 7);
    }
}
