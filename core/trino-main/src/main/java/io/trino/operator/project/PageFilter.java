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

import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;

import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.operator.project.SelectedPositions.positionsRange;

public interface PageFilter
{
    boolean isDeterministic();

    InputChannels getInputChannels();

    default SelectedPositions filter(ConnectorSession session, SourcePage page)
    {
        return filter(session, page, positionsRange(0, page.getPositionCount()));
    }

    /**
     * Evaluates the filter on {@code activePositions} only and returns matching positions in {@code page}
     * in the order of {@code activePositions}. The result may be {@code activePositions} itself or share
     * its positions array. Implementations must not modify or retain the positions array after the call.
     */
    SelectedPositions filter(ConnectorSession session, SourcePage page, SelectedPositions activePositions);

    /**
     * Converts a per-active-position match mask to selected page positions. For {@code 0 <= i < activePositions.size()},
     * {@code selectedPositions[i]} indicates whether {@code activePositions.position(i)} matched; any trailing entries are
     * ignored. Returns {@code activePositions} itself when every active position matches.
     */
    static SelectedPositions positionsArrayToSelectedPositions(boolean[] selectedPositions, SelectedPositions activePositions)
    {
        int size = activePositions.size();
        int selectedCount = 0;
        for (int index = 0; index < size; index++) {
            // Avoid branching by casting boolean to integer.
            // This improves CPU utilization by avoiding branch mispredictions.
            selectedCount += selectedPositions[index] ? 1 : 0;
        }

        if (selectedCount == 0) {
            return positionsRange(0, 0);
        }
        if (selectedCount == size) {
            return activePositions;
        }

        int[] positions = new int[selectedCount];
        int outputIndex = 0;
        int offset = activePositions.getOffset();
        // Write each candidate position unconditionally and advance only on a match to avoid branch mispredictions.
        if (activePositions.isList()) {
            int[] active = activePositions.getPositions();
            for (int index = 0; outputIndex < selectedCount; index++) {
                positions[outputIndex] = active[offset + index];
                outputIndex += selectedPositions[index] ? 1 : 0;
            }
        }
        else {
            for (int index = 0; outputIndex < selectedCount; index++) {
                positions[outputIndex] = offset + index;
                outputIndex += selectedPositions[index] ? 1 : 0;
            }
        }
        return positionsList(positions, 0, selectedCount);
    }
}
