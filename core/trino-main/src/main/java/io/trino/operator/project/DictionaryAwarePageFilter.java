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
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import jakarta.annotation.Nullable;

import static com.google.common.base.Verify.verify;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static java.util.Objects.requireNonNull;

public class DictionaryAwarePageFilter
        implements PageFilter
{
    private final PageFilter filter;

    @Nullable
    private ValueBlock lastInputDictionary;
    // null when the last dictionary was not processed and its blocks are filtered position by position
    @Nullable
    private boolean[] lastOutputDictionary;
    private long lastDictionaryUsageCount;
    // true when filtering the last dictionary failed, so it is never processed again
    private boolean lastDictionaryFilterFailed;

    public DictionaryAwarePageFilter(PageFilter filter)
    {
        this.filter = requireNonNull(filter, "filter is null");

        verify(filter.isDeterministic(), "filter must be deterministic");
        verify(filter.getInputChannels().size() == 1, "filter must have only one input");
    }

    @Override
    public boolean isDeterministic()
    {
        return filter.isDeterministic();
    }

    @Override
    public InputChannels getInputChannels()
    {
        return filter.getInputChannels();
    }

    @Override
    public SelectedPositions filter(ConnectorSession session, SourcePage page, SelectedPositions activePositions)
    {
        if (activePositions.isEmpty()) {
            return activePositions;
        }

        boolean allPositionsActive = activePositions.isAllPositions(page.getPositionCount());
        if (!allPositionsActive && !getInputChannels().isEagerlyLoaded(0)) {
            // For partial pages, avoid inspecting the encoding because that could load a column
            // the predicate never reads; full pages always inspect the block.
            return filter.filter(session, page, activePositions);
        }

        Block block = page.getBlock(0);
        if (block instanceof RunLengthEncodedBlock runLengthEncodedBlock) {
            ValueBlock value = runLengthEncodedBlock.getValue();
            boolean[] selectedPosition = processDictionary(session, value, activePositions.size(), allPositionsActive);
            // Single value block is always considered effective, but processing could have thrown;
            // in that case fall back and process again so the correct error message is sent.
            if (selectedPosition != null) {
                return selectedPosition[0] ? activePositions : positionsRange(0, 0);
            }
        }
        else if (block instanceof DictionaryBlock dictionaryBlock) {
            // Attempt to process the dictionary. If dictionary processing is not considered effective, null is returned.
            boolean[] selectedDictionaryPositions = processDictionary(session, dictionaryBlock.getDictionary(), activePositions.size(), allPositionsActive);
            // Record the active-row usage count regardless of dictionary processing choice, so we have stats for next time.
            lastDictionaryUsageCount += activePositions.size();
            if (selectedDictionaryPositions != null) {
                return selectDictionaryPositions(dictionaryBlock, selectedDictionaryPositions, activePositions);
            }
        }

        return filter.filter(session, SourcePage.create(block), activePositions);
    }

    @Nullable
    private boolean[] processDictionary(ConnectorSession session, ValueBlock dictionary, int activePositionsCount, boolean allPositionsActive)
    {
        if (lastInputDictionary == dictionary) {
            // A skipped dictionary is processed once it has served at least as many active positions as it has entries
            if (lastOutputDictionary != null || lastDictionaryFilterFailed || lastDictionaryUsageCount + activePositionsCount < dictionary.getPositionCount()) {
                return lastOutputDictionary;
            }
        }
        else {
            // Process dictionary if:
            //   this is the first dictionary and every position of the page is active
            //   dictionary positions count is not greater than active positions count
            //   the last dictionary was used for at least as many active positions as it has entries
            // Processing evaluates every dictionary entry row by row. When earlier filters left only a few active positions,
            // that can cost more than evaluating those positions, so a partial page does not process the first dictionary eagerly.
            boolean shouldProcessDictionary = (lastInputDictionary == null && allPositionsActive)
                    || dictionary.getPositionCount() <= activePositionsCount
                    || (lastInputDictionary != null && lastDictionaryUsageCount >= lastInputDictionary.getPositionCount());

            lastDictionaryUsageCount = 0;
            lastInputDictionary = dictionary;
            lastOutputDictionary = null;
            lastDictionaryFilterFailed = false;
            if (!shouldProcessDictionary) {
                return null;
            }
        }

        try {
            SelectedPositions selectedDictionaryPositions = filter.filter(session, SourcePage.create(dictionary));
            lastOutputDictionary = toPositionsMask(selectedDictionaryPositions, dictionary.getPositionCount());
        }
        catch (Exception e) {
            if (Thread.currentThread().isInterrupted()) {
                throw e;
            }
            // Processing of dictionary failed, but we ignore the exception here
            // and force reprocessing of the active positions using the normal code.
            // The second pass may not fail if the failing entry is not referenced by active positions.
            // todo dictionary processing should be able to tolerate failures of unused elements
            lastDictionaryFilterFailed = true;
        }
        return lastOutputDictionary;
    }

    private static SelectedPositions selectDictionaryPositions(
            DictionaryBlock dictionaryBlock,
            boolean[] selectedDictionaryPositions,
            SelectedPositions activePositions)
    {
        int size = activePositions.size();
        int offset = activePositions.getOffset();
        int[] ids = dictionaryBlock.getRawIds();
        int idsOffset = dictionaryBlock.getRawIdsOffset();
        int[] positions = new int[size];
        int selectedCount = 0;
        if (activePositions.isList()) {
            int[] active = activePositions.getPositions();
            int end = offset + size;
            for (int index = offset; index < end; index++) {
                int position = active[index];
                positions[selectedCount] = position;
                selectedCount += selectedDictionaryPositions[ids[idsOffset + position]] ? 1 : 0;
            }
        }
        else {
            int end = offset + size;
            for (int position = offset; position < end; position++) {
                positions[selectedCount] = position;
                selectedCount += selectedDictionaryPositions[ids[idsOffset + position]] ? 1 : 0;
            }
        }
        if (selectedCount == size) {
            return activePositions;
        }
        if (selectedCount == 0) {
            return positionsRange(0, 0);
        }
        return positionsList(positions, 0, selectedCount);
    }

    private static boolean[] toPositionsMask(SelectedPositions selectedPositions, int positionCount)
    {
        boolean[] positionsMask = new boolean[positionCount];
        if (selectedPositions.isList()) {
            int offset = selectedPositions.getOffset();
            int[] positions = selectedPositions.getPositions();
            for (int index = offset; index < offset + selectedPositions.size(); index++) {
                positionsMask[positions[index]] = true;
            }
        }
        else {
            int offset = selectedPositions.getOffset();
            for (int position = offset; position < offset + selectedPositions.size(); position++) {
                positionsMask[position] = true;
            }
        }
        return positionsMask;
    }
}
