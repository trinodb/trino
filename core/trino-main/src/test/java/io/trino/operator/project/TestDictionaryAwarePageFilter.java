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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.ints.IntArraySet;
import it.unimi.dsi.fastutil.ints.IntSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;

import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestDictionaryAwarePageFilter
{
    @Test
    public void testDelegateMethods()
    {
        DictionaryAwarePageFilter filter = new DictionaryAwarePageFilter(new TestDictionaryFilter(true));
        assertThat(filter.isDeterministic()).isEqualTo(true);
        assertThat(filter.getInputChannels().getInputChannels()).isEqualTo(ImmutableList.of(3));
    }

    @Test
    public void testSimpleBlock()
    {
        Block block = createLongSequenceBlock(0, 100);
        testFilter(block, LongArrayBlock.class);
    }

    @Test
    public void testRleBlock()
    {
        testRleBlock(true);
        testRleBlock(false);
    }

    private static void testRleBlock(boolean filterRange)
    {
        DictionaryAwarePageFilter filter = createDictionaryAwarePageFilter(filterRange, LongArrayBlock.class);
        RunLengthEncodedBlock match = (RunLengthEncodedBlock) RunLengthEncodedBlock.create(createLongSequenceBlock(4, 5), 100);
        testFilter(filter, match, filterRange);
        RunLengthEncodedBlock noMatch = (RunLengthEncodedBlock) RunLengthEncodedBlock.create(createLongSequenceBlock(0, 1), 100);
        testFilter(filter, noMatch, filterRange);
    }

    @Test
    public void testRleBlockWithFailure()
    {
        DictionaryAwarePageFilter filter = createDictionaryAwarePageFilter(true, LongArrayBlock.class);
        RunLengthEncodedBlock fail = (RunLengthEncodedBlock) RunLengthEncodedBlock.create(createLongSequenceBlock(-10, -9), 100);
        assertThatThrownBy(() -> testFilter(filter, fail, true))
                .isInstanceOf(NegativeValueException.class)
                .hasMessage("value is negative: -10");
    }

    @Test
    public void testDictionaryBlock()
    {
        // match some
        testFilter(createDictionaryBlock(20, 100), LongArrayBlock.class);

        // match none
        testFilter(createDictionaryBlock(20, 0), LongArrayBlock.class);

        // match all
        int[] ids = new int[100];
        Arrays.setAll(ids, index -> index % 2);
        testFilter(DictionaryBlock.create(100, createLongsBlock(4, 7), ids), LongArrayBlock.class);
    }

    @Test
    public void testDictionaryBlockWithFailure()
    {
        assertThatThrownBy(() -> testFilter(createDictionaryBlockWithFailure(20, 100), LongArrayBlock.class))
                .isInstanceOf(NegativeValueException.class)
                .hasMessage("value is negative: -10");
    }

    @Test
    public void testDictionaryBlockProcessingWithUnusedFailure()
    {
        // match some
        testFilter(createDictionaryBlockWithUnusedEntries(20, 100), DictionaryBlock.class);

        // match none, blockSize must be > 1 to actually create a DictionaryBlock
        testFilter(createDictionaryBlockWithUnusedEntries(20, 2), DictionaryBlock.class);

        // match all
        testFilter(DictionaryBlock.create(100, createLongsBlock(4, 5, -1), new int[100]), DictionaryBlock.class);
    }

    @Test
    public void testDictionaryProcessingEnableDisable()
    {
        TestDictionaryFilter nestedFilter = new TestDictionaryFilter(true);
        DictionaryAwarePageFilter filter = new DictionaryAwarePageFilter(nestedFilter);

        Block ineffectiveBlock = createDictionaryBlock(100, 20);
        Block effectiveBlock = createDictionaryBlock(10, 100);
        Block anotherIneffectiveBlock = createDictionaryBlock(100, 25);

        // function will always process the first dictionary when the whole page is active
        nestedFilter.setExpectedType(LongArrayBlock.class);
        testFilter(filter, ineffectiveBlock, true);

        // last dictionary not effective and incoming dictionary is also ineffective, so dictionary processing is disabled
        nestedFilter.setExpectedType(DictionaryBlock.class);
        testFilter(filter, anotherIneffectiveBlock, true);

        for (int i = 0; i < 2; i++) {
            // Increase usage count of large ineffective dictionary with multiple pages of small positions count
            testFilter(filter, anotherIneffectiveBlock, true);
        }
        // the page that brings the usage count to the dictionary size enables processing of the skipped dictionary
        nestedFilter.setExpectedType(LongArrayBlock.class);
        testFilter(filter, anotherIneffectiveBlock, true);

        // last dictionary effective, so dictionary processing is enabled
        nestedFilter.setExpectedType(LongArrayBlock.class);
        testFilter(filter, ineffectiveBlock, true);

        // last dictionary not effective, but incoming dictionary is effective, so dictionary processing stays enabled
        nestedFilter.setExpectedType(LongArrayBlock.class);
        testFilter(filter, effectiveBlock, true);
    }

    @Test
    public void testPartialDictionaryReuse()
    {
        var visited = new ArrayList<Long>();
        DictionaryAwarePageFilter filter = recordingFilter(visited);
        Block dictionary = createLongsBlock(2L, null, -1L, 5L);
        SourcePage page = SourcePage.create(DictionaryBlock.create(10, dictionary, new int[] {1, 0, 1, 0, 2, 0, 3, 2, 1, 0}).getRegion(1, 8));

        // First block processes the whole dictionary and applies it to a list selection with nonzero block and list offsets.
        assertSelected(filter, page, positionsList(new int[] {-1, 0, 1, 2, 3, 5, -1}, 1, 5), 0, 2, 5);
        assertThat(visited).containsExactlyInAnyOrder(2L, null, -1L, 5L);

        // Subsequent range and list selections (all-match, partial-match, zero-match) reuse the cached mask.
        visited.clear();
        assertSelected(filter, page, positionsRange(2, 4), 2, 4, 5);
        assertSelected(filter, page, positionsList(new int[] {-1, 0, 2, 5, -1}, 1, 3), 0, 2, 5);
        assertSelected(filter, page, positionsList(new int[] {1, 3, 6, 7}, 0, 4));
        assertSelected(filter, page, positionsRange(0, 8), 0, 2, 4, 5);

        // A different block sharing the same dictionary also reuses the cached mask.
        SourcePage shared = dictionaryPage(dictionary, 1, 3, 2, 0);
        assertSelected(filter, shared, positionsList(new int[] {-1, 1, 2, 3, -1}, 1, 3), 1, 3);
        assertThat(visited).isEmpty();
    }

    @Test
    public void testPartialDictionaryWithExcludedFailure()
    {
        var visited = new ArrayList<Long>();
        DictionaryAwarePageFilter filter = recordingFilter(visited);

        // The block references every ID, but the active positions exclude the zero value.
        SourcePage page = SourcePage.create(DictionaryBlock.create(10, createLongsBlock(2L, 0L, null, -1L), new int[] {0, 1, 0, 2, 0, 3, 0, 2, 1, 0}).getRegion(1, 8));
        assertSelected(filter, page, positionsList(new int[] {-1, 1, 2, 3, 4, 5, 6, -1}, 1, 6), 1, 3, 5);

        // After the whole-dictionary attempt fails on the excluded zero, repeats filter active rows directly without retrying the dictionary.
        visited.clear();
        assertSelected(filter, page, positionsRange(1, 6), 1, 3, 5);
        assertThat(visited).containsExactly(2L, null, 2L, -1L, 2L, null);

        // Including the zero value in the active selection fails.
        assertThatThrownBy(() -> filter.filter(SESSION, page, positionsRange(0, 6)))
                .isInstanceOf(ArithmeticException.class);
    }

    @Test
    public void testNewDictionaryWithSameSourceId()
    {
        var visited = new ArrayList<Long>();
        DictionaryAwarePageFilter filter = recordingFilter(visited);
        SourcePage first = dictionaryPage(createLongsBlock(2L, -1L, null), 0, 1, 0, 2, 0, 1);
        assertSelected(filter, first, positionsRange(0, 5), 0, 2, 4);
        assertThat(visited).containsExactlyInAnyOrder(2L, -1L, null);

        // A different value dictionary with the same source ID must not reuse the cached results.
        SourcePage replacement = SourcePage.create(DictionaryBlock.createProjectedDictionaryBlock(
                6,
                createLongsBlock(-1L, 2L, null),
                new int[] {2, 0, 1, 0, 2, 1},
                ((DictionaryBlock) first.getBlock(0)).getDictionarySourceId()));
        visited.clear();
        assertSelected(filter, replacement, positionsRange(1, 5), 2, 5);
        assertThat(visited).containsExactlyInAnyOrder(-1L, 2L, null);
    }

    @Test
    public void testEmptySelectionPreservesDictionaryState()
    {
        var visited = new ArrayList<Long>();
        DictionaryAwarePageFilter filter = recordingFilter(visited);
        SourcePage page = dictionaryPage(createLongsBlock(2L, -1L, 5L), 0, 1, 2, 0);
        assertSelected(filter, page, positionsRange(0, 4), 0, 2, 3);
        assertThat(visited).containsExactlyInAnyOrder(2L, -1L, 5L);

        // Empty selections must return early without evaluating the RLE value or clearing cached dictionary state.
        visited.clear();
        SourcePage failingRle = SourcePage.create(RunLengthEncodedBlock.create(createLongsBlock(0), 4));
        assertSelected(filter, failingRle, positionsRange(0, 0));
        assertSelected(filter, failingRle, positionsList(new int[] {0}, 0, 0));
        assertSelected(filter, page, positionsRange(1, 3), 2, 3);
        assertThat(visited).isEmpty();
    }

    @Test
    public void testDictionaryUsageOnReplacement()
    {
        var visited = new ArrayList<Long>();
        DictionaryAwarePageFilter filter = recordingFilter(visited);

        // The first dictionary has more entries than active rows, so only the 2 active rows (not all 5 page rows) are evaluated and counted.
        SourcePage first = dictionaryPage(createLongsBlock(2, 3, 4), 0, 1, 2, 0, 1);
        assertSelected(filter, first, positionsRange(0, 2), 0, 1);
        assertThat(visited).containsExactly(2L, 3L);

        // Whole-dictionary evaluation is skipped because both dictionaries have more entries than active rows.
        Block secondDictionary = createLongsBlock(5, 6, 7);
        SourcePage skipped = dictionaryPage(secondDictionary, 0, 0, 1, 2, 0);
        visited.clear();
        assertSelected(filter, skipped, positionsRange(0, 2), 0, 1);
        assertThat(visited).containsExactly(5L, 5L);

        // A second partial selection brings the skipped dictionary to 4 active rows (>= 3 entries), so it is processed after all.
        visited.clear();
        assertSelected(filter, skipped, positionsRange(1, 2), 1, 2);
        assertThat(visited).containsExactly(5L, 6L, 7L);

        // Previous dictionary reached 4 active rows (>= 3 entries), so the replacement processes the whole dictionary.
        visited.clear();
        SourcePage third = dictionaryPage(createLongsBlock(8, 9, 10), 0, 1, 2, 0, 1);
        assertSelected(filter, third, positionsRange(0, 2), 0, 1);
        assertThat(visited).containsExactly(8L, 9L, 10L);

        // Switching to a run-length encoded block evaluates once, reuses on repeat, and resets usage to 0,
        // so the next dictionary with fewer active rows than entries skips whole-dictionary evaluation.
        visited.clear();
        SourcePage repeated = SourcePage.create(RunLengthEncodedBlock.create(createLongsBlock(1), 4));
        assertSelected(filter, repeated, positionsRange(1, 2), 1, 2);
        assertSelected(filter, repeated, positionsList(new int[] {0, 1, 3}, 1, 2), 1, 3);
        assertThat(visited).containsExactly(1L);

        visited.clear();
        assertSelected(filter, first, positionsRange(0, 2), 0, 1);
        assertThat(visited).containsExactly(2L, 3L);

        // When active rows reach the incoming dictionary size, whole-dictionary evaluation is re-enabled immediately.
        visited.clear();
        SourcePage fourth = dictionaryPage(createLongsBlock(1, 2, 5), 0, 1, 2, 0, 1);
        assertSelected(filter, fourth, positionsRange(1, 3), 1, 2, 3);
        assertThat(visited).containsExactly(1L, 2L, 5L);
    }

    @Test
    public void testSkippedDictionaryAfterFailedDictionary()
    {
        var visited = new ArrayList<Long>();
        DictionaryAwarePageFilter filter = recordingFilter(visited);

        // Processing the first dictionary fails on the unused zero, so the active rows are filtered directly.
        SourcePage failed = dictionaryPage(createLongsBlock(2, 3, 0), 0, 1);
        assertSelected(filter, failed, positionsRange(0, 2), 0, 1);
        assertThat(visited).containsExactly(2L, 3L, 0L, 2L, 3L);

        // The new dictionary is skipped, because both dictionaries have more entries than active rows.
        SourcePage skipped = dictionaryPage(createLongsBlock(5, 6, 7), 0, 1);
        visited.clear();
        assertSelected(filter, skipped, positionsRange(0, 2), 0, 1);
        assertThat(visited).containsExactly(5L, 6L);

        // The earlier failure does not keep it from being processed once it has served enough active rows.
        visited.clear();
        assertSelected(filter, skipped, positionsRange(0, 2), 0, 1);
        assertThat(visited).containsExactly(5L, 6L, 7L);
    }

    @Test
    public void testDictionaryInterruptionSkipsFallback()
    {
        var visited = new ArrayList<Long>();
        DictionaryAwarePageFilter filter = new DictionaryAwarePageFilter(new PageFilter()
        {
            @Override
            public boolean isDeterministic()
            {
                return true;
            }

            @Override
            public InputChannels getInputChannels()
            {
                return new InputChannels(ImmutableList.of(0), ImmutableSet.of(0));
            }

            @Override
            public SelectedPositions filter(ConnectorSession session, SourcePage page, SelectedPositions activePositions)
            {
                visited.add((long) activePositions.size());
                Thread.currentThread().interrupt();
                throw new RuntimeException("interrupted");
            }
        });

        SourcePage page = dictionaryPage(createLongsBlock(1, 2, 3), 0, 1, 2, 0);
        try {
            assertThatThrownBy(() -> filter.filter(SESSION, page, positionsRange(0, 4)))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessage("interrupted");
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        }
        finally {
            Thread.interrupted();
        }
        assertThat(visited).containsExactly(3L);
    }

    private static SourcePage dictionaryPage(Block dictionary, int... ids)
    {
        return SourcePage.create(DictionaryBlock.create(ids.length, dictionary, ids));
    }

    private static DictionaryAwarePageFilter recordingFilter(List<Long> visited)
    {
        return new DictionaryAwarePageFilter(new PageFilter()
        {
            @Override
            public boolean isDeterministic()
            {
                return true;
            }

            @Override
            public InputChannels getInputChannels()
            {
                return new InputChannels(ImmutableList.of(0), ImmutableSet.of(0));
            }

            @Override
            public SelectedPositions filter(ConnectorSession session, SourcePage page, SelectedPositions activePositions)
            {
                Block block = page.getBlock(0);
                boolean[] selected = new boolean[activePositions.size()];
                for (int index = 0; index < activePositions.size(); index++) {
                    int position = activePositions.position(index);
                    Long value = block.isNull(position) ? null : BIGINT.getLong(block, position);
                    visited.add(value);
                    selected[index] = value != null && 10 / value > 0;
                }
                return PageFilter.positionsArrayToSelectedPositions(selected, activePositions);
            }
        });
    }

    private static void assertSelected(DictionaryAwarePageFilter filter, SourcePage page, SelectedPositions active, int... expected)
    {
        SelectedPositions selected = filter.filter(SESSION, page, active);
        assertBlockEquals(BIGINT, selected.select(createLongSequenceBlock(0, page.getPositionCount())), createLongsBlock(expected));
    }

    private static Block createDictionaryBlock(int dictionarySize, int blockSize)
    {
        Block dictionary = createLongSequenceBlock(0, dictionarySize);
        int[] ids = new int[blockSize];
        Arrays.setAll(ids, index -> index % dictionarySize);
        return DictionaryBlock.create(ids.length, dictionary, ids);
    }

    private static Block createDictionaryBlockWithFailure(int dictionarySize, int blockSize)
    {
        Block dictionary = createLongSequenceBlock(-10, dictionarySize - 10);
        int[] ids = new int[blockSize];
        Arrays.setAll(ids, index -> index % dictionarySize);
        return DictionaryBlock.create(ids.length, dictionary, ids);
    }

    private static Block createDictionaryBlockWithUnusedEntries(int dictionarySize, int blockSize)
    {
        Block dictionary = createLongSequenceBlock(-10, dictionarySize);
        int[] ids = new int[blockSize];
        Arrays.setAll(ids, index -> (index % dictionarySize) + 10);
        return DictionaryBlock.create(ids.length, dictionary, ids);
    }

    private static void testFilter(Block block, Class<? extends Block> expectedType)
    {
        testFilter(block, true, expectedType);
        testFilter(block, false, expectedType);
    }

    private static void testFilter(Block block, boolean filterRange, Class<? extends Block> expectedType)
    {
        DictionaryAwarePageFilter filter = createDictionaryAwarePageFilter(filterRange, expectedType);
        testFilter(filter, block, filterRange);
        // exercise dictionary caching code
        testFilter(filter, block, filterRange);
    }

    private static DictionaryAwarePageFilter createDictionaryAwarePageFilter(boolean filterRange, Class<? extends Block> expectedType)
    {
        return new DictionaryAwarePageFilter(new TestDictionaryFilter(filterRange, expectedType));
    }

    private static void testFilter(DictionaryAwarePageFilter filter, Block block, boolean filterRange)
    {
        IntSet actualSelectedPositions = toSet(filter.filter(null, SourcePage.create(block)));

        IntSet expectedSelectedPositions = new IntArraySet(block.getPositionCount());
        for (int position = 0; position < block.getPositionCount(); position++) {
            if (isSelected(filterRange, BIGINT.getLong(block, position))) {
                expectedSelectedPositions.add(position);
            }
        }
        assertThat(actualSelectedPositions).isEqualTo(expectedSelectedPositions);
    }

    private static IntSet toSet(SelectedPositions selectedPositions)
    {
        int start = selectedPositions.getOffset();
        int end = start + selectedPositions.size();
        if (selectedPositions.isList()) {
            return new IntArraySet(Arrays.copyOfRange(selectedPositions.getPositions(), start, end));
        }
        return new IntArraySet(IntStream.range(start, end).toArray());
    }

    private static boolean isSelected(boolean filterRange, long value)
    {
        if (value < 0) {
            throw new IllegalArgumentException("value is negative: " + value);
        }

        boolean selected;
        if (filterRange) {
            selected = value > 3 && value < 11;
        }
        else {
            selected = value % 3 == 1;
        }
        return selected;
    }

    /**
     * Filter for the dictionary.  This will fail if the input block is a DictionaryBlock
     */
    private static class TestDictionaryFilter
            implements PageFilter
    {
        private final boolean filterRange;
        private Class<? extends Block> expectedType;

        public TestDictionaryFilter(boolean filterRange)
        {
            this.filterRange = filterRange;
        }

        public TestDictionaryFilter(boolean filterRange, Class<? extends Block> expectedType)
        {
            this.filterRange = filterRange;
            this.expectedType = expectedType;
        }

        public void setExpectedType(Class<? extends Block> expectedType)
        {
            this.expectedType = expectedType;
        }

        @Override
        public boolean isDeterministic()
        {
            return true;
        }

        @Override
        public InputChannels getInputChannels()
        {
            return new InputChannels(3);
        }

        @Override
        public SelectedPositions filter(ConnectorSession session, SourcePage page, SelectedPositions activePositions)
        {
            assertThat(page.getChannelCount()).isEqualTo(1);
            Block block = page.getBlock(0);

            boolean sequential = true;
            IntArrayList selectedPositions = new IntArrayList();
            for (int index = 0; index < activePositions.size(); index++) {
                int position = activePositions.position(index);
                long value = BIGINT.getLong(block, position);
                verifyPositive(value);

                boolean selected = isSelected(filterRange, value);
                if (selected) {
                    if (sequential && !selectedPositions.isEmpty()) {
                        sequential = (position == selectedPositions.getInt(selectedPositions.size() - 1) + 1);
                    }
                    selectedPositions.add(position);
                }
            }

            // verify the input block is the expected type (this is to assure that
            // dictionary processing enabled and disabled as expected)
            // this check is performed last so that dictionary processing that fails
            // is not checked (only the fall back processing is checked)
            assertThat(block).isInstanceOf(expectedType);

            if (selectedPositions.isEmpty()) {
                return SelectedPositions.positionsRange(0, 0);
            }
            if (sequential) {
                return SelectedPositions.positionsRange(selectedPositions.getInt(0), selectedPositions.size());
            }
            // add 3 invalid elements to the head and tail
            for (int i = 0; i < 3; i++) {
                selectedPositions.add(0, -1);
                selectedPositions.add(-1);
            }

            return SelectedPositions.positionsList(selectedPositions.elements(), 3, selectedPositions.size() - 6);
        }

        private static long verifyPositive(long value)
        {
            if (value < 0) {
                throw new NegativeValueException(value);
            }
            return value;
        }
    }

    private static class NegativeValueException
            extends RuntimeException
    {
        public NegativeValueException(long value)
        {
            super("value is negative: " + value);
        }
    }
}
