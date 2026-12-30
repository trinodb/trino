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
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.spi.block.DictionaryId.randomDictionaryId;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestDictionaryAwarePageProjection
{
    private static final ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("TestDictionaryAwarePageProjection-%s"));

    @AfterAll
    public void tearDown()
    {
        executor.shutdownNow();
    }

    @Test
    public void testDelegateMethods()
    {
        DictionaryAwarePageProjection projection = createProjection();
        assertThat(projection.isDeterministic()).isEqualTo(true);
        assertThat(projection.getInputChannels().getInputChannels()).isEqualTo(ImmutableList.of(3));
    }

    @Test
    public void testSimpleBlock()
    {
        ValueBlock block = createLongSequenceBlock(0, 100);
        testProject(block, block.getClass());
        testProject(block, block.getClass());
    }

    @Test
    public void testRleBlock()
    {
        Block value = createLongSequenceBlock(42, 43);
        RunLengthEncodedBlock block = (RunLengthEncodedBlock) RunLengthEncodedBlock.create(value, 100);

        testProject(block, RunLengthEncodedBlock.class);
        testProject(block, RunLengthEncodedBlock.class);
    }

    @Test
    public void testRleBlockWithFailure()
    {
        Block value = createLongSequenceBlock(-43, -42);
        RunLengthEncodedBlock block = (RunLengthEncodedBlock) RunLengthEncodedBlock.create(value, 100);

        testProjectFails(block, RunLengthEncodedBlock.class);
        testProjectFails(block, RunLengthEncodedBlock.class);
    }

    @Test
    public void testDictionaryBlock()
    {
        Block block = createDictionaryBlock(10, 100);

        testProject(block, DictionaryBlock.class);
        testProject(block, DictionaryBlock.class);
    }

    @Test
    public void testDictionaryBlockWithFailure()
    {
        Block block = createDictionaryBlockWithFailure(10, 100);

        testProjectFails(block, DictionaryBlock.class);
        testProjectFails(block, DictionaryBlock.class);
    }

    @Test
    public void testDictionaryBlockProcessingWithUnusedFailure()
    {
        Block block = createDictionaryBlockWithUnusedEntries(10, 100);

        // failures in the dictionary processing will cause a fallback to normal columnar processing
        testProject(block, LongArrayBlock.class);
        testProject(block, LongArrayBlock.class);
    }

    @Test
    public void testDictionaryProcessingEnableDisable()
    {
        DictionaryAwarePageProjection projection = createProjection();

        // function will always process the first dictionary
        Block ineffectiveBlock = createDictionaryBlock(100, 20);
        testProjectRange(ineffectiveBlock, DictionaryBlock.class, projection);
        // dictionary processing can reuse the last dictionary
        testProjectList(ineffectiveBlock, DictionaryBlock.class, projection);

        // last dictionary not effective, and incoming dictionary is also not effective, so dictionary processing is disabled
        Block anotherIneffectiveBlock = createDictionaryBlock(100, 25);
        testProjectRange(anotherIneffectiveBlock, LongArrayBlock.class, projection);
        testProjectList(anotherIneffectiveBlock, LongArrayBlock.class, projection);

        for (int i = 0; i < 15; i++) {
            // Increase usage count of large ineffective dictionary with multiple pages of small positions count
            testProjectRange(anotherIneffectiveBlock, LongArrayBlock.class, projection);
        }

        // last dictionary effective, so dictionary processing is enabled again
        testProjectRange(ineffectiveBlock, DictionaryBlock.class, projection);
        // dictionary processing can reuse the last dictionary
        testProjectList(ineffectiveBlock, DictionaryBlock.class, projection);

        // last dictionary not effective, but incoming dictionary is effective, so dictionary processing stays enabled
        Block effectiveBlock = createDictionaryBlock(10, 100);
        testProjectRange(effectiveBlock, DictionaryBlock.class, projection);
    }

    @Test
    public void testFallbackProjectsFlatDictionary()
    {
        AtomicReference<Class<?>> innerInputClass = new AtomicReference<>();
        DictionaryAwarePageProjection projection = new DictionaryAwarePageProjection(
                new TestPageProjection()
                {
                    @Override
                    public Block project(ConnectorSession session, SourcePage page, SelectedPositions selectedPositions)
                    {
                        innerInputClass.set(page.getBlock(0).getClass());
                        return super.project(session, page, selectedPositions);
                    }
                },
                _ -> randomDictionaryId());
        testProjectRange(createDictionaryBlock(100, 20), DictionaryBlock.class, projection);
        // unprofitable new dictionary falls back; the inner projection receives the flat dictionary
        testProjectRange(createDictionaryBlock(100, 25), LongArrayBlock.class, projection);
        assertThat(innerInputClass.get()).isEqualTo(LongArrayBlock.class);
    }

    @Test
    public void testFallbackWithUnorderedDictionaryIds()
    {
        Block block = createDictionaryBlockWithUnorderedIds(100, 25);

        DictionaryAwarePageProjection rangeProjection = createProjection();
        testProjectRange(createDictionaryBlock(100, 20), DictionaryBlock.class, rangeProjection);
        testProjectRange(block, LongArrayBlock.class, rangeProjection);

        DictionaryAwarePageProjection listProjection = createProjection();
        testProjectList(createDictionaryBlock(100, 20), DictionaryBlock.class, listProjection);
        testProjectList(block, LongArrayBlock.class, listProjection);
    }

    @Test
    public void testPreservesDictionaryInstance()
    {
        DictionaryAwarePageProjection projection = new DictionaryAwarePageProjection(
                new InputPageProjection(0),
                _ -> randomDictionaryId());
        Block dictionary = createLongsBlock(0, 1);
        Block firstDictionaryBlock = DictionaryBlock.create(4, dictionary, new int[] {0, 1, 2, 3});
        Block secondDictionaryBlock = DictionaryBlock.create(4, dictionary, new int[] {3, 2, 1, 0});

        Block firstOutputBlock = projection.project(null, SourcePage.create(firstDictionaryBlock), SelectedPositions.positionsList(new int[] {0, 1}, 0, 2));
        assertThat(firstOutputBlock).isInstanceOf(DictionaryBlock.class);

        Block secondOutputBlock = projection.project(null, SourcePage.create(secondDictionaryBlock), SelectedPositions.positionsList(new int[] {0, 1}, 0, 2));
        assertThat(secondOutputBlock).isInstanceOf(DictionaryBlock.class);

        assertThat(firstOutputBlock).isNotSameAs(secondOutputBlock);
        Block firstDictionary = ((DictionaryBlock) firstOutputBlock).getDictionary();
        Block secondDictionary = ((DictionaryBlock) secondOutputBlock).getDictionary();
        assertThat(firstDictionary).isSameAs(secondDictionary);
        assertThat(firstDictionary).isSameAs(dictionary);
    }

    @ParameterizedTest
    @ValueSource(ints = {4, 5, 8})
    public void testShareDictionaryIds(int arrayLength)
    {
        var projectedId = randomDictionaryId();
        DictionaryAwarePageProjection projection = new DictionaryAwarePageProjection(
                new TestPageProjection()
                {
                    @Override
                    public Block project(ConnectorSession session, SourcePage page, SelectedPositions selectedPositions)
                    {
                        return createLongsBlock(100, 200, 300);
                    }
                },
                _ -> projectedId);
        int[] ids = Arrays.copyOf(new int[] {2, 0, 1, 0}, arrayLength);
        Block input = DictionaryBlock.create(4, createLongsBlock(10, 20, 30), ids);
        DictionaryBlock result = (DictionaryBlock) projection.project(null, SourcePage.create(input), SelectedPositions.positionsRange(0, 4));
        assertBlockEquals(BIGINT, result, createLongsBlock(300, 100, 200, 100));
        assertThat(result.getDictionarySourceId()).isEqualTo(projectedId);
        assertThat(result.getRawIds()).isSameAs(ids);
    }

    @Test
    public void testCopyDictionaryIdsWhenLessThanHalfUsed()
    {
        int[] ids = Arrays.copyOf(new int[] {2, 0, 1, 0}, 9);
        Block input = DictionaryBlock.create(4, createLongsBlock(10, 20, 30), ids);
        DictionaryBlock result = (DictionaryBlock) createProjection().project(null, SourcePage.create(input), SelectedPositions.positionsRange(0, 4));
        assertBlockEquals(BIGINT, result, input);
        assertThat(result.getRawIds()).hasSize(4);
    }

    @Test
    public void testProjectDictionaryRegionAndList()
    {
        DictionaryAwarePageProjection projection = createProjection();
        int[] ids = {2, 0, 1, 0};
        Block input = DictionaryBlock.create(ids.length, createLongsBlock(10, 20, 30), ids);

        DictionaryBlock prefix = (DictionaryBlock) projection.project(null, SourcePage.create(input), SelectedPositions.positionsRange(0, 3));
        assertBlockEquals(BIGINT, prefix, input.getRegion(0, 3));
        assertThat(prefix.getRawIds()).hasSize(3);

        Block region = input.getRegion(1, 3);
        DictionaryBlock result = (DictionaryBlock) projection.project(null, SourcePage.create(region), SelectedPositions.positionsRange(0, 3));
        assertBlockEquals(BIGINT, result, region);
        assertThat(result.getRawIds()).hasSize(3);

        Block selected = projection.project(null, SourcePage.create(input), SelectedPositions.positionsList(new int[] {3, 1, 0, 2}, 0, 4));
        assertBlockEquals(BIGINT, selected, createLongsBlock(10, 10, 30, 20));
        assertThat(ids).containsExactly(2, 0, 1, 0);
    }

    @Test
    public void testNestedProjectionPreservesInputIds()
    {
        DictionaryAwarePageProjection projection = nestedDictionaryProjection(createLongsBlock(100, 101, 102, 103, 104));
        int[] ids = {2, 0, 1, 0};
        Block input = DictionaryBlock.create(ids.length, createLongsBlock(0, 1, 2), ids);
        Block result = projection.project(null, SourcePage.create(input), SelectedPositions.positionsRange(0, ids.length));
        assertBlockEquals(BIGINT, result, createLongsBlock(102, 104, 103, 104));
        assertThat(ids).containsExactly(2, 0, 1, 0);

        DictionaryBlock repeated = (DictionaryBlock) projection.project(null, SourcePage.create(input), SelectedPositions.positionsRange(0, ids.length));
        assertBlockEquals(BIGINT, repeated.getDictionary(), createLongsBlock(104, 103, 102));
        assertThat(ids).containsExactly(2, 0, 1, 0);
    }

    @Test
    public void testNestedDictionaryOutput()
    {
        Block values = createLongsBlock(100, 101, 102, 103, 104);
        DictionaryAwarePageProjection projection = nestedDictionaryProjection(values);
        Block dictionary = createLongsBlock(0, 1, 2, 3);

        // the first page maps the ids to the values under the projected dictionary
        Block firstOutputBlock = projection.project(
                null,
                SourcePage.create(DictionaryBlock.create(6, dictionary, new int[] {0, 1, 2, 3, 3, 2})),
                SelectedPositions.positionsList(new int[] {0, 2, 3, 5}, 0, 4));
        assertBlockEquals(BIGINT, firstOutputBlock, createLongsBlock(104, 102, 101, 102));
        assertThat(((DictionaryBlock) firstOutputBlock).getDictionary()).isSameAs(values);

        // the next page that shares the input dictionary copies the projected values once
        Block secondOutputBlock = projection.project(
                null,
                SourcePage.create(DictionaryBlock.create(3, dictionary, new int[] {3, 1, 0})),
                SelectedPositions.positionsRange(1, 2));
        assertBlockEquals(BIGINT, secondOutputBlock, createLongsBlock(103, 104));
        Block copiedValues = ((DictionaryBlock) secondOutputBlock).getDictionary();
        assertBlockEquals(BIGINT, copiedValues, createLongsBlock(104, 103, 102, 101));

        Block thirdOutputBlock = projection.project(
                null,
                SourcePage.create(DictionaryBlock.create(4, dictionary, new int[] {2, 2, 0, 1})),
                SelectedPositions.positionsList(new int[] {1, 3}, 0, 2));
        assertBlockEquals(BIGINT, thirdOutputBlock, createLongsBlock(102, 103));
        assertThat(((DictionaryBlock) thirdOutputBlock).getDictionary()).isSameAs(copiedValues);

        // a new input dictionary is mapped to the values again
        Block fourthOutputBlock = projection.project(
                null,
                SourcePage.create(DictionaryBlock.create(4, createLongsBlock(3, 2, 1, 0), new int[] {0, 1, 2, 3})),
                SelectedPositions.positionsRange(0, 4));
        assertBlockEquals(BIGINT, fourthOutputBlock, createLongsBlock(101, 102, 103, 104));
        assertThat(((DictionaryBlock) fourthOutputBlock).getDictionary()).isSameAs(values);
    }

    @Test
    public void testSparseNestedDictionaryOutput()
    {
        Block values = createLongsBlock(100, 101, 102, 103, 104);
        DictionaryAwarePageProjection projection = nestedDictionaryProjection(values);
        Block dictionary = createLongsBlock(0, 1, 2, 3, 4, 0);

        Block firstOutputBlock = projection.project(
                null,
                SourcePage.create(DictionaryBlock.create(6, dictionary, new int[] {0, 1, 2, 3, 4, 5})),
                SelectedPositions.positionsList(new int[] {1, 4}, 0, 2));
        assertBlockEquals(BIGINT, firstOutputBlock, createLongsBlock(103, 100));

        // the pages have selected fewer positions than the input dictionary has, so the ids are still mapped
        Block secondOutputBlock = projection.project(
                null,
                SourcePage.create(DictionaryBlock.create(6, dictionary, new int[] {5, 4, 3, 2, 1, 0})),
                SelectedPositions.positionsList(new int[] {0, 2}, 0, 2));
        assertBlockEquals(BIGINT, secondOutputBlock, createLongsBlock(104, 101));
        assertThat(((DictionaryBlock) secondOutputBlock).getDictionary()).isSameAs(values);

        // once the pages have selected as many positions as the input dictionary has, the projected values are copied
        Block thirdOutputBlock = projection.project(
                null,
                SourcePage.create(DictionaryBlock.create(6, dictionary, new int[] {0, 1, 2, 3, 4, 5})),
                SelectedPositions.positionsList(new int[] {2, 5}, 0, 2));
        assertBlockEquals(BIGINT, thirdOutputBlock, createLongsBlock(102, 104));
        assertBlockEquals(BIGINT, ((DictionaryBlock) thirdOutputBlock).getDictionary(), createLongsBlock(104, 103, 102, 101, 100, 104));
    }

    @Test
    public void testDictionaryInterruptionSkipsFallback()
    {
        AtomicInteger calls = new AtomicInteger();
        DictionaryAwarePageProjection projection = new DictionaryAwarePageProjection(
                new TestPageProjection()
                {
                    @Override
                    public Block project(ConnectorSession session, SourcePage page, SelectedPositions selectedPositions)
                    {
                        calls.incrementAndGet();
                        Thread.currentThread().interrupt();
                        throw new RuntimeException("interrupted");
                    }
                },
                _ -> randomDictionaryId());

        Block input = DictionaryBlock.create(4, createLongsBlock(10, 20, 30), new int[] {0, 1, 2, 0});
        try {
            assertThatThrownBy(() -> projection.project(null, SourcePage.create(input), SelectedPositions.positionsRange(0, 4)))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessage("interrupted");
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        }
        finally {
            Thread.interrupted();
        }
        assertThat(calls.get()).isEqualTo(1);
    }

    // The projection returns a dictionary over its own values, as the columnar array element functions do
    private static DictionaryAwarePageProjection nestedDictionaryProjection(Block values)
    {
        return new DictionaryAwarePageProjection(
                new TestPageProjection()
                {
                    @Override
                    public Block project(ConnectorSession session, SourcePage page, SelectedPositions selectedPositions)
                    {
                        Block block = super.project(session, page, selectedPositions);
                        int[] ids = new int[block.getPositionCount()];
                        Arrays.setAll(ids, position -> 4 - (int) BIGINT.getLong(block, position));
                        return DictionaryBlock.create(ids.length, values, ids);
                    }
                },
                _ -> randomDictionaryId());
    }

    private static Block createDictionaryBlock(int dictionarySize, int blockSize)
    {
        Block dictionary = createLongSequenceBlock(0, dictionarySize);
        int[] ids = new int[blockSize];
        Arrays.setAll(ids, index -> index % dictionarySize);
        return DictionaryBlock.create(ids.length, dictionary, ids);
    }

    private static Block createDictionaryBlockWithUnorderedIds(int dictionarySize, int blockSize)
    {
        Block dictionary = createLongSequenceBlock(0, dictionarySize);
        int[] ids = new int[blockSize];
        Arrays.setAll(ids, index -> (blockSize - index) % 5);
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

    private static void testProject(Block block, Class<? extends Block> expectedResultType)
    {
        testProjectRange(block, expectedResultType, createProjection());
        testProjectList(block, expectedResultType, createProjection());
    }

    private static void testProjectFails(Block block, Class<? extends Block> expectedResultType)
    {
        assertThatThrownBy(() -> testProjectRange(block, expectedResultType, createProjection()))
                .isInstanceOf(NegativeValueException.class)
                .hasMessageContaining("value is negative");
        assertThatThrownBy(() -> testProjectList(block, expectedResultType, createProjection()))
                .isInstanceOf(NegativeValueException.class)
                .hasMessageContaining("value is negative");
    }

    private static void testProjectRange(Block block, Class<? extends Block> expectedResultType, DictionaryAwarePageProjection projection)
    {
        Block result = projection.project(null, SourcePage.create(block), SelectedPositions.positionsRange(5, 10));

        assertBlockEquals(
                BIGINT,
                result,
                block.getRegion(5, 10));
        assertThat(result).isInstanceOf(expectedResultType);
    }

    private static void testProjectList(Block block, Class<? extends Block> expectedResultType, DictionaryAwarePageProjection projection)
    {
        int[] positions = {0, 2, 4, 6, 8, 10};
        Block result = projection.project(null, SourcePage.create(block), SelectedPositions.positionsList(positions, 0, positions.length));

        assertBlockEquals(
                BIGINT,
                result,
                block.copyPositions(positions, 0, positions.length));
        assertThat(result).isInstanceOf(expectedResultType);
    }

    private static DictionaryAwarePageProjection createProjection()
    {
        return new DictionaryAwarePageProjection(
                new TestPageProjection(),
                _ -> randomDictionaryId());
    }

    private static class TestPageProjection
            implements PageProjection
    {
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
        public Block project(ConnectorSession session, SourcePage page, SelectedPositions selectedPositions)
        {
            BlockBuilder blockBuilder = BIGINT.createFixedSizeBlockBuilder(selectedPositions.size());
            Block block = page.getBlock(0);
            int offset = selectedPositions.getOffset();
            if (selectedPositions.isList()) {
                int[] positions = selectedPositions.getPositions();
                for (int index = offset; index < offset + selectedPositions.size(); index++) {
                    BIGINT.writeLong(blockBuilder, verifyPositive(BIGINT.getLong(block, positions[index])));
                }
            }
            else {
                for (int position = offset; position < offset + selectedPositions.size(); position++) {
                    BIGINT.writeLong(blockBuilder, verifyPositive(BIGINT.getLong(block, position)));
                }
            }
            return blockBuilder.build();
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
