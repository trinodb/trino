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
package io.trino.operator;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slices;
import io.trino.Session;
import io.trino.block.BlockAssertions;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.testing.TestingSession;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringSequenceBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.operator.GroupByHash.createGroupByHash;
import static io.trino.operator.GroupByHash.shouldCacheHashValue;
import static io.trino.operator.InterpretedHashGenerator.createChannelsHashGenerator;
import static io.trino.operator.UpdateMemory.NOOP;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestGroupByHash
{
    private static final int MAX_GROUP_ID = 500;
    private static final Session TEST_SESSION = TestingSession.testSessionBuilder().build();
    private static final int BIGINT_EXPECTED_REHASH = 20;
    // first rehash moves from the initial capacity to 1024 (batch size) and last hash moves to 1024 * 1024,
    // which is 1 initial rehash + 10 additional rehashes
    private static final int VARCHAR_EXPECTED_REHASH = 11;

    private enum GroupByHashType
    {
        BIGINT, FLAT;

        public GroupByHash createGroupByHash()
        {
            return createGroupByHash(100, NOOP);
        }

        public GroupByHash createGroupByHash(int expectedSize, UpdateMemory updateMemory)
        {
            return switch (this) {
                case BIGINT -> new BigintGroupByHash(expectedSize, updateMemory);
                case FLAT -> new FlatGroupByHash(
                        ImmutableList.of(BigintType.BIGINT),
                        false,
                        expectedSize,
                        true,
                        new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators())),
                        updateMemory);
            };
        }
    }

    @Test
    public void testAddPage()
    {
        for (GroupByHashType groupByHashType : GroupByHashType.values()) {
            GroupByHash groupByHash = groupByHashType.createGroupByHash();
            for (int tries = 0; tries < 2; tries++) {
                for (int value = 0; value < MAX_GROUP_ID; value++) {
                    Block block = createLongsBlock(value);
                    Page page = new Page(block);
                    for (int addValuesTries = 0; addValuesTries < 10; addValuesTries++) {
                        groupByHash.addPage(page).process();
                        assertThat(groupByHash.getGroupCount()).isEqualTo(tries == 0 ? value + 1 : MAX_GROUP_ID);

                        // add the page again using get group ids and make sure the group count didn't change
                        int[] groupIds = getGroupIds(groupByHash, page);
                        assertThat(groupByHash.getGroupCount()).isEqualTo(tries == 0 ? value + 1 : MAX_GROUP_ID);

                        // verify the first position
                        assertThat(groupIds.length).isEqualTo(1);
                        int groupId = groupIds[0];
                        assertThat(groupId).isEqualTo(value);
                    }
                }
            }
        }
    }

    @Test
    public void testRunLengthEncodedInputPage()
    {
        for (GroupByHashType groupByHashType : GroupByHashType.values()) {
            GroupByHash groupByHash = groupByHashType.createGroupByHash();
            Block block = createLongsBlock(0L);
            Page page = new Page(RunLengthEncodedBlock.create(block, 2));

            groupByHash.addPage(page).process();

            assertThat(groupByHash.getGroupCount()).isEqualTo(1);

            Work<int[]> work = groupByHash.getGroupIds(page);
            if (groupByHashType == GroupByHashType.FLAT) {
                assertThat(work).isInstanceOf(FlatGroupByHash.GetRunLengthEncodedGroupIdsWork.class);
            }
            else {
                assertThat(work).isInstanceOf(BigintGroupByHash.GetRunLengthEncodedGroupIdsWork.class);
            }
            work.process();
            int[] groupIds = work.getResult();

            assertThat(groupByHash.getGroupCount()).isEqualTo(1);
            assertThat(groupIds.length).isEqualTo(2);
            assertThat(groupIds[0]).isEqualTo(0);
            assertThat(groupIds[1]).isEqualTo(0);
        }
    }

    @Test
    public void testDictionaryInputPage()
    {
        for (GroupByHashType groupByHashType : GroupByHashType.values()) {
            GroupByHash groupByHash = groupByHashType.createGroupByHash();
            Block block = createLongsBlock(0L, 1L);
            int[] ids = {0, 0, 1, 1};
            Page page = new Page(DictionaryBlock.create(ids.length, block, ids));

            groupByHash.addPage(page).process();

            assertThat(groupByHash.getGroupCount()).isEqualTo(2);

            int[] groupIds = getGroupIds(groupByHash, page);
            assertThat(groupByHash.getGroupCount()).isEqualTo(2);
            assertThat(groupIds.length).isEqualTo(4);
            assertThat(groupIds[0]).isEqualTo(0);
            assertThat(groupIds[1]).isEqualTo(0);
            assertThat(groupIds[2]).isEqualTo(1);
            assertThat(groupIds[3]).isEqualTo(1);
        }
    }

    @Test
    public void testNullGroup()
    {
        for (GroupByHashType groupByHashType : GroupByHashType.values()) {
            GroupByHash groupByHash = groupByHashType.createGroupByHash();

            Block block = createLongsBlock(0L, null);
            Page page = new Page(block);
            // assign null a groupId (which is one since is it the second value added)
            assertThat(getGroupIds(groupByHash, page))
                    .containsExactly(0, 1);

            // Add enough values to force a rehash
            block = createLongSequenceBlock(1, 132748);
            page = new Page(block);
            groupByHash.addPage(page).process();

            block = createLongsBlock((Long) null);
            // null groupId will be 0 (as set above)
            assertThat(getGroupIds(groupByHash, new Page(block)))
                    .containsExactly(1);
        }
    }

    @Test
    public void testGetGroupIds()
    {
        for (GroupByHashType groupByHashType : GroupByHashType.values()) {
            GroupByHash groupByHash = groupByHashType.createGroupByHash();
            for (int tries = 0; tries < 2; tries++) {
                for (int value = 0; value < MAX_GROUP_ID; value++) {
                    Page page = new Page(createLongsBlock(value));
                    for (int addValuesTries = 0; addValuesTries < 10; addValuesTries++) {
                        int[] groupIds = getGroupIds(groupByHash, page);
                        assertThat(groupByHash.getGroupCount()).isEqualTo(tries == 0 ? value + 1 : MAX_GROUP_ID);
                        assertThat(groupIds.length).isEqualTo(1);
                        long groupId = groupIds[0];
                        assertThat(groupId).isEqualTo(value);
                    }
                }
            }
        }
    }

    @Test
    public void testAppendTo()
    {
        for (GroupByHashType groupByHashType : GroupByHashType.values()) {
            Block valuesBlock = createLongSequenceBlock(0, 100);
            GroupByHash groupByHash = groupByHashType.createGroupByHash();

            int[] groupIds = getGroupIds(groupByHash, new Page(valuesBlock));
            for (int i = 0; i < valuesBlock.getPositionCount(); i++) {
                assertThat(groupIds[i]).isEqualTo(i);
            }
            assertThat(groupByHash.getGroupCount()).isEqualTo(100);

            PageBuilder pageBuilder = new PageBuilder(ImmutableList.of(BIGINT));
            for (int i = 0; i < groupByHash.getGroupCount(); i++) {
                pageBuilder.declarePosition();
                groupByHash.appendValuesTo(i, pageBuilder);
            }
            Page page = pageBuilder.build();
            // Ensure that all blocks have the same positionCount
            for (int i = 0; i < page.getChannelCount(); i++) {
                assertThat(page.getBlock(i).getPositionCount()).isEqualTo(100);
            }
            assertThat(page.getPositionCount()).isEqualTo(100);
            BlockAssertions.assertBlockEquals(BIGINT, page.getBlock(0), valuesBlock);
        }
    }

    @Test
    public void testAppendToMultipleTuplesPerGroup()
    {
        for (GroupByHashType groupByHashType : GroupByHashType.values()) {
            List<Long> values = new ArrayList<>();
            for (long i = 0; i < 100; i++) {
                values.add(i % 50);
            }
            Block valuesBlock = createLongsBlock(values);

            GroupByHash groupByHash = groupByHashType.createGroupByHash();
            groupByHash.getGroupIds(new Page(valuesBlock)).process();
            assertThat(groupByHash.getGroupCount()).isEqualTo(50);

            PageBuilder pageBuilder = new PageBuilder(ImmutableList.of(BIGINT));
            for (int i = 0; i < groupByHash.getGroupCount(); i++) {
                pageBuilder.declarePosition();
                groupByHash.appendValuesTo(i, pageBuilder);
            }
            Page outputPage = pageBuilder.build();
            assertThat(outputPage.getPositionCount()).isEqualTo(50);
            BlockAssertions.assertBlockEquals(BIGINT, outputPage.getBlock(0), createLongSequenceBlock(0, 50));
        }
    }

    @Test
    public void testForceRehash()
    {
        for (GroupByHashType groupByHashType : GroupByHashType.values()) {
            // Create a page with positionCount >> expected size of groupByHash
            Block valuesBlock = createLongSequenceBlock(0, 100);

            // Create GroupByHash with tiny size
            GroupByHash groupByHash = groupByHashType.createGroupByHash(4, NOOP);
            groupByHash.getGroupIds(new Page(valuesBlock)).process();

            // Ensure that all groups are present in GroupByHash
            int groupCount = groupByHash.getGroupCount();
            for (int groupId : getGroupIds(groupByHash, new Page(valuesBlock))) {
                assertThat(groupId).isLessThan(groupCount);
            }
        }
    }

    @Test
    public void testUpdateMemoryVarchar()
    {
        Type type = VARCHAR;

        // Create a page with positionCount >> expected size of groupByHash
        Block valuesBlock = createStringSequenceBlock(0, 1_000_000);

        // Create GroupByHash with tiny size
        AtomicInteger rehashCount = new AtomicInteger();
        GroupByHash groupByHash = createGroupByHash(ImmutableList.of(type), shouldCacheHashValue(false, ImmutableList.of(type)), 1, false, new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators())), () -> {
            rehashCount.incrementAndGet();
            return true;
        });
        groupByHash.addPage(new Page(valuesBlock)).process();

        // assert we call update memory twice every time we rehash; the rehash count = log2(length / FILL_RATIO)
        assertThat(rehashCount.get()).isEqualTo(2 * VARCHAR_EXPECTED_REHASH);
    }

    @Test
    public void testUpdateMemoryBigint()
    {
        Type type = BIGINT;

        // Create a page with positionCount >> expected size of groupByHash
        Block valuesBlock = createLongSequenceBlock(0, 1_000_000);

        // Create GroupByHash with tiny size
        AtomicInteger rehashCount = new AtomicInteger();
        GroupByHash groupByHash = createGroupByHash(ImmutableList.of(type), shouldCacheHashValue(false, ImmutableList.of(type)), 1, false, new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators())), () -> {
            rehashCount.incrementAndGet();
            return true;
        });
        groupByHash.addPage(new Page(valuesBlock)).process();

        // assert we call update memory twice every time we rehash; the rehash count = log2(length / FILL_RATIO)
        assertThat(rehashCount.get()).isEqualTo(2 * BIGINT_EXPECTED_REHASH);
    }

    @Test
    public void testReleaseMemoryOnOutput()
    {
        Type type = VARCHAR;
        // values expands into multiple FlatGroupByHash fixed record groups
        Block valuesBlock = createStringSequenceBlock(0, 1_000_000);

        GroupByHash groupByHash = createGroupByHash(ImmutableList.of(type), shouldCacheHashValue(false, ImmutableList.of(type)), 10_000, false, new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators())), () -> true);
        assertThat(groupByHash.addPage(new Page(valuesBlock)).process()).isTrue();
        assertThat(groupByHash.getGroupCount()).isEqualTo(valuesBlock.getPositionCount());

        long memoryUsageAfterInput = groupByHash.getEstimatedSize();
        groupByHash.startReleasingOutput();
        // memory usage should have decreased from dropping the hash table
        long memoryUsageAfterReleasingOutput = groupByHash.getEstimatedSize();
        // single immediate release of memory for the control and groupId by hash values
        assertThat(memoryUsageAfterReleasingOutput).isLessThan(memoryUsageAfterInput);

        // no more inputs accepted after switching to releasing output
        assertThatThrownBy(() -> groupByHash.addPage(new Page(valuesBlock)).process())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("already releasing output");
        assertThatThrownBy(() -> groupByHash.startReleasingOutput())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("already releasing output");

        PageBuilder pageBuilder = new PageBuilder(ImmutableList.of(type));
        int groupId = 0;
        // FlatGroupByHash first 1024 records are within the first record group
        for (; groupId < 1024; groupId++) {
            groupByHash.appendValuesTo(groupId, pageBuilder);
            pageBuilder.declarePosition();
        }
        pageBuilder.build();
        // No memory released yet after completing the first group
        assertThat(groupByHash.getEstimatedSize()).isEqualTo(memoryUsageAfterReleasingOutput);

        groupByHash.appendValuesTo(groupId++, pageBuilder);
        pageBuilder.declarePosition();
        // Memory released
        long memoryUsageAfterFirstRelease = groupByHash.getEstimatedSize();
        assertThat(memoryUsageAfterFirstRelease).isLessThan(memoryUsageAfterReleasingOutput);
        assertThatThrownBy(() -> groupByHash.getRawHash(0))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("groupId already released");

        for (; groupId < valuesBlock.getPositionCount(); groupId++) {
            groupByHash.appendValuesTo(groupId, pageBuilder);
            pageBuilder.declarePosition();
        }
        // More memory released
        assertThat(groupByHash.getEstimatedSize()).isLessThan(memoryUsageAfterFirstRelease);
    }

    @Test
    public void testMemoryReservationYield()
    {
        // Create a page with positionCount >> expected size of groupByHash
        int length = 1_000_000;
        testMemoryReservationYield(VARCHAR, createStringSequenceBlock(0, length), length, VARCHAR_EXPECTED_REHASH);
        testMemoryReservationYield(BIGINT, createLongSequenceBlock(0, length), length, BIGINT_EXPECTED_REHASH);
    }

    private static void testMemoryReservationYield(Type type, Block valuesBlock, int length, int expectedRehash)
    {
        Page page = new Page(valuesBlock);
        AtomicInteger currentQuota = new AtomicInteger(0);
        AtomicInteger allowedQuota = new AtomicInteger(6);
        UpdateMemory updateMemory = () -> {
            if (currentQuota.get() < allowedQuota.get()) {
                currentQuota.getAndIncrement();
                return true;
            }
            return false;
        };
        int yields = 0;

        // test addPage
        GroupByHash groupByHash = createGroupByHash(ImmutableList.of(type), shouldCacheHashValue(false, ImmutableList.of(type)), 1, false, new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators())), updateMemory);
        boolean finish = false;
        Work<?> addPageWork = groupByHash.addPage(page);
        while (!finish) {
            finish = addPageWork.process();
            if (!finish) {
                assertThat(currentQuota.get()).isEqualTo(allowedQuota.get());
                // assert if we are blocked, we are going to be blocked again without changing allowedQuota
                assertThat(addPageWork.process()).isFalse();
                assertThat(currentQuota.get()).isEqualTo(allowedQuota.get());
                yields++;
                allowedQuota.getAndAdd(6);
            }
        }

        // assert there is not anything missing
        assertThat(length).isEqualTo(groupByHash.getGroupCount());
        // assert we yield for every 3 rehashes
        // currentQuota is essentially the count we have successfully rehashed multiplied by 2 (as updateMemory is called twice per rehash)
        assertThat(currentQuota.get()).isEqualTo(2 * expectedRehash);
        assertThat(currentQuota.get() / 3 / 2).isEqualTo(yields);

        // test getGroupIds
        currentQuota.set(0);
        allowedQuota.set(6);
        yields = 0;
        groupByHash = createGroupByHash(ImmutableList.of(type), shouldCacheHashValue(false, ImmutableList.of(type)), 1, false, new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators())), updateMemory);

        finish = false;
        Work<int[]> getGroupIdsWork = groupByHash.getGroupIds(page);
        while (!finish) {
            finish = getGroupIdsWork.process();
            if (!finish) {
                assertThat(currentQuota.get()).isEqualTo(allowedQuota.get());
                // assert if we are blocked, we are going to be blocked again without changing allowedQuota
                assertThat(getGroupIdsWork.process()).isFalse();
                assertThat(currentQuota.get()).isEqualTo(allowedQuota.get());
                yields++;
                allowedQuota.getAndAdd(6);
            }
        }
        // assert there is not anything missing
        assertThat(length).isEqualTo(groupByHash.getGroupCount());
        assertThat(length).isEqualTo(getGroupIdsWork.getResult().length);
        // rehash count is the same as above
        assertThat(currentQuota.get()).isEqualTo(2 * expectedRehash);
        assertThat(currentQuota.get() / 3 / 2).isEqualTo(yields);
    }

    @Test
    public void testInputChargedUntilHashIsDone()
    {
        // a small region shares, and so retains, its block's whole backing array
        Page page = new Page(createLongSequenceBlock(0, 1_000_000).getRegion(0, 10_000));
        Page compactPage = new Page(page.getBlock(0).copyRegion(0, page.getPositionCount()));
        for (GroupByHashType groupByHashType : GroupByHashType.values()) {
            var compactAdded = groupByHashType.createGroupByHash(1, NOOP);
            assertThat(compactAdded.addPage(compactPage).process()).isTrue();

            var added = measurePageCharges(groupByHashType, page, false);
            var compact = measurePageCharges(groupByHashType, compactPage, false);
            var groupIds = measurePageCharges(groupByHashType, page, true);

            // while it waits, the hash is charged for the page and, when requested, for the group ids it will return
            assertThat(added.whileWaiting() - compact.whileWaiting()).isEqualTo(page.getRetainedSizeInBytes() - compactPage.getRetainedSizeInBytes());
            assertThat(groupIds.whileWaiting() - added.whileWaiting()).isEqualTo(sizeOfIntArray(page.getPositionCount()));

            // once the caller has the group ids, or the page is added, the hash is charged only for what it keeps
            assertThat(added.whenDone()).isEqualTo(compactAdded.getEstimatedSize());
            assertThat(groupIds.whenDone()).isEqualTo(compactAdded.getEstimatedSize());
        }
    }

    @Test
    public void testRefusedGrowthReleasedWithOutput()
    {
        // FlatGroupByHash checks capacity before inserting, so only the bigint hash can finish a page after a refused growth
        GroupByHash groupByHash = new BigintGroupByHash(1, () -> false);
        long emptySize = groupByHash.getEstimatedSize();

        // the first value reaches maxFill, which asks to grow and is refused, but the page is done
        Work<int[]> work = groupByHash.getGroupIds(new Page(RunLengthEncodedBlock.create(createLongsBlock(42L), 10_000)));
        assertThat(work.process()).isTrue();
        work.getResult();
        assertThat(groupByHash.getEstimatedSize()).isGreaterThan(emptySize);

        // a hash releasing its output no longer grows, so it is charged only for what it keeps
        groupByHash.startReleasingOutput();
        assertThat(groupByHash.getEstimatedSize()).isEqualTo(emptySize);
    }

    @Test
    public void testDictionaryChargedOnce()
    {
        Block backingBlock = createLongSequenceBlock(0, 1_000_000);
        Block compactDictionary = createLongSequenceBlock(0, 1_000);
        // a small region shares, and so retains, its block's whole backing array
        Block largeDictionary = backingBlock.getRegion(0, 1_000);
        // the same backing block, with dictionary entries the page does not use
        Block widerDictionary = backingBlock.getRegion(0, 2_000);
        long dictionarySizeDifference = largeDictionary.getRetainedSizeInBytes() - compactDictionary.getRetainedSizeInBytes();
        int[] ids = IntStream.range(0, 1_000).toArray();
        for (GroupByHashType groupByHashType : GroupByHashType.values()) {
            PageCharges compact = measurePageCharges(groupByHashType, new Page(DictionaryBlock.create(ids.length, compactDictionary, ids)), true);
            PageCharges large = measurePageCharges(groupByHashType, new Page(DictionaryBlock.create(ids.length, largeDictionary, ids)), true);
            PageCharges wider = measurePageCharges(groupByHashType, new Page(DictionaryBlock.create(ids.length, widerDictionary, ids)), true);

            // while waiting, the dictionary is charged once: the page in progress excludes the dictionary the look-back holds
            assertThat(large.whileWaiting() - compact.whileWaiting()).isEqualTo(dictionarySizeDifference);
            // the hash keeps the dictionary of the page to look up later pages that share it
            assertThat(large.whenDone() - compact.whenDone()).isEqualTo(dictionarySizeDifference);
            // along with a group id slot for every dictionary entry
            assertThat(wider.whenDone() - large.whenDone()).isEqualTo(sizeOfIntArray(2_000) - sizeOfIntArray(1_000));
        }
    }

    private static PageCharges measurePageCharges(GroupByHashType groupByHashType, Page page, boolean getGroupIds)
    {
        var memoryAvailable = new AtomicBoolean();
        var groupByHash = groupByHashType.createGroupByHash(1, memoryAvailable::get);

        // the page outgrows the table, which reports its size and waits for memory
        Work<?> work = getGroupIds ? groupByHash.getGroupIds(page) : groupByHash.addPage(page);
        assertThat(work.process()).isFalse();
        long whileWaiting = groupByHash.getEstimatedSize();

        memoryAvailable.set(true);
        assertThat(work.process()).isTrue();
        if (getGroupIds) {
            work.getResult();
        }
        return new PageCharges(whileWaiting, groupByHash.getEstimatedSize());
    }

    private record PageCharges(long whileWaiting, long whenDone) {}

    @Test
    public void testEncodedInputReleasedWhenDone()
    {
        Block dictionary = createLongSequenceBlock(0, 10);
        // each large block retains a backing array its rows do not use
        Block largeRle = RunLengthEncodedBlock.create(createLongSequenceBlock(0, 1_000_000).getRegion(0, 1), 10_000);
        Block compactRle = RunLengthEncodedBlock.create(createLongsBlock(0L), 10_000);
        Block largeIds = DictionaryBlock.create(10_000, dictionary, new int[1_000_000]);
        Block compactIds = DictionaryBlock.create(10_000, dictionary, new int[10_000]);
        for (boolean getGroupIds : new boolean[] {false, true}) {
            // run-length encoded, dictionary, and low-cardinality dictionary pages
            assertReleasedWhenDone(new Page(largeRle), new Page(compactRle), getGroupIds);
            assertReleasedWhenDone(new Page(largeIds), new Page(compactIds), getGroupIds);
            assertReleasedWhenDone(new Page(largeIds, largeRle), new Page(compactIds, compactRle), getGroupIds);
        }
    }

    private static void assertReleasedWhenDone(Page page, Page compactPage, boolean getGroupIds)
    {
        assertThat(estimatedSizeWhenDone(page, getGroupIds)).isEqualTo(estimatedSizeWhenDone(compactPage, getGroupIds));
    }

    private static long estimatedSizeWhenDone(Page page, boolean getGroupIds)
    {
        GroupByHash groupByHash = new FlatGroupByHash(
                ImmutableList.copyOf(nCopies(page.getChannelCount(), BIGINT)),
                false,
                1,
                true,
                new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators())),
                NOOP);
        if (getGroupIds) {
            Work<int[]> work = groupByHash.getGroupIds(page);
            assertThat(work.process()).isTrue();
            work.getResult();
        }
        else {
            assertThat(groupByHash.addPage(page).process()).isTrue();
        }
        return groupByHash.getEstimatedSize();
    }

    @Test
    public void testMemoryReservationYieldWithDictionary()
    {
        for (GroupByHashType groupByHashType : GroupByHashType.values()) {
            // Create a page with positionCount >> expected size of groupByHash
            int dictionaryLength = 10_000;
            int length = 2_000_000;
            int[] ids = IntStream.range(0, dictionaryLength).toArray();
            Block valuesBlock = DictionaryBlock.create(dictionaryLength, createLongSequenceBlock(0, length), ids);
            Page page = new Page(valuesBlock);
            AtomicInteger currentQuota = new AtomicInteger(0);
            AtomicInteger allowedQuota = new AtomicInteger(6);
            UpdateMemory updateMemory = () -> {
                if (currentQuota.get() < allowedQuota.get()) {
                    currentQuota.getAndIncrement();
                    return true;
                }
                return false;
            };
            int yields = 0;

            // test addPage
            GroupByHash groupByHash = groupByHashType.createGroupByHash(1, updateMemory);

            boolean finish = false;
            Work<?> addPageWork = groupByHash.addPage(page);
            while (!finish) {
                finish = addPageWork.process();
                if (!finish) {
                    assertThat(currentQuota.get()).isEqualTo(allowedQuota.get());
                    // assert if we are blocked, we are going to be blocked again without changing allowedQuota
                    assertThat(addPageWork.process()).isFalse();
                    assertThat(currentQuota.get()).isEqualTo(allowedQuota.get());
                    yields++;
                    allowedQuota.getAndAdd(6);
                }
            }

            // assert there is not anything missing
            assertThat(dictionaryLength).isEqualTo(groupByHash.getGroupCount());
            // assert we yield for every 3 rehashes
            // currentQuota is essentially the count we have successfully rehashed multiplied by 2 (as updateMemory is called twice per rehash)
            // the rehash count is 10 = log(1_000 / 0.75)
            assertThat(currentQuota.get()).isEqualTo(2 * (groupByHashType == GroupByHashType.FLAT ? 10 : 13));
            assertThat(currentQuota.get() / 3 / 2).isEqualTo(yields);

            // test getGroupIds
            currentQuota.set(0);
            allowedQuota.set(6);
            yields = 0;
            groupByHash = groupByHashType.createGroupByHash(1, updateMemory);

            finish = false;
            Work<int[]> getGroupIdsWork = groupByHash.getGroupIds(page);
            while (!finish) {
                finish = getGroupIdsWork.process();
                if (!finish) {
                    assertThat(currentQuota.get()).isEqualTo(allowedQuota.get());
                    // assert if we are blocked, we are going to be blocked again without changing allowedQuota
                    assertThat(getGroupIdsWork.process()).isFalse();
                    assertThat(currentQuota.get()).isEqualTo(allowedQuota.get());
                    yields++;
                    allowedQuota.getAndAdd(6);
                }
            }

            // assert there is not anything missing
            assertThat(dictionaryLength).isEqualTo(groupByHash.getGroupCount());
            assertThat(dictionaryLength).isEqualTo(getGroupIdsWork.getResult().length);
            // assert we yield for every 3 rehashes
            // currentQuota is essentially the count we have successfully rehashed multiplied by 2 (as updateMemory is called twice per rehash)
            // the rehash count is 10 = log2(1_000 / 0.75)
            assertThat(currentQuota.get()).isEqualTo(2 * (groupByHashType == GroupByHashType.FLAT ? 10 : 13));
            assertThat(currentQuota.get() / 3 / 2).isEqualTo(yields);
        }
    }

    @Test
    public void testLowCardinalityDictionariesAddPage()
    {
        GroupByHash groupByHash = createGroupByHash(
                TEST_SESSION,
                ImmutableList.of(BIGINT, BIGINT, BIGINT),
                false,
                100,
                new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators())),
                NOOP);
        Block firstBlock = BlockAssertions.createLongDictionaryBlock(0, 1000, 10);
        Block secondBlock = BlockAssertions.createLongDictionaryBlock(0, 1000, 10);
        Block rleBlock = BlockAssertions.createRepeatedValuesBlock(0, 1000);
        Page page = new Page(firstBlock, secondBlock, rleBlock);

        Work<?> work = groupByHash.addPage(page);
        assertThat(work).isInstanceOf(FlatGroupByHash.AddLowCardinalityDictionaryPageWork.class);
        work.process();
        assertThat(groupByHash.getGroupCount()).isEqualTo(10); // Blocks are identical so only 10 distinct groups

        firstBlock = BlockAssertions.createLongDictionaryBlock(10, 1000, 5);
        secondBlock = BlockAssertions.createLongDictionaryBlock(10, 1000, 7);
        page = new Page(firstBlock, secondBlock, rleBlock);

        groupByHash.addPage(page).process();
        assertThat(groupByHash.getGroupCount()).isEqualTo(45); // Old 10 groups and 35 new
    }

    @Test
    public void testLowCardinalityDictionariesGetGroupIds()
    {
        // Compare group ids results from page with dictionaries and RLE (processed via low cardinality work) and the same page processed normally
        GroupByHash groupByHash = createGroupByHash(
                TEST_SESSION,
                ImmutableList.of(BIGINT, BIGINT, BIGINT, BIGINT, BIGINT),
                false,
                100,
                new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators())),
                NOOP);

        GroupByHash lowCardinalityGroupByHash = createGroupByHash(
                TEST_SESSION,
                ImmutableList.of(BIGINT, BIGINT, BIGINT, BIGINT, BIGINT),
                false,
                100,
                new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators())),
                NOOP);
        Block rleBlock = BlockAssertions.createRepeatedValuesBlock(0, 100);
        Block flatSameValueBlock = new LongArrayBlock(100, Optional.empty(), new long[100]);
        Block block1 = BlockAssertions.createLongDictionaryBlock(0, 100, 2);
        Block block2 = BlockAssertions.createLongDictionaryBlock(0, 100, 2);
        Block block3 = BlockAssertions.createLongDictionaryBlock(0, 100, 2);
        Block block4 = BlockAssertions.createLongDictionaryBlock(0, 100, 3);
        // The 24 possible dictionary combinations are within the low cardinality threshold

        Page lowCardinalityPage = new Page(block1, block2, block3, block4, rleBlock);
        Page page = new Page(block1, block2, block3, block4, flatSameValueBlock);

        Work<int[]> lowCardinalityWork = lowCardinalityGroupByHash.getGroupIds(lowCardinalityPage);
        assertThat(lowCardinalityWork).isInstanceOf(FlatGroupByHash.GetLowCardinalityDictionaryGroupIdsWork.class);
        Work<int[]> work = groupByHash.getGroupIds(page);
        assertThat(work).isInstanceOf(FlatGroupByHash.GetNonDictionaryGroupIdsWork.class);

        lowCardinalityWork.process();
        work.process();

        assertThat(lowCardinalityGroupByHash.getGroupCount()).isEqualTo(groupByHash.getGroupCount());
        int[] lowCardinalityResults = lowCardinalityWork.getResult();
        int[] results = work.getResult();
        assertThat(lowCardinalityResults).isEqualTo(results);
    }

    @Test
    public void testLowCardinalityDictionariesProperGroupIdOrder()
    {
        GroupByHash groupByHash = createGroupByHash(
                TEST_SESSION,
                ImmutableList.of(BIGINT, BIGINT),
                false,
                100,
                new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators())),
                NOOP);

        Block dictionary = new LongArrayBlock(2, Optional.empty(), new long[] {0, 1});
        int[] ids = new int[32];
        for (int i = 0; i < 16; i++) {
            ids[i] = 1;
        }
        Block block1 = DictionaryBlock.create(ids.length, dictionary, ids);
        Block block2 = DictionaryBlock.create(ids.length, dictionary, ids);

        Page page = new Page(block1, block2);

        Work<int[]> work = groupByHash.getGroupIds(page);
        assertThat(work).isInstanceOf(FlatGroupByHash.GetLowCardinalityDictionaryGroupIdsWork.class);

        work.process();
        int[] results = work.getResult();
        // Records with group id '0' should come before '1' despite being at the end of the block
        for (int i = 0; i < 16; i++) {
            assertThat(results[i]).isEqualTo(0);
        }
        for (int i = 16; i < 32; i++) {
            assertThat(results[i]).isEqualTo(1);
        }
    }

    @Test
    public void testProperWorkTypesSelected()
    {
        Block bigintBlock = createLongsBlock(1, 2, 3, 4, 5, 6, 7, 8);
        Block bigintDictionaryBlock = BlockAssertions.createLongDictionaryBlock(0, 16, 2);
        Block bigintRleBlock = BlockAssertions.createRepeatedValuesBlock(42, 8);
        Block varcharBlock = BlockAssertions.createStringsBlock("1", "2", "3", "4", "5", "6", "7", "8");
        Block varcharDictionaryBlock = BlockAssertions.createStringDictionaryBlock(1, 16, 2);
        Block varcharRleBlock = RunLengthEncodedBlock.create(new VariableWidthBlock(1, Slices.EMPTY_SLICE, new int[] {0, 1}, Optional.empty()), 8);
        Block bigintBigDictionaryBlock = BlockAssertions.createLongDictionaryBlock(1, 16, 1000);
        Block bigintSmallDictionaryBlock = BlockAssertions.createLongDictionaryBlock(1, 500000, 2);
        Block bigintHugeDictionaryBlock = BlockAssertions.createLongDictionaryBlock(1, 500000, 66000); // Above Short.MAX_VALUE

        Page singleBigintPage = new Page(bigintBlock);
        assertGroupByHashWork(singleBigintPage, ImmutableList.of(BIGINT), BigintGroupByHash.GetGroupIdsWork.class);
        Page singleBigintDictionaryPage = new Page(bigintDictionaryBlock);
        assertGroupByHashWork(singleBigintDictionaryPage, ImmutableList.of(BIGINT), BigintGroupByHash.GetDictionaryGroupIdsWork.class);
        Page singleBigintRlePage = new Page(bigintRleBlock);
        assertGroupByHashWork(singleBigintRlePage, ImmutableList.of(BIGINT), BigintGroupByHash.GetRunLengthEncodedGroupIdsWork.class);
        Page singleVarcharPage = new Page(varcharBlock);
        assertGroupByHashWork(singleVarcharPage, ImmutableList.of(VARCHAR), FlatGroupByHash.GetNonDictionaryGroupIdsWork.class);
        Page singleVarcharDictionaryPage = new Page(varcharDictionaryBlock);
        assertGroupByHashWork(singleVarcharDictionaryPage, ImmutableList.of(VARCHAR), FlatGroupByHash.GetDictionaryGroupIdsWork.class);
        Page singleVarcharRlePage = new Page(varcharRleBlock);
        assertGroupByHashWork(singleVarcharRlePage, ImmutableList.of(VARCHAR), FlatGroupByHash.GetRunLengthEncodedGroupIdsWork.class);

        Page lowCardinalityDictionaryPage = new Page(bigintDictionaryBlock, varcharDictionaryBlock);
        assertGroupByHashWork(lowCardinalityDictionaryPage, ImmutableList.of(BIGINT, VARCHAR), FlatGroupByHash.GetLowCardinalityDictionaryGroupIdsWork.class);
        Page lowCardinalityDictionaryAndRlePage = new Page(BlockAssertions.createRepeatedValuesBlock(42, 16), varcharDictionaryBlock);
        assertGroupByHashWork(lowCardinalityDictionaryAndRlePage, ImmutableList.of(BIGINT, VARCHAR), FlatGroupByHash.GetLowCardinalityDictionaryGroupIdsWork.class);
        Page highCardinalityDictionaryPage = new Page(bigintDictionaryBlock, bigintBigDictionaryBlock);
        assertGroupByHashWork(highCardinalityDictionaryPage, ImmutableList.of(BIGINT, VARCHAR), FlatGroupByHash.GetNonDictionaryGroupIdsWork.class);

        // Cardinality above Short.MAX_VALUE
        Page lowCardinalityHugeDictionaryPage = new Page(bigintSmallDictionaryBlock, bigintHugeDictionaryBlock);
        assertGroupByHashWork(lowCardinalityHugeDictionaryPage, ImmutableList.of(BIGINT, BIGINT), FlatGroupByHash.GetNonDictionaryGroupIdsWork.class);
    }

    @Test
    public void testCarriedHash()
    {
        // more rows than a hash batch, with null keys, into hashes that grow as they go
        List<Type> types = ImmutableList.of(VARCHAR, BIGINT);
        int positionCount = 3000;
        Page page = new Page(
                createStringsBlock(IntStream.range(0, positionCount)
                        .mapToObj(position -> position % 7 == 0 ? null : String.valueOf(position % 1000))
                        .toList()),
                createLongsBlock(IntStream.range(0, positionCount)
                        .mapToObj(position -> position % 11 == 0 ? null : (long) (position % 3))
                        .toList()));
        Page carriedPage = page.appendColumn(carriedHashes(types, page));

        GroupByHash groupByHash = createFlatGroupByHash(types, false);
        GroupByHash carriedGroupByHash = createFlatGroupByHash(types, true);

        groupByHash.addPage(page.getRegion(0, 2000)).process();
        carriedGroupByHash.addPage(carriedPage.getRegion(0, 2000)).process();
        assertThat(carriedGroupByHash.getGroupCount()).isEqualTo(groupByHash.getGroupCount());

        assertThat(getGroupIds(carriedGroupByHash, carriedPage.getRegion(1000, 2000))).isEqualTo(getGroupIds(groupByHash, page.getRegion(1000, 2000)));
        assertThat(carriedGroupByHash.getGroupCount()).isEqualTo(groupByHash.getGroupCount());
    }

    @Test
    public void testSkippedCarriedHash()
    {
        // a page whose hashes the exchange skipped falls back to hashing the keys
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR);
        Page page = new Page(
                BlockAssertions.createLongDictionaryBlock(0, 2000, 1000),
                BlockAssertions.createStringDictionaryBlock(0, 2000, 1000));
        Page skippedPage = page.appendColumn(RunLengthEncodedBlock.create(BIGINT, null, page.getPositionCount()));
        Page carriedPage = page.appendColumn(carriedHashes(types, page));

        GroupByHash groupByHash = createFlatGroupByHash(types, false);
        GroupByHash carriedGroupByHash = createFlatGroupByHash(types, true);

        Work<int[]> work = carriedGroupByHash.getGroupIds(skippedPage);
        assertThat(work).isInstanceOf(FlatGroupByHash.GetNonDictionaryGroupIdsWork.class);
        work.process();
        assertThat(work.getResult()).isEqualTo(getGroupIds(groupByHash, page));

        // the same keys with their hashes find the same groups
        assertThat(getGroupIds(carriedGroupByHash, carriedPage)).isEqualTo(getGroupIds(groupByHash, page));
        assertThat(carriedGroupByHash.getGroupCount()).isEqualTo(groupByHash.getGroupCount());

        // adding the page without its hashes makes the same groups, which its carried hashes find again
        GroupByHash addedGroupByHash = createFlatGroupByHash(types, true);
        Work<?> addWork = addedGroupByHash.addPage(skippedPage);
        assertThat(addWork).isInstanceOf(FlatGroupByHash.AddNonDictionaryPageWork.class);
        addWork.process();
        assertThat(addedGroupByHash.getGroupCount()).isEqualTo(groupByHash.getGroupCount());
        assertThat(getGroupIds(addedGroupByHash, carriedPage)).isEqualTo(getGroupIds(groupByHash, page));
        assertThat(addedGroupByHash.getGroupCount()).isEqualTo(groupByHash.getGroupCount());
    }

    private static GroupByHash createFlatGroupByHash(List<Type> types, boolean carriedHash)
    {
        return new FlatGroupByHash(types, false, carriedHash, 1, true, new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators())), NOOP);
    }

    private static Block carriedHashes(List<Type> types, Page page)
    {
        // the hashes the local exchange computes to partition the page
        long[] hashes = new long[page.getPositionCount()];
        createChannelsHashGenerator(types, IntStream.range(0, types.size()).toArray(), new NullSafeHashCompiler(new TypeOperators()))
                .hash(page, 0, page.getPositionCount(), hashes);
        return new LongArrayBlock(hashes.length, Optional.empty(), hashes);
    }

    private static void assertGroupByHashWork(Page page, List<Type> types, Class<?> clazz)
    {
        GroupByHash groupByHash = createGroupByHash(types, shouldCacheHashValue(false, types), 100, true, new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators())), NOOP);
        Work<int[]> work = groupByHash.getGroupIds(page);
        // Compare by name since classes are private
        assertThat(work).isInstanceOf(clazz);
    }

    private static int[] getGroupIds(GroupByHash groupByHash, Page page)
    {
        Work<int[]> work = groupByHash.getGroupIds(page);
        work.process();
        int[] groupIds = work.getResult();
        return groupIds;
    }
}
