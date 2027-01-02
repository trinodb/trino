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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.Session;
import io.trino.block.BlockAssertions;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.PageIndexer;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.DictionaryId;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShreddedVariantNode;
import io.trino.spi.block.ShreddedVariantNode.ArrayNode;
import io.trino.spi.block.ShreddedVariantNode.ObjectNode;
import io.trino.spi.block.ShreddedVariantNode.PrimitiveNode;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.block.VariantShreddingSchema.ArraySchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.Variant;
import io.trino.testing.TestingSession;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfCharArray;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SystemSessionProperties.DICTIONARY_AGGREGATION;
import static io.trino.block.BlockAssertions.createIntsBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createSlicesBlock;
import static io.trino.block.BlockAssertions.createStringSequenceBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.block.BlockAssertions.createTypedLongsBlock;
import static io.trino.block.ShreddedVariantTesting.assertNotConvertedAndConvert;
import static io.trino.block.ShreddedVariantTesting.createVariantBlock;
import static io.trino.block.ShreddedVariantTesting.shred;
import static io.trino.operator.GroupByHash.createGroupByHash;
import static io.trino.operator.GroupByHash.shouldCacheHashValue;
import static io.trino.operator.InterpretedHashGenerator.createPagePrefixHashGenerator;
import static io.trino.operator.UpdateMemory.NOOP;
import static io.trino.spi.block.DictionaryId.randomDictionaryId;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.spi.variant.Metadata.EMPTY_METADATA_SLICE;
import static java.lang.Math.clamp;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Collections.nCopies;
import static java.util.Collections.singletonList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestGroupByHash
{
    private static final int MAX_GROUP_ID = 500;
    private static final Session TEST_SESSION = TestingSession.testSessionBuilder().build();
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final NullSafeHashCompiler NULL_SAFE_HASH_COMPILER = new NullSafeHashCompiler(TYPE_OPERATORS);
    private static final FlatHashStrategyCompiler HASH_STRATEGY_COMPILER = new FlatHashStrategyCompiler(TYPE_OPERATORS, NULL_SAFE_HASH_COMPILER);
    // the reservations to group 1,000,000 integers that are far apart: one for the first hash table, which has 2048 slots and replaces
    // the dense table at the first key, and 10 to double it until it has 2048 * 1024 slots
    private static final int LONG_EXPECTED_REHASH = 11;
    // to group 60,000 consecutive integers, only the array of keys in the order of their group ids grows, from 1024 to 65,536
    private static final int DENSE_LONG_EXPECTED_REHASH = 7;
    // the first rehash moves from the initial capacity to 2048, which has room for a batch of 1024, and the last one moves
    // to 2048 * 1024, which is 1 initial rehash + 10 additional rehashes
    private static final int VARCHAR_EXPECTED_REHASH = 11;

    // every type that LongGroupByHash supports, with its smallest and largest value
    private static final List<LongKeyType> LONG_KEY_TYPES = ImmutableList.of(
            new LongKeyType(BIGINT, Long.MIN_VALUE, Long.MAX_VALUE),
            new LongKeyType(INTEGER, Integer.MIN_VALUE, Integer.MAX_VALUE),
            new LongKeyType(SMALLINT, Short.MIN_VALUE, Short.MAX_VALUE),
            new LongKeyType(TINYINT, Byte.MIN_VALUE, Byte.MAX_VALUE),
            new LongKeyType(DATE, Integer.MIN_VALUE, Integer.MAX_VALUE),
            new LongKeyType(createDecimalType(18, 2), -999_999_999_999_999_999L, 999_999_999_999_999_999L));

    private record LongKeyType(Type type, long minValue, long maxValue) {}

    private enum GroupByHashType
    {
        /**
         * LongGroupByHash with consecutive keys, which stay in its dense table
         */
        DENSE,
        /**
         * LongGroupByHash with keys so far apart that the second one replaces the dense table with a hash table
         */
        HASH,
        FLAT;

        /**
         * Creates a block with a different key for each value.
         */
        public Block createKeys(Long... values)
        {
            return createLongsBlock(Arrays.stream(values)
                    .map(value -> value == null || this != HASH ? value : (Long) (value * 1_000_003))
                    .toArray(Long[]::new));
        }

        public Block createKeySequence(int start, int end)
        {
            return createKeys(LongStream.range(start, end).boxed().toArray(Long[]::new));
        }

        public GroupByHash createGroupByHash()
        {
            return createGroupByHash(100, NOOP);
        }

        public GroupByHash createGroupByHash(int expectedSize, UpdateMemory updateMemory)
        {
            return switch (this) {
                case DENSE, HASH -> new LongGroupByHash(BIGINT, expectedSize, true, updateMemory);
                case FLAT -> new FlatGroupByHash(
                        ImmutableList.of(BIGINT),
                        false,
                        expectedSize,
                        true,
                        HASH_STRATEGY_COMPILER,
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
                    Block block = groupByHashType.createKeys((long) value);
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
            for (int value = 0; value < 3; value++) {
                Block block = groupByHashType.createKeys((long) value);
                Page page = new Page(RunLengthEncodedBlock.create(block, 2));

                groupByHash.addPage(page).process();

                assertThat(groupByHash.getGroupCount()).isEqualTo(value + 1);

                Work<int[]> work = groupByHash.getGroupIds(page);
                if (groupByHashType == GroupByHashType.FLAT) {
                    assertThat(work).isInstanceOf(FlatGroupByHash.GetRunLengthEncodedGroupIdsWork.class);
                }
                else {
                    assertThat(work).isInstanceOf(LongGroupByHash.GetRunLengthEncodedGroupIdsWork.class);
                }
                work.process();
                int[] groupIds = work.getResult();

                assertThat(groupByHash.getGroupCount()).isEqualTo(value + 1);
                assertThat(groupIds.length).isEqualTo(2);
                assertThat(groupIds[0]).isEqualTo(value);
                assertThat(groupIds[1]).isEqualTo(value);
            }
        }
    }

    @Test
    public void testDictionaryInputPage()
    {
        for (GroupByHashType groupByHashType : GroupByHashType.values()) {
            GroupByHash groupByHash = groupByHashType.createGroupByHash();
            Block block = groupByHashType.createKeys(0L, 1L);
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

            Block block = groupByHashType.createKeys(0L, null);
            Page page = new Page(block);
            // assign null a groupId (which is one since is it the second value added)
            assertThat(getGroupIds(groupByHash, page))
                    .containsExactly(0, 1);

            // Add enough values to force a rehash
            block = groupByHashType.createKeySequence(1, 132748);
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
                    Page page = new Page(groupByHashType.createKeys((long) value));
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
    public void testGetExistingGroupIds()
    {
        for (GroupByHashType groupByHashType : GroupByHashType.values()) {
            GroupByHash groupByHash = groupByHashType.createGroupByHash();
            Block keys = groupByHashType.createKeys(2L, 0L, 3L, null, 1_000_000L, -1_000_000L);
            Page page = new Page(keys);
            assertThat(groupByHash.getExistingGroupIds(page)).containsExactly(-1, -1, -1, -1, -1, -1);

            // the dictionary look-back has not seen the other entries
            groupByHash.addPage(new Page(DictionaryBlock.create(2, keys, new int[] {2, 0}))).process();
            // neither an absent key near the others nor one far from them has a group, and nor does null yet
            assertThat(groupByHash.getExistingGroupIds(page)).containsExactly(1, -1, 0, -1, -1, -1);
            groupByHash.addPage(new Page(DictionaryBlock.create(2, keys, new int[] {3, 3}))).process();
            assertThat(groupByHash.getExistingGroupIds(page)).containsExactly(1, -1, 0, 2, -1, -1);

            assertThat(groupByHash.getExistingGroupIds(new Page(DictionaryBlock.create(5, keys, new int[] {3, 1, 0, 0, 5})))).containsExactly(2, -1, 1, 1, -1);
            assertThat(groupByHash.getExistingGroupIds(new Page(RunLengthEncodedBlock.create(keys.getSingleValueBlock(0), 2)))).containsExactly(1, 1);
            assertThat(groupByHash.getExistingGroupIds(new Page(RunLengthEncodedBlock.create(keys.getSingleValueBlock(1), 2)))).containsExactly(-1, -1);
            assertThat(groupByHash.getExistingGroupIds(new Page(keys.getRegion(0, 0)))).isEmpty();
            assertThat(groupByHash.getGroupCount()).isEqualTo(3);
        }

        // several keys, which the dense combination lookup finds while adding
        FlatGroupByHash twoKeys = createTwoKeyGroupByHash();
        twoKeys.addPage(new Page(createIntsBlock(1, 2), createLongsBlock(10L, null))).process();
        assertThat(twoKeys.getExistingGroupIds(new Page(createIntsBlock(2, 1, 1), createLongsBlock(null, 10L, 20L)))).containsExactly(1, 0, -1);
        assertThat(twoKeys.getGroupCount()).isEqualTo(2);
    }

    @Test
    public void testExistingGroupWithoutChannels()
    {
        GroupByHash groupByHash = new NoChannelGroupByHash();
        Page page = new Page(3);
        assertThat(groupByHash.getExistingGroupIds(page)).containsExactly(-1, -1, -1);
        assertThat(groupByHash.getGroupCount()).isEqualTo(0);

        groupByHash.addPage(page).process();
        assertThat(groupByHash.getExistingGroupIds(page)).containsExactly(0, 0, 0);
        assertThat(groupByHash.getGroupCount()).isEqualTo(1);
    }

    @Test
    public void testAppendTo()
    {
        for (GroupByHashType groupByHashType : GroupByHashType.values()) {
            Block valuesBlock = groupByHashType.createKeySequence(0, 100);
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
            Block valuesBlock = groupByHashType.createKeys(values.toArray(Long[]::new));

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
            BlockAssertions.assertBlockEquals(BIGINT, outputPage.getBlock(0), groupByHashType.createKeySequence(0, 50));
        }
    }

    @Test
    public void testLongKeyTypes()
    {
        LONG_KEY_TYPES.forEach(keyType -> assertLongKeyType(keyType.type(), keyType.minValue(), keyType.maxValue()));

        for (Type type : ImmutableList.of(createDecimalType(19, 2), DOUBLE, REAL)) {
            assertThatThrownBy(() -> new LongGroupByHash(type, 1, false, NOOP))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Unsupported type: " + type);
        }
    }

    private static void assertLongKeyType(Type type, long minValue, long maxValue)
    {
        // small ranges around zero and at both ends of the type, which grow to both sides, or away from the end
        for (long center : new long[] {0, minValue, maxValue}) {
            Set<Long> values = new LinkedHashSet<>();
            for (int distance = 0; distance <= 2_000; distance++) {
                if (center >= minValue + distance) {
                    values.add(center - distance);
                }
                if (center <= maxValue - distance) {
                    values.add(center + distance);
                }
            }
            assertLongKeys(type, values);
        }

        Set<Long> values = new LinkedHashSet<>(ImmutableList.of(0L, minValue, maxValue));
        for (long i = 1; i <= 2_000; i++) {
            // multiples of 2^40 differ only in bits that a weak hash ignores
            LongStream.of(i, -i, i << 40)
                    .filter(value -> value >= minValue && value <= maxValue)
                    .forEach(values::add);
        }
        assertLongKeys(type, values);

        // the smallest key does not follow the largest one
        GroupByHash groupByHash = createLongGroupByHash(type);
        assertThat(getGroupIds(groupByHash, new Page(createTypedLongsBlock(type, maxValue)))).containsExactly(0);
        assertThat(getGroupIds(groupByHash, new Page(createTypedLongsBlock(type, minValue)))).containsExactly(1);
        assertThat(getGroupIds(groupByHash, new Page(createTypedLongsBlock(type, 0L, minValue, maxValue)))).containsExactly(2, 1, 0);
    }

    private static void assertLongKeys(Type type, Set<Long> values)
    {
        BlockBuilder blockBuilder = type.createBlockBuilder(null, values.size() + 2);
        // the keys are regions of larger blocks, so they do not start at the beginning of the array
        type.writeLong(blockBuilder, 1);
        values.forEach(value -> type.writeLong(blockBuilder, value));
        ValueBlock nonNullKeys = blockBuilder.buildValueBlock().getRegion(1, values.size());
        assertThat(nonNullKeys.getValidityBitmap()).isEmpty();
        // null is a different group than zero
        blockBuilder.appendNull();
        Block keys = blockBuilder.build().getRegion(1, values.size() + 1);
        int keyCount = keys.getPositionCount();
        int[] expectedGroupIds = IntStream.range(0, keyCount).toArray();

        GroupByHash groupByHash = createLongGroupByHash(type);

        // group ids are assigned in the order the keys are first seen, and do not change as the table grows
        int half = keyCount / 2;
        assertThat(getGroupIds(groupByHash, new Page(keys.getRegion(0, half)))).isEqualTo(Arrays.copyOf(expectedGroupIds, half));
        int initialCapacity = groupByHash.getCapacity();
        GroupByHash copy = groupByHash.copy();
        assertThat(getGroupIds(groupByHash, new Page(keys.getRegion(half, keyCount - half)))).isEqualTo(Arrays.copyOfRange(expectedGroupIds, half, keyCount));
        assertThat(getGroupIds(groupByHash, new Page(keys))).isEqualTo(expectedGroupIds);
        // a page is read in batches, and tinyint has too few keys to fill one without repeating them
        int[] repeatedKeys = IntStream.range(0, 3_000).map(position -> position % keyCount).toArray();
        assertThat(getGroupIds(groupByHash, new Page(keys.copyPositions(repeatedKeys, 0, repeatedKeys.length)))).isEqualTo(repeatedKeys);
        assertThat(groupByHash.getGroupCount()).isEqualTo(keyCount);
        assertThat(groupByHash.getExistingGroupIds(new Page(keys))).isEqualTo(expectedGroupIds);

        // adding a page has its own loops, and so does a block without nulls
        GroupByHash added = createLongGroupByHash(type);
        assertThat(added.addPage(new Page(nonNullKeys.getRegion(0, half))).process()).isTrue();
        assertThat(added.addPage(new Page(keys)).process()).isTrue();
        assertThat(added.addPage(new Page(nonNullKeys)).process()).isTrue();
        assertThat(added.getGroupCount()).isEqualTo(keyCount);
        assertThat(getGroupIds(added, new Page(nonNullKeys))).isEqualTo(Arrays.copyOf(expectedGroupIds, keyCount - 1));
        assertThat(getGroupIds(added, new Page(keys))).isEqualTo(expectedGroupIds);

        // the copy has only the groups that existed when it was made, and a lookup adds none
        assertThat(copy.getExistingGroupIds(new Page(keys))).isEqualTo(IntStream.range(0, keyCount).map(groupId -> groupId < half ? groupId : -1).toArray());
        assertThat(copy.getGroupCount()).isEqualTo(half);
        assertThat(copy.getCapacity()).isEqualTo(initialCapacity);
        assertThat(getGroupIds(copy, new Page(DictionaryBlock.create(keyCount, keys, expectedGroupIds)))).isEqualTo(expectedGroupIds);

        // null is the first group, followed by zero, which is what the table has as the key of the null group
        Block nullAndZero = keys.copyPositions(new int[] {keyCount - 1, 0}, 0, 2);
        GroupByHash nullFirst = createLongGroupByHash(type);
        assertThat(nullFirst.addPage(new Page(RunLengthEncodedBlock.create(nullAndZero.getSingleValueBlock(0), 10))).process()).isTrue();
        assertThat(nullFirst.getGroupCount()).isEqualTo(1);
        assertThat(nullFirst.addPage(new Page(DictionaryBlock.create(4, nullAndZero, new int[] {0, 1, 1, 0}))).process()).isTrue();
        GroupByHash nullFirstCopy = nullFirst.copy();
        for (GroupByHash hash : ImmutableList.of(nullFirst, nullFirstCopy)) {
            assertThat(getGroupIds(hash, new Page(nullAndZero))).containsExactly(0, 1);
            // the null group stays the first as the table grows
            int[] groupIds = getGroupIds(hash, new Page(keys));
            assertThat(groupIds).isEqualTo(IntStream.range(0, keyCount).map(position -> (position + 1) % keyCount).toArray());
            assertGroups(hash, type, keys.copyPositions(IntStream.range(0, keyCount).map(groupId -> (groupId + keyCount - 1) % keyCount).toArray(), 0, keyCount));
        }

        // the hash must match the one used to partition and to merge spilled groups
        InterpretedHashGenerator hashGenerator = createPagePrefixHashGenerator(ImmutableList.of(type), NULL_SAFE_HASH_COMPILER);
        for (int groupId = 0; groupId < keyCount; groupId++) {
            assertThat(groupByHash.getRawHash(groupId)).isEqualTo(hashGenerator.hashPosition(groupId, new Page(keys)));
        }

        long sizeBeforeOutput = groupByHash.getEstimatedSize();
        int capacityBeforeOutput = groupByHash.getCapacity();
        groupByHash.startReleasingOutput();
        assertThat(groupByHash.getEstimatedSize()).isLessThan(sizeBeforeOutput);
        assertThat(groupByHash.getCapacity()).isEqualTo(capacityBeforeOutput);
        assertThatThrownBy(() -> groupByHash.addPage(new Page(keys)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("already releasing output");

        assertGroups(groupByHash, type, keys);
    }

    private static void assertGroups(GroupByHash groupByHash, Type type, Block expected)
    {
        int groupCount = groupByHash.getGroupCount();
        // half of the groups one at a time and the others as a range, and then all groups as one range
        for (int rangeStart : new int[] {groupCount / 2, 0}) {
            PageBuilder pageBuilder = new PageBuilder(ImmutableList.of(type));
            for (int groupId = 0; groupId < rangeStart; groupId++) {
                groupByHash.appendValuesTo(groupId, pageBuilder);
            }
            groupByHash.appendValuesTo(rangeStart, groupCount - rangeStart, pageBuilder);
            pageBuilder.declarePositions(groupCount);
            Block output = pageBuilder.build().getBlock(0);
            assertThat(output).isInstanceOf(expected.getClass());
            BlockAssertions.assertBlockEquals(type, output, expected);
        }
    }

    @Test
    public void testLongDictionaryLookBack()
    {
        Session dictionaryAggregation = Session.builder(TEST_SESSION)
                .setSystemProperty(DICTIONARY_AGGREGATION, "true")
                .build();
        for (LongKeyType keyType : LONG_KEY_TYPES) {
            for (boolean addPage : new boolean[] {false, true}) {
                // a dictionary is small up to half of the page
                assertLongDictionaryLookBack(TEST_SESSION, keyType.type(), 100, addPage, true);
                assertLongDictionaryLookBack(TEST_SESSION, keyType.type(), 99, addPage, false);
                assertLongDictionaryLookBack(dictionaryAggregation, keyType.type(), 99, addPage, true);
            }
        }

        // small pages over a large dictionary start the look-back once it has at most four entries for each of their rows
        GroupByHash groupByHash = createLongGroupByHash(BIGINT);
        groupByHash = assertLookBackStartsOnPage(groupByHash, createLongSequenceBlock(0, 120), 3);
        assertLookBackStartsOnPage(groupByHash, createLongSequenceBlock(0, 121), 4);
    }

    private static GroupByHash assertLookBackStartsOnPage(GroupByHash groupByHash, Block dictionary, int expectedPage)
    {
        Page page = new Page(DictionaryBlock.create(10, dictionary, new int[10]));
        for (int pageNumber = 1; pageNumber <= expectedPage + 1; pageNumber++) {
            assertThat(groupByHash.addPage(page).process()).isTrue();
            assertLookBack(groupByHash, dictionary, pageNumber >= expectedPage);
            // a page without a dictionary does not end the run of pages
            assertThat(groupByHash.addPage(new Page(dictionary.getRegion(0, 1))).process()).isTrue();
            assertLookBack(groupByHash, dictionary, pageNumber >= expectedPage);
            // a copy continues where the original is
            groupByHash = groupByHash.copy();
        }
        return groupByHash;
    }

    private static void assertLongDictionaryLookBack(Session session, Type type, int positionCount, boolean addPage, boolean expectedForNewDictionary)
    {
        // different dictionaries can share a source id
        DictionaryId sourceId = randomDictionaryId();
        // null is a different group than zero
        ValueBlock first = createTypedLongsBlock(type, IntStream.range(0, 50).mapToObj(id -> id == 0 ? null : (Long) (id - 1L)).toList());
        ValueBlock second = createTypedLongsBlock(type, LongStream.range(50, 100).boxed().toList());
        int[] ids = IntStream.range(0, positionCount).map(position -> position % 50).toArray();
        // the pages are regions of larger blocks, so their ids do not start at the beginning of the array
        int[] rawIds = IntStream.concat(IntStream.of(49), IntStream.of(ids)).toArray();
        Page firstPage = new Page(DictionaryBlock.createProjectedDictionaryBlock(rawIds.length, first, rawIds, sourceId).getRegion(1, positionCount));
        Page secondPage = new Page(DictionaryBlock.createProjectedDictionaryBlock(rawIds.length, second, rawIds, sourceId).getRegion(1, positionCount));

        GroupByHash groupByHash = createLongGroupByHash(session, type);
        processPage(groupByHash, firstPage, addPage, ids);
        assertLookBack(groupByHash, first, expectedForNewDictionary);
        // the next page with the same dictionary uses the look-back, since the dictionary is not large
        processPage(groupByHash, firstPage, addPage, ids);
        assertLookBack(groupByHash, first, true);

        processPage(groupByHash, secondPage, addPage, IntStream.of(ids).map(id -> id + 50).toArray());
        assertLookBack(groupByHash, second, expectedForNewDictionary);
        assertThat(getGroupIds(groupByHash, new Page(second))).isEqualTo(IntStream.range(50, 100).toArray());
    }

    private static void processPage(GroupByHash groupByHash, Page page, boolean addPage, int[] expectedGroupIds)
    {
        if (addPage) {
            assertThat(groupByHash.addPage(page).process()).isTrue();
        }
        else {
            assertThat(getGroupIds(groupByHash, page)).isEqualTo(expectedGroupIds);
        }
    }

    private static void assertLookBack(GroupByHash groupByHash, Block dictionary, boolean expected)
    {
        // a look-back keeps the dictionary and a group id for each entry
        long lookBackSize = groupByHash.getDictionaryLookBackSizeInBytes();
        if (expected) {
            assertThat(lookBackSize).isGreaterThanOrEqualTo(dictionary.getRetainedSizeInBytes() + sizeOfIntArray(dictionary.getPositionCount()));
        }
        else {
            assertThat(lookBackSize).isZero();
        }
    }

    private static GroupByHash createLongGroupByHash(Type type)
    {
        return createLongGroupByHash(TEST_SESSION, type);
    }

    private static GroupByHash createLongGroupByHash(Session session, Type type)
    {
        GroupByHash groupByHash = createGroupByHash(session, ImmutableList.of(type), false, 1, HASH_STRATEGY_COMPILER, NOOP);
        assertThat(groupByHash).isInstanceOf(LongGroupByHash.class);
        return groupByHash;
    }

    @Test
    public void testLongKeysAfterNulls()
    {
        Page nulls = new Page(createLongsBlock(null, null));
        for (Block keys : ImmutableList.of(
                createLongsBlock(42, 42),
                RunLengthEncodedBlock.create(createLongsBlock(42), 2),
                DictionaryBlock.create(2, createLongsBlock(null, 42L), new int[] {1, 1}))) {
            Page page = new Page(keys);
            for (boolean processDictionary : new boolean[] {false, true}) {
                for (boolean addPage : new boolean[] {false, true}) {
                    AtomicBoolean memoryAvailable = new AtomicBoolean();
                    GroupByHash groupByHash = new LongGroupByHash(BIGINT, 1, processDictionary, memoryAvailable::get);
                    // the null group does not need memory, but the first key does
                    assertThat(getGroupIds(groupByHash, nulls)).containsExactly(0, 0);
                    Work<?> work = addPage ? groupByHash.addPage(page) : groupByHash.getGroupIds(page);
                    assertThat(work.process()).isFalse();
                    assertThat(groupByHash.getGroupCount()).isEqualTo(1);

                    memoryAvailable.set(true);
                    assertThat(work.process()).isTrue();
                    assertThat(groupByHash.getGroupCount()).isEqualTo(2);
                    int[] groupIds = addPage ? getGroupIds(groupByHash, page) : (int[]) work.getResult();
                    assertThat(groupIds).containsExactly(1, 1);
                    assertThat(getGroupIds(groupByHash, nulls)).containsExactly(0, 0);
                }
            }
        }
    }

    @Test
    public void testTableForDistanceOfKeys()
    {
        for (Type type : ImmutableList.of(BIGINT, INTEGER)) {
            for (boolean dictionary : new boolean[] {false, true}) {
                for (boolean addPage : new boolean[] {false, true}) {
                    assertTableForDistanceOfKeys(type, dictionary, addPage);
                }
            }
        }

        // two keys in a small range do not need a hash table, even if all other slots are empty, and a key next to this range does
        GroupByHash smallRange = createLongGroupByHash(BIGINT);
        assertThat(getGroupIds(smallRange, new Page(createLongsBlock(0, 65_535)))).containsExactly(0, 1);
        assertThat(smallRange.getCapacity()).isEqualTo(65_536);
        assertThat(getGroupIds(smallRange, new Page(createLongsBlock(65_536)))).containsExactly(2);
        assertThat(smallRange.getCapacity()).isEqualTo(2048);

        // When the hash table is nearly full, a page of known keys replaces it with a dense table. The next key does not undo
        // this, whether it has a slot or needs other slots.
        GroupByHash growing = createLongGroupByHash(BIGINT);
        Page knownKeys = new Page(createLongsBlock(LongStream.range(0, 49_000).map(key -> key * 4).boxed().toList()));
        getGroupIds(growing, knownKeys);
        assertThat(growing.getCapacity()).isEqualTo(65_536);
        getGroupIds(growing, knownKeys.getRegion(0, 1024));
        assertThat(growing.getCapacity()).isEqualTo(262_144);
        assertThat(getGroupIds(growing, new Page(createLongsBlock(49_000 * 4)))).containsExactly(49_000);
        assertThat(growing.getCapacity()).isEqualTo(262_144);
        assertThat(getGroupIds(growing, new Page(createLongsBlock(-40_000)))).containsExactly(49_001);
        assertThat(growing.getCapacity()).isEqualTo(262_144);

        // After 0 and then the even numbers from 2 to 32,768, about 8,000 slots are free below the keys and 24,000 above them. -10,000 is
        // below the free slots, and fits only because the ones above do not count. The same for the other direction.
        for (int direction : new int[] {1, -1}) {
            GroupByHash groupByHash = createLongGroupByHash(BIGINT);
            getGroupIds(groupByHash, new Page(createLongsBlock(0)));
            getGroupIds(groupByHash, new Page(createLongsBlock(LongStream.rangeClosed(1, 16_384).map(key -> 2 * key * direction).boxed().toList())));
            assertThat(getGroupIds(groupByHash, new Page(createLongsBlock(-10_000 * direction)))).containsExactly(16_385);
            assertThat(groupByHash.getCapacity()).isEqualTo(65_536);
        }
    }

    private static void assertTableForDistanceOfKeys(Type type, boolean dictionary, boolean addPage)
    {
        // null, and keys in random order, which are far apart until about a quarter of them have a group
        List<Long> keys = new ArrayList<>(LongStream.range(-200_000, 200_000).boxed().toList());
        Collections.shuffle(keys, new Random(0));
        keys.addFirst(null);
        int[] expectedGroupIds = IntStream.range(0, keys.size()).toArray();
        Block block = createTypedLongsBlock(type, keys);
        Page page = new Page(dictionary ? DictionaryBlock.create(keys.size(), block, expectedGroupIds) : block);

        // every growth asks for the memory, which is refused once, and reports when it is done
        AtomicInteger requests = new AtomicInteger();
        AtomicBoolean refused = new AtomicBoolean();
        GroupByHash groupByHash = new LongGroupByHash(type, 1, true, () -> {
            refused.set(requests.getAndIncrement() % 3 == 0);
            return !refused.get();
        });

        processPageUnlessRefused(groupByHash, page.getRegion(0, 10_000), addPage, refused, Arrays.copyOf(expectedGroupIds, 10_000));
        assertThat(groupByHash.getCapacity()).isEqualTo(16_384);

        // a slot for every key in the range, and free ones, where a hash table would need twice as many
        processPageUnlessRefused(groupByHash, page, addPage, refused, expectedGroupIds);
        assertThat(groupByHash.getCapacity()).isEqualTo(524_288);
        assertThat(groupByHash.getGroupCount()).isEqualTo(400_001);

        // a key that is far away, between keys that have a group
        Page farKey = new Page(createTypedLongsBlock(type, keys.get(1), 1_000_000_000L, null, keys.getLast()));
        Work<?> work = addPage ? groupByHash.addPage(farKey) : groupByHash.getGroupIds(farKey);
        // the hash table has to wait for memory in the middle of the page
        assertThat(work.process()).isFalse();
        assertThat(groupByHash.getCapacity()).isEqualTo(524_288);
        assertThat(groupByHash.getGroupCount()).isEqualTo(400_001);
        assertThat(work.process()).isTrue();
        assertThat(groupByHash.getCapacity()).isEqualTo(1_048_576);
        assertThat(groupByHash.getGroupCount()).isEqualTo(400_002);
        int[] groupIds = addPage ? getGroupIds(groupByHash, farKey) : (int[]) work.getResult();
        assertThat(groupIds).containsExactly(1, 400_001, 0, 400_000);
        assertThat(getGroupIds(groupByHash, page)).isEqualTo(expectedGroupIds);
    }

    private static void processPageUnlessRefused(GroupByHash groupByHash, Page page, boolean addPage, AtomicBoolean refused, int[] expectedGroupIds)
    {
        if (addPage) {
            processUnlessRefused(groupByHash.addPage(page), refused);
        }
        else {
            Work<int[]> work = groupByHash.getGroupIds(page);
            processUnlessRefused(work, refused);
            assertThat(work.getResult()).isEqualTo(expectedGroupIds);
        }
    }

    @Test
    public void testHashTableCapacity()
    {
        assertThat(HashKeyTable.calculateCapacity(3)).isEqualTo(4);
        assertThat(HashKeyTable.calculateCapacity(4)).isEqualTo(8);
        // one group more than three quarters of 2^25, which a float cannot represent
        assertThat(HashKeyTable.calculateCapacity(25_165_825)).isEqualTo(1 << 26);
    }

    /**
     * A caller that can spill relies on {@link GroupByHash#getMaxGrowthSizeInBytes} before it adds a page, so a page must not take more.
     */
    @Test
    public void testMaxGrowthForPage()
    {
        List<Long> sortedKeys = LongStream.range(0, 400_000).boxed().toList();
        List<Long> shuffledKeys = new ArrayList<>(sortedKeys);
        Collections.shuffle(shuffledKeys, new Random(0));
        List<Long> distantKeys = shuffledKeys.stream().map(key -> key * 1000).toList();
        for (Type type : ImmutableList.of(BIGINT, INTEGER)) {
            // a dense table that grows with the keys, one that replaces a hash table, and only a hash table
            for (List<Long> keys : ImmutableList.of(sortedKeys, shuffledKeys, distantKeys)) {
                assertMaxGrowthForPage(type, keys);
            }
        }
    }

    private static void assertMaxGrowthForPage(Type type, List<Long> keys)
    {
        GrowthRecorder recorder = new GrowthRecorder();
        GroupByHash groupByHash = new LongGroupByHash(type, 1, true, recorder);
        for (List<Long> pageKeys : Lists.partition(keys, 8192)) {
            // the far key comes after the table may have grown for the others
            List<Long> keysWithFarKey = new ArrayList<>(pageKeys);
            keysWithFarKey.set(keysWithFarKey.size() - 1, 2_000_000_000L);
            recorder.assertMaxGrowth(groupByHash.copy(), new Page(createTypedLongsBlock(type, keysWithFarKey)));
            recorder.assertMaxGrowth(groupByHash, new Page(createTypedLongsBlock(type, pageKeys)));
        }

        // a few rows over a large dictionary, which the caller does not know about
        Block dictionary = createTypedLongsBlock(type, keys.subList(0, 2_000));
        recorder.assertMaxGrowth(new LongGroupByHash(type, 1, true, recorder), new Page(DictionaryBlock.create(3, dictionary, new int[] {0, 1, 2})));
    }

    private static class GrowthRecorder
            implements UpdateMemory
    {
        private GroupByHash groupByHash;
        private long maxSize;

        @Override
        public boolean update()
        {
            maxSize = max(maxSize, groupByHash.getEstimatedSize());
            return true;
        }

        public void assertMaxGrowth(GroupByHash groupByHash, Page page)
        {
            this.groupByHash = groupByHash;
            Work<?> work = groupByHash.addPage(page);
            maxSize = groupByHash.getEstimatedSize();
            long limit = maxSize + groupByHash.getMaxGrowthSizeInBytes(page.getPositionCount()) + page.getRetainedSizeInBytes();
            assertThat(work.process()).isTrue();
            assertThat(maxSize).isLessThanOrEqualTo(limit);
            // only the slots for a small range are not reserved first
            assertThat(groupByHash.getEstimatedSize()).isLessThanOrEqualTo(maxSize + sizeOfIntArray(65_536));
        }
    }

    @Test
    public void testDenseTableRarelyRebuilt()
    {
        // The keys are 0, -1, 1, -2, 2, and so on. Each is next to the ones before it, on the other side than the last one, so without
        // free slots on both sides, every key would need a new array.
        DenseKeyTable table = new DenseKeyTable();
        int rebuildCount = 0;
        for (int groupId = 0; groupId < 1_000_000; groupId++) {
            long key = groupId % 2 == 0 ? groupId / 2 : -groupId / 2 - 1;
            if (table.getAvailableGroups() == 0) {
                table.grow();
            }
            if (table.putIfAbsent(key) < 0) {
                int maxSlots = DenseKeyTable.getMaxSlots(HashKeyTable.calculateCapacity(groupId + 1));
                table.widen(table.findWiderRange(createLongsBlock(key), 0, maxSlots).orElseThrow());
                rebuildCount++;
                if (table.getAvailableGroups() == 0) {
                    table.grow();
                }
                assertThat(table.putIfAbsent(key)).isEqualTo(groupId);
            }
        }
        // a few for each time the number of slots doubles, and not one for every key
        assertThat(rebuildCount).isLessThan(200);
    }

    @Test
    public void testDenseCombinationLookupOfFarKey()
    {
        Page page = createCombinationsPage().getRegion(0, 60_000);
        int[] groupIds = IntStream.range(0, page.getPositionCount()).map(position -> position / 2).toArray();
        // too far from the other keys, and with the low bits of one of them
        Page farKey = new Page(createIntsBlock(1), createLongsBlock((1L << 32) + 1));
        for (boolean addPage : new boolean[] {false, true}) {
            FlatGroupByHash groupByHash = createTwoKeyGroupByHash();
            processPage(groupByHash, page, addPage, groupIds);
            assertThat(groupByHash.getDenseSlotCount()).isEqualTo(32_768);
            long sizeWithLookup = groupByHash.getEstimatedSize();

            // the output does not need the lookup
            FlatGroupByHash released = (FlatGroupByHash) groupByHash.copy();
            assertThat(released.getDenseSlotCount()).isEqualTo(32_768);
            released.startReleasingOutput();
            assertThat(released.getDenseSlotCount()).isZero();

            // the far key drops the lookup
            processPage(groupByHash, farKey, addPage, new int[] {30_000});
            assertThat(groupByHash.getGroupCount()).isEqualTo(30_001);
            assertThat(groupByHash.getDenseSlotCount()).isZero();
            // the hash table has its own buffer, for the hashes of a batch
            assertThat(groupByHash.getEstimatedSize()).isLessThan(sizeWithLookup - sizeOfCharArray(32_768) + sizeOfLongArray(1024));
            assertThat(getGroupIds(groupByHash, page)).isEqualTo(groupIds);
            assertThat(getGroupIds(groupByHash, farKey)).containsExactly(30_000);
        }
    }

    @Test
    public void testDenseCombinationLookupOfDictionary()
    {
        // a scan can return a dictionary for one column, next to plain values for the others
        // the far key is in the dictionary, but not in the page
        Block dictionary = createLongsBlock(7L, null, 1_000_000_000L, 9L);
        Page page = new Page(
                createIntsBlock(1, 1, 1, 2, 1, 1),
                // a region, so that the ids have an offset
                DictionaryBlock.create(7, dictionary, new int[] {2, 0, 1, 3, 0, 1, 0}).getRegion(1, 6));
        FlatGroupByHash groupByHash = createTwoKeyGroupByHash();
        assertThat(getGroupIds(groupByHash, page)).containsExactly(0, 1, 2, 3, 1, 0);
        assertThat(groupByHash.getDenseSlotCount()).isPositive();
        // the same keys without a dictionary are in the same groups
        assertThat(getGroupIds(groupByHash, new Page(createIntsBlock(2, 1, 1), createLongsBlock(7L, null, 9L)))).containsExactly(3, 1, 2);
    }

    @Test
    public void testDenseCombinationLookupOfTooManyGroups()
    {
        Page encoded = new Page(RunLengthEncodedBlock.create(createIntsBlock(1_000_000), 100), createLongSequenceBlock(0, 100));
        int[] encodedGroupIds = IntStream.range(0, 100).toArray();
        Page combinations = createCombinationsPage();
        int[] groupIds = IntStream.range(0, combinations.getPositionCount()).map(position -> 100 + position / 2).toArray();
        for (boolean addPage : new boolean[] {false, true}) {
            // the lookup does not have the groups of the first page, so there can be more groups than it can number
            FlatGroupByHash groupByHash = createTwoKeyGroupByHash();
            assertThat(getGroupIds(groupByHash, encoded)).isEqualTo(encodedGroupIds);

            // the last batch passes the limit, and the next page drops the lookup
            processPage(groupByHash, combinations, addPage, groupIds);
            assertThat(groupByHash.getDenseSlotCount()).isEqualTo(65_536);
            assertThat(getGroupIds(groupByHash, combinations)).isEqualTo(groupIds);
            assertThat(groupByHash.getDenseSlotCount()).isZero();
            assertThat(getGroupIds(groupByHash, encoded)).isEqualTo(encodedGroupIds);
        }
    }

    /**
     * Creates every combination of two columns, which have null and 255 keys each, twice in a row.
     */
    private static Page createCombinationsPage()
    {
        BlockBuilder firstBuilder = INTEGER.createBlockBuilder(null, 131_072);
        BlockBuilder secondBuilder = BIGINT.createBlockBuilder(null, 131_072);
        for (int combination = 0; combination < 65_536; combination++) {
            for (int i = 0; i < 2; i++) {
                appendNullOrLong(INTEGER, firstBuilder, combination >> 8);
                appendNullOrLong(BIGINT, secondBuilder, combination & 0xFF);
            }
        }
        return new Page(firstBuilder.build(), secondBuilder.build());
    }

    @Test
    public void testDenseCombinationLookupAtEndOfType()
    {
        for (List<Type> types : ImmutableList.<List<Type>>of(ImmutableList.of(INTEGER, BIGINT), ImmutableList.of(BIGINT, INTEGER))) {
            for (boolean firstAtMin : new boolean[] {true, false}) {
                for (boolean secondAtMin : new boolean[] {true, false}) {
                    // the last key of each block, at the other end of the type, is next to the first one if the distance wraps around
                    ValueBlock firstKeys = createKeysAtEndOfType(types.get(0), firstAtMin);
                    ValueBlock secondKeys = createKeysAtEndOfType(types.get(1), secondAtMin);
                    FlatGroupByHash groupByHash = createFlatGroupByHash(types);
                    Page page = new Page(
                            firstKeys.copyPositions(new int[] {0, 0, 1, 1, 2, 2}, 0, 6),
                            secondKeys.copyPositions(new int[] {0, 1, 0, 1, 0, 2}, 0, 6));
                    assertThat(getGroupIds(groupByHash, page)).containsExactly(0, 1, 2, 3, 4, 5);
                    int slotCount = groupByHash.getDenseSlotCount();
                    assertThat(slotCount).isPositive();

                    assertThat(getGroupIds(groupByHash, new Page(firstKeys.getRegion(3, 1), secondKeys.getRegion(0, 1)))).containsExactly(6);
                    assertThat(getGroupIds(groupByHash, new Page(firstKeys.getRegion(0, 1), secondKeys.getRegion(3, 1)))).containsExactly(7);
                    assertThat(getGroupIds(groupByHash, page)).containsExactly(0, 1, 2, 3, 4, 5);
                    assertThat(groupByHash.getDenseSlotCount()).isEqualTo(slotCount);
                }
            }
        }
    }

    private static ValueBlock createKeysAtEndOfType(Type type, boolean atMin)
    {
        long minValue = type.equals(INTEGER) ? Integer.MIN_VALUE : Long.MIN_VALUE;
        long maxValue = type.equals(INTEGER) ? Integer.MAX_VALUE : Long.MAX_VALUE;
        if (atMin) {
            return createTypedLongsBlock(type, minValue, minValue + 1, minValue + 2, maxValue);
        }
        return createTypedLongsBlock(type, maxValue, maxValue - 1, maxValue - 2, minValue);
    }

    @Test
    public void testDenseCombinationLookupOfColumnWithOnlyNulls()
    {
        // the nulls are in the first or in the last column
        for (boolean nullsFirst : new boolean[] {true, false}) {
            FlatGroupByHash groupByHash = createFlatGroupByHash(ImmutableList.of(BIGINT, BIGINT));
            Block keys = createLongSequenceBlock(0, 100);
            Block nulls = createLongsBlock(nCopies(100, null));
            Block sevens = createLongsBlock(nCopies(100, 7L));
            Page nullsPage = nullsFirst ? new Page(nulls, keys) : new Page(keys, nulls);
            Page sevensPage = nullsFirst ? new Page(sevens, keys) : new Page(keys, sevens);

            // the column with only nulls has one digit, until the lookup has seen as many rows as it has slots
            int[] nullsGroupIds = IntStream.range(0, 100).toArray();
            assertThat(getGroupIds(groupByHash, nullsPage)).isEqualTo(nullsGroupIds);
            assertThat(groupByHash.getDenseSlotCount()).isEqualTo(128);
            assertThat(getGroupIds(groupByHash, nullsPage)).isEqualTo(nullsGroupIds);

            int[] sevensGroupIds = IntStream.range(100, 200).toArray();
            assertThat(getGroupIds(groupByHash, sevensPage)).isEqualTo(sevensGroupIds);
            assertThat(groupByHash.getDenseSlotCount()).isEqualTo(256);
            assertThat(getGroupIds(groupByHash, nullsPage)).isEqualTo(nullsGroupIds);
            assertThat(getGroupIds(groupByHash, sevensPage)).isEqualTo(sevensGroupIds);
        }
    }

    @Test
    public void testDenseCombinationLookupFreeSlotsDoNotCount()
    {
        // 17 * 2,000 keys get 32 * 2,048 slots, and a key far below them fits when only the slots in use count
        FlatGroupByHash groupByHash = createTwoKeyGroupByHash();
        Page page = new Page(
                createIntsBlock(IntStream.range(0, 2_000).map(position -> position % 17).boxed().toList()),
                createLongSequenceBlock(0, 2_000));
        // as many rows as there are slots, so that the lookup can be built again
        for (int rows = 0; rows < 65_536; rows += page.getPositionCount()) {
            getGroupIds(groupByHash, page);
        }
        assertThat(groupByHash.getDenseSlotCount()).isEqualTo(65_536);
        assertThat(getGroupIds(groupByHash, new Page(createIntsBlock(-10), createLongsBlock(0)))).containsExactly(2_000);
        assertThat(groupByHash.getDenseSlotCount()).isEqualTo(65_536);
    }

    @Test
    public void testDenseCombinationLookupRarelyRebuilt()
    {
        // the first page gets 2 * 128 slots, and the hash table finds the far key until the lookup has seen as many rows
        Page nearKeys = new Page(createIntsBlock(nCopies(100, 0)), createLongSequenceBlock(0, 100));
        Page farKey = new Page(createIntsBlock(0), createLongsBlock(1_000));
        FlatGroupByHash groupByHash = createTwoKeyGroupByHash();
        for (int expectedSlotCount : new int[] {256, 256, 2 * 1_024}) {
            getGroupIds(groupByHash, nearKeys);
            assertThat(getGroupIds(groupByHash, farKey)).containsExactly(100);
            assertThat(groupByHash.getDenseSlotCount()).isEqualTo(expectedSlotCount);
        }

        // one column has a new key in every page, until there are too many combinations
        groupByHash = createTwoKeyGroupByHash();
        Block flags = createIntsBlock(0, 1, 0, 1, 0, 1, 0, 1);
        List<Integer> slotCounts = new ArrayList<>();
        for (int key = 0; key < 30_000; key++) {
            Block keys = createLongsBlock(nCopies(flags.getPositionCount(), (long) key));
            assertThat(getGroupIds(groupByHash, new Page(flags, keys))).startsWith(key * 2, key * 2 + 1);
            int slotCount = groupByHash.getDenseSlotCount();
            if (slotCounts.isEmpty() || slotCounts.getLast() != slotCount) {
                slotCounts.add(slotCount);
            }
        }
        // the slots double up to 4 * 16,384, then the key gets as many as still fit, 3 * 21,845, and at last the lookup is dropped
        assertThat(slotCounts).containsExactly(8, 16, 32, 64, 128, 256, 512, 1_024, 2_048, 4_096, 8_192, 16_384, 32_768, 65_536, 65_535, 0);
    }

    private static void appendNullOrLong(Type type, BlockBuilder blockBuilder, int value)
    {
        if (value == 0) {
            blockBuilder.appendNull();
        }
        else {
            type.writeLong(blockBuilder, value);
        }
    }

    private static FlatGroupByHash createTwoKeyGroupByHash()
    {
        return createFlatGroupByHash(ImmutableList.of(INTEGER, BIGINT));
    }

    private static FlatGroupByHash createFlatGroupByHash(List<Type> types)
    {
        return new FlatGroupByHash(types, false, 1, true, HASH_STRATEGY_COMPILER, NOOP);
    }

    /**
     * Compares the groups of random keys with a map. The range of the keys moves from page to page, and sometimes jumps or touches
     * an end of the type.
     */
    @Test
    public void testRandomIntegerKeys()
    {
        for (int seed = 0; seed < 2_000; seed++) {
            testRandomIntegerKeys(new Random(seed));
        }
    }

    private static void testRandomIntegerKeys(Random random)
    {
        // small enough ranges for the dense lookup of several keys, most of the time
        int columnCount = 1 + random.nextInt(3);
        List<RandomKeys> columns = Stream.generate(() -> new RandomKeys(random, 1 << random.nextInt(16 / columnCount)))
                .limit(columnCount)
                .collect(toImmutableList());
        List<Type> types = columns.stream().map(RandomKeys::type).collect(toImmutableList());
        // refuses some of the requests for memory
        AtomicBoolean refused = new AtomicBoolean();
        GroupByHash groupByHash = createGroupByHash(types, random.nextBoolean(), 1, true, HASH_STRATEGY_COMPILER, () -> {
            refused.set(random.nextInt(3) == 0);
            return !refused.get();
        });
        Map<List<Object>, Integer> expectedGroups = new LinkedHashMap<>();
        for (int i = 0; i < 8; i++) {
            GroupByHash original = groupByHash;
            if (random.nextInt(4) == 0) {
                groupByHash = original.copy();
            }

            Page page = createRandomPage(random, columns);
            int[] expectedGroupIds = new int[page.getPositionCount()];
            for (int position = 0; position < expectedGroupIds.length; position++) {
                List<Object> key = readRow(types, page, position);
                expectedGroupIds[position] = expectedGroups.computeIfAbsent(key, _ -> expectedGroups.size());
            }
            processPageUnlessRefused(groupByHash, page, random.nextInt(3) == 0, refused, expectedGroupIds);
            if (original != groupByHash) {
                // other groups of the original must not reach the copy
                processUnlessRefused(original.addPage(createRandomPage(random, columns)), refused);
            }
            assertThat(groupByHash.getGroupCount()).isEqualTo(expectedGroups.size());
        }

        groupByHash.startReleasingOutput();
        PageBuilder pageBuilder = new PageBuilder(types);
        groupByHash.appendValuesTo(0, expectedGroups.size(), pageBuilder);
        pageBuilder.declarePositions(expectedGroups.size());
        Page output = pageBuilder.build();
        assertThat(IntStream.range(0, output.getPositionCount()).mapToObj(position -> readRow(types, output, position)))
                .containsExactlyElementsOf(expectedGroups.keySet());
    }

    private static void processUnlessRefused(Work<?> work, AtomicBoolean refused)
    {
        while (!work.process()) {
            // a page stops early only for memory
            assertThat(refused.getAndSet(false)).isTrue();
        }
    }

    private static Page createRandomPage(Random random, List<RandomKeys> columns)
    {
        // some pages have more than one batch
        int positionCount = 1 + random.nextInt(random.nextInt(5) == 0 ? 3_000 : 50);
        return new Page(columns.stream()
                .map(column -> column.nextBlock(positionCount))
                .toArray(Block[]::new));
    }

    private static List<Object> readRow(List<Type> types, Page page, int position)
    {
        List<Object> row = new ArrayList<>();
        for (int channel = 0; channel < types.size(); channel++) {
            Block block = page.getBlock(channel);
            row.add(block.isNull(position) ? null : types.get(channel).getLong(block, position));
        }
        return row;
    }

    /**
     * The keys of one column.
     */
    private static class RandomKeys
    {
        private final Random random;
        private final LongKeyType keyType;
        private final int span;
        private final boolean nullable;
        private long center;

        public RandomKeys(Random random, int span)
        {
            this.random = random;
            keyType = LONG_KEY_TYPES.get(random.nextInt(LONG_KEY_TYPES.size()));
            this.span = (int) min(span, keyType.maxValue());
            nullable = random.nextBoolean();
            jump();
        }

        public Type type()
        {
            return keyType.type();
        }

        private void jump()
        {
            center = switch (random.nextInt(4)) {
                case 0 -> keyType.minValue();
                case 1 -> keyType.maxValue();
                case 2 -> 0;
                // of any magnitude
                default -> random.nextLong(keyType.minValue(), keyType.maxValue()) >> random.nextInt(Long.SIZE);
            };
        }

        public Block nextBlock(int positionCount)
        {
            if (random.nextInt(20) == 0) {
                jump();
            }
            else if (random.nextInt(3) == 0) {
                center = nextValue();
            }
            return switch (random.nextInt(6)) {
                case 0 -> RunLengthEncodedBlock.create(nextValues(1), positionCount);
                case 1 -> {
                    ValueBlock dictionary = nextValues(1 + random.nextInt(20));
                    yield DictionaryBlock.create(positionCount, dictionary, random.ints(positionCount, 0, dictionary.getPositionCount()).toArray());
                }
                default -> nextValues(positionCount);
            };
        }

        private ValueBlock nextValues(int positionCount)
        {
            // a region, which does not start at the beginning of the array
            BlockBuilder blockBuilder = keyType.type().createBlockBuilder(null, positionCount + 1);
            for (int i = 0; i < positionCount + 1; i++) {
                if (nullable && random.nextInt(10) == 0) {
                    blockBuilder.appendNull();
                }
                else {
                    keyType.type().writeLong(blockBuilder, nextValue());
                }
            }
            return blockBuilder.buildValueBlock().getRegion(1, positionCount);
        }

        private long nextValue()
        {
            int distance = random.nextInt(-span, span + 1);
            return clamp(center, keyType.minValue() - min(distance, 0), keyType.maxValue() - max(distance, 0)) + distance;
        }
    }

    @Test
    public void testForceRehash()
    {
        for (GroupByHashType groupByHashType : GroupByHashType.values()) {
            // Create a page with positionCount >> expected size of groupByHash
            Block valuesBlock = groupByHashType.createKeySequence(0, 100);

            // Create GroupByHash with tiny size
            GroupByHash groupByHash = groupByHashType.createGroupByHash(4, NOOP);
            // the hash table for keys that are far apart is created with room for the page that needs it
            groupByHash.getGroupIds(new Page(valuesBlock.getRegion(0, 2))).process();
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
        GroupByHash groupByHash = createGroupByHash(ImmutableList.of(type), shouldCacheHashValue(false, ImmutableList.of(type)), 1, false, HASH_STRATEGY_COMPILER, () -> {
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
        testUpdateMemoryBigint(1_000_000, 100, LONG_EXPECTED_REHASH, 0);
        // the dense table keeps its 65,536 slots
        testUpdateMemoryBigint(60_000, 1, DENSE_LONG_EXPECTED_REHASH, sizeOfIntArray(65_536));
    }

    /**
     * @param keptArraysSize the size of the arrays that a rehash does not replace
     */
    private static void testUpdateMemoryBigint(int keyCount, int distance, int expectedRehash, long keptArraysSize)
    {
        // Create a page with positionCount >> expected size of groupByHash
        Page page = new Page(createLongsBlock(LongStream.range(0, keyCount).map(key -> key * distance).boxed().toList()));

        // Create GroupByHash with tiny size
        AtomicReference<GroupByHash> groupByHash = new AtomicReference<>();
        List<Long> sizes = new ArrayList<>();
        groupByHash.set(new LongGroupByHash(BIGINT, 1, false, () -> sizes.add(groupByHash.get().getEstimatedSize())));
        long emptySize = groupByHash.get().getEstimatedSize();
        assertThat(groupByHash.get().addPage(page).process()).isTrue();

        // assert we call update memory twice every time we rehash
        assertThat(sizes).hasSize(2 * expectedRehash);
        long previousSize = emptySize;
        for (int rehash = 0; rehash < expectedRehash; rehash++) {
            // the first call reserves the page and the larger arrays, and at the second call these have replaced the old ones
            long reservedArraysSize = sizes.get(2 * rehash) - previousSize - page.getRetainedSizeInBytes();
            long size = sizes.get(2 * rehash + 1);
            assertThat(reservedArraysSize).isGreaterThanOrEqualTo(size - emptySize - keptArraysSize);
            previousSize = size;
        }
        assertThat(groupByHash.get().getEstimatedSize()).isGreaterThan(sizeOfIntArray(keyCount));
    }

    @Test
    public void testReleaseMemoryOnOutput()
    {
        Type type = VARCHAR;
        // values expands into multiple slabs of FlatGroupByHash records
        Block valuesBlock = createStringSequenceBlock(0, 1_000_000);

        GroupByHash groupByHash = createGroupByHash(ImmutableList.of(type), shouldCacheHashValue(false, ImmutableList.of(type)), 10_000, false, HASH_STRATEGY_COMPILER, () -> true);
        assertThat(groupByHash.addPage(new Page(valuesBlock)).process()).isTrue();
        assertThat(groupByHash.getGroupCount()).isEqualTo(valuesBlock.getPositionCount());

        long memoryUsageAfterInput = groupByHash.getEstimatedSize();
        groupByHash.startReleasingOutput();
        // memory usage should have decreased from dropping the hash table
        long memoryUsageAfterReleasingOutput = groupByHash.getEstimatedSize();
        // single immediate release of memory for the directory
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
        // the first slab of FlatGroupByHash holds 16,384 records of 24 bytes
        for (; groupId < 16_384; groupId++) {
            groupByHash.appendValuesTo(groupId, pageBuilder);
            pageBuilder.declarePosition();
        }
        pageBuilder.build();
        // No memory released yet after completing the first slab
        assertThat(groupByHash.getEstimatedSize()).isEqualTo(memoryUsageAfterReleasingOutput);

        groupByHash.appendValuesTo(groupId++, pageBuilder);
        pageBuilder.declarePosition();
        // Memory released
        long memoryUsageAfterFirstRelease = groupByHash.getEstimatedSize();
        assertThat(memoryUsageAfterFirstRelease).isLessThan(memoryUsageAfterReleasingOutput);
        assertThatThrownBy(() -> groupByHash.getRawHash(0))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("groupId already released");

        while (groupId < valuesBlock.getPositionCount()) {
            int count = groupByHash.appendValuesTo(groupId, min(1_000, valuesBlock.getPositionCount() - groupId), pageBuilder);
            pageBuilder.declarePositions(count);
            groupId += count;
        }
        // More memory released
        assertThat(groupByHash.getEstimatedSize()).isLessThan(memoryUsageAfterFirstRelease);
        BlockAssertions.assertBlockEquals(type, pageBuilder.build().getBlock(0), valuesBlock);
    }

    @Test
    public void testMemoryReservationYield()
    {
        // Create a page with positionCount >> expected size of groupByHash
        int length = 1_000_000;
        testMemoryReservationYield(VARCHAR, createStringSequenceBlock(0, length), length, VARCHAR_EXPECTED_REHASH);
        // keys too far apart for a dense table
        List<Long> keys = LongStream.range(0, length).map(key -> key * 100).boxed().toList();
        testMemoryReservationYield(BIGINT, createTypedLongsBlock(BIGINT, keys), length, LONG_EXPECTED_REHASH);
        testMemoryReservationYield(INTEGER, createTypedLongsBlock(INTEGER, keys), length, LONG_EXPECTED_REHASH);

        int denseLength = 60_000;
        testMemoryReservationYield(BIGINT, createLongSequenceBlock(0, denseLength), denseLength, DENSE_LONG_EXPECTED_REHASH);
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
        GroupByHash groupByHash = createGroupByHash(ImmutableList.of(type), shouldCacheHashValue(false, ImmutableList.of(type)), 1, false, HASH_STRATEGY_COMPILER, updateMemory);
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
        groupByHash = createGroupByHash(ImmutableList.of(type), shouldCacheHashValue(false, ImmutableList.of(type)), 1, false, HASH_STRATEGY_COMPILER, updateMemory);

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
    public void testLargeTableFindsKeysOfSameBatch()
    {
        // 400,012 rows, so the last of the batches of 128 rows has only 12
        int groupCount = 100_003;
        // The keys are 0 0 0 0, 1 0 1 1, 2 1 2 2, 3 1 3 3, 4 2 4 4, and so on: a new key n, the key n / 2, and n twice more. So a batch
        // repeats its own new keys, and all but the first few batches also find keys of earlier ones.
        long[] keys = IntStream.range(0, groupCount * 4)
                .mapToLong(position -> position % 4 == 1 ? position / 8 : position / 4)
                .toArray();
        Page page = new Page(new LongArrayBlock(keys.length, Optional.empty(), keys));
        // the groups are numbered in the order of their first position
        int[] expectedGroupIds = Arrays.stream(keys).mapToInt(Math::toIntExact).toArray();

        for (boolean cacheHashValue : new boolean[] {false, true}) {
            // the keys are new either to addPage or to getGroupIds
            for (boolean addPageFirst : new boolean[] {true, false}) {
                AtomicInteger availableUpdates = new AtomicInteger();
                FlatGroupByHash groupByHash = new FlatGroupByHash(
                        ImmutableList.of(BIGINT),
                        cacheHashValue,
                        1,
                        false,
                        HASH_STRATEGY_COMPILER,
                        () -> availableUpdates.getAndDecrement() > 0);

                if (addPageFirst) {
                    processWithMemoryYields(groupByHash.addPage(page), groupByHash, availableUpdates);
                    assertThat(groupByHash.getGroupCount()).isEqualTo(groupCount);
                }
                Work<int[]> getGroupIds = groupByHash.getGroupIds(page);
                processWithMemoryYields(getGroupIds, groupByHash, availableUpdates);
                assertThat(getGroupIds.getResult()).isEqualTo(expectedGroupIds);
                assertThat(groupByHash.getGroupCount()).isEqualTo(groupCount);
                assertThat(groupByHash.hasProbedInBatches()).isTrue();
            }
        }
    }

    private static void processWithMemoryYields(Work<?> work, FlatGroupByHash groupByHash, AtomicInteger availableUpdates)
    {
        // every growth waits for memory first, and adds nothing while it waits
        while (!work.process()) {
            int groupCountWhenBlocked = groupByHash.getGroupCount();
            assertThat(work.process()).isFalse();
            assertThat(groupByHash.getGroupCount()).isEqualTo(groupCountWhenBlocked);
            // a growth asks once for the memory, and once more when it is done
            availableUpdates.set(2);
        }
    }

    @Test
    public void testInputChargedUntilHashIsDone()
    {
        for (GroupByHashType groupByHashType : GroupByHashType.values()) {
            // a small region shares, and so retains, its block's whole backing array
            Page page = new Page(groupByHashType.createKeySequence(0, 1_000_000).getRegion(0, 10_000));
            Page compactPage = new Page(page.getBlock(0).copyRegion(0, page.getPositionCount()));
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
    public void testShreddedVariantKey()
    {
        // a SQL null, a value without a shredded column, or an object that repeats after 300 rows
        List<Variant> values = IntStream.range(0, 1_000)
                .mapToObj(position -> switch (position % 10) {
                    case 0 -> null;
                    case 1 -> Variant.ofLong(position % 3);
                    default -> Variant.ofObject(ImmutableMap.of(utf8Slice("a"), Variant.ofLong(position % 300), utf8Slice("b"), Variant.ofString("value")));
                })
                .toList();
        ObjectSchema schema = new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(utf8Slice("a"), new PrimitiveSchema(BIGINT, true))), true);
        VariantBlock shredded = shred(values, schema, true);
        Page shreddedPage = new Page(shredded);
        Page unshreddedPage = new Page(createVariantBlock(values));
        Function<UpdateMemory, GroupByHash> groupByHashFactory = updateMemory -> createGroupByHash(ImmutableList.of(VARIANT), true, 1, true, HASH_STRATEGY_COMPILER, updateMemory);

        int[] expectedGroupIds = getGroupIds(groupByHashFactory.apply(NOOP), unshreddedPage);
        GroupByHash groupByHash = groupByHashFactory.apply(NOOP);
        assertThat(getGroupIds(groupByHash, shreddedPage)).isEqualTo(expectedGroupIds);
        assertThat(getGroupIds(groupByHash, unshreddedPage)).isEqualTo(expectedGroupIds);

        // the binary form of the rows is charged until the page is done, and the input block does not keep it
        long binarySize = shred(values, schema, true).getValues().getRetainedSizeInBytes();
        // the owner of a borrowed page charges for the page, but not for the binary form
        Function<UpdateMemory, GroupByHash> borrowedFactory = updateMemory -> groupByHashFactory.apply(new BorrowedMemory()
        {
            @Override
            public boolean update()
            {
                return updateMemory.update();
            }
        });
        for (boolean getGroupIds : new boolean[] {false, true}) {
            PageCharges shreddedCharges = measurePageCharges(groupByHashFactory, shreddedPage, getGroupIds);
            PageCharges unshreddedCharges = measurePageCharges(groupByHashFactory, unshreddedPage, getGroupIds);
            assertThat(shreddedCharges.whileWaiting() - unshreddedCharges.whileWaiting())
                    .isEqualTo(shreddedPage.getRetainedSizeInBytes() + binarySize - unshreddedPage.getRetainedSizeInBytes());
            assertThat(shreddedCharges.whenDone()).isEqualTo(unshreddedCharges.whenDone());
            assertThat(measurePageCharges(borrowedFactory, shreddedPage, getGroupIds).whileWaiting())
                    .isEqualTo(measurePageCharges(borrowedFactory, unshreddedPage, getGroupIds).whileWaiting() + binarySize);
        }
        assertNotConvertedAndConvert(shredded);

        // every row is built once, before the first one is hashed, so later changes to the shredded column have no effect
        VariantBlock overwritten = shred(values, schema, true);
        Work<int[]> work = groupByHashFactory.apply(NOOP).getGroupIds(new Page(overwritten));
        LongArrayBlock column = (LongArrayBlock) ((PrimitiveNode) ((ObjectNode) overwritten.getShreddedRoot()).getFieldNode(0)).getTypedValues();
        Arrays.fill(column.getRawValues(), -1);
        assertThat(work.process()).isTrue();
        assertThat(work.getResult()).isEqualTo(expectedGroupIds);
    }

    @Test
    public void testShreddedVariantKeyWithRepeatedValues()
    {
        // The dictionary has 1 MB, but the binary form of the page would have 40 MB, because 40 rows repeat the one long entry. The
        // average entry is short, so it does not show this.
        int positionCount = 540;
        int shortEntryCount = 500;
        List<String> entries = new ArrayList<>(IntStream.range(0, shortEntryCount).mapToObj(Integer::toString).toList());
        entries.add("x".repeat(1024 * 1024));
        int[] ids = IntStream.range(0, positionCount)
                .map(position -> min(position, shortEntryCount))
                .toArray();
        VariantBlock longStrings = VariantBlock.createShredded(
                positionCount,
                RunLengthEncodedBlock.create(VARBINARY, EMPTY_METADATA_SLICE, positionCount),
                new PrimitiveSchema(VARCHAR, true),
                new PrimitiveNode(Optional.empty(), DictionaryBlock.create(positionCount, createStringsBlock(entries), ids)),
                Optional.empty());
        // the groups are numbered in the order of their first rows, which is the order of the entries
        assertShreddedVariantKey("repeated long string", longStrings, ids, false);

        // the page has the elements of the arrays only once
        int[] arrayGroupIds = IntStream.range(0, positionCount).toArray();
        PrimitiveSchema bigintSchema = new PrimitiveSchema(BIGINT, false);
        IntFunction<ShreddedVariantNode> ones = count -> new PrimitiveNode(Optional.empty(), RunLengthEncodedBlock.create(BIGINT, 1L, count));
        IntFunction<ShreddedVariantNode> missing = count -> new PrimitiveNode(Optional.empty(), RunLengthEncodedBlock.create(BIGINT, null, count));
        assertShreddedVariantKey("equal array elements", createArrays(4_000, bigintSchema, ones), arrayGroupIds, false);
        assertShreddedVariantKey("missing array elements", createArrays(16_000, bigintSchema, missing), arrayGroupIds, false);
        ObjectSchema objectSchema = new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(utf8Slice("a"), bigintSchema)), false);
        IntFunction<ShreddedVariantNode> emptyObjects = count -> new ObjectNode(count, Optional.empty(), Optional.empty(), new ShreddedVariantNode[] {missing.apply(count)});
        assertShreddedVariantKey("empty objects in arrays", createArrays(8_000, objectSchema, emptyObjects), arrayGroupIds, false);
        assertShreddedVariantKey("few array elements", createArrays(10, bigintSchema, ones), arrayGroupIds, true);
    }

    /**
     * Creates 540 arrays. Each array has one element more than the one before.
     */
    private static VariantBlock createArrays(int minElementCount, VariantShreddingSchema elementSchema, IntFunction<ShreddedVariantNode> createElements)
    {
        int positionCount = 540;
        int[] offsets = IntStream.rangeClosed(0, positionCount)
                .map(position -> position * minElementCount + position * (position - 1) / 2)
                .toArray();
        return VariantBlock.createShredded(
                positionCount,
                RunLengthEncodedBlock.create(VARBINARY, EMPTY_METADATA_SLICE, positionCount),
                new ArraySchema(elementSchema, false),
                new ArrayNode(positionCount, Optional.empty(), Optional.empty(), offsets, createElements.apply(offsets[positionCount])),
                Optional.empty());
    }

    @Test
    public void testShreddedVariantKeyWithLongFieldNames()
    {
        int positionCount = 540;
        Slice a = utf8Slice("a");
        Slice b = utf8Slice("b");
        Slice c = utf8Slice("c");
        // 16 MiB has room for the name in less than half of the rows
        Slice longName = utf8Slice("a".repeat(64 * 1024));
        Slice shortMetadata = Metadata.of(ImmutableList.of(a, c)).toSlice();
        Slice longMetadata = Metadata.of(ImmutableList.of(a, c, longName)).toSlice();
        Slice longMetadataWithB = Metadata.of(ImmutableList.of(a, b, c, longName)).toSlice();
        int[] otherRowsShareEntry = IntStream.range(0, positionCount).map(position -> min(position, 1)).toArray();
        int[] alternatingEntries = IntStream.range(0, positionCount).map(position -> position % 2).toArray();
        int[] rowsHaveOwnEntry = IntStream.range(0, positionCount).toArray();
        int[] expectedGroupIds = IntStream.range(0, positionCount).toArray();

        // one row needs a name that the metadata lacks, and then the binary form of the page would have the metadata of every row
        Block metadata = DictionaryBlock.create(positionCount, createSlicesBlock(EMPTY_METADATA_SLICE, longMetadata), otherRowsShareEntry);
        assertShreddedVariantKey("repeated metadata lacks a name", createShreddedObjects(metadata, a, b, 1), expectedGroupIds, false);
        // every row needs a name that the metadata lacks, and then the binary form of the page would have the name in every row
        metadata = createSlicesBlock(nCopies(positionCount, shortMetadata));
        assertShreddedVariantKey("plain metadata lacks a long name", createShreddedObjects(metadata, longName, b, null), expectedGroupIds, false);

        // the binary form shares the metadata when it has the names of all fields that the rows have
        metadata = DictionaryBlock.create(positionCount, createSlicesBlock(EMPTY_METADATA_SLICE, longMetadataWithB), otherRowsShareEntry);
        assertShreddedVariantKey("repeated metadata has all names", createShreddedObjects(metadata, a, b, 1), expectedGroupIds, true);
        metadata = DictionaryBlock.create(
                positionCount,
                createSlicesBlock(longMetadataWithB, Metadata.of(ImmutableList.of(longName, c, b)).toSlice()),
                alternatingEntries);
        assertShreddedVariantKey("alternating metadata has all names", createShreddedObjects(metadata, longName, b, 1), expectedGroupIds, true);
        metadata = DictionaryBlock.create(positionCount, createSlicesBlock(EMPTY_METADATA_SLICE, longMetadata), otherRowsShareEntry);
        assertShreddedVariantKey("repeated metadata lacks the name of a missing field", createShreddedObjects(metadata, a, b, null), expectedGroupIds, true);
        metadata = DictionaryBlock.create(positionCount, createSlicesBlock(nCopies(positionCount, shortMetadata)), rowsHaveOwnEntry);
        assertShreddedVariantKey("metadata of each row lacks the long name of a missing field", createShreddedObjects(metadata, a, longName, null), expectedGroupIds, true);

        // the binary form has its own metadata, which is small because only one row has the long entry
        metadata = DictionaryBlock.create(positionCount, createSlicesBlock(longMetadata, shortMetadata), otherRowsShareEntry);
        assertShreddedVariantKey("short metadata lacks a name", createShreddedObjects(metadata, a, b, 1), expectedGroupIds, true);
    }

    private static void assertShreddedVariantKey(String description, VariantBlock block, int[] expectedGroupIds, boolean rebuiltAtOnce)
    {
        Function<UpdateMemory, GroupByHash> groupByHashFactory = updateMemory -> createGroupByHash(ImmutableList.of(VARIANT), true, 1, true, HASH_STRATEGY_COMPILER, updateMemory);
        Page page = new Page(block);
        assertThat(getGroupIds(groupByHashFactory.apply(NOOP), page)).as(description).isEqualTo(expectedGroupIds);
        long charge = measurePageCharges(groupByHashFactory, page, false).whileWaiting();
        assertThat(charge).as(description).isLessThan(16 * 1024 * 1024);

        // the hash is charged for the binary form of the page only when the page is rebuilt at once
        Page binaryPage = new Page(VariantBlock.create(block.getPositionCount(), block.getMetadata(), block.getValues(), Optional.ofNullable(block.getRawValueIsValid())));
        long expectedDifference = page.getRetainedSizeInBytes() - binaryPage.getRetainedSizeInBytes();
        if (rebuiltAtOnce) {
            expectedDifference += block.getValues().getRetainedSizeInBytes();
            if (block.getMetadata() != block.getShreddedMetadata()) {
                expectedDifference += block.getMetadata().getRetainedSizeInBytes();
            }
        }
        assertThat(charge - measurePageCharges(groupByHashFactory, binaryPage, false).whileWaiting()).as(description).isEqualTo(expectedDifference);
    }

    /**
     * Creates a SQL null, then objects that have the first field. The first object also has the field c, which is an array with one
     * object. The nested field of that object is missing if the value is null.
     */
    private static VariantBlock createShreddedObjects(Block metadata, Slice firstName, Slice nestedName, Integer nestedValue)
    {
        int positionCount = metadata.getPositionCount();
        List<Integer> firstField = new ArrayList<>(IntStream.range(0, positionCount).boxed().toList());
        firstField.set(0, null);
        ShreddedVariantNode element = new ObjectNode(1, Optional.empty(), Optional.empty(), new ShreddedVariantNode[] {new PrimitiveNode(Optional.empty(), createIntsBlock(singletonList(nestedValue)))});
        long[] arrayIsPresent = Bitmap.allocateWords(positionCount, false);
        Bitmap.set(arrayIsPresent, 0, 1);
        int[] arrayOffsets = IntStream.rangeClosed(0, positionCount).map(position -> position < 2 ? 0 : 1).toArray();
        long[] valueIsValid = Bitmap.allocateWords(positionCount, true);
        Bitmap.clear(valueIsValid, 0, 0);

        PrimitiveSchema integerSchema = new PrimitiveSchema(INTEGER, false);
        ObjectSchema elementSchema = new ObjectSchema(ImmutableList.of(new ObjectSchema.Field(nestedName, integerSchema)), false);
        return VariantBlock.createShredded(
                positionCount,
                metadata,
                new ObjectSchema(
                        ImmutableList.of(
                                new ObjectSchema.Field(firstName, integerSchema),
                                new ObjectSchema.Field(utf8Slice("c"), new ArraySchema(elementSchema, false))),
                        false),
                new ObjectNode(
                        positionCount,
                        Optional.empty(),
                        Optional.empty(),
                        new ShreddedVariantNode[] {
                                new PrimitiveNode(Optional.empty(), createIntsBlock(firstField)),
                                new ArrayNode(positionCount, Optional.empty(), Optional.of(arrayIsPresent), arrayOffsets, element),
                        }),
                Optional.of(valueIsValid));
    }

    @Test
    public void testFullTableFinishesKnownDictionaryEntries()
    {
        // the first key fills a new dense table
        assertFullTableFinishesKnownDictionaryEntries(GroupByHashType.DENSE, 1, 2, new int[] {0, 0}, 0);
        // the hash table that replaces it has room for this dictionary only, and its memory is reserved with one update and released
        // with another
        assertFullTableFinishesKnownDictionaryEntries(GroupByHashType.HASH, 1, 1536, IntStream.range(0, 2 * 1536).map(position -> position % 1536).toArray(), 2);
        // the smallest table with room for 13 groups has room for no more
        assertFullTableFinishesKnownDictionaryEntries(GroupByHashType.FLAT, 13, 13, IntStream.range(0, 26).map(position -> position % 13).toArray(), 0);
    }

    private static void assertFullTableFinishesKnownDictionaryEntries(GroupByHashType groupByHashType, int expectedSize, int dictionarySize, int[] ids, int expectedMemoryUpdates)
    {
        AtomicInteger memoryUpdates = new AtomicInteger();
        GroupByHash groupByHash = groupByHashType.createGroupByHash(expectedSize, () -> memoryUpdates.incrementAndGet() <= expectedMemoryUpdates);

        // the last new key fills the table, and after that every entry is known
        Page page = new Page(DictionaryBlock.create(ids.length, groupByHashType.createKeySequence(0, dictionarySize), ids));
        assertThat(getGroupIds(groupByHash, page)).isEqualTo(ids);
        assertThat(groupByHash.addPage(page).process()).isTrue();
        assertThat(memoryUpdates).hasValue(expectedMemoryUpdates);

        long sizeBeforeGrowth = groupByHash.getEstimatedSize();
        assertThat(groupByHash.addPage(new Page(groupByHashType.createKeys((long) dictionarySize))).process()).isFalse();
        assertThat(groupByHash.getEstimatedSize()).isGreaterThan(sizeBeforeGrowth);
        // the output does not need the memory that is reserved for the refused growth
        groupByHash.startReleasingOutput();
        assertThat(groupByHash.getEstimatedSize()).isLessThan(sizeBeforeGrowth);
    }

    @Test
    public void testDictionaryChargedOnce()
    {
        // more keys than the table has room for after the first one
        int[] ids = IntStream.range(0, 1_600).toArray();
        for (GroupByHashType groupByHashType : GroupByHashType.values()) {
            assertDictionaryChargedOnce(
                    groupByHashType,
                    dictionary -> measurePageCharges(groupByHashType, new Page(DictionaryBlock.create(ids.length, dictionary, ids)), true),
                    true);
        }

        // by default, the long hash copies the keys of a large dictionary, and uses the look-back only when the last page had it too
        // and it is not too large for the rows of both pages
        Function<UpdateMemory, GroupByHash> longGroupByHash = updateMemory -> new LongGroupByHash(BIGINT, 1, false, updateMemory);
        for (GroupByHashType groupByHashType : ImmutableList.of(GroupByHashType.DENSE, GroupByHashType.HASH)) {
            assertDictionaryChargedOnce(
                    groupByHashType,
                    dictionary -> measurePageCharges(longGroupByHash, new Page(DictionaryBlock.create(ids.length, dictionary, ids)), true),
                    false);
            assertDictionaryChargedOnce(
                    groupByHashType,
                    dictionary -> measurePageCharges(
                            longGroupByHash,
                            ImmutableList.of(new Page(DictionaryBlock.create(2, dictionary, new int[2]))),
                            new Page(DictionaryBlock.create(ids.length, dictionary, ids)),
                            true),
                    true);

            // the dictionary and the copied keys are charged only until the page is done
            Block dictionary = groupByHashType.createKeySequence(0, 10_000);
            Block dictionaryKeys = DictionaryBlock.create(ids.length, dictionary, ids);
            PageCharges copied = measurePageCharges(longGroupByHash, new Page(dictionaryKeys), true);
            PageCharges flat = measurePageCharges(longGroupByHash, new Page(dictionary.copyRegion(0, ids.length)), true);
            assertThat(copied.whileWaiting() - flat.whileWaiting()).isEqualTo(dictionaryKeys.getRetainedSizeInBytes());
            assertThat(copied.whenDone()).isEqualTo(flat.whenDone());
        }
    }

    private static void assertDictionaryChargedOnce(GroupByHashType groupByHashType, Function<Block, PageCharges> measureDictionary, boolean lookBack)
    {
        Block backingBlock = groupByHashType.createKeySequence(0, 1_000_000);
        Block compactDictionary = groupByHashType.createKeySequence(0, 1_600);
        // a small region shares, and so retains, its block's whole backing array
        Block largeDictionary = backingBlock.getRegion(0, 1_600);
        // the same backing block, with more dictionary entries the page does not use, but in the same dense range of 2048 keys
        Block widerDictionary = backingBlock.getRegion(0, 2_000);
        long dictionarySizeDifference = largeDictionary.getRetainedSizeInBytes() - compactDictionary.getRetainedSizeInBytes();
        PageCharges compact = measureDictionary.apply(compactDictionary);
        PageCharges large = measureDictionary.apply(largeDictionary);
        PageCharges wider = measureDictionary.apply(widerDictionary);

        // while waiting, the dictionary is charged once: the page in progress excludes the dictionary a look-back holds
        assertThat(large.whileWaiting() - compact.whileWaiting()).isEqualTo(dictionarySizeDifference);
        // the look-back keeps the dictionary of the page to look up later pages that share it
        assertThat(large.whenDone() - compact.whenDone()).isEqualTo(lookBack ? dictionarySizeDifference : 0);
        // it is the part that would soon be rebuilt after a flush
        assertThat(large.lookBackWhenDone() - compact.lookBackWhenDone()).isEqualTo(lookBack ? dictionarySizeDifference : 0);
        // the look-back has a group id slot for every dictionary entry
        assertThat(wider.whenDone() - large.whenDone()).isEqualTo(lookBack ? sizeOfIntArray(2_000) - sizeOfIntArray(1_600) : 0);
    }

    @Test
    public void testDictionaryCombinationsChargedOnce()
    {
        Block backingBlock = createLongSequenceBlock(0, 1_000_000);
        Block compactDictionary = createLongSequenceBlock(0, 100);
        Block compactValue = createLongsBlock(0L);
        // a small region shares, and so retains, its block's whole backing array
        Block largeDictionary = backingBlock.getRegion(0, 100);
        Block largeValue = backingBlock.getRegion(0, 1);
        long sizeDifference = largeDictionary.getRetainedSizeInBytes() - compactDictionary.getRetainedSizeInBytes() +
                largeValue.getRetainedSizeInBytes() - compactValue.getRetainedSizeInBytes();
        int[] ids = IntStream.range(0, 1_000).map(position -> position % 100).toArray();
        for (boolean getGroupIds : new boolean[] {false, true}) {
            PageCharges compact = measurePageCharges(
                    updateMemory -> createFlatGroupByHash(2, updateMemory),
                    new Page(DictionaryBlock.create(ids.length, compactDictionary, ids), RunLengthEncodedBlock.create(compactValue, ids.length)),
                    getGroupIds);
            PageCharges large = measurePageCharges(
                    updateMemory -> createFlatGroupByHash(2, updateMemory),
                    new Page(DictionaryBlock.create(ids.length, largeDictionary, ids), RunLengthEncodedBlock.create(largeValue, ids.length)),
                    getGroupIds);

            // the dictionary and the run-length encoded value are charged once, both while waiting and when kept for later pages
            assertThat(large.whileWaiting() - compact.whileWaiting()).isEqualTo(sizeDifference);
            assertThat(large.whenDone() - compact.whenDone()).isEqualTo(sizeDifference);
            // with the group id of each combination, they are the part that would soon be rebuilt after a flush
            assertThat(large.lookBackWhenDone() - compact.lookBackWhenDone()).isEqualTo(sizeDifference);
            assertThat(large.lookBackWhenDone()).isGreaterThan(largeDictionary.getRetainedSizeInBytes() + largeValue.getRetainedSizeInBytes() + sizeOfIntArray(100));
        }
    }

    private static PageCharges measurePageCharges(GroupByHashType groupByHashType, Page page, boolean getGroupIds)
    {
        return measurePageCharges(updateMemory -> groupByHashType.createGroupByHash(1, updateMemory), page, getGroupIds);
    }

    private static PageCharges measurePageCharges(Function<UpdateMemory, GroupByHash> groupByHashFactory, Page page, boolean getGroupIds)
    {
        return measurePageCharges(groupByHashFactory, ImmutableList.of(), page, getGroupIds);
    }

    private static PageCharges measurePageCharges(Function<UpdateMemory, GroupByHash> groupByHashFactory, List<Page> previousPages, Page page, boolean getGroupIds)
    {
        var memoryAvailable = new AtomicBoolean(true);
        var groupByHash = groupByHashFactory.apply(memoryAvailable::get);
        for (Page previousPage : previousPages) {
            assertThat(groupByHash.addPage(previousPage).process()).isTrue();
        }
        memoryAvailable.set(false);

        // the page outgrows the table, which reports its size and waits for memory
        Work<?> work = getGroupIds ? groupByHash.getGroupIds(page) : groupByHash.addPage(page);
        assertThat(work.process()).isFalse();
        long whileWaiting = groupByHash.getEstimatedSize();

        memoryAvailable.set(true);
        assertThat(work.process()).isTrue();
        Object groupIds = getGroupIds ? work.getResult() : null;
        PageCharges charges = new PageCharges(whileWaiting, groupByHash.getEstimatedSize(), groupByHash.getDictionaryLookBackSizeInBytes());
        if (getGroupIds) {
            // the page has the same groups when it does not wait
            assertThat(getGroupIds(groupByHash, page)).isEqualTo(groupIds);
        }

        // there are no later pages to look up once the output starts
        groupByHash.startReleasingOutput();
        assertThat(groupByHash.getDictionaryLookBackSizeInBytes()).isZero();
        return charges;
    }

    private record PageCharges(long whileWaiting, long whenDone, long lookBackWhenDone) {}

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
            // the hash keeps the run-length encoded value along with the dictionary, so only the ids differ
            assertReleasedWhenDone(new Page(largeIds, compactRle), new Page(compactIds, compactRle), getGroupIds);
        }
    }

    private static void assertReleasedWhenDone(Page page, Page compactPage, boolean getGroupIds)
    {
        assertThat(estimatedSizeWhenDone(page, getGroupIds)).isEqualTo(estimatedSizeWhenDone(compactPage, getGroupIds));
    }

    private static long estimatedSizeWhenDone(Page page, boolean getGroupIds)
    {
        GroupByHash groupByHash = createFlatGroupByHash(page.getChannelCount(), NOOP);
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

    private static GroupByHash createFlatGroupByHash(int bigintKeyCount, UpdateMemory updateMemory)
    {
        return new FlatGroupByHash(
                ImmutableList.copyOf(nCopies(bigintKeyCount, BIGINT)),
                false,
                1,
                true,
                HASH_STRATEGY_COMPILER,
                updateMemory);
    }

    @Test
    public void testBorrowedDictionary()
    {
        for (GroupByHashType type : GroupByHashType.values()) {
            GroupByHash hash = type.createGroupByHash(100, new BorrowedMemory());
            long[] values = new long[100_000];
            Block dictionary = new LongArrayBlock(values.length, Optional.empty(), values);
            Page page = new Page(DictionaryBlock.create(3, dictionary, new int[] {0, 1, 0}));
            values[0] = 10;
            values[1] = 20;
            assertThat(hash.addPage(page).process()).isTrue();
            values[0] = 20;
            values[1] = 30;
            assertThat(getGroupIds(hash, page)).containsExactly(1, 2, 1);
            values[0] = 40;
            long before = hash.getEstimatedSize();
            Work<int[]> work = hash.getGroupIds(page);
            assertThat(work.process()).isTrue();
            assertThat(hash.getEstimatedSize() - before).isEqualTo(sizeOfIntArray(3));
            assertThat(work.getResult()).containsExactly(3, 2, 3);
            assertThat(hash.getEstimatedSize()).isEqualTo(before);
            assertThat(hash.getEstimatedSize()).isLessThan(dictionary.getRetainedSizeInBytes());
        }
    }

    @Test
    public void testBorrowedLowCardinalityDictionaryReuse()
    {
        for (GroupByHashType type : GroupByHashType.values()) {
            GroupByHash hash = type.createGroupByHash(100, new BorrowedMemory());
            long[] values = {10, 20};
            Block dictionary = new LongArrayBlock(values.length, Optional.empty(), values);
            Page page = new Page(DictionaryBlock.create(8, dictionary, new int[] {0, 1, 0, 1, 0, 1, 0, 1}));
            assertThat(getGroupIds(hash, page)).containsExactly(0, 1, 0, 1, 0, 1, 0, 1);
            values[0] = 20;
            values[1] = 30;
            assertThat(getGroupIds(hash, page)).containsExactly(1, 2, 1, 2, 1, 2, 1, 2);
            values[0] = 40;
            assertThat(hash.addPage(page).process()).isTrue();
            assertThat(hash.getGroupCount()).isEqualTo(4);
            assertThat(hash.getDictionaryLookBackSizeInBytes()).isZero();
        }
    }

    @Test
    public void testBorrowedLowCardinalityDictionary()
    {
        int[] ids = IntStream.range(0, 128).map(i -> i % 32).toArray();
        Page page = new Page(DictionaryBlock.create(ids.length, createLongSequenceBlock(0, 32), ids));
        // Both paths wait at the same rehash. Only getGroupIds retains a
        // per-position group id across the wait.
        long addPage = blockedDictionaryBytes(page, false);
        long getGroupIds = blockedDictionaryBytes(page, true);
        assertThat(getGroupIds - addPage).isEqualTo(sizeOfIntArray(ids.length));
    }

    private static long blockedDictionaryBytes(Page page, boolean getGroupIds)
    {
        var memory = new BorrowedMemory();
        GroupByHash hash = GroupByHashType.FLAT.createGroupByHash(1, memory);
        long before = hash.getEstimatedSize();
        Work<?> work = getGroupIds ? hash.getGroupIds(page) : hash.addPage(page);
        int positions = page.getPositionCount();
        long mappings = sizeOfIntArray(32) + sizeOf(new short[positions]) + (getGroupIds ? sizeOfIntArray(positions) : 0);
        assertThat(hash.getEstimatedSize() - before).isEqualTo(mappings);

        memory.blocked = true;
        assertThat(work.process()).isFalse();
        long waiting = hash.getEstimatedSize();
        memory.blocked = false;
        assertThat(work.process()).isTrue();
        if (getGroupIds) {
            assertThat((int[]) work.getResult()).containsExactly(IntStream.range(0, positions).map(i -> i % 32).toArray());
        }
        assertThat(hash.getGroupCount()).isEqualTo(32);

        // Repeating a key without a dictionary must have nothing left to release.
        long released = hash.getEstimatedSize();
        assertThat(hash.addPage(new Page(RunLengthEncodedBlock.create(BIGINT, 0L, 2))).process()).isTrue();
        assertThat(hash.getEstimatedSize()).isEqualTo(released);
        return waiting;
    }

    private static class BorrowedMemory
            implements UpdateMemory
    {
        private boolean blocked;

        @Override
        public boolean update()
        {
            return !blocked;
        }

        @Override
        public boolean isInputBorrowed()
        {
            return true;
        }
    }

    @Test
    public void testMemoryReservationYieldWithDictionary()
    {
        for (GroupByHashType groupByHashType : GroupByHashType.values()) {
            // Create a page with positionCount >> expected size of groupByHash
            int dictionaryLength = 10_000;
            int length = 20_000;
            int[] ids = IntStream.range(0, dictionaryLength).toArray();
            Block valuesBlock = DictionaryBlock.create(dictionaryLength, groupByHashType.createKeySequence(0, length), ids);
            int expectedRehash = switch (groupByHashType) {
                // the array of keys in the order of their group ids grows from 1024 to 16_384
                case DENSE -> 5;
                // the first hash table has 2048 slots and grows to 16_384
                case HASH -> 4;
                // grows from 16 to 16_384 slots
                case FLAT -> 10;
            };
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
            assertThat(currentQuota.get()).isEqualTo(2 * expectedRehash);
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
            assertThat(getGroupIdsWork.getResult()).isEqualTo(ids);
            // assert we yield for every 3 rehashes
            // currentQuota is essentially the count we have successfully rehashed multiplied by 2 (as updateMemory is called twice per rehash)
            // rehash count is the same as above
            assertThat(currentQuota.get()).isEqualTo(2 * expectedRehash);
            assertThat(currentQuota.get() / 3 / 2).isEqualTo(yields);
        }
    }

    @Test
    public void testPageIndexerNullFillsTable()
    {
        int keyCount = 100;
        // two keys so far apart that they need a hash table, because a dense table for the other keys always has room for null
        Page firstPage = new Page(createLongsBlock(-1, 1_000_000));
        // the page has every key twice, so the table remembers the group ids of the dictionary entries
        int[] ids = IntStream.range(0, 2 * keyCount).map(position -> position % keyCount).toArray();
        int[] expectedIndexes = IntStream.of(ids).map(id -> 2 + id).toArray();
        // at some of these positions, null is the group that fills the table
        for (int nullPosition = 0; nullPosition < keyCount; nullPosition++) {
            Long[] values = LongStream.range(0, keyCount).boxed().toArray(Long[]::new);
            values[nullPosition] = null;
            Page page = new Page(DictionaryBlock.create(ids.length, createLongsBlock(values), ids));

            // the page indexer of a partitioned write does not wait for memory, so it must index the whole page at once
            PageIndexer pageIndexer = new GroupByHashPageIndexer(ImmutableList.of(BIGINT), HASH_STRATEGY_COMPILER);
            assertThat(pageIndexer.indexPage(firstPage)).containsExactly(0, 1);
            assertThat(pageIndexer.indexPage(page)).isEqualTo(expectedIndexes);
            assertThat(pageIndexer.getMaxIndex()).isEqualTo(keyCount + 1);
        }
    }

    @Test
    public void testDictionaryNullFillsTable()
    {
        int positionCount = 100;
        int[] ids = IntStream.range(0, positionCount).toArray();
        int[] expectedGroupIds = IntStream.range(2, 2 + positionCount).toArray();
        for (GroupByHashType groupByHashType : GroupByHashType.values()) {
            // a hash table is created with room for the page that needs it, so only a later page can fill it
            Page firstPage = new Page(groupByHashType.createKeys(0L, 1L));
            // at some of these positions, null is the group that fills the table
            for (int nullPosition = 0; nullPosition < positionCount; nullPosition++) {
                Long[] values = LongStream.range(2, 2 + positionCount).boxed().toArray(Long[]::new);
                values[nullPosition] = null;
                Page page = new Page(DictionaryBlock.create(positionCount, groupByHashType.createKeys(values), ids));

                GroupByHash groupByHash = groupByHashType.createGroupByHash(1, NOOP);
                assertThat(groupByHash.addPage(firstPage).process()).isTrue();
                assertThat(groupByHash.addPage(page).process()).isTrue();
                assertThat(groupByHash.getGroupCount()).isEqualTo(2 + positionCount);

                groupByHash = groupByHashType.createGroupByHash(1, NOOP);
                assertThat(groupByHash.addPage(firstPage).process()).isTrue();
                Work<int[]> work = groupByHash.getGroupIds(page);
                assertThat(work.process()).isTrue();
                assertThat(work.getResult()).isEqualTo(expectedGroupIds);
            }
        }
    }

    @Test
    public void testLowCardinalityDictionariesGetGroupIds()
    {
        // The 24 possible dictionary combinations are within the low cardinality threshold
        testLowCardinalityDictionariesGetGroupIds(
                BIGINT,
                createLongsBlock(0L),
                BlockAssertions.createLongDictionaryBlock(0, 100, 2),
                BlockAssertions.createLongDictionaryBlock(0, 100, 3));
        // too many strings for each to have a slot
        testLowCardinalityDictionariesGetGroupIds(
                VARCHAR,
                createStringsBlock("longer than 12 bytes"),
                BlockAssertions.createStringDictionaryBlock(0, 100, 2),
                BlockAssertions.createStringDictionaryBlock(9, 100, 3));
    }

    private static void testLowCardinalityDictionariesGetGroupIds(Type type, Block value, Block dictionaryBlock, Block otherDictionaryBlock)
    {
        // Compare group ids results from page with dictionaries and RLE (processed via low cardinality work) and the same page processed normally
        GroupByHash groupByHash = createGroupByHash(
                TEST_SESSION,
                ImmutableList.of(type, type, type, type, type),
                false,
                100,
                HASH_STRATEGY_COMPILER,
                NOOP);

        GroupByHash lowCardinalityGroupByHash = createGroupByHash(
                TEST_SESSION,
                ImmutableList.of(type, type, type, type, type),
                false,
                100,
                HASH_STRATEGY_COMPILER,
                NOOP);
        Block rleBlock = RunLengthEncodedBlock.create(value, 100);
        Block flatSameValueBlock = value.copyPositions(new int[100], 0, 100);

        Page lowCardinalityPage = new Page(dictionaryBlock, dictionaryBlock, dictionaryBlock, otherDictionaryBlock, rleBlock);
        Page page = new Page(dictionaryBlock, dictionaryBlock, dictionaryBlock, otherDictionaryBlock, flatSameValueBlock);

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
                HASH_STRATEGY_COMPILER,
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
    public void testLowCardinalityDictionariesAcrossPages()
    {
        Block first = createLongsBlock(0L, 1L, 2L, 3L, null, 5L, 6L, 7L, 8L, 9L);
        Block second = createLongSequenceBlock(0, 7);
        Block changed = createLongSequenceBlock(5, 12);
        Block value = createLongsBlock(3L);
        Block changedValue = createLongsBlock((Long) null);
        List<Page> pages = ImmutableList.of(
                // only one entry of the first dictionary, so that the next page has combinations this one does not
                new Page(DictionaryBlock.create(300, first, new int[300]), dictionaryBlock(second, 300, 2), RunLengthEncodedBlock.create(value, 300)),
                // the same dictionaries, then one that changes
                new Page(dictionaryBlock(first, 1_000, 3), dictionaryBlock(second, 1_000, 4), RunLengthEncodedBlock.create(value, 1_000)),
                new Page(dictionaryBlock(first, 400, 5), dictionaryBlock(changed, 400, 6), RunLengthEncodedBlock.create(value, 400)),
                // the run-length encoded value changes
                new Page(dictionaryBlock(first, 400, 7), dictionaryBlock(changed, 400, 8), RunLengthEncodedBlock.create(changedValue, 400)),
                // channels switch between dictionary and run-length encoding
                new Page(RunLengthEncodedBlock.create(changedValue, 400), dictionaryBlock(changed, 400, 9), dictionaryBlock(first, 400, 10)),
                // a page without dictionaries, some of whose keys are new
                new Page(createLongSequenceBlock(0, 50), createLongSequenceBlock(0, 50), createLongSequenceBlock(0, 50)),
                new Page(RunLengthEncodedBlock.create(changedValue, 300), dictionaryBlock(changed, 300, 11), dictionaryBlock(first, 300, 12)),
                new Page(dictionaryBlock(first, 300, 13), dictionaryBlock(second, 300, 14), RunLengthEncodedBlock.create(value, 300)));

        for (boolean getGroupIds : new boolean[] {false, true}) {
            // refuses each request to grow once, so that a work waits with some combinations of its page inserted
            AtomicInteger memoryUpdates = new AtomicInteger();
            GroupByHash groupByHash = createFlatGroupByHash(3, () -> memoryUpdates.getAndIncrement() % 3 != 0);
            GroupByHash expected = createFlatGroupByHash(3, NOOP);
            List<int[]> expectedGroupIds = new ArrayList<>();
            int waits = 0;
            for (Page page : pages) {
                Block[] flatBlocks = new Block[page.getChannelCount()];
                for (int channel = 0; channel < flatBlocks.length; channel++) {
                    flatBlocks[channel] = toFlatBlock(page.getBlock(channel));
                }
                Page flatPage = new Page(flatBlocks);

                boolean flat = page.getBlock(0) instanceof ValueBlock;

                // a copy that gets the page in reverse gives new combinations other group ids, which must not reach the original
                int positionCount = page.getPositionCount();
                int[] reversePositions = IntStream.range(0, positionCount).map(position -> positionCount - 1 - position).toArray();
                Work<int[]> copyWork = groupByHash.copy().getGroupIds(page.getPositions(reversePositions, 0, positionCount));
                assertThat(copyWork).isInstanceOf(flat ? FlatGroupByHash.GetNonDictionaryGroupIdsWork.class : FlatGroupByHash.GetLowCardinalityDictionaryGroupIdsWork.class);
                while (!copyWork.process()) {
                    // refused once for each time the copy grows
                }
                assertThat(copyWork.getResult()).isEqualTo(getGroupIds(expected.copy(), flatPage.getPositions(reversePositions, 0, positionCount)));

                Work<?> work = getGroupIds ? groupByHash.getGroupIds(page) : groupByHash.addPage(page);
                if (!flat) {
                    assertThat(work).isInstanceOf(getGroupIds ? FlatGroupByHash.GetLowCardinalityDictionaryGroupIdsWork.class : FlatGroupByHash.AddLowCardinalityDictionaryPageWork.class);
                }
                while (!work.process()) {
                    waits++;
                }
                expectedGroupIds.add(getGroupIds(expected, flatPage));
                if (getGroupIds) {
                    assertThat(work.getResult()).isEqualTo(expectedGroupIds.getLast());
                }
                assertThat(groupByHash.getGroupCount()).isEqualTo(expected.getGroupCount());
            }
            assertThat(waits).isGreaterThan(3);
            for (int i = 0; i < pages.size(); i++) {
                assertThat(getGroupIds(groupByHash, pages.get(i))).isEqualTo(expectedGroupIds.get(i));
            }
        }
    }

    @Test
    public void testDictionaryCombinationsReusedAcrossPages()
    {
        // 13 combinations, one of them with only nulls
        Long[] values = LongStream.range(0, 13).boxed().toArray(Long[]::new);
        values[5] = null;
        int[] ids = IntStream.range(0, 100).map(position -> position % 13).toArray();
        Block value = RunLengthEncodedBlock.create(createLongsBlock((Long) null), 100);
        Page page = new Page(DictionaryBlock.create(100, createLongsBlock(values), ids), value);
        Page otherDictionaryPage = new Page(DictionaryBlock.create(100, createLongsBlock(values), ids), value);
        Page flatPage = new Page(createLongSequenceBlock(100, 114), createLongSequenceBlock(100, 114));

        for (boolean getGroupIds : new boolean[] {false, true}) {
            AtomicBoolean memoryAvailable = new AtomicBoolean(true);
            GroupByHash groupByHash = createFlatGroupByHash(2, memoryAvailable::get);
            assertThat(groupByHash.addPage(page).process()).isTrue();
            assertThat(groupByHash.addPage(flatPage).process()).isTrue();
            // 32 slots hold less than 28 groups, so the hash must grow before it looks up a key that could be new
            assertThat(groupByHash.getGroupCount()).isEqualTo(27);
            assertThat(groupByHash.getCapacity()).isEqualTo(32);
            memoryAvailable.set(false);

            // the groups of the dictionaries are known from the first page, so nothing is looked up
            Work<?> work = getGroupIds ? groupByHash.getGroupIds(page) : groupByHash.addPage(page);
            assertThat(work.process()).isTrue();
            if (getGroupIds) {
                assertThat(work.getResult()).isEqualTo(ids);
            }
            // the same values in another dictionary are looked up
            Work<?> otherDictionaryWork = getGroupIds ? groupByHash.getGroupIds(otherDictionaryPage) : groupByHash.addPage(otherDictionaryPage);
            assertThat(otherDictionaryWork.process()).isFalse();
        }
    }

    private static Block dictionaryBlock(Block dictionary, int positionCount, int seed)
    {
        Random random = new Random(seed);
        return DictionaryBlock.create(positionCount, dictionary, random.ints(positionCount, 0, dictionary.getPositionCount()).toArray());
    }

    private static Block toFlatBlock(Block block)
    {
        BlockBuilder blockBuilder = BIGINT.createFixedSizeBlockBuilder(block.getPositionCount());
        for (int position = 0; position < block.getPositionCount(); position++) {
            if (block.isNull(position)) {
                blockBuilder.appendNull();
            }
            else {
                BIGINT.writeLong(blockBuilder, BIGINT.getLong(block, position));
            }
        }
        return blockBuilder.build();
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
        assertGroupByHashWork(singleBigintPage, ImmutableList.of(BIGINT), LongGroupByHash.GetGroupIdsWork.class);
        Page singleBigintDictionaryPage = new Page(bigintDictionaryBlock);
        assertGroupByHashWork(singleBigintDictionaryPage, ImmutableList.of(BIGINT), LongGroupByHash.GetDictionaryGroupIdsWork.class);
        Page singleBigintRlePage = new Page(bigintRleBlock);
        assertGroupByHashWork(singleBigintRlePage, ImmutableList.of(BIGINT), LongGroupByHash.GetRunLengthEncodedGroupIdsWork.class);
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

    private static void assertGroupByHashWork(Page page, List<Type> types, Class<?> clazz)
    {
        GroupByHash groupByHash = createGroupByHash(types, shouldCacheHashValue(false, types), 100, true, HASH_STRATEGY_COMPILER, NOOP);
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
