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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.trino.execution.v2.TestBatchDriver.CopyShape;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.Page;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import it.unimi.dsi.fastutil.ints.Int2IntOpenHashMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.reflect.Reflection.newProxy;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.v2.TestingBatches.batchOf;
import static io.trino.execution.v2.TestingBatches.copy;
import static io.trino.execution.v2.TestingBatches.fromPage;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestBatch
{
    @Test
    void testRepeatedComputedSlotThroughMixedProjection()
    {
        var evaluations = new AtomicInteger();
        Batch input = batchOf(10, positions -> {
            evaluations.incrementAndGet();
            assertThat(positions.getOffset()).isEqualTo(1);
            assertThat(positions.size()).isEqualTo(2);
            return positions.select(createLongSequenceBlock(10, 20));
        }, positions -> positions.select(createLongSequenceBlock(20, 30)));
        Batch sparse = input.select(positionsList(new int[] {-1, 2, 5, 8, -1}, 1, 3));
        Batch projection = sparse.project(0, 1, 0);
        Batch limited = projection.select(positionsRange(0, 2)).project(1, 2, 0);
        assertThat(evaluations).hasValue(0);
        assertThat(BIGINT.getLong(limited.block(0), 1)).isEqualTo(25);
        assertThat(BIGINT.getLong(limited.block(1), 0)).isEqualTo(12);
        assertThat(limited.block(2)).isSameAs(limited.block(1));
        assertThat(evaluations).hasValue(1);
    }

    @Test
    void testAppendToSelectedAndReorderedAliases()
    {
        var original = new AtomicInteger();
        Batch input = batchOf(8, positions -> {
            original.incrementAndGet();
            return positions.select(createLongSequenceBlock(10, 18));
        }, _ -> {
            throw new AssertionError("Dropped input loaded");
        });
        assertThat(input.project(0, 1)).isSameAs(input);
        Batch first = input.select(positionsList(new int[] {-1, 6, 1, 6, 5, 4}, 1, 5)).project(0, 0);
        Batch second = first.append(Batch.Column.fixed(createLongSequenceBlock(20, 25)))
                .select(positionsRange(1, 4))
                .acquire(true);
        Batch third = second.append(Batch.Column.fixed(createLongSequenceBlock(30, 34)))
                .select(positionsList(new int[] {0, 3, 1, 3}, 1, 3))
                .acquire(true);
        Batch result = third.project(0, 1, 2, 3, 2).select(positionsRange(0, 2)).project(3, 2, 0, 4, 1);

        assertThat(original).hasValue(0);
        assertThat(BIGINT.getLong(result.block(0), 0)).isEqualTo(33);
        assertThat(BIGINT.getLong(result.block(0), 1)).isEqualTo(31);
        assertThat(BIGINT.getLong(result.block(1), 0)).isEqualTo(24);
        assertThat(BIGINT.getLong(result.block(1), 1)).isEqualTo(22);
        assertThat(BIGINT.getLong(result.block(2), 0)).isEqualTo(14);
        assertThat(BIGINT.getLong(result.block(2), 1)).isEqualTo(16);
        assertThat(result.block(3)).isSameAs(result.block(1));
        assertThat(result.block(4)).isSameAs(result.block(2));
        assertThat(original).hasValue(1);
        assertThat(first.channelCount()).isEqualTo(2);
        assertThatThrownBy(() -> first.block(2)).isInstanceOf(IndexOutOfBoundsException.class);
        third.release();
        second.release();
    }

    @Test
    void testSeparateBranchesAndReusedSlot()
    {
        Batch root = batchOf(2, Batch.Column.fixed(createLongSequenceBlock(0, 2)));
        Batch left = root.append(Batch.Column.fixed(createLongSequenceBlock(10, 12)));
        Batch right = root.append(Batch.Column.fixed(createLongSequenceBlock(20, 22)));
        assertThatThrownBy(() -> right.block(1)).isInstanceOf(IllegalStateException.class);
        assertThat(root.channelCount()).isOne();
        Batch rightAcquired = right.acquire(false);
        assertThat(BIGINT.getLong(rightAcquired.block(1), 0)).isEqualTo(20);
        rightAcquired.release();
        assertThatThrownBy(() -> rightAcquired.block(1)).isInstanceOf(IllegalStateException.class);

        Batch leftAcquired = left.acquire(false);
        assertThat(BIGINT.getLong(leftAcquired.block(1), 0)).isEqualTo(10);
        Batch next = leftAcquired.append(Batch.Column.fixed(createLongSequenceBlock(30, 32))).acquire(true);
        assertThat(BIGINT.getLong(next.block(2), 0)).isEqualTo(30);
        next.release();
        leftAcquired.release();
        root.release();
        assertThatThrownBy(() -> left.block(0)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void testNarrowingInvalidatesPreviouslyLoadedAndNewlyLoadedSlots()
    {
        var attempts = new AtomicInteger();
        var loads = new AtomicInteger();
        Batch input = Batch.source(5, 0, _ -> {
            attempts.incrementAndGet();
            return true;
        }, _ -> {
            throw new AssertionError("No source columns");
        }).acquire(true);
        Batch unloaded = input.append(_ -> {
            throw new AssertionError("Unused slot loaded");
        }).select(positionsRange(1, 4)).acquire(true);
        Batch.Column column = positions -> {
            loads.incrementAndGet();
            return positions.select(createLongSequenceBlock(10, 14));
        };
        Batch published = unloaded.append(column).append(column).acquire(true);
        assertThat(BIGINT.getLong(published.block(1), 0)).isEqualTo(10);
        assertThat(BIGINT.getLong(published.block(2), 0)).isEqualTo(10);
        assertThat(loads).hasValue(2);
        Batch selected = published.select(positionsRange(1, 2)).acquire(true);
        assertThat(BIGINT.getLong(selected.block(1), 0)).isEqualTo(11);
        assertThat(BIGINT.getLong(selected.block(2), 1)).isEqualTo(12);
        assertThat(attempts).hasValue(2);
        assertThat(loads).hasValue(4);
        selected.release();
        published.release();
        unloaded.release();
        input.release();
    }

    @Test
    void testComputedBlockReleasedOnceUnreachable()
    {
        List<Block> loads = new ArrayList<>();
        List<Block> released = new ArrayList<>();
        Batch.Column column = new Batch.Column()
        {
            @Override
            public Block load(SelectedPositions positions)
            {
                Block block = positions.select(createLongSequenceBlock(10, 14));
                loads.add(block);
                return block;
            }

            @Override
            public void release(Block block)
            {
                released.add(block);
            }
        };
        Batch input = Batch.source(4, 0, _ -> true, _ -> {
            throw new AssertionError("No source columns");
        }).acquire(true);
        Batch published = input.append(column).acquire(true);

        // A call holds each block it loads, even once another selection replaces the cache
        Batch first = published.select(positionsRange(0, 2)).acquire(false);
        first.block(0);
        first.select(positionsRange(1, 1)).block(0);
        assertThat(released).isEmpty();
        first.release();
        assertThat(released).containsExactly(loads.get(0));

        // The cached subset dies when the next load replaces it, but a call that
        // reads the cached block holds it too
        Batch rows = published.select(positionsRange(2, 2));
        Batch second = rows.acquire(false);
        second.block(0);
        assertThat(released).containsExactly(loads.get(0), loads.get(1));
        second.release();
        Batch third = rows.acquire(false);
        assertThat(third.block(0)).isSameAs(loads.get(2));
        third.select(positionsRange(0, 1)).block(0);
        assertThat(released).hasSize(2);
        third.release();
        assertThat(released).containsExactly(loads.get(0), loads.get(1), loads.get(2));

        // Narrowing the reader invalidates the cache, and restoring the slot drops the last block
        Batch narrowed = published.select(positionsRange(1, 3)).acquire(true);
        assertThat(released).containsExactly(loads.get(0), loads.get(1), loads.get(2), loads.get(3));
        narrowed.block(0);
        narrowed.release();
        assertThat(released).hasSize(4);
        published.release();
        assertThat(loads).hasSize(5);
        assertThat(released).containsExactlyElementsOf(loads);
        input.release();
    }

    @Test
    void testFailedLoadAfterCachedSubsetReleased()
    {
        List<Block> loads = new ArrayList<>();
        List<Block> released = new ArrayList<>();
        AtomicBoolean fail = new AtomicBoolean();
        RuntimeException failure = new IllegalStateException("load failed");
        Batch.Column column = new Batch.Column()
        {
            @Override
            public Block load(SelectedPositions positions)
            {
                if (fail.get()) {
                    throw failure;
                }
                Block block = positions.select(createLongSequenceBlock(10, 14));
                loads.add(block);
                return block;
            }

            @Override
            public void release(Block block)
            {
                released.add(block);
            }
        };
        Batch input = Batch.source(4, 0, _ -> true, _ -> {
            throw new AssertionError("No source columns");
        }).acquire(true);
        Batch published = input.append(column).acquire(true);
        Batch first = published.select(positionsRange(0, 2)).acquire(false);
        first.block(0);
        first.release();
        assertThat(released).isEmpty();

        // The read drops the cached subset before the load fails, and the failure propagates
        Batch rows = published.select(positionsRange(2, 2));
        Batch second = rows.acquire(false);
        fail.set(true);
        assertThatThrownBy(() -> second.block(0)).isSameAs(failure);
        assertThat(released).containsExactly(loads.get(0));
        second.release();
        assertThat(released).hasSize(1);

        // A later read recomputes the subset
        fail.set(false);
        Batch third = rows.acquire(false);
        assertThat(third.block(0)).isSameAs(loads.get(1));
        third.release();
        published.release();
        assertThat(released).containsExactlyElementsOf(loads);
        input.release();
    }

    @Test
    void testCompactAndNestedRunLengthEncoding()
    {
        Slice bytes = utf8Slice("old");
        var value = new VariableWidthBlock(1, bytes, new int[] {0, 3}, Optional.empty());
        Block repeated = RunLengthEncodedBlock.create(value, 5);
        // A direct copyPositions would still alias the compact bytes.
        Block control = repeated.copyPositions(new int[] {1, 2}, 0, 2);
        var row = RowBlock.fromFieldBlocks(5, new Block[] {repeated});
        int[] ids = {4, 2, 2, 3};
        Block dictionary = DictionaryBlock.create(4, row, ids);
        var array = ArrayBlock.fromElementBlock(2, Optional.empty(), new int[] {0, 1, 5}, repeated);
        var map = MapBlock.fromKeyValueBlock(
                Optional.empty(), new int[] {0, 1, 5}, createLongSequenceBlock(0, 5), repeated, new MapType(BIGINT, VARCHAR, new TypeOperators()));
        int[] same = {0, 0};
        Page copy = copy(fromPage(new Page(
                repeated.getRegion(1, 2),
                dictionary.getRegion(1, 2),
                array,
                map,
                DictionaryBlock.create(2, array, same),
                DictionaryBlock.create(2, map, same))));

        bytes.setByte(0, 'g');
        ids[1] = -1;
        assertThat(VARCHAR.getSlice(control, 0)).isEqualTo(utf8Slice("gld"));
        assertThat(VARCHAR.getSlice(copy.getBlock(0), 1)).isEqualTo(utf8Slice("old"));
        assertThat(VARCHAR.getSlice(RowBlock.getRowFieldsFromBlock(copy.getBlock(1)).getFirst(), 1)).isEqualTo(utf8Slice("old"));
        assertThat(VARCHAR.getSlice(((ArrayBlock) copy.getBlock(2)).getElementsBlock(), 4)).isEqualTo(utf8Slice("old"));
        assertThat(VARCHAR.getSlice(((MapBlock) copy.getBlock(3)).getValueBlock(), 4)).isEqualTo(utf8Slice("old"));
        assertThat(VARCHAR.getSlice(((ArrayBlock) copy.getBlock(4).getUnderlyingValueBlock()).getElementsBlock(), 0)).isEqualTo(utf8Slice("old"));
        assertThat(VARCHAR.getSlice(((MapBlock) copy.getBlock(5).getUnderlyingValueBlock()).getValueBlock(), 0)).isEqualTo(utf8Slice("old"));
    }

    @Test
    void testNestedCopyCopiesLeafOnceAndPreservesMapHashTables()
    {
        TypeOperators typeOperators = new TypeOperators();
        int[] positions = {0, 1};
        for (int depth = 1; depth <= 3; depth++) {
            AtomicInteger rowCopies = new AtomicInteger();
            Block row = countingLeaf(createStringsBlock("a", "b"), rowCopies);
            for (int level = 0; level < depth; level++) {
                row = RowBlock.fromFieldBlocks(2, new Block[] {row});
            }
            BatchCopy.copy(row, positions, 0, 2);
            assertThat(rowCopies).hasValue(1);

            AtomicInteger arrayCopies = new AtomicInteger();
            Block array = countingLeaf(createStringsBlock("a", "b"), arrayCopies);
            for (int level = 0; level < depth; level++) {
                array = ArrayBlock.fromElementBlock(2, Optional.empty(), new int[] {0, 1, 2}, array);
            }
            BatchCopy.copy(array, positions, 0, 2);
            assertThat(arrayCopies).hasValue(1);

            AtomicInteger mapCopies = new AtomicInteger();
            Block map = countingLeaf(createStringsBlock("a", "b"), mapCopies);
            Type valueType = VARCHAR;
            for (int level = 0; level < depth; level++) {
                MapType mapType = new MapType(BIGINT, valueType, typeOperators);
                map = MapBlock.fromKeyValueBlock(Optional.empty(), new int[] {0, 1, 2}, createLongSequenceBlock(0, 2), map, mapType);
                valueType = mapType;
            }
            BatchCopy.copy(map, positions, 0, 2);
            assertThat(mapCopies).hasValue(1);

            AtomicInteger variantMetadataCopies = new AtomicInteger();
            AtomicInteger variantValueCopies = new AtomicInteger();
            Block variant = VariantBlock.create(
                    2,
                    countingLeaf(createStringsBlock("m0", "m1"), variantMetadataCopies),
                    countingLeaf(createStringsBlock("v0", "v1"), variantValueCopies),
                    Optional.empty());
            for (int level = 1; level < depth; level++) {
                variant = RowBlock.fromFieldBlocks(2, new Block[] {variant});
            }
            BatchCopy.copy(variant, positions, 0, 2);
            assertThat(variantMetadataCopies).hasValue(1);
            assertThat(variantValueCopies).hasValue(1);
        }

        Slice values = utf8Slice("alpha");
        VariableWidthBlock valueBlock = new VariableWidthBlock(2, values, new int[] {0, 2, 5}, Optional.empty());
        MapType mapType = new MapType(BIGINT, VARCHAR, typeOperators);
        MapBlock inputMap = MapBlock.fromKeyValueBlock(Optional.empty(), new int[] {0, 1, 2}, createLongSequenceBlock(10, 12), valueBlock, mapType);
        inputMap.getMap(0).seekKeyExact(10L);
        assertThat(inputMap.isHashTablesPresent()).isTrue();

        MapBlock copied = (MapBlock) BatchCopy.copy(inputMap, positions, 0, 2);
        values.setByte(0, 'x');
        assertThat(copied.isHashTablesPresent()).isTrue();
        assertThat(copied.getMap(0).seekKeyExact(10L)).isZero();
        assertThat(VARCHAR.getSlice(copied.getValueBlock(), 0)).isEqualTo(utf8Slice("al"));
    }

    @Test
    void testDeeplyNestedAndRegionRunLengthEncodingDetachment()
    {
        Slice bytes = utf8Slice("old");
        VariableWidthBlock value = new VariableWidthBlock(1, bytes, new int[] {0, 3}, Optional.empty());
        Block repeated = RunLengthEncodedBlock.create(value, 5);
        RowBlock innerRow = RowBlock.fromFieldBlocks(5, new Block[] {repeated});
        RowBlock outerRow = RowBlock.fromFieldBlocks(5, new Block[] {innerRow});
        RowBlock regionRow = innerRow.getRegion(1, 2);
        ArrayBlock multiElementArray = ArrayBlock.fromElementBlock(2, Optional.empty(), new int[] {0, 2, 5}, repeated);
        Block collapsedArrayDict = DictionaryBlock.create(2, multiElementArray, new int[] {0, 0});
        Block uniqueDict = DictionaryBlock.create(2, innerRow, new int[] {3, 1});
        ArrayBlock arrayOfArray = ArrayBlock.fromElementBlock(2, Optional.empty(), new int[] {0, 1, 2}, multiElementArray);

        Page copiedSingle = copy(fromPage(new Page(
                outerRow.getRegion(0, 2),
                regionRow,
                uniqueDict,
                arrayOfArray)).select(positionsList(new int[] {0}, 0, 1)));
        Page copiedCollapsed = copy(fromPage(new Page(collapsedArrayDict)));

        bytes.setByte(0, 'z');
        RowBlock copiedOuter = (RowBlock) copiedSingle.getBlock(0);
        RowBlock copiedInner = (RowBlock) copiedOuter.getFieldBlocks().getFirst();
        assertThat(VARCHAR.getSlice(copiedInner.getFieldBlocks().getFirst(), 0)).isEqualTo(utf8Slice("old"));
        assertThat(VARCHAR.getSlice(((RowBlock) copiedSingle.getBlock(1)).getFieldBlocks().getFirst(), 0)).isEqualTo(utf8Slice("old"));
        assertThat(VARCHAR.getSlice(((RowBlock) copiedSingle.getBlock(2)).getFieldBlocks().getFirst(), 0)).isEqualTo(utf8Slice("old"));
        ArrayBlock copiedNestedArray = (ArrayBlock) ((ArrayBlock) copiedSingle.getBlock(3)).getElementsBlock();
        assertThat(VARCHAR.getSlice(copiedNestedArray.getElementsBlock(), 1)).isEqualTo(utf8Slice("old"));
        assertThat(VARCHAR.getSlice(((ArrayBlock) copiedCollapsed.getBlock(0).getUnderlyingValueBlock()).getElementsBlock(), 1)).isEqualTo(utf8Slice("old"));
    }

    private static ValueBlock countingLeaf(ValueBlock delegate, AtomicInteger count)
    {
        return newProxy(ValueBlock.class, (_, method, arguments) -> {
            Object result = method.invoke(delegate, arguments);
            if (method.getName().equals("copyPositions")) {
                count.incrementAndGet();
                return countingLeaf((ValueBlock) result, count);
            }
            if (method.getName().equals("getRegion")) {
                return countingLeaf((ValueBlock) result, count);
            }
            return result;
        });
    }

    @Test
    void testDetachedSelectionSurvivesSourceReuse()
    {
        long[] values = {1, 2, 3, 4};
        long[] validity = {0b1011};
        int[] positions = {-1, 3, 2, 1, -1};
        Batch input = fromPage(new Page(new LongArrayBlock(4, Optional.of(validity), values)));
        SelectedPositions selection = positionsList(positions, 1, 3);
        Page retained = copy(input.select(selection));
        positions[1] = 0;
        validity[0] = 0;
        values[3] = 42;
        Block block = retained.getBlock(0);
        assertThat(block.isNull(0)).isFalse();
        assertThat(BIGINT.getLong(block, 0)).isEqualTo(4);
        assertThat(block.isNull(1)).isTrue();
        assertThat(BIGINT.getLong(block, 2)).isEqualTo(2);
    }

    @Test
    void testCopyKeepsComputedSubsetAcrossReentrantLoad()
    {
        var calls = new AtomicInteger();
        Batch input = fromPage(new Page(createLongSequenceBlock(10, 18)));
        Batch computed = input.append(positions -> {
            calls.incrementAndGet();
            return input.select(positions).block(0);
        }).acquire(true);
        Batch sparse = computed.select(positionsList(new int[] {-1, 1, 3, 5, 7}, 1, 4));
        Batch mixed = sparse.append(positions -> {
            // This read replaces the earlier result in the same slot's cache.
            assertThat(BIGINT.getLong(computed.select(positionsRange(0, 1)).block(1), 0)).isEqualTo(10);
            return positions.select(createLongSequenceBlock(20, 24));
        }).acquire(true);
        Page copy = copy(mixed.select(positionsList(new int[] {1, 3}, 0, 2)).project(1, 2, 0));
        mixed.release();
        computed.release();
        assertThat(calls).hasValue(2);
        assertThat(BIGINT.getLong(copy.getBlock(0), 0)).isEqualTo(13);
        assertThat(BIGINT.getLong(copy.getBlock(0), 1)).isEqualTo(17);
        assertThat(BIGINT.getLong(copy.getBlock(1), 0)).isEqualTo(21);
        assertThat(BIGINT.getLong(copy.getBlock(1), 1)).isEqualTo(23);
        assertThat(BIGINT.getLong(copy.getBlock(2), 0)).isEqualTo(13);
        assertThat(BIGINT.getLong(copy.getBlock(2), 1)).isEqualTo(17);
    }

    @Test
    void testViewsOverSameRowsShareOneCopyOfPositions()
    {
        int[] rows = {-1, 3, 0, 2, -1};
        int[] subset = {2, 0};
        // a reader column and two results computed over the reader's rows
        Batch input = Batch.source(4, 1, _ -> false, _ -> createLongSequenceBlock(0, 4))
                .append(Batch.Column.fixed(createLongSequenceBlock(10, 14)))
                .append(Batch.Column.fixed(createLongSequenceBlock(20, 24)))
                .acquire(true);
        Batch selected = input.select(positionsList(rows, 1, 3));
        // and two results computed over the selected rows, in their coordinates
        Batch later = selected.append(Batch.Column.fixed(createLongSequenceBlock(30, 33)))
                .append(Batch.Column.fixed(createLongSequenceBlock(40, 43)))
                .select(positionsList(subset, 0, 2))
                .acquire(true);
        // keys that alternate between the two coordinates
        Block[] keys = later.blocks(new int[] {3, 2, 4, 1, 0});
        Batch other = selected.select(positionsList(subset, 0, 2));
        Page copy = copy(other.project(2, 1));
        // The caller may reuse its positions once the views are taken
        Arrays.fill(rows, 0);
        Arrays.fill(subset, 0);

        assertBlockEquals(BIGINT, keys[0], createLongsBlock(32, 30));
        assertBlockEquals(BIGINT, keys[1], createLongsBlock(22, 23));
        assertBlockEquals(BIGINT, keys[2], createLongsBlock(42, 40));
        assertBlockEquals(BIGINT, keys[3], createLongsBlock(12, 13));
        assertBlockEquals(BIGINT, keys[4], createLongsBlock(2, 3));
        assertBlockEquals(BIGINT, copy.getBlock(0), createLongsBlock(22, 23));
        assertBlockEquals(BIGINT, copy.getBlock(1), createLongsBlock(12, 13));
        // The views over the reader's rows share one copy of them, and the views
        // in the coordinates of the selected rows share another.
        int[] ids = rawIds(keys[4]);
        assertThat(rawIds(keys[3])).isSameAs(ids);
        assertThat(rawIds(keys[1])).isSameAs(ids);
        assertThat(rawIds(keys[0])).isNotSameAs(ids);
        assertThat(rawIds(keys[2])).isSameAs(rawIds(keys[0]));
        // So do the views a copy takes, which the batch keeps for later reads
        assertThat(rawIds(other.block(2))).isSameAs(rawIds(other.block(1)));
    }

    private static int[] rawIds(Block block)
    {
        return ((DictionaryBlock) block).getRawIds();
    }

    @Test
    void testCopyDoesNotExpandRepeatedPositions()
    {
        var bytes = utf8Slice("a".repeat(64 * 1024) + "b");
        var values = new VariableWidthBlock(2, bytes, new int[] {0, bytes.length() - 1, bytes.length()}, Optional.empty());
        var dictionary = (DictionaryBlock) DictionaryBlock.create(2, values, new int[] {1, 0});
        // A dictionary known to have unique ids can copy positions straight
        // from its values. Both routes must still compact repeated selections.
        assertThat(dictionary.isCompact()).isTrue();
        int[] repeated = new int[32];
        Page flat = copy(fromPage(new Page(values)).select(positionsList(repeated, 0, repeated.length)));
        Arrays.fill(repeated, 1);
        Page encoded = copy(fromPage(new Page(dictionary)).select(positionsList(repeated, 0, repeated.length)));
        bytes.setByte(0, 'x');
        for (Page copy : List.of(flat, encoded)) {
            assertThat(copy.getPositionCount()).isEqualTo(repeated.length);
            assertThat(copy.getBlock(0)).isInstanceOf(RunLengthEncodedBlock.class);
            assertThat(VARCHAR.getSlice(copy.getBlock(0), 31).getByte(0)).isEqualTo((byte) 'a');
        }
    }

    @Test
    void testInvalidSelectionAndLoader()
    {
        Batch input = batchOf(3, _ -> createLongSequenceBlock(0, 2));
        assertThatThrownBy(() -> input.select(positionsRange(2, 2))).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> input.select(positionsList(new int[] {0, 3}, 0, 2))).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> input.block(0)).isInstanceOf(IllegalArgumentException.class).hasMessage("Wrong column position count");
        assertThat(copy(input.project()).getPositionCount()).isEqualTo(3);
    }

    @Test
    void testReaderRelativePositionsCachedAcrossColumnsAndInvalidatedOnNarrow()
    {
        AtomicInteger narrows = new AtomicInteger();
        AtomicReference<SelectedPositions> offered = new AtomicReference<>();
        Block[] firstCols = {
                createLongSequenceBlock(0, 4),
                createLongSequenceBlock(10, 14),
                createLongSequenceBlock(20, 24),
                createLongSequenceBlock(30, 34),
        };
        Batch input = Batch.source(8, 4, positions -> {
            offered.set(positions);
            return narrows.incrementAndGet() == 1;
        }, channel -> firstCols[channel]);
        Batch s1 = input.select(positionsList(new int[] {0, 2, 4, 6}, 0, 4)).acquire(true);
        Batch s2 = s1.select(positionsList(new int[] {0, 1, 2}, 0, 3));
        Batch s3 = s2.select(positionsList(new int[] {0, 2}, 0, 2)).acquire(true);
        SelectedPositions translated = offered.get();
        assertThat(translated.isList()).isTrue();
        assertThat(translated.getPositions()).containsExactly(0, 2);
        // Subsequent reader-relative lookups reuse the exact translated positions from narrow().
        assertThat(s3.relativePositions()).isSameAs(translated);
        assertBlockEquals(BIGINT, s3.block(0), createLongsBlock(0, 2));
        assertBlockEquals(BIGINT, s3.block(3), createLongsBlock(30, 32));
        assertThat(s3.relativePositions()).isSameAs(translated);
        s3.release();
        s1.release();
        input.release();

        // A later accepted narrow updates reader coordinates and invalidates the cached mapping.
        AtomicInteger secondNarrows = new AtomicInteger();
        AtomicReference<SelectedPositions> secondOffered = new AtomicReference<>();
        Batch second = Batch.source(8, 2, positions -> {
            secondOffered.set(positions);
            return secondNarrows.incrementAndGet() <= 2;
        }, channel -> secondNarrows.get() == 1 ? createLongSequenceBlock(channel * 10, channel * 10 + 4) : createLongSequenceBlock(channel * 100, channel * 100 + 2));
        Batch n1 = second.select(positionsList(new int[] {0, 2, 4, 6}, 0, 4)).acquire(true);
        Batch n2 = n1.select(positionsList(new int[] {0, 1, 2}, 0, 3));
        Batch n3 = n2.select(positionsList(new int[] {0, 2}, 0, 2));
        // Cache against n1's coordinates before narrowing.
        SelectedPositions beforeNarrow = n3.relativePositions();
        assertThat(n3.relativePositions()).isSameAs(beforeNarrow);
        assertBlockEquals(BIGINT, n3.block(0), createLongsBlock(0, 2));
        // Narrowing reuses the cached mapping, then advances current and invalidates the cache.
        Batch narrowed = n3.acquire(true);
        assertThat(secondNarrows).hasValue(2);
        assertThat(secondOffered.get()).isSameAs(beforeNarrow);
        SelectedPositions afterNarrow = narrowed.relativePositions();
        assertThat(afterNarrow).isNotSameAs(beforeNarrow);
        assertThat(afterNarrow.isList()).isFalse();
        assertThat(afterNarrow.getOffset()).isZero();
        assertThat(afterNarrow.size()).isEqualTo(2);
        assertBlockEquals(BIGINT, narrowed.block(0), createLongsBlock(0, 1));
        assertBlockEquals(BIGINT, narrowed.block(1), createLongsBlock(100, 101));
        narrowed.release();
        n1.release();
        second.release();
    }

    @Test
    void testUnselectedReaderBlocks()
    {
        Block reader = createLongSequenceBlock(0, 4);
        Batch input = Batch.source(4, 1, _ -> false, _ -> reader)
                .append(Batch.Column.fixed(createLongSequenceBlock(10, 14)))
                .acquire(true);
        SelectedPositions rows = positionsList(new int[] {3, 1, 2}, 1, 2);
        Batch selected = input.select(rows);
        // The reader's own block, read at the rows' own positions
        assertThat(selected.unselectedPositions(List.of(0, 0))).isSameAs(rows);
        assertThat(selected.unselectedBlock(0)).isSameAs(reader);
        assertThat(selected.unselectedPositionCount()).isEqualTo(4);
        // A computed column has no reader block
        assertThat(selected.unselectedPositions(List.of(0, 1))).isNull();
        assertThat(selected.unselectedPositions(List.of())).isNull();
    }

    @Test
    void testCopyDeduplicatesRepeatedChannelsAndKeepsPageRouteIndependent()
    {
        var copies = new AtomicInteger();
        Block strings = countingLeaf(createStringsBlock("alpha", "beta", "gamma"), copies);
        Block dictionary = DictionaryBlock.create(3, createStringsBlock("x", "yz"), new int[] {0, 1, 0});
        Batch projected = fromPage(new Page(strings, dictionary)).project(0, 0, 1, 1);

        var sharedGrants = new ArrayList<Long>();
        Batch.CopiedPage shared = projected.copyPage(sharedGrants::add, true);
        assertThat(copies).hasValue(1);
        assertThat(shared.page().getBlock(1)).isSameAs(shared.page().getBlock(0));
        assertThat(shared.page().getBlock(3)).isSameAs(shared.page().getBlock(2));
        assertThat(sharedGrants).hasSize(3);
        assertThat(shared.retainedBytes()).isEqualTo(
                Page.getInstanceSizeInBytes(4) +
                        shared.page().getBlock(0).getRetainedSizeInBytes() +
                        shared.page().getBlock(2).getRetainedSizeInBytes());
        assertThat(shared.page().getRetainedSizeInBytes()).isGreaterThan(shared.retainedBytes());

        copies.set(0);
        var independentGrants = new ArrayList<Long>();
        Batch.CopiedPage independent = projected.copyPage(independentGrants::add, false);
        assertThat(copies).hasValue(2);
        assertThat(independent.page().getBlock(1)).isNotSameAs(independent.page().getBlock(0));
        assertThat(independent.page().getBlock(3)).isNotSameAs(independent.page().getBlock(2));
        assertThat(independentGrants).hasSize(5);
        assertThat(independent.retainedBytes()).isEqualTo(independent.page().getRetainedSizeInBytes());
    }

    @Test
    void testLoadedBytesDeduplicatesRepeatedChannelsAndStablePageStaysZeroCopy()
    {
        Block values = createStringsBlock("alpha", "beta", "gamma", "delta");
        Page page = new Page(values);
        Batch projected = Batch.stable(page).project(0, 0, 0);
        assertThat(projected.loadedBytes()).isEqualTo(values.getSizeInBytes());
        Page stable = projected.stablePage();
        assertThat(stable).isNotNull();
        assertThat(stable.getBlock(0)).isSameAs(values);
        assertThat(stable.getBlock(1)).isSameAs(values);
        assertThat(stable.getBlock(2)).isSameAs(values);

        Batch slice = projected.select(positionsRange(1, 2));
        assertThat(slice.loadedBytes()).isEqualTo(values.getRegionSizeInBytes(1, 2));
        assertThat(slice.stablePage()).isNotNull();
        assertThat(projected.select(positionsList(new int[] {0, 2}, 0, 2)).project().loadedBytes()).isZero();

        // Exercise the wide (> 64 base channels) deduplication fallback.
        Block[] wideBlocks = new Block[66];
        Arrays.fill(wideBlocks, createLongSequenceBlock(0, 4));
        Batch wide = Batch.stable(new Page(wideBlocks)).project(0, 65, 0, 65);
        assertThat(wide.loadedBytes()).isEqualTo(wideBlocks[0].getSizeInBytes() + wideBlocks[65].getSizeInBytes());
    }

    @Test
    void testStructuralRowDroppedParentOrderingAndLoadedBytes()
    {
        // Dropped parent: r.a is never copied when only r.b and r.c survive
        var unusedCopies = new AtomicInteger();
        var fieldBCopies = new AtomicInteger();
        RowBlock rawRow = RowBlock.fromFieldBlocks(3, new Block[] {
                countingLeaf(createStringsBlock("a0", "a1", "a2"), unusedCopies),
                countingLeaf(createStringsBlock("b0", "b1", "b2"), fieldBCopies),
                createLongSequenceBlock(10, 13),
        });
        Batch extracted = fromPage(new Page(rawRow))
                .project(1, new int[] {1, 2}, new Batch.Column[] {
                        Batch.projectRowField(0, 1),
                        Batch.projectRowField(0, 2),
                })
                .acquire(true);
        Batch.CopiedPage droppedParent = extracted.copyPage(_ -> {}, true);
        assertThat(unusedCopies).hasValue(0);
        assertThat(fieldBCopies).hasValue(1);
        assertBlockEquals(VARCHAR, droppedParent.page().getBlock(0), createStringsBlock("b0", "b1", "b2"));
        extracted.release();

        // Ordering fixpoint: [ROW(r, a), r.b] where r.b is at a higher address than ROW(r, a).
        // r must still be marked needed before deciding derived extracts so r.b copies once.
        unusedCopies.set(0);
        fieldBCopies.set(0);
        Block a = createLongSequenceBlock(0, 3);
        Batch ordered = fromPage(new Page(rawRow, a))
                .project(2, new int[] {2, 3}, new Batch.Column[] {
                        Batch.projectRow(0, 1),
                        Batch.projectRowField(0, 1),
                })
                .acquire(true);
        Batch.CopiedPage orderedCopy = ordered.copyPage(_ -> {}, true);
        assertThat(unusedCopies).hasValue(1);
        assertThat(fieldBCopies).hasValue(1);
        RowBlock outerPacked = (RowBlock) orderedCopy.page().getBlock(0);
        RowBlock innerDetached = (RowBlock) outerPacked.getFieldBlock(0);
        assertThat(orderedCopy.page().getBlock(1)).isSameAs(innerDetached.getFieldBlock(1));
        long outerShell = outerPacked.getRetainedSizeInBytes()
                - outerPacked.getFieldBlock(0).getRetainedSizeInBytes()
                - outerPacked.getFieldBlock(1).getRetainedSizeInBytes();
        assertThat(orderedCopy.retainedBytes()).isEqualTo(
                Page.getInstanceSizeInBytes(2) +
                        outerPacked.getFieldBlock(0).getRetainedSizeInBytes() +
                        outerPacked.getFieldBlock(1).getRetainedSizeInBytes() +
                        outerShell);
        ordered.release();

        // Short-circuit projectRowField over projectRow, plus loadedBytes accounting
        Block b = createStringsBlock("b0", "b1", "b2");
        Block c = createStringsBlock("c0", "c1", "c2");
        Batch roundTrip = Batch.stable(new Page(a, b, c))
                .project(3, null, new Batch.Column[] {
                        Batch.projectRow(1, 2),
                        Batch.projectRowField(3, 0),
                })
                .acquire(true);
        assertThat(roundTrip.loadedBytes()).isEqualTo(a.getSizeInBytes() + b.getSizeInBytes() + c.getSizeInBytes());
        assertThat(roundTrip.project(3).loadedBytes()).isEqualTo(b.getSizeInBytes() + c.getSizeInBytes());
        Batch.CopiedPage roundTripCopy = roundTrip.copyPage(_ -> {}, true);
        assertThat(roundTripCopy.page().getBlock(4)).isSameAs(roundTripCopy.page().getBlock(1));
        roundTrip.release();

        // append() rejects structural column descriptors
        Batch base = fromPage(new Page(a));
        assertThatThrownBy(() -> base.append(Batch.projectRow(0))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> base.append(Batch.projectRowField(0, 0))).isInstanceOf(IllegalArgumentException.class);
        base.release();

        // Plain RowBlock containing a DictionaryBlock field
        Block rowOfDict = RowBlock.fromFieldBlocks(4, new Block[] {
                DictionaryBlock.create(4, createStringsBlock("d0", "d1"), new int[] {0, 1, 0, 1}),
        });
        Batch rowOfDictBatch = fromPage(new Page(rowOfDict))
                .project(1, null, new Batch.Column[] {Batch.projectRowField(0, 0)})
                .acquire(true);
        Batch.CopiedPage rowOfDictCopy = rowOfDictBatch.copyPage(_ -> {}, true);
        RowBlock detachedRowOfDict = (RowBlock) rowOfDictCopy.page().getBlock(0);
        assertThat(rowOfDictCopy.page().getBlock(1)).isSameAs(detachedRowOfDict.getFieldBlock(0));
        assertThat(rowOfDictCopy.retainedBytes()).isEqualTo(Page.getInstanceSizeInBytes(2) + detachedRowOfDict.getRetainedSizeInBytes());
        rowOfDictBatch.release();
    }

    @Test
    void testStructuralSlotsHoldChildLoadsAcrossDeliveries()
    {
        List<Block> loads = new ArrayList<>();
        List<Block> released = new ArrayList<>();
        Batch.Column leaf = new Batch.Column()
        {
            @Override
            public Block load(SelectedPositions positions)
            {
                Block block = positions.select(createLongSequenceBlock(10, 14));
                loads.add(block);
                return block;
            }

            @Override
            public void release(Block block)
            {
                released.add(block);
            }
        };
        Batch input = Batch.source(4, 0, _ -> false, _ -> {
            throw new AssertionError("No source columns");
        }).acquire(true);
        Batch withRow = input.project(0, null, new Batch.Column[] {leaf, Batch.projectRow(0)}).acquire(true);

        // First delivery reads the PackRow, holding the leaf load for positions [0, 2).
        Batch first = withRow.select(positionsRange(0, 2)).acquire(false);
        RowBlock firstRow = (RowBlock) first.block(1);
        assertThat(BIGINT.getLong(firstRow.getFieldBlock(0), 1)).isEqualTo(11);
        assertThat(loads).hasSize(1);
        assertThat(released).isEmpty();

        // A second selection replaces the leaf slot's cache while first is still active.
        // The first leaf load must stay alive until first releases.
        Batch second = withRow.select(positionsRange(2, 2)).acquire(false);
        RowBlock secondRow = (RowBlock) second.block(1);
        assertThat(BIGINT.getLong(secondRow.getFieldBlock(0), 0)).isEqualTo(12);
        assertThat(loads).hasSize(2);
        assertThat(released).isEmpty();

        first.release();
        assertThat(released).containsExactly(loads.get(0));
        second.release();
        withRow.release();
        assertThat(released).containsExactlyElementsOf(loads);
        input.release();
    }

    @Test
    void testSingleRowAndNullRunViewsDetachAndStructural()
    {
        // Dictionary and RLE unwrap in O(1), zero-copy in-flight views, and stablePage() == null.
        ValueBlock sourceStrings = createStringsBlock("alpha", "beta", "gamma");
        Block dictionary = DictionaryBlock.create(3, sourceStrings, new int[] {2, 0, 1});
        ValueBlock singleValue = createStringsBlock("only");
        Block rle = RunLengthEncodedBlock.create(singleValue, 4);

        Batch stable = Batch.stable(new Page(createLongSequenceBlock(0, 4)));
        Batch withConstants = stable.project(1, null, new Batch.Column[] {
                        Batch.Column.singleRow(dictionary, 2),
                        Batch.Column.singleRow(rle, 3),
                        Batch.Column.nullRun(VARCHAR),
                })
                .acquire(true);
        assertThat(withConstants.stablePage()).isNull();

        RunLengthEncodedBlock fromDict = (RunLengthEncodedBlock) withConstants.block(1);
        assertThat(fromDict.getPositionCount()).isEqualTo(4);
        assertThat(VARCHAR.getSlice(fromDict, 3)).isEqualTo(utf8Slice("beta"));
        assertThat(fromDict.getValue().getRetainedSizeInBytes()).isEqualTo(sourceStrings.getRetainedSizeInBytes());
        assertBlockEquals(VARCHAR, withConstants.block(2), RunLengthEncodedBlock.create(singleValue, 4));
        assertThat(((RunLengthEncodedBlock) withConstants.block(2)).getValue()).isSameAs(singleValue);
        assertBlockEquals(VARCHAR, withConstants.block(3), RunLengthEncodedBlock.create(VARCHAR.createNullBlock(), 4));

        // Selected subset, single-row, and empty views
        Batch listSelected = withConstants.select(positionsList(new int[] {3, 1}, 0, 2));
        assertThat(listSelected.block(1)).isInstanceOf(RunLengthEncodedBlock.class);
        assertThat(listSelected.block(1).getPositionCount()).isEqualTo(2);
        assertThat(VARCHAR.getSlice(listSelected.block(1), 1)).isEqualTo(utf8Slice("beta"));
        assertThat(listSelected.block(3).getPositionCount()).isEqualTo(2);
        assertThat(listSelected.block(3).isNull(0)).isTrue();

        Batch oneRow = withConstants.select(positionsRange(0, 1));
        assertThat(oneRow.block(2)).isSameAs(singleValue);
        assertThat(oneRow.block(3).getPositionCount()).isEqualTo(1);
        assertThat(oneRow.block(3).isNull(0)).isTrue();

        Batch empty = withConstants.select(positionsRange(0, 0));
        assertThat(empty.block(1).getPositionCount()).isZero();
        assertThat(empty.block(3).getPositionCount()).isZero();

        // Detaching a 1-row SingleRow must copy via BatchCopy.copy (never return singleValue uncopied),
        // reserving the RLE shell plus 1-position payload and sharing only when shareLeaves is true.
        var sharedSingleGrants = new ArrayList<Long>();
        Batch.CopiedPage sharedSingle = withConstants.project(2, 2).copyPage(sharedSingleGrants::add, true);
        RunLengthEncodedBlock detachedSingle = (RunLengthEncodedBlock) sharedSingle.page().getBlock(0);
        assertThat(detachedSingle.getValue()).isNotSameAs(singleValue);
        assertThat(sharedSingle.page().getBlock(1)).isSameAs(detachedSingle);
        assertThat(sharedSingleGrants).containsExactly(
                Page.getInstanceSizeInBytes(2) + instanceSize(RunLengthEncodedBlock.class) + singleValue.getRegionSizeInBytes(0, 1) - 1);
        assertThat(sharedSingle.retainedBytes()).isEqualTo(Page.getInstanceSizeInBytes(2) + detachedSingle.getRetainedSizeInBytes());

        Batch.CopiedPage oneRowSingle = oneRow.project(2).copyPage(_ -> {}, true);
        assertThat(oneRowSingle.page().getBlock(0)).isNotSameAs(singleValue);
        assertThat(VARCHAR.getSlice(oneRowSingle.page().getBlock(0), 0)).isEqualTo(utf8Slice("only"));

        Batch.CopiedPage independentSingle = withConstants.project(2, 2).copyPage(_ -> {}, false);
        RunLengthEncodedBlock firstSingle = (RunLengthEncodedBlock) independentSingle.page().getBlock(0);
        RunLengthEncodedBlock secondSingle = (RunLengthEncodedBlock) independentSingle.page().getBlock(1);
        assertThat(secondSingle).isNotSameAs(firstSingle);
        assertThat(secondSingle.getValue()).isNotSameAs(firstSingle.getValue());
        assertThat(independentSingle.retainedBytes()).isEqualTo(independentSingle.page().getRetainedSizeInBytes());
        withConstants.release();

        // NullRun detach: scalar types reuse static NULL_VALUE_BLOCK (0 leaf bytes on shareLeaves=true);
        // container types (MAP/ROW/ARRAY) count their null prototype once per distinct NullRun slot;
        // shareLeaves=false always detaches independent leaves per channel.
        MapType mapType = new MapType(BIGINT, VARCHAR, new TypeOperators());
        Batch twoNulls = fromPage(new Page(createLongSequenceBlock(0, 4)))
                .project(1, new int[] {1, 2, 1, 3, 3}, new Batch.Column[] {
                        Batch.Column.nullRun(VARCHAR),
                        Batch.Column.nullRun(VARCHAR),
                        Batch.Column.nullRun(mapType),
                })
                .acquire(true);
        assertThat(((RunLengthEncodedBlock) twoNulls.block(0)).getValue())
                .isSameAs(((RunLengthEncodedBlock) twoNulls.block(1)).getValue());
        long rleShell = instanceSize(RunLengthEncodedBlock.class);
        long mapNullRetained = twoNulls.block(3).getRetainedSizeInBytes();
        var sharedNullGrants = new ArrayList<Long>();
        Batch.CopiedPage sharedNulls = twoNulls.copyPage(sharedNullGrants::add, true);
        assertThat(sharedNulls.page().getBlock(2)).isSameAs(sharedNulls.page().getBlock(0));
        assertThat(sharedNulls.page().getBlock(4)).isSameAs(sharedNulls.page().getBlock(3));
        assertThat(sharedNullGrants).containsExactly(Page.getInstanceSizeInBytes(5) + 2 * rleShell + mapNullRetained);
        assertThat(sharedNulls.retainedBytes()).isEqualTo(Page.getInstanceSizeInBytes(5) + 2 * rleShell + mapNullRetained);

        Batch.CopiedPage singlePosNulls = twoNulls.select(positionsRange(0, 1)).copyPage(_ -> {}, true);
        assertThat(singlePosNulls.retainedBytes()).isEqualTo(Page.getInstanceSizeInBytes(5) + singlePosNulls.page().getBlock(3).getRetainedSizeInBytes());
        Batch.CopiedPage emptyNulls = twoNulls.select(positionsRange(0, 0)).copyPage(_ -> {}, true);
        assertThat(emptyNulls.retainedBytes()).isEqualTo(Page.getInstanceSizeInBytes(5) + emptyNulls.page().getBlock(3).getRetainedSizeInBytes());

        Batch.CopiedPage independentNulls = twoNulls.copyPage(_ -> {}, false);
        RunLengthEncodedBlock null0 = (RunLengthEncodedBlock) independentNulls.page().getBlock(0);
        RunLengthEncodedBlock null2 = (RunLengthEncodedBlock) independentNulls.page().getBlock(2);
        assertThat(null2).isNotSameAs(null0);
        assertThat(null2.getValue()).isNotSameAs(null0.getValue());
        assertThat(independentNulls.page().getBlock(4)).isNotSameAs(independentNulls.page().getBlock(3));
        assertThat(independentNulls.retainedBytes()).isEqualTo(independentNulls.page().getRetainedSizeInBytes());
        twoNulls.release();

        // Structural PackRow and ExtractRowField over SingleRow and RowType NullRun
        RowType rowType = RowType.anonymous(List.of(BIGINT, VARCHAR));
        Batch structural = fromPage(new Page(createLongSequenceBlock(0, 4)))
                .project(1, new int[] {1, 2, 3, 5}, new Batch.Column[] {
                        Batch.Column.singleRow(singleValue, 0),
                        Batch.Column.nullRun(VARCHAR),
                        Batch.projectRow(0, 1, 2),
                        Batch.Column.nullRun(rowType),
                        Batch.projectRowField(4, 0),
                })
                .acquire(true);
        assertBlockEquals(BIGINT, structural.block(3), RunLengthEncodedBlock.create(BIGINT.createNullBlock(), 4));
        Batch.CopiedPage structuralCopy = structural.copyPage(_ -> {}, true);
        RowBlock packed = (RowBlock) structuralCopy.page().getBlock(2);
        assertThat(packed.getFieldBlock(1)).isSameAs(structuralCopy.page().getBlock(0));
        assertThat(packed.getFieldBlock(2)).isSameAs(structuralCopy.page().getBlock(1));
        assertThat(((RunLengthEncodedBlock) structuralCopy.page().getBlock(0)).getValue()).isNotSameAs(singleValue);
        assertBlockEquals(BIGINT, structuralCopy.page().getBlock(3), RunLengthEncodedBlock.create(BIGINT.createNullBlock(), 4));
        long packedShell = packed.getRetainedSizeInBytes()
                - packed.getFieldBlock(0).getRetainedSizeInBytes()
                - packed.getFieldBlock(1).getRetainedSizeInBytes()
                - packed.getFieldBlock(2).getRetainedSizeInBytes();
        assertThat(structuralCopy.retainedBytes()).isEqualTo(
                Page.getInstanceSizeInBytes(4) +
                        packed.getFieldBlock(0).getRetainedSizeInBytes() +
                        structuralCopy.page().getBlock(0).getRetainedSizeInBytes() +
                        rleShell +
                        packedShell +
                        structuralCopy.page().getBlock(3).getRetainedSizeInBytes());
        structural.release();

        assertThatThrownBy(() -> Batch.Column.singleRow(singleValue, -1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> Batch.Column.singleRow(singleValue, 1)).isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    void testRetainFinalWithCallbackAndLoadedRowSize()
    {
        // Constant columns between two variable-width dictionaries exercise Pass-2 estimate subtraction.
        var narrowed = new AtomicBoolean();
        Block dict1 = DictionaryBlock.create(4, createStringsBlock("x", "yyyyy"), new int[] {0, 1, 0, 1});
        Block dict2 = DictionaryBlock.create(4, createStringsBlock("aa", "bbbbbb"), new int[] {1, 0, 1, 0});
        Batch reader = Batch.source(4, 2, _ -> {
                    narrowed.set(true);
                    return true;
                }, channel -> (channel == 0 ? dict1 : dict2).getPositions(new int[] {0, 1}, 0, 2))
                .select(positionsList(new int[] {0, 1}, 0, 2))
                .project(2, new int[] {0, 2, 3, 1, 0}, new Batch.Column[] {
                        Batch.Column.singleRow(createStringsBlock("k"), 0),
                        Batch.Column.nullRun(VARCHAR),
                });

        var grants = new ArrayList<Long>();
        Batch.CopiedPage copied = reader.retainFinal(grants::add);
        assertThat(narrowed).isTrue();
        assertThat(copied.page().getPositionCount()).isEqualTo(2);
        assertThat(copied.page().getBlock(4)).isSameAs(copied.page().getBlock(0));
        long expected = Page.getInstanceSizeInBytes(5) +
                copied.page().getBlock(0).getRetainedSizeInBytes() +
                copied.page().getBlock(1).getRetainedSizeInBytes() +
                instanceSize(RunLengthEncodedBlock.class) +
                copied.page().getBlock(3).getRetainedSizeInBytes();
        assertThat(copied.retainedBytes()).isEqualTo(expected);
        assertThat(copied.retainedBytes()).isLessThan(copied.page().getRetainedSizeInBytes());
        assertThat(grants).last().isEqualTo(expected);
        reader.release();

        // A failing reservation still releases the acquired child borrow.
        var released = new AtomicBoolean();
        Batch failing = Batch.source(2, 0, _ -> false, _ -> {
                    throw new AssertionError("No source columns");
                })
                .append(new Batch.Column()
                {
                    @Override
                    public Block load(SelectedPositions positions)
                    {
                        return createLongSequenceBlock(0, positions.size());
                    }

                    @Override
                    public void release(Block block)
                    {
                        released.set(true);
                    }
                });
        assertThatThrownBy(() -> failing.retainFinal(_ -> {
            throw new IllegalStateException("pool full");
        })).isInstanceOf(IllegalStateException.class);
        assertThat(released).isTrue();
        failing.release();

        // loadedRowSize never loads unloaded columns and never divides by a filtered row count.
        Block keyBlock = createLongSequenceBlock(0, 100);
        Block droppedWide = createStringsBlock(Collections.nCopies(100, "x".repeat(200)));
        Batch filteredBlocks = Batch.stable(new Page(keyBlock, droppedWide))
                .select(positionsList(new int[] {5}, 0, 1));
        assertThat(filteredBlocks.loadedRowSize(new int[] {0}))
                .isEqualTo(keyBlock.getSizeInBytes() / keyBlock.getPositionCount());

        var unloadedRead = new AtomicBoolean();
        Batch filteredReader = Batch.source(100, 2, _ -> false, channel -> {
                    if (channel == 1) {
                        unloadedRead.set(true);
                        throw new AssertionError("Unloaded column must not be loaded by loadedRowSize");
                    }
                    return keyBlock;
                })
                .select(positionsList(new int[] {5}, 0, 1));
        assertThat(filteredReader.loadedRowSize(new int[] {0, 1})).isZero();
        assertThat(filteredReader.block(0).getPositionCount()).isEqualTo(1);
        assertThat(filteredReader.loadedRowSize(new int[] {0, 1}))
                .isEqualTo(keyBlock.getSizeInBytes() / keyBlock.getPositionCount());
        assertThat(unloadedRead).isFalse();
        filteredReader.release();
    }

    // A ValueBlock observer hides the concrete child class from the original
    // estimator. Check its reservation independently on the real SPI blocks.
    @ParameterizedTest
    @EnumSource(value = CopyShape.class, mode = EnumSource.Mode.EXCLUDE, names = "ARRAY")
    void testDictionaryStorage(CopyShape shape)
    {
        var grants = new ArrayList<Long>();
        Page copy = fromPage(shape.page(shape.createValues())).copy(grants::add);
        shape.verify(copy);
        assertThat(grants.getLast()).as("requests %s", grants).isEqualTo(shape.outputArrays() + sizeOfIntArray(shape.entries()));
        assertThat(grants).hasSize(3);
        assertThat(grants.get(1)).isGreaterThanOrEqualTo(shape.remapArrays());
    }

    @Test
    void testSelectedDictionaryGrants()
    {
        var values = createStringsBlock("unused", "ab", null, "c", "x".repeat(1024 * 1024), "unused");
        int[] ids = {0, 4, 2, 1, 3, 0};
        Block dictionary = DictionaryBlock.create(ids.length, values, ids).getRegion(1, 4);
        Block second = DictionaryBlock.create(ids.length, values, ids.clone()).getRegion(1, 4);
        int[] selection = {-1, 3, 3, 1, 2, -1};
        var grants = new ArrayList<Long>();
        Page copy = fromPage(new Page(dictionary, second))
                .select(positionsList(selection, 1, 4))
                .copy(grants::add);
        var dedupGrants = new ArrayList<Long>();
        Page dedupCopy = fromPage(new Page(dictionary))
                .select(positionsList(selection, 1, 4))
                .project(0, 0)
                .copy(dedupGrants::add);
        Arrays.fill(ids, 0);
        Arrays.fill(selection, 0);
        Arrays.fill(values.getRawValueIsValid(), 0);
        values.getRawSlice().fill((byte) 0);
        var expected = createStringsBlock("c", "c", null, "ab");
        assertPageEquals(ImmutableList.of(VARCHAR, VARCHAR), copy, new Page(expected, expected));
        assertPageEquals(ImmutableList.of(VARCHAR, VARCHAR), dedupCopy, new Page(expected, expected));
        assertThat(dedupCopy.getBlock(1)).isSameAs(dedupCopy.getBlock(0));

        // Four scratch positions, four retained ids, four offsets and a
        // validity word. Keep the first result charged across the second copy.
        long arrays = 3 * sizeOfIntArray(4) + sizeOfByteArray(3) + sizeOfLongArray(1);
        long base = Page.getInstanceSizeInBytes(2);
        long first = copy.getBlock(0).getRetainedSizeInBytes();
        assertThat(grants).hasSize(5);
        assertThat(grants.get(2)).isEqualTo(base + arrays);
        assertThat(grants.get(3)).isGreaterThanOrEqualTo(base + first + 2 * sizeOfIntArray(4));
        assertThat(grants.get(4)).isEqualTo(base + first + arrays);
        assertThat(dedupGrants).hasSize(3);
        assertThat(dedupGrants.get(2)).isEqualTo(base + arrays);
    }

    @Test
    void testDictionaryBetweenFlatColumns()
    {
        var first = createLongSequenceBlock(0, 4);
        var last = createLongSequenceBlock(4, 8);
        Block dictionary = DictionaryBlock.create(4, createStringsBlock("a", "b"), new int[] {1, 0, 1, 0});
        var grants = new ArrayList<Long>();
        Page copy = fromPage(new Page(first, dictionary, last)).copy(grants::add);
        // Replace only the first estimate. Keep the last column's payload
        // reserved and include the dense positions across both waits.
        long base = Page.getInstanceSizeInBytes(3) + copy.getBlock(0).getRetainedSizeInBytes() + 4L * Long.BYTES + sizeOfIntArray(4);
        long remap = instanceSize(Int2IntOpenHashMap.class) + 2 * sizeOfIntArray(5) + sizeOfIntArray(2) + sizeOfIntArray(4);
        long payload = sizeOfIntArray(2) + sizeOfIntArray(4) + sizeOfByteArray(2) + sizeOfIntArray(3);
        assertThat(grants).containsExactly(Page.getInstanceSizeInBytes(3) + 8L * Long.BYTES, base + remap, base + payload);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testComputedPrefixScans(boolean withDictionary)
    {
        var keys = createLongSequenceBlock(0, 4);
        var labels = createStringsBlock("omit", "aa", "skip", "bbb");
        var grants = new ArrayList<Long>();
        Batch batch = withDictionary ? cachedPrefix(keys, labels) : cachedPrefix(keys, labels).project(0, 1, 2);
        Page copy = batch.copy(grants::add);
        var selected = createStringsBlock("aa", "bbb");
        List<Type> types = withDictionary ? ImmutableList.of(BIGINT, VARCHAR, VARCHAR, VARCHAR) : ImmutableList.of(BIGINT, VARCHAR, VARCHAR);
        Page expected = withDictionary
                ? new Page(createLongsBlock(1, 3), selected, selected, createStringsBlock("yz", "x"))
                : new Page(createLongsBlock(1, 3), selected, selected);
        assertPageEquals(types, copy, expected);
        assertThat(copy.getBlock(2)).isSameAs(copy.getBlock(1));

        // Count only position lookups on the original computed blocks.
        // Forward the actual underlying block so the estimator sees its type.
        var fixed = new AtomicInteger();
        var variable = new AtomicInteger();
        var observed = new ArrayList<Long>();
        Batch counted = cachedPrefix(countPositions(keys, fixed), countPositions(labels, variable));
        Page measured = (withDictionary ? counted : counted.project(0, 1, 2)).copy(bytes -> {
            if (withDictionary && observed.isEmpty()) {
                assertThat(fixed).hasValue(2);
                assertThat(variable).hasValue(2);
            }
            observed.add(bytes);
        });
        assertPageEquals(types, measured, copy);
        assertThat(observed).isEqualTo(grants);
        assertThat(fixed).hasValue(2);
        assertThat(variable.get()).as("text lookups after grants %s", observed).isEqualTo(2);

        long header = Page.getInstanceSizeInBytes(types.size());
        long initial = header + 2L * Long.BYTES + (5 + 2L * Integer.BYTES);
        if (!withDictionary) {
            assertThat(grants).containsExactly(initial);
            return;
        }
        long base = header + copy.getBlock(0).getRetainedSizeInBytes() + copy.getBlock(1).getRetainedSizeInBytes();
        long remap = instanceSize(Int2IntOpenHashMap.class) + 2 * sizeOfIntArray(5) + 2 * sizeOfIntArray(2);
        long payload = sizeOfIntArray(2) + sizeOfByteArray(3) + sizeOfIntArray(3);
        // Preflight visits the repeated label slot once. Replacing estimates
        // with retained sizes must not visit those positions again.
        assertThat(grants).as("computed prefix, variable lookups=%s", variable.get()).containsExactly(initial, base + remap, base + payload);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testInterleavedDictionaryGrants(boolean withPrefix)
    {
        Block firstDictionary = DictionaryBlock.create(4, createStringsBlock("x", "yz"), new int[] {0, 1, 1, 0});
        Block secondDictionary = DictionaryBlock.create(4, createStringsBlock("x", "yz"), new int[] {0, 1, 1, 0});
        var firstLabels = createStringsBlock("omit", "aa", "skip", "bbb");
        var secondLabels = createStringsBlock("omit", "aa", "skip", "bbb");
        var keys = createLongSequenceBlock(0, 4);
        // Reader columns use positions 1 and 3. The appended column uses a
        // dense range and needs scratch only when the prefix is projected.
        var dense = createLongsBlock(10, 11);
        Batch input = fromPage(new Page(firstDictionary, firstLabels, keys, secondDictionary, secondLabels))
                .select(positionsList(new int[] {-1, 1, 3, -1}, 1, 2))
                .append(Batch.Column.fixed(dense))
                .acquire(true);
        Batch projected = withPrefix ? input.project(1, 5, 0, 4, 3, 2) : input.project(0, 1, 3, 2);
        var grants = new ArrayList<Long>();
        Page copy = projected.copy(grants::add);
        var values = createStringsBlock("yz", "x");
        var selected = createStringsBlock("aa", "bbb");
        var tail = createLongsBlock(1, 3);
        if (withPrefix) {
            assertPageEquals(ImmutableList.of(VARCHAR, BIGINT, VARCHAR, VARCHAR, VARCHAR, BIGINT), copy, new Page(selected, dense, values, selected, values, tail));
        }
        else {
            assertPageEquals(ImmutableList.of(VARCHAR, VARCHAR, VARCHAR, BIGINT), copy, new Page(values, selected, values, tail));
        }

        // Keep the middle and tail estimates at the first dictionary. Only
        // the tail estimate survives to the second, together with all copies.
        int first = withPrefix ? 2 : 0;
        long text = 5 + 2L * Integer.BYTES;
        long remaining = Page.getInstanceSizeInBytes(copy.getChannelCount()) + text + 2L * Long.BYTES;
        long initial = remaining + (withPrefix ? text + 2L * Long.BYTES : 0);
        long firstBase = remaining;
        if (withPrefix) {
            firstBase += copy.getBlock(0).getRetainedSizeInBytes() + copy.getBlock(1).getRetainedSizeInBytes() + sizeOfIntArray(2);
        }
        long secondBase = firstBase - text + copy.getBlock(first).getRetainedSizeInBytes() + copy.getBlock(first + 1).getRetainedSizeInBytes();
        long remap = instanceSize(Int2IntOpenHashMap.class) + 2 * sizeOfIntArray(5) + 2 * sizeOfIntArray(2);
        long payload = sizeOfIntArray(2) + sizeOfByteArray(3) + sizeOfIntArray(3);
        assertThat(grants).containsExactly(initial, firstBase + remap, firstBase + payload, secondBase + remap, secondBase + payload);
    }

    private static Batch cachedPrefix(ValueBlock keys, ValueBlock labels)
    {
        Block dictionary = DictionaryBlock.create(4, createStringsBlock("x", "yz"), new int[] {0, 1, 1, 0});
        Batch input = Batch.source(4, 1, _ -> false, _ -> dictionary)
                .append(Batch.Column.fixed(keys))
                .append(Batch.Column.fixed(labels))
                .acquire(true);
        assertThat(input.block(1)).isSameAs(keys);
        assertThat(input.block(2)).isSameAs(labels);
        return input.select(positionsList(new int[] {-1, 1, 3, -1}, 1, 2)).project(1, 2, 2, 0);
    }

    private static ValueBlock countPositions(ValueBlock block, AtomicInteger lookups)
    {
        return newProxy(ValueBlock.class, (_, method, arguments) -> {
            if (method.getName().equals("getUnderlyingValuePosition")) {
                lookups.incrementAndGet();
            }
            return method.invoke(block, arguments);
        });
    }
}
