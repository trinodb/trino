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

import io.trino.json.JsonBlock;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.BitArrayBlock;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.Fixed12Block;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShortArrayBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.type.MapType;
import it.unimi.dsi.fastutil.ints.Int2IntOpenHashMap;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Optional;
import java.util.function.LongConsumer;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static it.unimi.dsi.fastutil.Hash.DEFAULT_LOAD_FACTOR;
import static it.unimi.dsi.fastutil.HashCommon.arraySize;
import static java.lang.Math.addExact;
import static java.lang.Math.min;
import static java.util.Arrays.copyOfRange;

/// copyRegion can return the input even for a compact, single-position value.
/// In particular, copyPositions on an RLE delegates to copyRegion on its value,
/// including when nested inside an array, map, row or dictionary.
final class BatchCopy
{
    private static final int INDEX_SIZE = instanceSize(Int2IntOpenHashMap.class);
    private static final int[] SINGLE_POSITION = {0};

    private BatchCopy() {}

    static boolean isVariableWidthDictionary(Block block, int count)
    {
        return count > 1 &&
                block instanceof DictionaryBlock dictionary &&
                dictionary.getDictionary().getUnderlyingValueBlock() instanceof VariableWidthBlock;
    }

    // SPI compaction discovers the distinct positions and copies their values
    // in one call. Split those steps so the owner can wait between them.
    static Block copyDictionary(DictionaryBlock dictionary, SelectedPositions rows, long base, LongConsumer reserve)
    {
        ValueBlock values = dictionary.getDictionary();
        int count = rows.size();
        int capacity = min(count, values.getPositionCount());
        // The pre-sized map has key and value arrays, each with a zero-key slot.
        long indexBytes = INDEX_SIZE + 2 * sizeOfIntArray(arraySize(capacity, DEFAULT_LOAD_FACTOR) + 1);
        reserve.accept(addExact(base, indexBytes + sizeOfIntArray(capacity) + sizeOfIntArray(count)));
        DictionarySelection selection = remap(dictionary, rows, capacity);

        // The map is dead. Keep only the positions and any retained ids
        // charged alongside the arrays allocated by copyPositions.
        int distinct = selection.distinct();
        long arrays = sizeOf(selection.positions()) + sizeOf(selection.ids()) + sizeOfByteArray(selection.dataBytes()) + sizeOfIntArray(distinct + 1);
        if (values.mayHaveNull()) {
            arrays += sizeOfLongArray(Bitmap.wordsForBits(distinct));
        }
        reserve.accept(addExact(base, arrays));
        ValueBlock compact = values.copyPositions(selection.positions(), 0, distinct);
        if (selection.ids() != null) {
            return DictionaryBlock.create(count, compact, selection.ids());
        }
        if (distinct == 1) {
            return RunLengthEncodedBlock.create(compact, count);
        }
        return compact;
    }

    private record DictionarySelection(int[] positions, @Nullable int[] ids, int distinct, int dataBytes) {}

    private static DictionarySelection remap(DictionaryBlock dictionary, SelectedPositions rows, int capacity)
    {
        ValueBlock values = dictionary.getDictionary();
        var variable = (VariableWidthBlock) values.getUnderlyingValueBlock();
        var index = new Int2IntOpenHashMap(capacity);
        index.defaultReturnValue(-1);
        int[] positions = new int[capacity];
        int[] ids = new int[rows.size()];
        int distinct = 0;
        int dataBytes = 0;
        for (int i = 0; i < ids.length; i++) {
            int row = rows.getOffset() + i;
            int id = dictionary.getId(rows.isList() ? rows.getPositions()[row] : row);
            int mapped = index.putIfAbsent(id, distinct);
            if (mapped == -1) {
                mapped = distinct++;
                positions[mapped] = id;
                dataBytes = addExact(dataBytes, variable.getSliceLength(values.getUnderlyingValuePosition(id)));
            }
            ids[i] = mapped;
        }
        if (distinct == ids.length || distinct == 1) {
            ids = null;
        }
        return new DictionarySelection(positions, ids, distinct, dataBytes);
    }

    // A floor for the value arrays, excluding validity, headers and compaction
    // scratch. The SPI's expanded size includes a logical null byte per value.
    // It cannot predict the representation of nested or compacted dictionaries.
    static long payloadBytes(Block block, SelectedPositions rows, boolean increasing)
    {
        int count = rows.size();
        if (count == 0) {
            return 0;
        }
        ValueBlock values = block.getUnderlyingValueBlock();
        if (block instanceof RunLengthEncodedBlock) {
            return flatBytes(values, 0, 1);
        }
        if (block instanceof ValueBlock && !rows.isList()) {
            return flatBytes(values, rows.getOffset(), count);
        }
        if (block instanceof ValueBlock && increasing && !(values instanceof VariableWidthBlock)) {
            return flatBytes(values, 0, count);
        }

        // Only charge provably distinct values. Increasing ids cover every
        // survivor. For unordered ids cover at least the largest value without
        // building a second hash table to deduplicate the selection.
        int highest = -1;
        int distinct = 0;
        long bytes = 0;
        long largest = 0;
        for (int i = 0; i < count; i++) {
            int index = rows.getOffset() + i;
            int id = block.getUnderlyingValuePosition(rows.isList() ? rows.getPositions()[index] : index);
            long size = values instanceof VariableWidthBlock variable ? variable.getRegionSizeInBytes(id, 1) - 1 : 0;
            largest = Math.max(largest, size);
            if (id > highest) {
                highest = id;
                distinct++;
                bytes += size;
            }
        }
        return values instanceof VariableWidthBlock ? Math.max(bytes, largest) : flatBytes(values, 0, distinct);
    }

    // The size of the block's values once a builder holds them. A dictionary reports the average
    // size of its entries for every position, so this adds up the sizes of the entries it uses.
    static long expandedSizeInBytes(Block block)
    {
        return expandedSizeInBytes(block, false);
    }

    // No less than the expanded size. It looks at every entry of a dictionary instead of every
    // position, so it is cheaper when many positions share few entries.
    static long maxExpandedSizeInBytes(Block block)
    {
        return expandedSizeInBytes(block, true);
    }

    private static long expandedSizeInBytes(Block block, boolean upperBound)
    {
        return switch (block) {
            case RunLengthEncodedBlock run -> run.getPositionCount() * expandedSizeInBytes(run.getValue(), upperBound);
            case DictionaryBlock dictionary -> expandedDictionarySizeInBytes(dictionary, upperBound);
            case RowBlock row -> {
                long bytes = row.getSizeInBytes();
                for (Block field : row.getFieldBlocks()) {
                    bytes += expandedSizeInBytes(field, upperBound) - field.getSizeInBytes();
                }
                yield bytes;
            }
            case ArrayBlock array -> {
                Block elements = array.getElementsBlock();
                yield array.getSizeInBytes() + expandedSizeInBytes(elements, upperBound) - elements.getSizeInBytes();
            }
            case MapBlock map -> {
                Block keys = map.getKeyBlock();
                Block values = map.getValueBlock();
                yield map.getSizeInBytes() + expandedSizeInBytes(keys, upperBound) - keys.getSizeInBytes() + expandedSizeInBytes(values, upperBound) - values.getSizeInBytes();
            }
            case VariantBlock variant -> {
                // One position reports the entry it uses of a dictionary column. Only the elements of a
                // shredded array still report the average entry, so their size is an estimate.
                long bytes = 0;
                for (int position = 0; position < variant.getPositionCount(); position++) {
                    bytes += variant.getRegionSizeInBytes(position, 1);
                }
                yield bytes;
            }
            default -> block.getSizeInBytes();
        };
    }

    private static long expandedDictionarySizeInBytes(DictionaryBlock dictionary, boolean upperBound)
    {
        ValueBlock values = dictionary.getDictionary();
        boolean useLargest = upperBound && values.getPositionCount() < dictionary.getPositionCount();
        return switch (values) {
            case VariableWidthBlock _, JsonBlock _, RowBlock _, ArrayBlock _, MapBlock _, VariantBlock _ when useLargest -> {
                long largest = 0;
                for (int entry = 0; entry < values.getPositionCount(); entry++) {
                    largest = Math.max(largest, expandedSizeInBytes(values.getRegion(entry, 1), true));
                }
                yield largest * dictionary.getPositionCount();
            }
            case VariableWidthBlock _, JsonBlock _ -> {
                long bytes = 0;
                for (int position = 0; position < dictionary.getPositionCount(); position++) {
                    bytes += values.getRegionSizeInBytes(dictionary.getId(position), 1);
                }
                yield bytes;
            }
            case RowBlock _, ArrayBlock _, MapBlock _, VariantBlock _ -> {
                long bytes = 0;
                for (int position = 0; position < dictionary.getPositionCount(); position++) {
                    bytes += expandedSizeInBytes(values.getRegion(dictionary.getId(position), 1));
                }
                yield bytes;
            }
            // Every entry has the same size
            default -> dictionary.getSizeInBytes();
        };
    }

    private static long flatBytes(ValueBlock values, int offset, int count)
    {
        return switch (values) {
            case ByteArrayBlock _, ShortArrayBlock _, IntArrayBlock _, LongArrayBlock _,
                 Fixed12Block _, Int128ArrayBlock _, VariableWidthBlock _ -> values.getRegionSizeInBytes(offset, count) - count;
            case BitArrayBlock _ -> (long) Bitmap.wordsForBits(count) * Long.BYTES;
            default -> 0;
        };
    }

    static Block copy(Block block, int[] positions, int offset, int length)
    {
        if (block instanceof RunLengthEncodedBlock rle) {
            return RunLengthEncodedBlock.create(copy(rle.getValue(), SINGLE_POSITION, 0, 1), length);
        }

        // Compact dictionaries before visiting their children. Never expand a
        // repeated large array or map once for every reference to the value.
        Block compact = block.copyPositions(positions, offset, length);
        if (compact instanceof RunLengthEncodedBlock rle) {
            // A dictionary whose visible ids all agree becomes a new RLE.
            // Its single value may still contain an aliased nested child.
            return RunLengthEncodedBlock.create(copy(rle.getValue(), SINGLE_POSITION, 0, 1), rle.getPositionCount());
        }
        return detachChildren(block, compact);
    }

    private static Block detachChildren(Block original, Block compact)
    {
        int count = compact.getPositionCount();
        if (count == 0) {
            return compact;
        }
        if (compact instanceof RunLengthEncodedBlock rle) {
            return RunLengthEncodedBlock.create(copy(rle.getValue(), SINGLE_POSITION, 0, 1), rle.getPositionCount());
        }
        if (original instanceof RunLengthEncodedBlock) {
            // A child RLE with one surviving position unwraps to its single value,
            // which copyRegion may have returned uncopied.
            return copy(compact, SINGLE_POSITION, 0, 1);
        }
        if (original instanceof DictionaryBlock originalDictionary) {
            if (compact instanceof DictionaryBlock compactDictionary) {
                Block values = compactDictionary.getDictionary();
                Block detached = detachChildren(originalDictionary.getDictionary(), values);
                if (detached == values) {
                    return compact;
                }
                int start = compactDictionary.getRawIdsOffset();
                return DictionaryBlock.create(count, detached, copyOfRange(compactDictionary.getRawIds(), start, start + count));
            }
            return detachChildren(originalDictionary.getDictionary(), compact);
        }
        return switch (compact) {
            case RowBlock row -> {
                Block[] originalFields = ((RowBlock) original).getRawFieldBlocks();
                List<Block> compactFields = row.getFieldBlocks();
                Block[] detached = null;
                for (int i = 0; i < compactFields.size(); i++) {
                    Block field = compactFields.get(i);
                    Block result = detachChildren(originalFields[i], field);
                    if (result != field) {
                        if (detached == null) {
                            detached = compactFields.toArray(Block[]::new);
                        }
                        detached[i] = result;
                    }
                }
                yield detached == null ? row : row.createProjection(detached);
            }
            case ArrayBlock array -> {
                Block elements = array.getElementsBlock();
                Block detached = detachChildren(((ArrayBlock) original).getRawElementBlock(), elements);
                yield detached == elements ? array : array.createProjection(detached);
            }
            case MapBlock map -> {
                MapBlock originalMap = (MapBlock) original;
                Block keys = map.getKeyBlock();
                Block values = map.getValueBlock();
                Block detachedKeys = detachChildren(originalMap.getRawKeyBlock(), keys);
                Block detachedValues = detachChildren(originalMap.getRawValueBlock(), values);
                if (detachedKeys == keys && detachedValues == values) {
                    yield map;
                }
                yield MapBlock.fromKeyValueBlock(
                        Optional.ofNullable(map.getRawValueIsValid()),
                        map.getRawOffsets(),
                        detachedKeys,
                        detachedValues,
                        (MapType) map.getMap(0).getMapType());
            }
            case VariantBlock variant -> {
                VariantBlock originalVariant = (VariantBlock) original;
                Block metadata = variant.getMetadata();
                Block values = variant.getValues();
                Block detachedMetadata = detachChildren(originalVariant.getRawMetadata(), metadata);
                Block detachedValues = detachChildren(originalVariant.getRawValues(), values);
                if (detachedMetadata == metadata && detachedValues == values) {
                    yield variant;
                }
                yield VariantBlock.create(
                        count,
                        detachedMetadata,
                        detachedValues,
                        Optional.ofNullable(variant.getRawValueIsValid()));
            }
            default -> compact;
        };
    }
}
