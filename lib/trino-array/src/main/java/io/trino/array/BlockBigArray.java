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
package io.trino.array;

import io.trino.spi.block.BitArrayBlock;
import io.trino.spi.block.BitArrayBlockBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.ByteArrayBlockBuilder;
import io.trino.spi.block.Fixed12Block;
import io.trino.spi.block.Fixed12BlockBuilder;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.Int128ArrayBlockBuilder;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.IntArrayBlockBuilder;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.LongArrayBlockBuilder;
import io.trino.spi.block.ShortArrayBlock;
import io.trino.spi.block.ShortArrayBlockBuilder;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;

import java.util.function.ObjLongConsumer;

import static io.airlift.slice.SizeOf.instanceSize;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;

public final class BlockBigArray
        extends CompactableBigArray<Block>
{
    private static final int INSTANCE_SIZE = instanceSize(BlockBigArray.class);
    // Allow space for a region object per winner and a builder, array headers,
    // and the resulting value block per compacted backing.
    private static final int REGION_OVERHEAD = 64;
    private static final int BUILDER_OVERHEAD = 512;

    // Reusable callbacks avoid per-call lambda allocations in set() under polymorphic block types.
    private final ObjLongConsumer<Object> removePart = this::removePart;
    private final ObjLongConsumer<Object> addPart = this::addPart;
    // Shared backing bytes tracked in trackedObjects, excluding per-region wrapper instances.
    private long sizeOfShared;
    // Count of flat blocks whose individual size satisfies the 4x compaction waste threshold.
    private long compactableBlockCount;
    private Block updatingBlock;

    public BlockBigArray()
    {
        this(null);
    }

    public BlockBigArray(Block block)
    {
        super(block);
    }

    /**
     * Returns the size of this big array in bytes.
     */
    public long sizeOf()
    {
        return INSTANCE_SIZE + retainedSize();
    }

    /**
     * Returns the element at the specified index. Compaction may replace the
     * original block with an equivalent region of a smaller block.
     *
     * @param index a position in this big array.
     * @return the element of this big array at the specified position.
     */
    public Block get(long index)
    {
        return array.get(index);
    }

    /**
     * Sets the element of this big array at specified index.
     *
     * @param index a position in this big array.
     */
    public void set(long index, Block value)
    {
        Block previousValue = array.getAndSet(index, value);
        updateCopyEstimate(previousValue, value);
        if (previousValue != null) {
            forEachPart(previousValue, removePart);
        }
        if (value != null) {
            forEachPart(value, addPart);
        }
        recordUpdate(index);
    }

    private void forEachPart(Block block, ObjLongConsumer<Object> consumer)
    {
        updatingBlock = block;
        try {
            block.retainedBytesForEachPart(consumer);
        }
        finally {
            updatingBlock = null;
        }
    }

    private void updateCopyEstimate(Block previousValue, Block value)
    {
        // Only flat blocks have an O(1) copy estimate and bounded copy. In particular,
        // do not compute the expanded size of dictionaries in the input loop.
        if (previousValue != null && backing(previousValue) != null) {
            long copySize = sizeOfCopy(previousValue);
            sizeOfCopies -= copySize;
            if (isWorthCompacting(copySize, previousValue.getRetainedSizeInBytes())) {
                compactableBlockCount--;
            }
        }
        if (value != null && backing(value) != null) {
            long copySize = sizeOfCopy(value);
            sizeOfCopies += copySize;
            if (isWorthCompacting(copySize, value.getRetainedSizeInBytes())) {
                compactableBlockCount++;
            }
        }
    }

    private void removePart(Object object, long size)
    {
        if (updatingBlock == object) {
            // track instance size separately as the reference count for an instance is always 1
            sizeOfValues -= size;
            return;
        }
        if (trackedObjects.decrementAndGet(object) == 0) {
            // decrement the size only when it is the last reference
            sizeOfValues -= size;
            sizeOfShared -= size;
        }
    }

    private void addPart(Object object, long size)
    {
        if (updatingBlock == object) {
            // track instance size separately as the reference count for an instance is always 1
            sizeOfValues += size;
            return;
        }
        if (trackedObjects.incrementAndGet(object) == 1) {
            // increment the size only when it is the first reference
            sizeOfValues += size;
            sizeOfShared += size;
        }
    }

    @Override
    boolean hasCompactableValues()
    {
        return compactableBlockCount > 0 && sizeOfCopies > 0;
    }

    @Override
    long compactableSize()
    {
        return sizeOfShared;
    }

    @Override
    long passThreshold()
    {
        return 4 * sizeOfCopies;
    }

    @Override
    long copyBudget()
    {
        // Leave room for builder growth and temporary objects as well as the copies.
        return min(MAX_COPY_SIZE, sizeOfCopies + (sizeOfCopies >> 1) + BUILDER_OVERHEAD);
    }

    @Override
    Object backing(Block block)
    {
        return backingFor(block);
    }

    @Override
    Object indexBacking(Block block)
    {
        Object backing = backing(block);
        if (backing == null || !isWorthCompacting(sizeOfCopy(block), block.getRetainedSizeInBytes())) {
            return null;
        }
        return backing;
    }

    @Override
    long compactBucket(BucketIndex index, Object lastBacking, long remaining)
    {
        Block first = null;
        Object backing = null;
        int regionCount = 0;
        int positionCount = 0;
        long bytes = 0;
        long rawBytes = 0;

        // Re-validate the whole chain: a position may have changed since the index
        // was built, or a second backing may have hashed to the same bucket.
        for (int entry = index.firstEntry(); entry >= 0; entry = index.nextEntry(entry)) {
            Block value = array.get(index.position(entry));
            Object valueBacking = backing(value);
            if (valueBacking == null) {
                continue;
            }
            if (valueBacking != backing) {
                if (valueBacking == lastBacking || !index.hashesToCurrentBucket(valueBacking)) {
                    continue;
                }
                if (backing != null) {
                    return 0;
                }
                first = value;
                backing = valueBacking;
            }
            if (!hasSameLayout(first, value)) {
                return 0;
            }
            bytes += value.getSizeInBytes();
            if (bytes > MAX_COPY_SIZE) {
                return 0;
            }
            if (value instanceof VariableWidthBlock variableWidthBlock) {
                rawBytes += rawDataBytes(variableWidthBlock);
            }
            positionCount += value.getPositionCount();
            regionCount++;
        }
        if (backing == null) {
            return 0;
        }

        long compactSize = bytes + (long) regionCount * REGION_OVERHEAD;
        long copySize = compactSize + (bytes >> 1) + BUILDER_OVERHEAD;
        if (copySize > MAX_COPY_SIZE || !isWorthCompacting(compactSize, first.getRetainedSizeInBytes()) || !canReplaceParts(first, backing, regionCount)) {
            return 0;
        }
        if (copySize > remaining) {
            return copySize;
        }

        // Pack the winners together so their regions still share one set of arrays.
        ValueBlock packed = packRegions(index, first, backing, positionCount, toIntExact(rawBytes));
        replaceSharedParts(first, packed, regionCount);
        installPackedRegions(index, backing, packed);
        return copySize;
    }

    private ValueBlock packRegions(BucketIndex index, Block template, Object backing, int positionCount, int rawBytes)
    {
        BlockBuilder builder = createBlockBuilder(template, positionCount, rawBytes);
        for (int entry = index.firstEntry(); entry >= 0; entry = index.nextEntry(entry)) {
            Block value = array.get(index.position(entry));
            if (backing(value) == backing) {
                builder.appendRange((ValueBlock) value, 0, value.getPositionCount());
            }
        }
        return builder.buildValueBlock();
    }

    private void replaceSharedParts(Block oldBlock, Block newBlock, int regionCount)
    {
        oldBlock.retainedBytesForEachPart((object, size) -> {
            if (oldBlock != object && trackedObjects.addAndGet(object, -regionCount) == 0) {
                sizeOfValues -= size;
                sizeOfShared -= size;
            }
        });
        newBlock.retainedBytesForEachPart((object, size) -> {
            if (newBlock != object && trackedObjects.addAndGet(object, regionCount) == regionCount) {
                sizeOfValues += size;
                sizeOfShared += size;
            }
        });
    }

    private void installPackedRegions(BucketIndex index, Object backing, ValueBlock packed)
    {
        int offset = 0;
        for (int entry = index.firstEntry(); entry >= 0; entry = index.nextEntry(entry)) {
            long position = index.position(entry);
            Block value = array.get(position);
            if (backing(value) == backing) {
                int length = value.getPositionCount();
                ValueBlock region = packed.getRegion(offset, length);
                // Packed regions have the same ValueBlock class as the replaced blocks,
                // so per-region instance sizes cancel without adjusting sizeOfValues.
                array.set(position, region);
                updateCopyEstimate(value, region);
                offset += length;
            }
        }
    }

    static boolean isFlatValueBlock(Block block)
    {
        return backingFor(block) != null;
    }

    private static Object backingFor(Block block)
    {
        return switch (block) {
            case BitArrayBlock value -> value.getRawValues();
            case ByteArrayBlock value -> value.getRawValues();
            case ShortArrayBlock value -> value.getRawValues();
            case IntArrayBlock value -> value.getRawValues();
            case LongArrayBlock value -> value.getRawValues();
            case Fixed12Block value -> value.getRawValues();
            case Int128ArrayBlock value -> value.getRawValues();
            case VariableWidthBlock value -> value.getRawSlice();
            case null, default -> null;
        };
    }

    private static long sizeOfCopy(Block block)
    {
        return block.getSizeInBytes() + REGION_OVERHEAD;
    }

    private static boolean isWorthCompacting(long compactSize, long retainedSize)
    {
        return 4 * compactSize + BUILDER_OVERHEAD < retainedSize;
    }

    private static int rawDataBytes(VariableWidthBlock block)
    {
        int[] offsets = block.getRawOffsets();
        int base = block.getRawArrayBase();
        return offsets[base + block.getPositionCount()] - offsets[base];
    }

    private static boolean hasSameLayout(Block first, Block value)
    {
        if (value.getClass() != first.getClass() || validityBitmap(value) != validityBitmap(first)) {
            return false;
        }
        if (first instanceof VariableWidthBlock firstVariableWidth) {
            return firstVariableWidth.getRawOffsets() == ((VariableWidthBlock) value).getRawOffsets();
        }
        return true;
    }

    private boolean canReplaceParts(Block block, Object backing, int regionCount)
    {
        // A reference outside this bucket would keep the original storage alive.
        if (trackedObjects.referenceCount(backing) != regionCount) {
            return false;
        }
        int parts = 1;
        if (block instanceof VariableWidthBlock variableWidthBlock) {
            if (trackedObjects.referenceCount(variableWidthBlock.getRawOffsets()) != regionCount) {
                return false;
            }
            parts++;
        }
        long[] validity = validityBitmap(block);
        if (validity != null) {
            if (trackedObjects.referenceCount(validity) != regionCount) {
                return false;
            }
            parts++;
        }
        return trackedObjects.canReplaceWithoutResizing(parts);
    }

    private static long[] validityBitmap(Block block)
    {
        return switch (block) {
            case BitArrayBlock value -> value.getRawValueIsValid();
            case ByteArrayBlock value -> value.getRawValueIsValid();
            case ShortArrayBlock value -> value.getRawValueIsValid();
            case IntArrayBlock value -> value.getRawValueIsValid();
            case LongArrayBlock value -> value.getRawValueIsValid();
            case Fixed12Block value -> value.getRawValueIsValid();
            case Int128ArrayBlock value -> value.getRawValueIsValid();
            case VariableWidthBlock value -> value.getRawValueIsValid();
            default -> throw new IllegalArgumentException("Unsupported block: " + block);
        };
    }

    private static BlockBuilder createBlockBuilder(Block template, int positionCount, int expectedBytes)
    {
        return switch (template) {
            case BitArrayBlock _ -> new BitArrayBlockBuilder(null, positionCount);
            case ByteArrayBlock _ -> new ByteArrayBlockBuilder(null, positionCount);
            case ShortArrayBlock _ -> new ShortArrayBlockBuilder(null, positionCount);
            case IntArrayBlock _ -> new IntArrayBlockBuilder(null, positionCount);
            case LongArrayBlock _ -> new LongArrayBlockBuilder(null, positionCount);
            case Fixed12Block _ -> new Fixed12BlockBuilder(null, positionCount);
            case Int128ArrayBlock _ -> new Int128ArrayBlockBuilder(null, positionCount);
            case VariableWidthBlock _ -> new VariableWidthBlockBuilder(null, positionCount, expectedBytes);
            default -> throw new IllegalArgumentException("Unsupported block: " + template);
        };
    }
}
