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

import io.trino.spi.block.Block;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.MapHashTables;
import io.trino.spi.block.SqlMap;
import io.trino.spi.type.MapType;

import java.util.Optional;
import java.util.function.ObjLongConsumer;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.array.BlockBigArray.isFlatValueBlock;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

public final class SqlMapBigArray
        extends CompactableBigArray<SqlMap>
{
    private static final int INSTANCE_SIZE = instanceSize(SqlMapBigArray.class);
    private static final int SQL_MAP_INSTANCE_SIZE = instanceSize(SqlMap.class);
    // Allow space for a SqlMap wrapper, HashTableSupplier, and a share of the packed
    // key/value block headers per surviving map.
    private static final int MAP_OVERHEAD = 96;
    private static final int BUILDER_OVERHEAD = 512;

    // Reusable callbacks avoid per-call lambda allocations in set() and compaction.
    private final ObjLongConsumer<Object> removePart = this::removePart;
    private final ObjLongConsumer<Object> addPart = this::addPart;
    private final ObjLongConsumer<Object> extractHashTablesPart = this::extractHashTablesPart;
    // Shared key/value block and MapHashTables bytes tracked in trackedObjects,
    // excluding per-map SqlMap wrapper instances.
    private long sizeOfShared;
    // Count of flat maps whose individual size satisfies the 4x compaction waste threshold.
    private long compactableMapCount;
    private SqlMap updatingMap;
    private MapHashTables extractedHashTables;

    public SqlMapBigArray()
    {
        this(null);
    }

    public SqlMapBigArray(SqlMap sqlMap)
    {
        super(sqlMap);
    }

    /**
     * Returns the size of this big array in bytes.
     */
    public long sizeOf()
    {
        return INSTANCE_SIZE + retainedSize();
    }

    /**
     * Returns the element of this big array at specified index. Compaction may replace the
     * original map with an equivalent map backed by smaller key and value blocks.
     *
     * @param index a position in this big array.
     * @return the element of this big array at the specified position.
     */
    public SqlMap get(long index)
    {
        return array.get(index);
    }

    /**
     * Sets the element of this big array at specified index.
     *
     * @param index a position in this big array.
     */
    public void set(long index, SqlMap value)
    {
        SqlMap previousValue = array.getAndSet(index, value);
        updateCopyEstimate(previousValue, value);
        if (previousValue != null) {
            forEachPart(previousValue, removePart);
        }
        if (value != null) {
            forEachPart(value, addPart);
        }
        recordUpdate(index);
    }

    private void forEachPart(SqlMap map, ObjLongConsumer<Object> consumer)
    {
        updatingMap = map;
        try {
            map.retainedBytesForEachPart(consumer);
        }
        finally {
            updatingMap = null;
        }
    }

    private void updateCopyEstimate(SqlMap previousValue, SqlMap value)
    {
        // Only maps whose key and value blocks are flat value blocks have an O(1) copy estimate and bounded copy.
        if (isFlatMap(previousValue)) {
            long copySize = sizeOfCopy(previousValue);
            sizeOfCopies -= copySize;
            if (isWorthCompacting(copySize, sharedRetainedSize(previousValue))) {
                compactableMapCount--;
            }
        }
        if (isFlatMap(value)) {
            long copySize = sizeOfCopy(value);
            sizeOfCopies += copySize;
            if (isWorthCompacting(copySize, sharedRetainedSize(value))) {
                compactableMapCount++;
            }
        }
    }

    private void removePart(Object object, long size)
    {
        if (updatingMap == object) {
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
        if (updatingMap == object) {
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

    private void extractHashTablesPart(Object object, long size)
    {
        if (object instanceof MapHashTables hashTables) {
            extractedHashTables = hashTables;
        }
    }

    private MapHashTables extractHashTables(SqlMap map)
    {
        extractedHashTables = null;
        map.retainedBytesForEachPart(extractHashTablesPart);
        MapHashTables hashTables = requireNonNull(extractedHashTables, "extractedHashTables is null");
        extractedHashTables = null;
        return hashTables;
    }

    private MapHashTables extractHashTables(MapBlock block)
    {
        extractedHashTables = null;
        block.retainedBytesForEachPart(extractHashTablesPart);
        MapHashTables hashTables = requireNonNull(extractedHashTables, "extractedHashTables is null");
        extractedHashTables = null;
        return hashTables;
    }

    @Override
    boolean hasCompactableValues()
    {
        return compactableMapCount > 0 && sizeOfCopies > 0;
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
        // Leave room for temporary position arrays and builder growth as well as the copies.
        return min(MAX_COPY_SIZE, sizeOfCopies + (sizeOfCopies >> 1) + BUILDER_OVERHEAD);
    }

    @Override
    Object backing(SqlMap map)
    {
        return isFlatMap(map) ? map.getRawKeyBlock() : null;
    }

    @Override
    Object indexBacking(SqlMap map)
    {
        Object backing = backing(map);
        if (backing == null || !isWorthCompacting(sizeOfCopy(map), sharedRetainedSize(map))) {
            return null;
        }
        return backing;
    }

    @Override
    long compactBucket(BucketIndex index, Object lastBacking, long remaining)
    {
        SqlMap first = null;
        Object backing = null;
        MapHashTables firstHashTables = null;
        int mapCount = 0;
        long totalEntries = 0;
        long bytes = 0;

        // Re-validate the whole chain: a position may have changed since the index
        // was built, or a second backing may have hashed to the same bucket.
        for (int entry = index.firstEntry(); entry >= 0; entry = index.nextEntry(entry)) {
            SqlMap value = array.get(index.position(entry));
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
                firstHashTables = extractHashTables(first);
            }
            else if (!hasSameLayout(first, firstHashTables, value)) {
                return 0;
            }
            bytes += value.getSizeInBytes();
            if (bytes > MAX_COPY_SIZE) {
                return 0;
            }
            totalEntries += value.getSize();
            mapCount++;
        }
        if (backing == null) {
            return 0;
        }

        long compactSize = bytes + (long) mapCount * MAP_OVERHEAD;
        long copySize = compactSize + (bytes >> 1) + BUILDER_OVERHEAD;
        if (copySize > MAX_COPY_SIZE
                || !isWorthCompacting(compactSize, sharedRetainedSize(first))
                || !canReplaceParts(first, firstHashTables, mapCount)) {
            return 0;
        }
        if (copySize > remaining) {
            return copySize;
        }

        // Pack surviving maps sharing the same key and value blocks into one compact MapBlock.
        MapBlock packed = packMaps(index, first, backing, mapCount, toIntExact(totalEntries));
        replaceSharedParts(first, firstHashTables, packed, mapCount);
        installPackedMaps(index, backing, packed);
        return copySize;
    }

    private MapBlock packMaps(BucketIndex index, SqlMap first, Object backing, int mapCount, int totalEntries)
    {
        int[] offsets = new int[mapCount + 1];
        int[] positions = null;
        if (mapCount == 1) {
            offsets[1] = first.getSize();
        }
        else {
            positions = new int[totalEntries];
            int mapIndex = 0;
            int entryIndex = 0;
            for (int entry = index.firstEntry(); entry >= 0; entry = index.nextEntry(entry)) {
                SqlMap value = array.get(index.position(entry));
                if (backing(value) == backing) {
                    int offset = value.getRawOffset();
                    int size = value.getSize();
                    for (int i = 0; i < size; i++) {
                        positions[entryIndex++] = offset + i;
                    }
                    offsets[++mapIndex] = entryIndex;
                }
            }
        }
        Block rawKeyBlock = first.getRawKeyBlock();
        Block rawValueBlock = first.getRawValueBlock();
        Block packedKeys = copyMapEntries(rawKeyBlock, first, positions, totalEntries);
        Block packedValues = rawValueBlock == rawKeyBlock ? packedKeys : copyMapEntries(rawValueBlock, first, positions, totalEntries);
        return MapBlock.fromKeyValueBlock(Optional.empty(), offsets, packedKeys, packedValues, (MapType) first.getMapType());
    }

    private static Block copyMapEntries(Block block, SqlMap first, int[] positions, int totalEntries)
    {
        if (positions == null) {
            return block.copyRegion(first.getRawOffset(), first.getSize());
        }
        return block.copyPositions(positions, 0, totalEntries);
    }

    private void replaceSharedParts(SqlMap oldMap, MapHashTables oldHashTables, MapBlock packed, int mapCount)
    {
        Block oldKeyBlock = oldMap.getRawKeyBlock();
        Block oldValueBlock = oldMap.getRawValueBlock();
        if (trackedObjects.addAndGet(oldKeyBlock, -mapCount) == 0) {
            long size = oldKeyBlock.getRetainedSizeInBytes();
            sizeOfValues -= size;
            sizeOfShared -= size;
        }
        if (trackedObjects.addAndGet(oldValueBlock, -mapCount) == 0) {
            long size = oldValueBlock.getRetainedSizeInBytes();
            sizeOfValues -= size;
            sizeOfShared -= size;
        }
        if (trackedObjects.addAndGet(oldHashTables, -mapCount) == 0) {
            long size = oldHashTables.getRetainedSizeInBytes();
            sizeOfValues -= size;
            sizeOfShared -= size;
        }

        Block newKeyBlock = packed.getRawKeyBlock();
        Block newValueBlock = packed.getRawValueBlock();
        MapHashTables newHashTables = extractHashTables(packed);
        if (trackedObjects.addAndGet(newKeyBlock, mapCount) == mapCount) {
            long size = newKeyBlock.getRetainedSizeInBytes();
            sizeOfValues += size;
            sizeOfShared += size;
        }
        if (trackedObjects.addAndGet(newValueBlock, mapCount) == mapCount) {
            long size = newValueBlock.getRetainedSizeInBytes();
            sizeOfValues += size;
            sizeOfShared += size;
        }
        if (trackedObjects.addAndGet(newHashTables, mapCount) == mapCount) {
            long size = newHashTables.getRetainedSizeInBytes();
            sizeOfValues += size;
            sizeOfShared += size;
        }
    }

    private void installPackedMaps(BucketIndex index, Object backing, MapBlock packed)
    {
        int mapIndex = 0;
        for (int entry = index.firstEntry(); entry >= 0; entry = index.nextEntry(entry)) {
            long position = index.position(entry);
            SqlMap value = array.get(position);
            if (backing(value) == backing) {
                SqlMap compacted = packed.getMap(mapIndex++);
                // Both SqlMap instances have the same INSTANCE_SIZE, so per-map instance
                // sizes cancel without adjusting sizeOfValues.
                array.set(position, compacted);
                updateCopyEstimate(value, compacted);
            }
        }
    }

    private static boolean isFlatMap(SqlMap map)
    {
        return map != null
                && isFlatValueBlock(map.getRawKeyBlock())
                && isFlatValueBlock(map.getRawValueBlock());
    }

    private static long sizeOfCopy(SqlMap map)
    {
        return map.getSizeInBytes() + MAP_OVERHEAD;
    }

    private static boolean isWorthCompacting(long compactSize, long retainedSize)
    {
        return 4 * compactSize + BUILDER_OVERHEAD < retainedSize;
    }

    private boolean hasSameLayout(SqlMap first, MapHashTables firstHashTables, SqlMap value)
    {
        return value.getRawKeyBlock() == first.getRawKeyBlock()
                && value.getRawValueBlock() == first.getRawValueBlock()
                && value.getMapType().equals(first.getMapType())
                && extractHashTables(value) == firstHashTables;
    }

    private static long sharedRetainedSize(SqlMap map)
    {
        Block keyBlock = map.getRawKeyBlock();
        Block valueBlock = map.getRawValueBlock();
        long size = map.getRetainedSizeInBytes() - SQL_MAP_INSTANCE_SIZE;
        if (keyBlock == valueBlock) {
            size -= valueBlock.getRetainedSizeInBytes();
        }
        return size;
    }

    private boolean canReplaceParts(SqlMap map, MapHashTables hashTables, int mapCount)
    {
        if (trackedObjects.referenceCount(hashTables) != mapCount) {
            return false;
        }
        Block keyBlock = map.getRawKeyBlock();
        Block valueBlock = map.getRawValueBlock();
        int removedKeys;
        if (keyBlock == valueBlock) {
            if (trackedObjects.referenceCount(keyBlock) != 2L * mapCount) {
                return false;
            }
            removedKeys = 2;
        }
        else {
            if (trackedObjects.referenceCount(keyBlock) != mapCount || trackedObjects.referenceCount(valueBlock) != mapCount) {
                return false;
            }
            removedKeys = 3;
        }
        return trackedObjects.canReplaceWithoutResizing(removedKeys);
    }
}
