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

import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableList;
import io.airlift.units.DataSize;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.trino.operator.AppendOnlyVariableWidthData.POINTER_SIZE;
import static io.trino.operator.AppendOnlyVariableWidthData.getChunkOffset;
import static io.trino.spi.StandardErrorCode.GENERIC_INSUFFICIENT_RESOURCES;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.FLAT;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.VALUE_BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FLAT_RETURN;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.predicate.Range.range;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.TypeUtils.isDirectLongComparisonValidType;
import static io.trino.spi.type.TypeUtils.isFloatingPointNaN;
import static io.trino.spi.type.TypeUtils.readNativeValue;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static it.unimi.dsi.fastutil.HashCommon.murmurHash3;
import static java.lang.Math.multiplyExact;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static java.util.Objects.requireNonNull;

public class JoinDomainBuilder
{
    private static final int INSTANCE_SIZE = instanceSize(JoinDomainBuilder.class);

    private static final int DEFAULT_DISTINCT_HASH_CAPACITY = 64;

    private static final int VECTOR_LENGTH = Long.BYTES;
    private static final VarHandle LONG_HANDLE = MethodHandles.byteArrayViewVarHandle(long[].class, LITTLE_ENDIAN);

    private final Type type;
    private final boolean directLongType;

    private final int maxDistinctValues;
    private final long maxFilterSizeInBytes;
    private final Runnable notifyStateChange;

    private final MethodHandle readFlat;
    private final MethodHandle writeFlat;

    private final MethodHandle hashFlat;
    private final MethodHandle hashBlock;

    private final MethodHandle identicalFlatFlat;
    private final MethodHandle identicalFlatBlock;

    private final MethodHandle compareFlatFlat;
    private final MethodHandle compareBlockBlock;

    private final int distinctRecordSize;
    private final int distinctRecordValueOffset;

    private int distinctCapacity;
    private int distinctMask;

    private byte[] distinctControl;
    private byte[] distinctRecords;
    private long[] distinctLongs;
    private boolean hasZero;
    private long minLong = Long.MAX_VALUE;
    private long maxLong = Long.MIN_VALUE;
    private boolean hasMinMaxLong;
    private AppendOnlyVariableWidthData distinctVariableWidthData;

    private int distinctSize;
    private int distinctMaxFill;

    private ValueBlock minValue;
    private ValueBlock maxValue;

    private boolean collectDistinctValues = true;
    private boolean collectMinMax;

    private long retainedSizeInBytes = INSTANCE_SIZE;

    /**
     * Indicates whether null values are allowed in the join domain.
     * This is set to true if any null values are observed in the input blocks
     * during domain building, and is used to determine whether the resulting
     * domain should include nulls.
     */
    private boolean nullAllowed;

    public JoinDomainBuilder(
            Type type,
            int maxDistinctValues,
            DataSize maxFilterSize,
            boolean minMaxEnabled,
            Runnable notifyStateChange,
            TypeOperators typeOperators)
    {
        this.type = requireNonNull(type, "type is null");
        this.directLongType = isDirectLongComparisonValidType(type);

        this.maxDistinctValues = maxDistinctValues;
        this.maxFilterSizeInBytes = maxFilterSize.toBytes();
        this.notifyStateChange = requireNonNull(notifyStateChange, "notifyStateChange is null");

        // Skipping REAL, DOUBLE and NUMBER in collectMinMaxValues to avoid dealing with NaN values
        this.collectMinMax = minMaxEnabled && type.isOrderable() && type != REAL && type != DOUBLE && type != NUMBER;

        if (directLongType) {
            this.readFlat = null;
            this.writeFlat = null;
            this.hashFlat = null;
            this.hashBlock = null;
            this.identicalFlatFlat = null;
            this.identicalFlatBlock = null;
            this.compareFlatFlat = null;
            this.compareBlockBlock = null;
            this.distinctRecordValueOffset = 0;
            this.distinctRecordSize = Long.BYTES;
            this.distinctCapacity = DEFAULT_DISTINCT_HASH_CAPACITY;
            this.distinctMaxFill = computeDirectLongMaxFill(distinctCapacity);
            this.distinctMask = distinctCapacity - 1;
            this.distinctLongs = new long[distinctCapacity];
            this.retainedSizeInBytes += sizeOf(distinctLongs);
            return;
        }

        MethodHandle readOperator = typeOperators.getReadValueOperator(type, simpleConvention(NULLABLE_RETURN, FLAT));
        readOperator = readOperator.asType(readOperator.type().changeReturnType(Object.class));
        this.readFlat = readOperator;
        this.writeFlat = typeOperators.getReadValueOperator(type, simpleConvention(FLAT_RETURN, VALUE_BLOCK_POSITION_NOT_NULL));

        this.hashFlat = typeOperators.getHashCodeOperator(type, simpleConvention(FAIL_ON_NULL, FLAT));
        this.hashBlock = typeOperators.getHashCodeOperator(type, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL));
        this.identicalFlatFlat = typeOperators.getIdenticalOperator(type, simpleConvention(FAIL_ON_NULL, FLAT, FLAT));
        this.identicalFlatBlock = typeOperators.getIdenticalOperator(type, simpleConvention(FAIL_ON_NULL, FLAT, VALUE_BLOCK_POSITION_NOT_NULL));
        if (collectMinMax) {
            this.compareFlatFlat = typeOperators.getComparisonUnorderedLastOperator(type, simpleConvention(FAIL_ON_NULL, FLAT, FLAT));
            this.compareBlockBlock = typeOperators.getComparisonUnorderedLastOperator(type, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, VALUE_BLOCK_POSITION_NOT_NULL));
        }
        else {
            this.compareFlatFlat = null;
            this.compareBlockBlock = null;
        }

        distinctCapacity = DEFAULT_DISTINCT_HASH_CAPACITY;
        distinctMaxFill = (distinctCapacity / 16) * 15;
        distinctMask = distinctCapacity - 1;
        distinctControl = new byte[distinctCapacity + VECTOR_LENGTH];

        boolean variableWidth = type.isFlatVariableWidth();
        distinctVariableWidthData = variableWidth ? new AppendOnlyVariableWidthData() : null;
        distinctRecordValueOffset = (variableWidth ? POINTER_SIZE : 0);
        distinctRecordSize = distinctRecordValueOffset + type.getFlatFixedSize();
        distinctRecords = new byte[multiplyExact(distinctCapacity, distinctRecordSize)];

        retainedSizeInBytes += sizeOf(distinctControl) + sizeOf(distinctRecords);
    }

    public long getRetainedSizeInBytes()
    {
        return retainedSizeInBytes + (distinctVariableWidthData == null ? 0 : distinctVariableWidthData.getRetainedSizeBytes());
    }

    public boolean isCollecting()
    {
        return collectMinMax || collectDistinctValues;
    }

    public void add(Block block)
    {
        if (!nullAllowed && block.hasNull()) {
            nullAllowed = true;
        }
        if (directLongType) {
            addDirectLong(block);
            return;
        }
        if (collectDistinctValues) {
            switch (block) {
                case ValueBlock valueBlock -> {
                    for (int position = 0; position < block.getPositionCount(); position++) {
                        add(valueBlock, position);
                    }
                }
                case RunLengthEncodedBlock rleBlock -> add(rleBlock.getValue(), 0);
                case DictionaryBlock dictionaryBlock -> {
                    ValueBlock dictionary = dictionaryBlock.getDictionary();
                    for (int i = 0; i < dictionaryBlock.getPositionCount(); i++) {
                        add(dictionary, dictionaryBlock.getId(i));
                    }
                }
            }

            // if the distinct size is too large, fall back to min max, and drop the distinct values
            if (distinctSize > maxDistinctValues || getRetainedSizeInBytes() > maxFilterSizeInBytes) {
                retainedSizeInBytes = INSTANCE_SIZE;
                if (collectMinMax) {
                    int minIndex = -1;
                    int maxIndex = -1;
                    for (int index = 0; index < distinctCapacity; index++) {
                        if (distinctControl[index] != 0) {
                            if (minIndex == -1) {
                                minIndex = index;
                                maxIndex = index;
                                continue;
                            }

                            if (valueCompare(index, minIndex) < 0) {
                                minIndex = index;
                            }
                            else if (valueCompare(index, maxIndex) > 0) {
                                maxIndex = index;
                            }
                        }
                    }
                    if (minIndex != -1) {
                        minValue = readValueToBlock(minIndex);
                        maxValue = readValueToBlock(maxIndex);
                        retainedSizeInBytes += minValue.getRetainedSizeInBytes() + maxValue.getRetainedSizeInBytes();
                    }
                }

                collectDistinctValues = false;
                distinctCapacity = 0;
                distinctControl = null;
                distinctRecords = null;
                distinctVariableWidthData = null;
                distinctSize = 0;
                distinctMaxFill = 0;

                // notify after isCollecting() reflects the dropped distinct values
                if (!collectMinMax) {
                    notifyStateChange.run();
                }
            }
        }
        else if (collectMinMax) {
            int minValuePosition = -1;
            int maxValuePosition = -1;

            ValueBlock valueBlock = block.getUnderlyingValueBlock();
            for (int i = 0; i < block.getPositionCount(); i++) {
                int position = block.getUnderlyingValuePosition(i);
                if (valueBlock.isNull(position)) {
                    continue;
                }
                if (minValuePosition == -1) {
                    // First non-null value
                    minValuePosition = position;
                    maxValuePosition = position;
                    continue;
                }
                if (valueCompare(valueBlock, position, valueBlock, minValuePosition) < 0) {
                    minValuePosition = position;
                }
                else if (valueCompare(valueBlock, position, valueBlock, maxValuePosition) > 0) {
                    maxValuePosition = position;
                }
            }

            if (minValuePosition == -1) {
                // all block values are nulls
                return;
            }

            if (minValue == null) {
                minValue = valueBlock.getSingleValueBlock(minValuePosition);
                maxValue = valueBlock.getSingleValueBlock(maxValuePosition);
                retainedSizeInBytes += minValue.getRetainedSizeInBytes() + maxValue.getRetainedSizeInBytes();
                return;
            }
            if (valueCompare(valueBlock, minValuePosition, minValue, 0) < 0) {
                retainedSizeInBytes -= minValue.getRetainedSizeInBytes();
                minValue = valueBlock.getSingleValueBlock(minValuePosition);
                retainedSizeInBytes += minValue.getRetainedSizeInBytes();
            }
            if (valueCompare(valueBlock, maxValuePosition, maxValue, 0) > 0) {
                retainedSizeInBytes -= maxValue.getRetainedSizeInBytes();
                maxValue = valueBlock.getSingleValueBlock(maxValuePosition);
                retainedSizeInBytes += maxValue.getRetainedSizeInBytes();
            }
        }
    }

    public void disableMinMax()
    {
        collectMinMax = false;
        hasMinMaxLong = false;
        if (minValue != null) {
            retainedSizeInBytes -= minValue.getRetainedSizeInBytes();
            minValue = null;
        }
        if (maxValue != null) {
            retainedSizeInBytes -= maxValue.getRetainedSizeInBytes();
            maxValue = null;
        }
    }

    public Domain build()
    {
        if (directLongType) {
            if (collectDistinctValues) {
                ImmutableList.Builder<Object> values = ImmutableList.builderWithExpectedSize(distinctSize);
                if (hasZero) {
                    values.add(0L);
                }
                for (long v : distinctLongs) {
                    if (v != 0L) {
                        values.add(v);
                    }
                }
                return Domain.create(ValueSet.copyOf(type, values.build()), nullAllowed);
            }
            if (collectMinMax) {
                if (!hasMinMaxLong) {
                    return nullAllowed ? Domain.onlyNull(type) : Domain.none(type);
                }
                return Domain.create(ValueSet.ofRanges(range(type, minLong, true, maxLong, true)), nullAllowed);
            }
            return Domain.all(type);
        }
        if (collectDistinctValues) {
            ImmutableList.Builder<Object> values = ImmutableList.builder();
            for (int i = 0; i < distinctCapacity; i++) {
                if (distinctControl[i] != 0) {
                    Object value = readValueToObject(i);
                    // join doesn't match rows with NaN values.
                    if (!isFloatingPointNaN(type, value)) {
                        values.add(value);
                    }
                }
            }
            return Domain.create(ValueSet.copyOf(type, values.build()), nullAllowed);
        }
        if (collectMinMax) {
            if (minValue == null) {
                // all values were null
                return nullAllowed ? Domain.onlyNull(type) : Domain.none(type);
            }
            Object min = readNativeValue(type, minValue, 0);
            Object max = readNativeValue(type, maxValue, 0);
            return Domain.create(ValueSet.ofRanges(range(type, min, true, max, true)), nullAllowed);
        }
        return Domain.all(type);
    }

    private void addDirectLong(Block block)
    {
        int positionCount = block.getPositionCount();
        if (positionCount == 0 || (!collectDistinctValues && !collectMinMax)) {
            return;
        }
        if (collectDistinctValues && (distinctSize > maxDistinctValues || retainedSizeInBytes > maxFilterSizeInBytes)) {
            transitionDirectLongToMinMax();
            if (!collectMinMax) {
                return;
            }
        }
        if (block instanceof RunLengthEncodedBlock rleBlock) {
            ValueBlock valueBlock = rleBlock.getValue();
            if (!valueBlock.isNull(0)) {
                long value = type.getLong(valueBlock, 0);
                if (collectDistinctValues) {
                    insertDistinctLong(value);
                }
                else {
                    updateMinMaxLong(value);
                }
            }
            return;
        }

        ValueBlock valueBlock = block.getUnderlyingValueBlock();
        boolean mayHaveNull = valueBlock.mayHaveNull();
        int start = 0;
        if (collectDistinctValues) {
            for (int i = 0; i < positionCount; i++) {
                int pos = block.getUnderlyingValuePosition(i);
                if (!mayHaveNull || !valueBlock.isNull(pos)) {
                    if (!insertDistinctLong(type.getLong(valueBlock, pos))) {
                        start = i + 1;
                        break;
                    }
                }
            }
            if (collectDistinctValues || !collectMinMax) {
                return;
            }
        }

        long min = minLong;
        long max = maxLong;
        boolean found = hasMinMaxLong;
        for (int i = start; i < positionCount; i++) {
            int pos = block.getUnderlyingValuePosition(i);
            if (!mayHaveNull || !valueBlock.isNull(pos)) {
                long value = type.getLong(valueBlock, pos);
                if (!found) {
                    min = value;
                    max = value;
                    found = true;
                }
                else {
                    if (value < min) {
                        min = value;
                    }
                    if (value > max) {
                        max = value;
                    }
                }
            }
        }
        minLong = min;
        maxLong = max;
        hasMinMaxLong = found;
    }

    private void updateMinMaxLong(long value)
    {
        if (!hasMinMaxLong) {
            minLong = value;
            maxLong = value;
            hasMinMaxLong = true;
        }
        else {
            if (value < minLong) {
                minLong = value;
            }
            if (value > maxLong) {
                maxLong = value;
            }
        }
    }

    // Returns true if still collecting distinct values, false if transitioned out of distinct mode.
    private boolean insertDistinctLong(long value)
    {
        if (value == 0L) {
            if (!hasZero) {
                hasZero = true;
                distinctSize++;
                if (distinctSize > maxDistinctValues || retainedSizeInBytes > maxFilterSizeInBytes) {
                    transitionDirectLongToMinMax();
                    return false;
                }
            }
            return true;
        }

        long[] longs = this.distinctLongs;
        int mask = this.distinctMask;
        int slot = (int) (murmurHash3(value) & mask);
        while (true) {
            long existing = longs[slot];
            if (existing == value) {
                return true;
            }
            if (existing == 0L) {
                longs[slot] = value;
                distinctSize++;
                if (distinctSize > maxDistinctValues || retainedSizeInBytes > maxFilterSizeInBytes) {
                    transitionDirectLongToMinMax();
                    return false;
                }
                if (distinctSize >= distinctMaxFill) {
                    if (!tryRehashDirectLong()) {
                        transitionDirectLongToMinMax();
                        return false;
                    }
                }
                return true;
            }
            slot = (slot + 1) & mask;
        }
    }

    private int computeDirectLongMaxFill(int capacity)
    {
        if (capacity <= (Integer.MAX_VALUE / 2) && INSTANCE_SIZE + sizeOfLongArray(capacity * 2) <= maxFilterSizeInBytes) {
            return (capacity * 3) / 4;
        }
        return (capacity / 16) * 15;
    }

    private boolean tryRehashDirectLong()
    {
        long[] oldLongs = this.distinctLongs;
        long newCapacityLong = distinctCapacity * 2L;
        if (newCapacityLong > Integer.MAX_VALUE) {
            throw new TrinoException(GENERIC_INSUFFICIENT_RESOURCES, "Size of hash table cannot exceed 1 billion entries");
        }
        int newCapacity = (int) newCapacityLong;
        long newRetainedSize = INSTANCE_SIZE + sizeOfLongArray(newCapacity);
        if (newRetainedSize > maxFilterSizeInBytes) {
            return false;
        }
        int newMask = newCapacity - 1;
        long[] newLongs = new long[newCapacity];
        for (long v : oldLongs) {
            if (v != 0L) {
                int slot = (int) (murmurHash3(v) & newMask);
                while (newLongs[slot] != 0L) {
                    slot = (slot + 1) & newMask;
                }
                newLongs[slot] = v;
            }
        }
        distinctCapacity = newCapacity;
        distinctMaxFill = computeDirectLongMaxFill(newCapacity);
        distinctMask = newMask;
        distinctLongs = newLongs;
        retainedSizeInBytes = INSTANCE_SIZE + sizeOf(newLongs);
        return true;
    }

    private void transitionDirectLongToMinMax()
    {
        retainedSizeInBytes = INSTANCE_SIZE;
        if (collectMinMax) {
            long min = Long.MAX_VALUE;
            long max = Long.MIN_VALUE;
            boolean found = false;
            if (hasZero) {
                min = 0L;
                max = 0L;
                found = true;
            }
            for (long v : distinctLongs) {
                if (v != 0L) {
                    if (!found) {
                        min = v;
                        max = v;
                        found = true;
                    }
                    else {
                        if (v < min) {
                            min = v;
                        }
                        if (v > max) {
                            max = v;
                        }
                    }
                }
            }
            minLong = min;
            maxLong = max;
            hasMinMaxLong = found;
        }
        collectDistinctValues = false;
        distinctCapacity = 0;
        distinctLongs = null;
        hasZero = false;
        distinctSize = 0;
        distinctMaxFill = 0;
        if (!collectMinMax) {
            notifyStateChange.run();
        }
    }

    private void add(ValueBlock block, int position)
    {
        if (block.isNull(position)) {
            return;
        }

        long hash = valueHashCode(block, position);

        byte hashPrefix = getHashPrefix(hash);
        int hashBucket = getHashBucket(hash);

        int step = 1;
        long repeated = repeat(hashPrefix);

        while (true) {
            final long controlVector = getControlVector(hashBucket);

            int matchBucket = matchInVector(block, position, hashBucket, repeated, controlVector);
            if (matchBucket >= 0) {
                return;
            }

            int emptyIndex = findEmptyInVector(controlVector, hashBucket);
            if (emptyIndex >= 0) {
                insert(emptyIndex, block, position, hashPrefix);
                distinctSize++;

                if (distinctSize >= distinctMaxFill) {
                    rehash();
                }
                return;
            }

            hashBucket = bucket(hashBucket + step);
            step += VECTOR_LENGTH;
        }
    }

    private int matchInVector(byte[] otherValues, AppendOnlyVariableWidthData otherVariableWidthData, int position, int vectorStartBucket, long repeated, long controlVector)
    {
        long controlMatches = match(controlVector, repeated);
        while (controlMatches != 0) {
            int slot = Long.numberOfTrailingZeros(controlMatches) >>> 3;
            int bucket = bucket(vectorStartBucket + slot);
            if (valueIdentical(bucket, otherValues, otherVariableWidthData, position)) {
                return bucket;
            }

            controlMatches = controlMatches & (controlMatches - 1);
        }
        return -1;
    }

    private int matchInVector(ValueBlock block, int position, int vectorStartBucket, long repeated, long controlVector)
    {
        long controlMatches = match(controlVector, repeated);
        while (controlMatches != 0) {
            int bucket = bucket(vectorStartBucket + (Long.numberOfTrailingZeros(controlMatches) >>> 3));
            if (valueIdentical(bucket, block, position)) {
                return bucket;
            }

            controlMatches = controlMatches & (controlMatches - 1);
        }
        return -1;
    }

    private int findEmptyInVector(long vector, int vectorStartBucket)
    {
        long controlMatches = match(vector, 0x00_00_00_00_00_00_00_00L);
        if (controlMatches == 0) {
            return -1;
        }
        int slot = Long.numberOfTrailingZeros(controlMatches) >>> 3;
        return bucket(vectorStartBucket + slot);
    }

    private void insert(int index, ValueBlock block, int position, byte hashPrefix)
    {
        setControl(index, hashPrefix);

        int recordOffset = getRecordOffset(index);

        byte[] variableWidthChunk = null;
        int variableWidthChunkOffset = 0;
        if (distinctVariableWidthData != null) {
            int variableWidthLength = type.getFlatVariableWidthSize(block, position);
            variableWidthChunk = distinctVariableWidthData.allocate(distinctRecords, recordOffset, variableWidthLength);
            variableWidthChunkOffset = getChunkOffset(distinctRecords, recordOffset);
        }

        try {
            writeFlat.invokeExact(
                    block,
                    position,
                    distinctRecords,
                    recordOffset + distinctRecordValueOffset,
                    variableWidthChunk,
                    variableWidthChunkOffset);
        }
        catch (Throwable throwable) {
            Throwables.throwIfUnchecked(throwable);
            throw new RuntimeException(throwable);
        }
    }

    private void setControl(int index, byte hashPrefix)
    {
        distinctControl[index] = hashPrefix;
        if (index < VECTOR_LENGTH) {
            distinctControl[index + distinctCapacity] = hashPrefix;
        }
    }

    private void rehash()
    {
        int oldCapacity = distinctCapacity;
        byte[] oldControl = distinctControl;
        byte[] oldRecords = distinctRecords;

        long newCapacityLong = distinctCapacity * 2L;
        if (newCapacityLong > Integer.MAX_VALUE) {
            throw new TrinoException(GENERIC_INSUFFICIENT_RESOURCES, "Size of hash table cannot exceed 1 billion entries");
        }

        distinctSize = 0;
        distinctCapacity = (int) newCapacityLong;
        distinctMaxFill = (distinctCapacity / 16) * 15;
        distinctMask = distinctCapacity - 1;

        distinctControl = new byte[distinctCapacity + VECTOR_LENGTH];
        distinctRecords = new byte[multiplyExact(distinctCapacity, distinctRecordSize)];

        retainedSizeInBytes = retainedSizeInBytes - sizeOf(oldControl) - sizeOf(oldRecords) + sizeOf(distinctControl) + sizeOf(distinctRecords);

        for (int oldIndex = 0; oldIndex < oldCapacity; oldIndex++) {
            if (oldControl[oldIndex] != 0) {
                long hash = valueHashCode(oldRecords, oldIndex);

                byte hashPrefix = getHashPrefix(hash);
                int bucket = getHashBucket(hash);

                int step = 1;
                long repeated = repeat(hashPrefix);

                while (true) {
                    long controlVector = getControlVector(bucket);

                    int matchIndex = matchInVector(oldRecords, distinctVariableWidthData, oldIndex, bucket, repeated, controlVector);
                    if (matchIndex >= 0) {
                        break;
                    }

                    int emptyIndex = findEmptyInVector(controlVector, bucket);
                    if (emptyIndex >= 0) {
                        setControl(emptyIndex, hashPrefix);

                        System.arraycopy(
                                oldRecords,
                                getRecordOffset(oldIndex),
                                distinctRecords,
                                getRecordOffset(emptyIndex),
                                distinctRecordSize);
                        // variable width data does not need to be copied, since rehash only moves the fixed records

                        distinctSize++;
                        break;
                    }

                    bucket = bucket(bucket + step);
                    step += VECTOR_LENGTH;
                }
            }
        }
    }

    private long getControlVector(int bucket)
    {
        return (long) LONG_HANDLE.get(distinctControl, bucket);
    }

    private int getHashBucket(long hash)
    {
        return bucket((int) (hash >> 7));
    }

    private static byte getHashPrefix(long hash)
    {
        return (byte) ((hash & 0x7F) | 0x80);
    }

    private int bucket(int hash)
    {
        return hash & distinctMask;
    }

    private int getRecordOffset(int bucket)
    {
        return bucket * distinctRecordSize;
    }

    private Object readValueToObject(int position)
    {
        int recordOffset = getRecordOffset(position);

        try {
            byte[] variableWidthChunk = null;
            int variableChunkOffset = 0;
            if (distinctVariableWidthData != null) {
                variableWidthChunk = distinctVariableWidthData.getChunk(distinctRecords, recordOffset);
                variableChunkOffset = getChunkOffset(distinctRecords, recordOffset);
            }

            return (Object) readFlat.invokeExact(
                    distinctRecords,
                    recordOffset + distinctRecordValueOffset,
                    variableWidthChunk,
                    variableChunkOffset);
        }
        catch (Throwable throwable) {
            Throwables.throwIfUnchecked(throwable);
            throw new RuntimeException(throwable);
        }
    }

    private ValueBlock readValueToBlock(int position)
    {
        return writeNativeValue(type, readValueToObject(position));
    }

    private long valueHashCode(byte[] values, int position)
    {
        int recordOffset = getRecordOffset(position);

        try {
            byte[] variableWidthChunk = null;
            int variableWidthOffset = 0;
            if (distinctVariableWidthData != null) {
                variableWidthChunk = distinctVariableWidthData.getChunk(values, recordOffset);
                variableWidthOffset = getChunkOffset(values, recordOffset);
            }

            return (long) hashFlat.invokeExact(
                    values,
                    recordOffset + distinctRecordValueOffset,
                    variableWidthChunk,
                    variableWidthOffset);
        }
        catch (Throwable throwable) {
            Throwables.throwIfUnchecked(throwable);
            throw new RuntimeException(throwable);
        }
    }

    private long valueHashCode(ValueBlock right, int rightPosition)
    {
        try {
            return (long) hashBlock.invokeExact(right, rightPosition);
        }
        catch (Throwable throwable) {
            Throwables.throwIfUnchecked(throwable);
            throw new RuntimeException(throwable);
        }
    }

    private boolean valueIdentical(int leftPosition, ValueBlock right, int rightPosition)
    {
        byte[] leftFixedRecordChunk = distinctRecords;
        int leftRecordOffset = getRecordOffset(leftPosition);
        byte[] leftVariableWidthChunk = null;
        int leftVariableWidthOffset = 0;
        if (distinctVariableWidthData != null) {
            leftVariableWidthChunk = distinctVariableWidthData.getChunk(leftFixedRecordChunk, leftRecordOffset);
            leftVariableWidthOffset = getChunkOffset(leftFixedRecordChunk, leftRecordOffset);
        }

        try {
            return (boolean) identicalFlatBlock.invokeExact(
                    leftFixedRecordChunk,
                    leftRecordOffset + distinctRecordValueOffset,
                    leftVariableWidthChunk,
                    leftVariableWidthOffset,
                    right,
                    rightPosition);
        }
        catch (Throwable throwable) {
            Throwables.throwIfUnchecked(throwable);
            throw new RuntimeException(throwable);
        }
    }

    private boolean valueIdentical(int leftPosition, byte[] rightValues, AppendOnlyVariableWidthData rightVariableWidthData, int rightPosition)
    {
        byte[] leftFixedRecordChunk = distinctRecords;
        int leftRecordOffset = getRecordOffset(leftPosition);
        byte[] leftVariableWidthChunk = null;
        int leftVariableWidthOffset = 0;
        if (distinctVariableWidthData != null) {
            leftVariableWidthChunk = distinctVariableWidthData.getChunk(leftFixedRecordChunk, leftRecordOffset);
            leftVariableWidthOffset = getChunkOffset(leftFixedRecordChunk, leftRecordOffset);
        }

        byte[] rightFixedRecordChunk = rightValues;
        int rightRecordOffset = getRecordOffset(rightPosition);
        byte[] rightVariableWidthChunk = null;
        int rightVariableWidthOffset = 0;
        if (rightVariableWidthData != null) {
            rightVariableWidthChunk = rightVariableWidthData.getChunk(rightFixedRecordChunk, rightRecordOffset);
            rightVariableWidthOffset = getChunkOffset(rightFixedRecordChunk, rightRecordOffset);
        }

        try {
            return (boolean) identicalFlatFlat.invokeExact(
                    leftFixedRecordChunk,
                    leftRecordOffset + distinctRecordValueOffset,
                    leftVariableWidthChunk,
                    leftVariableWidthOffset,
                    rightFixedRecordChunk,
                    rightRecordOffset + distinctRecordValueOffset,
                    rightVariableWidthChunk,
                    rightVariableWidthOffset);
        }
        catch (Throwable throwable) {
            Throwables.throwIfUnchecked(throwable);
            throw new RuntimeException(throwable);
        }
    }

    private int valueCompare(ValueBlock left, int leftPosition, ValueBlock right, int rightPosition)
    {
        try {
            return (int) (long) compareBlockBlock.invokeExact(
                    left,
                    leftPosition,
                    right,
                    rightPosition);
        }
        catch (Throwable throwable) {
            Throwables.throwIfUnchecked(throwable);
            throw new RuntimeException(throwable);
        }
    }

    private int valueCompare(int leftPosition, int rightPosition)
    {
        int leftRecordOffset = getRecordOffset(leftPosition);
        int rightRecordOffset = getRecordOffset(rightPosition);

        byte[] leftVariableWidthChunk = null;
        byte[] rightVariableWidthChunk = null;
        int leftVariableWidthOffset = 0;
        int rightVariableWidthOffset = 0;
        if (distinctVariableWidthData != null) {
            leftVariableWidthChunk = distinctVariableWidthData.getChunk(distinctRecords, leftRecordOffset);
            rightVariableWidthChunk = distinctVariableWidthData.getChunk(distinctRecords, rightRecordOffset);
            leftVariableWidthOffset = getChunkOffset(distinctRecords, leftRecordOffset);
            rightVariableWidthOffset = getChunkOffset(distinctRecords, rightRecordOffset);
        }

        try {
            return (int) (long) compareFlatFlat.invokeExact(
                    distinctRecords,
                    leftRecordOffset + distinctRecordValueOffset,
                    leftVariableWidthChunk,
                    leftVariableWidthOffset,
                    distinctRecords,
                    rightRecordOffset + distinctRecordValueOffset,
                    rightVariableWidthChunk,
                    rightVariableWidthOffset);
        }
        catch (Throwable throwable) {
            Throwables.throwIfUnchecked(throwable);
            throw new RuntimeException(throwable);
        }
    }

    private static long repeat(byte value)
    {
        return ((value & 0xFF) * 0x01_01_01_01_01_01_01_01L);
    }

    private static long match(long vector, long repeatedValue)
    {
        // HD 6-1
        long comparison = vector ^ repeatedValue;
        return (comparison - 0x01_01_01_01_01_01_01_01L) & ~comparison & 0x80_80_80_80_80_80_80_80L;
    }
}
