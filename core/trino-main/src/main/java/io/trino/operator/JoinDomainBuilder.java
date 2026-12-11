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
import io.airlift.units.DataSize;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import jakarta.annotation.Nullable;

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
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.BLOCK_BUILDER;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FLAT_RETURN;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.predicate.Range.range;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.TypeUtils.isDirectLongComparisonValidType;
import static io.trino.spi.type.TypeUtils.isFloatingPointNaN;
import static io.trino.spi.type.TypeUtils.readNativeValue;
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
    private final int maxDistinctValues;
    private final long maxFilterSizeInBytes;
    private final Runnable notifyStateChange;

    private boolean collectMinMax;
    private final DomainCollector collector;

    /**
     * Indicates whether null values are allowed in the join domain.
     * This is set to true if any null values are observed in the input blocks
     * during domain building, and is used to determine whether the resulting
     * domain should include nulls.
     */
    private boolean nullAllowed;

    public record Operators(
            Type type,
            boolean minMaxSupported,
            MethodHandle readFlat,
            MethodHandle writeFlat,
            MethodHandle hashFlat,
            MethodHandle hashBlock,
            MethodHandle identicalFlatFlat,
            MethodHandle identicalFlatBlock,
            @Nullable MethodHandle compareFlatFlat,
            @Nullable MethodHandle compareBlockBlock)
    {
        public static Operators create(Type type, TypeOperators typeOperators)
        {
            requireNonNull(type, "type is null");
            requireNonNull(typeOperators, "typeOperators is null");
            // Skipping REAL, DOUBLE and NUMBER in min/max collection to avoid dealing with NaN values
            boolean minMaxSupported = type.isOrderable() && type != REAL && type != DOUBLE && type != NUMBER;
            MethodHandle compareFlatFlat = null;
            MethodHandle compareBlockBlock = null;
            if (minMaxSupported) {
                compareFlatFlat = typeOperators.getComparisonUnorderedLastOperator(type, simpleConvention(FAIL_ON_NULL, FLAT, FLAT));
                compareBlockBlock = typeOperators.getComparisonUnorderedLastOperator(type, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, VALUE_BLOCK_POSITION_NOT_NULL));
            }
            return new Operators(
                    type,
                    minMaxSupported,
                    typeOperators.getReadValueOperator(type, simpleConvention(BLOCK_BUILDER, FLAT)),
                    typeOperators.getReadValueOperator(type, simpleConvention(FLAT_RETURN, VALUE_BLOCK_POSITION_NOT_NULL)),
                    typeOperators.getHashCodeOperator(type, simpleConvention(FAIL_ON_NULL, FLAT)),
                    typeOperators.getHashCodeOperator(type, simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL)),
                    typeOperators.getIdenticalOperator(type, simpleConvention(FAIL_ON_NULL, FLAT, FLAT)),
                    typeOperators.getIdenticalOperator(type, simpleConvention(FAIL_ON_NULL, FLAT, VALUE_BLOCK_POSITION_NOT_NULL)),
                    compareFlatFlat,
                    compareBlockBlock);
        }
    }

    public JoinDomainBuilder(
            Operators operators,
            int maxDistinctValues,
            DataSize maxFilterSize,
            boolean minMaxEnabled,
            Runnable notifyStateChange)
    {
        requireNonNull(operators, "operators is null");
        this.type = operators.type();

        this.maxDistinctValues = maxDistinctValues;
        this.maxFilterSizeInBytes = maxFilterSize.toBytes();
        this.notifyStateChange = requireNonNull(notifyStateChange, "notifyStateChange is null");

        this.collectMinMax = minMaxEnabled && operators.minMaxSupported();

        // Narrower types take less memory in the flat records, so more distinct values fit in maxFilterSize
        if (isDirectLongComparisonValidType(type) && type.getFlatFixedSize() == Long.BYTES) {
            this.collector = new DirectLongCollector();
        }
        else {
            this.collector = new GenericCollector(operators);
        }
    }

    public long getRetainedSizeInBytes()
    {
        return INSTANCE_SIZE + collector.getRetainedSizeInBytes();
    }

    public boolean isCollecting()
    {
        return collectMinMax || collector.isCollectingDistinctValues();
    }

    public void add(Block block)
    {
        if (!nullAllowed && block.hasNull()) {
            nullAllowed = true;
        }
        collector.add(block);
    }

    public void disableMinMax()
    {
        collectMinMax = false;
        collector.clearMinMax();
    }

    public Domain build()
    {
        return collector.build(nullAllowed);
    }

    private void onDistinctValuesDropped()
    {
        // notify after isCollecting() reflects the dropped distinct values
        if (!collectMinMax) {
            notifyStateChange.run();
        }
    }

    private sealed interface DomainCollector
            permits DirectLongCollector, GenericCollector
    {
        long getRetainedSizeInBytes();

        boolean isCollectingDistinctValues();

        void add(Block block);

        void clearMinMax();

        Domain build(boolean nullAllowed);
    }

    private final class DirectLongCollector
            implements DomainCollector
    {
        private static final int COLLECTOR_INSTANCE_SIZE = instanceSize(DirectLongCollector.class);

        private int distinctCapacity = DEFAULT_DISTINCT_HASH_CAPACITY;
        private int distinctMask = DEFAULT_DISTINCT_HASH_CAPACITY - 1;
        private int distinctMaxFill;
        private long[] distinctLongs = new long[DEFAULT_DISTINCT_HASH_CAPACITY];
        private boolean hasZero;
        private int distinctSize;

        private long minLong = Long.MAX_VALUE;
        private long maxLong = Long.MIN_VALUE;
        private boolean hasMinMax;

        private boolean collectDistinctValues = true;
        private long retainedSizeInBytes;

        private DirectLongCollector()
        {
            this.distinctMaxFill = computeMaxFill(distinctCapacity);
            this.retainedSizeInBytes = COLLECTOR_INSTANCE_SIZE + sizeOf(distinctLongs);
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            return retainedSizeInBytes;
        }

        @Override
        public boolean isCollectingDistinctValues()
        {
            return collectDistinctValues;
        }

        @Override
        public void clearMinMax()
        {
            hasMinMax = false;
        }

        @Override
        public void add(Block block)
        {
            int positionCount = block.getPositionCount();
            if (positionCount == 0 || (!collectDistinctValues && !collectMinMax)) {
                return;
            }
            if (collectDistinctValues && (distinctSize > maxDistinctValues || JoinDomainBuilder.this.getRetainedSizeInBytes() > maxFilterSizeInBytes)) {
                transitionToMinMax();
                if (!collectMinMax) {
                    return;
                }
            }
            if (block instanceof RunLengthEncodedBlock rleBlock) {
                ValueBlock valueBlock = rleBlock.getValue();
                if (!valueBlock.isNull(0)) {
                    long value = type.getLong(valueBlock, 0);
                    if (collectDistinctValues) {
                        insertDistinct(value);
                    }
                    else {
                        updateMinMax(value);
                    }
                }
                return;
            }

            ValueBlock valueBlock = block.getUnderlyingValueBlock();
            boolean mayHaveNull = valueBlock.mayHaveNull();
            int start = 0;
            if (collectDistinctValues) {
                for (int index = 0; index < positionCount; index++) {
                    int position = block.getUnderlyingValuePosition(index);
                    if (!mayHaveNull || !valueBlock.isNull(position)) {
                        if (!insertDistinct(type.getLong(valueBlock, position))) {
                            start = index + 1;
                            break;
                        }
                    }
                }
                if (collectDistinctValues || !collectMinMax) {
                    return;
                }
            }

            for (int index = start; index < positionCount; index++) {
                int position = block.getUnderlyingValuePosition(index);
                if (!mayHaveNull || !valueBlock.isNull(position)) {
                    updateMinMax(type.getLong(valueBlock, position));
                }
            }
        }

        @Override
        public Domain build(boolean nullAllowed)
        {
            if (collectDistinctValues) {
                BlockBuilder distinctValues = type.createBlockBuilder(null, distinctSize);
                if (hasZero) {
                    type.writeLong(distinctValues, 0L);
                }
                for (long value : distinctLongs) {
                    if (value != 0L) {
                        type.writeLong(distinctValues, value);
                    }
                }
                return Domain.create(ValueSet.copyOf(type, distinctValues.build()), nullAllowed);
            }
            if (collectMinMax) {
                if (!hasMinMax) {
                    return nullAllowed ? Domain.onlyNull(type) : Domain.none(type);
                }
                return Domain.create(ValueSet.ofRanges(range(type, minLong, true, maxLong, true)), nullAllowed);
            }
            return Domain.all(type);
        }

        private void updateMinMax(long value)
        {
            if (!hasMinMax) {
                minLong = value;
                maxLong = value;
                hasMinMax = true;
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
        private boolean insertDistinct(long value)
        {
            if (value == 0L) {
                if (!hasZero) {
                    hasZero = true;
                    distinctSize++;
                    if (distinctSize > maxDistinctValues) {
                        transitionToMinMax();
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
                    if (distinctSize > maxDistinctValues) {
                        transitionToMinMax();
                        return false;
                    }
                    if (distinctSize >= distinctMaxFill && !tryRehash()) {
                        transitionToMinMax();
                        return false;
                    }
                    return true;
                }
                slot = (slot + 1) & mask;
            }
        }

        private int computeMaxFill(int capacity)
        {
            if (capacity <= (Integer.MAX_VALUE / 2) && INSTANCE_SIZE + COLLECTOR_INSTANCE_SIZE + sizeOfLongArray(capacity * 2) <= maxFilterSizeInBytes) {
                return (capacity * 3) / 4;
            }
            return (capacity / 16) * 15;
        }

        private boolean tryRehash()
        {
            long[] oldLongs = this.distinctLongs;
            long newCapacityLong = distinctCapacity * 2L;
            if (newCapacityLong > Integer.MAX_VALUE) {
                throw new TrinoException(GENERIC_INSUFFICIENT_RESOURCES, "Size of hash table cannot exceed 1 billion entries");
            }
            int newCapacity = (int) newCapacityLong;
            long newRetainedSize = INSTANCE_SIZE + COLLECTOR_INSTANCE_SIZE + sizeOfLongArray(newCapacity);
            if (newRetainedSize > maxFilterSizeInBytes) {
                return false;
            }
            int newMask = newCapacity - 1;
            long[] newLongs = new long[newCapacity];
            for (long value : oldLongs) {
                if (value != 0L) {
                    int slot = (int) (murmurHash3(value) & newMask);
                    while (newLongs[slot] != 0L) {
                        slot = (slot + 1) & newMask;
                    }
                    newLongs[slot] = value;
                }
            }
            distinctCapacity = newCapacity;
            distinctMaxFill = computeMaxFill(newCapacity);
            distinctMask = newMask;
            distinctLongs = newLongs;
            retainedSizeInBytes = COLLECTOR_INSTANCE_SIZE + sizeOf(newLongs);
            return true;
        }

        private void transitionToMinMax()
        {
            retainedSizeInBytes = COLLECTOR_INSTANCE_SIZE;
            if (collectMinMax) {
                hasMinMax = false;
                if (hasZero) {
                    updateMinMax(0L);
                }
                for (long value : distinctLongs) {
                    if (value != 0L) {
                        updateMinMax(value);
                    }
                }
            }
            collectDistinctValues = false;
            distinctCapacity = 0;
            distinctLongs = null;
            hasZero = false;
            distinctSize = 0;
            distinctMaxFill = 0;
            onDistinctValuesDropped();
        }
    }

    private final class GenericCollector
            implements DomainCollector
    {
        private static final int COLLECTOR_INSTANCE_SIZE = instanceSize(GenericCollector.class);

        private final Operators operators;

        private final int distinctRecordSize;
        private final int distinctRecordValueOffset;

        private int distinctCapacity;
        private int distinctMask;

        private byte[] distinctControl;
        private byte[] distinctRecords;
        private AppendOnlyVariableWidthData distinctVariableWidthData;

        private int distinctSize;
        private int distinctMaxFill;

        private ValueBlock minValue;
        private ValueBlock maxValue;

        private boolean collectDistinctValues = true;
        private long retainedSizeInBytes = COLLECTOR_INSTANCE_SIZE;

        private GenericCollector(Operators operators)
        {
            this.operators = requireNonNull(operators, "operators is null");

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

        @Override
        public long getRetainedSizeInBytes()
        {
            return retainedSizeInBytes + (distinctVariableWidthData == null ? 0 : distinctVariableWidthData.getRetainedSizeBytes());
        }

        @Override
        public boolean isCollectingDistinctValues()
        {
            return collectDistinctValues;
        }

        @Override
        public void clearMinMax()
        {
            if (minValue != null) {
                retainedSizeInBytes -= minValue.getRetainedSizeInBytes();
                minValue = null;
            }
            if (maxValue != null) {
                retainedSizeInBytes -= maxValue.getRetainedSizeInBytes();
                maxValue = null;
            }
        }

        @Override
        public void add(Block block)
        {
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
                        for (int index = 0; index < dictionaryBlock.getPositionCount(); index++) {
                            add(dictionary, dictionaryBlock.getId(index));
                        }
                    }
                }

                // if the distinct size is too large, fall back to min max, and drop the distinct values
                if (distinctSize > maxDistinctValues || JoinDomainBuilder.this.getRetainedSizeInBytes() > maxFilterSizeInBytes) {
                    retainedSizeInBytes = COLLECTOR_INSTANCE_SIZE;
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

                    onDistinctValuesDropped();
                }
            }
            else if (collectMinMax) {
                int minValuePosition = -1;
                int maxValuePosition = -1;

                ValueBlock valueBlock = block.getUnderlyingValueBlock();
                for (int index = 0; index < block.getPositionCount(); index++) {
                    int position = block.getUnderlyingValuePosition(index);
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

        @Override
        public Domain build(boolean nullAllowed)
        {
            if (collectDistinctValues) {
                BlockBuilder distinctValues = type.createBlockBuilder(null, distinctSize);
                for (int index = 0; index < distinctCapacity; index++) {
                    if (distinctControl[index] != 0) {
                        writeValue(index, distinctValues);
                    }
                }
                return Domain.create(ValueSet.copyOf(type, distinctValues.build()), nullAllowed);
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
                    // join doesn't match rows with NaN values.
                    if (isFloatingPointNaN(type, block, position)) {
                        return;
                    }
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
                operators.writeFlat().invokeExact(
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

        private int bucket(int hash)
        {
            return hash & distinctMask;
        }

        private int getRecordOffset(int bucket)
        {
            return bucket * distinctRecordSize;
        }

        private void writeValue(int position, BlockBuilder blockBuilder)
        {
            int recordOffset = getRecordOffset(position);

            try {
                byte[] variableWidthChunk = null;
                int variableChunkOffset = 0;
                if (distinctVariableWidthData != null) {
                    variableWidthChunk = distinctVariableWidthData.getChunk(distinctRecords, recordOffset);
                    variableChunkOffset = getChunkOffset(distinctRecords, recordOffset);
                }

                operators.readFlat().invokeExact(
                        distinctRecords,
                        recordOffset + distinctRecordValueOffset,
                        variableWidthChunk,
                        variableChunkOffset,
                        blockBuilder);
            }
            catch (Throwable throwable) {
                Throwables.throwIfUnchecked(throwable);
                throw new RuntimeException(throwable);
            }
        }

        private ValueBlock readValueToBlock(int position)
        {
            BlockBuilder blockBuilder = type.createBlockBuilder(null, 1);
            writeValue(position, blockBuilder);
            return blockBuilder.buildValueBlock();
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

                return (long) operators.hashFlat().invokeExact(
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
                return (long) operators.hashBlock().invokeExact(right, rightPosition);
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
                return (boolean) operators.identicalFlatBlock().invokeExact(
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
                return (boolean) operators.identicalFlatFlat().invokeExact(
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
                return (int) (long) operators.compareBlockBlock().invokeExact(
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
                return (int) (long) operators.compareFlatFlat().invokeExact(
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
    }

    private static byte getHashPrefix(long hash)
    {
        return (byte) ((hash & 0x7F) | 0x80);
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
