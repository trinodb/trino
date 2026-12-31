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
package io.trino.spi.predicate;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.errorprone.annotations.DoNotCall;
import io.airlift.slice.Slice;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.Type;
import io.trino.spi.type.UuidType;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import io.trino.spi.type.VariableWidthType;

import java.lang.invoke.MethodHandle;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.StringJoiner;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.VALUE_BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.DEFAULT_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.predicate.Preconditions.checkArgument;
import static io.trino.spi.predicate.Preconditions.checkState;
import static io.trino.spi.predicate.SortedRangeSet.DiscreteSetMarker.DISCRETE;
import static io.trino.spi.predicate.SortedRangeSet.DiscreteSetMarker.NON_DISCRETE;
import static io.trino.spi.predicate.SortedRangeSet.DiscreteSetMarker.UNKNOWN;
import static io.trino.spi.predicate.Utils.TUPLE_DOMAIN_TYPE_OPERATORS;
import static io.trino.spi.predicate.Utils.handleThrowable;
import static io.trino.spi.type.TypeUtils.isDirectLongComparisonValidType;
import static io.trino.spi.type.TypeUtils.isFloatingPointNaN;
import static io.trino.spi.type.TypeUtils.readNativeValue;
import static io.trino.spi.type.TypeUtils.typeHasNaN;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static java.lang.Math.addExact;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.lang.String.format;
import static java.util.Arrays.asList;
import static java.util.Collections.unmodifiableList;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.joining;

/**
 * A set containing zero or more Ranges of the same type over a continuous space of possible values.
 * Ranges are coalesced into the most compact representation of non-overlapping Ranges. This structure
 * allows iteration across these compacted Ranges in increasing order, as well as other common
 * set-related operation.
 */
public final class SortedRangeSet
        implements ValueSet
{
    private static final int INSTANCE_SIZE = instanceSize(SortedRangeSet.class);

    private final Type type;
    private final MethodHandle equalOperator;
    private final MethodHandle hashCodeOperator;
    private final MethodHandle comparisonOperator;
    private final MethodHandle rangeComparisonOperator;

    // Null for compact discrete storage: each value occurs once and both bounds are implicitly inclusive.
    // Nonempty compact storage always means a discrete set, while a discrete set may still be stored
    // as bound pairs (for example, one built from Range.equal ranges).
    private final boolean[] inclusive;
    private final Block values;
    private volatile DiscreteSetMarker discreteSetMarker;

    private int lazyHash;

    public enum DiscreteSetMarker
    {
        DISCRETE,
        // empty set is also considered non discrete
        NON_DISCRETE,
        UNKNOWN,
    }

    private SortedRangeSet(Type type, boolean[] inclusive, Block values, DiscreteSetMarker discreteSetMarker)
    {
        requireNonNull(type, "type is null");
        checkArgument(type.isOrderable(), "Type is not orderable: %s", type);
        this.type = type;
        this.equalOperator = TUPLE_DOMAIN_TYPE_OPERATORS.getEqualOperator(type, simpleConvention(DEFAULT_ON_NULL, BLOCK_POSITION_NOT_NULL, BLOCK_POSITION_NOT_NULL));
        this.hashCodeOperator = TUPLE_DOMAIN_TYPE_OPERATORS.getHashCodeOperator(type, simpleConvention(FAIL_ON_NULL, BLOCK_POSITION_NOT_NULL));
        // choice of placing unordered values first or last does not matter for this code
        this.comparisonOperator = TUPLE_DOMAIN_TYPE_OPERATORS.getComparisonUnorderedLastOperator(type, simpleConvention(FAIL_ON_NULL, BLOCK_POSITION, BLOCK_POSITION));
        // Calculating the comparison operator once instead of per range to avoid hitting TypeOperators cache
        this.rangeComparisonOperator = Range.getComparisonOperator(type);

        requireNonNull(values, "values is null");
        this.discreteSetMarker = requireNonNull(discreteSetMarker, "discreteSetMarker is null");
        if (inclusive == null) {
            checkArgument(discreteSetMarker == DISCRETE || values.getPositionCount() == 0, "Nonempty compact storage requires a DISCRETE marker");
            if (values.mayHaveNull()) {
                for (int position = 0; position < values.getPositionCount(); position++) {
                    checkArgument(!values.isNull(position), "Invalid null value at position %s of a discrete set", position);
                }
            }
            this.inclusive = null;
            this.values = values;
            return;
        }
        checkArgument(inclusive.length % 2 == 0, "Malformed inclusive markers");
        checkArgument(inclusive.length == values.getPositionCount(), "Size mismatch between inclusive markers and sortedRanges block: %s, %s", inclusive.length, values.getPositionCount());
        if (values.mayHaveNull()) {
            for (int position = 0; position < values.getPositionCount(); position++) {
                if (values.isNull(position)) {
                    checkArgument(discreteSetMarker != DISCRETE, "Invalid null value at position %s of a discrete set", position);
                    checkArgument(!inclusive[position], "Invalid inclusive marker for null value at position %s", position);
                    checkArgument(position == 0 || position == values.getPositionCount() - 1, "Invalid null value at position %s of %s", position, values.getPositionCount());
                }
            }
        }
        if (discreteSetMarker == DISCRETE) {
            int[] positions = new int[values.getPositionCount() / 2];
            for (int index = 0; index < positions.length; index++) {
                int low = index * 2;
                checkArgument(inclusive[low] && inclusive[low + 1] && compareValues(comparisonOperator, values, low, values, low + 1) == 0,
                        "Bounds at index %s are not a single inclusive value",
                        low);
                positions[index] = low;
            }
            this.inclusive = null;
            this.values = values.copyPositions(positions, 0, positions.length);
        }
        else {
            this.inclusive = inclusive;
            this.values = values;
        }
    }

    private SortedRangeSet(Type type, Block discreteValues)
    {
        this(type, null, discreteValues, discreteValues.getPositionCount() == 0 ? NON_DISCRETE : DISCRETE);
    }

    static SortedRangeSet none(Type type)
    {
        return new SortedRangeSet(
                type,
                new boolean[0],
                // TODO This can perhaps use an empty block singleton
                type.createBlockBuilder(null, 0).build(),
                // empty => no discrete set
                NON_DISCRETE);
    }

    static SortedRangeSet all(Type type)
    {
        return new SortedRangeSet(
                type,
                new boolean[] {false, false},
                // TODO This can perhaps use a "block with two nulls" singleton
                type.createBlockBuilder(null, 2)
                        .appendNull()
                        .appendNull()
                        .build(),
                NON_DISCRETE);
    }

    @JsonCreator
    @DoNotCall // For JSON deserialization only
    @Deprecated // Discourage usages in SPI consumers
    public static SortedRangeSet fromJson(
            @JsonProperty("type") Type type,
            @JsonProperty("inclusive") byte[] packedInclusive,
            @JsonProperty("sortedRanges") Block sortedRanges,
            @JsonProperty("discreteSetMarker") DiscreteSetMarker discreteSetMarker)
    {
        requireNonNull(type, "type is null");
        requireNonNull(sortedRanges, "sortedRanges is null");
        checkArgument(!(sortedRanges instanceof BlockBuilder), "sortedRanges must be a block: %s", sortedRanges);
        if (typeHasNaN(type)) {
            for (int position = 0; position < sortedRanges.getPositionCount(); position++) {
                checkArgument(!isFloatingPointNaN(type, sortedRanges, position), "Invalid NaN value at position %s", position);
            }
        }
        return new SortedRangeSet(type, unpackInclusive(packedInclusive, sortedRanges.getPositionCount()), sortedRanges, discreteSetMarker);
    }

    // Inclusive markers travel as a bit set, one bit per bound, least significant bit first.
    private static byte[] packInclusive(boolean[] inclusive)
    {
        byte[] packed = new byte[(inclusive.length + 7) / 8];
        for (int index = 0; index < inclusive.length; index++) {
            if (inclusive[index]) {
                packed[index >>> 3] |= (byte) (1 << (index & 7));
            }
        }
        return packed;
    }

    private static boolean[] unpackInclusive(byte[] packed, int count)
    {
        checkArgument(packed != null, "inclusive is null");
        int expectedLength = (count + 7) / 8;
        checkArgument(packed.length == expectedLength, "Size mismatch between inclusive markers and sortedRanges block: %s bytes, expected %s bytes for %s positions", packed.length, expectedLength, count);
        int usedBitsInLastByte = count & 7;
        checkArgument(usedBitsInLastByte == 0 || (packed[packed.length - 1] & 0xFF) >>> usedBitsInLastByte == 0, "Invalid inclusive marker beyond position %s", count - 1);
        boolean[] inclusive = new boolean[count];
        for (int index = 0; index < count; index++) {
            inclusive[index] = (packed[index >>> 3] & (1 << (index & 7))) != 0;
        }
        return inclusive;
    }

    /**
     * Provided discrete values that are unioned together to form the SortedRangeSet
     */
    static SortedRangeSet of(Type type, Object first, Object... rest)
    {
        if (rest.length == 0) {
            return of(type, first);
        }
        if (isDirectLongComparisonValidType(type)) {
            long[] values = new long[1 + rest.length];
            values[0] = (long) requireNonNull(first, "value is null");
            for (int i = 0; i < rest.length; i++) {
                values[i + 1] = (long) requireNonNull(rest[i], "value is null");
            }
            Arrays.sort(values);
            return fromOrderedLongValues(type, values);
        }
        if (isSliceOrderedType(type)) {
            Slice[] values = new Slice[1 + rest.length];
            values[0] = (Slice) requireNonNull(first, "value is null");
            for (int i = 0; i < rest.length; i++) {
                values[i + 1] = (Slice) requireNonNull(rest[i], "value is null");
            }
            Arrays.sort(values);
            return fromOrderedSliceValues(type, values);
        }

        BlockBuilder blockBuilder = type.createBlockBuilder(null, 1 + rest.length);
        requireNonNull(first, "value is null");
        writeNativeValue(type, blockBuilder, first);
        for (Object value : rest) {
            requireNonNull(value, "value is null");
            writeNativeValue(type, blockBuilder, value);
        }
        Block block = blockBuilder.build();

        return copyOfUnorderedValues(type, block);
    }

    static SortedRangeSet of(Type type, Collection<?> values)
    {
        if (values.isEmpty()) {
            return none(type);
        }
        if (isDirectLongComparisonValidType(type)) {
            long[] primitiveValues = new long[values.size()];
            int index = 0;
            for (Object value : values) {
                primitiveValues[index] = (long) requireNonNull(value, "value is null");
                index++;
            }
            Arrays.sort(primitiveValues);
            return fromOrderedLongValues(type, primitiveValues);
        }
        if (isSliceOrderedType(type)) {
            Slice[] sliceValues = new Slice[values.size()];
            int index = 0;
            for (Object value : values) {
                sliceValues[index] = (Slice) requireNonNull(value, "value is null");
                index++;
            }
            Arrays.sort(sliceValues);
            return fromOrderedSliceValues(type, sliceValues);
        }
        if (type instanceof DoubleType) {
            double[] doubleValues = new double[values.size()];
            int index = 0;
            for (Object value : values) {
                doubleValues[index] = (double) requireNonNull(value, "value is null");
                index++;
            }
            return fromUnorderedDoubleValues(type, doubleValues);
        }

        BlockBuilder blockBuilder = type.createBlockBuilder(null, values.size());
        for (Object value : values) {
            requireNonNull(value, "value is null");
            writeNativeValue(type, blockBuilder, value);
        }
        Block block = blockBuilder.build();

        return copyOfUnorderedValues(type, block);
    }

    /// Provided non-null values, which must not be NaN, are unioned together to form the SortedRangeSet.
    static SortedRangeSet copyOfUnorderedValues(Type type, Block block)
    {
        if (block.getPositionCount() == 0) {
            return none(type);
        }
        if (isDirectLongComparisonValidType(type)) {
            long[] values = new long[block.getPositionCount()];
            for (int position = 0; position < block.getPositionCount(); position++) {
                values[position] = type.getLong(block, position);
            }
            Arrays.sort(values);
            return fromOrderedLongValues(type, values);
        }
        if (isSliceOrderedType(type)) {
            Slice[] values = new Slice[block.getPositionCount()];
            for (int position = 0; position < block.getPositionCount(); position++) {
                values[position] = type.getSlice(block, position);
            }
            Arrays.sort(values);
            return fromOrderedSliceValues(type, values);
        }
        if (type instanceof DoubleType) {
            double[] values = new double[block.getPositionCount()];
            for (int position = 0; position < block.getPositionCount(); position++) {
                values[position] = type.getDouble(block, position);
            }
            return fromUnorderedDoubleValues(type, values);
        }

        // choice of placing unordered values first or last does not matter for this code
        MethodHandle comparisonOperator = TUPLE_DOMAIN_TYPE_OPERATORS.getComparisonUnorderedLastOperator(type, simpleConvention(FAIL_ON_NULL, BLOCK_POSITION, BLOCK_POSITION));

        List<Integer> indexes = new ArrayList<>(block.getPositionCount());
        for (int position = 0; position < block.getPositionCount(); position++) {
            indexes.add(position);
        }
        indexes.sort((left, right) -> compareValues(comparisonOperator, block, left, block, right));

        int[] positions = new int[block.getPositionCount()];
        positions[0] = indexes.get(0);
        int distinctCount = 1;

        for (int i = 1; i < indexes.size(); i++) {
            int compare = compareValues(comparisonOperator, block, indexes.get(i - 1), block, indexes.get(i));
            checkState(compare <= 0, "Values not sorted");
            if (compare == 0) {
                // equal, skip
                continue;
            }
            positions[distinctCount++] = indexes.get(i);
        }

        return new SortedRangeSet(type, block.copyPositions(positions, 0, distinctCount));
    }

    private static SortedRangeSet fromOrderedLongValues(Type type, long[] values)
    {
        int distinctCount = values.length > 0 ? 1 : 0;
        for (int i = 1; i < values.length; i++) {
            if (values[i] != values[i - 1]) {
                distinctCount++;
            }
        }

        BlockBuilder builder = type.createBlockBuilder(null, distinctCount);
        for (int i = 0; i < values.length; i++) {
            if (i > 0 && values[i] == values[i - 1]) {
                continue;
            }
            type.writeLong(builder, values[i]);
        }
        return new SortedRangeSet(type, builder.build());
    }

    // Keeps the sign of the first zero, matching the generic sort, and sorts values in place.
    private static SortedRangeSet fromUnorderedDoubleValues(Type type, double[] values)
    {
        boolean sawZero = false;
        boolean firstZeroIsNegative = false;
        for (int i = 0; i < values.length; i++) {
            if (values[i] == 0.0) {
                if (!sawZero) {
                    sawZero = true;
                    firstZeroIsNegative = Double.doubleToRawLongBits(values[i]) < 0;
                }
                values[i] = 0.0;
            }
        }
        Arrays.sort(values);

        int distinctCount = values.length > 0 ? 1 : 0;
        for (int i = 1; i < values.length; i++) {
            if (values[i] != values[i - 1]) {
                distinctCount++;
            }
        }

        BlockBuilder builder = type.createBlockBuilder(null, distinctCount);
        for (int i = 0; i < values.length; i++) {
            if (i > 0 && values[i] == values[i - 1]) {
                continue;
            }
            double value = values[i];
            if (value == 0.0 && firstZeroIsNegative) {
                value = -0.0;
            }
            type.writeDouble(builder, value);
        }
        return new SortedRangeSet(type, builder.build());
    }

    /**
     * Types whose values order and compare equal exactly like their {@link Slice} values, unlike char.
     */
    private static boolean isSliceOrderedType(Type type)
    {
        return type instanceof VarcharType || type instanceof VarbinaryType || type instanceof UuidType;
    }

    private static SortedRangeSet fromOrderedSliceValues(Type type, Slice[] values)
    {
        int distinctCount = values.length > 0 ? 1 : 0;
        long totalBytes = values.length > 0 ? values[0].length() : 0;
        for (int i = 1; i < values.length; i++) {
            if (!values[i].equals(values[i - 1])) {
                distinctCount++;
                totalBytes += values[i].length();
            }
        }

        BlockBuilder distinctValues;
        if (type instanceof VariableWidthType) {
            int expectedBytesPerEntry = distinctCount == 0 ? 0 : toIntExact(min(Integer.MAX_VALUE, (totalBytes + distinctCount - 1) / distinctCount));
            distinctValues = type.createBlockBuilder(null, distinctCount, expectedBytesPerEntry);
        }
        else {
            distinctValues = type.createBlockBuilder(null, distinctCount);
        }
        for (int i = 0; i < values.length; i++) {
            if (i > 0 && values[i].equals(values[i - 1])) {
                continue;
            }
            type.writeSlice(distinctValues, values[i]);
        }

        return new SortedRangeSet(type, distinctValues.build());
    }

    private static boolean[] allInclusive(int boundCount)
    {
        boolean[] inclusive = new boolean[boundCount];
        Arrays.fill(inclusive, true);
        return inclusive;
    }

    /**
     * Provided Ranges are unioned together to form the SortedRangeSet
     */
    static SortedRangeSet of(Range first, Range... rest)
    {
        if (rest.length == 0 && first.isSingleValue()) {
            return of(first.getType(), first.getSingleValue());
        }

        List<Range> rangeList = new ArrayList<>(rest.length + 1);
        rangeList.add(first);
        rangeList.addAll(asList(rest));
        return copyOf(first.getType(), rangeList);
    }

    static SortedRangeSet of(List<Range> rangeList)
    {
        checkArgument(!rangeList.isEmpty(), "cannot use empty rangeList");
        return copyOf(rangeList.get(0).getType(), rangeList);
    }

    private static SortedRangeSet of(Type type, Object value)
    {
        requireNonNull(value, "value is null");
        Block block = writeNativeValue(type, value);
        return new SortedRangeSet(type, block);
    }

    static SortedRangeSet copyOf(Type type, Collection<Range> ranges)
    {
        return buildFromUnsortedRanges(type, ranges);
    }

    /**
     * Provided Ranges are unioned together to form the SortedRangeSet
     */
    public static SortedRangeSet copyOf(Type type, List<Range> ranges)
    {
        return copyOf(type, (Collection<Range>) ranges);
    }

    @Override
    @JsonProperty
    public Type getType()
    {
        return type;
    }

    /**
     * Returns bound inclusivity markers paired with {@link #getSortedRanges()}.
     * For compact discrete sets, a new array is allocated on every call.
     */
    public boolean[] getInclusive()
    {
        return inclusive == null ? allInclusive(getRangeCount() * 2) : inclusive;
    }

    @JsonProperty("inclusive")
    @DoNotCall // For JSON serialization only
    @Deprecated // Discourage usages in SPI consumers
    public byte[] getPackedInclusive()
    {
        if (inclusive != null) {
            return packInclusive(inclusive);
        }
        int boundCount = getRangeCount() * 2;
        byte[] packed = new byte[(boundCount + 7) / 8];
        Arrays.fill(packed, (byte) 0xFF);
        if ((boundCount & 7) != 0) {
            packed[packed.length - 1] = (byte) ((1 << (boundCount & 7)) - 1);
        }
        return packed;
    }

    /**
     * Returns range bounds stored as alternating low/high pairs.
     * For compact discrete sets, a paired view block is allocated on every call.
     */
    @JsonProperty
    public Block getSortedRanges()
    {
        if (inclusive != null) {
            return values;
        }
        int rangeCount = values.getPositionCount();
        if (rangeCount == 0) {
            return values;
        }
        if (rangeCount == 1) {
            return RunLengthEncodedBlock.create(values, 2);
        }
        // Preserve the legacy bound-pair API and wire format without retaining its arrays.
        int[] positions = new int[rangeCount * 2];
        for (int index = 0; index < rangeCount; index++) {
            positions[index * 2] = index;
            positions[index * 2 + 1] = index;
        }
        // A dictionary adds two 4-byte ids per value, which inflates serialized size for narrow fixed-width types.
        if (type instanceof FixedWidthType fixedWidthType && fixedWidthType.getFixedSize() < Long.BYTES) {
            return values.copyPositions(positions, 0, positions.length);
        }
        return DictionaryBlock.create(positions.length, values, positions);
    }

    private int boundPosition(int position)
    {
        return inclusive == null ? position / 2 : position;
    }

    private boolean isInclusive(int position)
    {
        return inclusive == null || inclusive[position];
    }

    public List<Range> getOrderedRanges()
    {
        List<Range> ranges = new ArrayList<>(getRangeCount());
        for (int rangeIndex = 0; rangeIndex < getRangeCount(); rangeIndex++) {
            ranges.add(getRange(rangeIndex));
        }
        return unmodifiableList(ranges);
    }

    public int getRangeCount()
    {
        return inclusive == null ? values.getPositionCount() : inclusive.length / 2;
    }

    @Override
    public boolean isNone()
    {
        return getRangeCount() == 0;
    }

    @Override
    public boolean isAll()
    {
        if (getRangeCount() != 1) {
            return false;
        }
        return isRangeLowUnbounded(0) && isRangeHighUnbounded(0);
    }

    @Override
    public boolean isSingleValue()
    {
        return getRangeCount() == 1 && (inclusive == null || getRangeView(0).isSingleValue());
    }

    @Override
    public Object getSingleValue()
    {
        if (getRangeCount() == 1) {
            Optional<Object> singleValue = getRangeView(0).getSingleValue();
            if (singleValue.isPresent()) {
                return singleValue.get();
            }
        }
        throw new IllegalStateException("SortedRangeSet does not have just a single value");
    }

    // Used for serialization purpose only
    @JsonProperty("discreteSetMarker")
    public DiscreteSetMarker getDiscreteSetMarker()
    {
        return discreteSetMarker;
    }

    @Override
    public boolean isDiscreteSet()
    {
        if (discreteSetMarker == UNKNOWN) {
            discreteSetMarker = computeIsDiscreteSet() ? DISCRETE : NON_DISCRETE;
        }
        return discreteSetMarker == DISCRETE;
    }

    private boolean computeIsDiscreteSet()
    {
        for (int i = 0; i < getRangeCount(); i++) {
            if (!getRangeView(i).isSingleValue()) {
                return false;
            }
        }
        return !isNone();
    }

    @Override
    public List<Object> getDiscreteSet()
    {
        List<Object> discreteValues = new ArrayList<>(getRangeCount());
        for (int rangeIndex = 0; rangeIndex < getRangeCount(); rangeIndex++) {
            if (inclusive == null) {
                discreteValues.add(readNativeValue(type, values, rangeIndex));
            }
            else {
                RangeView range = getRangeView(rangeIndex);
                discreteValues.add(range.getSingleValue()
                        .orElseThrow(() -> new IllegalStateException("SortedRangeSet is not a discrete set")));
            }
        }
        return unmodifiableList(discreteValues);
    }

    @Override
    public boolean containsValue(Object value)
    {
        requireNonNull(value, "value is null");
        if (isFloatingPointNaN(type, value)) {
            return isAll();
        }
        if (isNone()) {
            return false;
        }

        Block valueAsBlock = writeNativeValue(type, value);
        RangeView valueRange = new RangeView(
                type,
                comparisonOperator,
                rangeComparisonOperator,
                true,
                valueAsBlock,
                0,
                true,
                valueAsBlock,
                0);

        // first candidate
        int lowRangeIndex = 0;
        // first non-candidate
        int highRangeIndex = getRangeCount();

        while (lowRangeIndex + 1 < highRangeIndex) {
            int midRangeIndex = (lowRangeIndex + highRangeIndex) >>> 1;
            int compare = getRangeView(midRangeIndex).compareLowBound(valueRange);
            if (compare <= 0) {
                // search value is in current range, or above
                lowRangeIndex = midRangeIndex;
            }
            else {
                // search value is less than current range min
                highRangeIndex = midRangeIndex;
            }
        }

        return getRangeView(lowRangeIndex).overlaps(valueRange);
    }

    public Range getSpan()
    {
        checkState(!isNone(), "Cannot get span if no ranges exist");
        int lastIndex = (getRangeCount() - 1) * 2 + 1;
        return new RangeView(
                type,
                comparisonOperator,
                rangeComparisonOperator,
                isInclusive(0),
                values,
                0,
                isInclusive(lastIndex),
                values,
                boundPosition(lastIndex))
                .toRange();
    }

    private Range getRange(int rangeIndex)
    {
        return getRangeView(rangeIndex).toRange();
    }

    private RangeView getRangeView(int rangeIndex)
    {
        int rangeLeft = 2 * rangeIndex;
        int rangeRight = 2 * rangeIndex + 1;
        return new RangeView(
                type,
                comparisonOperator,
                rangeComparisonOperator,
                isInclusive(rangeLeft),
                values,
                boundPosition(rangeLeft),
                isInclusive(rangeRight),
                values,
                boundPosition(rangeRight));
    }

    private boolean isRangeLowUnbounded(int rangeIndex)
    {
        return inclusive != null && values.isNull(2 * rangeIndex);
    }

    private boolean isRangeHighUnbounded(int rangeIndex)
    {
        return inclusive != null && values.isNull(2 * rangeIndex + 1);
    }

    @Override
    public Ranges getRanges()
    {
        return new Ranges()
        {
            @Override
            public int getRangeCount()
            {
                return SortedRangeSet.this.getRangeCount();
            }

            @Override
            public List<Range> getOrderedRanges()
            {
                return SortedRangeSet.this.getOrderedRanges();
            }

            @Override
            public Range getSpan()
            {
                return SortedRangeSet.this.getSpan();
            }
        };
    }

    @Override
    public ValuesProcessor getValuesProcessor()
    {
        return new ValuesProcessor()
        {
            @Override
            public <T> T transform(Function<Ranges, T> rangesFunction, Function<DiscreteValues, T> valuesFunction, Function<AllOrNone, T> allOrNoneFunction)
            {
                return rangesFunction.apply(getRanges());
            }

            @Override
            public void consume(Consumer<Ranges> rangesConsumer, Consumer<DiscreteValues> valuesConsumer, Consumer<AllOrNone> allOrNoneConsumer)
            {
                rangesConsumer.accept(getRanges());
            }
        };
    }

    @Override
    public ValueSet intersect(ValueSet other)
    {
        if (other instanceof FloatingPointValueSet floatingPoint) {
            return floatingPoint.intersect(this);
        }
        return intersect(checkCompatibility(other));
    }

    public SortedRangeSet intersect(SortedRangeSet other)
    {
        SortedRangeSet that = checkCompatibility(other);

        if (this.isNone()) {
            return this;
        }
        if (that.isNone()) {
            return that;
        }
        if (this == that || that.isAll()) {
            return this;
        }
        if (this.isAll()) {
            return that;
        }
        int thisRangeCount = this.getRangeCount();
        int thatRangeCount = that.getRangeCount();

        if (max(thisRangeCount, thatRangeCount) * 0.02 < min(thisRangeCount, thatRangeCount)) {
            if (discreteSetMarker == DISCRETE && that.discreteSetMarker == DISCRETE) {
                return linearDiscreteSetIntersect(that);
            }
            else {
                return linearSearchIntersect(that);
            }
        }
        else {
            // Binary search is better than linear search for sets with large size difference
            return binarySearchIntersect(that);
        }
    }

    // visible for testing
    SortedRangeSet linearDiscreteSetIntersect(SortedRangeSet that)
    {
        int thisRangeCount = this.getRangeCount();
        int thatRangeCount = that.getRangeCount();

        int expectedValues = min(thisRangeCount, thatRangeCount);
        BlockBuilder blockBuilder = type.createBlockBuilder(null, expectedValues);

        if (inclusive == null && that.inclusive == null && values instanceof ValueBlock leftBlock && that.values instanceof ValueBlock rightBlock) {
            if (isDirectLongComparisonValidType(type) || type instanceof DoubleType) {
                return linearDiscreteLongSetIntersect(type, type instanceof DoubleType, leftBlock, thisRangeCount, rightBlock, thatRangeCount, blockBuilder, expectedValues);
            }
        }

        int thisNextRangeIndex = 0;
        int thatNextRangeIndex = 0;

        int currentIntersectionStart = -1;

        while (thisNextRangeIndex < thisRangeCount && thatNextRangeIndex < thatRangeCount) {
            int compare = compareValues(
                    comparisonOperator,
                    values,
                    boundPosition(2 * thisNextRangeIndex),
                    that.values,
                    that.boundPosition(2 * thatNextRangeIndex));
            if (compare == 0) {
                if (currentIntersectionStart == -1) {
                    currentIntersectionStart = thisNextRangeIndex;
                }
                thisNextRangeIndex++;
                thatNextRangeIndex++;
            }
            else {
                if (currentIntersectionStart != -1) {
                    int size = thisNextRangeIndex - currentIntersectionStart;
                    copyDiscreteValues(this, currentIntersectionStart, blockBuilder, size);
                    currentIntersectionStart = -1;
                }
                if (compare < 0) {
                    thisNextRangeIndex++;
                }
                else {
                    thatNextRangeIndex++;
                }
            }
        }

        if (currentIntersectionStart != -1) {
            int size = thisNextRangeIndex - currentIntersectionStart;
            copyDiscreteValues(this, currentIntersectionStart, blockBuilder, size);
        }

        return buildDiscreteSet(type, blockBuilder, expectedValues);
    }

    private static SortedRangeSet linearDiscreteLongSetIntersect(
            Type type,
            boolean doubleType,
            ValueBlock leftBlock,
            int leftCount,
            ValueBlock rightBlock,
            int rightCount,
            BlockBuilder blockBuilder,
            int expectedValues)
    {
        int leftIndex = 0;
        int rightIndex = 0;
        int currentIntersectionStart = -1;

        while (leftIndex < leftCount && rightIndex < rightCount) {
            long leftValue = readSortableLongKey(type, doubleType, leftBlock, leftIndex);
            long rightValue = readSortableLongKey(type, doubleType, rightBlock, rightIndex);
            if (leftValue == rightValue) {
                if (currentIntersectionStart == -1) {
                    currentIntersectionStart = leftIndex;
                }
                leftIndex++;
                rightIndex++;
            }
            else {
                if (currentIntersectionStart != -1) {
                    appendValueBlockRange(leftBlock, currentIntersectionStart, blockBuilder, leftIndex - currentIntersectionStart);
                    currentIntersectionStart = -1;
                }
                if (leftValue < rightValue) {
                    leftIndex++;
                }
                else {
                    rightIndex++;
                }
            }
        }

        if (currentIntersectionStart != -1) {
            appendValueBlockRange(leftBlock, currentIntersectionStart, blockBuilder, leftIndex - currentIntersectionStart);
        }

        return buildDiscreteSet(type, blockBuilder, expectedValues);
    }

    private static long readSortableLongKey(Type type, boolean doubleType, ValueBlock block, int position)
    {
        if (!doubleType) {
            return type.getLong(block, position);
        }
        // Fold -0.0 into 0.0 and flip negative magnitudes so signed long order matches non-NaN double order.
        long bits = Double.doubleToRawLongBits(type.getDouble(block, position) + 0.0);
        return bits ^ ((bits >> 63) & Long.MAX_VALUE);
    }

    // visible for testing
    SortedRangeSet linearSearchIntersect(SortedRangeSet that)
    {
        int thisRangeCount = this.getRangeCount();
        int thatRangeCount = that.getRangeCount();

        DiscreteSetMarker thisMarker = this.discreteSetMarker;
        DiscreteSetMarker thatMarker = that.discreteSetMarker;
        boolean discrete = thisMarker == DISCRETE || thatMarker == DISCRETE;
        int expectedRanges = thisRangeCount + thatRangeCount;
        if (discrete) {
            expectedRanges = thisMarker == DISCRETE ? thisRangeCount : thatRangeCount;
            if (thatMarker == DISCRETE) {
                expectedRanges = min(expectedRanges, thatRangeCount);
            }
        }
        boolean[] inclusive = discrete ? null : new boolean[2 * expectedRanges];
        BlockBuilder blockBuilder = type.createBlockBuilder(null, discrete ? expectedRanges : 2 * expectedRanges);
        int resultRangeIndex = 0;

        int thisNextRangeIndex = 0;
        int thatNextRangeIndex = 0;

        while (thisNextRangeIndex < thisRangeCount && thatNextRangeIndex < thatRangeCount) {
            RangeView thisCurrent = this.getRangeView(thisNextRangeIndex);
            RangeView thatCurrent = that.getRangeView(thatNextRangeIndex);

            Optional<RangeView> intersect = thisCurrent.tryIntersect(thatCurrent);
            if (intersect.isPresent()) {
                RangeView range = intersect.get();
                if (discrete) {
                    blockBuilder.append(range.lowValueBlock.getUnderlyingValueBlock(), range.lowValueBlock.getUnderlyingValuePosition(range.lowValuePosition));
                }
                else {
                    writeRange(blockBuilder, inclusive, resultRangeIndex, range);
                }
                resultRangeIndex++;
            }
            int compare = thisCurrent.compareHighBound(thatCurrent);
            if (compare == 0) {
                thisNextRangeIndex++;
                thatNextRangeIndex++;
            }
            if (compare < 0) {
                thisNextRangeIndex++;
            }
            if (compare > 0) {
                thatNextRangeIndex++;
            }
        }

        if (discrete) {
            return buildDiscreteSet(type, blockBuilder, expectedRanges);
        }

        return buildCompactedResult(blockBuilder, inclusive, intersectIsDiscreteSet(that, resultRangeIndex > 0));
    }

    // visible for testing
    SortedRangeSet binarySearchIntersect(SortedRangeSet that)
    {
        SortedRangeSet testRangeSet;
        SortedRangeSet probeRangeSet;
        if (this.getRangeCount() > that.getRangeCount()) {
            testRangeSet = that;
            probeRangeSet = this;
        }
        else {
            testRangeSet = this;
            probeRangeSet = that;
        }
        if (probeRangeSet.discreteSetMarker == DISCRETE) {
            return binarySearchDiscreteIntersect(probeRangeSet, testRangeSet);
        }
        int testEnd = testRangeSet.getRangeCount();
        int probeEnd = probeRangeSet.getRangeCount();
        int resultIndex = 0;

        // postponed allocation
        boolean[] inclusive = null;
        BlockBuilder blockBuilder = null;

        for (int testIndex = 0; testIndex < testEnd; testIndex++) {
            RangeView current = testRangeSet.getRangeView(testIndex);
            int insertionStartIndex = 0;
            if (!current.isLowUnbounded()) {
                insertionStartIndex = findRangeInsertionPoint(probeRangeSet, 0, probeEnd, current.lowBound());
                if (insertionStartIndex < 0) {
                    insertionStartIndex = ~insertionStartIndex;
                }
            }
            int intersectionEndIndex = probeEnd;
            if (!current.isHighUnbounded()) {
                intersectionEndIndex = findRangeInsertionPoint(probeRangeSet, 0, probeEnd, current.highBound());
                if (intersectionEndIndex < 0) {
                    intersectionEndIndex = ~intersectionEndIndex;
                }
                else {
                    // The intersectionEndIndex is an exclusive index that needs to be increased when an overlapping RangeSet was found
                    intersectionEndIndex++;
                }
            }
            // test if testRange covers whole probeSet
            if (insertionStartIndex == 0 && intersectionEndIndex >= probeEnd) {
                RangeView startRange = probeRangeSet.getRangeView(0);
                RangeView endRange = probeRangeSet.getRangeView(probeEnd - 1);

                Optional<RangeView> startRangeIntersection = startRange.tryIntersect(current);
                Optional<RangeView> endRangeIntersection = endRange.tryIntersect(current);
                if (startRangeIntersection.isPresent() && endRangeIntersection.isPresent() &&
                        startRangeIntersection.get().compareTo(startRange) == 0 && endRangeIntersection.get().compareTo(endRange) == 0) {
                    return probeRangeSet;
                }
            }
            if (insertionStartIndex >= intersectionEndIndex) {
                continue;
            }
            int requiredPositions = 2 * (resultIndex + intersectionEndIndex - insertionStartIndex);
            if (blockBuilder == null) {
                blockBuilder = type.createBlockBuilder(null, requiredPositions);
                inclusive = new boolean[requiredPositions];
            }
            else if (requiredPositions > inclusive.length) {
                inclusive = Arrays.copyOf(inclusive, max(requiredPositions, inclusive.length * 2));
            }
            int probeIndex = insertionStartIndex;
            while (probeIndex < intersectionEndIndex) {
                RangeView probeRange = probeRangeSet.getRangeView(probeIndex);
                // intersection at edges as [1, 9], [12, 18] intersected with [7, 15], [17, 21] should end up as [7, 9], [12, 15], [17, 18]
                if (probeIndex == insertionStartIndex || probeIndex + 1 >= intersectionEndIndex) {
                    Optional<RangeView> intersect = probeRange.tryIntersect(current);
                    if (intersect.isPresent()) {
                        writeRange(blockBuilder, inclusive, resultIndex, intersect.get());
                        resultIndex++;
                    }
                    probeIndex++;
                }
                else {
                    int size = intersectionEndIndex - probeIndex - 1;
                    copyBlock(probeRangeSet, probeIndex * 2, blockBuilder, inclusive, resultIndex * 2, size);
                    probeIndex += size;
                    resultIndex += size;
                }
            }
        }

        if (blockBuilder == null) {
            return none(type);
        }

        return buildCompactedResult(blockBuilder, inclusive, intersectIsDiscreteSet(that, resultIndex > 0));
    }

    private SortedRangeSet buildCompactedResult(BlockBuilder blockBuilder, boolean[] inclusive, DiscreteSetMarker discreteSetMarker)
    {
        Block ranges = blockBuilder.build();
        int positionCount = ranges.getPositionCount();
        // Builders keep their reserved capacity, so copy a result that fills less than half of it.
        if (positionCount < inclusive.length / 2) {
            ranges = ranges.copyRegion(0, positionCount);
        }
        if (positionCount < inclusive.length) {
            inclusive = Arrays.copyOf(inclusive, positionCount);
        }

        return new SortedRangeSet(type, inclusive, ranges, discreteSetMarker);
    }

    private static SortedRangeSet binarySearchDiscreteIntersect(SortedRangeSet points, SortedRangeSet ranges)
    {
        BlockBuilder builder = null;
        boolean multipleChunks = false;
        int keptPrefix = 0;
        int from = 0;
        int pointCount = points.getRangeCount();
        for (int rangeIndex = 0; rangeIndex < ranges.getRangeCount(); rangeIndex++) {
            RangeView range = ranges.getRangeView(rangeIndex);
            int start = from;
            if (!range.isLowUnbounded()) {
                int index = findRangeInsertionPoint(points, from, pointCount, range.lowBound());
                if (index < 0) {
                    start = ~index;
                }
                else if (range.lowInclusive) {
                    start = index;
                }
                else {
                    start = index + 1;
                }
            }
            int end = pointCount;
            if (!range.isHighUnbounded()) {
                int index = findRangeInsertionPoint(points, start, pointCount, range.highBound());
                if (index < 0) {
                    end = ~index;
                }
                else if (range.highInclusive) {
                    end = index + 1;
                }
                else {
                    end = index;
                }
            }
            from = end;
            if (start == end) {
                continue;
            }
            if (builder == null && start == keptPrefix) {
                keptPrefix = end;
                continue;
            }
            if (builder == null) {
                builder = points.type.createBlockBuilder(null, keptPrefix + (end - start));
                if (keptPrefix > 0) {
                    copyDiscreteValues(points, 0, builder, keptPrefix);
                    multipleChunks = true;
                }
            }
            else {
                multipleChunks = true;
            }
            copyDiscreteValues(points, start, builder, end - start);
        }
        if (builder == null) {
            if (keptPrefix == 0) {
                return none(points.type);
            }
            if (keptPrefix == pointCount) {
                return points;
            }
            builder = points.type.createBlockBuilder(null, keptPrefix);
            copyDiscreteValues(points, 0, builder, keptPrefix);
            return new SortedRangeSet(points.type, builder.build());
        }
        Block values = builder.build();
        // When multiple chunks grow the builder past the initial chunk size, drop excess backing capacity.
        if (multipleChunks && values.getRetainedSizeInBytes() > 2 * values.getSizeInBytes() + 1024) {
            values = values.copyRegion(0, values.getPositionCount());
        }
        return new SortedRangeSet(points.type, values);
    }

    private DiscreteSetMarker intersectIsDiscreteSet(SortedRangeSet that, boolean nonEmpty)
    {
        // intersected set will be discrete if either input set is discrete
        if (nonEmpty && (discreteSetMarker == DISCRETE || that.discreteSetMarker == DISCRETE)) {
            return DISCRETE;
        }

        // otherwise we need to check if each range is single value
        return UNKNOWN;
    }

    private static void copyBlock(SortedRangeSet source, int sourceOffset, BlockBuilder destination, boolean[] destinationInclusive, int destinationOffset, int size)
    {
        if (size == 0) {
            return;
        }

        Block block = source.values;
        switch (block) {
            case ValueBlock valueBlock -> copyValueBlock(source, valueBlock, sourceOffset, destination, destinationInclusive, destinationOffset, size);
            case DictionaryBlock dictionaryBlock -> copyDictionaryBlock(source, dictionaryBlock, sourceOffset, destination, destinationInclusive, destinationOffset, size);
            case RunLengthEncodedBlock rleBlock -> copyRleBlock(source, rleBlock, sourceOffset, destination, destinationInclusive, destinationOffset, size);
        }
    }

    private static void copyValueBlock(SortedRangeSet source, ValueBlock sourceBlock, int sourceOffset, BlockBuilder destination, boolean[] destinationInclusive, int destinationOffset, int size)
    {
        System.arraycopy(source.inclusive, sourceOffset, destinationInclusive, destinationOffset, size * 2);
        destination.appendRange(sourceBlock, sourceOffset, size * 2);
    }

    private static void copyDictionaryBlock(SortedRangeSet source, DictionaryBlock sourceBlock, int sourceOffset, BlockBuilder destination, boolean[] destinationInclusive, int destinationOffset, int size)
    {
        int[] positions = new int[size * 2];
        for (int position = 0; position < size * 2; position++) {
            positions[position] = sourceBlock.getUnderlyingValuePosition(position + sourceOffset);
        }
        System.arraycopy(source.inclusive, sourceOffset, destinationInclusive, destinationOffset, positions.length);
        destination.appendPositions(sourceBlock.getUnderlyingValueBlock(), positions, 0, positions.length);
    }

    private static void copyRleBlock(SortedRangeSet source, RunLengthEncodedBlock sourceBlock, int sourceOffset, BlockBuilder destination, boolean[] destinationInclusive, int destinationOffset, int size)
    {
        System.arraycopy(source.inclusive, sourceOffset, destinationInclusive, destinationOffset, size * 2);
        destination.appendRepeated(sourceBlock.getValue(), 0, size * 2);
    }

    @Override
    public boolean overlaps(ValueSet other)
    {
        if (other instanceof FloatingPointValueSet floatingPoint) {
            return floatingPoint.overlaps(this);
        }
        if (typeHasNaN(type)) {
            // An unbounded end and an inclusive infinity denote the same ordered values
            return FloatingPointValueSet.fromRanges(this).overlaps(other);
        }
        return overlaps(checkCompatibility(other));
    }

    /// Compares the ranges of both sets without interpreting NaN membership.
    boolean overlaps(SortedRangeSet other)
    {
        SortedRangeSet that = checkCompatibility(other);

        if (this.isNone() || that.isNone()) {
            return false;
        }

        int thisRangeCount = this.getRangeCount();
        int thatRangeCount = that.getRangeCount();

        if (max(thisRangeCount, thatRangeCount) * 0.005 < min(thisRangeCount, thatRangeCount)) {
            return linearSearchOverlaps(that);
        }
        // Binary search is better than linear search for sets with large size difference
        return binarySearchOverlaps(that);
    }

    // visible for testing
    boolean binarySearchOverlaps(SortedRangeSet that)
    {
        SortedRangeSet testRangeSet;
        SortedRangeSet probeRangeSet;
        if (that.getRangeCount() < this.getRangeCount()) {
            testRangeSet = that;
            probeRangeSet = this;
        }
        else {
            testRangeSet = this;
            probeRangeSet = that;
        }
        int testIndex = 0;
        int probeIndex = 0;
        int probeEnd = probeRangeSet.getRangeCount();
        int testEnd = testRangeSet.getRangeCount();

        // skip ahead in testRangeSet to find index that either overlaps or is after the range of first element of probeRangeSet
        if (testEnd > 1) {
            testIndex = findRangeInsertionPoint(testRangeSet, testIndex, testEnd, probeRangeSet.getRangeView(0));
            if (testIndex >= 0) {
                return true;
            }
            testIndex = ~testIndex;
        }
        while (testIndex < testEnd) {
            RangeView range = testRangeSet.getRangeView(testIndex);
            int insertionIndex = findRangeInsertionPoint(probeRangeSet, probeIndex, probeEnd, range);
            // found overlapping range index
            if (insertionIndex >= 0) {
                return true;
            }
            probeIndex = ~insertionIndex;
            // all testRangeSet ranges are larger than probeRangeSet
            if (probeIndex >= probeEnd) {
                return false;
            }
            testIndex++;
        }
        return false;
    }

    // visible for testing
    boolean linearSearchOverlaps(SortedRangeSet that)
    {
        int thisRangeCount = this.getRangeCount();
        int thatRangeCount = that.getRangeCount();

        int thisNextRangeIndex = 0;
        int thatNextRangeIndex = 0;
        // skip thisRangeSet values to match first from thatRangeSet
        if (thisRangeCount > 512) {
            thisNextRangeIndex = findRangeInsertionPoint(this, 0, thisRangeCount, that.getRangeView(0));
            if (thisNextRangeIndex >= 0) {
                return true; // overlaps
            }
            thisNextRangeIndex = ~thisNextRangeIndex;
        }
        // skip thatRangeSet values to match first from thisRangeSet
        if (thatRangeCount > 512) {
            thatNextRangeIndex = findRangeInsertionPoint(that, 0, thatRangeCount, this.getRangeView(thisNextRangeIndex));
            if (thatNextRangeIndex >= 0) {
                return true; // overlaps
            }
            thatNextRangeIndex = ~thatNextRangeIndex;
        }
        while (thisNextRangeIndex < thisRangeCount && thatNextRangeIndex < thatRangeCount) {
            RangeView thisCurrent = this.getRangeView(thisNextRangeIndex);
            RangeView thatCurrent = that.getRangeView(thatNextRangeIndex);
            if (thisCurrent.isFullyBefore(thatCurrent)) {
                thisNextRangeIndex++;
            }
            else if (thatCurrent.isFullyBefore(thisCurrent)) {
                thatNextRangeIndex++;
            }
            else {
                return true; // overlaps
            }
        }

        return false;
    }

    /**
     * @param sortedRangeSet the SortedRangeSet to be searched
     * @param fromIndex the index of the first range in sortedRangeSet (inclusive) to be searched
     * @param toIndex the index of the last range in sortedRangeSet (exclusive) to be searched
     * @param range the range to be searched for
     * @return index of the overlapping range, if it is contained in the SortedRangeSet otherwise, (-(insertion point) - 1).
     *         The insertion point is defined as the point at which the range would be inserted into the SortedRangeSet
     */
    private static int findRangeInsertionPoint(SortedRangeSet sortedRangeSet, int fromIndex, int toIndex, RangeView range)
    {
        int low = fromIndex;
        int high = toIndex - 1;
        while (low <= high) {
            int mid = (low + high) >>> 1;
            RangeView current = sortedRangeSet.getRangeView(mid);
            if (current.isFullyBefore(range)) {
                low = mid + 1;
            }
            else if (range.isFullyBefore(current)) {
                high = mid - 1;
            }
            else {
                return mid; // overlaps
            }
        }
        return -(low + 1);
    }

    @Override
    public ValueSet union(Collection<ValueSet> valueSets)
    {
        // A union of proper subsets can cover every ordered value. Join them with explicit NaN
        // membership, so the result does not become the all-values set, which includes NaN.
        if (typeHasNaN(type) || valueSets.stream().anyMatch(FloatingPointValueSet.class::isInstance)) {
            return FloatingPointValueSet.fromRanges(this).union(valueSets);
        }
        return unionRanges(valueSets.stream().map(this::checkCompatibility).toList());
    }

    SortedRangeSet unionRanges(Collection<SortedRangeSet> valueSets)
    {
        if (this.isAll()) {
            return this;
        }

        List<SortedRangeSet> toUnion = new ArrayList<>(1 + valueSets.size());
        if (!this.isNone()) {
            toUnion.add(this);
        }
        for (ValueSet valueSet : valueSets) {
            SortedRangeSet other = checkCompatibility(valueSet);
            if (other.isAll()) {
                return other;
            }
            if (other.isNone()) {
                continue;
            }
            toUnion.add(other);
        }

        if (toUnion.isEmpty()) {
            return this;
        }
        if (toUnion.size() == 1) {
            return toUnion.get(0);
        }
        List<SortedRangeSet> discreteSets = new ArrayList<>(toUnion.size());
        List<SortedRangeSet> otherSets = new ArrayList<>(toUnion.size());
        for (SortedRangeSet rangeSet : toUnion) {
            if (rangeSet.discreteSetMarker == DISCRETE) {
                discreteSets.add(rangeSet);
            }
            else {
                otherSets.add(rangeSet);
            }
        }
        if (otherSets.isEmpty()) {
            return kWayDiscreteSetUnion(discreteSets);
        }
        if (discreteSets.size() > 1) {
            otherSets.add(kWayDiscreteSetUnion(discreteSets));
            toUnion = otherSets;
        }

        // Logically this organizes all value sets (this and valueSets) into a binary tree and merges them pairwise, bottom-up.
        // TODO merge non-discrete sets in one pass like kWayDiscreteSetUnion
        while (toUnion.size() > 1) {
            List<SortedRangeSet> unioned = new ArrayList<>((toUnion.size() + 1) / 2);
            for (int i = 0; i < toUnion.size() - 1; i += 2) {
                unioned.add(toUnion.get(i).union(toUnion.get(i + 1)));
            }
            if (toUnion.size() % 2 != 0) {
                unioned.add(toUnion.getLast());
            }
            toUnion = unioned;
        }

        return toUnion.get(0);
    }

    @Override
    public ValueSet union(ValueSet other)
    {
        if (other instanceof FloatingPointValueSet floatingPoint) {
            return floatingPoint.union(this);
        }
        if (typeHasNaN(type)) {
            // See union(Collection)
            return FloatingPointValueSet.fromRanges(this).union(other);
        }
        return union(checkCompatibility(other));
    }

    @Override
    public ValueSet subtract(ValueSet other)
    {
        if (typeHasNaN(type) || other instanceof FloatingPointValueSet) {
            // NaN membership is subtracted separately from the ordered values
            return FloatingPointValueSet.fromRanges(this).subtract(other);
        }
        return subtractRanges(checkCompatibility(other));
    }

    /// Subtracts the ranges of `other` from this set without interpreting NaN membership.
    SortedRangeSet subtractRanges(SortedRangeSet other)
    {
        SortedRangeSet that = checkCompatibility(other);

        if (this.isNone() || that.isNone()) {
            return this;
        }
        if (this == that || that.isAll()) {
            return none(type);
        }
        if (this.isAll()) {
            return that.complement();
        }

        int thisRangeCount = this.getRangeCount();
        int thatRangeCount = that.getRangeCount();

        if (this.getRangeView(thisRangeCount - 1).isFullyBefore(that.getRangeView(0))
                || that.getRangeView(thatRangeCount - 1).isFullyBefore(this.getRangeView(0))) {
            return this;
        }

        if (discreteSetMarker == DISCRETE) {
            if (that.discreteSetMarker == DISCRETE) {
                // Binary search is better than linear search for sets with large size difference
                if (max(thisRangeCount, thatRangeCount) * 0.02 < min(thisRangeCount, thatRangeCount)) {
                    return linearDiscreteSetSubtract(that);
                }
                return binarySearchDiscreteSetSubtract(that);
            }
            return intersect(that.complement());
        }

        return rangeSetSubtract(that);
    }

    // visible for testing
    SortedRangeSet linearDiscreteSetSubtract(SortedRangeSet that)
    {
        int thisRangeCount = this.getRangeCount();
        int thatRangeCount = that.getRangeCount();

        if (inclusive == null && that.inclusive == null && values instanceof ValueBlock leftBlock && that.values instanceof ValueBlock rightBlock) {
            if (isDirectLongComparisonValidType(type) || type instanceof DoubleType) {
                return linearDiscreteLongSetSubtract(this, type instanceof DoubleType, leftBlock, thisRangeCount, rightBlock, thatRangeCount);
            }
        }

        int thisIndex = 0;
        int thatIndex = 0;
        int runStart = 0;
        BlockBuilder blockBuilder = null;

        while (thisIndex < thisRangeCount && thatIndex < thatRangeCount) {
            int compare = compareValues(
                    comparisonOperator,
                    values,
                    boundPosition(2 * thisIndex),
                    that.values,
                    that.boundPosition(2 * thatIndex));
            if (compare == 0) {
                if (blockBuilder == null) {
                    blockBuilder = type.createBlockBuilder(null, thisRangeCount);
                }
                copyDiscreteValues(this, runStart, blockBuilder, thisIndex - runStart);
                thisIndex++;
                thatIndex++;
                runStart = thisIndex;
            }
            else if (compare < 0) {
                thisIndex++;
            }
            else {
                thatIndex++;
            }
        }

        return finishDiscreteSubtract(this, blockBuilder, runStart, thisRangeCount);
    }

    private static SortedRangeSet linearDiscreteLongSetSubtract(
            SortedRangeSet original,
            boolean doubleType,
            ValueBlock leftBlock,
            int leftCount,
            ValueBlock rightBlock,
            int rightCount)
    {
        Type type = original.type;
        int leftIndex = 0;
        int rightIndex = 0;
        int runStart = 0;
        BlockBuilder blockBuilder = null;

        while (leftIndex < leftCount && rightIndex < rightCount) {
            long leftValue = readSortableLongKey(type, doubleType, leftBlock, leftIndex);
            long rightValue = readSortableLongKey(type, doubleType, rightBlock, rightIndex);
            if (leftValue == rightValue) {
                if (blockBuilder == null) {
                    blockBuilder = type.createBlockBuilder(null, leftCount);
                }
                appendValueBlockRange(leftBlock, runStart, blockBuilder, leftIndex - runStart);
                leftIndex++;
                rightIndex++;
                runStart = leftIndex;
            }
            else if (leftValue < rightValue) {
                leftIndex++;
            }
            else {
                rightIndex++;
            }
        }

        return finishDiscreteSubtract(original, blockBuilder, runStart, leftCount);
    }

    // visible for testing
    SortedRangeSet binarySearchDiscreteSetSubtract(SortedRangeSet that)
    {
        int thisRangeCount = this.getRangeCount();
        int thatRangeCount = that.getRangeCount();
        boolean probeThat = thisRangeCount < thatRangeCount;
        SortedRangeSet testRangeSet = probeThat ? this : that;
        SortedRangeSet probeRangeSet = probeThat ? that : this;
        int testCount = testRangeSet.getRangeCount();
        int probeCount = probeRangeSet.getRangeCount();

        int from = 0;
        int runStart = 0;
        BlockBuilder blockBuilder = null;

        for (int testIndex = 0; testIndex < testCount; testIndex++) {
            int testPosition = testRangeSet.boundPosition(2 * testIndex);
            int low = from;
            int high = probeCount - 1;
            int found = -1;
            while (low <= high) {
                int mid = (low + high) >>> 1;
                int compare = compareValues(
                        comparisonOperator,
                        probeRangeSet.values,
                        probeRangeSet.boundPosition(2 * mid),
                        testRangeSet.values,
                        testPosition);
                if (compare < 0) {
                    low = mid + 1;
                }
                else if (compare > 0) {
                    high = mid - 1;
                }
                else {
                    found = mid;
                    break;
                }
            }
            if (found >= 0) {
                int excludedThisIndex = probeThat ? testIndex : found;
                if (blockBuilder == null) {
                    blockBuilder = type.createBlockBuilder(null, thisRangeCount);
                }
                copyDiscreteValues(this, runStart, blockBuilder, excludedThisIndex - runStart);
                runStart = excludedThisIndex + 1;
                from = found + 1;
            }
            else {
                from = low;
            }
            if (from >= probeCount) {
                break;
            }
        }

        return finishDiscreteSubtract(this, blockBuilder, runStart, thisRangeCount);
    }

    private static SortedRangeSet finishDiscreteSubtract(SortedRangeSet source, BlockBuilder blockBuilder, int runStart, int sourceCount)
    {
        if (blockBuilder == null) {
            return source;
        }
        copyDiscreteValues(source, runStart, blockBuilder, sourceCount - runStart);
        if (blockBuilder.getPositionCount() == 0) {
            return none(source.type);
        }
        return buildDiscreteSet(source.type, blockBuilder, sourceCount);
    }

    // Requires this to use pair storage (inclusive != null); copyBlock does not support compact discrete sets.
    // visible for testing
    SortedRangeSet rangeSetSubtract(SortedRangeSet that)
    {
        checkState(inclusive != null, "rangeSetSubtract requires pair storage");
        int thisRangeCount = this.getRangeCount();
        int thatRangeCount = that.getRangeCount();
        // Gallop past runs of non-overlapping ranges when one side is much larger than the other
        boolean gallopThis = thisRangeCount > 64 && thatRangeCount < thisRangeCount * 0.02;
        boolean gallopThat = thatRangeCount > 64 && thisRangeCount < thatRangeCount * 0.02;

        boolean[] resultInclusive = null;
        BlockBuilder blockBuilder = null;
        int resultRangeIndex = 0;
        int uncopiedThisStart = 0;

        int thisIndex = 0;
        int thatIndex = 0;
        while (thisIndex < thisRangeCount && thatIndex < thatRangeCount) {
            RangeView thisCurrent = this.getRangeView(thisIndex);
            RangeView thatCurrent = that.getRangeView(thatIndex);
            if (thatCurrent.isFullyBefore(thisCurrent)) {
                thatIndex = gallopThat ? findFirstNotBefore(that, thatIndex + 1, thatRangeCount, thisCurrent) : thatIndex + 1;
                continue;
            }
            if (thisCurrent.isFullyBefore(thatCurrent)) {
                thisIndex = gallopThis ? findFirstNotBefore(this, thisIndex + 1, thisRangeCount, thatCurrent) : thisIndex + 1;
                continue;
            }

            if (blockBuilder == null) {
                // Each overlapping range in that can split at most one range in this, so thisRangeCount + overlappingThatCount bounds the output
                int overlappingThatCount = gallopThat
                        ? findFirstAfter(that, thatIndex, thatRangeCount, this.getRangeView(thisRangeCount - 1)) - thatIndex
                        : thatRangeCount - thatIndex;
                int maxResultRanges = addExact(thisRangeCount, overlappingThatCount);
                resultInclusive = new boolean[addExact(maxResultRanges, maxResultRanges)];
                blockBuilder = type.createBlockBuilder(null, resultInclusive.length);
            }

            int untouchedCount = thisIndex - uncopiedThisStart;
            if (untouchedCount > 0) {
                copyBlock(this, uncopiedThisStart * 2, blockBuilder, resultInclusive, resultRangeIndex * 2, untouchedCount);
                resultRangeIndex += untouchedCount;
            }

            RangeView current = thisCurrent;
            while (true) {
                if (current.compareLowBound(thatCurrent) < 0) {
                    writeRangeBounds(
                            blockBuilder,
                            resultInclusive,
                            resultRangeIndex,
                            current.lowInclusive,
                            current.lowValueBlock,
                            current.lowValuePosition,
                            !thatCurrent.lowInclusive,
                            thatCurrent.lowValueBlock,
                            thatCurrent.lowValuePosition);
                    resultRangeIndex++;
                }

                int highCompare = current.compareHighBound(thatCurrent);
                if (highCompare > 0) {
                    current = new RangeView(
                            type,
                            comparisonOperator,
                            rangeComparisonOperator,
                            !thatCurrent.highInclusive,
                            thatCurrent.highValueBlock,
                            thatCurrent.highValuePosition,
                            current.highInclusive,
                            current.highValueBlock,
                            current.highValuePosition);
                    thatIndex++;
                    if (thatIndex >= thatRangeCount) {
                        break;
                    }
                    thatCurrent = that.getRangeView(thatIndex);
                    if (current.isFullyBefore(thatCurrent)) {
                        break;
                    }
                }
                else {
                    if (highCompare == 0) {
                        thatIndex++;
                    }
                    current = null;
                    break;
                }
            }
            if (current != null) {
                writeRange(blockBuilder, resultInclusive, resultRangeIndex, current);
                resultRangeIndex++;
            }

            thisIndex++;
            uncopiedThisStart = thisIndex;
        }

        if (blockBuilder == null) {
            return this;
        }

        int remaining = thisRangeCount - uncopiedThisStart;
        if (remaining > 0) {
            copyBlock(this, uncopiedThisStart * 2, blockBuilder, resultInclusive, resultRangeIndex * 2, remaining);
            resultRangeIndex += remaining;
        }

        if (resultRangeIndex == 0) {
            return none(type);
        }

        return buildCompactedResult(blockBuilder, resultInclusive, UNKNOWN);
    }

    private static int findFirstAfter(SortedRangeSet sortedRangeSet, int fromIndex, int toIndex, RangeView target)
    {
        if (target.isHighUnbounded() || !target.isFullyBefore(sortedRangeSet.getRangeView(toIndex - 1))) {
            return toIndex;
        }
        int low = fromIndex;
        int high = toIndex - 1;
        while (low < high) {
            int mid = (low + high) >>> 1;
            if (target.isFullyBefore(sortedRangeSet.getRangeView(mid))) {
                high = mid;
            }
            else {
                low = mid + 1;
            }
        }
        return low;
    }

    private static void writeRangeBounds(
            BlockBuilder blockBuilder,
            boolean[] inclusive,
            int rangeIndex,
            boolean lowInclusive,
            Block lowValueBlock,
            int lowValuePosition,
            boolean highInclusive,
            Block highValueBlock,
            int highValuePosition)
    {
        inclusive[2 * rangeIndex] = lowInclusive;
        inclusive[2 * rangeIndex + 1] = highInclusive;
        blockBuilder.append(lowValueBlock.getUnderlyingValueBlock(), lowValueBlock.getUnderlyingValuePosition(lowValuePosition));
        blockBuilder.append(highValueBlock.getUnderlyingValueBlock(), highValueBlock.getUnderlyingValuePosition(highValuePosition));
    }

    /// Intersects one or more non-empty, non-all range sets of the same type without interpreting NaN membership.
    static SortedRangeSet intersectRanges(List<SortedRangeSet> rangeSets)
    {
        checkArgument(!rangeSets.isEmpty(), "rangeSets is empty");
        if (rangeSets.size() == 1) {
            return rangeSets.getFirst();
        }
        if (rangeSets.size() == 2) {
            return rangeSets.get(0).intersect(rangeSets.get(1));
        }

        SortedRangeSet first = rangeSets.getFirst();
        Type type = first.type;

        // Fold single-range bounds into one span, collect single-point exclusions (`x <> v`)
        // to subtract in one pass, and batch the remaining multi-range sets.
        RangeView singleRangeBound = null;
        SortedRangeSet singleRangeSource = null;
        BlockBuilder excludedPointsBuilder = null;
        List<SortedRangeSet> otherSets = null;

        for (int i = 0; i < rangeSets.size(); i++) {
            SortedRangeSet rangeSet = first.checkCompatibility(rangeSets.get(i));
            int rangeCount = rangeSet.getRangeCount();
            if (rangeCount == 1) {
                RangeView range = rangeSet.getRangeView(0);
                if (singleRangeBound == null) {
                    singleRangeBound = range;
                    singleRangeSource = rangeSet;
                }
                else if (!range.contains(singleRangeBound)) {
                    if (singleRangeBound.contains(range)) {
                        singleRangeBound = range;
                        singleRangeSource = rangeSet;
                    }
                    else {
                        Optional<RangeView> intersected = singleRangeBound.tryIntersect(range);
                        if (intersected.isEmpty()) {
                            return none(type);
                        }
                        singleRangeBound = intersected.get();
                        singleRangeSource = null;
                    }
                }
                continue;
            }
            if (rangeSet.isSinglePointGap()) {
                if (!rangeSet.values.isNull(0) || !rangeSet.values.isNull(3)) {
                    RangeView span = new RangeView(
                            type,
                            first.comparisonOperator,
                            first.rangeComparisonOperator,
                            rangeSet.inclusive[0],
                            rangeSet.values,
                            0,
                            rangeSet.inclusive[3],
                            rangeSet.values,
                            3);
                    if (singleRangeBound == null) {
                        singleRangeBound = span;
                        singleRangeSource = null;
                    }
                    else if (!span.contains(singleRangeBound)) {
                        Optional<RangeView> intersected = singleRangeBound.tryIntersect(span);
                        if (intersected.isEmpty()) {
                            return none(type);
                        }
                        singleRangeBound = intersected.get();
                        singleRangeSource = null;
                    }
                }
                if (excludedPointsBuilder == null) {
                    excludedPointsBuilder = type.createBlockBuilder(null, rangeSets.size() - i);
                }
                excludedPointsBuilder.append(rangeSet.values.getUnderlyingValueBlock(), rangeSet.values.getUnderlyingValuePosition(1));
                continue;
            }
            if (otherSets == null) {
                otherSets = new ArrayList<>();
            }
            otherSets.add(rangeSet);
        }

        SortedRangeSet result = null;
        if (singleRangeBound != null) {
            if (singleRangeSource != null) {
                result = singleRangeSource;
            }
            else {
                boolean[] boundInclusive = new boolean[2];
                BlockBuilder boundBuilder = type.createBlockBuilder(null, 2);
                writeRange(boundBuilder, boundInclusive, 0, singleRangeBound);
                result = new SortedRangeSet(type, boundInclusive, boundBuilder.build(), UNKNOWN);
            }
        }

        if (otherSets != null) {
            result = intersectMultiRangeSets(otherSets, result);
            if (result.isNone()) {
                return result;
            }
        }

        if (excludedPointsBuilder != null) {
            SortedRangeSet excludedPoints = copyOfUnorderedValues(type, excludedPointsBuilder.build());
            if (result == null) {
                return excludedPoints.complement();
            }
            return result.subtractRanges(excludedPoints);
        }

        return requireNonNull(result, "result is null");
    }

    // Matches a two-range set with an open hole at a single value, e.g. (-inf, v) U (v, +inf) or [a, v) U (v, b]
    private boolean isSinglePointGap()
    {
        return inclusive != null
                && inclusive.length == 4
                && !inclusive[1]
                && !inclusive[2]
                && compareValues(comparisonOperator, values, 1, values, 2) == 0;
    }

    private static SortedRangeSet intersectMultiRangeSets(List<SortedRangeSet> rangeSets, SortedRangeSet singleRangeBound)
    {
        int smallestDiscreteIndex = -1;
        int smallestDiscreteCount = Integer.MAX_VALUE;
        for (int i = 0; i < rangeSets.size(); i++) {
            SortedRangeSet set = rangeSets.get(i);
            if (set.discreteSetMarker == DISCRETE && set.getRangeCount() < smallestDiscreteCount) {
                smallestDiscreteIndex = i;
                smallestDiscreteCount = set.getRangeCount();
            }
        }

        if (smallestDiscreteIndex >= 0) {
            SortedRangeSet result = rangeSets.get(smallestDiscreteIndex);
            if (singleRangeBound != null) {
                result = result.intersect(singleRangeBound);
                if (result.isNone()) {
                    return result;
                }
            }
            List<SortedRangeSet> nonDiscreteSets = null;
            long totalNonDiscreteRanges = 0;
            for (int i = 0; i < rangeSets.size(); i++) {
                if (i == smallestDiscreteIndex) {
                    continue;
                }
                SortedRangeSet set = rangeSets.get(i);
                if (set.discreteSetMarker == DISCRETE) {
                    result = result.intersect(set);
                    if (result.isNone()) {
                        return result;
                    }
                }
                else {
                    if (nonDiscreteSets == null) {
                        nonDiscreteSets = new ArrayList<>();
                    }
                    nonDiscreteSets.add(set);
                    totalNonDiscreteRanges += set.getRangeCount();
                }
            }
            if (nonDiscreteSets != null) {
                // When a large discrete set is combined with several small non-discrete sets (e.g. NOT BETWEENs),
                // reduce the non-discrete sets first so the discrete set is only intersected once.
                if (nonDiscreteSets.size() > 1 && result.getRangeCount() > totalNonDiscreteRanges) {
                    SortedRangeSet reduced = intersectBalancedTree(nonDiscreteSets);
                    if (reduced.isNone()) {
                        return reduced;
                    }
                    return result.intersect(reduced);
                }
                for (SortedRangeSet set : nonDiscreteSets) {
                    result = result.intersect(set);
                    if (result.isNone()) {
                        return result;
                    }
                }
            }
            return result;
        }

        SortedRangeSet result = intersectBalancedTree(rangeSets);
        return singleRangeBound == null || result.isNone() ? result : result.intersect(singleRangeBound);
    }

    private static SortedRangeSet intersectBalancedTree(List<SortedRangeSet> rangeSets)
    {
        // Intersect non-discrete sets pairwise bottom-up in a balanced binary tree to avoid O(N^2) growth
        List<SortedRangeSet> toIntersect = rangeSets;
        while (toIntersect.size() > 1) {
            List<SortedRangeSet> intersected = new ArrayList<>((toIntersect.size() + 1) / 2);
            for (int i = 0; i < toIntersect.size() - 1; i += 2) {
                SortedRangeSet merged = toIntersect.get(i).intersect(toIntersect.get(i + 1));
                if (merged.isNone()) {
                    return merged;
                }
                intersected.add(merged);
            }
            if (toIntersect.size() % 2 != 0) {
                intersected.add(toIntersect.getLast());
            }
            toIntersect = intersected;
        }
        return toIntersect.getFirst();
    }

    public SortedRangeSet union(SortedRangeSet other)
    {
        SortedRangeSet that = checkCompatibility(other);

        if (this.isAll()) {
            return this;
        }
        if (that.isAll()) {
            return that;
        }
        if (this.isNone()) {
            return that;
        }
        if (that.isNone()) {
            return this;
        }
        if (this == that) {
            return this;
        }

        if (discreteSetMarker == DISCRETE && that.discreteSetMarker == DISCRETE) {
            return linearDiscreteSetUnion(that);
        }

        int thisRangeCount = this.getRangeCount();
        int thatRangeCount = that.getRangeCount();

        boolean[] inclusive = new boolean[2 * (thisRangeCount + thatRangeCount)];
        BlockBuilder blockBuilder = type.createBlockBuilder(null, 2 * (thisRangeCount + thatRangeCount));
        int resultRangeIndex = 0;

        int thisNextRangeIndex = 0;
        int thatNextRangeIndex = 0;
        RangeView current = null;
        while (thisNextRangeIndex < thisRangeCount || thatNextRangeIndex < thatRangeCount) {
            RangeView next;
            if (thisNextRangeIndex == thisRangeCount) {
                // this exhausted
                next = that.getRangeView(thatNextRangeIndex);
                thatNextRangeIndex++;
            }
            else if (thatNextRangeIndex == thatRangeCount) {
                // that exhausted
                next = this.getRangeView(thisNextRangeIndex);
                thisNextRangeIndex++;
            }
            else {
                // both are not exhausted yet
                RangeView thisNext = this.getRangeView(thisNextRangeIndex);
                RangeView thatNext = that.getRangeView(thatNextRangeIndex);
                if (thisNext.compareTo(thatNext) <= 0) {
                    next = thisNext;
                    thisNextRangeIndex++;
                }
                else {
                    next = thatNext;
                    thatNextRangeIndex++;
                }
            }

            if (current != null) {
                Optional<RangeView> merged = current.tryMergeWithNext(next);
                if (merged.isPresent()) {
                    current = merged.get();
                }
                else {
                    writeRange(blockBuilder, inclusive, resultRangeIndex, current);
                    resultRangeIndex++;
                    current = next;
                }
            }
            else {
                current = next;
            }
        }
        if (current != null) {
            writeRange(blockBuilder, inclusive, resultRangeIndex, current);
            resultRangeIndex++;
        }

        return buildCompactedResult(blockBuilder, inclusive, unionIsDiscreteSet(that, resultRangeIndex > 0));
    }

    // visible for testing
    SortedRangeSet linearDiscreteSetUnion(SortedRangeSet that)
    {
        return linearDiscreteSetUnion(this, that);
    }

    private SortedRangeSet linearDiscreteSetUnion(SortedRangeSet leftRangeSet, SortedRangeSet rightRangeSet)
    {
        int leftRangeCount = leftRangeSet.getRangeCount();
        int rightRangeCount = rightRangeSet.getRangeCount();

        int expectedValues = addExact(leftRangeCount, rightRangeCount);
        BlockBuilder blockBuilder = type.createBlockBuilder(null, expectedValues);

        if (leftRangeSet.inclusive == null && rightRangeSet.inclusive == null
                && leftRangeSet.values instanceof ValueBlock leftBlock
                && rightRangeSet.values instanceof ValueBlock rightBlock) {
            if (isDirectLongComparisonValidType(type) || type instanceof DoubleType) {
                return linearDiscreteLongSetUnion(type, type instanceof DoubleType, leftBlock, leftRangeCount, rightBlock, rightRangeCount, blockBuilder, expectedValues);
            }
        }

        int leftNextRangeIndex = 0;
        int rightNextRangeIndex = 0;

        int currentUnionStart = 0;

        // The right side advances only on a value the left side also has, so every left value from
        // currentUnionStart up to leftNextRangeIndex can be copied in one run; when the right value
        // is smaller, that run is flushed and the sides swap.
        while (leftNextRangeIndex < leftRangeCount && rightNextRangeIndex < rightRangeCount) {
            int compare = compareValues(
                    comparisonOperator,
                    leftRangeSet.values,
                    leftRangeSet.boundPosition(2 * leftNextRangeIndex),
                    rightRangeSet.values,
                    rightRangeSet.boundPosition(2 * rightNextRangeIndex));

            if (compare == 0) {
                leftNextRangeIndex++;
                rightNextRangeIndex++;
            }
            else if (compare < 0) {
                leftNextRangeIndex++;
            }
            else {
                int size = leftNextRangeIndex - currentUnionStart;
                copyDiscreteValues(leftRangeSet, currentUnionStart, blockBuilder, size);
                currentUnionStart = rightNextRangeIndex;

                // Swap leftRangeSet and rightRangeSet to continue consuming the lower value
                SortedRangeSet tempSortedSet = leftRangeSet;
                leftRangeSet = rightRangeSet;
                rightRangeSet = tempSortedSet;

                int tempNextIndex = leftNextRangeIndex;
                leftNextRangeIndex = rightNextRangeIndex;
                rightNextRangeIndex = tempNextIndex;

                int tempRangeCount = leftRangeCount;
                leftRangeCount = rightRangeCount;
                rightRangeCount = tempRangeCount;
            }
        }

        if (currentUnionStart < leftRangeCount) {
            int size = leftRangeCount - currentUnionStart;
            copyDiscreteValues(leftRangeSet, currentUnionStart, blockBuilder, size);
        }

        if (rightNextRangeIndex < rightRangeCount) {
            int size = rightRangeCount - rightNextRangeIndex;
            copyDiscreteValues(rightRangeSet, rightNextRangeIndex, blockBuilder, size);
        }

        return buildDiscreteSet(type, blockBuilder, expectedValues);
    }

    private static SortedRangeSet linearDiscreteLongSetUnion(
            Type type,
            boolean doubleType,
            ValueBlock leftBlock,
            int leftCount,
            ValueBlock rightBlock,
            int rightCount,
            BlockBuilder blockBuilder,
            int expectedValues)
    {
        int leftIndex = 0;
        int rightIndex = 0;
        int currentUnionStart = 0;

        // The right side advances only on a value the left side also has, so every left value from
        // currentUnionStart up to leftIndex can be copied in one run; when the right value is smaller,
        // that run is flushed and the sides swap.
        while (leftIndex < leftCount && rightIndex < rightCount) {
            long leftValue = readSortableLongKey(type, doubleType, leftBlock, leftIndex);
            long rightValue = readSortableLongKey(type, doubleType, rightBlock, rightIndex);
            if (leftValue == rightValue) {
                leftIndex++;
                rightIndex++;
            }
            else if (leftValue < rightValue) {
                leftIndex++;
            }
            else {
                appendValueBlockRange(leftBlock, currentUnionStart, blockBuilder, leftIndex - currentUnionStart);
                currentUnionStart = rightIndex;

                ValueBlock tempBlock = leftBlock;
                leftBlock = rightBlock;
                rightBlock = tempBlock;

                int tempIndex = leftIndex;
                leftIndex = rightIndex;
                rightIndex = tempIndex;

                int tempCount = leftCount;
                leftCount = rightCount;
                rightCount = tempCount;
            }
        }

        if (currentUnionStart < leftCount) {
            appendValueBlockRange(leftBlock, currentUnionStart, blockBuilder, leftCount - currentUnionStart);
        }
        if (rightIndex < rightCount) {
            appendValueBlockRange(rightBlock, rightIndex, blockBuilder, rightCount - rightIndex);
        }

        return buildDiscreteSet(type, blockBuilder, expectedValues);
    }

    private static void appendValueBlockRange(ValueBlock source, int offset, BlockBuilder destination, int count)
    {
        if (count == 0) {
            return;
        }
        if (count == 1) {
            destination.append(source, offset);
        }
        else {
            destination.appendRange(source, offset, count);
        }
    }

    private static void copyDiscreteValues(SortedRangeSet source, int offset, BlockBuilder destination, int count)
    {
        if (count == 0) {
            return;
        }
        if (source.inclusive == null) {
            if (source.values instanceof ValueBlock valueBlock) {
                appendValueBlockRange(valueBlock, offset, destination, count);
                return;
            }
            destination.appendBlockRange(source.values, offset, count);
            return;
        }
        ValueBlock underlying = source.values.getUnderlyingValueBlock();
        if (count == 1) {
            destination.append(underlying, source.values.getUnderlyingValuePosition(offset * 2));
            return;
        }
        int[] positions = new int[count];
        for (int index = 0; index < count; index++) {
            positions[index] = source.values.getUnderlyingValuePosition((offset + index) * 2);
        }
        destination.appendPositions(underlying, positions, 0, count);
    }

    private static SortedRangeSet buildDiscreteSet(Type type, BlockBuilder builder, int expectedValues)
    {
        Block values = builder.build();
        // overlapping inputs leave unused capacity behind the result; drop it when it is more than half
        if (2L * values.getPositionCount() < expectedValues) {
            values = values.copyRegion(0, values.getPositionCount());
        }
        return new SortedRangeSet(type, values);
    }

    // Cursor of a set with no values left.
    private static final int EXHAUSTED = -1;

    // Merges two or more non-empty discrete sets of the same type in one pass with a loser tree over one cursor
    // per set. Leaves are the sets, conceptually at nodes setCount to 2 * setCount - 1, and node n has the children
    // 2n and 2n + 1. losers[n] holds the set that lost the match at node n and losers[0] the overall winner.
    // An exhausted set loses every match.
    private static SortedRangeSet kWayDiscreteSetUnion(List<SortedRangeSet> rangeSets)
    {
        int setCount = rangeSets.size();
        Type type = rangeSets.get(0).type;

        Block[] inputBlocks = new Block[setCount];
        ValueBlock[] valueBlocks = new ValueBlock[setCount];
        int[] rangeCounts = new int[setCount];
        int[] positionStrides = new int[setCount];
        // range index of the current value of each set
        int[] currentRangeIndexes = new int[setCount];
        // position of the current value of each set within its value block
        int[] currentPositions = new int[setCount];
        int maxResultCount = 0;
        boolean allDirectValueBlocks = true;
        for (int setIndex = 0; setIndex < setCount; setIndex++) {
            SortedRangeSet rangeSet = rangeSets.get(setIndex);
            inputBlocks[setIndex] = rangeSet.values;
            valueBlocks[setIndex] = rangeSet.values.getUnderlyingValueBlock();
            rangeCounts[setIndex] = rangeSet.getRangeCount();
            positionStrides[setIndex] = rangeSet.inclusive == null ? 1 : 2;
            currentPositions[setIndex] = rangeSet.values.getUnderlyingValuePosition(0);
            maxResultCount = addExact(maxResultCount, rangeSet.getRangeCount());
            if (rangeSet.inclusive != null || !(rangeSet.values instanceof ValueBlock)) {
                allDirectValueBlocks = false;
            }
        }

        if (isDirectLongComparisonValidType(type) || type instanceof DoubleType) {
            return kWayDiscreteLongSetUnion(
                    type,
                    type instanceof DoubleType,
                    rangeSets,
                    inputBlocks,
                    valueBlocks,
                    rangeCounts,
                    positionStrides,
                    currentRangeIndexes,
                    currentPositions,
                    maxResultCount,
                    allDirectValueBlocks);
        }

        MethodHandle valueComparisonOperator = TUPLE_DOMAIN_TYPE_OPERATORS.getComparisonUnorderedLastOperator(
                type,
                simpleConvention(FAIL_ON_NULL, VALUE_BLOCK_POSITION_NOT_NULL, VALUE_BLOCK_POSITION_NOT_NULL));

        int[] losers = new int[setCount];
        // subtreeWinners[n] is the set that won the match at node n; a leaf wins its own subtree
        int[] subtreeWinners = new int[2 * setCount];
        for (int setIndex = 0; setIndex < setCount; setIndex++) {
            subtreeWinners[setCount + setIndex] = setIndex;
        }
        for (int node = setCount - 1; node >= 1; node--) {
            int leftWinner = subtreeWinners[2 * node];
            int rightWinner = subtreeWinners[2 * node + 1];
            if (isLess(valueComparisonOperator, valueBlocks, currentPositions, leftWinner, rightWinner)) {
                losers[node] = rightWinner;
                subtreeWinners[node] = leftWinner;
            }
            else {
                losers[node] = leftWinner;
                subtreeWinners[node] = rightWinner;
            }
        }
        losers[0] = subtreeWinners[1];

        BlockBuilder blockBuilder = type.createBlockBuilder(null, maxResultCount);
        // values already consumed from the winning set but not yet copied to the result
        int runSetIndex = losers[0];
        int runStartRangeIndex = 0;
        int runRangeCount = 0;
        int lastPosition = -1;
        while (losers[0] != EXHAUSTED) {
            int winner = losers[0];
            if (winner != runSetIndex) {
                if (compareValueBlocks(valueComparisonOperator, valueBlocks[winner], currentPositions[winner], valueBlocks[runSetIndex], lastPosition) == 0) {
                    advance(valueComparisonOperator, valueBlocks, currentPositions, inputBlocks, positionStrides, rangeCounts, currentRangeIndexes, losers, winner, allDirectValueBlocks);
                    continue;
                }
                flushRun(rangeSets, valueBlocks, allDirectValueBlocks, runSetIndex, runStartRangeIndex, runRangeCount, lastPosition, blockBuilder);
                runSetIndex = winner;
                runStartRangeIndex = currentRangeIndexes[winner];
                runRangeCount = 0;
            }
            runRangeCount++;
            lastPosition = currentPositions[winner];
            advance(valueComparisonOperator, valueBlocks, currentPositions, inputBlocks, positionStrides, rangeCounts, currentRangeIndexes, losers, winner, allDirectValueBlocks);
        }
        flushRun(rangeSets, valueBlocks, allDirectValueBlocks, runSetIndex, runStartRangeIndex, runRangeCount, lastPosition, blockBuilder);

        return buildDiscreteSet(type, blockBuilder, maxResultCount);
    }

    private static SortedRangeSet kWayDiscreteLongSetUnion(
            Type type,
            boolean doubleType,
            List<SortedRangeSet> rangeSets,
            Block[] inputBlocks,
            ValueBlock[] valueBlocks,
            int[] rangeCounts,
            int[] positionStrides,
            int[] currentRangeIndexes,
            int[] currentPositions,
            int maxResultCount,
            boolean allDirectValueBlocks)
    {
        int setCount = rangeSets.size();
        long[] currentValues = new long[setCount];
        for (int setIndex = 0; setIndex < setCount; setIndex++) {
            currentValues[setIndex] = readSortableLongKey(type, doubleType, valueBlocks[setIndex], currentPositions[setIndex]);
        }

        int[] losers = new int[setCount];
        int[] subtreeWinners = new int[2 * setCount];
        for (int setIndex = 0; setIndex < setCount; setIndex++) {
            subtreeWinners[setCount + setIndex] = setIndex;
        }
        for (int node = setCount - 1; node >= 1; node--) {
            int leftWinner = subtreeWinners[2 * node];
            int rightWinner = subtreeWinners[2 * node + 1];
            if (currentValues[leftWinner] < currentValues[rightWinner]) {
                losers[node] = rightWinner;
                subtreeWinners[node] = leftWinner;
            }
            else {
                losers[node] = leftWinner;
                subtreeWinners[node] = rightWinner;
            }
        }
        losers[0] = subtreeWinners[1];

        BlockBuilder blockBuilder = type.createBlockBuilder(null, maxResultCount);
        int runSetIndex = losers[0];
        int runStartRangeIndex = 0;
        int runRangeCount = 0;
        long lastValue = 0;
        int lastPosition = -1;
        while (losers[0] != EXHAUSTED) {
            int winner = losers[0];
            if (winner != runSetIndex) {
                if (currentValues[winner] == lastValue) {
                    advanceLong(type, doubleType, valueBlocks, currentValues, currentPositions, inputBlocks, positionStrides, rangeCounts, currentRangeIndexes, losers, winner, allDirectValueBlocks);
                    continue;
                }
                flushRun(rangeSets, valueBlocks, allDirectValueBlocks, runSetIndex, runStartRangeIndex, runRangeCount, lastPosition, blockBuilder);
                runSetIndex = winner;
                runStartRangeIndex = currentRangeIndexes[winner];
                runRangeCount = 0;
            }
            runRangeCount++;
            lastValue = currentValues[winner];
            lastPosition = currentPositions[winner];
            advanceLong(type, doubleType, valueBlocks, currentValues, currentPositions, inputBlocks, positionStrides, rangeCounts, currentRangeIndexes, losers, winner, allDirectValueBlocks);
        }
        flushRun(rangeSets, valueBlocks, allDirectValueBlocks, runSetIndex, runStartRangeIndex, runRangeCount, lastPosition, blockBuilder);

        return buildDiscreteSet(type, blockBuilder, maxResultCount);
    }

    private static void advanceLong(
            Type type,
            boolean doubleType,
            ValueBlock[] valueBlocks,
            long[] currentValues,
            int[] currentPositions,
            Block[] inputBlocks,
            int[] positionStrides,
            int[] rangeCounts,
            int[] currentRangeIndexes,
            int[] losers,
            int setIndex,
            boolean allDirectValueBlocks)
    {
        int candidate = EXHAUSTED;
        int rangeIndex = currentRangeIndexes[setIndex] + 1;
        currentRangeIndexes[setIndex] = rangeIndex;
        if (rangeIndex < rangeCounts[setIndex]) {
            int position = allDirectValueBlocks ? rangeIndex : inputBlocks[setIndex].getUnderlyingValuePosition(rangeIndex * positionStrides[setIndex]);
            currentPositions[setIndex] = position;
            currentValues[setIndex] = readSortableLongKey(type, doubleType, valueBlocks[setIndex], position);
            candidate = setIndex;
        }
        for (int node = (setIndex + losers.length) / 2; node > 0; node /= 2) {
            int opponent = losers[node];
            if (opponent != EXHAUSTED && (candidate == EXHAUSTED || currentValues[opponent] < currentValues[candidate])) {
                losers[node] = candidate;
                candidate = opponent;
            }
        }
        losers[0] = candidate;
    }

    private static void flushRun(
            List<SortedRangeSet> rangeSets,
            ValueBlock[] valueBlocks,
            boolean allDirectValueBlocks,
            int runSetIndex,
            int runStartRangeIndex,
            int runRangeCount,
            int lastPosition,
            BlockBuilder blockBuilder)
    {
        if (runRangeCount == 1) {
            blockBuilder.append(valueBlocks[runSetIndex], lastPosition);
        }
        else if (allDirectValueBlocks) {
            blockBuilder.appendRange(valueBlocks[runSetIndex], runStartRangeIndex, runRangeCount);
        }
        else {
            copyDiscreteValues(rangeSets.get(runSetIndex), runStartRangeIndex, blockBuilder, runRangeCount);
        }
    }

    // Moves the set to its next value and replays its matches up the loser tree.
    private static void advance(
            MethodHandle valueComparisonOperator,
            ValueBlock[] valueBlocks,
            int[] currentPositions,
            Block[] inputBlocks,
            int[] positionStrides,
            int[] rangeCounts,
            int[] currentRangeIndexes,
            int[] losers,
            int setIndex,
            boolean allDirectValueBlocks)
    {
        int candidate = EXHAUSTED;
        int rangeIndex = currentRangeIndexes[setIndex] + 1;
        currentRangeIndexes[setIndex] = rangeIndex;
        if (rangeIndex < rangeCounts[setIndex]) {
            currentPositions[setIndex] = allDirectValueBlocks ? rangeIndex : inputBlocks[setIndex].getUnderlyingValuePosition(rangeIndex * positionStrides[setIndex]);
            candidate = setIndex;
        }
        for (int node = (setIndex + losers.length) / 2; node > 0; node /= 2) {
            if (isLess(valueComparisonOperator, valueBlocks, currentPositions, losers[node], candidate)) {
                int loser = candidate;
                candidate = losers[node];
                losers[node] = loser;
            }
        }
        losers[0] = candidate;
    }

    private static boolean isLess(MethodHandle valueComparisonOperator, ValueBlock[] valueBlocks, int[] currentPositions, int leftSetIndex, int rightSetIndex)
    {
        if (leftSetIndex == EXHAUSTED) {
            return false;
        }
        if (rightSetIndex == EXHAUSTED) {
            return true;
        }
        return compareValueBlocks(valueComparisonOperator, valueBlocks[leftSetIndex], currentPositions[leftSetIndex], valueBlocks[rightSetIndex], currentPositions[rightSetIndex]) < 0;
    }

    private static int compareValueBlocks(MethodHandle valueComparisonOperator, ValueBlock leftBlock, int leftPosition, ValueBlock rightBlock, int rightPosition)
    {
        try {
            return (int) (long) valueComparisonOperator.invokeExact(leftBlock, leftPosition, rightBlock, rightPosition);
        }
        catch (Throwable throwable) {
            throw handleThrowable(throwable);
        }
    }

    private DiscreteSetMarker unionIsDiscreteSet(SortedRangeSet that, boolean nonEmpty)
    {
        // union set will be discrete if all input sets are discrete
        if (nonEmpty
                && (isNone() || discreteSetMarker == DISCRETE)
                && (that.isNone() || that.discreteSetMarker == DISCRETE)) {
            return DISCRETE;
        }

        // otherwise we need to check if each range is single value
        return UNKNOWN;
    }

    @Override
    public boolean contains(ValueSet other)
    {
        // An unbounded end and an inclusive infinity denote the same ordered values
        if (typeHasNaN(type) || other instanceof FloatingPointValueSet) {
            return FloatingPointValueSet.fromRanges(this).contains(other);
        }
        return contains(checkCompatibility(other));
    }

    /// Compares the ranges of both sets without interpreting NaN membership.
    boolean contains(SortedRangeSet other)
    {
        SortedRangeSet that = checkCompatibility(other);

        if (this.isAll()) {
            return true;
        }
        if (that.isAll()) {
            return false;
        }
        if (this == that || that.isNone()) {
            return true;
        }
        if (this.isNone()) {
            return false;
        }

        int thisRangeCount = this.getRangeCount();
        int thatRangeCount = that.getRangeCount();
        boolean useGallopingSearch = thisRangeCount * 0.02 > thatRangeCount;
        int thisRangeIndex = 0;
        RangeView thisRangeView = this.getRangeView(thisRangeIndex);
        for (int thatRangeIndex = 0; thatRangeIndex < thatRangeCount; thatRangeIndex++) {
            RangeView thatRangeView = that.getRangeView(thatRangeIndex);
            if (thisRangeView.isFullyBefore(thatRangeView)) {
                if (useGallopingSearch) {
                    thisRangeIndex = findFirstNotBefore(this, thisRangeIndex + 1, thisRangeCount, thatRangeView);
                    if (thisRangeIndex >= thisRangeCount) {
                        return false;
                    }
                    thisRangeView = this.getRangeView(thisRangeIndex);
                }
                else {
                    do {
                        thisRangeIndex++;
                        if (thisRangeIndex == thisRangeCount) {
                            return false;
                        }
                        thisRangeView = this.getRangeView(thisRangeIndex);
                    }
                    while (thisRangeView.isFullyBefore(thatRangeView));
                }
            }
            if (!thisRangeView.contains(thatRangeView)) {
                // thisRange partially overlaps with thatRange, or it's fully after thatRange
                return false;
            }
        }
        return true;
    }

    private static int findFirstNotBefore(SortedRangeSet sortedRangeSet, int fromIndex, int toIndex, RangeView target)
    {
        int low = fromIndex;
        int high = fromIndex;
        int step = 1;
        while (high < toIndex && sortedRangeSet.getRangeView(high).isFullyBefore(target)) {
            low = high + 1;
            int remaining = toIndex - low;
            if (step >= remaining) {
                high = toIndex;
                break;
            }
            high = low + step;
            step <<= 1;
        }
        while (low < high) {
            int mid = (low + high) >>> 1;
            if (sortedRangeSet.getRangeView(mid).isFullyBefore(target)) {
                low = mid + 1;
            }
            else {
                high = mid;
            }
        }
        return low;
    }

    @Override
    public SortedRangeSet complement()
    {
        if (isNone()) {
            return all(type);
        }
        if (isAll()) {
            return none(type);
        }

        RangeView first = getRangeView(0);
        RangeView last = getRangeView(getRangeCount() - 1);

        int resultRanges = getRangeCount() - 1;
        if (!first.isLowUnbounded()) {
            resultRanges++;
        }
        if (!last.isHighUnbounded()) {
            resultRanges++;
        }

        boolean[] inclusive = new boolean[2 * resultRanges];
        BlockBuilder blockBuilder = type.createBlockBuilder(null, 2 * resultRanges);
        int resultRangeIndex = 0;

        if (!first.isLowUnbounded()) {
            inclusive[2 * resultRangeIndex] = false;
            inclusive[2 * resultRangeIndex + 1] = !first.lowInclusive;
            blockBuilder.appendNull();
            blockBuilder.append(first.lowValueBlock.getUnderlyingValueBlock(), first.lowValueBlock.getUnderlyingValuePosition(first.lowValuePosition));
            resultRangeIndex++;
        }

        RangeView previous = first;
        for (int rangeIndex = 1; rangeIndex < getRangeCount(); rangeIndex++) {
            RangeView current = getRangeView(rangeIndex);

            inclusive[2 * resultRangeIndex] = !previous.highInclusive;
            inclusive[2 * resultRangeIndex + 1] = !current.lowInclusive;
            blockBuilder.append(previous.highValueBlock.getUnderlyingValueBlock(), previous.highValueBlock.getUnderlyingValuePosition(previous.highValuePosition));
            blockBuilder.append(current.lowValueBlock.getUnderlyingValueBlock(), current.lowValueBlock.getUnderlyingValuePosition(current.lowValuePosition));
            resultRangeIndex++;

            previous = current;
        }

        if (!last.isHighUnbounded()) {
            inclusive[2 * resultRangeIndex] = !last.highInclusive;
            inclusive[2 * resultRangeIndex + 1] = false;
            blockBuilder.append(last.highValueBlock.getUnderlyingValueBlock(), last.highValueBlock.getUnderlyingValuePosition(last.highValuePosition));
            blockBuilder.appendNull();
            resultRangeIndex++;
        }

        checkState(resultRangeIndex * 2 == inclusive.length, "Incorrect number of ranges written");

        return new SortedRangeSet(
                type,
                inclusive,
                blockBuilder.build(),
                UNKNOWN);
    }

    private SortedRangeSet checkCompatibility(ValueSet other)
    {
        checkState(getType().equals(other.getType()), "Mismatched types: %s vs %s", getType(), other.getType());
        if (!(other instanceof SortedRangeSet sortedRangeSet)) {
            throw new IllegalStateException(format("ValueSet is not a SortedRangeSet: %s", other.getClass()));
        }
        return sortedRangeSet;
    }

    @Override
    public int hashCode()
    {
        int hash = lazyHash;
        if (hash == 0) {
            // Hash compact storage as if bounds were stored in inclusive pairs so both storage forms hash alike; equals relies on this.
            int inclusiveHash;
            if (inclusive != null) {
                inclusiveHash = Arrays.hashCode(inclusive);
            }
            else {
                inclusiveHash = 1;
                for (int index = 0; index < getRangeCount() * 2; index++) {
                    inclusiveHash = 31 * inclusiveHash + Boolean.hashCode(true);
                }
            }
            hash = Objects.hash(type, inclusiveHash);
            for (int position = 0; position < values.getPositionCount(); position++) {
                boolean positionIsNull = values.isNull(position);
                int valueHash = 0;
                if (!positionIsNull) {
                    try {
                        valueHash = (int) (long) hashCodeOperator.invokeExact(values, position);
                    }
                    catch (Throwable throwable) {
                        throw handleThrowable(throwable);
                    }
                }
                int repetitions = inclusive == null ? 2 : 1;
                for (int repeat = 0; repeat < repetitions; repeat++) {
                    hash = hash * 31 + Boolean.hashCode(positionIsNull);
                    if (!positionIsNull) {
                        hash = hash * 31 + valueHash;
                    }
                }
            }
            if (hash == 0) {
                hash = 1;
            }
            lazyHash = hash;
        }
        return hash;
    }

    @Override
    public boolean equals(Object obj)
    {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        SortedRangeSet other = (SortedRangeSet) obj;
        // compare hash codes because they are cached, so this is cheap and efficient
        if (hashCode() != other.hashCode() || !type.equals(other.type) || getRangeCount() != other.getRangeCount()) {
            return false;
        }
        if (inclusive == null && other.inclusive == null) {
            for (int position = 0; position < values.getPositionCount(); position++) {
                if (!valuesEqual(values, position, other.values, position)) {
                    return false;
                }
            }
            return true;
        }
        for (int position = 0; position < getRangeCount() * 2; position++) {
            if (isInclusive(position) != other.isInclusive(position) ||
                    !valuesEqual(values, boundPosition(position), other.values, other.boundPosition(position))) {
                return false;
            }
        }
        return true;
    }

    private boolean valuesEqual(Block leftBlock, int leftPosition, Block rightBlock, int rightPosition)
    {
        boolean leftIsNull = leftBlock.isNull(leftPosition);
        boolean rightIsNull = rightBlock.isNull(rightPosition);
        if (leftIsNull || rightIsNull) {
            // TODO this should probably use IS NOT DISTINCT FROM
            return leftIsNull == rightIsNull;
        }
        boolean equal;
        try {
            equal = (boolean) equalOperator.invokeExact(leftBlock, leftPosition, rightBlock, rightPosition);
        }
        catch (Throwable throwable) {
            throw handleThrowable(throwable);
        }
        return equal;
    }

    private static int compareValues(MethodHandle comparisonOperator, Block leftBlock, int leftPosition, Block rightBlock, int rightPosition)
    {
        try {
            return (int) (long) comparisonOperator.invokeExact(leftBlock, leftPosition, rightBlock, rightPosition);
        }
        catch (Throwable throwable) {
            throw handleThrowable(throwable);
        }
    }

    @Override
    public String toString()
    {
        return toString(10);
    }

    @Override
    public String toString(int limit)
    {
        return new StringJoiner(", ", SortedRangeSet.class.getSimpleName() + "[", "]")
                .add("type=" + type)
                .add("ranges=" + getRangeCount())
                .add(formatRanges(limit))
                .toString();
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        return INSTANCE_SIZE
                + sizeOf(inclusive)
                + values.getRetainedSizeInBytes();
    }

    @Override
    public Optional<Collection<Object>> tryExpandRanges(int valuesLimit)
    {
        List<Range> ranges = getRanges().getOrderedRanges();
        Type type = getType();

        Range typeRange = type.getRange()
                .map(range -> Range.range(type, range.getMin(), true, range.getMax(), true))
                .orElseGet(() -> Range.all(type));

        List<Object> result = new ArrayList<>();
        for (Range range : ranges) {
            if (range.isLowUnbounded() || range.isHighUnbounded()) {
                // Try to restrict the current unbounded range with the type min-max values.
                range = range.intersect(typeRange).orElse(range);
                if (range.isLowUnbounded() || range.isHighUnbounded()) {
                    return Optional.empty();
                }
            }
            Optional<Stream<?>> discreteValues = type.getDiscreteValues(new Type.Range(range.getLowBoundedValue(), range.getHighBoundedValue()));
            if (discreteValues.isEmpty()) {
                return Optional.empty();
            }
            Spliterator<?> spliterator = discreteValues.get().spliterator();
            long valueCount = spliterator.getExactSizeIfKnown();
            if (valueCount >= 0) {
                if (!range.isLowInclusive()) {
                    valueCount--;
                }
                if (!range.isHighInclusive()) {
                    valueCount--;
                }
                if (valueCount > valuesLimit - result.size()) {
                    return Optional.empty();
                }
            }
            Iterator<?> iterator = Spliterators.iterator(spliterator);
            checkState(iterator.hasNext(), "discreteValues iterator is empty");
            if (!range.isLowInclusive()) {
                iterator.next();
            }
            while (iterator.hasNext()) {
                Object current = iterator.next();
                // Don't add the highest value in the range (if it's not included).
                if (range.isHighInclusive() || iterator.hasNext()) {
                    if (result.size() >= valuesLimit) {
                        return Optional.empty();
                    }
                    result.add(current);
                }
            }
        }
        return Optional.of(Collections.unmodifiableList(result));
    }

    private String formatRanges(int limit)
    {
        if (isNone()) {
            return "{}";
        }
        if (getRangeCount() == 1) {
            return "{" + getRangeView(0).formatRange() + "}";
        }
        if (limit < 2) {
            return format("{%s, ...}", getRangeView(0).formatRange());
        }
        // Print first (limit - 1) elements, followed by last element
        // to provide a readable summary of the contents
        Stream<String> prefix = Stream.concat(
                IntStream.range(0, min(getRangeCount(), limit) - 1)
                        .mapToObj(this::getRangeView)
                        .map(rangeView -> rangeView.formatRange()),
                limit < getRangeCount() ? Stream.of("...") : Stream.of());

        Stream<String> suffix = Stream.of(
                getRangeView(getRangeCount() - 1).formatRange());

        return Stream.concat(prefix, suffix)
                .collect(joining(", ", "{", "}"));
    }

    public static Builder builder(Type type, int expectedSize)
    {
        return new SortedRangeSet.Builder(type, expectedSize);
    }

    public static class Builder
    {
        private final Type type;
        private final MethodHandle rangeComparisonOperator;
        private final List<Range> ranges;

        private Builder(Type type, int expectedSize)
        {
            this.type = requireNonNull(type, "type is null");
            // Calculating the comparison operator once instead of per range to avoid hitting TypeOperators cache
            this.rangeComparisonOperator = Range.getComparisonOperator(type);
            this.ranges = new ArrayList<>(expectedSize);
        }

        public Builder addRangeInclusive(Object lowValue, Object highValue)
        {
            ranges.add(new Range(type, true, Optional.of(lowValue), true, Optional.of(highValue), rangeComparisonOperator));
            return this;
        }

        public Builder addValue(Object value)
        {
            Optional<Object> valueAsOptional = Optional.of(value);
            ranges.add(new Range(type, true, valueAsOptional, true, valueAsOptional, rangeComparisonOperator));
            return this;
        }

        public SortedRangeSet build()
        {
            return SortedRangeSet.of(ranges);
        }
    }

    static SortedRangeSet buildFromUnsortedRanges(Type type, Collection<Range> unsortedRanges)
    {
        requireNonNull(type, "type is null");
        requireNonNull(unsortedRanges, "unsortedRanges is null");

        checkArgument(type.isOrderable(), "Type is not orderable: %s", type);

        List<Range> ranges = new ArrayList<>(unsortedRanges);
        for (Range range : ranges) {
            checkArgument(type.equals(range.getType()), "Range type %s does not match builder type %s", range.getType(), type);
        }

        ranges.sort(Range::compareLowBound);

        List<Range> result = new ArrayList<>(ranges.size());

        Range current = null;
        for (Range next : ranges) {
            if (current == null) {
                current = next;
                continue;
            }

            Optional<Range> merged = current.tryMergeWithNext(next);
            if (merged.isPresent()) {
                current = merged.get();
            }
            else {
                result.add(current);
                current = next;
            }
        }

        if (current != null) {
            result.add(current);
        }

        boolean[] inclusive = new boolean[2 * result.size()];
        BlockBuilder blockBuilder = type.createBlockBuilder(null, 2 * result.size());
        for (int rangeIndex = 0; rangeIndex < result.size(); rangeIndex++) {
            Range range = result.get(rangeIndex);
            writeRange(type, blockBuilder, inclusive, rangeIndex, range);
        }

        return new SortedRangeSet(type, inclusive, blockBuilder.build(), UNKNOWN);
    }

    private static void writeRange(Type type, BlockBuilder blockBuilder, boolean[] inclusive, int rangeIndex, Range range)
    {
        inclusive[2 * rangeIndex] = range.isLowInclusive();
        inclusive[2 * rangeIndex + 1] = range.isHighInclusive();
        writeNativeValue(type, blockBuilder, range.getLowValue().orElse(null));
        writeNativeValue(type, blockBuilder, range.getHighValue().orElse(null));
    }

    private static void writeRange(BlockBuilder blockBuilder, boolean[] inclusive, int rangeIndex, RangeView range)
    {
        inclusive[2 * rangeIndex] = range.lowInclusive;
        inclusive[2 * rangeIndex + 1] = range.highInclusive;
        blockBuilder.append(range.lowValueBlock.getUnderlyingValueBlock(), range.lowValueBlock.getUnderlyingValuePosition(range.lowValuePosition));
        blockBuilder.append(range.highValueBlock.getUnderlyingValueBlock(), range.highValueBlock.getUnderlyingValuePosition(range.highValuePosition));
    }

    private static class RangeView
            implements Comparable<RangeView>
    {
        private final Type type;
        private final MethodHandle comparisonOperator;
        private final MethodHandle rangeComparisonOperator;

        private final boolean lowInclusive;
        private final Block lowValueBlock;
        private final int lowValuePosition;

        private final boolean highInclusive;
        private final Block highValueBlock;
        private final int highValuePosition;

        RangeView(
                Type type,
                MethodHandle comparisonOperator,
                MethodHandle rangeComparisonOperator,
                boolean lowInclusive,
                Block lowValueBlock,
                int lowValuePosition,
                boolean highInclusive,
                Block highValueBlock,
                int highValuePosition)
        {
            this.type = type;
            this.comparisonOperator = comparisonOperator;
            this.rangeComparisonOperator = rangeComparisonOperator;
            this.lowInclusive = lowInclusive;
            this.lowValueBlock = lowValueBlock;
            this.lowValuePosition = lowValuePosition;
            this.highInclusive = highInclusive;
            this.highValueBlock = highValueBlock;
            this.highValuePosition = highValuePosition;
        }

        public Range toRange()
        {
            Object low = readNativeValue(type, lowValueBlock, lowValuePosition);
            Object high = readNativeValue(type, highValueBlock, highValuePosition);
            return new Range(type, lowInclusive, Optional.ofNullable(low), highInclusive, Optional.ofNullable(high), rangeComparisonOperator);
        }

        @Override
        public int compareTo(RangeView that)
        {
            int lowBoundCompare = compareLowBound(that);
            if (lowBoundCompare != 0) {
                return lowBoundCompare;
            }
            return compareHighBound(that);
        }

        private int compareLowBound(RangeView that)
        {
            if (this.isLowUnbounded() || that.isLowUnbounded()) {
                return Boolean.compare(!this.isLowUnbounded(), !that.isLowUnbounded());
            }
            int compare = compareValues(comparisonOperator, this.lowValueBlock, this.lowValuePosition, that.lowValueBlock, that.lowValuePosition);
            if (compare != 0) {
                return compare;
            }
            return Boolean.compare(!this.lowInclusive, !that.lowInclusive);
        }

        private int compareHighBound(RangeView that)
        {
            if (this.isHighUnbounded() || that.isHighUnbounded()) {
                return Boolean.compare(this.isHighUnbounded(), that.isHighUnbounded());
            }
            int compare = compareValues(comparisonOperator, this.highValueBlock, this.highValuePosition, that.highValueBlock, that.highValuePosition);
            if (compare != 0) {
                return compare;
            }
            return Boolean.compare(this.highInclusive, that.highInclusive);
        }

        /**
         * Returns unioned range if {@code this} and {@code next} overlap or are adjacent.
         * The {@code next} lower bound must not be before {@code this} lower bound.
         */
        public Optional<RangeView> tryMergeWithNext(RangeView next)
        {
            checkArgument(this.compareTo(next) <= 0, "next before this");

            if (this.isHighUnbounded()) {
                return Optional.of(this);
            }

            boolean merge;
            if (next.isLowUnbounded()) {
                // both are low-unbounded
                merge = true;
            }
            else {
                int compare = compareValues(comparisonOperator, this.highValueBlock, this.highValuePosition, next.lowValueBlock, next.lowValuePosition);
                merge = compare > 0  // overlap
                        || (compare == 0 && (this.highInclusive || next.lowInclusive)); // adjacent
            }
            if (merge) {
                int compareHighBound = compareHighBound(next);
                return Optional.of(new RangeView(
                        this.type,
                        this.comparisonOperator,
                        this.rangeComparisonOperator,
                        this.lowInclusive,
                        this.lowValueBlock,
                        this.lowValuePosition,
                        // max of high bounds
                        compareHighBound <= 0 ? next.highInclusive : this.highInclusive,
                        compareHighBound <= 0 ? next.highValueBlock : this.highValueBlock,
                        compareHighBound <= 0 ? next.highValuePosition : this.highValuePosition));
            }

            return Optional.empty();
        }

        public boolean isLowUnbounded()
        {
            return lowValueBlock.isNull(lowValuePosition);
        }

        public boolean isHighUnbounded()
        {
            return highValueBlock.isNull(highValuePosition);
        }

        public boolean isSingleValue()
        {
            return lowInclusive &&
                    highInclusive &&
                    // in SQL types, comparing with comparison is guaranteed to be consistent with equals
                    compareValues(comparisonOperator, lowValueBlock, lowValuePosition, highValueBlock, highValuePosition) == 0;
        }

        public Optional<Object> getSingleValue()
        {
            if (!isSingleValue()) {
                return Optional.empty();
            }
            // The value cannot be null
            return Optional.of(readNativeValue(type, lowValueBlock, lowValuePosition));
        }

        public boolean overlaps(RangeView that)
        {
            return !this.isFullyBefore(that) && !that.isFullyBefore(this);
        }

        public boolean contains(RangeView that)
        {
            return this.compareLowBound(that) <= 0 && this.compareHighBound(that) >= 0;
        }

        public Optional<RangeView> tryIntersect(RangeView that)
        {
            if (!overlaps(that)) {
                return Optional.empty();
            }

            int compareLowBound = compareLowBound(that);
            int compareHighBound = compareHighBound(that);

            return Optional.of(new RangeView(
                    type,
                    comparisonOperator,
                    rangeComparisonOperator,
                    // max of low bounds
                    compareLowBound <= 0 ? that.lowInclusive : this.lowInclusive,
                    compareLowBound <= 0 ? that.lowValueBlock : this.lowValueBlock,
                    compareLowBound <= 0 ? that.lowValuePosition : this.lowValuePosition,
                    // min of high bounds
                    compareHighBound <= 0 ? this.highInclusive : that.highInclusive,
                    compareHighBound <= 0 ? this.highValueBlock : that.highValueBlock,
                    compareHighBound <= 0 ? this.highValuePosition : that.highValuePosition));
        }

        private boolean isFullyBefore(RangeView that)
        {
            if (this.isHighUnbounded()) {
                return false;
            }
            if (that.isLowUnbounded()) {
                return false;
            }

            int compare = compareValues(comparisonOperator, this.highValueBlock, this.highValuePosition, that.lowValueBlock, that.lowValuePosition);
            if (compare < 0) {
                return true;
            }
            if (compare == 0) {
                return !(this.highInclusive && that.lowInclusive);
            }

            return false;
        }

        @Override
        public String toString()
        {
            return new StringJoiner(", ", RangeView.class.getSimpleName() + "[", "]")
                    .add(formatRange())
                    .add("type=" + type.getDisplayName())
                    .toString();
        }

        public String formatRange()
        {
            if (isSingleValue()) {
                return format("[%s]", type.getObjectValue(lowValueBlock, lowValuePosition));
            }

            Object lowValue = isLowUnbounded()
                    ? "<min>"
                    : type.getObjectValue(lowValueBlock, lowValuePosition);
            Object highValue = isHighUnbounded()
                    ? "<max>"
                    : type.getObjectValue(highValueBlock, highValuePosition);

            return format(
                    "%s%s,%s%s",
                    lowInclusive ? "[" : "(",
                    lowValue,
                    highValue,
                    highInclusive ? "]" : ")");
        }

        public RangeView highBound()
        {
            return new RangeView(
                    type,
                    comparisonOperator,
                    rangeComparisonOperator,
                    true,
                    this.highValueBlock,
                    this.highValuePosition,
                    true,
                    this.highValueBlock,
                    this.highValuePosition);
        }

        public RangeView lowBound()
        {
            return new RangeView(
                    type,
                    comparisonOperator,
                    rangeComparisonOperator,
                    true,
                    this.lowValueBlock,
                    this.lowValuePosition,
                    true,
                    this.lowValueBlock,
                    this.lowValuePosition);
        }
    }
}
