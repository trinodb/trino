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

import com.google.common.util.concurrent.ListenableFuture;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.SqlMap;
import io.trino.spi.block.SqlRow;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import jakarta.annotation.Nullable;

import java.lang.invoke.MethodHandle;
import java.util.Optional;
import java.util.function.Consumer;

import static com.google.common.base.Throwables.throwIfUnchecked;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.FLAT;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FLAT_RETURN;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.type.TypeUtils.equalityMayBeUnknown;
import static java.util.Objects.requireNonNull;

/// The build side of an `IN` subquery. Membership follows SQL semantics, where `v IN S` is
/// `v = ANY S`: true when `v = s` is true for some `s`, unknown when it is unknown for some `s`
/// (a null value, or a row or array whose comparison involves a null element), and false
/// otherwise.
public class ChannelSet
{
    private final FlatSet set;
    private final Optional<NestedNulls> nestedNulls;

    private ChannelSet(FlatSet set, Optional<NestedNulls> nestedNulls)
    {
        this.set = set;
        this.nestedNulls = nestedNulls;
    }

    public long getEstimatedSizeInBytes()
    {
        return set.getEstimatedSize() + nestedNulls.map(NestedNulls::getRetainedSizeInBytes).orElse(0L);
    }

    public int size()
    {
        return set.size();
    }

    public boolean isEmpty()
    {
        return size() == 0;
    }

    public boolean containsNull()
    {
        return set.containsNull();
    }

    public boolean contains(Block valueBlock, int position)
    {
        return set.contains(valueBlock, position);
    }

    public boolean contains(Block valueBlock, int position, long rawHash)
    {
        return set.contains(valueBlock, position, rawHash);
    }

    /// The result of `value IN set` for the value at the position: true, false, or null for unknown.
    @Nullable
    public Boolean in(Block valueBlock, int position)
    {
        if (valueBlock.isNull(position)) {
            return isEmpty() ? false : null;
        }
        if (nestedNulls.isEmpty()) {
            if (set.contains(valueBlock, position)) {
                return true;
            }
            return set.containsNull() ? null : false;
        }
        NestedNulls nested = nestedNulls.get();
        boolean determinate = nested.isDeterminate(valueBlock, position);
        // For a value without null elements, equality coincides with identity, so the hash lookup
        // finds the equal values. Only a stored value with null elements can compare as unknown.
        if (determinate && set.contains(valueBlock, position)) {
            return true;
        }
        if (determinate ? nested.anyUnknownWithIndeterminate(valueBlock, position) : nested.anyUnknown(valueBlock, position)) {
            return null;
        }
        return set.containsNull() ? null : false;
    }

    public static class ChannelSetBuilder
    {
        private final LocalMemoryContext memoryContext;
        private final Consumer<ListenableFuture<Void>> awaitMemory;
        private final FlatSet set;
        private final Optional<NestedNullsBuilder> nestedNulls;

        public ChannelSetBuilder(Type type, TypeOperators typeOperators, LocalMemoryContext memoryContext)
        {
            this(type, typeOperators, memoryContext, _ -> {});
        }

        /**
         * @param awaitMemory waits for the set's first reservation, then for that of each growth before the set allocates it
         */
        public ChannelSetBuilder(Type type, TypeOperators typeOperators, LocalMemoryContext memoryContext, Consumer<ListenableFuture<Void>> awaitMemory)
        {
            set = new FlatSet(
                    type,
                    typeOperators.getReadValueOperator(type, simpleConvention(FLAT_RETURN, BLOCK_POSITION_NOT_NULL)),
                    typeOperators.getHashCodeOperator(type, simpleConvention(FAIL_ON_NULL, FLAT)),
                    typeOperators.getIdenticalOperator(type, simpleConvention(FAIL_ON_NULL, FLAT, BLOCK_POSITION_NOT_NULL)),
                    typeOperators.getHashCodeOperator(type, simpleConvention(FAIL_ON_NULL, BLOCK_POSITION_NOT_NULL)));
            nestedNulls = equalityMayBeUnknown(type, typeOperators)
                    ? Optional.of(new NestedNullsBuilder(type, typeOperators.getEqualOperator(type, simpleConvention(NULLABLE_RETURN, BLOCK_POSITION_NOT_NULL, BLOCK_POSITION_NOT_NULL))))
                    : Optional.empty();
            this.memoryContext = requireNonNull(memoryContext, "memoryContext is null");
            this.awaitMemory = requireNonNull(awaitMemory, "awaitMemory is null");
            updateMemoryReservation();
        }

        public ChannelSet build()
        {
            // Building map values allocates their hash tables, which the builders do not count
            Optional<NestedNulls> built = nestedNulls.map(NestedNullsBuilder::build);
            ListenableFuture<Void> future = memoryContext.setBytes(set.getEstimatedSize() + built.map(NestedNulls::getRetainedSizeInBytes).orElse(0L));
            awaitMemory.accept(future);
            return new ChannelSet(set, built);
        }

        public void addAll(Block valueBlock)
        {
            if (valueBlock.getPositionCount() == 0) {
                return;
            }

            // passed with each value, so the published set keeps no reference to this builder
            Runnable updateMemoryReservation = this::updateMemoryReservation;
            if (valueBlock instanceof RunLengthEncodedBlock rleBlock) {
                add(rleBlock.getValue(), 0, updateMemoryReservation);
            }
            else {
                for (int position = 0; position < valueBlock.getPositionCount(); position++) {
                    add(valueBlock, position, updateMemoryReservation);
                }
            }

            updateMemoryReservation();
        }

        private void add(Block valueBlock, int position, Runnable updateMemoryReservation)
        {
            if (nestedNulls.isPresent() && !valueBlock.isNull(position) && !set.contains(valueBlock, position)) {
                nestedNulls.get().add(valueBlock, position);
            }
            set.add(valueBlock, position, updateMemoryReservation);
        }

        private void updateMemoryReservation()
        {
            // while the set grows, its estimate also counts the tables or chunk it is about to allocate
            long estimatedSize = set.getEstimatedSize() + nestedNulls.map(NestedNullsBuilder::getRetainedSizeInBytes).orElse(0L);
            boolean growth = estimatedSize > memoryContext.getBytes();
            ListenableFuture<Void> future = memoryContext.setBytes(estimatedSize);
            // settling to fewer bytes needs no wait, as after a rehash frees the old tables
            if (growth) {
                awaitMemory.accept(future);
            }
        }
    }

    /// The distinct non-null build values, kept for types whose equality can be unknown, and the
    /// positions of those that contain a nested null.
    private record NestedNulls(Type type, MethodHandle equal, Block allValues, int[] indeterminatePositions)
    {
        boolean isDeterminate(Block block, int position)
        {
            return !containsNestedNull(type, block, position);
        }

        boolean anyUnknown(Block block, int position)
        {
            for (int candidate = 0; candidate < allValues.getPositionCount(); candidate++) {
                if (invokeEqual(equal, block, position, allValues, candidate) == null) {
                    return true;
                }
            }
            return false;
        }

        boolean anyUnknownWithIndeterminate(Block block, int position)
        {
            for (int candidate : indeterminatePositions) {
                if (invokeEqual(equal, block, position, allValues, candidate) == null) {
                    return true;
                }
            }
            return false;
        }

        long getRetainedSizeInBytes()
        {
            return allValues.getRetainedSizeInBytes() + sizeOf(indeterminatePositions);
        }
    }

    private static class NestedNullsBuilder
    {
        private final Type type;
        private final MethodHandle equal;
        private final BlockBuilder allValues;
        private final IntArrayList indeterminatePositions = new IntArrayList();

        NestedNullsBuilder(Type type, MethodHandle equal)
        {
            this.type = requireNonNull(type, "type is null");
            this.equal = requireNonNull(equal, "equal is null");
            this.allValues = type.createBlockBuilder(null, 16);
        }

        void add(Block block, int position)
        {
            if (containsNestedNull(type, block, position)) {
                indeterminatePositions.add(allValues.getPositionCount());
            }
            allValues.append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(position));
        }

        long getRetainedSizeInBytes()
        {
            return allValues.getRetainedSizeInBytes() + sizeOf(indeterminatePositions.elements());
        }

        NestedNulls build()
        {
            return new NestedNulls(type, equal, allValues.build(), indeterminatePositions.toIntArray());
        }
    }

    /// Whether the non-null value contains a null element, field or map value at any depth. Only such a
    /// value can compare as unknown with a non-null value. (A value without one may still be unequal to
    /// itself, as a row containing NaN is; it keeps the identity semantics of the hash set, as NaN does at
    /// the top level.)
    private static boolean containsNestedNull(Type type, Block block, int position)
    {
        return switch (type) {
            case ArrayType arrayType -> {
                Block elements = arrayType.getObject(block, position);
                for (int i = 0; i < elements.getPositionCount(); i++) {
                    if (elements.isNull(i) || containsNestedNull(arrayType.getElementType(), elements, i)) {
                        yield true;
                    }
                }
                yield false;
            }
            case RowType rowType -> {
                SqlRow row = rowType.getObject(block, position);
                for (int field = 0; field < row.getFieldCount(); field++) {
                    Block fieldBlock = row.getRawFieldBlock(field);
                    int index = row.getRawIndex();
                    if (fieldBlock.isNull(index) || containsNestedNull(rowType.getFields().get(field).getType(), fieldBlock, index)) {
                        yield true;
                    }
                }
                yield false;
            }
            case MapType mapType -> {
                SqlMap map = mapType.getObject(block, position);
                Block values = map.getRawValueBlock();
                for (int i = 0; i < map.getSize(); i++) {
                    int index = map.getRawOffset() + i;
                    if (values.isNull(index) || containsNestedNull(mapType.getValueType(), values, index)) {
                        yield true;
                    }
                }
                yield false;
            }
            default -> false;
        };
    }

    @Nullable
    private static Boolean invokeEqual(MethodHandle equal, Block left, int leftPosition, Block right, int rightPosition)
    {
        try {
            return (Boolean) equal.invokeExact(left, leftPosition, right, rightPosition);
        }
        catch (Throwable throwable) {
            throwIfUnchecked(throwable);
            throw new RuntimeException(throwable);
        }
    }
}
