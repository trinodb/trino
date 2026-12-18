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
import com.google.common.util.concurrent.ListenableFuture;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import jakarta.annotation.Nullable;

import java.lang.invoke.MethodHandle;
import java.util.function.Consumer;

import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.FLAT;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FLAT_RETURN;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.type.TypeUtils.containsTypeWithNaN;
import static java.util.Objects.requireNonNull;

public class ChannelSet
{
    private final FlatSet set;
    @Nullable
    private final MethodHandle equalOperator;

    private ChannelSet(FlatSet set, @Nullable MethodHandle equalOperator)
    {
        this.set = set;
        this.equalOperator = equalOperator;
    }

    public long getEstimatedSizeInBytes()
    {
        return set.getEstimatedSize();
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
        return set.contains(valueBlock, position) && !isNotEqualToItself(valueBlock, position);
    }

    // The set matches values with IS NOT DISTINCT FROM, but IN compares them with =,
    // so a value that is not equal to itself, such as NaN, is not equal to any value in the set
    private boolean isNotEqualToItself(Block valueBlock, int position)
    {
        if (equalOperator == null) {
            return false;
        }
        try {
            Boolean equal = (Boolean) equalOperator.invokeExact(valueBlock, position, valueBlock, position);
            return Boolean.FALSE.equals(equal);
        }
        catch (Throwable throwable) {
            Throwables.throwIfUnchecked(throwable);
            throw new RuntimeException(throwable);
        }
    }

    public static class ChannelSetBuilder
    {
        private final LocalMemoryContext memoryContext;
        private final Consumer<ListenableFuture<Void>> awaitMemory;
        private final FlatSet set;
        @Nullable
        private final MethodHandle equalOperator;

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
            // Only a type that can hold NaN has values that are identical but not equal
            if (containsTypeWithNaN(type)) {
                equalOperator = typeOperators.getEqualOperator(type, simpleConvention(NULLABLE_RETURN, BLOCK_POSITION_NOT_NULL, BLOCK_POSITION_NOT_NULL));
            }
            else {
                equalOperator = null;
            }
            this.memoryContext = requireNonNull(memoryContext, "memoryContext is null");
            this.awaitMemory = requireNonNull(awaitMemory, "awaitMemory is null");
            updateMemoryReservation();
        }

        public ChannelSet build()
        {
            return new ChannelSet(set, equalOperator);
        }

        public void addAll(Block valueBlock)
        {
            if (valueBlock.getPositionCount() == 0) {
                return;
            }

            // passed with each value, so the published set keeps no reference to this builder
            Runnable updateMemoryReservation = this::updateMemoryReservation;
            if (valueBlock instanceof RunLengthEncodedBlock rleBlock) {
                set.add(rleBlock.getValue(), 0, updateMemoryReservation);
            }
            else {
                for (int position = 0; position < valueBlock.getPositionCount(); position++) {
                    set.add(valueBlock, position, updateMemoryReservation);
                }
            }

            updateMemoryReservation();
        }

        private void updateMemoryReservation()
        {
            // while the set grows, its estimate also counts the tables or chunk it is about to allocate
            long estimatedSize = set.getEstimatedSize();
            boolean growth = estimatedSize > memoryContext.getBytes();
            ListenableFuture<Void> future = memoryContext.setBytes(estimatedSize);
            // settling to fewer bytes needs no wait, as after a rehash frees the old tables
            if (growth) {
                awaitMemory.accept(future);
            }
        }
    }
}
