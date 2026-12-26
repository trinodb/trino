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
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;

import java.util.function.Consumer;

import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.FLAT;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FLAT_RETURN;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static java.util.Objects.requireNonNull;

public class ChannelSet
{
    private final FlatSet set;

    private ChannelSet(FlatSet set)
    {
        this.set = set;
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
        return set.contains(valueBlock, position);
    }

    public boolean contains(Block valueBlock, int position, long rawHash)
    {
        return set.contains(valueBlock, position, rawHash);
    }

    public static class ChannelSetBuilder
    {
        private final LocalMemoryContext memoryContext;
        private final Consumer<ListenableFuture<Void>> awaitMemory;
        private final FlatSet set;
        private ListenableFuture<Void> memoryFuture;

        public ChannelSetBuilder(Type type, TypeOperators typeOperators, LocalMemoryContext memoryContext)
        {
            // the caller waits for the memory future between pages
            this(type, typeOperators, memoryContext, _ -> {});
        }

        /**
         * @param awaitMemory waits for the reservation of a growth before the set allocates it
         */
        public ChannelSetBuilder(Type type, TypeOperators typeOperators, LocalMemoryContext memoryContext, Consumer<ListenableFuture<Void>> awaitMemory)
        {
            set = new FlatSet(
                    type,
                    typeOperators.getReadValueOperator(type, simpleConvention(FLAT_RETURN, BLOCK_POSITION_NOT_NULL)),
                    typeOperators.getHashCodeOperator(type, simpleConvention(FAIL_ON_NULL, FLAT)),
                    typeOperators.getIdenticalOperator(type, simpleConvention(FAIL_ON_NULL, FLAT, BLOCK_POSITION_NOT_NULL)),
                    typeOperators.getHashCodeOperator(type, simpleConvention(FAIL_ON_NULL, BLOCK_POSITION_NOT_NULL)));
            this.memoryContext = requireNonNull(memoryContext, "memoryContext is null");
            this.awaitMemory = requireNonNull(awaitMemory, "awaitMemory is null");
            memoryFuture = memoryContext.setBytes(set.getEstimatedSize());
        }

        public ListenableFuture<Void> getMemoryFuture()
        {
            return memoryFuture;
        }

        public ChannelSet build()
        {
            return new ChannelSet(set);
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

            ListenableFuture<Void> future = memoryContext.setBytes(set.getEstimatedSize());
            // settling to the retained size does not wait, so keep waiting for a growth the pool has not granted
            if (memoryFuture.isDone()) {
                memoryFuture = future;
            }
        }

        private void updateMemoryReservation()
        {
            // while the set grows, its estimate also counts the tables or chunk it is about to allocate
            long estimatedSize = set.getEstimatedSize();
            boolean growth = estimatedSize > memoryContext.getBytes();
            ListenableFuture<Void> future = memoryContext.setBytes(estimatedSize);
            if (growth) {
                // wait before the set allocates the growth
                memoryFuture = future;
                awaitMemory.accept(memoryFuture);
            }
            else if (memoryFuture.isDone()) {
                // the set calls again once a rehash frees the old tables, which needs no wait
                memoryFuture = future;
            }
        }
    }
}
