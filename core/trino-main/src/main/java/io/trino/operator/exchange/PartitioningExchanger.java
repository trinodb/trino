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
package io.trino.operator.exchange;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import io.trino.annotation.NotThreadSafe;
import io.trino.operator.PartitionFunction;
import io.trino.operator.exchange.LocalExchange.HashCarry;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import it.unimi.dsi.fastutil.ints.IntArrayList;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.util.Objects.requireNonNull;

@NotThreadSafe
class PartitioningExchanger
        implements LocalExchanger
{
    private final List<Consumer<Page>> buffers;
    private final LocalExchangeMemoryManager memoryManager;
    private final Function<Page, Page> partitionedPagePreparer;
    private final PartitionFunction partitionFunction;
    private final HashCarry hashCarry;
    private final boolean skipSingleKeyDictionary;
    private final int[] partitionChannels;
    private final IntArrayList[] partitionAssignments;
    private int[] partitions = new int[0];
    private long[] rawHashes = new long[0];

    public PartitioningExchanger(
            List<Consumer<Page>> partitions,
            LocalExchangeMemoryManager memoryManager,
            Function<Page, Page> partitionPagePreparer,
            PartitionFunction partitionFunction,
            HashCarry hashCarry,
            boolean skipSingleKeyDictionary,
            int[] partitionChannels)
    {
        this.buffers = ImmutableList.copyOf(requireNonNull(partitions, "partitions is null"));
        this.memoryManager = requireNonNull(memoryManager, "memoryManager is null");
        this.partitionedPagePreparer = requireNonNull(partitionPagePreparer, "partitionPagePreparer is null");
        this.partitionFunction = requireNonNull(partitionFunction, "partitionFunction is null");
        this.hashCarry = requireNonNull(hashCarry, "hashCarry is null");
        checkArgument(hashCarry == HashCarry.NONE || partitionFunction instanceof LocalPartitionGenerator, "Only system partitioning can carry the partition hashes");
        this.skipSingleKeyDictionary = skipSingleKeyDictionary;
        this.partitionChannels = partitionChannels.clone();

        partitionAssignments = new IntArrayList[partitions.size()];
        for (int i = 0; i < partitionAssignments.length; i++) {
            partitionAssignments[i] = new IntArrayList();
        }
    }

    @Override
    public void accept(Page page)
    {
        Page partitionPage = partitionedPagePreparer.apply(page);
        // assign each row to a partition. The assignments lists are all expected to cleared by the previous iterations
        if (partitions.length < partitionPage.getPositionCount()) {
            partitions = new int[partitionPage.getPositionCount()];
        }
        if (hashCarry == HashCarry.NONE) {
            partitionFunction.getPartitions(partitionPage, 0, partitionPage.getPositionCount(), partitions);
        }
        else {
            if (rawHashes.length < partitionPage.getPositionCount()) {
                rawHashes = new long[partitionPage.getPositionCount()];
            }
            ((LocalPartitionGenerator) partitionFunction).getPartitions(partitionPage, 0, partitionPage.getPositionCount(), partitions, rawHashes);
        }
        for (int position = 0; position < partitionPage.getPositionCount(); position++) {
            partitionAssignments[partitions[position]].add(position);
        }

        // build a page for each partition
        for (int partition = 0; partition < partitionAssignments.length; partition++) {
            IntArrayList positionsList = partitionAssignments[partition];
            int partitionSize = positionsList.size();
            if (partitionSize == 0) {
                continue;
            }
            // clear the assigned positions list size for the next iteration to start empty. This
            // only resets the size() to 0 which controls the index where subsequent calls to add()
            // will store new values, but does not modify the positions array
            int[] positions = positionsList.elements();
            positionsList.clear();

            Page pageSplit;
            if (partitionSize == page.getPositionCount()) {
                // whole input page will go to this partition, compact the input page avoid over-retaining memory and to
                // match the behavior of sub-partitioned pages that copy positions out
                page.compact();
                pageSplit = page;
            }
            else {
                pageSplit = page.copyPositions(positions, 0, partitionSize);
            }
            if (hashCarry != HashCarry.NONE) {
                pageSplit = pageSplit.appendColumn(carriedHashBlock(pageSplit, positions, partitionSize == page.getPositionCount()));
            }
            memoryManager.updateMemoryUsage(pageSplit.getRetainedSizeInBytes());
            buffers.get(partition).accept(pageSplit);
        }
    }

    private Block carriedHashBlock(Page pageSplit, int[] positions, boolean wholePage)
    {
        int positionCount = pageSplit.getPositionCount();
        if (isHashUnused(pageSplit)) {
            // null marks hashes the consumer does not read, so the marker is never taken for a hash
            return RunLengthEncodedBlock.create(BIGINT, null, positionCount);
        }

        // the raw hashes array is reused for the next page, so each queued page gets its own copy
        long[] hashes;
        if (wholePage) {
            hashes = Arrays.copyOf(rawHashes, positionCount);
        }
        else {
            hashes = new long[positionCount];
            for (int i = 0; i < positionCount; i++) {
                hashes[i] = rawHashes[positions[i]];
            }
        }
        return new LongArrayBlock(positionCount, Optional.empty(), hashes);
    }

    private boolean isHashUnused(Page pageSplit)
    {
        return switch (hashCarry) {
            case NONE, JOIN_BUILD -> false;
            case AGGREGATION -> isRunLengthEncoded(pageSplit) ||
                    (skipSingleKeyDictionary && pageSplit.getBlock(partitionChannels[0]) instanceof DictionaryBlock);
        };
    }

    private boolean isRunLengthEncoded(Page pageSplit)
    {
        for (int channel : partitionChannels) {
            if (!(pageSplit.getBlock(channel) instanceof RunLengthEncodedBlock)) {
                return false;
            }
        }
        return true;
    }

    @Override
    public ListenableFuture<Void> waitForWriting()
    {
        return memoryManager.getNotFullFuture();
    }
}
