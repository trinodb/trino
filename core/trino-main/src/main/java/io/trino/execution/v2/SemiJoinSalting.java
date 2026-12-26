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

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.trino.execution.JoinKeySalting;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.ChannelSet;
import io.trino.operator.ChannelSet.ChannelSetBuilder;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Future;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static com.google.common.util.concurrent.Futures.nonCancellationPropagating;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.trino.execution.JoinKeySalting.ExtractionStatus.TOO_LARGE;
import static io.trino.execution.JoinKeySalting.ExtractionStatus.UNAVAILABLE;
import static io.trino.execution.JoinKeySalting.InstallationStatus.ACCEPTED;
import static io.trino.execution.JoinKeySalting.InstallationStatus.NOT_READY;
import static io.trino.execution.JoinKeySalting.InstallationStatus.REFUSED;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static java.lang.Math.addExact;
import static java.util.Objects.requireNonNull;

/// The salted keys of one semi join. A key only needs to know whether it is in the set, so its
/// rows are the key itself, once, or none. Partitioned semi joins replicate a null and any other
/// row of the filtering source to every task, so what an unmatched key returns is the same everywhere.
final class SemiJoinSalting
        implements JoinKeySalting
{
    private static final Logger log = Logger.get(SemiJoinSalting.class);

    private static final Block TRUE_VALUE = trueValue();

    private final Type keyType;
    private final TypeOperators typeOperators;
    private final SaltedKeyExchange exchange;
    private final ListenableFuture<?> probesFinished;

    // The keys other tasks gave to this one. Read once for each probe batch.
    @Nullable
    private volatile ChannelSet overlay;

    @GuardedBy("this")
    @Nullable
    private ListenableFuture<ChannelSet> build;
    @GuardedBy("this")
    private final List<Block> installed = new ArrayList<>();
    // Charged for every overlay so far, since a driver may still use one it read earlier
    @GuardedBy("this")
    @Nullable
    private LocalMemoryContext memory;
    @GuardedBy("this")
    private boolean ended;

    private static Block trueValue()
    {
        BlockBuilder builder = BOOLEAN.createFixedSizeBlockBuilder(1);
        BOOLEAN.writeBoolean(builder, true);
        return builder.build();
    }

    SemiJoinSalting(Type keyType, TypeOperators typeOperators, SaltedKeyExchange exchange, ListenableFuture<ChannelSet> build, ListenableFuture<?> probesFinished)
    {
        this.keyType = requireNonNull(keyType, "keyType is null");
        this.typeOperators = requireNonNull(typeOperators, "typeOperators is null");
        this.exchange = requireNonNull(exchange, "exchange is null");
        this.build = nonCancellationPropagating(build);
        this.probesFinished = requireNonNull(probesFinished, "probesFinished is null");
    }

    @Override
    public ListenableFuture<ExtractedKey> extractKey(Slice encodedKey, List<Integer> keyOrder, long maxBytes)
    {
        Block key = exchange.decodeKey(encodedKey, keyOrder, ImmutableList.of(keyType))[0];
        if (key.isNull(0)) {
            return immediateFuture(ExtractedKey.extracted(EMPTY_SLICE));
        }
        ListenableFuture<ChannelSet> set;
        synchronized (this) {
            if (ended) {
                return immediateFuture(ExtractedKey.withoutRows(UNAVAILABLE));
            }
            set = build;
        }
        // Withdrawing the request must not cancel the build
        SettableFuture<ExtractedKey> result = SettableFuture.create();
        set.addListener(
                () -> {
                    // No one waits for the answer to a withdrawn request
                    if (!result.isDone()) {
                        result.set(tryExtract(set, key, maxBytes));
                    }
                },
                directExecutor());
        return result;
    }

    // Salting is optional, so a failure does not fail the query. It is an answer, because without one the caller asks again.
    private ExtractedKey tryExtract(ListenableFuture<ChannelSet> build, Block key, long maxBytes)
    {
        try {
            return extract(build, key, maxBytes);
        }
        catch (RuntimeException e) {
            log.warn(e, "Failed to copy a salted key");
            return ExtractedKey.withoutRows(UNAVAILABLE);
        }
    }

    private ExtractedKey extract(ListenableFuture<ChannelSet> build, Block key, long maxBytes)
    {
        // The build adds no more rows once every probe has finished, so its set can lack the key
        if (build.state() != Future.State.SUCCESS || probesFinished.isDone()) {
            return ExtractedKey.withoutRows(UNAVAILABLE);
        }
        if (!build.resultNow().contains(key, 0)) {
            return ExtractedKey.extracted(EMPTY_SLICE);
        }
        if (key.getSizeInBytes() > maxBytes) {
            return ExtractedKey.withoutRows(TOO_LARGE);
        }
        return ExtractedKey.extracted(exchange.serialize(new Page(key)));
    }

    @Override
    public InstallationStatus installKey(Slice rows)
    {
        Page page = exchange.deserialize(rows);
        checkArgument(page.getPositionCount() == 1 && page.getChannelCount() == 1 && !page.getBlock(0).isNull(0), "Installed rows are not one key");
        Block key = page.getBlock(0);
        synchronized (this) {
            if (ended) {
                return REFUSED;
            }
            if (overlay != null && overlay.contains(key, 0)) {
                return ACCEPTED;
            }
            List<Block> keys = new ArrayList<>(installed);
            keys.add(key);
            // Building a set of a few small keys ahead of its charge keeps this from waiting for memory
            ChannelSetBuilder builder = new ChannelSetBuilder(keyType, typeOperators, newSimpleAggregatedMemoryContext().newLocalMemoryContext(SemiJoinSalting.class.getSimpleName()));
            keys.forEach(builder::addAll);
            ChannelSet set = builder.build();
            if (memory == null) {
                memory = exchange.newMemoryContext();
            }
            long bytes = addExact(memory.getBytes(), addExact(set.getEstimatedSizeInBytes(), key.getRetainedSizeInBytes()));
            if (bytes > exchange.maxInstalledBytes()) {
                return REFUSED;
            }
            if (!memory.trySetBytes(bytes)) {
                return NOT_READY;
            }
            installed.add(key);
            overlay = set;
            return ACCEPTED;
        }
    }

    /// Turns the result of the join's own set into the result with the keys of other tasks
    Block addMatches(Block keys, Block matches)
    {
        ChannelSet salted = overlay;
        if (salted == null) {
            return matches;
        }
        int count = keys.getPositionCount();
        if (keys instanceof RunLengthEncodedBlock) {
            return !keys.isNull(0) && salted.contains(keys, 0) ? RunLengthEncodedBlock.create(TRUE_VALUE, count) : matches;
        }
        BlockBuilder result = BOOLEAN.createFixedSizeBlockBuilder(count);
        for (int position = 0; position < count; position++) {
            if (!keys.isNull(position) && salted.contains(keys, position)) {
                BOOLEAN.writeBoolean(result, true);
            }
            else {
                result.append(matches.getUnderlyingValueBlock(), matches.getUnderlyingValuePosition(position));
            }
        }
        return result.build();
    }

    /// No probe driver reads another batch
    void end()
    {
        LocalMemoryContext charged;
        synchronized (this) {
            if (ended) {
                return;
            }
            ended = true;
            overlay = null;
            build = null;
            installed.clear();
            charged = memory;
            memory = null;
        }
        if (charged != null) {
            charged.close();
        }
    }
}
