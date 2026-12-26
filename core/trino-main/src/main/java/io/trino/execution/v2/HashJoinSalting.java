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
import io.trino.execution.v2.HashJoinTables.GatherTiles;
import io.trino.execution.v2.join.JoinRowFormat;
import io.trino.execution.v2.join.JoinRowFormat.GatherScratch;
import io.trino.execution.v2.join.ProbeScratch;
import io.trino.execution.v2.join.UnchainedJoinTable;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Queue;
import java.util.function.Consumer;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.trino.execution.JoinKeySalting.ExtractionStatus.TOO_LARGE;
import static io.trino.execution.JoinKeySalting.ExtractionStatus.UNAVAILABLE;
import static io.trino.execution.JoinKeySalting.InstallationStatus.ACCEPTED;
import static io.trino.execution.JoinKeySalting.InstallationStatus.NOT_READY;
import static io.trino.execution.JoinKeySalting.InstallationStatus.REFUSED;
import static io.trino.execution.buffer.PagesSerdeUtil.getSerializedPageUncompressedSizeInBytes;
import static io.trino.execution.v2.SaltedKeyExchange.deserializedBytes;
import static io.trino.execution.v2.join.UnchainedJoinTable.NO_ROW;
import static java.lang.Math.addExact;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.multiplyExact;
import static java.util.Objects.requireNonNull;

/// The salted keys of one hash join. It also decides between the two answers to an empty build:
/// a join that has stopped reading its probe side takes no key, since the rows sent for the key
/// would be dropped, and a join that has taken a key never stops reading.
/// Its lock is a leaf: nothing here takes the join's lock while holding it.
final class HashJoinSalting
        implements JoinKeySalting
{
    private static final Logger log = Logger.get(HashJoinSalting.class);

    private static final int EXTRACTED_TILE_ROWS = 128;

    private final HashJoin join;
    private final SaltedKeyExchange exchange;

    // Read once for each probe batch
    @Nullable
    private volatile SaltedKeyOverlay overlay;
    private volatile boolean extractionRequested;

    @GuardedBy("this")
    private final Queue<ExtractionRequest> extractions = new ArrayDeque<>();
    // Charged until the last probe is done, since a driver may still use an overlay it read earlier
    @GuardedBy("this")
    private final List<InstalledTable> installed = new ArrayList<>();
    // Not reset at the end, since a join that took a key must never stop reading
    @GuardedBy("this")
    private long installedBytes;
    @GuardedBy("this")
    private boolean inputPruned;
    @GuardedBy("this")
    private boolean ended;

    /// Runs a step against a partition's table with the partition pinned, or returns false without
    /// running it if the partition is not in memory. A step must not wait.
    @FunctionalInterface
    interface PinnedSteps
    {
        boolean run(int partition, Consumer<UnchainedJoinTable> step);
    }

    record ExtractionRequest(Block[] key, long maxBytes, SettableFuture<ExtractedKey> result) {}

    private record InstalledTable(UnchainedJoinTable table, LocalMemoryContext memory) {}

    HashJoinSalting(HashJoin join, SaltedKeyExchange exchange)
    {
        this.join = requireNonNull(join, "join is null");
        this.exchange = requireNonNull(exchange, "exchange is null");
    }

    @Nullable
    SaltedKeyOverlay overlay()
    {
        return overlay;
    }

    /// Whether the join may stop reading its probe side because its build is empty. Once true, it stays true.
    synchronized boolean tryPruneInput()
    {
        if (installedBytes > 0) {
            return false;
        }
        inputPruned = true;
        return true;
    }

    @Override
    public ListenableFuture<ExtractedKey> extractKey(Slice key, List<Integer> keyOrder, long maxBytes)
    {
        checkArgument(maxBytes >= 0, "maxBytes is negative");
        Block[] keyBlocks = exchange.decodeKey(key, keyOrder, join.keyTypes());
        if (JoinRowFormat.anyNull(keyBlocks, 0)) {
            return immediateFuture(ExtractedKey.extracted(EMPTY_SLICE));
        }
        SettableFuture<ExtractedKey> result = SettableFuture.create();
        synchronized (this) {
            if (ended) {
                return immediateFuture(ExtractedKey.withoutRows(UNAVAILABLE));
            }
            extractions.add(new ExtractionRequest(keyBlocks, maxBytes, result));
            extractionRequested = true;
        }
        return result;
    }

    /// The next request, which the caller must complete. A withdrawn request is dropped here.
    @Nullable
    ExtractionRequest pollExtraction()
    {
        if (!extractionRequested) {
            return null;
        }
        synchronized (this) {
            ExtractionRequest request = extractions.poll();
            while (request != null && request.result().isDone()) {
                request = extractions.poll();
            }
            extractionRequested = !extractions.isEmpty();
            return request;
        }
    }

    /// Copies the build rows of the requested key, a bounded number in each step. No partition is
    /// pinned between steps, so the partition may leave memory there, and then nobody gets the rows.
    ExtractedKey extract(ExtractionRequest request, PinnedSteps steps, Runnable betweenSteps)
    {
        Block[] key = request.key();
        // A larger key could not be installed in any other task
        long maxBytes = min(request.maxBytes(), exchange.maxInstalledBytes());
        long[] hash = {join.keyHasher().hash(key, 0)};
        int partition = join.partition(key);
        long[] row = {NO_ROW};
        long[] tableRowBytes = new long[1];
        boolean found = steps.run(partition, table -> {
            table.probeBatch(key, new int[] {0}, hash, null, 0, 1, 0, row, new ProbeScratch());
            tableRowBytes[0] = table.retainedSizeInBytes() / max(1, table.rowCount());
        });
        if (!found) {
            return ExtractedKey.withoutRows(UNAVAILABLE);
        }
        if (row[0] == NO_ROW) {
            return ExtractedKey.extracted(EMPTY_SLICE);
        }
        LocalMemoryContext memory = exchange.newMemoryContext();
        try {
            BlockBuilder[] output = blockBuilders(join.outputTypes);
            BlockBuilder[] filter = blockBuilders(join.filterTypes());
            long keyBytes = join.unreadKeyBytes(key);
            GatherTiles tiles = new GatherTiles(EXTRACTED_TILE_ROWS);
            GatherScratch gatherScratch = new GatherScratch();
            long[] tile = new long[EXTRACTED_TILE_ROWS];
            int[] tileRows = new int[1];
            boolean[] copied = new boolean[1];
            int rowCount = 0;
            long bytes = 0;
            while (row[0] != NO_ROW) {
                betweenSteps.run();
                // The size of the next rows is a guess, so a tile only grows step by step
                int limit = min(tiles.rows(maxBytes - bytes), max(1, 2 * tileRows[0]));
                long rowBytes = rowCount == 0 ? tableRowBytes[0] : bytes / rowCount;
                if (!memory.trySetBytes(copyBytes(output, filter, multiplyExact(rowBytes, (long) limit)))) {
                    return ExtractedKey.withoutRows(UNAVAILABLE);
                }
                boolean resident = steps.run(partition, table -> copied[0] = tryCopy(() -> {
                    int count = 0;
                    while (count < limit && row[0] != NO_ROW) {
                        tile[count] = row[0];
                        count++;
                        row[0] = table.next(row[0]);
                    }
                    if (output.length > 0) {
                        table.appendOutput(tile, 0, count, output, gatherScratch);
                    }
                    if (filter.length > 0) {
                        table.appendFilter(tile, 0, count, filter, gatherScratch);
                    }
                    tileRows[0] = count;
                }));
                if (!resident || !copied[0]) {
                    return ExtractedKey.withoutRows(UNAVAILABLE);
                }
                rowCount += tileRows[0];
                long previousBytes = bytes;
                bytes = addExact(logicalBytes(output), addExact(logicalBytes(filter), multiplyExact(keyBytes, (long) rowCount)));
                tiles.gathered(bytes - previousBytes, tileRows[0]);
                if (bytes > maxBytes) {
                    return ExtractedKey.withoutRows(TOO_LARGE);
                }
            }
            if (!memory.trySetBytes(copyBytes(output, filter, 0))) {
                return ExtractedKey.withoutRows(UNAVAILABLE);
            }
            int rows = rowCount;
            Slice[] page = new Slice[1];
            if (!tryCopy(() -> page[0] = exchange.serialize(join.keyRows(rows, buildBlocks(output), buildBlocks(filter), key)))) {
                return ExtractedKey.withoutRows(UNAVAILABLE);
            }
            return ExtractedKey.extracted(page[0]);
        }
        finally {
            memory.close();
        }
    }

    // Salting is optional, so rows that cannot be copied, such as too many for one block, do not
    // fail the query. The copy must not wait, since this would also hide that the query has ended.
    private static boolean tryCopy(Runnable copy)
    {
        try {
            copy.run();
            return true;
        }
        catch (RuntimeException e) {
            log.warn(e, "Failed to copy the build rows of a salted key");
            return false;
        }
    }

    // The rows so far and the next ones, and as much again for the growth of the blocks or for the serialized page
    private static long copyBytes(BlockBuilder[] output, BlockBuilder[] filter, long nextRowsBytes)
    {
        long bytes = nextRowsBytes;
        for (BlockBuilder builder : output) {
            bytes = addExact(bytes, builder.getRetainedSizeInBytes());
        }
        for (BlockBuilder builder : filter) {
            bytes = addExact(bytes, builder.getRetainedSizeInBytes());
        }
        return multiplyExact(2, bytes);
    }

    private static long logicalBytes(BlockBuilder[] builders)
    {
        long bytes = 0;
        for (BlockBuilder builder : builders) {
            bytes = addExact(bytes, builder.getSizeInBytes());
        }
        return bytes;
    }

    private static BlockBuilder[] blockBuilders(List<Type> types)
    {
        return types.stream().map(type -> type.createBlockBuilder(null, 1)).toArray(BlockBuilder[]::new);
    }

    private static Block[] buildBlocks(BlockBuilder[] builders)
    {
        return Arrays.stream(builders).map(BlockBuilder::build).toArray(Block[]::new);
    }

    @Override
    public InstallationStatus installKey(Slice rows)
    {
        if (getSerializedPageUncompressedSizeInBytes(rows) > exchange.maxInstalledBytes()) {
            return REFUSED;
        }
        synchronized (this) {
            if (ended || inputPruned) {
                return REFUSED;
            }
        }
        LocalMemoryContext memory = exchange.newMemoryContext();
        UnchainedJoinTable table = null;
        boolean owned = false;
        try {
            long pageBytes = deserializedBytes(rows);
            if (!memory.trySetBytes(pageBytes)) {
                return NOT_READY;
            }
            Page page = join.tableInput(exchange.deserialize(rows));
            Block[] keyBlocks = join.keyBlocks(page);
            checkArgument(page.getPositionCount() > 0 && !JoinRowFormat.anyNull(keyBlocks, 0), "Installed rows have no key");
            long hash = join.keyHasher().hash(keyBlocks, 0);
            UnchainedJoinTable.Builder builder = join.newBuilder();
            if (!memory.trySetBytes(addExact(pageBytes, addExact(builder.retainedSizeInBytes(), builder.bytesToAdd(page))))) {
                return NOT_READY;
            }
            builder.addPage(page);
            if (!memory.trySetBytes(addExact(pageBytes, builder.finalizePeakBytes(false)))) {
                return NOT_READY;
            }
            table = builder.build(false);
            long tableBytes = table.retainedSizeInBytes();
            if (!memory.trySetBytes(tableBytes)) {
                return NOT_READY;
            }
            synchronized (this) {
                if (ended || inputPruned) {
                    return REFUSED;
                }
                SaltedKeyOverlay current = overlay;
                if (current != null && current.contains(keyBlocks, 0)) {
                    return ACCEPTED;
                }
                if (addExact(installedBytes, tableBytes) > exchange.maxInstalledBytes()) {
                    return REFUSED;
                }
                installedBytes += tableBytes;
                installed.add(new InstalledTable(table, memory));
                owned = true;
                overlay = (current == null ? new SaltedKeyOverlay(join.keyHasher()) : current).with(hash, table);
                return ACCEPTED;
            }
        }
        finally {
            if (!owned) {
                if (table != null) {
                    table.release();
                }
                memory.close();
            }
        }
    }

    /// No probe driver reads another batch
    void end()
    {
        List<ExtractionRequest> unanswered;
        List<InstalledTable> tables;
        synchronized (this) {
            if (ended) {
                return;
            }
            ended = true;
            unanswered = ImmutableList.copyOf(extractions);
            extractions.clear();
            extractionRequested = false;
            tables = ImmutableList.copyOf(installed);
            installed.clear();
            overlay = null;
        }
        unanswered.forEach(request -> request.result().set(ExtractedKey.withoutRows(UNAVAILABLE)));
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            for (InstalledTable entry : tables) {
                closer.register(entry.memory()::close);
                closer.register(entry.table()::release);
            }
        }
    }
}
