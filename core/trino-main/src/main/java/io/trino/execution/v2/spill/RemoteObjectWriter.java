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
package io.trino.execution.v2.spill;

import io.airlift.log.Logger;
import io.airlift.slice.XxHash64;
import io.trino.spi.QueryId;
import io.trino.spi.TrinoException;
import io.trino.spi.spill.SpillObjectOutput;
import io.trino.spi.spill.SpillObjectStore;
import jakarta.annotation.Nullable;

import java.io.IOException;

import static com.google.common.base.Preconditions.checkState;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static java.util.Objects.requireNonNull;

/// Writes one object and answers for its charge. The writer ends in [#commit],
/// after which the object holds the charge, or in [#abandon], which leaves
/// neither behind. One that wrote nothing also ends when someone else takes over
/// its [#charge]. The caller charges bytes before writing them, from any thread.
/// The other calls must not overlap, and may block on the network.
final class RemoteObjectWriter
{
    private static final Logger log = Logger.get(RemoteObjectWriter.class);

    private final SpillObjectStore store;
    private final SpillObjectDeleter deleter;
    private final RemoteBlockCache blockCache;
    private final TieredSpillStats stats;
    private final String key;
    private final RemoteSpillTracker.Charge charge;

    @Nullable
    private SpillObjectOutput output;
    private long writtenBytes;
    private boolean commitStarted;

    private RemoteObjectWriter(SpillObjectStore store, SpillObjectDeleter deleter, RemoteBlockCache blockCache, TieredSpillStats stats, String key, RemoteSpillTracker.Charge charge)
    {
        this.store = store;
        this.deleter = deleter;
        this.blockCache = blockCache;
        this.stats = stats;
        this.key = key;
        this.charge = charge;
    }

    RemoteSpillTracker.Charge charge()
    {
        return charge;
    }

    /// Whether the storage knows of the object, so abandoning it takes a request.
    boolean isStarted()
    {
        return output != null;
    }

    long writtenBytes()
    {
        return writtenBytes;
    }

    void write(byte[] bytes, int offset, int length)
    {
        try {
            start().write(bytes, offset, length);
        }
        catch (IOException e) {
            throw writeFailure(e);
        }
        writtenBytes += length;
        stats.recordRemoteWrite(length);
    }

    /// Returns the object with one reference for each of `runs` runs.
    RemoteObject commit(int runs)
    {
        try {
            SpillObjectOutput started = start();
            commitStarted = true;
            started.close();
        }
        catch (IOException e) {
            throw writeFailure(e);
        }
        return RemoteObject.written(key, writtenBytes, runs, charge, deleter, blockCache);
    }

    /// Give up an object that is not committed. Never throws. The charge is
    /// released first, because the abort goes over the network, and nobody should
    /// fail at a limit meanwhile. A failed commit may have created the object. That
    /// object goes uncounted until it is deleted, so that whoever writes the bytes
    /// again does not pay for them twice.
    void abandon()
    {
        charge.close();
        try {
            if (output != null) {
                output.abort();
            }
        }
        catch (Throwable e) {
            log.warn(e, "Failed to abort spill object %s", key);
        }
        if (commitStarted) {
            deleter.delete(key, null);
        }
    }

    private SpillObjectOutput start()
            throws IOException
    {
        checkState(!commitStarted, "Object is already committed");
        if (output == null) {
            output = store.createObject(key);
        }
        return output;
    }

    private TrinoException writeFailure(IOException cause)
    {
        stats.recordRemoteWriteFailure();
        return new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to write spill to remote storage", cause);
    }

    static final class Factory
    {
        private final SpillObjectStore store;
        private final String cluster;
        private final RemoteSpillTracker tracker;
        private final SpillObjectDeleter deleter;
        private final RemoteBlockCache blockCache;
        private final TieredSpillStats stats;

        Factory(SpillObjectStore store, String cluster, RemoteSpillTracker tracker, SpillObjectDeleter deleter, RemoteBlockCache blockCache, TieredSpillStats stats)
        {
            this.store = requireNonNull(store, "store is null");
            this.cluster = requireNonNull(cluster, "cluster is null");
            this.tracker = requireNonNull(tracker, "tracker is null");
            this.deleter = requireNonNull(deleter, "deleter is null");
            this.blockCache = requireNonNull(blockCache, "blockCache is null");
            this.stats = requireNonNull(stats, "stats is null");
        }

        /// Prepare an object without telling the storage yet. The object id must
        /// not have been used for any object before.
        RemoteObjectWriter create(QueryId queryId, String objectId)
        {
            // Object storage throttles by key prefix, so the hash spreads a query's objects out.
            long hash = XxHash64.hash(utf8Slice(queryId + ":" + objectId)) & 0xFFFF;
            String key = "%04x/%s/%s/%s.bin".formatted(hash, cluster, queryId, objectId);
            return new RemoteObjectWriter(store, deleter, blockCache, stats, key, tracker.newCharge(queryId));
        }
    }
}
