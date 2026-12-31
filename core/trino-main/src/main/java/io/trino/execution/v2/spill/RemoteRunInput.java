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

import com.google.common.io.Closer;
import io.trino.execution.v2.spill.SpillBufferPool.Lease;
import io.trino.spi.QueryId;
import io.trino.spi.TrinoException;
import io.trino.spi.spill.SpillObjectInput;
import io.trino.spi.spill.SpillObjectStore;
import jakarta.annotation.Nullable;

import java.io.IOException;
import java.nio.ByteBuffer;

import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static java.lang.Math.max;
import static java.util.Objects.requireNonNull;

/// Reads a run in remote storage, directly or through the block cache. The
/// lease pays for buffers of the reader and of the store's client, and is given
/// back when this is closed.
final class RemoteRunInput
        implements SpillRunInput
{
    private final SpillObjectStore store;
    private final RemoteBlockCache blockCache;
    private final TieredSpillStats stats;
    private final RemoteLocation remote;
    private final QueryId queryId;
    private final Lease lease;
    private final boolean cached;
    // Opened by the first read, because opening may use the network.
    @Nullable
    private SpillObjectInput input;
    // The furthest this has read into the run.
    private long endOffset;

    RemoteRunInput(SpillObjectStore store, RemoteBlockCache blockCache, TieredSpillStats stats, RemoteLocation remote, QueryId queryId, Lease lease, boolean cached)
    {
        this.store = requireNonNull(store, "store is null");
        this.blockCache = requireNonNull(blockCache, "blockCache is null");
        this.stats = requireNonNull(stats, "stats is null");
        this.remote = requireNonNull(remote, "remote is null");
        this.queryId = requireNonNull(queryId, "queryId is null");
        this.lease = requireNonNull(lease, "lease is null");
        this.cached = cached;
    }

    @Override
    public int read(long runOffset, ByteBuffer destination)
    {
        long position = remote.offset() + runOffset;
        int length = destination.remaining();
        if (cached) {
            length = blockCache.read(remote.object().key(), remote.object().length(), position, destination, queryId, this::readFully);
        }
        else {
            readFully(position, destination);
        }
        endOffset = max(endOffset, runOffset + length);
        return length;
    }

    /// Once this is closed, drop the blocks that it may have used for the bytes from `runOffset`.
    void dropCachedBlocks(long runOffset)
    {
        blockCache.dropBlocks(remote.object().key(), remote.offset() + runOffset, remote.offset() + endOffset);
    }

    private void readFully(long position, ByteBuffer destination)
    {
        int length = destination.remaining();
        try {
            if (input == null) {
                input = store.openObject(remote.object().key(), remote.object().length());
            }
            input.readFully(position, destination.array(), destination.arrayOffset() + destination.position(), length);
        }
        catch (IOException e) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to read spill from remote storage", e);
        }
        destination.position(destination.position() + length);
        stats.recordRemoteRead(length);
    }

    @Override
    public void close()
    {
        try (Closer closer = Closer.create()) {
            closer.register(lease::close);
            if (input != null) {
                closer.register(input);
            }
        }
        catch (IOException e) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to close spill in remote storage", e);
        }
    }
}
