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

import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.units.DataSize;
import io.trino.spi.QueryId;
import io.trino.spi.UncheckedCloseable;
import org.weakref.jmx.Managed;

import java.util.HashMap;
import java.util.Map;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.airlift.units.DataSize.succinctBytes;
import static io.trino.ExceededSpillLimitException.exceededPerQueryRemoteLimit;
import static io.trino.ExceededSpillLimitException.exceededRemoteLimit;
import static java.util.Objects.requireNonNull;

/// The bytes this worker keeps in remote storage, limited per node and per query.
@ThreadSafe
public final class RemoteSpillTracker
{
    private final long maxBytes;
    private final long queryMaxBytes;

    @GuardedBy("this")
    private long currentBytes;
    // Only queries that have bytes, so nothing needs to tell the tracker that a query ended.
    @GuardedBy("this")
    private final Map<QueryId, Long> queryBytes = new HashMap<>();

    RemoteSpillTracker(DataSize maxSize, DataSize queryMaxSize)
    {
        this.maxBytes = maxSize.toBytes();
        this.queryMaxBytes = queryMaxSize.toBytes();
    }

    @Managed
    public synchronized long getCurrentBytes()
    {
        return currentBytes;
    }

    @Managed
    public long getMaxBytes()
    {
        return maxBytes;
    }

    Charge newCharge(QueryId queryId)
    {
        return new Charge(queryId);
    }

    /// Bytes that are, or are about to be, in remote storage. Closing the charge
    /// releases exactly what it holds, once.
    @ThreadSafe
    final class Charge
            implements UncheckedCloseable
    {
        private final QueryId queryId;
        @GuardedBy("RemoteSpillTracker.this")
        private long chargedBytes;
        @GuardedBy("RemoteSpillTracker.this")
        private boolean closed;

        private Charge(QueryId queryId)
        {
            this.queryId = requireNonNull(queryId, "queryId is null");
        }

        /// Charge the bytes, or throw without charging any of them when they pass a limit.
        void add(long bytes)
        {
            synchronized (RemoteSpillTracker.this) {
                if (tryAdd(bytes)) {
                    return;
                }
                if (exceedsNodeLimit(bytes)) {
                    throw exceededRemoteLimit(succinctBytes(maxBytes));
                }
                throw exceededPerQueryRemoteLimit(succinctBytes(queryMaxBytes));
            }
        }

        boolean tryAdd(long bytes)
        {
            checkArgument(bytes >= 0, "bytes is negative: %s", bytes);
            synchronized (RemoteSpillTracker.this) {
                checkState(!closed, "Charge is already released");
                long query = queryBytes.getOrDefault(queryId, 0L);
                if (exceedsNodeLimit(bytes) || bytes > queryMaxBytes - query) {
                    return false;
                }
                if (bytes > 0) {
                    currentBytes += bytes;
                    queryBytes.put(queryId, query + bytes);
                    chargedBytes += bytes;
                }
                return true;
            }
        }

        long bytes()
        {
            synchronized (RemoteSpillTracker.this) {
                return chargedBytes;
            }
        }

        /// Hand part of this charge to another one of the same query.
        void moveTo(Charge target, long bytes)
        {
            synchronized (RemoteSpillTracker.this) {
                checkState(!closed && !target.closed, "Charge is already released");
                checkArgument(target.queryId.equals(queryId), "Charge is for another query");
                checkArgument(bytes >= 0 && bytes <= chargedBytes, "Cannot move %s of %s bytes", bytes, chargedBytes);
                chargedBytes -= bytes;
                target.chargedBytes += bytes;
            }
        }

        @GuardedBy("RemoteSpillTracker.this")
        private boolean exceedsNodeLimit(long bytes)
        {
            return bytes > maxBytes - currentBytes;
        }

        @Override
        public void close()
        {
            synchronized (RemoteSpillTracker.this) {
                if (closed) {
                    return;
                }
                closed = true;
                if (chargedBytes == 0) {
                    return;
                }
                currentBytes -= chargedBytes;
                long remaining = queryBytes.get(queryId) - chargedBytes;
                if (remaining == 0) {
                    queryBytes.remove(queryId);
                }
                else {
                    queryBytes.put(queryId, remaining);
                }
                chargedBytes = 0;
            }
        }
    }
}
