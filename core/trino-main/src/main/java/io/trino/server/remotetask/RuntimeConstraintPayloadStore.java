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
package io.trino.server.remotetask;

import com.google.common.annotations.VisibleForTesting;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import com.google.inject.Inject;
import io.airlift.slice.Slice;
import io.trino.execution.LocationFactory;
import io.trino.spi.QueryId;
import io.trino.sql.planner.runtimeconstraint.EncodedPartitionedBloomPayload;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPayload;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshot;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintSnapshotReference;
import org.weakref.jmx.Managed;

import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintPublicationState.FINAL;
import static java.util.Objects.requireNonNull;

/// The binary payloads of the FINAL runtime constraint snapshots the coordinator sends to tasks, which the tasks fetch
/// rather than receive in their task updates.
///
/// The coordinator encodes a union once, as it publishes it, into one immutable buffer that every task consuming any of the
/// union's snapshots fetches, and the store counts each buffer it holds once. It holds payloads only for a registered query,
/// and releases all of them when the query is removed, so a task fetching one afterwards finds it gone.
@ThreadSafe
public class RuntimeConstraintPayloadStore
{
    private final LocationFactory locationFactory;
    private final ConcurrentMap<QueryId, QueryPayloads> queries = new ConcurrentHashMap<>();
    private final AtomicLong totalRetainedSizeInBytes = new AtomicLong();

    @Inject
    public RuntimeConstraintPayloadStore(LocationFactory locationFactory)
    {
        this.locationFactory = requireNonNull(locationFactory, "locationFactory is null");
    }

    /// Lets the query publish payloads until it is removed.
    public void registerQuery(QueryId queryId)
    {
        queries.computeIfAbsent(requireNonNull(queryId, "queryId is null"), QueryPayloads::new);
    }

    /// Releases every payload of the query once it finishes, fails, or is canceled.
    public void removeQuery(QueryId queryId)
    {
        QueryPayloads payloads = queries.remove(requireNonNull(queryId, "queryId is null"));
        if (payloads != null) {
            payloads.release();
        }
    }

    /// Returns the reference from which tasks fetch the payload of a FINAL snapshot. Returns empty when the query is not
    /// registered, the payload has no binary form, or the store holds the snapshot's version from another generation, so
    /// the caller sends the snapshot disabled instead.
    public Optional<RuntimeConstraintSnapshotReference> publish(QueryId queryId, RuntimeConstraintSnapshot snapshot)
    {
        requireNonNull(queryId, "queryId is null");
        checkArgument(snapshot.state() == FINAL, "snapshot is not final: %s", snapshot);
        QueryPayloads payloads = queries.get(queryId);
        if (payloads == null) {
            return Optional.empty();
        }
        return payloads.publish(snapshot);
    }

    /// The encoded payload of a published snapshot, or empty once its query is removed.
    public Optional<Slice> getPayload(QueryId queryId, RuntimeConstraintId constraintId, long version)
    {
        return Optional.ofNullable(queries.get(requireNonNull(queryId, "queryId is null")))
                .flatMap(payloads -> payloads.getPayload(new PayloadKey(constraintId, version)));
    }

    /// The form in which the coordinator holds a payload it publishes: the binary form of a Bloom filter, which the store
    /// serves as it is. Any other payload has no binary form, so the store serves none of its snapshots.
    public static RuntimeConstraintPayload publishedForm(RuntimeConstraintPayload payload)
    {
        if (payload instanceof PartitionedBloomPayload bloom) {
            return new EncodedPartitionedBloomPayload(bloom.encode());
        }
        return payload;
    }

    @VisibleForTesting
    long getRetainedSizeInBytes(QueryId queryId)
    {
        return Optional.ofNullable(queries.get(requireNonNull(queryId, "queryId is null")))
                .map(QueryPayloads::getRetainedSizeInBytes)
                .orElse(0L);
    }

    @Managed
    public long getRetainedSizeInBytes()
    {
        return totalRetainedSizeInBytes.get();
    }

    private record PayloadKey(RuntimeConstraintId constraintId, long version)
    {
        private PayloadKey
        {
            requireNonNull(constraintId, "constraintId is null");
        }
    }

    private record EncodedPayload(RuntimeConstraintSnapshotReference reference, Slice encoded)
    {
        private EncodedPayload
        {
            requireNonNull(reference, "reference is null");
            requireNonNull(encoded, "encoded is null");
        }
    }

    private class QueryPayloads
    {
        private final QueryId queryId;
        @GuardedBy("this")
        private final Map<PayloadKey, EncodedPayload> payloads = new HashMap<>();
        // the published payloads the snapshots share, each counted once
        @GuardedBy("this")
        private final Set<EncodedPartitionedBloomPayload> published = Collections.newSetFromMap(new IdentityHashMap<>());
        @GuardedBy("this")
        private long retainedSizeInBytes;
        @GuardedBy("this")
        private boolean released;

        private QueryPayloads(QueryId queryId)
        {
            this.queryId = requireNonNull(queryId, "queryId is null");
        }

        public synchronized Optional<RuntimeConstraintSnapshotReference> publish(RuntimeConstraintSnapshot snapshot)
        {
            if (released) {
                return Optional.empty();
            }
            PayloadKey key = new PayloadKey(snapshot.constraintId(), snapshot.version());
            EncodedPayload payload = payloads.get(key);
            if (payload == null) {
                if (!(snapshot.payload().orElseThrow() instanceof EncodedPartitionedBloomPayload bloom)) {
                    return Optional.empty();
                }
                Slice encoded = bloom.encoded();
                RuntimeConstraintSnapshotReference reference = RuntimeConstraintSnapshotReference.finalSnapshot(
                        snapshot.constraintId(),
                        snapshot.generation(),
                        snapshot.version(),
                        locationFactory.createLocalRuntimeConstraintPayloadLocation(queryId, snapshot.constraintId(), snapshot.version()),
                        encoded.length());
                payload = new EncodedPayload(reference, encoded);
                payloads.put(key, payload);
                if (published.add(bloom)) {
                    retainedSizeInBytes += encoded.getRetainedSize();
                    totalRetainedSizeInBytes.addAndGet(encoded.getRetainedSize());
                }
            }
            if (payload.reference().generation() != snapshot.generation()) {
                // a query without retries has one generation, but a conflict lets every row pass rather than fail the task
                return Optional.empty();
            }
            return Optional.of(payload.reference());
        }

        public synchronized Optional<Slice> getPayload(PayloadKey key)
        {
            return Optional.ofNullable(payloads.get(key)).map(EncodedPayload::encoded);
        }

        public synchronized long getRetainedSizeInBytes()
        {
            return retainedSizeInBytes;
        }

        public synchronized void release()
        {
            released = true;
            payloads.clear();
            published.clear();
            totalRetainedSizeInBytes.addAndGet(-retainedSizeInBytes);
            retainedSizeInBytes = 0;
        }
    }
}
