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
package io.trino.memory;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.AbstractFuture;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.units.DataSize;
import io.trino.execution.TaskId;
import io.trino.spi.QueryId;
import io.trino.spi.memory.MemoryAllocation;
import io.trino.spi.memory.MemoryPoolInfo;
import jakarta.annotation.Nullable;
import org.weakref.jmx.Managed;

import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Supplier;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.operator.Operator.NOT_BLOCKED;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;

public class MemoryPool
{
    private final long maxBytes;

    @GuardedBy("this")
    private long reservedBytes;
    @GuardedBy("this")
    private long reservedRevocableBytes;

    @Nullable
    @GuardedBy("this")
    private NonCancellableMemoryFuture<Void> future;

    // TODO: It would be better if we just tracked QueryContexts, but their lifecycle is managed by a weak reference, so we can't do that
    // It is guarded for updates by this, but can be read without holding a lock
    private final Map<QueryId, Long> queryMemoryReservations = new ConcurrentHashMap<>();

    // This map keeps track of all the tagged allocations, e.g., query-1 -> ['TableScanOperator': 10MB, 'LazyOutputBuffer': 5MB, ...]
    @GuardedBy("this")
    private final Map<QueryId, Map<String, Long>> taggedMemoryAllocations = new HashMap<>();

    @GuardedBy("this")
    private final Map<TaskId, Long> taskMemoryReservations = new HashMap<>();

    @GuardedBy("this")
    private final Map<TaskId, Long> taskRevocableMemoryReservations = new HashMap<>();

    private final List<MemoryPoolListener> listeners = new CopyOnWriteArrayList<>();

    // Pull-only tag providers registered by V2 query budgets; never touched on reserve/tryReserve/free.
    private final Map<QueryId, CopyOnWriteArrayList<TagProviderRef>> tagProviders = new ConcurrentHashMap<>();
    private final ReferenceQueue<Supplier<Map<String, Long>>> tagProviderQueue = new ReferenceQueue<>();

    public MemoryPool(DataSize size)
    {
        requireNonNull(size, "size is null");
        maxBytes = size.toBytes();
    }

    public MemoryPoolInfo getInfo()
    {
        Map<QueryId, Map<String, Long>> providerSnapshots = snapshotAllTagProviders();
        return getInfo(providerSnapshots);
    }

    private synchronized MemoryPoolInfo getInfo(Map<QueryId, Map<String, Long>> providerSnapshots)
    {
        Map<QueryId, List<MemoryAllocation>> memoryAllocations = new HashMap<>();
        mergeAllTagsLocked(providerSnapshots).forEach((queryId, tags) -> {
            List<MemoryAllocation> allocations = new ArrayList<>(tags.size());
            tags.forEach((tag, allocation) -> allocations.add(new MemoryAllocation(tag, allocation)));
            memoryAllocations.put(queryId, allocations);
        });

        Map<String, Long> stringKeyedTaskMemoryReservations = taskMemoryReservations.entrySet().stream()
                .collect(toImmutableMap(
                        entry -> entry.getKey().toString(),
                        Entry::getValue));

        Map<String, Long> stringKeyedTaskRevocableMemoryReservations = taskRevocableMemoryReservations.entrySet().stream()
                .collect(toImmutableMap(
                        entry -> entry.getKey().toString(),
                        Entry::getValue));

        return new MemoryPoolInfo(
                maxBytes,
                reservedBytes,
                reservedRevocableBytes,
                ImmutableMap.copyOf(queryMemoryReservations),
                memoryAllocations,
                stringKeyedTaskMemoryReservations,
                stringKeyedTaskRevocableMemoryReservations);
    }

    /**
     * Adds a provider of memory tags for {@code queryId}, merged into the query's tagged allocations
     * on demand. The pool references the provider weakly and drops it once it is no longer reachable,
     * so the caller keeps it alive for as long as its tags should be reported.
     */
    public void registerTagProvider(QueryId queryId, Supplier<Map<String, Long>> provider)
    {
        requireNonNull(queryId, "queryId is null");
        requireNonNull(provider, "provider is null");
        drainClearedTagProviders();
        TagProviderRef ref = new TagProviderRef(queryId, provider, tagProviderQueue);
        tagProviders.compute(queryId, (_, existing) -> {
            CopyOnWriteArrayList<TagProviderRef> list = existing == null ? new CopyOnWriteArrayList<>() : existing;
            list.add(ref);
            return list;
        });
    }

    public void addListener(MemoryPoolListener listener)
    {
        listeners.add(requireNonNull(listener, "listener cannot be null"));
    }

    public void removeListener(MemoryPoolListener listener)
    {
        listeners.remove(requireNonNull(listener, "listener cannot be null"));
    }

    /**
     * Reserves the given number of bytes. Caller should wait on the returned future, before allocating more memory.
     */
    public ListenableFuture<Void> reserve(TaskId taskId, String allocationTag, long bytes)
    {
        return reserveInternal(taskId, allocationTag, bytes, true);
    }

    /**
     * Reserves the given number of bytes without updating per-tag maps.
     */
    public ListenableFuture<Void> reserve(TaskId taskId, long bytes)
    {
        requireNonNull(taskId, "taskId is null");
        return reserveInternal(taskId, null, bytes, false);
    }

    private ListenableFuture<Void> reserveInternal(TaskId taskId, @Nullable String allocationTag, long bytes, boolean tagged)
    {
        checkArgument(bytes >= 0, "'%s' is negative", bytes);
        ListenableFuture<Void> result;
        synchronized (this) {
            if (bytes != 0) {
                QueryId queryId = taskId.queryId();
                queryMemoryReservations.merge(queryId, bytes, Long::sum);
                if (tagged) {
                    updateTaggedMemoryAllocations(queryId, allocationTag, bytes);
                }
                taskMemoryReservations.merge(taskId, bytes, Long::sum);
                reservedBytes += bytes;
            }
            if (getFreeBytes() <= 0) {
                if (future == null) {
                    future = NonCancellableMemoryFuture.create();
                }
                checkState(!future.isDone(), "future is already completed");
                result = future;
            }
            else {
                result = NOT_BLOCKED;
            }
        }

        onMemoryReserved();
        return result;
    }

    private void onMemoryReserved()
    {
        listeners.forEach(listener -> listener.onMemoryReserved(this));
    }

    public ListenableFuture<Void> reserveRevocable(TaskId taskId, long bytes)
    {
        checkArgument(bytes >= 0, "'%s' is negative", bytes);

        ListenableFuture<Void> result;
        synchronized (this) {
            if (bytes != 0) {
                taskRevocableMemoryReservations.merge(taskId, bytes, Long::sum);
                reservedRevocableBytes += bytes;
            }
            if (getFreeBytes() <= 0) {
                if (future == null) {
                    future = NonCancellableMemoryFuture.create();
                }
                checkState(!future.isDone(), "future is already completed");
                result = future;
            }
            else {
                result = NOT_BLOCKED;
            }
        }

        onMemoryReserved();
        return result;
    }

    /**
     * Try to reserve the given number of bytes. Return value indicates whether the caller may use the requested memory.
     */
    public boolean tryReserve(TaskId taskId, String allocationTag, long bytes)
    {
        return tryReserveInternal(taskId, allocationTag, bytes, true);
    }

    /**
     * Try to reserve the given number of bytes without updating per-tag maps.
     */
    public boolean tryReserve(TaskId taskId, long bytes)
    {
        requireNonNull(taskId, "taskId is null");
        return tryReserveInternal(taskId, null, bytes, false);
    }

    private boolean tryReserveInternal(TaskId taskId, @Nullable String allocationTag, long bytes, boolean tagged)
    {
        checkArgument(bytes >= 0, "'%s' is negative", bytes);
        synchronized (this) {
            if (getFreeBytes() - bytes < 0) {
                return false;
            }
            if (bytes != 0) {
                QueryId queryId = taskId.queryId();
                queryMemoryReservations.merge(queryId, bytes, Long::sum);
                if (tagged) {
                    updateTaggedMemoryAllocations(queryId, allocationTag, bytes);
                }
                taskMemoryReservations.merge(taskId, bytes, Long::sum);
                reservedBytes += bytes;
            }
        }

        onMemoryReserved();
        return true;
    }

    public synchronized void free(TaskId taskId, String allocationTag, long bytes)
    {
        freeInternal(taskId, allocationTag, bytes, true);
    }

    public synchronized void free(TaskId taskId, long bytes)
    {
        requireNonNull(taskId, "taskId is null");
        freeInternal(taskId, null, bytes, false);
    }

    @GuardedBy("this")
    private void freeInternal(TaskId taskId, @Nullable String allocationTag, long bytes, boolean tagged)
    {
        checkArgument(bytes >= 0, "'%s' is negative", bytes);
        checkArgument(reservedBytes >= bytes, "tried to free more memory than is reserved");
        if (bytes == 0) {
            // Freeing zero bytes is a no-op
            return;
        }

        QueryId queryId = taskId.queryId();
        updateCounter(taskMemoryReservations, taskId, -bytes, false);
        long queryReservation = updateCounter(queryMemoryReservations, queryId, -bytes, false);
        if (queryReservation == 0) {
            taggedMemoryAllocations.remove(queryId);
        }
        else if (tagged) {
            updateTaggedMemoryAllocations(queryId, allocationTag, -bytes);
        }

        reservedBytes -= bytes;
        if (getFreeBytes() > 0 && future != null) {
            future.set(null);
            future = null;
        }
    }

    public synchronized void freeRevocable(TaskId taskId, long bytes)
    {
        checkArgument(bytes >= 0, "'%s' is negative", bytes);
        checkArgument(reservedRevocableBytes >= bytes, "tried to free more revocable memory than is reserved");
        if (bytes == 0) {
            // Freeing zero bytes is a no-op
            return;
        }

        updateCounter(taskRevocableMemoryReservations, taskId, -bytes, false);

        reservedRevocableBytes -= bytes;
        if (getFreeBytes() > 0 && future != null) {
            future.set(null);
            future = null;
        }
    }

    /**
     * Returns the number of free bytes. This value may be negative, which indicates that the pool is over-committed.
     */
    @Managed
    public synchronized long getFreeBytes()
    {
        return maxBytes - reservedBytes - reservedRevocableBytes;
    }

    @Managed
    public long getMaxBytes()
    {
        return maxBytes;
    }

    @Managed
    public synchronized long getReservedBytes()
    {
        return reservedBytes;
    }

    @Managed
    public synchronized long getReservedRevocableBytes()
    {
        return reservedRevocableBytes;
    }

    public long getQueryMemoryReservation(QueryId queryId)
    {
        return queryMemoryReservations.getOrDefault(queryId, 0L);
    }

    @VisibleForTesting
    synchronized long getTaskMemoryReservation(TaskId taskId)
    {
        return taskMemoryReservations.getOrDefault(taskId, 0L);
    }

    @VisibleForTesting
    synchronized long getTaskRevocableMemoryReservation(TaskId taskId)
    {
        return taskRevocableMemoryReservations.getOrDefault(taskId, 0L);
    }

    @Override
    public synchronized String toString()
    {
        return toStringHelper(this)
                .add("maxBytes", maxBytes)
                .add("freeBytes", getFreeBytes())
                .add("reservedBytes", reservedBytes)
                .add("reservedRevocableBytes", reservedRevocableBytes)
                .add("future", future)
                .toString();
    }

    private static class NonCancellableMemoryFuture<V>
            extends AbstractFuture<V>
    {
        public static <V> NonCancellableMemoryFuture<V> create()
        {
            return new NonCancellableMemoryFuture<>();
        }

        @Override
        public boolean set(@Nullable V value)
        {
            return super.set(value);
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning)
        {
            throw new UnsupportedOperationException("cancellation is not supported");
        }
    }

    @GuardedBy("this")
    private void updateTaggedMemoryAllocations(QueryId queryId, String allocationTag, long delta)
    {
        if (delta == 0) {
            return;
        }
        Map<String, Long> allocations = taggedMemoryAllocations.computeIfAbsent(queryId, _ -> new HashMap<>());
        // Aggregated memory context's close() uses fake allocation tag (FORCE_FREE_TAG)
        boolean allowNegative = true;
        updateCounter(allocations, allocationTag, delta, allowNegative);
    }

    @VisibleForTesting
    public synchronized Map<QueryId, Long> getQueryMemoryReservations()
    {
        return ImmutableMap.copyOf(queryMemoryReservations);
    }

    public Map<String, Long> getTaggedMemoryAllocations(QueryId queryId)
    {
        requireNonNull(queryId, "queryId is null");
        Map<String, Long> providerTags = snapshotTagProviders(queryId);
        synchronized (this) {
            Map<String, Long> raw = taggedMemoryAllocations.get(queryId);
            if (providerTags.isEmpty()) {
                return raw == null ? ImmutableMap.of() : ImmutableMap.copyOf(raw);
            }
            if (raw == null || raw.isEmpty()) {
                return ImmutableMap.copyOf(providerTags);
            }
            return ImmutableMap.copyOf(mergeTags(raw, providerTags));
        }
    }

    @VisibleForTesting
    public Map<QueryId, Map<String, Long>> getTaggedMemoryAllocations()
    {
        Map<QueryId, Map<String, Long>> providerSnapshots = snapshotAllTagProviders();
        synchronized (this) {
            return mergeAllTagsLocked(providerSnapshots).entrySet().stream()
                    .collect(toImmutableMap(Entry::getKey, entry -> ImmutableMap.copyOf(entry.getValue())));
        }
    }

    @GuardedBy("this")
    private Map<QueryId, Map<String, Long>> mergeAllTagsLocked(Map<QueryId, Map<String, Long>> providerSnapshots)
    {
        if (providerSnapshots.isEmpty()) {
            return taggedMemoryAllocations;
        }
        Map<QueryId, Map<String, Long>> merged = new HashMap<>();
        for (Entry<QueryId, Map<String, Long>> entry : taggedMemoryAllocations.entrySet()) {
            Map<String, Long> combined = mergeTags(entry.getValue(), providerSnapshots.get(entry.getKey()));
            if (!combined.isEmpty()) {
                merged.put(entry.getKey(), combined);
            }
        }
        for (Entry<QueryId, Map<String, Long>> entry : providerSnapshots.entrySet()) {
            if (!merged.containsKey(entry.getKey())) {
                merged.put(entry.getKey(), entry.getValue());
            }
        }
        return merged;
    }

    private void drainClearedTagProviders()
    {
        TagProviderRef cleared;
        while ((cleared = (TagProviderRef) tagProviderQueue.poll()) != null) {
            removeTagProviderRef(cleared);
        }
    }

    private void removeTagProviderRef(TagProviderRef ref)
    {
        tagProviders.computeIfPresent(ref.queryId, (_, list) -> {
            list.remove(ref);
            return list.isEmpty() ? null : list;
        });
    }

    private Map<String, Long> snapshotTagProviders(QueryId queryId)
    {
        if (tagProviders.isEmpty()) {
            return ImmutableMap.of();
        }
        drainClearedTagProviders();
        return snapshotRefs(tagProviders.get(queryId));
    }

    private Map<QueryId, Map<String, Long>> snapshotAllTagProviders()
    {
        if (tagProviders.isEmpty()) {
            return ImmutableMap.of();
        }
        drainClearedTagProviders();
        Map<QueryId, Map<String, Long>> all = null;
        for (Entry<QueryId, CopyOnWriteArrayList<TagProviderRef>> entry : tagProviders.entrySet()) {
            Map<String, Long> snapshot = snapshotRefs(entry.getValue());
            if (!snapshot.isEmpty()) {
                if (all == null) {
                    all = new HashMap<>();
                }
                all.put(entry.getKey(), snapshot);
            }
        }
        return all == null ? ImmutableMap.of() : all;
    }

    private Map<String, Long> snapshotRefs(@Nullable CopyOnWriteArrayList<TagProviderRef> refs)
    {
        if (refs == null || refs.isEmpty()) {
            return ImmutableMap.of();
        }
        Map<String, Long> totals = null;
        for (TagProviderRef ref : refs) {
            Supplier<Map<String, Long>> provider = ref.get();
            if (provider == null) {
                removeTagProviderRef(ref);
                continue;
            }
            Map<String, Long> snapshot = provider.get();
            if (snapshot.isEmpty()) {
                continue;
            }
            if (totals == null) {
                totals = new HashMap<>(snapshot.size());
            }
            for (Entry<String, Long> entry : snapshot.entrySet()) {
                long value = entry.getValue();
                if (value != 0) {
                    totals.merge(entry.getKey(), value, Long::sum);
                }
            }
        }
        return totals == null ? ImmutableMap.of() : totals;
    }

    private static Map<String, Long> mergeTags(@Nullable Map<String, Long> base, @Nullable Map<String, Long> extra)
    {
        if (extra == null || extra.isEmpty()) {
            return base == null ? ImmutableMap.of() : base;
        }
        if (base == null || base.isEmpty()) {
            return extra;
        }
        Map<String, Long> merged = new HashMap<>(base);
        for (Entry<String, Long> entry : extra.entrySet()) {
            merged.compute(entry.getKey(), (_, oldValue) -> {
                long sum = requireNonNullElse(oldValue, 0L) + entry.getValue();
                return sum == 0 ? null : sum;
            });
        }
        return merged;
    }

    private static final class TagProviderRef
            extends WeakReference<Supplier<Map<String, Long>>>
    {
        private final QueryId queryId;

        private TagProviderRef(QueryId queryId, Supplier<Map<String, Long>> referent, ReferenceQueue<Supplier<Map<String, Long>>> queue)
        {
            super(referent, queue);
            this.queryId = queryId;
        }
    }

    @VisibleForTesting
    public synchronized Map<TaskId, Long> getTaskMemoryReservations()
    {
        return ImmutableMap.copyOf(taskMemoryReservations);
    }

    @VisibleForTesting
    synchronized Map<TaskId, Long> getTaskRevocableMemoryReservations()
    {
        return ImmutableMap.copyOf(taskRevocableMemoryReservations);
    }

    private static <K> long updateCounter(Map<K, Long> counters, K key, long delta, boolean allowNegative)
    {
        requireNonNull(key, "key is null");
        Long value = counters.compute(key, (_, oldValue) -> {
            long newValue = requireNonNullElse(oldValue, 0L) + delta;
            if (newValue == 0) {
                // Remove the entry
                return null;
            }
            verify(allowNegative || newValue > 0, "New counter value is negative: %s, old value: %s, new delta: %s", newValue, oldValue, delta);
            return newValue;
        });
        return requireNonNullElse(value, 0L);
    }
}
