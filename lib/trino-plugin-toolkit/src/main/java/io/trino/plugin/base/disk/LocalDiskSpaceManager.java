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
package io.trino.plugin.base.disk;

import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.airlift.units.Duration;
import io.trino.spi.disk.DiskSpaceCacheAccount;
import io.trino.spi.disk.DiskSpaceManager;
import io.trino.spi.disk.DiskSpaceReservationAccount;
import io.trino.spi.disk.ReclaimableDiskSpace;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Budgets the local disk of this node between accounts, one pool per device.
 * The pool budget is the device size times the lowest used fraction an account asks for,
 * and bytes on the device that no account wrote count against it.
 * Reservation accounts reserve ahead of caches, and caches split the rest equally with borrowing.
 * Caches that hold more than their part are asked to give the excess back, one reclaim at a time.
 * A waiting reservation is refused when the reclaim it waits for frees nothing or exceeds the reclaim timeout.
 */
@ThreadSafe
public final class LocalDiskSpaceManager
        implements DiskSpaceManager
{
    private static final Logger log = Logger.get(LocalDiskSpaceManager.class);
    private static final long REFRESH_INTERVAL_NANOS = SECONDS.toNanos(1);
    private static final Actions NO_ACTIONS = new Actions(ImmutableList.of(), ImmutableList.of());
    private static final Duration RECLAIM_TIMEOUT = new Duration(1, MINUTES);

    private final DiskDevice.Resolver deviceResolver;
    private final Ticker ticker;
    private final long reclaimTimeoutNanos;

    @GuardedBy("this")
    private final Map<Object, DiskPool> pools = new HashMap<>();

    @Inject
    public LocalDiskSpaceManager()
    {
        this(LocalDiskDevice::resolve, Ticker.systemTicker());
    }

    public LocalDiskSpaceManager(DiskDevice.Resolver deviceResolver, Ticker ticker)
    {
        this(deviceResolver, ticker, RECLAIM_TIMEOUT);
    }

    public LocalDiskSpaceManager(DiskDevice.Resolver deviceResolver, Ticker ticker, Duration reclaimTimeout)
    {
        this.deviceResolver = requireNonNull(deviceResolver, "deviceResolver is null");
        this.ticker = requireNonNull(ticker, "ticker is null");
        this.reclaimTimeoutNanos = reclaimTimeout.roundTo(NANOSECONDS);
    }

    @Override
    public synchronized DiskSpaceReservationAccount createReservationAccount(String name, Path directory, double maxUsedFraction)
    {
        requireNonNull(name, "name is null");
        checkArgument(maxUsedFraction >= 0 && maxUsedFraction <= 1, "maxUsedFraction is not between 0 and 1");
        DiskPool pool = pool(directory);
        ReservationAccount account = new ReservationAccount(pool, name, directory, maxUsedFraction);
        pool.add(account);
        return account;
    }

    @Override
    public synchronized DiskSpaceCacheAccount createCacheAccount(String name, Path directory, long maxBytes, double maxUsedFraction, ReclaimableDiskSpace space)
    {
        requireNonNull(name, "name is null");
        requireNonNull(space, "space is null");
        checkArgument(maxBytes >= 0, "maxBytes is negative");
        checkArgument(maxUsedFraction >= 0 && maxUsedFraction <= 1, "maxUsedFraction is not between 0 and 1");
        DiskPool pool = pool(directory);
        Cache cache = new Cache(pool, name, directory, maxBytes, maxUsedFraction, space);
        pool.add(cache);
        return cache;
    }

    @GuardedBy("this")
    private DiskPool pool(Path directory)
    {
        requireNonNull(directory, "directory is null");
        try {
            DiskDevice device = deviceResolver.resolve(directory);
            DiskPool pool = pools.get(device.getKey());
            if (pool == null) {
                pool = new DiskPool(device);
                pools.put(device.getKey(), pool);
            }
            return pool;
        }
        catch (IOException e) {
            throw new UncheckedIOException("Cannot resolve device for " + directory, e);
        }
    }

    private synchronized void removeIfEmpty(DiskPool pool)
    {
        if (pool.isEmpty()) {
            pools.remove(pool.device.getKey(), pool);
        }
    }

    private record Pending(ReservationAccount account, long bytes, CompletableFuture<Boolean> future) {}

    private record Completion(CompletableFuture<Boolean> future, boolean granted) {}

    private record ReclaimRequest(Cache cache, long bytes) {}

    /**
     * Reclaim in flight, with the bytes its caches held and the reservations that waited when it started.
     */
    private record Reclaim(List<Cache> caches, long usedAtStart, List<Pending> waiters) {}

    /**
     * Futures to complete and reclaims to request once the pool lock is released.
     */
    private record Actions(List<Completion> completions, List<ReclaimRequest> requests) {}

    private final class DiskPool
    {
        private final DiskDevice device;

        @GuardedBy("this")
        private final List<ReservationAccount> reservationAccounts = new ArrayList<>();
        @GuardedBy("this")
        private final List<Cache> caches = new ArrayList<>();
        @GuardedBy("this")
        private final Deque<Pending> pending = new ArrayDeque<>();
        @GuardedBy("this")
        private long budget;
        @GuardedBy("this")
        private long totalBytes;
        @GuardedBy("this")
        private long foreignBytes;
        @GuardedBy("this")
        private long lastRefreshNanos;
        @GuardedBy("this")
        private Optional<Reclaim> reclaim = Optional.empty();

        private DiskPool(DiskDevice device)
        {
            this.device = device;
        }

        public synchronized boolean isEmpty()
        {
            return reservationAccounts.isEmpty() && caches.isEmpty();
        }

        public synchronized void add(ReservationAccount account)
        {
            reservationAccounts.add(account);
            refresh();
        }

        public synchronized void add(Cache cache)
        {
            caches.add(cache);
            refresh();
        }

        public CompletableFuture<Boolean> reserve(ReservationAccount account, long bytes)
        {
            CompletableFuture<Boolean> future;
            Actions actions;
            synchronized (this) {
                checkState(!account.closed, "Account %s is closed", account);
                refresh();
                if (fits(bytes)) {
                    account.reserved += bytes;
                    future = completedFuture(true);
                }
                else if (foreignBytes + committedBytes() + bytes > budget) {
                    // caches cannot free enough
                    future = completedFuture(false);
                }
                else {
                    future = new CompletableFuture<>();
                    pending.add(new Pending(account, bytes, future));
                }
                actions = settle();
            }
            run(actions);
            return future;
        }

        public void release(ReservationAccount account, long bytes)
        {
            Actions actions;
            synchronized (this) {
                if (account.closed) {
                    // closing released every byte
                    return;
                }
                checkArgument(bytes <= account.reserved, "Releasing %s bytes of %s reserved by %s", bytes, account.reserved, account);
                account.reserved -= bytes;
                actions = settle();
            }
            run(actions);
        }

        public void close(ReservationAccount account)
        {
            List<Completion> refused = new ArrayList<>();
            Actions actions;
            synchronized (this) {
                if (account.closed) {
                    return;
                }
                account.closed = true;
                account.reserved = 0;
                reservationAccounts.remove(account);
                for (Iterator<Pending> iterator = pending.iterator(); iterator.hasNext(); ) {
                    Pending entry = iterator.next();
                    if (entry.account() == account) {
                        iterator.remove();
                        refused.add(new Completion(entry.future(), false));
                    }
                }
                updateBudget();
                actions = settle();
            }
            complete(refused);
            run(actions);
            removeIfEmpty(this);
        }

        public void close(Cache cache)
        {
            Actions actions;
            synchronized (this) {
                if (cache.closed) {
                    return;
                }
                cache.closed = true;
                cache.used = 0;
                caches.remove(cache);
                updateBudget();
                actions = settle();
            }
            run(actions);
            removeIfEmpty(this);
        }

        public synchronized long allowedBytes(ReservationAccount account)
        {
            refreshIfStale();
            return account.reserved + max(0, budget - foreignBytes - committedBytes());
        }

        public long allowedBytes(Cache cache)
        {
            long allowedBytes;
            Actions actions = NO_ACTIONS;
            synchronized (this) {
                if (isStale()) {
                    refresh();
                    actions = settle();
                }
                // a cache under its share keeps the share, so it does not shrink while another cache fills the pool
                allowedBytes = max(cacheAllowance(cache), min(cache.maxBytes, cacheShare()));
            }
            run(actions);
            return allowedBytes;
        }

        @GuardedBy("this")
        private boolean fits(long bytes)
        {
            return foreignBytes + committedBytes() + cachesUsed() + bytes <= budget;
        }

        @GuardedBy("this")
        private long cacheAllowance(Cache cache)
        {
            long poolFree = cachePool() - cachesUsed();
            if (poolFree >= 0) {
                // caches growing between two refreshes split the free pool, so together they stay within it
                return min(cache.maxBytes, cache.used + poolFree / caches.size());
            }
            long level = waterLevel(sortedByUsed(caches), -poolFree);
            return min(cache.maxBytes, min(cache.used, level));
        }

        @GuardedBy("this")
        private List<Cache> sortedByUsed(List<Cache> caches)
        {
            return caches.stream()
                    .sorted(Comparator.comparingLong((Cache cache) -> cache.used).reversed())
                    .collect(toImmutableList());
        }

        /**
         * Returns the level the largest caches shrink to so that together they free {@code bytes}.
         * The level is at least the equal share of a cache.
         */
        @GuardedBy("this")
        private long waterLevel(List<Cache> sortedDescending, long bytes)
        {
            long remaining = bytes;
            for (int index = 0; index < sortedDescending.size(); index++) {
                long current = sortedDescending.get(index).used;
                long next = 0;
                if (index + 1 < sortedDescending.size()) {
                    next = sortedDescending.get(index + 1).used;
                }
                long freed = (index + 1) * (current - next);
                if (freed >= remaining) {
                    return current - Math.ceilDiv(remaining, index + 1);
                }
                remaining -= freed;
            }
            return 0;
        }

        @GuardedBy("this")
        private long cachePool()
        {
            return max(0, budget - foreignBytes - committedBytes());
        }

        @GuardedBy("this")
        private long cacheShare()
        {
            if (caches.isEmpty()) {
                return 0;
            }
            return cachePool() / caches.size();
        }

        @GuardedBy("this")
        private long committedBytes()
        {
            long committed = reservedBytes();
            for (Pending entry : pending) {
                committed += entry.bytes();
            }
            return committed;
        }

        @GuardedBy("this")
        private long reservedBytes()
        {
            long reserved = 0;
            for (ReservationAccount account : reservationAccounts) {
                reserved += account.reserved;
            }
            return reserved;
        }

        @GuardedBy("this")
        private long writtenBytes()
        {
            long written = 0;
            for (ReservationAccount account : reservationAccounts) {
                written += max(0, account.reserved - account.unwritten);
            }
            return written;
        }

        @GuardedBy("this")
        private long cachesUsed()
        {
            return usedBy(caches);
        }

        @GuardedBy("this")
        private long usedBy(List<Cache> caches)
        {
            long used = 0;
            for (Cache cache : caches) {
                used += cache.used;
            }
            return used;
        }

        @GuardedBy("this")
        private void updateBudget()
        {
            double maxUsedFraction = 1.0;
            for (ReservationAccount account : reservationAccounts) {
                maxUsedFraction = min(maxUsedFraction, account.maxUsedFraction);
            }
            for (Cache cache : caches) {
                maxUsedFraction = min(maxUsedFraction, cache.maxUsedFraction);
            }
            budget = Math.round(totalBytes * maxUsedFraction);
        }

        @GuardedBy("this")
        private void refreshIfStale()
        {
            if (isStale()) {
                refresh();
            }
        }

        @GuardedBy("this")
        private boolean isStale()
        {
            return ticker.read() - lastRefreshNanos >= REFRESH_INTERVAL_NANOS;
        }

        @GuardedBy("this")
        private void refresh()
        {
            try {
                totalBytes = device.getTotalBytes();
                long deviceUsedBytes = device.getUsedBytes();
                // cache sizes are read with the device, so bytes a cache holds never also count as foreign
                for (Cache cache : caches) {
                    cache.used = max(0, cache.space.getUsedBytes());
                }
                foreignBytes = max(0, deviceUsedBytes - writtenBytes() - cachesUsed());
            }
            catch (IOException e) {
                log.warn(e, "Cannot read space of device %s", device);
            }
            updateBudget();
            lastRefreshNanos = ticker.read();
        }

        /**
         * Grants what the change of the pool made room for and asks caches for the bytes that are still missing.
         */
        @GuardedBy("this")
        private Actions settle()
        {
            List<Completion> completions = processPending();
            return new Actions(completions, startReclaim());
        }

        /**
         * Grants waiting reservations in order and drops the ones that can never fit.
         */
        @GuardedBy("this")
        private List<Completion> processPending()
        {
            List<Completion> completions = new ArrayList<>();
            while (!pending.isEmpty()) {
                Pending head = pending.peek();
                long reservedBytes = reservedBytes();
                if (foreignBytes + reservedBytes + head.bytes() > budget) {
                    pending.poll();
                    completions.add(new Completion(head.future(), false));
                    continue;
                }
                if (foreignBytes + reservedBytes + cachesUsed() + head.bytes() > budget) {
                    break;
                }
                pending.poll();
                head.account().reserved += head.bytes();
                completions.add(new Completion(head.future(), true));
            }
            return completions;
        }

        /**
         * Asks caches to give back what they hold beyond what reservations leave them, unless a reclaim is in flight.
         */
        @GuardedBy("this")
        private List<ReclaimRequest> startReclaim()
        {
            long excess = cachesUsed() - cachePool();
            if (reclaim.isPresent() || excess <= 0) {
                return ImmutableList.of();
            }
            // shrink the largest caches first, down to a common level that frees the excess
            List<Cache> largestFirst = sortedByUsed(caches);
            long level = waterLevel(largestFirst, excess);
            List<Cache> asked = largestFirst.stream()
                    .filter(cache -> cache.used > level)
                    .collect(toImmutableList());
            reclaim = Optional.of(new Reclaim(asked, usedBy(asked), ImmutableList.copyOf(pending)));
            return asked.stream()
                    .map(cache -> new ReclaimRequest(cache, cache.used - level))
                    .collect(toImmutableList());
        }

        private void run(Actions actions)
        {
            complete(actions.completions());
            issue(actions.requests());
        }

        private void complete(List<Completion> completions)
        {
            for (Completion completion : completions) {
                completion.future().complete(completion.granted());
            }
        }

        private void issue(List<ReclaimRequest> requests)
        {
            if (requests.isEmpty()) {
                return;
            }
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (ReclaimRequest request : requests) {
                CompletableFuture<Void> future;
                try {
                    future = requireNonNull(request.cache().space.reclaim(request.bytes()), "cache returned null");
                }
                catch (Throwable e) {
                    log.warn(e, "Reclaim of %s bytes from %s failed", request.bytes(), request.cache());
                    future = completedFuture(null);
                }
                futures.add(future.exceptionally(throwable -> {
                    log.warn(throwable, "Reclaim of %s bytes from %s failed", request.bytes(), request.cache());
                    return null;
                }));
            }
            // only the timeout fails the reclaim, a failed cache counts as an answer
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                    .orTimeout(reclaimTimeoutNanos, NANOSECONDS)
                    .whenComplete((_, timeout) -> reclaimDone(timeout != null));
        }

        private void reclaimDone(boolean timedOut)
        {
            List<Completion> completions;
            List<ReclaimRequest> requests = ImmutableList.of();
            synchronized (this) {
                Reclaim finished = reclaim.orElseThrow();
                reclaim = Optional.empty();
                refresh();
                completions = processPending();
                boolean freed = !timedOut && usedBy(finished.caches()) < finished.usedAtStart();
                if (!freed) {
                    // reservations that joined during the reclaim get a reclaim of their own
                    for (Pending entry : finished.waiters()) {
                        if (pending.remove(entry)) {
                            completions.add(new Completion(entry.future(), false));
                        }
                    }
                    completions.addAll(processPending());
                }
                if (freed || !pending.isEmpty()) {
                    requests = startReclaim();
                }
                // otherwise the next change of the pool asks the caches again
            }
            complete(completions);
            issue(requests);
        }
    }

    private static final class ReservationAccount
            implements DiskSpaceReservationAccount
    {
        private final DiskPool pool;
        private final String name;
        private final Path directory;
        private final double maxUsedFraction;

        // the fields below are guarded by the lock of the owning pool
        private long reserved;
        // reserved bytes that are not on disk yet
        private long unwritten;
        private boolean closed;

        private ReservationAccount(DiskPool pool, String name, Path directory, double maxUsedFraction)
        {
            this.pool = pool;
            this.name = name;
            this.directory = directory;
            this.maxUsedFraction = maxUsedFraction;
        }

        @Override
        public CompletableFuture<Boolean> reserve(long bytes)
        {
            checkArgument(bytes >= 0, "bytes is negative");
            return pool.reserve(this, bytes);
        }

        @Override
        public void release(long bytes)
        {
            checkArgument(bytes >= 0, "bytes is negative");
            pool.release(this, bytes);
        }

        @Override
        public void setUnwrittenBytes(long bytes)
        {
            checkArgument(bytes >= 0, "bytes is negative");
            synchronized (pool) {
                unwritten = bytes;
            }
        }

        @Override
        public long getReservedBytes()
        {
            synchronized (pool) {
                return reserved;
            }
        }

        @Override
        public long getAllowedBytes()
        {
            return pool.allowedBytes(this);
        }

        @Override
        public void close()
        {
            pool.close(this);
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("name", name)
                    .add("directory", directory)
                    .toString();
        }
    }

    private static final class Cache
            implements DiskSpaceCacheAccount
    {
        private final DiskPool pool;
        private final String name;
        private final Path directory;
        private final long maxBytes;
        private final double maxUsedFraction;
        private final ReclaimableDiskSpace space;

        // the fields below are guarded by the lock of the owning pool
        // bytes the cache held when the pool last read the device
        private long used;
        private boolean closed;

        private Cache(DiskPool pool, String name, Path directory, long maxBytes, double maxUsedFraction, ReclaimableDiskSpace space)
        {
            this.pool = pool;
            this.name = name;
            this.directory = directory;
            this.maxBytes = maxBytes;
            this.maxUsedFraction = maxUsedFraction;
            this.space = space;
        }

        @Override
        public long getAllowedBytes()
        {
            return pool.allowedBytes(this);
        }

        @Override
        public void close()
        {
            pool.close(this);
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("name", name)
                    .add("directory", directory)
                    .add("maxBytes", maxBytes)
                    .toString();
        }
    }
}
