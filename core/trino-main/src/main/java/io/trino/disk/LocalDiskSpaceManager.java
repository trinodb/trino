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
package io.trino.disk;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ticker;
import com.google.common.collect.HashMultiset;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Multiset;
import com.google.common.collect.TreeMultiset;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.airlift.units.Duration;
import io.trino.spi.classloader.ThreadContextClassLoader;
import io.trino.spi.disk.DiskSpaceCacheAccount;
import io.trino.spi.disk.DiskSpaceManager;
import io.trino.spi.disk.DiskSpaceReservationAccount;
import io.trino.spi.disk.ReclaimableDiskCache;
import jakarta.annotation.PreDestroy;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.math.LongMath.saturatedAdd;
import static com.google.common.math.LongMath.saturatedMultiply;
import static com.google.common.math.LongMath.saturatedSubtract;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.concurrent.CompletableFuture.failedFuture;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Budgets the local disk of this node between accounts.
 * A pool holds the accounts of one device. Its budget is the device size times the lowest used fraction
 * a reservation account asks for, and bytes on the device that no account wrote count against it.
 * Reservations come ahead of cache accounts, and cache accounts split the rest equally with borrowing.
 * Cache accounts that hold more than their part are asked to give the excess back, one reclaim at a time,
 * and the device stays over the budget until they do.
 * A cache account can have a minimum that it never gives back. What it holds of that minimum is not available to reservations.
 * A reservation that does not fit even when cache accounts give back all they can is refused at once.
 * When the reclaim a reservation waits for frees nothing or exceeds the reclaim timeout,
 * the reservation is granted if it fits and refused otherwise.
 * When no cache account can be asked, each waiting reservation that fits is granted in order and the rest are refused.
 * Reservations fail while the device cannot be read.
 * A cache account is not asked while an earlier request to it still runs or while its used bytes cannot be read.
 */
// TODO: report the budget and the reserved, cached, foreign and refused bytes of each device through JMX
@ThreadSafe
public final class LocalDiskSpaceManager
        implements DiskSpaceManager
{
    private static final Logger log = Logger.get(LocalDiskSpaceManager.class);
    @VisibleForTesting
    public static final Duration REFRESH_INTERVAL = new Duration(1, SECONDS);
    private static final Duration RECLAIM_TIMEOUT = new Duration(1, MINUTES);
    private static final int MAX_READ_ATTEMPTS = 3;
    private static final Actions NO_ACTIONS = new Actions(ImmutableList.of(), Optional.empty());

    private final DiskDevice.Resolver deviceResolver;
    private final Ticker ticker;
    private final Duration reclaimTimeout;
    private final ExecutorService executor;

    @GuardedBy("this")
    private final Map<Object, DiskPool> pools = new HashMap<>();
    // pool of every directory that has an open account, so later accounts of the directory reuse its pool
    @GuardedBy("this")
    private final Map<Path, DiskPool> poolsByDirectory = new HashMap<>();
    // directory of every open account
    @GuardedBy("this")
    private final Multiset<Path> openDirectories = HashMultiset.create();

    @Inject
    public LocalDiskSpaceManager()
    {
        this(LocalDiskDevice::resolve, Ticker.systemTicker(), RECLAIM_TIMEOUT, newCachedThreadPool(daemonThreadsNamed("disk-space-manager-%s")));
    }

    /**
     * Creates a manager that completes reservations and follows up reclaims on the calling thread.
     */
    @VisibleForTesting
    public LocalDiskSpaceManager(DiskDevice.Resolver deviceResolver, Ticker ticker)
    {
        this(deviceResolver, ticker, RECLAIM_TIMEOUT, newDirectExecutorService());
    }

    LocalDiskSpaceManager(DiskDevice.Resolver deviceResolver, Ticker ticker, Duration reclaimTimeout, ExecutorService executor)
    {
        this.deviceResolver = requireNonNull(deviceResolver, "deviceResolver is null");
        this.ticker = requireNonNull(ticker, "ticker is null");
        this.reclaimTimeout = requireNonNull(reclaimTimeout, "reclaimTimeout is null");
        this.executor = requireNonNull(executor, "executor is null");
    }

    @PreDestroy
    public void destroy()
    {
        executor.shutdownNow();
    }

    @Override
    public DiskSpaceReservationAccount createReservationAccount(String name, Path directory, double maxUsedFraction)
    {
        requireNonNull(name, "name is null");
        requireNonNull(directory, "directory is null");
        checkArgument(maxUsedFraction >= 0 && maxUsedFraction <= 1, "maxUsedFraction is not between 0 and 1");
        DiskPool pool = openPool(directory);
        ReservationAccount account = new ReservationAccount(pool, name, directory, maxUsedFraction);
        pool.add(account);
        pool.refreshIfStale();
        return account;
    }

    @Override
    public DiskSpaceCacheAccount createCacheAccount(String name, Path directory, long maxBytes, ReclaimableDiskCache cache)
    {
        requireNonNull(name, "name is null");
        requireNonNull(directory, "directory is null");
        requireNonNull(cache, "cache is null");
        checkArgument(maxBytes >= 0, "maxBytes is negative");
        // an account whose cache cannot be read never joins the pool
        long usedBytes = CacheAccount.readUsedBytes(cache);
        long minimumBytes = CacheAccount.readMinimumBytes(cache);
        DiskPool pool = openPool(directory);
        CacheAccount account = new CacheAccount(pool, name, directory, maxBytes, minimumBytes, cache, usedBytes);
        pool.add(account);
        // the bytes of the new account stop counting as foreign
        pool.refresh(pool.nextReading());
        return account;
    }

    /**
     * Returns the pool of the device that holds the directory. Every call is paired with {@link #closePool}.
     */
    private DiskPool openPool(Path directory)
    {
        synchronized (this) {
            DiskPool pool = poolsByDirectory.get(directory);
            if (pool != null) {
                openDirectories.add(directory);
                return pool;
            }
        }
        // the device is resolved outside the lock, so a slow file system does not hold up other directories
        DiskDevice device = resolve(directory);
        synchronized (this) {
            DiskPool pool = poolsByDirectory.computeIfAbsent(directory, _ -> pools.computeIfAbsent(device.key(), _ -> new DiskPool(device)));
            openDirectories.add(directory);
            return pool;
        }
    }

    private DiskDevice resolve(Path directory)
    {
        try {
            return deviceResolver.resolve(directory);
        }
        catch (IOException e) {
            throw new UncheckedIOException("Cannot resolve device for " + directory, e);
        }
    }

    private synchronized void closePool(DiskPool pool, Path directory)
    {
        if (openDirectories.remove(directory, 1) > 1) {
            return;
        }
        poolsByDirectory.remove(directory);
        if (!poolsByDirectory.containsValue(pool)) {
            pools.remove(pool.device.key(), pool);
        }
    }

    private void execute(Runnable task)
    {
        if (!tryExecute(task)) {
            task.run();
        }
    }

    /**
     * Returns false when the manager is shut down, so the task does not run.
     */
    private boolean tryExecute(Runnable task)
    {
        try {
            executor.execute(task);
            return true;
        }
        catch (RejectedExecutionException e) {
            return false;
        }
    }

    private record Pending(ReservationAccount account, long bytes, CompletableFuture<Boolean> future) {}

    /**
     * Answer to a waiting reservation, which fails when {@code failure} is present.
     */
    private record Completion(Pending reservation, boolean granted, Optional<IOException> failure)
    {
        static Completion granted(Pending reservation)
        {
            return new Completion(reservation, true, Optional.empty());
        }

        static Completion refused(Pending reservation)
        {
            return new Completion(reservation, false, Optional.empty());
        }

        static Completion failed(Pending reservation, IOException failure)
        {
            return new Completion(reservation, false, Optional.of(failure));
        }
    }

    /**
     * Space of the device and of the cache accounts, read together with the bytes accounts had written when the reading started.
     */
    private record Reading(long totalBytes, long usedBytes, long writtenBytes, Map<CacheAccount, Long> cachesUsedBytes, List<CacheAccount> unreadableCaches) {}

    /**
     * Asks a cache account to give back {@code bytes}.
     */
    private record ReclaimRequest(CacheAccount account, long bytes) {}

    /**
     * Reclaim in flight, with the bytes its cache accounts held and the reservations that waited when it started.
     */
    private record ReclaimRound(List<ReclaimRequest> requests, long usedAtStart, List<Pending> waiters) {}

    /**
     * Reservations to complete and the reclaim to request once the pool lock is released.
     */
    private record Actions(List<Completion> completions, Optional<ReclaimRound> reclaimRound) {}

    private final class DiskPool
    {
        private final DiskDevice device;
        // serializes readings, so they apply in the order they were taken
        private final Object refreshLock = new Object();
        private final AtomicBoolean refreshScheduled = new AtomicBoolean();
        // limits of the reservation accounts, lowest first
        @GuardedBy("this")
        private final TreeMultiset<Double> maxUsedFractions = TreeMultiset.create();
        @GuardedBy("this")
        private final Set<CacheAccount> cacheAccounts = new LinkedHashSet<>();
        @GuardedBy("this")
        private final Deque<Pending> pending = new ArrayDeque<>();
        @GuardedBy("this")
        private long budget;
        @GuardedBy("this")
        private long totalBytes;
        // bytes on the device that no account wrote
        @GuardedBy("this")
        private long foreignBytes;
        // reserved bytes that accounts have not written yet
        @GuardedBy("this")
        private long unwrittenBytes;
        @GuardedBy("this")
        private long writtenBytes;
        // lowest value of the written bytes since the last reading started
        @GuardedBy("this")
        private long writtenBytesFloor;
        // readings are numbered in the order they start
        @GuardedBy("this")
        private long startedReadings;
        // number of the reading the pool is settled on
        @GuardedBy("this")
        private long settledReading;
        // number of the first reading that starts after the last release, since released bytes can still be on disk before it
        @GuardedBy("this")
        private long readingAfterRelease;
        // bytes of the waiting reservations
        @GuardedBy("this")
        private long pendingBytes;
        // bytes the cache accounts held at the last reading
        @GuardedBy("this")
        private long cachesUsedBytes;
        // present while the space of the device is unknown
        @GuardedBy("this")
        private Optional<IOException> deviceFailure = Optional.empty();
        @GuardedBy("this")
        private Optional<ReclaimRound> activeReclaimRound = Optional.empty();
        private volatile long lastRefreshNanos = ticker.read() - REFRESH_INTERVAL.roundTo(NANOSECONDS);

        private DiskPool(DiskDevice device)
        {
            this.device = requireNonNull(device, "device is null");
        }

        public synchronized void add(ReservationAccount account)
        {
            maxUsedFractions.add(account.maxUsedFraction);
            updateBudget();
            updateAllowances();
        }

        public synchronized void add(CacheAccount account)
        {
            cacheAccounts.add(account);
            cachesUsedBytes = saturatedAdd(cachesUsedBytes, account.used);
            updateAllowances();
        }

        public CompletableFuture<Boolean> reserve(ReservationAccount account, long bytes)
        {
            if (bytes == 0) {
                synchronized (this) {
                    checkState(!account.closed, "Account %s is closed", account);
                }
                return completedFuture(true);
            }
            Optional<CompletableFuture<Boolean>> reservation = tryReserve(account, bytes, false);
            if (reservation.isEmpty()) {
                refresh(readingForGrant());
                reservation = tryReserve(account, bytes, true);
            }
            if (reservation.isPresent()) {
                return reservation.get();
            }
            // a release during the refresh asks for another reading, which the executor takes
            CompletableFuture<Boolean> result = new CompletableFuture<>();
            reserveOnExecutor(account, bytes, result);
            return result;
        }

        /**
         * Retries a reservation on the executor until no release happens during its reading.
         */
        private void reserveOnExecutor(ReservationAccount account, long bytes, CompletableFuture<Boolean> result)
        {
            boolean scheduled = tryExecute(() -> {
                if (result.isDone()) {
                    // the caller gave up on the reservation
                    return;
                }
                try {
                    refresh(readingAfterRelease());
                    Optional<CompletableFuture<Boolean>> reservation = tryReserve(account, bytes, true);
                    if (reservation.isPresent()) {
                        deliver(reservation.get(), account, bytes, result);
                    }
                    else {
                        reserveOnExecutor(account, bytes, result);
                    }
                }
                catch (Throwable e) {
                    result.completeExceptionally(e);
                }
            });
            if (!scheduled) {
                result.completeExceptionally(new IOException("Disk space manager is shut down"));
            }
        }

        /**
         * Passes the answer of {@code reservation} to {@code result}, and a caller that gives up on {@code result} to {@code reservation}.
         */
        private void deliver(CompletableFuture<Boolean> reservation, ReservationAccount account, long bytes, CompletableFuture<Boolean> result)
        {
            reservation.whenComplete((granted, failure) -> {
                if (failure != null) {
                    result.completeExceptionally(failure);
                }
                else if (!result.complete(granted) && granted) {
                    // the caller gave up on the reservation, so the granted bytes go back
                    returnGranted(account, bytes);
                }
            });
            result.whenComplete((_, failure) -> {
                if (failure != null) {
                    reservation.completeExceptionally(failure);
                }
            });
        }

        /**
         * Returns empty when the grant needs a newer reading.
         * After a refresh only a release asks for one, since its bytes can still be on disk.
         */
        private Optional<CompletableFuture<Boolean>> tryReserve(ReservationAccount account, long bytes, boolean afterRefresh)
        {
            Pending reservation;
            Actions actions;
            synchronized (this) {
                checkState(!account.closed, "Account %s is closed", account);
                long requiredReading;
                if (afterRefresh) {
                    requiredReading = readingAfterRelease;
                }
                else {
                    requiredReading = readingForGrant();
                }
                if (settledReading < requiredReading) {
                    return Optional.empty();
                }
                if (deviceFailure.isPresent()) {
                    // nothing is granted while the space of the device is unknown
                    return Optional.of(failedFuture(deviceFailure.get()));
                }
                long reservableBytes = reservableBytes();
                if (bytes <= saturatedSubtract(reservableBytes, cachesUsedBytes)) {
                    account.unwritten += bytes;
                    unwrittenBytes += bytes;
                    updateAllowances();
                    return Optional.of(completedFuture(true));
                }
                if (bytes > saturatedSubtract(reservableBytes, cachesRetainedBytes())) {
                    // cache accounts cannot free enough
                    return Optional.of(completedFuture(false));
                }
                reservation = new Pending(account, bytes, new CompletableFuture<>());
                pending.add(reservation);
                pendingBytes += bytes;
                // cache accounts free the missing bytes, measured on the last reading
                actions = settle();
            }
            // a reservation the caller gives up on stops counting against later ones
            reservation.future().whenComplete((_, failure) -> {
                if (failure != null) {
                    abandon(reservation);
                }
            });
            run(actions);
            return Optional.of(reservation.future());
        }

        /**
         * Returns the number of the earliest reading a grant can rely on.
         * A grant needs a reading that starts now when
         * <ul>
         * <li>the device could not be read, since it may have recovered
         * <li>cache accounts exist, since a cache may have grown
         * <li>the last reading is stale, since it may miss writes of other users of the device
         * </ul>
         * Otherwise the first reading after the last release is enough.
         */
        private synchronized long readingForGrant()
        {
            if (deviceFailure.isPresent() || !cacheAccounts.isEmpty() || isStale()) {
                return nextReading();
            }
            return readingAfterRelease;
        }

        private synchronized long readingAfterRelease()
        {
            return readingAfterRelease;
        }

        /**
         * Records that released bytes can still be on disk and returns the number of the first reading that starts after the release.
         */
        @GuardedBy("this")
        private long markReleased()
        {
            readingAfterRelease = nextReading();
            return readingAfterRelease;
        }

        /**
         * Returns the number of the next reading to start, which sees every change the pool has now.
         */
        private synchronized long nextReading()
        {
            return startedReadings + 1;
        }

        private void abandon(Pending reservation)
        {
            synchronized (this) {
                if (!pending.remove(reservation)) {
                    return;
                }
                pendingBytes -= reservation.bytes();
                updateAllowances();
            }
            settleWaiting();
        }

        public void addWrittenBytes(ReservationAccount account, long bytes)
        {
            if (bytes == 0) {
                return;
            }
            Actions actions = NO_ACTIONS;
            synchronized (this) {
                if (account.closed) {
                    return;
                }
                long reservedBytes = min(bytes, account.unwritten);
                account.unwritten -= reservedBytes;
                unwrittenBytes -= reservedBytes;
                account.written = saturatedAdd(account.written, bytes);
                writtenBytes = saturatedAdd(writtenBytes, bytes);
                if (bytes > reservedBytes) {
                    // bytes written without a reservation are on disk, so cache accounts make room for them
                    actions = settle();
                }
            }
            run(actions);
        }

        public void releaseReserved(ReservationAccount account, long bytes)
        {
            if (bytes == 0) {
                return;
            }
            synchronized (this) {
                if (account.closed) {
                    // closing released every byte
                    return;
                }
                checkArgument(bytes <= account.unwritten, "Releasing %s bytes of %s reserved by %s", bytes, account.unwritten, account);
                account.unwritten -= bytes;
                unwrittenBytes -= bytes;
                updateAllowances();
            }
            settleWaiting();
        }

        /**
         * Returns the bytes of a grant that its caller gave up on before it was delivered.
         */
        private void returnGranted(ReservationAccount account, long grantedBytes)
        {
            synchronized (this) {
                if (account.closed) {
                    return;
                }
                // the account can have written past its earlier reservations and used up bytes of this one
                long bytes = min(grantedBytes, account.unwritten);
                if (bytes == 0) {
                    return;
                }
                account.unwritten -= bytes;
                unwrittenBytes -= bytes;
                updateAllowances();
            }
            settleWaiting();
        }

        public void releaseWritten(ReservationAccount account, long bytes)
        {
            if (bytes == 0) {
                return;
            }
            synchronized (this) {
                if (account.closed) {
                    // closing released every byte
                    return;
                }
                checkArgument(bytes <= account.written, "Releasing %s bytes of %s written by %s", bytes, account.written, account);
                account.written -= bytes;
                writtenBytes -= bytes;
                writtenBytesFloor = min(writtenBytesFloor, writtenBytes);
                markReleased();
                updateAllowances();
            }
            settleWaiting();
        }

        public void close(ReservationAccount account)
        {
            List<Completion> refused = new ArrayList<>();
            long requiredReading;
            synchronized (this) {
                if (account.closed) {
                    return;
                }
                account.closed = true;
                unwrittenBytes -= account.unwritten;
                writtenBytes -= account.written;
                writtenBytesFloor = min(writtenBytesFloor, writtenBytes);
                account.unwritten = 0;
                account.written = 0;
                requiredReading = markReleased();
                maxUsedFractions.remove(account.maxUsedFraction);
                for (Iterator<Pending> iterator = pending.iterator(); iterator.hasNext(); ) {
                    Pending reservation = iterator.next();
                    if (reservation.account() == account) {
                        iterator.remove();
                        pendingBytes -= reservation.bytes();
                        refused.add(Completion.refused(reservation));
                    }
                }
                updateBudget();
                updateAllowances();
            }
            run(new Actions(refused, Optional.empty()));
            // files of the account that are still on disk count as foreign, and closes that overlap share one reading
            refresh(requiredReading);
            closePool(this, account.directory);
        }

        public void close(CacheAccount account)
        {
            long requiredReading;
            synchronized (this) {
                if (account.closed) {
                    return;
                }
                account.closed = true;
                cachesUsedBytes -= account.used;
                account.used = 0;
                account.allowedBytes = 0;
                requiredReading = markReleased();
                cacheAccounts.remove(account);
                updateAllowances();
            }
            // bytes of the cache that are still on disk count as foreign
            refresh(requiredReading);
            closePool(this, account.directory);
        }

        public long availableBytes(ReservationAccount account)
        {
            refreshIfStale();
            synchronized (this) {
                if (account.closed || deviceFailure.isPresent()) {
                    return 0;
                }
                return max(0, saturatedSubtract(reservableBytes(), cachesRetainedBytes()));
            }
        }

        /**
         * Reads the device on the executor and completes the returned future once the reading is applied.
         * The future fails when the device cannot be read or the manager is shut down.
         */
        public CompletableFuture<Void> refreshInBackground()
        {
            long requiredReading;
            synchronized (this) {
                if (deviceFailure.isPresent() && !isStale()) {
                    // the device is read again once the failed reading is stale
                    return failedFuture(deviceFailure.get());
                }
                requiredReading = nextReading();
            }
            CompletableFuture<Void> applied = new CompletableFuture<>();
            boolean scheduled = tryExecute(() -> {
                try {
                    refresh(requiredReading);
                    Optional<IOException> failure = deviceFailure();
                    if (failure.isPresent()) {
                        applied.completeExceptionally(failure.get());
                    }
                    else {
                        applied.complete(null);
                    }
                }
                catch (Throwable e) {
                    applied.completeExceptionally(e);
                }
            });
            if (!scheduled) {
                applied.completeExceptionally(new IOException("Disk space manager is shut down"));
            }
            return applied;
        }

        private synchronized Optional<IOException> deviceFailure()
        {
            return deviceFailure;
        }

        /**
         * Reads the device on the executor when the last reading is stale, so the cache never waits for it.
         */
        public void refreshInBackgroundIfStale()
        {
            if (isStale() && refreshScheduled.compareAndSet(false, true)) {
                boolean scheduled = tryExecute(() -> {
                    try {
                        refreshIfStale();
                    }
                    finally {
                        refreshScheduled.set(false);
                    }
                });
                if (!scheduled) {
                    refreshScheduled.set(false);
                }
            }
        }

        /**
         * Sets the bytes each cache account may hold. Runs on every change of the pool, so cache accounts read their part without the pool lock.
         */
        @GuardedBy("this")
        private void updateAllowances()
        {
            if (cacheAccounts.isEmpty()) {
                return;
            }
            long cachePool = max(0, reservableBytes());
            long freeBytes = saturatedSubtract(cachePool, cachesUsedBytes);
            long equalShare = max(0, saturatedSubtract(cachePool, cachesRetainedBytes())) / cacheAccounts.size();
            long level = 0;
            if (freeBytes < 0) {
                level = levelAfterFreeing(sortedReclaimableBytes(cacheAccounts), -freeBytes);
            }
            for (CacheAccount account : cacheAccounts) {
                long allowedBytes;
                if (freeBytes >= 0) {
                    // cache accounts growing between two readings split the free part
                    allowedBytes = saturatedAdd(account.used, freeBytes / cacheAccounts.size());
                }
                else {
                    allowedBytes = account.retainedBytes() + min(account.reclaimableBytes(), level);
                }
                // a cache account under its equal share keeps the share, so it does not shrink while another one fills the pool
                // the pool can then pass its budget until the next reading starts a reclaim
                account.allowedBytes = min(account.maxBytes, max(allowedBytes, saturatedAdd(account.retainedBytes(), equalShare)));
            }
        }

        /**
         * Bytes the cache accounts hold and do not give back.
         */
        @GuardedBy("this")
        private long cachesRetainedBytes()
        {
            long retainedBytes = 0;
            for (CacheAccount account : cacheAccounts) {
                retainedBytes = saturatedAdd(retainedBytes, account.retainedBytes());
            }
            return retainedBytes;
        }

        /**
         * Bytes left for reservations if cache accounts held nothing, negative when the pool is over its budget.
         * Subtract {@link #cachesRetainedBytes} for what reservations can get.
         */
        @GuardedBy("this")
        private long reservableBytes()
        {
            return saturatedSubtract(unreservedBytes(), pendingBytes);
        }

        /**
         * Bytes no granted reservation holds, including all that cache accounts hold.
         */
        @GuardedBy("this")
        private long unreservedBytes()
        {
            return saturatedSubtract(saturatedSubtract(budget, foreignBytes), saturatedAdd(unwrittenBytes, writtenBytes));
        }

        @GuardedBy("this")
        private void updateBudget()
        {
            double maxUsedFraction = 1.0;
            if (!maxUsedFractions.isEmpty()) {
                maxUsedFraction = maxUsedFractions.firstEntry().getElement();
            }
            budget = Math.round(totalBytes * maxUsedFraction);
        }

        private boolean isStale()
        {
            return ticker.read() - lastRefreshNanos >= REFRESH_INTERVAL.roundTo(NANOSECONDS);
        }

        private void refreshIfStale()
        {
            long requiredReading;
            synchronized (this) {
                if (!isStale()) {
                    return;
                }
                // callers that find the pool stale share the reading in progress
                requiredReading = settledReading + 1;
            }
            refresh(requiredReading);
        }

        /**
         * Reads the device outside the pool lock and settles the pool on the reading,
         * unless the pool is settled on reading {@code requiredReading} or a later one.
         */
        private void refresh(long requiredReading)
        {
            Actions actions;
            synchronized (refreshLock) {
                synchronized (this) {
                    // another thread can have refreshed while this one waited
                    if (settledReading >= requiredReading) {
                        return;
                    }
                }
                try {
                    Reading reading = read();
                    synchronized (this) {
                        actions = settleOn(reading);
                    }
                }
                catch (IOException e) {
                    synchronized (this) {
                        actions = failOn(e);
                    }
                }
            }
            run(actions);
        }

        /**
         * Settles waiting reservations on a new reading, since released bytes can still be on disk.
         */
        private void settleWaiting()
        {
            long requiredReading;
            synchronized (this) {
                if (pending.isEmpty()) {
                    return;
                }
                requiredReading = nextReading();
            }
            refresh(requiredReading);
        }

        private Reading read()
                throws IOException
        {
            Reading reading = readOnce();
            // Written bytes that change or are released while the device is read count as foreign, so the reading is taken again.
            // A cache that grows after the device is sampled still counts its growth as free until the next reading.
            for (int attempt = 1; attempt < MAX_READ_ATTEMPTS && writtenBytesChangedSince(reading); attempt++) {
                reading = readOnce();
            }
            if (deviceFailure().isPresent()) {
                log.info("Space of device %s can be read again", device);
            }
            return reading;
        }

        private Reading readOnce()
                throws IOException
        {
            List<CacheAccount> accounts;
            long writtenBytes;
            synchronized (this) {
                accounts = ImmutableList.copyOf(cacheAccounts);
                writtenBytes = this.writtenBytes;
                writtenBytesFloor = writtenBytes;
                startedReadings++;
            }
            long totalBytes;
            long usedBytes;
            try {
                totalBytes = device.totalBytes();
                usedBytes = max(0, totalBytes - device.usableBytes());
            }
            catch (IOException | RuntimeException e) {
                // an unreadable device is read again every second, so only the first failure is logged
                if (deviceFailure().isEmpty()) {
                    log.warn(e, "Cannot read space of device %s", device);
                }
                throw new IOException("Cannot read space of device " + device, e);
            }
            Map<CacheAccount, Long> cachesUsedBytes = new IdentityHashMap<>();
            ImmutableList.Builder<CacheAccount> unreadableCaches = ImmutableList.builder();
            for (CacheAccount account : accounts) {
                try {
                    cachesUsedBytes.put(account, CacheAccount.readUsedBytes(account.cache));
                }
                catch (RuntimeException e) {
                    log.warn(e, "Cannot read used bytes of %s", account);
                    unreadableCaches.add(account);
                }
            }
            return new Reading(totalBytes, usedBytes, writtenBytes, cachesUsedBytes, unreadableCaches.build());
        }

        private synchronized boolean writtenBytesChangedSince(Reading reading)
        {
            return writtenBytes != reading.writtenBytes() || readingAfterRelease > startedReadings;
        }

        /**
         * Settles the pool on a reading.
         */
        @GuardedBy("this")
        private Actions settleOn(Reading reading)
        {
            lastRefreshNanos = ticker.read();
            settledReading = startedReadings;
            apply(reading);
            return settle();
        }

        /**
         * Fails the waiting reservations, since nothing is granted while the space of the device is unknown.
         */
        @GuardedBy("this")
        private Actions failOn(IOException failure)
        {
            lastRefreshNanos = ticker.read();
            settledReading = startedReadings;
            deviceFailure = Optional.of(failure);
            List<Completion> failed = pending.stream()
                    .map(reservation -> Completion.failed(reservation, failure))
                    .collect(toImmutableList());
            pending.clear();
            pendingBytes = 0;
            updateAllowances();
            return new Actions(failed, Optional.empty());
        }

        @GuardedBy("this")
        private void apply(Reading reading)
        {
            for (Map.Entry<CacheAccount, Long> entry : reading.cachesUsedBytes().entrySet()) {
                CacheAccount account = entry.getKey();
                if (!account.closed) {
                    cachesUsedBytes = saturatedAdd(cachesUsedBytes - account.used, entry.getValue());
                    account.used = entry.getValue();
                    account.unreadable = false;
                }
            }
            for (CacheAccount account : reading.unreadableCaches()) {
                // the account keeps the bytes of its last reading
                account.unreadable = true;
            }
            totalBytes = reading.totalBytes();
            // Written bytes count at their lowest value since the reading started, so bytes released during the reading
            // count as foreign until the next one. Bytes an account wrote and has not reported yet count as foreign too,
            // while its reservation still holds them, so they count twice until it reports them and the device is read again.
            // Bytes an account reported before they reach the disk, such as those in the output buffer of a file,
            // lower the foreign bytes by as much until they are written.
            foreignBytes = max(0, reading.usedBytes() - saturatedAdd(writtenBytesFloor, cachesUsedBytes));
            deviceFailure = Optional.empty();
            updateBudget();
        }

        /**
         * Grants what the change of the pool made room for, asks cache accounts for the bytes that are still missing,
         * and answers every waiting reservation when no cache account can be asked.
         */
        @GuardedBy("this")
        private Actions settle()
        {
            List<Completion> completions = processPending();
            Optional<ReclaimRound> reclaimRound = startReclaimRound();
            if (!pending.isEmpty() && activeReclaimRound.isEmpty()) {
                completions = ImmutableList.<Completion>builder()
                        .addAll(completions)
                        .addAll(answerWaiting())
                        .build();
            }
            updateAllowances();
            if (completions.isEmpty() && reclaimRound.isEmpty()) {
                return NO_ACTIONS;
            }
            return new Actions(completions, reclaimRound);
        }

        /**
         * Grants waiting reservations in order and refuses the ones that can never fit.
         */
        @GuardedBy("this")
        private List<Completion> processPending()
        {
            if (pending.isEmpty()) {
                return ImmutableList.of();
            }
            List<Completion> completions = new ArrayList<>();
            while (!pending.isEmpty()) {
                Pending head = pending.peek();
                long availableBytes = unreservedBytes();
                boolean granted = head.bytes() <= saturatedSubtract(availableBytes, cachesUsedBytes);
                if (!granted && head.bytes() <= saturatedSubtract(availableBytes, cachesRetainedBytes())) {
                    break;
                }
                pending.poll();
                pendingBytes -= head.bytes();
                if (granted) {
                    completions.add(grant(head));
                }
                else {
                    completions.add(Completion.refused(head));
                }
            }
            return completions;
        }

        @GuardedBy("this")
        private Completion grant(Pending reservation)
        {
            reservation.account().unwritten += reservation.bytes();
            unwrittenBytes += reservation.bytes();
            return Completion.granted(reservation);
        }

        /**
         * Grants each waiting reservation that fits, in order, and refuses the rest.
         */
        @GuardedBy("this")
        private List<Completion> answerWaiting()
        {
            ImmutableList.Builder<Completion> completions = ImmutableList.builder();
            for (Pending reservation : pending) {
                completions.add(grantIfFits(reservation));
            }
            pending.clear();
            pendingBytes = 0;
            return completions.build();
        }

        @GuardedBy("this")
        private Completion grantIfFits(Pending reservation)
        {
            if (reservation.bytes() <= saturatedSubtract(unreservedBytes(), cachesUsedBytes)) {
                return grant(reservation);
            }
            return Completion.refused(reservation);
        }

        /**
         * Asks cache accounts to give back what they hold beyond what reservations leave them, unless a reclaim is in flight.
         * The bytes of a cache account that cannot be asked stay where they are, so the other cache accounts cover for them.
         */
        @GuardedBy("this")
        private Optional<ReclaimRound> startReclaimRound()
        {
            if (activeReclaimRound.isPresent()) {
                return Optional.empty();
            }
            long excessBytes = saturatedSubtract(cachesUsedBytes, max(0, reservableBytes()));
            if (excessBytes <= 0) {
                return Optional.empty();
            }
            List<CacheAccount> reclaimable = cacheAccounts.stream()
                    .filter(DiskPool::isReclaimable)
                    .collect(toImmutableList());
            // shrink the cache accounts that can give back the most first, down to a common level that frees the excess
            long level = levelAfterFreeing(sortedReclaimableBytes(reclaimable), excessBytes);
            List<ReclaimRequest> requests = reclaimable.stream()
                    .filter(account -> account.reclaimableBytes() > level)
                    .map(account -> new ReclaimRequest(account, account.reclaimableBytes() - level))
                    .collect(toImmutableList());
            if (requests.isEmpty()) {
                return Optional.empty();
            }
            activeReclaimRound = Optional.of(new ReclaimRound(requests, usedBytes(requests), ImmutableList.copyOf(pending)));
            return activeReclaimRound;
        }

        /**
         * Returns whether the cache account can be asked to give bytes back.
         * It cannot while a request that outlived its reclaim still runs, or while its used bytes cannot be read.
         */
        private static boolean isReclaimable(CacheAccount account)
        {
            return !account.unreadable && account.reclaim.isDone();
        }

        @GuardedBy("this")
        private long usedBytes(List<ReclaimRequest> requests)
        {
            long usedBytes = 0;
            for (ReclaimRequest request : requests) {
                usedBytes = saturatedAdd(usedBytes, request.account().used);
            }
            return usedBytes;
        }

        private void run(Actions actions)
        {
            if (!actions.completions().isEmpty()) {
                execute(() -> complete(actions.completions()));
            }
            // cache accounts are asked on the executor, so the caller that started the round does not run their code
            actions.reclaimRound().ifPresent(round -> execute(() -> requestReclaims(round)));
        }

        private void complete(List<Completion> completions)
        {
            for (Completion completion : completions) {
                Pending reservation = completion.reservation();
                try {
                    if (completion.failure().isPresent()) {
                        reservation.future().completeExceptionally(completion.failure().get());
                    }
                    else if (!reservation.future().complete(completion.granted()) && completion.granted()) {
                        // the caller gave up on the reservation, so the granted bytes go back
                        returnGranted(reservation.account(), reservation.bytes());
                    }
                }
                catch (RuntimeException e) {
                    // the other reservations still get their answer
                    log.warn(e, "Completing the reservation of %s bytes by %s failed", reservation.bytes(), reservation.account());
                }
            }
        }

        private void requestReclaims(ReclaimRound round)
        {
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (ReclaimRequest request : round.requests()) {
                futures.add(requestReclaim(request));
            }
            synchronized (this) {
                for (int index = 0; index < futures.size(); index++) {
                    round.requests().get(index).account().reclaim = futures.get(index);
                }
            }
            // only the timeout fails the reclaim, a failed cache account counts as an answer
            CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                    .orTimeout(reclaimTimeout.roundTo(NANOSECONDS), NANOSECONDS)
                    .whenCompleteAsync((_, timeout) -> reclaimRoundDone(timeout != null), LocalDiskSpaceManager.this::execute);
        }

        private CompletableFuture<Void> requestReclaim(ReclaimRequest request)
        {
            try {
                return requireNonNull(request.account().reclaim(request.bytes()), "reclaim returned null")
                        .exceptionally(failure -> {
                            log.warn(failure, "Reclaim of %s bytes from %s failed", request.bytes(), request.account());
                            return null;
                        });
            }
            catch (Throwable e) {
                // an escaping failure would leave the reclaim round open
                log.warn(e, "Reclaim of %s bytes from %s failed", request.bytes(), request.account());
                return completedFuture(null);
            }
        }

        private void reclaimRoundDone(boolean timedOut)
        {
            if (timedOut) {
                // a request that still runs keeps its cache account from being asked again until it completes
                log.warn("Reclaim on device %s did not finish in %s", device, reclaimTimeout);
            }
            Actions actions;
            synchronized (refreshLock) {
                try {
                    Reading reading = read();
                    synchronized (this) {
                        actions = finishReclaimRound(reading, timedOut);
                    }
                }
                catch (IOException e) {
                    synchronized (this) {
                        activeReclaimRound = Optional.empty();
                        actions = failOn(e);
                    }
                }
            }
            run(actions);
        }

        /**
         * Settles the pool on the reading taken once the active reclaim round is done.
         */
        @GuardedBy("this")
        private Actions finishReclaimRound(Reading reading, boolean timedOut)
        {
            ReclaimRound finished = activeReclaimRound.orElseThrow();
            activeReclaimRound = Optional.empty();
            lastRefreshNanos = ticker.read();
            settledReading = startedReadings;
            apply(reading);
            List<Completion> completions = new ArrayList<>(processPending());
            boolean freed = !timedOut && usedBytes(finished.requests()) < finished.usedAtStart();
            if (!freed) {
                // the waiters of the round that fit are granted and the rest are refused,
                // and reservations that joined during the reclaim get a reclaim of their own
                for (Pending reservation : finished.waiters()) {
                    if (pending.remove(reservation)) {
                        pendingBytes -= reservation.bytes();
                        completions.add(grantIfFits(reservation));
                    }
                }
            }
            if (freed || !pending.isEmpty()) {
                Actions next = settle();
                completions.addAll(next.completions());
                return new Actions(completions, next.reclaimRound());
            }
            // the next change of the pool asks the cache accounts again
            updateAllowances();
            return new Actions(completions, Optional.empty());
        }
    }

    private static long[] sortedReclaimableBytes(Collection<CacheAccount> accounts)
    {
        return accounts.stream()
                .mapToLong(CacheAccount::reclaimableBytes)
                .sorted()
                .toArray();
    }

    /**
     * Returns the level the largest of the sorted values shrink to so that together they lose {@code bytes}.
     */
    private static long levelAfterFreeing(long[] sortedBytes, long bytes)
    {
        long remaining = bytes;
        for (int index = sortedBytes.length - 1; index >= 0; index--) {
            int count = sortedBytes.length - index;
            long current = sortedBytes[index];
            long next = 0;
            if (index > 0) {
                next = sortedBytes[index - 1];
            }
            long freed = saturatedMultiply(count, current - next);
            if (freed >= remaining) {
                return current - Math.ceilDiv(remaining, count);
            }
            remaining -= freed;
        }
        return 0;
    }

    private static final class ReservationAccount
            implements DiskSpaceReservationAccount
    {
        private final DiskPool pool;
        private final String name;
        private final Path directory;
        private final double maxUsedFraction;

        // the fields below are guarded by the lock of the owning pool
        // reserved bytes that are not on disk yet
        private long unwritten;
        private long written;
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
        public void addWrittenBytes(long bytes)
        {
            checkArgument(bytes >= 0, "bytes is negative");
            pool.addWrittenBytes(this, bytes);
        }

        @Override
        public void releaseReserved(long bytes)
        {
            checkArgument(bytes >= 0, "bytes is negative");
            pool.releaseReserved(this, bytes);
        }

        @Override
        public void releaseWritten(long bytes)
        {
            checkArgument(bytes >= 0, "bytes is negative");
            pool.releaseWritten(this, bytes);
        }

        @Override
        public long getAvailableBytes()
        {
            return pool.availableBytes(this);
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

    private static final class CacheAccount
            implements DiskSpaceCacheAccount
    {
        private final DiskPool pool;
        private final String name;
        private final Path directory;
        private final long maxBytes;
        private final long minimumBytes;
        private final ReclaimableDiskCache cache;

        // the fields below are guarded by the lock of the owning pool
        // bytes the account held when the pool last read the device
        private long used;
        // the last read of the used bytes failed
        private boolean unreadable;
        // last request made to the cache
        private CompletableFuture<Void> reclaim = completedFuture(null);
        private boolean closed;
        // written under the lock of the owning pool on every change of the pool
        private volatile long allowedBytes;

        private CacheAccount(DiskPool pool, String name, Path directory, long maxBytes, long minimumBytes, ReclaimableDiskCache cache, long used)
        {
            this.pool = pool;
            this.name = name;
            this.directory = directory;
            this.maxBytes = maxBytes;
            this.minimumBytes = minimumBytes;
            this.cache = cache;
            this.used = used;
        }

        private long retainedBytes()
        {
            return min(used, minimumBytes);
        }

        private long reclaimableBytes()
        {
            return used - retainedBytes();
        }

        private static long readMinimumBytes(ReclaimableDiskCache cache)
        {
            try (ThreadContextClassLoader _ = new ThreadContextClassLoader(cache.getClass().getClassLoader())) {
                return max(0, cache.getMinimumBytes());
            }
        }

        private static long readUsedBytes(ReclaimableDiskCache cache)
        {
            try (ThreadContextClassLoader _ = new ThreadContextClassLoader(cache.getClass().getClassLoader())) {
                return max(0, cache.getUsedBytes());
            }
        }

        private CompletableFuture<Void> reclaim(long bytes)
        {
            try (ThreadContextClassLoader _ = new ThreadContextClassLoader(cache.getClass().getClassLoader())) {
                return cache.reclaim(bytes);
            }
        }

        @Override
        public long getAllowedBytes()
        {
            pool.refreshInBackgroundIfStale();
            return allowedBytes;
        }

        @Override
        public CompletableFuture<Void> refresh()
        {
            return pool.refreshInBackground();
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
