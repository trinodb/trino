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
package io.trino.blob.cache.alluxio;

import alluxio.client.file.cache.CacheManager;
import alluxio.client.file.cache.PageInfo;
import alluxio.client.file.cache.PageMetaStore;
import alluxio.client.file.cache.PageStore;
import alluxio.client.file.cache.evictor.CacheEvictor;
import alluxio.client.file.cache.store.LocalPageStoreDir;
import alluxio.client.file.cache.store.PageStoreOptions;
import io.trino.spi.disk.DiskSpaceCacheAccount;
import io.trino.spi.disk.DiskSpaceManager;
import io.trino.spi.disk.ReclaimableDiskCache;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Lock;

import static alluxio.client.file.cache.CacheManager.State.NOT_IN_USE;
import static alluxio.client.file.cache.CacheManager.State.READ_WRITE;
import static java.lang.Math.max;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.concurrent.CompletableFuture.runAsync;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

/**
 * Cache directory whose capacity is what its disk space account may hold, so Alluxio evicts down to the budget.
 * The account reads the bytes Alluxio counts for the directory and takes space back by evicting pages
 * on the reclaim executor, so the thread that asked for space never deletes cache files itself.
 */
final class BudgetedPageStoreDir
        extends LocalPageStoreDir
        implements ReclaimableDiskCache
{
    private static final long WRITABLE_POLL_MILLIS = 100;
    private static final long RESTORE_PENDING = -1;

    private final ExecutorService reclaimExecutor;
    private final DiskSpaceCacheAccount account;
    private volatile PageMetaStore metaStore;
    private volatile CacheManager cacheManager;
    // bytes restored from disk, set when the cache first becomes writable
    private final AtomicLong restoredBytes = new AtomicLong(RESTORE_PENDING);
    // set when a refresh for the restored pages is requested, and cleared only if that refresh fails
    private final AtomicBoolean refreshStarted = new AtomicBoolean();
    // true once the allowance reflects a reading of the writable cache
    private volatile boolean restoredBytesReported;

    BudgetedPageStoreDir(PageStoreOptions pageStoreOptions, PageStore pageStore, CacheEvictor evictor, DiskSpaceManager diskSpaceManager, ExecutorService reclaimExecutor)
    {
        super(pageStoreOptions, pageStore, evictor);
        this.reclaimExecutor = requireNonNull(reclaimExecutor, "reclaimExecutor is null");
        this.account = diskSpaceManager.createCacheAccount("alluxio-cache", getRootPath(), super.getCapacityBytes(), this);
    }

    DiskSpaceCacheAccount account()
    {
        return account;
    }

    void bind(PageMetaStore metaStore, CacheManager cacheManager)
    {
        this.metaStore = requireNonNull(metaStore, "metaStore is null");
        this.cacheManager = requireNonNull(cacheManager, "cacheManager is null");
    }

    // Alluxio calls this under its page metadata write lock
    @Override
    public long getCapacityBytes()
    {
        if (!isWritable()) {
            // pages restored from disk take no new space
            return super.getCapacityBytes();
        }
        if (restoredBytesReported) {
            return account.getAllowedBytes();
        }
        restoredBytes.compareAndSet(RESTORE_PENDING, getCachedBytes());
        if (refreshStarted.compareAndSet(false, true)) {
            // a reading taken from the writable cache counts the restored pages, and a later call asks again after a failed one
            account.refresh().whenComplete((_, failure) -> {
                if (failure == null) {
                    restoredBytesReported = true;
                }
                else {
                    refreshStarted.set(false);
                }
            });
        }
        // the allowance still counts the restored pages as bytes of another disk user
        return max(account.getAllowedBytes(), restoredBytes.get());
    }

    @Override
    public long getUsedBytes()
    {
        return getCachedBytes();
    }

    @Override
    public CompletableFuture<Void> reclaim(long bytes)
    {
        try {
            return runAsync(() -> evict(bytes), reclaimExecutor);
        }
        catch (RejectedExecutionException e) {
            return completedFuture(null);
        }
    }

    private boolean isWritable()
    {
        CacheManager cacheManager = this.cacheManager;
        return cacheManager != null && cacheManager.state() == READ_WRITE;
    }

    private void evict(long bytes)
    {
        if (!awaitWritable()) {
            return;
        }
        PageMetaStore metaStore = this.metaStore;
        CacheManager cacheManager = this.cacheManager;
        long freed = 0;
        while (freed < bytes && !reclaimExecutor.isShutdown()) {
            PageInfo victim = pickVictim(metaStore);
            if (victim == null) {
                return;
            }
            if (!cacheManager.delete(victim.getPageId()) && cacheManager.state() != READ_WRITE) {
                return;
            }
            // a page whose file delete fails has left the page metadata as well
            freed += victim.getPageSize();
        }
    }

    // Alluxio deletes pages only once it has restored the cache
    private boolean awaitWritable()
    {
        while (!reclaimExecutor.isShutdown()) {
            CacheManager cacheManager = this.cacheManager;
            if (cacheManager != null) {
                CacheManager.State state = cacheManager.state();
                if (state == READ_WRITE) {
                    return true;
                }
                if (state == NOT_IN_USE) {
                    return false;
                }
            }
            try {
                MILLISECONDS.sleep(WRITABLE_POLL_MILLIS);
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return false;
    }

    private PageInfo pickVictim(PageMetaStore metaStore)
    {
        Lock lock = metaStore.getLock().writeLock();
        lock.lock();
        try {
            return metaStore.evict(this);
        }
        finally {
            lock.unlock();
        }
    }
}
