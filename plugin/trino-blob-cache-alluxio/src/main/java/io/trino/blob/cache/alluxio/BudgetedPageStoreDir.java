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
import io.trino.spi.disk.ReclaimableDiskSpace;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.locks.Lock;

import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/**
 * Cache directory whose capacity is what its disk space account may hold, so Alluxio evicts down to the budget.
 * The account reads the bytes Alluxio counts for the directory and takes space back by evicting pages
 * on the reclaim executor, so the tenant that asked never deletes cache files itself.
 */
final class BudgetedPageStoreDir
        extends LocalPageStoreDir
        implements ReclaimableDiskSpace
{
    private final ExecutorService reclaimExecutor;
    private final DiskSpaceCacheAccount account;

    private volatile PageMetaStore metaStore;
    private volatile CacheManager cacheManager;

    BudgetedPageStoreDir(
            PageStoreOptions pageStoreOptions,
            PageStore pageStore,
            CacheEvictor evictor,
            DiskSpaceManager diskSpaceManager,
            ExecutorService reclaimExecutor)
    {
        super(pageStoreOptions, pageStore, evictor);
        this.reclaimExecutor = requireNonNull(reclaimExecutor, "reclaimExecutor is null");
        this.account = diskSpaceManager.createCacheAccount("alluxio-cache", getRootPath(), super.getCapacityBytes(), 1.0, this);
    }

    DiskSpaceCacheAccount getAccount()
    {
        return account;
    }

    void bind(PageMetaStore metaStore, CacheManager cacheManager)
    {
        this.metaStore = requireNonNull(metaStore, "metaStore is null");
        this.cacheManager = requireNonNull(cacheManager, "cacheManager is null");
    }

    @Override
    public long getCapacityBytes()
    {
        CacheManager cacheManager = this.cacheManager;
        if (cacheManager == null || cacheManager.state() != CacheManager.State.READ_WRITE) {
            // pages restored from disk take no new space
            return super.getCapacityBytes();
        }
        return min(super.getCapacityBytes(), account.getAllowedBytes());
    }

    @Override
    public long getUsedBytes()
    {
        return getCachedBytes();
    }

    @Override
    public CompletableFuture<Void> reclaim(long bytes)
    {
        if (reclaimExecutor.isShutdown()) {
            return CompletableFuture.completedFuture(null);
        }
        return CompletableFuture.runAsync(() -> evict(bytes), reclaimExecutor);
    }

    private void evict(long bytes)
    {
        PageMetaStore metaStore = this.metaStore;
        CacheManager cacheManager = this.cacheManager;
        if (metaStore == null || cacheManager == null) {
            // the cache is still being created and holds only restored pages
            return;
        }
        long freed = 0;
        while (freed < bytes) {
            PageInfo victim = pickVictim(metaStore);
            if (victim == null) {
                return;
            }
            if (cacheManager.delete(victim.getPageId())) {
                freed += victim.getPageSize();
            }
            else if (cacheManager.state() != CacheManager.State.READ_WRITE) {
                // Alluxio deletes pages only once it has restored the cache
                return;
            }
        }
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
