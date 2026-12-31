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
package io.trino.filesystem.azure;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ticker;
import com.google.common.cache.CacheBuilder;
import io.trino.cache.NonEvictableCache;

import java.io.IOException;
import java.time.Duration;

import static io.trino.cache.SafeCaches.buildNonEvictableCache;

/**
 * Caches whether hierarchical namespace (HNS) is enabled per storage account within one factory.
 * Entries are bounded and expire after write so account upgrades are observed eventually,
 * and transient or authorization failures are never cached.
 */
final class AzureHierarchicalNamespaceCache
{
    private static final Duration CACHE_TTL = Duration.ofMinutes(10);
    private static final long MAX_CACHE_SIZE = 10_000;

    private final NonEvictableCache<String, Boolean> cache;

    AzureHierarchicalNamespaceCache()
    {
        this(Ticker.systemTicker());
    }

    @VisibleForTesting
    AzureHierarchicalNamespaceCache(Ticker ticker)
    {
        cache = buildNonEvictableCache(CacheBuilder.newBuilder()
                .expireAfterWrite(CACHE_TTL)
                .maximumSize(MAX_CACHE_SIZE)
                .ticker(ticker));
    }

    boolean isHierarchicalNamespaceEnabled(String account, Probe probe)
            throws IOException
    {
        Boolean cached = cache.getIfPresent(account);
        if (cached != null) {
            return cached;
        }

        // Allow duplicate probes on cold misses so callers never wait for another caller's request.
        boolean enabled = probe.probe();
        cache.put(account, enabled);
        return enabled;
    }

    @FunctionalInterface
    interface Probe
    {
        boolean probe()
                throws IOException;
    }
}
