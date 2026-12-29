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
package io.trino.blob.cache.local;

import com.google.errorprone.annotations.ThreadSafe;
import io.airlift.stats.DistributionStat;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

/**
 * Reads of a single catalog.
 */
@ThreadSafe
public class LocalBlobCacheStats
{
    private final DistributionStat externalReads = new DistributionStat();
    private final DistributionStat cacheReads = new DistributionStat();

    @Managed
    @Nested
    public DistributionStat getExternalReads()
    {
        return externalReads;
    }

    @Managed
    @Nested
    public DistributionStat getCacheReads()
    {
        return cacheReads;
    }

    /**
     * Fraction of read bytes served from the cache, over the cache's lifetime.
     */
    @Managed
    public double getHitRatio()
    {
        double cachedBytes = cacheReads.getAllTime().getTotal();
        double totalBytes = cachedBytes + externalReads.getAllTime().getTotal();
        if (totalBytes == 0) {
            return 0;
        }
        return cachedBytes / totalBytes;
    }

    public void recordCacheRead(int length)
    {
        cacheReads.add(length);
    }

    public void recordExternalRead(int length)
    {
        externalReads.add(length);
    }
}
