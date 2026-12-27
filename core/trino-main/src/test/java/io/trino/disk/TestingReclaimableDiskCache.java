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

import com.google.common.collect.ImmutableList;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.spi.disk.ReclaimableDiskCache;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;

import static java.lang.Math.max;

/**
 * Cache on a testing device that frees the requested bytes when the test completes its reclaims.
 */
public final class TestingReclaimableDiskCache
        implements ReclaimableDiskCache
{
    private final AtomicLong usedBytes;
    @GuardedBy("this")
    private final List<Long> requestedBytes = new ArrayList<>();
    @GuardedBy("this")
    private final List<CompletableFuture<Void>> reclaims = new ArrayList<>();

    public TestingReclaimableDiskCache(TestingDiskDevice device, long usedBytes)
    {
        this.usedBytes = new AtomicLong(usedBytes);
        device.track(this.usedBytes::get);
    }

    @Override
    public long getUsedBytes()
    {
        return usedBytes.get();
    }

    @Override
    public synchronized CompletableFuture<Void> reclaim(long bytes)
    {
        requestedBytes.add(bytes);
        CompletableFuture<Void> reclaim = new CompletableFuture<>();
        reclaims.add(reclaim);
        return reclaim;
    }

    public synchronized int pendingReclaims()
    {
        return reclaims.size();
    }

    public void completeReclaims()
    {
        List<CompletableFuture<Void>> completed;
        synchronized (this) {
            for (long bytes : requestedBytes) {
                usedBytes.updateAndGet(used -> max(0, used - bytes));
            }
            requestedBytes.clear();
            completed = ImmutableList.copyOf(reclaims);
            reclaims.clear();
        }
        completed.forEach(reclaim -> reclaim.complete(null));
    }
}
