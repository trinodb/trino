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
package io.trino.spi.disk;

import com.google.errorprone.annotations.ThreadSafe;
import io.trino.spi.Unstable;

import java.util.concurrent.CompletableFuture;

/**
 * Cache on a device, which the manager reads and asks to give space back.
 * The manager calls it from any thread, starting inside {@link DiskSpaceManager#createCacheAccount}.
 * Calls already scheduled can still arrive after its account closes.
 */
@ThreadSafe
@Unstable
public interface ReclaimableDiskCache
{
    /**
     * Returns the bytes the cache holds on the device.
     * The manager calls this often and on threads that reserve or write, so it must not block.
     * Bytes freed for a reclaim are no longer counted once the future of that reclaim completes.
     */
    long getUsedBytes();

    /**
     * Returns the bytes the cache never gives back, so reservations do not count on them.
     * They are not set aside for a cache that holds less.
     * The manager reads this once, when it opens the account.
     */
    default long getMinimumBytes()
    {
        return 0;
    }

    /**
     * Asks the cache to free bytes.
     * The call must not wait for the space. It returns right away and the cache frees the space in the returned future,
     * which completes once the cache has freed what it can without going below its minimum.
     * The manager calls this on its own threads until it shuts down, and on any thread after that.
     */
    CompletableFuture<Void> reclaim(long bytes);
}
