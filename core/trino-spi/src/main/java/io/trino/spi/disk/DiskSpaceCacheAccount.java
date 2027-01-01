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
import io.trino.spi.UncheckedCloseable;
import io.trino.spi.Unstable;

import java.util.concurrent.CompletableFuture;

/**
 * Share of a device budget held by a cache.
 */
@ThreadSafe
@Unstable
public interface DiskSpaceCacheAccount
        extends UncheckedCloseable
{
    /**
     * Returns the bytes the cache may hold now, between 0 and its maximum.
     * The value moves with the other users of the device, so the cache reads it before it grows and stays within it.
     * A cache is allowed at least what it holds of its minimum, plus an equal share of the space that reservations and those minimums leave,
     * so the caches of a device together can hold more than that space until the larger ones give space back.
     * The manager asks for space through {@link ReclaimableDiskCache#reclaim} when they together hold more than reservations leave.
     * The call returns 0 on a closed account.
     * It does not read the device on the calling thread.
     */
    long getAllowedBytes();

    /**
     * Reads the device and its caches again without waiting for the reading.
     * The returned future completes once {@link #getAllowedBytes()} reflects that reading.
     * It fails when the device cannot be read or the manager has shut down.
     * A recent read failure can be returned without another read.
     */
    CompletableFuture<Void> refresh();

    /**
     * Takes the cache out of the budget.
     * The bytes it still holds count as used by others from the next reading of the device.
     */
    @Override
    void close();
}
