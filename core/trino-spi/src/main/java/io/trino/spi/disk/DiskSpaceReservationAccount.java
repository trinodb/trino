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

import io.trino.spi.Unstable;

import java.io.Closeable;
import java.util.concurrent.CompletableFuture;

/**
 * Account that keeps every byte it reserves until it releases it.
 */
@Unstable
public interface DiskSpaceReservationAccount
        extends Closeable
{
    /**
     * Reserves {@code bytes}, asking caches to give space back when needed.
     * The future completes with {@code false} when the bytes cannot fit within the budget,
     * or when caches do not free them in time.
     */
    CompletableFuture<Boolean> reserve(long bytes);

    void release(long bytes);

    /**
     * Sets how many of the reserved bytes are not on disk yet.
     * An account that reserves well ahead of its writes reports this, since reserved bytes count as written otherwise.
     */
    void setUnwrittenBytes(long bytes);

    long getReservedBytes();

    /**
     * Returns the most this account may hold right now, including what it already holds.
     * This counts space caches still have to give back.
     */
    long getAllowedBytes();

    /**
     * Releases every byte this account holds and removes it from the budget.
     */
    @Override
    void close();
}
