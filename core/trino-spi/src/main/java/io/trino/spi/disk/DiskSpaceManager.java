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

import java.nio.file.Path;

/**
 * Shares the local disk that holds a directory between the components of this node.
 * All accounts whose directories sit on the same device draw from one budget.
 * Bytes on the device that no account holds count against the budget, and the device
 * stays at or under the lowest {@code maxUsedFraction} that any open account asks for.
 */
@Unstable
public interface DiskSpaceManager
{
    /**
     * Opens an account that keeps every byte it reserves until it releases it.
     * Reservations are granted ahead of cache bytes.
     */
    DiskSpaceReservationAccount createReservationAccount(String name, Path directory, double maxUsedFraction);

    /**
     * Opens an account for a cache. {@code space} is read for the bytes the cache holds and asked to give back what it holds beyond its allowance.
     * Caches share the budget left over by reservations equally and may borrow another cache's unused share.
     * Caches that together hold more than reservations leave them are asked to give the excess back, largest first.
     * {@code maxBytes} is the most the cache may hold on its own, {@code Long.MAX_VALUE} for no limit.
     */
    DiskSpaceCacheAccount createCacheAccount(String name, Path directory, long maxBytes, double maxUsedFraction, ReclaimableDiskSpace space);
}
