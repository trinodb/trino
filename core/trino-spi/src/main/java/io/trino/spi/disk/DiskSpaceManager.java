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

import java.nio.file.Path;

/**
 * Budgets the local disk of a node between spilling, temporary files and caches.
 * Accounts of directories on the same device share one budget, which is the device size
 * times the lowest {@code maxUsedFraction} of its reservation accounts.
 * Reservations are granted only within the budget.
 * Caches give space back after they are asked, so the device can stay over the budget until they have.
 * <p>
 * The creator of an account owns it and closes it.
 * Creating an account can read the space of the device on the calling thread.
 */
@ThreadSafe
@Unstable
public interface DiskSpaceManager
{
    /**
     * Manager without a budget, which grants every reservation and allows every cache its maximum.
     * Its accounts skip the argument and close checks.
     */
    DiskSpaceManager NO_OP = new NoOpDiskSpaceManager();

    /**
     * Opens an account for temporary data, which reserves space before it writes.
     * A device that fills up fails every writer on it, so the lowest fraction of its accounts limits all of them.
     *
     * @param name label of the account in logs and error messages
     * @param directory directory on the device the account writes to, used only to find the device
     * @param maxUsedFraction fraction of the device that may be in use, between 0 and 1
     */
    DiskSpaceReservationAccount createReservationAccount(String name, Path directory, double maxUsedFraction);

    /**
     * Opens an account for a cache, which holds up to {@code maxBytes} of the space that reservations leave.
     *
     * @param name label of the account in logs and error messages
     * @param directory directory on the device the cache writes to, used only to find the device
     * @param maxBytes most bytes the cache may hold on the device
     * @param cache cache that the manager reads and asks to give space back
     */
    DiskSpaceCacheAccount createCacheAccount(String name, Path directory, long maxBytes, ReclaimableDiskCache cache);
}
