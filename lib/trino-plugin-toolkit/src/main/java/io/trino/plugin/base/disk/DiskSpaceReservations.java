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
package io.trino.plugin.base.disk;

import io.trino.spi.TrinoException;
import io.trino.spi.disk.DiskSpaceReservationAccount;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;

public final class DiskSpaceReservations
{
    private DiskSpaceReservations() {}

    /**
     * Reserves {@code bytes} and blocks until they are granted or refused.
     * An interrupted caller holds nothing, since a grant that arrives later is released.
     */
    public static boolean reserveAndWait(DiskSpaceReservationAccount account, long bytes)
    {
        CompletableFuture<Boolean> reservation = account.reserve(bytes);
        try {
            return reservation.get();
        }
        catch (InterruptedException e) {
            reservation.thenAccept(granted -> {
                if (granted) {
                    account.release(bytes);
                }
            });
            Thread.currentThread().interrupt();
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Interrupted while waiting for disk space", e);
        }
        catch (ExecutionException e) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to reserve disk space", e.getCause());
        }
    }
}
