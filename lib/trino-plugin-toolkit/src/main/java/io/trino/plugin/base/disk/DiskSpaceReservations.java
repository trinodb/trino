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

import io.airlift.units.Duration;
import io.trino.spi.ErrorCodeSupplier;
import io.trino.spi.TrinoException;
import io.trino.spi.disk.DiskSpaceReservationAccount;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeoutException;

import static io.airlift.units.DataSize.succinctBytes;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;

/**
 * Bounded waits for disk space reservations.
 * <p>
 * Spill waits here on a spill thread. A sorted write waits here on a driver thread when it closes
 * an idle writer, rotates a file, flushes a sort buffer that a merge sink filled,
 * or flushes a sort buffer whose reservation was refused ahead of the flush.
 * Page sinks report every other sorted write reservation through the future of {@code appendPage} or {@code finish}.
 */
public final class DiskSpaceReservations
{
    public static final Duration DISK_SPACE_WAIT_TIMEOUT = new Duration(5, MINUTES);

    private DiskSpaceReservations() {}

    public enum Outcome
    {
        GRANTED,
        REFUSED,
        TIMED_OUT,
        CANCELLED,
    }

    /**
     * Blocks the calling thread until {@code reservation} of {@code bytes} is granted, refused, cancelled or the timeout passes.
     * A reservation that times out or whose caller is interrupted is given up, so it holds nothing.
     *
     * @throws IOException when the space of the device cannot be read
     */
    public static Outcome awaitReservation(DiskSpaceReservationAccount account, long bytes, CompletableFuture<Boolean> reservation, Duration timeout)
            throws IOException
    {
        // TODO: spillers, idle writer closes, file rotations, merge sinks and sort buffer flushes whose early reservation
        //  was refused should wait on the reservation without blocking a thread
        try {
            if (reservation.get(timeout.toMillis(), MILLISECONDS)) {
                return Outcome.GRANTED;
            }
            return Outcome.REFUSED;
        }
        catch (TimeoutException e) {
            giveUp(account, bytes, reservation);
            return Outcome.TIMED_OUT;
        }
        catch (CancellationException e) {
            return Outcome.CANCELLED;
        }
        catch (InterruptedException e) {
            giveUp(account, bytes, reservation);
            Thread.currentThread().interrupt();
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Interrupted while waiting for disk space", e);
        }
        catch (ExecutionException e) {
            if (e.getCause() instanceof IOException ioException) {
                throw ioException;
            }
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to reserve disk space", e.getCause());
        }
    }

    /**
     * Describes a reservation that ended without a grant.
     */
    public static TrinoException reservationFailure(ErrorCodeSupplier errorCode, Outcome outcome, long bytes, Duration timeout, String purpose, Path directory)
    {
        String message = switch (outcome) {
            case TIMED_OUT -> "Timed out after %s waiting for %s of disk space for %s in %s".formatted(timeout, succinctBytes(bytes), purpose, directory);
            case CANCELLED -> "Reservation of %s of disk space for %s in %s was cancelled".formatted(succinctBytes(bytes), purpose, directory);
            case REFUSED -> "Disk space budget refused %s for %s in %s".formatted(succinctBytes(bytes), purpose, directory);
            case GRANTED -> throw new IllegalArgumentException("Reservation was granted");
        };
        return new TrinoException(errorCode, message);
    }

    private static void giveUp(DiskSpaceReservationAccount account, long bytes, CompletableFuture<Boolean> reservation)
    {
        // a reservation granted before the cancel holds its bytes
        if (!reservation.cancel(false) && reservation.state() == Future.State.SUCCESS && reservation.resultNow()) {
            account.releaseReserved(bytes);
        }
    }
}
