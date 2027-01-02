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
package io.trino.execution.v2.spill;

import com.google.common.util.concurrent.ListenableFuture;
import io.trino.operator.SpillContext;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.TrinoException;
import io.trino.spi.disk.DiskSpaceReservationAccount;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

import static io.airlift.concurrent.MoreFutures.toListenableFuture;
import static io.airlift.units.DataSize.succinctBytes;
import static io.trino.execution.v2.spill.LocalSpillStorage.MAX_BUFFER_BYTES;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.OUT_OF_SPILL_SPACE;
import static java.util.Objects.requireNonNull;

/// What the local file of one run takes: disk space, which is reserved before
/// the run writes to it, and spill charged to the operator or task that writes it.
/// The file closes this once it is deleted, on any thread. That releases
/// everything, whatever the run reserved, wrote, or still waits for.
final class LocalRunSpace
        implements SpillContext
{
    // Spill files reserve disk space this much at a time while there is room.
    private static final long EXTENT_BYTES = MAX_BUFFER_BYTES;

    private final DiskSpaceReservationAccount account;
    private final SpillContext spillContext;
    // Reserved, and not needed by any bytes of the run yet. Used by the one thread that reserves.
    private long unusedBytes;

    LocalRunSpace(DiskSpaceReservationAccount account, SpillContext spillContext)
    {
        this.account = requireNonNull(account, "account is null");
        this.spillContext = requireNonNull(spillContext, "spillContext is null");
    }

    @Override
    public void updateBytes(long bytes)
    {
        spillContext.updateBytes(bytes);
    }

    /// Reserve disk space for bytes that the run is about to write, and return
    /// why the disk does not take them, if so. Waits through `waiter` while caches
    /// give space back, which can take long, so never on a local IO thread. `waiter`
    /// returns once a future is done, or throws when the caller stops waiting.
    Optional<TrinoException> reserve(long bytes, Consumer<ListenableFuture<?>> waiter)
    {
        if (bytes <= unusedBytes) {
            unusedBytes -= bytes;
            return Optional.empty();
        }
        // An extent that has no room would be refused, so then ask for the missing bytes right away.
        if (bytes < EXTENT_BYTES && account.getAvailableBytes() >= EXTENT_BYTES && tryReserve(EXTENT_BYTES, waiter).isEmpty()) {
            unusedBytes += EXTENT_BYTES - bytes;
            return Optional.empty();
        }
        Optional<TrinoException> refusal = tryReserve(bytes - unusedBytes, waiter);
        if (refusal.isPresent()) {
            return refusal;
        }
        unusedBytes = 0;
        return Optional.empty();
    }

    /// Reserve disk space as [#reserve] does, or throw when the disk does not take the bytes.
    void reserveOrThrow(long bytes, Consumer<ListenableFuture<?>> waiter)
    {
        Optional<TrinoException> refusal = reserve(bytes, waiter);
        if (refusal.isPresent()) {
            throw refusal.get();
        }
    }

    /// Returns why the bytes are not reserved, if so.
    private Optional<TrinoException> tryReserve(long bytes, Consumer<ListenableFuture<?>> waiter)
    {
        CompletableFuture<Boolean> reservation = account.reserve(bytes);
        // A driver that is canceled stops waiting here, and closing the account gives up the reservation.
        waiter.accept(toListenableFuture(reservation.handle((_, _) -> null)));
        if (reservation.isCompletedExceptionally()) {
            return Optional.of(new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to reserve local disk space", reservation.exceptionNow()));
        }
        if (!reservation.resultNow()) {
            return Optional.of(new TrinoException(OUT_OF_SPILL_SPACE, "Local disk has no room for %s of spill".formatted(succinctBytes(bytes))));
        }
        return Optional.empty();
    }

    /// Write some or all of the remaining bytes of `source` to the file of the run, and report
    /// them. Returns how many. Runs on the local IO executor.
    int write(LocalSpillFile file, FileChannel channel, ByteBuffer source)
    {
        // A failed write can leave any part of the bytes on disk.
        int length = source.remaining();
        try {
            file.write(channel, source);
            length -= source.remaining();
        }
        finally {
            addWrittenBytes(length);
        }
        return length;
    }

    /// Report bytes that the run wrote to its file. Runs on the local IO executor.
    void addWrittenBytes(long bytes)
    {
        account.addWrittenBytes(bytes);
    }

    /// Give back what was reserved ahead, once the whole run is written.
    void releaseUnused()
    {
        account.releaseReserved(unusedBytes);
        unusedBytes = 0;
    }

    @Override
    public void close()
    {
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            closer.register(spillContext);
            closer.register(account);
        }
    }
}
