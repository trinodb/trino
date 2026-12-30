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
 * Share of a device budget held by temporary data.
 * Reserved bytes count against the budget on top of the bytes on the device until they are reported as written.
 * <p>
 * An account holds one balance of reserved bytes and one of written bytes.
 * Callers that share an account report and release only the bytes they reserved themselves.
 * A caller that can write more than it reserved opens an account of its own.
 * <p>
 * Every method can read the space of the device on the calling thread.
 * On a closed account {@code reserve} throws {@link IllegalStateException}, {@code getAvailableBytes} returns 0
 * and the other methods do nothing.
 */
@ThreadSafe
@Unstable
public interface DiskSpaceReservationAccount
        extends UncheckedCloseable
{
    /**
     * Reserves bytes ahead of writing them.
     * The future completes with false when the budget cannot fit the bytes, which can take as long as caches take to give space back.
     * The future fails with an {@link java.io.IOException} while the space of the device cannot be read.
     * Cancelling the future gives up the reservation.
     * A cancel that returns false came after the future completed, so a future that holds true still has its bytes to release.
     *
     * @throws IllegalArgumentException when {@code bytes} is negative
     */
    CompletableFuture<Boolean> reserve(long bytes);

    /**
     * Reports bytes written to the device since the last call.
     * They come out of the reserved bytes, and bytes beyond the reservation are added without a check.
     *
     * @throws IllegalArgumentException when {@code bytes} is negative
     */
    void addWrittenBytes(long bytes);

    /**
     * Returns reserved bytes that were not written.
     *
     * @throws IllegalArgumentException when {@code bytes} is negative or more than the account has reserved
     */
    void releaseReserved(long bytes);

    /**
     * Returns written bytes once their files are deleted.
     *
     * @throws IllegalArgumentException when {@code bytes} is negative or more than the account has written
     */
    void releaseWritten(long bytes);

    /**
     * Returns the bytes a reservation can still be granted, counting the space caches can give back.
     * Returns 0 while the space of the device cannot be read.
     */
    long getAvailableBytes();

    /**
     * Releases every byte of the account and refuses its waiting reservations.
     */
    @Override
    void close();
}
