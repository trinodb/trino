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
package io.trino.spiller;

import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.spi.disk.DiskSpaceReservationAccount;

import java.nio.file.Path;

import static com.google.common.base.Preconditions.checkState;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/**
 * A spill directory and the disk space account that budgets writes into it.
 * <p>
 * A spill of several pages reserves disk space an extent at a time. The spills writing to the directory
 * share the reserved bytes that no page has claimed yet, and the last one to finish returns them.
 * A spill reserves only the bytes that the directory does not already hold when it writes a single page,
 * when the page is at least as large as an extent, when the account has no room for an extent,
 * or when its extent request is refused.
 */
@ThreadSafe
final class SpillDirectory
{
    private final Path path;
    private final DiskSpaceReservationAccount account;
    @GuardedBy("this")
    private long unclaimedBytes;
    @GuardedBy("this")
    private int writers;

    public SpillDirectory(Path path, DiskSpaceReservationAccount account)
    {
        this.path = requireNonNull(path, "path is null");
        this.account = requireNonNull(account, "account is null");
    }

    public Path path()
    {
        return path;
    }

    public DiskSpaceReservationAccount account()
    {
        return account;
    }

    /**
     * Returns the bytes that spills can still write to the directory.
     */
    public synchronized long getAvailableBytes()
    {
        // removeWriter returns the unclaimed bytes to the account under the same monitor, so they count once
        // both account calls can read the device under the monitor, which holds up spills that start or claim space
        return account.getAvailableBytes() + unclaimedBytes;
    }

    public synchronized void addWriter()
    {
        writers++;
    }

    public synchronized void removeWriter()
    {
        checkState(writers > 0, "no spill is writing to %s", path);
        writers--;
        if (writers > 0) {
            return;
        }
        long releasedBytes = unclaimedBytes;
        unclaimedBytes = 0;
        account.releaseReserved(releasedBytes);
    }

    /**
     * Takes bytes for a page out of the reserved bytes that no page has claimed.
     */
    public synchronized boolean claim(long bytes)
    {
        if (unclaimedBytes < bytes) {
            return false;
        }
        unclaimedBytes -= bytes;
        return true;
    }

    /**
     * Takes up to {@code bytes} out of the reserved bytes that no page has claimed, and returns the bytes taken.
     */
    public synchronized long claimUpTo(long bytes)
    {
        long claimedBytes = min(bytes, unclaimedBytes);
        unclaimedBytes -= claimedBytes;
        return claimedBytes;
    }

    public synchronized void addUnclaimedBytes(long bytes)
    {
        unclaimedBytes += bytes;
    }
}
