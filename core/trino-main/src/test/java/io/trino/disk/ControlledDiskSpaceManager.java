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
package io.trino.disk;

import com.google.common.collect.ImmutableList;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.spi.disk.DiskSpaceCacheAccount;
import io.trino.spi.disk.DiskSpaceManager;
import io.trino.spi.disk.DiskSpaceReservationAccount;
import io.trino.spi.disk.ReclaimableDiskCache;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import static java.util.Objects.requireNonNull;

/**
 * Hands out reservations that stay pending until the test grants them.
 */
public final class ControlledDiskSpaceManager
        implements DiskSpaceManager
{
    @GuardedBy("this")
    private final List<ControlledDiskSpaceAccount> accounts = new ArrayList<>();

    private volatile Consumer<ControlledDiskSpaceAccount> writtenBytesAdded = _ -> {};
    private volatile Consumer<ControlledDiskSpaceAccount> writtenBytesReleased = _ -> {};

    /**
     * Sets the listener that runs on the writing thread when an account records written bytes.
     */
    public void onWrittenBytesAdded(Consumer<ControlledDiskSpaceAccount> listener)
    {
        writtenBytesAdded = requireNonNull(listener, "listener is null");
    }

    /**
     * Sets the listener that runs on the releasing thread when an account releases written bytes.
     */
    public void onWrittenBytesReleased(Consumer<ControlledDiskSpaceAccount> listener)
    {
        writtenBytesReleased = requireNonNull(listener, "listener is null");
    }

    @Override
    public synchronized DiskSpaceReservationAccount createReservationAccount(String name, Path directory, double maxUsedFraction)
    {
        ControlledDiskSpaceAccount account = new ControlledDiskSpaceAccount(this);
        accounts.add(account);
        return account;
    }

    @Override
    public DiskSpaceCacheAccount createCacheAccount(String name, Path directory, long maxBytes, ReclaimableDiskCache cache)
    {
        throw new UnsupportedOperationException();
    }

    /**
     * Returns the accounts in the order of their creation.
     */
    public synchronized List<ControlledDiskSpaceAccount> accounts()
    {
        return ImmutableList.copyOf(accounts);
    }

    public void grantReservations()
    {
        accounts().forEach(ControlledDiskSpaceAccount::grantReservations);
    }

    void writtenBytesAdded(ControlledDiskSpaceAccount account)
    {
        writtenBytesAdded.accept(account);
    }

    void writtenBytesReleased(ControlledDiskSpaceAccount account)
    {
        writtenBytesReleased.accept(account);
    }
}
