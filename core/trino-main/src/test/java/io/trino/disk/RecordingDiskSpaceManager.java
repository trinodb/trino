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
import java.util.concurrent.CompletableFuture;

import static io.trino.disk.RecordingDiskSpaceManager.Event.CLOSE;
import static io.trino.disk.RecordingDiskSpaceManager.Event.WRITE;
import static java.util.concurrent.CompletableFuture.completedFuture;

/**
 * Grants every reservation and records the order of writes and account closes.
 */
public final class RecordingDiskSpaceManager
        implements DiskSpaceManager
{
    public enum Event
    {
        WRITE,
        CLOSE,
    }

    @GuardedBy("this")
    private final List<Event> events = new ArrayList<>();

    @Override
    public DiskSpaceReservationAccount createReservationAccount(String name, Path directory, double maxUsedFraction)
    {
        return new DiskSpaceReservationAccount()
        {
            @Override
            public CompletableFuture<Boolean> reserve(long bytes)
            {
                return completedFuture(true);
            }

            @Override
            public void addWrittenBytes(long bytes)
            {
                record(WRITE);
            }

            @Override
            public void releaseReserved(long bytes) {}

            @Override
            public void releaseWritten(long bytes) {}

            @Override
            public long getAvailableBytes()
            {
                return Long.MAX_VALUE;
            }

            @Override
            public void close()
            {
                record(CLOSE);
            }
        };
    }

    @Override
    public DiskSpaceCacheAccount createCacheAccount(String name, Path directory, long maxBytes, ReclaimableDiskCache cache)
    {
        throw new UnsupportedOperationException();
    }

    public synchronized List<Event> events()
    {
        return ImmutableList.copyOf(events);
    }

    private synchronized void record(Event event)
    {
        events.add(event);
    }
}
