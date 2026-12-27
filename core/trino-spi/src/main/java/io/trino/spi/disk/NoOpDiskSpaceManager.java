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

import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;

import static java.util.concurrent.CompletableFuture.completedFuture;

final class NoOpDiskSpaceManager
        implements DiskSpaceManager
{
    private static final DiskSpaceReservationAccount RESERVATION_ACCOUNT = new DiskSpaceReservationAccount()
    {
        @Override
        public CompletableFuture<Boolean> reserve(long bytes)
        {
            return completedFuture(true);
        }

        @Override
        public void addWrittenBytes(long bytes) {}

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
        public void close() {}
    };

    @Override
    public DiskSpaceReservationAccount createReservationAccount(String name, Path directory, double maxUsedFraction)
    {
        return RESERVATION_ACCOUNT;
    }

    @Override
    public DiskSpaceCacheAccount createCacheAccount(String name, Path directory, long maxBytes, ReclaimableDiskCache cache)
    {
        return new DiskSpaceCacheAccount()
        {
            @Override
            public long getAllowedBytes()
            {
                return maxBytes;
            }

            @Override
            public CompletableFuture<Void> refresh()
            {
                return completedFuture(null);
            }

            @Override
            public void close() {}
        };
    }
}
