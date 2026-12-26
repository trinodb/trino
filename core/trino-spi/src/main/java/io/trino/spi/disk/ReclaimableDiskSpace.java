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

import java.util.concurrent.CompletableFuture;

/**
 * Disk space of a cache, which the {@link DiskSpaceManager} measures and reclaims.
 */
@Unstable
public interface ReclaimableDiskSpace
{
    /**
     * Returns the bytes the cache has on disk.
     * The manager calls this under its lock, so it must not block.
     */
    long getUsedBytes();

    /**
     * Releases at least {@code bytes} from the cache when possible and completes the future once done.
     */
    CompletableFuture<Void> reclaim(long bytes);
}
