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
package io.trino.blob.cache.local;

import com.google.errorprone.annotations.ThreadSafe;
import io.airlift.log.Logger;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.util.LinkedHashMap;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * Holds at most one idle channel per page. A reader removes a channel while using it, so
 * interrupting a read cannot close another reader's channel. No file I/O under the lock.
 */
@ThreadSafe
final class IdlePageChannels
{
    private static final Logger log = Logger.get(IdlePageChannels.class);

    private final int limit;
    private final DiskStats stats;
    private final LinkedHashMap<PageId, FileChannel> idle = new LinkedHashMap<>();
    private volatile long generation;
    private boolean closed;

    IdlePageChannels(int limit, DiskStats stats)
    {
        checkArgument(limit > 0, "limit must be positive");
        this.limit = limit;
        this.stats = requireNonNull(stats, "stats is null");
    }

    long generation()
    {
        return generation;
    }

    synchronized FileChannel take(PageId page)
    {
        FileChannel channel = idle.remove(page);
        if (channel != null) {
            stats.recordReusedFileChannel();
        }
        return channel;
    }

    void release(PageId page, FileChannel channel, long generation)
            throws IOException
    {
        if (!channel.isOpen()) {
            return;
        }
        synchronized (this) {
            if (!closed && this.generation == generation && idle.putIfAbsent(page, channel) == null) {
                if (idle.size() <= limit) {
                    return;
                }
                channel = idle.pollFirstEntry().getValue();
            }
        }
        channel.close();
    }

    void invalidate(PageId page)
    {
        FileChannel channel;
        synchronized (this) {
            // A channel opened before the unlink must never return to the pool. Discarding
            // unrelated in-flight channels as well avoids tracking individual readers.
            generation++;
            channel = idle.remove(page);
        }
        if (channel != null) {
            closeQuietly(channel);
        }
    }

    void close()
    {
        List<FileChannel> channels;
        synchronized (this) {
            closed = true;
            channels = List.copyOf(idle.values());
            idle.clear();
        }
        channels.forEach(IdlePageChannels::closeQuietly);
    }

    private static void closeQuietly(FileChannel channel)
    {
        try {
            channel.close();
        }
        catch (IOException e) {
            log.debug(e, "Failed to close idle page channel");
        }
    }
}
