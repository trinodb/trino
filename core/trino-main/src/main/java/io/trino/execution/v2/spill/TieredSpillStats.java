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

import com.google.errorprone.annotations.ThreadSafe;
import io.airlift.stats.CounterStat;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

@ThreadSafe
public final class TieredSpillStats
{
    private final CounterStat remoteWrittenBytes = new CounterStat();
    private final CounterStat remoteReadBytes = new CounterStat();
    private final CounterStat cachedReadBytes = new CounterStat();
    private final CounterStat remoteWriteFailures = new CounterStat();
    private final CounterStat skippedUploads = new CounterStat();
    private final CounterStat smallChunkReaders = new CounterStat();
    private final CounterStat runsMovedMidWrite = new CounterStat();

    @Managed(description = "Bytes written to remote storage, including objects that were never finished")
    @Nested
    public CounterStat getRemoteWrittenBytes()
    {
        return remoteWrittenBytes;
    }

    @Managed(description = "Bytes read from remote storage, including whole blocks for the local cache")
    @Nested
    public CounterStat getRemoteReadBytes()
    {
        return remoteReadBytes;
    }

    @Managed(description = "Bytes of runs in remote storage that came from blocks another read had loaded")
    @Nested
    public CounterStat getCachedReadBytes()
    {
        return cachedReadBytes;
    }

    @Managed(description = "Objects that could not be written, counting each attempt")
    @Nested
    public CounterStat getRemoteWriteFailures()
    {
        return remoteWriteFailures;
    }

    @Managed(description = "Copies of runs on local disk that were put off because of a remote spill limit, counting each attempt")
    @Nested
    public CounterStat getSkippedUploads()
    {
        return skippedUploads;
    }

    @Managed(description = "Readers that use chunks under the configured minimum because the read buffer pool had no memory left for them")
    @Nested
    public CounterStat getSmallChunkReaders()
    {
        return smallChunkReaders;
    }

    @Managed(description = "Runs that reached a local spill limit, or a full or unreadable disk, while being written and continued in remote storage")
    @Nested
    public CounterStat getRunsMovedMidWrite()
    {
        return runsMovedMidWrite;
    }

    void recordRemoteWrite(long bytes)
    {
        remoteWrittenBytes.update(bytes);
    }

    void recordRemoteRead(long bytes)
    {
        remoteReadBytes.update(bytes);
    }

    void recordCachedRead(long bytes)
    {
        cachedReadBytes.update(bytes);
    }

    void recordRemoteWriteFailure()
    {
        remoteWriteFailures.update(1);
    }

    void recordSkippedUpload()
    {
        skippedUploads.update(1);
    }

    void recordSmallChunkReader()
    {
        smallChunkReaders.update(1);
    }

    void recordRunMovedMidWrite()
    {
        runsMovedMidWrite.update(1);
    }
}
