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

import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.airlift.units.MaxDataSize;
import io.airlift.units.MinDataSize;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.airlift.units.DataSize.Unit.TERABYTE;
import static java.util.concurrent.TimeUnit.SECONDS;

public class TieredSpillConfig
{
    private boolean enabled;

    private DataSize maxRemoteSpillPerNode = DataSize.of(1, TERABYTE);
    private DataSize queryMaxRemoteSpillPerNode = DataSize.of(1, TERABYTE);

    private int maxConcurrentUploads = 4;
    private DataSize minRemoteObjectSize = DataSize.of(8, MEGABYTE);
    private Duration minResidency = new Duration(15, SECONDS);

    private boolean readCacheEnabled = true;

    private int maxRemoteMergeFanIn = 12;
    private DataSize minReadChunkSize = DataSize.of(4, MEGABYTE);
    private DataSize readBufferPoolSize = DataSize.of(256, MEGABYTE);
    private DataSize writeBufferPoolSize = DataSize.of(256, MEGABYTE);

    public boolean isEnabled()
    {
        return enabled;
    }

    @Config("spill.tier.enabled")
    @ConfigDescription("Move spill that supports it to the object storage configured in etc/spill-storage.properties when local disk runs short or is not configured")
    public TieredSpillConfig setEnabled(boolean enabled)
    {
        this.enabled = enabled;
        return this;
    }

    @NotNull
    public DataSize getMaxRemoteSpillPerNode()
    {
        return maxRemoteSpillPerNode;
    }

    @Config("max-remote-spill-per-node")
    @ConfigDescription("Maximum spill that all queries on a node may keep in remote storage")
    public TieredSpillConfig setMaxRemoteSpillPerNode(DataSize maxRemoteSpillPerNode)
    {
        this.maxRemoteSpillPerNode = maxRemoteSpillPerNode;
        return this;
    }

    @NotNull
    public DataSize getQueryMaxRemoteSpillPerNode()
    {
        return queryMaxRemoteSpillPerNode;
    }

    @Config("query-max-remote-spill-per-node")
    @ConfigDescription("Maximum spill that one query may keep in remote storage from each node")
    public TieredSpillConfig setQueryMaxRemoteSpillPerNode(DataSize queryMaxRemoteSpillPerNode)
    {
        this.queryMaxRemoteSpillPerNode = queryMaxRemoteSpillPerNode;
        return this;
    }

    @Min(1)
    public int getMaxConcurrentUploads()
    {
        return maxConcurrentUploads;
    }

    @Config("spill.tier.max-concurrent-uploads")
    @ConfigDescription("Maximum number of objects a node uploads to remote storage at the same time, not counting runs that are written there directly")
    public TieredSpillConfig setMaxConcurrentUploads(int maxConcurrentUploads)
    {
        this.maxConcurrentUploads = maxConcurrentUploads;
        return this;
    }

    @NotNull
    @MaxDataSize("64MB")
    public DataSize getMinRemoteObjectSize()
    {
        return minRemoteObjectSize;
    }

    @Config("spill.tier.min-remote-object-size")
    @ConfigDescription("Smaller runs stay on local disk until it is nearly full, and share objects in remote storage")
    public TieredSpillConfig setMinRemoteObjectSize(DataSize minRemoteObjectSize)
    {
        this.minRemoteObjectSize = minRemoteObjectSize;
        return this;
    }

    @NotNull
    public Duration getMinResidency()
    {
        return minResidency;
    }

    @Config("spill.tier.min-residency")
    @ConfigDescription("Newer runs stay on local disk until it is nearly full, because many are deleted soon")
    public TieredSpillConfig setMinResidency(Duration minResidency)
    {
        this.minResidency = minResidency;
        return this;
    }

    public boolean isReadCacheEnabled()
    {
        return readCacheEnabled;
    }

    @Config("spill.tier.read-cache-enabled")
    @ConfigDescription("Keep blocks of remote spill that is read more than once on local disk, while the disk has room")
    public TieredSpillConfig setReadCacheEnabled(boolean readCacheEnabled)
    {
        this.readCacheEnabled = readCacheEnabled;
        return this;
    }

    @Min(2)
    public int getMaxRemoteMergeFanIn()
    {
        return maxRemoteMergeFanIn;
    }

    @Config("spill.remote.max-merge-fan-in")
    @ConfigDescription("Number of runs in remote storage that a merge reads at the same time, unless it lacks the memory or spill space to combine smaller runs first")
    public TieredSpillConfig setMaxRemoteMergeFanIn(int maxRemoteMergeFanIn)
    {
        this.maxRemoteMergeFanIn = maxRemoteMergeFanIn;
        return this;
    }

    @NotNull
    @MinDataSize("4kB")
    @MaxDataSize("64MB")
    public DataSize getMinReadChunkSize()
    {
        return minReadChunkSize;
    }

    @Config("spill.remote.min-read-chunk-size")
    @ConfigDescription("Smallest read from remote storage, while the read buffer pool can fund it, and size of the blocks that are cached")
    public TieredSpillConfig setMinReadChunkSize(DataSize minReadChunkSize)
    {
        this.minReadChunkSize = minReadChunkSize;
        return this;
    }

    @NotNull
    public DataSize getReadBufferPoolSize()
    {
        return readBufferPoolSize;
    }

    @Config("spill.remote.read-buffer-pool-size")
    @ConfigDescription("Memory on each node, outside of the query memory pool, that enlarges reads from remote storage, covers what the storage client uses for them, and holds blocks being cached")
    public TieredSpillConfig setReadBufferPoolSize(DataSize readBufferPoolSize)
    {
        this.readBufferPoolSize = readBufferPoolSize;
        return this;
    }

    @NotNull
    public DataSize getWriteBufferPoolSize()
    {
        return writeBufferPoolSize;
    }

    @Config("spill.remote.write-buffer-pool-size")
    @ConfigDescription("Memory on each node, outside of the query memory pool, that limits how many runs are written directly to remote storage at the same time")
    public TieredSpillConfig setWriteBufferPoolSize(DataSize writeBufferPoolSize)
    {
        this.writeBufferPoolSize = writeBufferPoolSize;
        return this;
    }
}
