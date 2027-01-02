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
package io.trino.memory;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.trino.spi.memory.MemoryPoolInfo;

import static com.google.common.base.MoreObjects.toStringHelper;
import static java.util.Objects.requireNonNull;

public class MemoryInfo
{
    private final int availableProcessors;
    private final double systemCpuLoad;
    private final MemoryPoolInfo pool;
    private final boolean reclaimingMemory;

    @JsonCreator
    public MemoryInfo(
            @JsonProperty("availableProcessors") int availableProcessors,
            @JsonProperty("systemCpuLoad") double systemCpuLoad,
            @JsonProperty("pool") MemoryPoolInfo pool,
            @JsonProperty("reclaimingMemory") boolean reclaimingMemory)
    {
        this.availableProcessors = availableProcessors;
        this.systemCpuLoad = systemCpuLoad;
        this.pool = requireNonNull(pool, "pool is null");
        this.reclaimingMemory = reclaimingMemory;
    }

    @JsonProperty
    public int getAvailableProcessors()
    {
        return availableProcessors;
    }

    @JsonProperty
    public double getSystemCpuLoad()
    {
        return systemCpuLoad;
    }

    @JsonProperty
    public MemoryPoolInfo getPool()
    {
        return pool;
    }

    /**
     * Whether the pool is exhausted, but V2 queries on the node free memory by spilling.
     */
    @JsonProperty
    public boolean isReclaimingMemory()
    {
        return reclaimingMemory;
    }

    /**
     * Returns whether the node is out of memory, and no query can free any without failing.
     */
    public boolean outOfMemory()
    {
        return pool.getFreeBytes() + pool.getReservedRevocableBytes() <= 0 && !reclaimingMemory;
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("availableProcessors", availableProcessors)
                .add("systemCpuLoad", systemCpuLoad)
                .add("pool", pool)
                .add("reclaimingMemory", reclaimingMemory)
                .toString();
    }
}
