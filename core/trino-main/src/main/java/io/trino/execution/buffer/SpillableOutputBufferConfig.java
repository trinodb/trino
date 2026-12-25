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
package io.trino.execution.buffer;

import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.units.DataSize;
import io.airlift.units.MinDataSize;
import jakarta.validation.constraints.NotNull;

import static io.airlift.units.DataSize.Unit.MEGABYTE;

public class SpillableOutputBufferConfig
{
    private boolean enabled = true;
    private DataSize targetSegmentSize = DataSize.of(16, MEGABYTE);
    private DataSize maxInFlightSpillSize = DataSize.of(64, MEGABYTE);

    public boolean isEnabled()
    {
        return enabled;
    }

    @Config("spillable-output-buffer.enabled")
    @ConfigDescription("Spill task output that has several consumers when one of them falls behind")
    public SpillableOutputBufferConfig setEnabled(boolean enabled)
    {
        this.enabled = enabled;
        return this;
    }

    @NotNull
    @MinDataSize("1MB")
    public DataSize getTargetSegmentSize()
    {
        return targetSegmentSize;
    }

    @Config("spillable-output-buffer.target-segment-size")
    @ConfigDescription("Target size of the segments in which task output is spilled")
    public SpillableOutputBufferConfig setTargetSegmentSize(DataSize targetSegmentSize)
    {
        this.targetSegmentSize = targetSegmentSize;
        return this;
    }

    @NotNull
    @MinDataSize("1MB")
    public DataSize getMaxInFlightSpillSize()
    {
        return maxInFlightSpillSize;
    }

    @Config("spillable-output-buffer.max-in-flight-spill-size")
    @ConfigDescription("Output a task may be spilling at the same time before it has to wait")
    public SpillableOutputBufferConfig setMaxInFlightSpillSize(DataSize maxInFlightSpillSize)
    {
        this.maxInFlightSpillSize = maxInFlightSpillSize;
        return this;
    }
}
