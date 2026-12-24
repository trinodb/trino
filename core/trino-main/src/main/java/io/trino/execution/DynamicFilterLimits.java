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
package io.trino.execution;

import io.airlift.units.DataSize;

import static com.google.common.math.IntMath.saturatedMultiply;
import static java.util.Objects.requireNonNull;

/**
 * How much a join build collects for its dynamic filters. Each build driver describes its
 * values within the per-driver limits, and the task combines the drivers' domains within the
 * operator limit.
 */
public record DynamicFilterLimits(
        int maxDistinctValuesPerDriver,
        DataSize maxSizePerDriver,
        int rangeRowLimitPerDriver,
        DataSize maxSizePerOperator)
{
    public DynamicFilterLimits
    {
        requireNonNull(maxSizePerDriver, "maxSizePerDriver is null");
        requireNonNull(maxSizePerOperator, "maxSizePerOperator is null");
    }

    public static DynamicFilterLimits create(DynamicFilterConfig config, boolean partitioned)
    {
        if (partitioned) {
            return new DynamicFilterLimits(
                    config.getPartitionedMaxDistinctValuesPerDriver(),
                    config.getPartitionedMaxSizePerDriver(),
                    config.getPartitionedRangeRowLimitPerDriver(),
                    config.getPartitionedMaxSizePerOperator());
        }
        return new DynamicFilterLimits(
                config.getMaxDistinctValuesPerDriver(),
                config.getMaxSizePerDriver(),
                config.getRangeRowLimitPerDriver(),
                config.getMaxSizePerOperator());
    }

    /**
     * One build driver does the work of every driver in the task, so it gets their combined
     * per-driver limits. The operator limit already covers the whole task.
     */
    public DynamicFilterLimits forSingleDriver(int taskConcurrency)
    {
        return new DynamicFilterLimits(
                saturatedMultiply(maxDistinctValuesPerDriver, taskConcurrency),
                DataSize.ofBytes(maxSizePerDriver.toBytes() * taskConcurrency),
                saturatedMultiply(rangeRowLimitPerDriver, taskConcurrency),
                maxSizePerOperator);
    }
}
