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
package io.trino.sql.planner.v2.cascades.cost;

import static com.google.common.base.Preconditions.checkArgument;

/**
 * The resources one operator uses, added up over all tasks. A {@link CostModel} turns them into one
 * number with {@link CostWeights}.
 *
 * @param cpu work, in units that are specific to the cost model
 * @param memoryInBytes memory held until the operator finishes
 * @param networkInBytes data sent to other tasks
 * @param spillInBytes data expected to be written to disk and read back
 */
record LocalCost(double cpu, double memoryInBytes, double networkInBytes, double spillInBytes)
{
    static final LocalCost ZERO = new LocalCost(0, 0, 0, 0);

    LocalCost
    {
        checkArgument(cpu >= 0, "cpu is negative or NaN");
        checkArgument(memoryInBytes >= 0, "memoryInBytes is negative or NaN");
        checkArgument(networkInBytes >= 0, "networkInBytes is negative or NaN");
        checkArgument(spillInBytes >= 0, "spillInBytes is negative or NaN");
    }

    static LocalCost ofCpu(double cpu)
    {
        return new LocalCost(cpu, 0, 0, 0);
    }

    static LocalCost ofCpuAndNetwork(double cpu, double networkInBytes)
    {
        return new LocalCost(cpu, 0, networkInBytes, 0);
    }

    LocalCost plus(LocalCost other)
    {
        return new LocalCost(
                cpu + other.cpu,
                memoryInBytes + other.memoryInBytes,
                networkInBytes + other.networkInBytes,
                spillInBytes + other.spillInBytes);
    }

    /**
     * Returns the cost of doing everything {@code factor} times.
     */
    LocalCost times(double factor)
    {
        return new LocalCost(cpu * factor, memoryInBytes * factor, networkInBytes * factor, spillInBytes * factor);
    }
}
