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
package io.trino.server.ui;

/**
 * @param cohort cohort of the coordinators and workers that are counted
 */
public record ClusterStats(
        String cohort,
        long runningQueries,
        long blockedQueries,
        long queuedQueries,
        long activeCoordinators,
        long activeWorkers,
        long runningDrivers,
        long totalAvailableProcessors,
        double reservedMemory,
        long totalInputRows,
        long totalInputBytes,
        long totalCpuTimeSecs)
{
    /**
     * Adds the queries of another coordinator. All coordinators of a cohort see the same nodes, so these are not added.
     */
    ClusterStats withQueriesOf(ClusterStats other)
    {
        return new ClusterStats(
                cohort,
                runningQueries + other.runningQueries,
                blockedQueries + other.blockedQueries,
                queuedQueries + other.queuedQueries,
                activeCoordinators,
                activeWorkers,
                runningDrivers + other.runningDrivers,
                totalAvailableProcessors,
                reservedMemory + other.reservedMemory,
                totalInputRows + other.totalInputRows,
                totalInputBytes + other.totalInputBytes,
                totalCpuTimeSecs + other.totalCpuTimeSecs);
    }

    ClusterStats withNodesOf(ClusterStats other)
    {
        return new ClusterStats(
                cohort,
                runningQueries,
                blockedQueries,
                queuedQueries,
                activeCoordinators + other.activeCoordinators,
                activeWorkers + other.activeWorkers,
                runningDrivers,
                totalAvailableProcessors + other.totalAvailableProcessors,
                reservedMemory,
                totalInputRows,
                totalInputBytes,
                totalCpuTimeSecs);
    }
}
