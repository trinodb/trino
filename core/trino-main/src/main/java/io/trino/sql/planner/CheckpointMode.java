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
package io.trino.sql.planner;

import io.airlift.units.DataSize;

import java.util.Optional;

import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.TERABYTE;

/**
 * How eagerly a query stores intermediate results, to repeat less work after losing a worker.
 */
public enum CheckpointMode
{
    /**
     * A failure repeats the whole query.
     */
    OFF,
    /**
     * For queries that run for hours. Only a tiny result of a huge amount of work is stored.
     */
    LIGHT,
    /**
     * Stores results that are much smaller than the work before and after them, what a table writer gets, and rows that may
     * differ when they are computed again.
     */
    BALANCED,
    /**
     * For a cluster that loses workers all the time. Stores the result of most joins and aggregations.
     */
    EXTENSIVE;

    public Optional<CheckpointPolicy> getPolicy()
    {
        return switch (this) {
            case OFF -> Optional.empty();
            case LIGHT -> Optional.of(new CheckpointPolicy(DataSize.of(1, TERABYTE), 0.01, false, false));
            case BALANCED -> Optional.of(new CheckpointPolicy(DataSize.of(100, GIGABYTE), 0.1, true, true));
            case EXTENSIVE -> Optional.of(new CheckpointPolicy(DataSize.of(10, GIGABYTE), 1, true, true));
        };
    }
}
