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

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * When the output of a fragment is worth a checkpoint.
 *
 * @param minWork the least data that the plan must process since the last checkpoint
 * @param maxWriteRatio the most data that a checkpoint may write for each byte of work that it protects, and for each byte of
 *         work that reads it
 * @param alwaysStoresWriterInput whether the rows that a table writer gets are stored, however many there are
 * @param alwaysStoresUnrepeatableRows whether rows that may differ when they are computed again are stored, however many there are
 */
public record CheckpointPolicy(DataSize minWork, double maxWriteRatio, boolean alwaysStoresWriterInput, boolean alwaysStoresUnrepeatableRows)
{
    public CheckpointPolicy
    {
        requireNonNull(minWork, "minWork is null");
        checkArgument(maxWriteRatio >= 0, "maxWriteRatio is negative");
    }
}
