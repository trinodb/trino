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

import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.util.Objects.requireNonNull;

/// Thresholds below which an optimization does not pay off, which only tests with small tables change
///
/// @param topNMinDeferredSizePerRow the smallest estimated size, for each row of the limit, of the columns that late
///         materialization of a TopN reads only for the result rows. Each row may need a separate page of every column.
public record OptimizerTuning(DataSize topNMinDeferredSizePerRow)
{
    // A TopN that returns more rows reads its columns directly, because each row is a separate lookup
    public static final long LATE_MATERIALIZATION_MAX_COUNT = 1000;

    public static final OptimizerTuning DEFAULT = new OptimizerTuning(DataSize.of(32, MEGABYTE));

    public OptimizerTuning
    {
        requireNonNull(topNMinDeferredSizePerRow, "topNMinDeferredSizePerRow is null");
    }
}
