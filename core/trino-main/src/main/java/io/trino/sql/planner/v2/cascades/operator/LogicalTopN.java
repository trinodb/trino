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
package io.trino.sql.planner.v2.cascades.operator;

import io.trino.sql.planner.plan.TopNNode.Step;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec.Sorted;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * Keeps the first rows in some order. The {@link Step#PARTIAL} step keeps the first rows of each task.
 */
public record LogicalTopN(long count, Sorted ordering, Step step)
        implements LogicalOperator
{
    public LogicalTopN
    {
        checkArgument(count >= 0, "count is negative: %s", count);
        requireNonNull(ordering, "ordering is null");
        requireNonNull(step, "step is null");
    }

    public boolean isPartial()
    {
        return switch (step) {
            case PARTIAL -> true;
            case SINGLE, FINAL -> false;
        };
    }
}
