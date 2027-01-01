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

import io.trino.sql.planner.v2.cascades.property.OrderingSpec;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * Keeps an arbitrary number of rows, or the first ones if the input has an order. A partial limit
 * keeps that many rows on each task.
 *
 * @param inputOrdering the order the input must have, when it decides which rows to keep
 */
public record LogicalLimit(long count, boolean partial, OrderingSpec inputOrdering)
        implements LogicalOperator
{
    public LogicalLimit
    {
        checkArgument(count >= 0, "count is negative: %s", count);
        requireNonNull(inputOrdering, "inputOrdering is null");
    }
}
