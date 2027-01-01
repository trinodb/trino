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

import io.trino.sql.planner.plan.SpatialJoinNode;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;

import java.util.OptionalInt;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * Joins two inputs on a spatial predicate, such as whether a polygon contains a point.
 * <p>
 * The node fixes which side builds the index, and whether both sides are partitioned by a k-d tree. The search only
 * decides where the join runs.
 *
 * @param leftPartition the symbol with the partition of each left row, if the join is partitioned. A row is
 *         repeated for every partition that its geometry overlaps.
 * @param rightPartition the same for the right rows
 */
public record LogicalSpatialJoin(SpatialJoinNode node, OptionalInt leftPartition, OptionalInt rightPartition)
        implements LogicalOperator
{
    public LogicalSpatialJoin
    {
        requireNonNull(node, "node is null");
        requireNonNull(leftPartition, "leftPartition is null");
        requireNonNull(rightPartition, "rightPartition is null");
        checkArgument(leftPartition.isPresent() == rightPartition.isPresent(), "only one side is partitioned");
    }

    public static LogicalSpatialJoin from(SpatialJoinNode node, SymbolTable symbols)
    {
        return new LogicalSpatialJoin(
                node,
                node.getLeftPartitionSymbol().stream().mapToInt(symbols::id).findFirst(),
                node.getRightPartitionSymbol().stream().mapToInt(symbols::id).findFirst());
    }

    @Override
    public String toString()
    {
        return "LogicalSpatialJoin[%s]".formatted(node.getType());
    }
}
