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
package io.trino.sql.planner.v2.normalization;

import com.google.common.collect.ImmutableSet;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.LocalProperty;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;

import java.util.HashSet;
import java.util.Set;

import static java.util.stream.Collectors.toCollection;

/**
 * Finds the aggregations that emit groups as they read their input.
 */
final class StreamingAggregations
{
    private StreamingAggregations() {}

    /**
     * Whether the table returns the rows grouped by the keys. Such an aggregation emits groups as it reads, so a limit
     * can stop it early.
     */
    static boolean isStreaming(AggregationNode aggregation, NormalizationContext context)
    {
        Set<Symbol> keys = ImmutableSet.copyOf(aggregation.getGroupingKeys());
        PlanNode node = aggregation.getSource();
        while (true) {
            switch (node) {
                case FilterNode filter -> node = filter.getSource();
                case ProjectNode project -> {
                    ImmutableSet.Builder<Symbol> sourceKeys = ImmutableSet.builder();
                    for (Symbol key : keys) {
                        if (!(project.getAssignments().get(key) instanceof Reference reference)) {
                            return false;
                        }
                        sourceKeys.add(Symbol.from(reference));
                    }
                    keys = sourceKeys.build();
                    node = project.getSource();
                }
                case TableScanNode scan -> {
                    Set<ColumnHandle> remaining = keys.stream()
                            .map(scan.getAssignments()::get)
                            .collect(toCollection(HashSet::new));
                    for (LocalProperty<ColumnHandle> property : context.tableProperties(scan.getTable()).getLocalProperties()) {
                        if (remaining.isEmpty() || !remaining.containsAll(property.getColumns())) {
                            break;
                        }
                        remaining.removeAll(property.getColumns());
                    }
                    return remaining.isEmpty();
                }
                default -> {
                    return false;
                }
            }
        }
    }
}
