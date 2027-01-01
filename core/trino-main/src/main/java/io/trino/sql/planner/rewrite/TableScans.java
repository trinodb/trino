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
package io.trino.sql.planner.rewrite;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.StatsProvider;
import io.trino.metadata.Metadata;
import io.trino.metadata.TableHandle;
import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ProjectionApplicationResult;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Variable;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TableScanNode;

import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.SystemSessionProperties.isStatisticsPrecalculationForPushdownEnabled;
import static io.trino.util.MoreLists.filteredCopy;

/**
 * Narrows table scans and keeps their estimates while work moves into them.
 */
public final class TableScans
{
    private TableScans() {}

    /**
     * Keeps only the given outputs, and tells the connector which columns are left.
     *
     * @return the given node when it already has only these outputs
     */
    public static TableScanNode pruneColumns(TableScanNode node, Set<Symbol> referencedOutputs, Metadata metadata, Session session)
    {
        List<Symbol> newOutputs = filteredCopy(node.getOutputSymbols(), referencedOutputs::contains);

        if (newOutputs.size() == node.getOutputSymbols().size()) {
            return node;
        }

        List<ConnectorExpression> projections = newOutputs.stream()
                .map(symbol -> new Variable(symbol.name(), symbol.type()))
                .collect(toImmutableList());

        TableHandle handle = node.getTable();
        Optional<ProjectionApplicationResult<TableHandle>> result = metadata.applyProjection(
                session,
                handle,
                projections,
                newOutputs.stream()
                        .collect(toImmutableMap(Symbol::name, node.getAssignments()::get)));

        Map<Symbol, ColumnHandle> newAssignments;
        // Attempt to push down the constrained list of columns into the connector.
        // Bail out if the connector does anything other than limit the list of columns (e.g., if it synthesizes arbitrary expressions)
        if (result.isPresent() && result.get().getProjections().stream().allMatch(Variable.class::isInstance)) {
            handle = result.get().getHandle();

            Map<String, ColumnHandle> assignments = result.get().getAssignments().stream()
                    .collect(toImmutableMap(Assignment::getVariable, Assignment::getColumn));

            ImmutableMap.Builder<Symbol, ColumnHandle> builder = ImmutableMap.builder();
            for (int i = 0; i < newOutputs.size(); i++) {
                Variable variable = (Variable) result.get().getProjections().get(i);
                builder.put(newOutputs.get(i), assignments.get(variable.getName()));
            }

            newAssignments = builder.buildOrThrow();
        }
        else {
            newAssignments = newOutputs.stream()
                    .collect(toImmutableMap(Function.identity(), node.getAssignments()::get));
        }

        Set<ColumnHandle> visibleColumns = ImmutableSet.copyOf(newAssignments.values());
        TupleDomain<ColumnHandle> enforcedConstraint = node.getEnforcedConstraint()
                .filter((columnHandle, _) -> visibleColumns.contains(columnHandle));

        Optional<PlanNodeStatsEstimate> newStatistics = node.getStatistics().map(statistics ->
                new PlanNodeStatsEstimate(
                        statistics.getOutputRowCount(),
                        statistics.getSymbolStatistics().entrySet().stream()
                                .filter(entry -> newAssignments.containsKey(entry.getKey()))
                                .collect(toImmutableMap(Entry::getKey, Entry::getValue))));

        return new TableScanNode(
                node.getId(),
                handle,
                newOutputs,
                newAssignments,
                enforcedConstraint,
                newStatistics,
                node.isUpdateTarget(),
                node.getUseConnectorNodePartitioning());
    }

    /**
     * The estimate that a table scan keeps when the connector cannot compute one for the work that moves into the scan
     *
     * @param replaced the plan that the new table scan replaces
     */
    static Optional<PlanNodeStatsEstimate> deriveTableStatisticsForPushdown(
            StatsProvider statsProvider,
            Session session,
            boolean precalculateStatistics,
            PlanNode replaced)
    {
        if (!precalculateStatistics || !isStatisticsPrecalculationForPushdownEnabled(session)) {
            return Optional.empty();
        }
        return Optional.of(statsProvider.getStats(replaced));
    }
}
