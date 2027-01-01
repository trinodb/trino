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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.metadata.TableHandle;
import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ProjectionApplicationResult;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Variable;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TableScanNode;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.sql.planner.PlanNodeMatcher.findSameSymbols;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;

/**
 * Tells whether two leaves of joins return the same rows, so that a query can read one of them instead of both.
 */
final class LeafMatcher
{
    private final NormalizationContext context;
    private final Metadata metadata;
    private final Session session;

    LeafMatcher(NormalizationContext context)
    {
        this.context = requireNonNull(context, "context is null");
        this.metadata = context.metadata();
        this.session = context.session();
    }

    /**
     * Returns the symbols of the outer query for those of a leaf of the subquery, if both leaves return the same rows.
     */
    Optional<LeafMatch> match(PlanNode leaf, PlanNode outerLeaf)
    {
        if (leaf instanceof TableScanNode scan && outerLeaf instanceof TableScanNode outerScan) {
            return matchTableScan(scan, outerScan);
        }
        return findSameSymbols(leaf, outerLeaf)
                .map(mapping -> new LeafMatch(
                        leaf.getOutputSymbols().stream()
                                .collect(toImmutableMap(identity(), mapping::map)),
                        outerLeaf));
    }

    /**
     * The scans can read different columns. The scan of the outer query then reads the columns of both.
     */
    private Optional<LeafMatch> matchTableScan(TableScanNode scan, TableScanNode outerScan)
    {
        if (!scan.getEnforcedConstraint().equals(outerScan.getEnforcedConstraint())
                || scan.isUpdateTarget()
                || outerScan.isUpdateTarget()
                || !scan.getUseConnectorNodePartitioning().equals(outerScan.getUseConnectorNodePartitioning())) {
            return Optional.empty();
        }
        Map<ColumnHandle, Symbol> outerColumns = new HashMap<>();
        outerScan.getAssignments().forEach((symbol, column) -> outerColumns.putIfAbsent(column, symbol));
        Map<Symbol, ColumnHandle> assignments = new LinkedHashMap<>(outerScan.getAssignments());
        ImmutableMap.Builder<Symbol, Symbol> columns = ImmutableMap.builder();
        for (Entry<Symbol, ColumnHandle> assignment : scan.getAssignments().entrySet()) {
            Symbol outerSymbol = outerColumns.get(assignment.getValue());
            if (outerSymbol == null) {
                // The symbol of the subquery is not used anywhere else
                assignments.put(assignment.getKey(), assignment.getValue());
                outerSymbol = assignment.getKey();
            }
            else if (!outerSymbol.type().equals(assignment.getKey().type())) {
                return Optional.empty();
            }
            columns.put(assignment.getKey(), outerSymbol);
        }
        Optional<TableHandle> table = commonTable(scan.getTable(), outerScan.getTable(), assignments);
        if (table.isEmpty()) {
            return Optional.empty();
        }
        if (assignments.size() == outerScan.getAssignments().size()) {
            return Optional.of(new LeafMatch(columns.buildOrThrow(), outerScan));
        }
        return Optional.of(new LeafMatch(columns.buildOrThrow(), new TableScanNode(
                context.nextId(),
                table.get(),
                ImmutableList.copyOf(assignments.keySet()),
                assignments,
                outerScan.getEnforcedConstraint(),
                outerScan.getStatistics(),
                false,
                outerScan.getUseConnectorNodePartitioning())));
    }

    /**
     * Returns the handle for reading the given columns with both handles, if both are of the same table. A connector may
     * keep the columns of a scan in its handle, so the handles of two scans of a table differ after column pruning.
     */
    private Optional<TableHandle> commonTable(TableHandle table, TableHandle outerTable, Map<Symbol, ColumnHandle> assignments)
    {
        if (table.equals(outerTable)) {
            return Optional.of(outerTable);
        }
        // A connector only knows the columns of its own tables
        if (!table.catalogHandle().equals(outerTable.catalogHandle()) || !metadata.getTableName(session, table).equals(metadata.getTableName(session, outerTable))) {
            return Optional.empty();
        }
        Optional<TableHandle> widened = widen(table, assignments);
        if (widened.isPresent() && widened.equals(widen(outerTable, assignments))) {
            return widened;
        }
        return Optional.empty();
    }

    private Optional<TableHandle> widen(TableHandle table, Map<Symbol, ColumnHandle> assignments)
    {
        List<Symbol> symbols = ImmutableList.copyOf(assignments.keySet());
        List<ConnectorExpression> projections = symbols.stream()
                .map(symbol -> new Variable(symbol.name(), symbol.type()))
                .collect(toImmutableList());
        Optional<ProjectionApplicationResult<TableHandle>> result = metadata.applyProjection(
                session,
                table,
                projections,
                symbols.stream().collect(toImmutableMap(Symbol::name, assignments::get)));
        if (result.isEmpty()) {
            return Optional.of(table);
        }
        // The handle must return the columns as they are
        Map<String, ColumnHandle> columns = result.get().getAssignments().stream()
                .collect(toImmutableMap(Assignment::getVariable, Assignment::getColumn));
        List<ConnectorExpression> results = result.get().getProjections();
        if (results.size() != symbols.size()) {
            return Optional.empty();
        }
        for (int i = 0; i < symbols.size(); i++) {
            if (!(results.get(i) instanceof Variable variable) || !assignments.get(symbols.get(i)).equals(columns.get(variable.getName()))) {
                return Optional.empty();
            }
        }
        return Optional.of(result.get().getHandle());
    }

    /**
     * @param columns the symbol of the outer query for each symbol of the leaf of the subquery
     * @param leaf the leaf of the outer query, which may read more columns than before
     */
    record LeafMatch(Map<Symbol, Symbol> columns, PlanNode leaf)
    {
        LeafMatch
        {
            columns = ImmutableMap.copyOf(columns);
            requireNonNull(leaf, "leaf is null");
        }
    }
}
