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
package io.trino.sql.planner.optimizations;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.spi.connector.ColumnHandle;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.ExpressionSymbolInliner.inlineSymbols;
import static io.trino.sql.planner.SymbolsExtractor.extractAll;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;
import static java.util.stream.Collectors.counting;
import static java.util.stream.Collectors.groupingBy;

/**
 * Filters and projections over table scans, expressed in terms of the symbols of the scans.
 *
 * @param predicates the filter of each scan
 */
record ScanTree(List<TableScanNode> scans, List<Expression> predicates, Map<Symbol, Expression> outputs)
{
    ScanTree
    {
        scans = ImmutableList.copyOf(scans);
        predicates = ImmutableList.copyOf(predicates);
        checkArgument(scans.size() == predicates.size(), "scans and predicates have different sizes");
        outputs = ImmutableMap.copyOf(outputs);
    }

    /**
     * Matches a plan that can be computed from the scans of another tree.
     */
    public static Optional<ScanTree> match(PlanNode node)
    {
        return switch (node) {
            case TableScanNode scan -> matchScan(scan);
            case FilterNode filter -> match(filter.getSource())
                    .filter(source -> source.canInline(ImmutableList.of(filter.getPredicate())))
                    .map(source -> source.withFilter(filter.getPredicate()));
            case ProjectNode project -> match(project.getSource())
                    .filter(source -> source.canInline(project.getAssignments().expressions()))
                    .map(source -> source.withProjection(project.getAssignments()));
            default -> Optional.empty();
        };
    }

    private static Optional<ScanTree> matchScan(TableScanNode scan)
    {
        // The fused scan would lose these properties
        if (scan.isUpdateTarget()
                || !scan.getEnforcedConstraint().isAll()
                || scan.getStatistics().isPresent()
                || scan.getUseConnectorNodePartitioning().isPresent()) {
            return Optional.empty();
        }
        return Optional.of(new ScanTree(
                ImmutableList.of(scan),
                ImmutableList.of(TRUE),
                scan.getOutputSymbols().stream()
                        .collect(toImmutableMap(identity(), Symbol::toSymbolReference))));
    }

    /**
     * Returns the column of each symbol of the scans.
     */
    public Map<Symbol, ScanColumn> columns()
    {
        ImmutableMap.Builder<Symbol, ScanColumn> columns = ImmutableMap.builder();
        for (int i = 0; i < scans.size(); i++) {
            TableScanNode scan = scans.get(i);
            for (Symbol symbol : scan.getOutputSymbols()) {
                columns.put(symbol, new ScanColumn(i, scan.getAssignments().get(symbol)));
            }
        }
        return columns.buildOrThrow();
    }

    /**
     * Expresses this tree in terms of other symbols for the columns.
     */
    public ScanTree withColumns(Map<ScanColumn, Symbol> columns)
    {
        Map<Symbol, Expression> mapping = columns().entrySet().stream()
                .collect(toImmutableMap(Entry::getKey, entry -> columns.get(entry.getValue()).toSymbolReference()));
        return new ScanTree(
                scans,
                predicates.stream()
                        .map(predicate -> inlineSymbols(mapping, predicate))
                        .collect(toImmutableList()),
                outputs.entrySet().stream()
                        .collect(toImmutableMap(Entry::getKey, entry -> inlineSymbols(mapping, entry.getValue()))));
    }

    private boolean canInline(Collection<Expression> expressions)
    {
        // Branches share the result of equal expressions, but every branch needs its own result of a non-deterministic expression.
        // Inlining a computed value that is used more than once would repeat the computation.
        return expressions.stream().allMatch(expression -> isDeterministic(expression))
                && expressions.stream()
                .flatMap(expression -> extractAll(expression).stream())
                .filter(symbol -> !(outputs.get(symbol) instanceof Reference || outputs.get(symbol) instanceof Constant))
                .collect(groupingBy(identity(), counting()))
                .values().stream()
                .allMatch(count -> count == 1);
    }

    private ScanTree withFilter(Expression filter)
    {
        Expression predicate = combineConjuncts(getOnlyElement(predicates), inlineSymbols(outputs, filter));
        return new ScanTree(scans, ImmutableList.of(predicate), outputs);
    }

    private ScanTree withProjection(Assignments projection)
    {
        return new ScanTree(scans, predicates, projection.assignments().entrySet().stream()
                .collect(toImmutableMap(Entry::getKey, entry -> inlineSymbols(outputs, entry.getValue()))));
    }

    /**
     * A column of one of the scans. Scans of the same table have equal column handles, and so can scans of different tables.
     *
     * @param scan position of the scan in the tree
     */
    record ScanColumn(int scan, ColumnHandle handle)
    {
        ScanColumn
        {
            requireNonNull(handle, "handle is null");
        }
    }
}
