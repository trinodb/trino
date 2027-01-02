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
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Streams;
import io.trino.spi.connector.ColumnHandle;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.ExpressionSymbolInliner.inlineSymbols;
import static io.trino.sql.planner.SymbolsExtractor.extractAll;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;
import static java.util.stream.Collectors.counting;
import static java.util.stream.Collectors.groupingBy;

/**
 * Filters and projections over a table scan, or over inner joins of table scans, expressed in terms of the symbols of the scans.
 *
 * @param scans the scans from left to right
 * @param predicates the filter of each scan
 */
record ScanTree(List<TableScanNode> scans, List<Expression> predicates, Shape shape, Map<Symbol, Expression> outputs)
{
    ScanTree
    {
        scans = ImmutableList.copyOf(scans);
        predicates = ImmutableList.copyOf(predicates);
        checkArgument(scans.size() == predicates.size(), "scans and predicates have different sizes");
        requireNonNull(shape, "shape is null");
        outputs = ImmutableMap.copyOf(outputs);
    }

    /**
     * Matches a plan that can be computed from the scans of another tree.
     */
    public static Optional<ScanTree> match(PlanNode node)
    {
        return match(node, 0);
    }

    private static Optional<ScanTree> match(PlanNode node, int position)
    {
        return switch (node) {
            case TableScanNode scan -> matchScan(scan, position);
            case JoinNode join -> matchJoin(join, position);
            case FilterNode filter -> match(filter.getSource(), position)
                    // Predicates are already pushed down, except those that can fail for the rows that a join removes
                    .filter(source -> source.shape() instanceof Scan)
                    .filter(source -> source.canInline(ImmutableList.of(filter.getPredicate())))
                    .map(source -> source.withFilter(filter.getPredicate()));
            case ProjectNode project -> match(project.getSource(), position)
                    .filter(source -> source.canInline(project.getAssignments().expressions()))
                    .map(source -> source.withProjection(project.getAssignments()));
            default -> Optional.empty();
        };
    }

    private static Optional<ScanTree> matchScan(TableScanNode scan, int position)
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
                new Scan(position),
                scan.getOutputSymbols().stream()
                        .collect(toImmutableMap(identity(), Symbol::toSymbolReference))));
    }

    private static Optional<ScanTree> matchJoin(JoinNode join, int position)
    {
        if (join.getType() != INNER
                || join.isCrossJoin()
                || join.getFilter().isPresent()
                || !join.getDynamicFilters().isEmpty()
                || join.getDistributionType().isPresent()
                || join.isSpillable().isPresent()
                || join.isMaySkipOutputDuplicates()) {
            return Optional.empty();
        }
        Optional<ScanTree> matchedLeft = match(join.getLeft(), position);
        if (matchedLeft.isEmpty()) {
            return Optional.empty();
        }
        ScanTree left = matchedLeft.get();
        Optional<ScanTree> matchedRight = match(join.getRight(), position + left.scans().size());
        if (matchedRight.isEmpty()) {
            return Optional.empty();
        }
        ScanTree right = matchedRight.get();

        Map<Symbol, Expression> inputs = ImmutableMap.<Symbol, Expression>builder()
                .putAll(left.outputs())
                .putAll(right.outputs())
                .buildOrThrow();
        ImmutableSet.Builder<EquiJoinClause> criteria = ImmutableSet.builder();
        for (EquiJoinClause clause : join.getCriteria()) {
            if (!(inputs.get(clause.getLeft()) instanceof Reference leftKey) || !(inputs.get(clause.getRight()) instanceof Reference rightKey)) {
                return Optional.empty();
            }
            criteria.add(new EquiJoinClause(Symbol.from(leftKey), Symbol.from(rightKey)));
        }
        return Optional.of(new ScanTree(
                ImmutableList.<TableScanNode>builder()
                        .addAll(left.scans())
                        .addAll(right.scans())
                        .build(),
                ImmutableList.<Expression>builder()
                        .addAll(left.predicates())
                        .addAll(right.predicates())
                        .build(),
                new Join(left.shape(), right.shape(), criteria.build()),
                join.getOutputSymbols().stream()
                        .collect(toImmutableMap(identity(), inputs::get))));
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
        Map<Symbol, Symbol> symbols = columns().entrySet().stream()
                .collect(toImmutableMap(Entry::getKey, entry -> columns.get(entry.getValue())));
        Map<Symbol, Expression> mapping = symbols.entrySet().stream()
                .collect(toImmutableMap(Entry::getKey, entry -> entry.getValue().toSymbolReference()));
        return new ScanTree(
                scans,
                predicates.stream()
                        .map(predicate -> inlineSymbols(mapping, predicate))
                        .collect(toImmutableList()),
                shape.withSymbols(symbols),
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
        return new ScanTree(scans, ImmutableList.of(predicate), shape, outputs);
    }

    private ScanTree withProjection(Assignments projection)
    {
        return new ScanTree(scans, predicates, shape, projection.assignments().entrySet().stream()
                .collect(toImmutableMap(Entry::getKey, entry -> inlineSymbols(outputs, entry.getValue()))));
    }

    /**
     * The joins of a tree. The scans are identified by their position.
     */
    sealed interface Shape
            permits Scan, Join
    {
        Stream<EquiJoinClause> criteria();

        Shape withSymbols(Map<Symbol, Symbol> symbols);
    }

    record Scan(int position)
            implements Shape
    {
        @Override
        public Stream<EquiJoinClause> criteria()
        {
            return Stream.empty();
        }

        @Override
        public Shape withSymbols(Map<Symbol, Symbol> symbols)
        {
            return this;
        }
    }

    record Join(Shape left, Shape right, Set<EquiJoinClause> clauses)
            implements Shape
    {
        Join
        {
            requireNonNull(left, "left is null");
            requireNonNull(right, "right is null");
            clauses = ImmutableSet.copyOf(clauses);
        }

        @Override
        public Stream<EquiJoinClause> criteria()
        {
            return Streams.concat(clauses.stream(), left.criteria(), right.criteria());
        }

        @Override
        public Shape withSymbols(Map<Symbol, Symbol> symbols)
        {
            return new Join(
                    left.withSymbols(symbols),
                    right.withSymbols(symbols),
                    clauses.stream()
                            .map(clause -> new EquiJoinClause(symbols.get(clause.getLeft()), symbols.get(clause.getRight())))
                            .collect(toImmutableSet()));
        }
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
