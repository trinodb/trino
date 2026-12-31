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

import com.google.common.collect.ImmutableBiMap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.graph.GraphBuilder;
import com.google.common.graph.Graphs;
import com.google.common.graph.MutableGraph;
import io.trino.spi.connector.ColumnHandle;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.optimizations.ScanTree.ScanColumn;
import io.trino.sql.planner.optimizations.ScanTree.Shape;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableBiMap.toImmutableBiMap;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.ir.IrUtils.or;
import static java.util.Objects.requireNonNull;

/**
 * Scan trees that are computed from one common tree.
 *
 * @param trees the trees, expressed in terms of the symbols of the common scans
 * @param columns columns that the common scans read
 * @param filters the filters of each scan
 */
record FusedScanTree(List<ScanTree> trees, ImmutableBiMap<ScanColumn, Symbol> columns, List<Filters> filters)
{
    FusedScanTree
    {
        trees = ImmutableList.copyOf(trees);
        requireNonNull(columns, "columns is null");
        filters = ImmutableList.copyOf(filters);
    }

    /**
     * Returns the common tree when the trees join the same columns, and differ in the filter of at most one scan.
     */
    public static Optional<FusedScanTree> create(List<ScanTree> trees)
    {
        // The scans use different symbols for the same column. The common scan uses the symbol of the first tree that reads it.
        Map<ScanColumn, Symbol> columns = new LinkedHashMap<>();
        for (ScanTree tree : trees) {
            for (Entry<Symbol, ScanColumn> column : tree.columns().entrySet()) {
                Symbol symbol = column.getKey();
                Symbol existing = columns.putIfAbsent(column.getValue(), symbol);
                if (existing != null && !existing.type().equals(symbol.type())) {
                    // Different tables of a connector can have equal column handles
                    return Optional.empty();
                }
            }
        }
        List<ScanTree> mappedTrees = trees.stream()
                .map(tree -> tree.withColumns(columns))
                .collect(toImmutableList());
        if (mappedTrees.stream().map(ScanTree::shape).distinct().count() > 1) {
            return Optional.empty();
        }
        List<Filters> filters = IntStream.range(0, trees.getFirst().scans().size())
                .mapToObj(scan -> Filters.create(mappedTrees.stream()
                        .map(tree -> tree.predicates().get(scan))
                        .collect(toImmutableList())))
                .collect(toImmutableList());
        if (filters.stream().filter(filter -> !filter.areEqual()).count() > 1) {
            // The joins would return combinations of rows that none of the trees returns
            return Optional.empty();
        }
        return Optional.of(new FusedScanTree(mappedTrees, ImmutableBiMap.copyOf(columns), filters));
    }

    public Shape shape()
    {
        return trees.getFirst().shape();
    }

    public ScanColumn column(Symbol symbol)
    {
        return requireNonNull(columns.inverse().get(symbol), "symbol is not a column");
    }

    public ImmutableBiMap<ColumnHandle, Symbol> columns(int scan)
    {
        return columns.entrySet().stream()
                .filter(entry -> entry.getKey().scan() == scan)
                .collect(toImmutableBiMap(entry -> entry.getKey().handle(), Entry::getValue));
    }

    /**
     * Returns the clauses that join one of the given columns of a scan. The column is on the left side of the clause.
     */
    public List<EquiJoinClause> clauses(int scan, Set<ColumnHandle> handles)
    {
        if (handles.isEmpty()) {
            return ImmutableList.of();
        }
        return shape().criteria()
                .flatMap(clause -> Stream.of(clause, clause.flip()))
                .filter(clause -> column(clause.getLeft()).scan() == scan && handles.contains(column(clause.getLeft()).handle()))
                .collect(toImmutableList());
    }

    /**
     * Tests whether the rows on the right side of a clause depend on the different filters, directly or through the tables that
     * are still joined without the scan on the left side. A dynamic filter for the left side then depends on them as well.
     */
    public boolean dependsOnFilteredScan(EquiJoinClause clause)
    {
        MutableGraph<Integer> joinedScans = GraphBuilder.undirected().build();
        shape().criteria().forEach(criterion ->
                joinedScans.putEdge(column(criterion.getLeft()).scan(), column(criterion.getRight()).scan()));
        joinedScans.removeNode(column(clause.getLeft()).scan());
        return Graphs.reachableNodes(joinedScans, column(clause.getRight()).scan()).contains(filteredScan());
    }

    /**
     * Returns the scan with different filters, or the first scan when all the filters are equal.
     */
    public int filteredScan()
    {
        return IntStream.range(0, filters.size())
                .filter(scan -> !filters.get(scan).areEqual())
                .findFirst()
                .orElse(0);
    }

    /**
     * Returns the condition for the rows of each tree, which is TRUE when the tree uses all the rows.
     */
    public List<Expression> conditions()
    {
        return filters.get(filteredScan()).remaining();
    }

    public boolean hasEqualFilters()
    {
        return filters.stream().allMatch(Filters::areEqual);
    }

    /**
     * @param common conjuncts that the filters of all the trees have
     * @param remaining the other conjuncts of each tree
     */
    record Filters(Expression common, List<Expression> remaining)
    {
        Filters
        {
            requireNonNull(common, "common is null");
            remaining = ImmutableList.copyOf(remaining);
        }

        private static Filters create(List<Expression> predicates)
        {
            List<List<Expression>> conjuncts = predicates.stream()
                    .map(predicate -> extractConjuncts(predicate))
                    .collect(toImmutableList());
            Set<Expression> common = new LinkedHashSet<>(conjuncts.getFirst());
            conjuncts.forEach(common::retainAll);
            return new Filters(
                    combineConjuncts(common),
                    conjuncts.stream()
                            .map(filter -> combineConjuncts(filter.stream()
                                    .filter(conjunct -> !common.contains(conjunct))
                                    .collect(toImmutableList())))
                            .collect(toImmutableList()));
        }

        public boolean areEqual()
        {
            return remaining.stream().allMatch(TRUE::equals);
        }

        /**
         * Returns a filter for the rows that any of the trees reads.
         */
        public Expression combined()
        {
            Set<Expression> conditions = ImmutableSet.copyOf(remaining);
            if (conditions.contains(TRUE)) {
                return common;
            }
            return combineConjuncts(common, or(conditions));
        }
    }
}
