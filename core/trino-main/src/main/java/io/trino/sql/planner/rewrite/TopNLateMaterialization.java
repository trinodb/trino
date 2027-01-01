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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.StatsProvider;
import io.trino.metadata.Metadata;
import io.trino.metadata.TableHandle;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorName;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.optimizations.SymbolMapper;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNNode;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.UnaryOperator;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Sets.union;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.OptimizerTuning.LATE_MATERIALIZATION_MAX_COUNT;
import static io.trino.sql.planner.optimizations.SymbolMapper.symbolReallocator;
import static io.trino.sql.planner.plan.AggregationNode.singleAggregation;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.TopNNode.Step.SINGLE;
import static io.trino.sql.planner.rewrite.TableScans.pruneColumns;

/**
 * Finds the rows of a TopN by reading only the columns it filters and sorts by, then reads the other columns of only those rows.
 * The rows are identified by the path of their data file and their position in it. Dynamic filters on both limit
 * the second scan to these rows.
 * <p>
 * Transforms:
 * <pre>{@code
 * - TopN (sort)
 *    - Project (sort <- f(b), a, c)
 *       - Filter (p(a))
 *          - TableScan (a, b, c)
 * }</pre>
 * Into:
 * <pre>{@code
 * - TopN (sort)
 *    - Project (sort <- f(b), a, c)
 *       - Filter (p(a))
 *          - Join INNER REPLICATED ($path = path', $row_position = position')
 *             - TableScan (a, b, c, $path, $row_position)
 *             - Aggregation distinct (path', position')
 *                - TopN (sort')
 *                   - Project (sort' <- f(b'), path', position')
 *                      - Filter (p(a'))
 *                         - TableScan (a' <- a, b' <- b, path' <- $path, position' <- $row_position)
 * }</pre>
 * The build side is distinct because a table can contain the same data file more than once, and each copy of a row
 * must match only once. It may match more rows than the limit then, which the outer TopN removes.
 */
public final class TopNLateMaterialization
{
    private static final ConnectorName ICEBERG_CONNECTOR = new ConnectorName("iceberg");

    // Hidden columns by which a connector identifies a row, and which it uses to skip the other rows
    private static final String PATH_COLUMN = "$path";

    private static final String ROW_POSITION_COLUMN = "$row_position";

    private TopNLateMaterialization() {}

    /**
     * Splits the scan below a TopN in two, as the description of the class shows.
     */
    public static Optional<PlanNode> materializeLate(
            TopNNode topN,
            DataSize minDeferredSizePerRow,
            UnaryOperator<PlanNode> resolver,
            Metadata metadata,
            Session session,
            SymbolAllocator symbolAllocator,
            PlanNodeIdAllocator idAllocator,
            StatsProvider statsProvider)
    {
        if (topN.getCount() == 0 || topN.getCount() > LATE_MATERIALIZATION_MAX_COUNT) {
            return Optional.empty();
        }

        PlanNode source = resolver.apply(topN.getSource());
        Optional<ProjectNode> project = Optional.empty();
        if (source instanceof ProjectNode projectNode) {
            project = Optional.of(projectNode);
            source = resolver.apply(projectNode.getSource());
            // Column pruning leaves a projection that only drops columns above a filter
            if (source instanceof ProjectNode pruningProject && pruningProject.isIdentity()) {
                source = resolver.apply(pruningProject.getSource());
            }
        }
        PlanNode filteredScan = source;
        Optional<Expression> predicate = Optional.empty();
        if (source instanceof FilterNode filterNode) {
            predicate = Optional.of(filterNode.getPredicate());
            source = resolver.apply(filterNode.getSource());
        }
        if (!(source instanceof TableScanNode scan) || scan.isUpdateTarget()) {
            return Optional.empty();
        }

        Map<Symbol, Expression> sortKeys = getSortKeys(topN.getOrderingScheme(), project);
        // Both the predicate and the sort keys must select the same rows for the inner and the outer TopN
        if (!predicate.map(DeterminismEvaluator::isDeterministic).orElse(true) || !sortKeys.values().stream().allMatch(DeterminismEvaluator::isDeterministic)) {
            return Optional.empty();
        }

        Set<Symbol> retainedSymbols = union(
                predicate.map(SymbolsExtractor::extractUnique).orElse(ImmutableSet.of()),
                SymbolsExtractor.extractUnique(sortKeys.values()))
                .immutableCopy();
        Set<Symbol> outputSymbols = project
                .map(node -> SymbolsExtractor.extractUnique(node.getAssignments().expressions()))
                .orElse(ImmutableSet.copyOf(scan.getOutputSymbols()));
        if (retainedSymbols.containsAll(outputSymbols)) {
            return Optional.empty();
        }

        if (!isIceberg(scan.getTable(), metadata, session)) {
            return Optional.empty();
        }
        Map<String, ColumnHandle> columnHandles = metadata.getColumnHandles(session, scan.getTable());
        Optional<ColumnHandle> pathColumn = getHiddenColumn(scan.getTable(), columnHandles, PATH_COLUMN, VARCHAR, metadata, session);
        Optional<ColumnHandle> rowPositionColumn = getHiddenColumn(scan.getTable(), columnHandles, ROW_POSITION_COLUMN, BIGINT, metadata, session);
        if (pathColumn.isEmpty() || rowPositionColumn.isEmpty() || scan.getAssignments().containsValue(rowPositionColumn.get())) {
            return Optional.empty();
        }

        // The scan that finds the rows reads the path anyway
        Set<Symbol> deferredSymbols = outputSymbols.stream()
                .filter(symbol -> !retainedSymbols.contains(symbol) && !scan.getAssignments().get(symbol).equals(pathColumn.get()))
                .collect(toImmutableSet());
        if (deferredSymbols.isEmpty()) {
            return Optional.empty();
        }

        PlanNodeStatsEstimate stats = statsProvider.getStats(filteredScan);
        if (stats.isOutputRowCountUnknown()) {
            // The selectivity of many predicates, such as LIKE, cannot be estimated. The filter may then keep every row.
            stats = statsProvider.getStats(scan);
        }
        if (stats.isOutputRowCountUnknown()) {
            return Optional.empty();
        }
        double deferredSize = stats.getOutputSizeInBytes(deferredSymbols);
        // Each row may need a separate page of every deferred column
        if (deferredSize < (double) minDeferredSizePerRow.toBytes() * topN.getCount() || deferredSize < stats.getOutputSizeInBytes(retainedSymbols)) {
            return Optional.empty();
        }

        Symbol path = scan.getAssignments().entrySet().stream()
                .filter(entry -> entry.getValue().equals(pathColumn.get()))
                .map(Entry::getKey)
                .findFirst()
                .orElseGet(() -> symbolAllocator.newSymbol(PATH_COLUMN, VARCHAR));
        Symbol rowPosition = symbolAllocator.newSymbol(ROW_POSITION_COLUMN, BIGINT);
        TableScanNode scanWithRowIds = addRowIds(scan, path, pathColumn.get(), rowPosition, rowPositionColumn.get());

        // All symbols of the build side are new, because the probe side reads the filter and sort columns again when the query outputs them
        SymbolMapper buildMapper = symbolReallocator(new HashMap<>(), symbolAllocator);
        Symbol buildPath = buildMapper.map(path);
        Symbol buildRowPosition = buildMapper.map(rowPosition);
        PlanNode build = mapScan(pruneColumns(scanWithRowIds, union(retainedSymbols, ImmutableSet.of(path, rowPosition)), metadata, session), buildMapper, idAllocator);
        if (predicate.isPresent()) {
            build = new FilterNode(idAllocator.getNextId(), build, buildMapper.map(predicate.get()));
        }

        Assignments.Builder buildAssignments = Assignments.builder()
                .putIdentity(buildPath)
                .putIdentity(buildRowPosition);
        ImmutableList.Builder<Symbol> buildOrderBy = ImmutableList.builder();
        ImmutableMap.Builder<Symbol, SortOrder> buildOrderings = ImmutableMap.builder();
        sortKeys.forEach((symbol, expression) -> {
            Symbol buildSymbol = symbolAllocator.newSymbol(symbol);
            buildAssignments.put(buildSymbol, buildMapper.map(expression));
            buildOrderBy.add(buildSymbol);
            buildOrderings.put(buildSymbol, topN.getOrderingScheme().ordering(symbol));
        });
        build = new ProjectNode(idAllocator.getNextId(), build, buildAssignments.build());
        build = new TopNNode(
                idAllocator.getNextId(),
                build,
                topN.getCount(),
                new OrderingScheme(buildOrderBy.build(), buildOrderings.buildOrThrow()),
                SINGLE);
        build = singleAggregation(
                idAllocator.getNextId(),
                build,
                ImmutableMap.of(),
                singleGroupingSet(ImmutableList.of(buildPath, buildRowPosition)));

        Set<Symbol> probeSymbols = union(outputSymbols, predicate.map(SymbolsExtractor::extractUnique).orElse(ImmutableSet.of())).immutableCopy();
        TableScanNode probe = pruneColumns(scanWithRowIds, union(probeSymbols, ImmutableSet.of(path, rowPosition)), metadata, session);
        PlanNode join = new JoinNode(
                idAllocator.getNextId(),
                INNER,
                probe,
                build,
                ImmutableList.of(new EquiJoinClause(path, buildPath), new EquiJoinClause(rowPosition, buildRowPosition)),
                probe.getOutputSymbols().stream()
                        .filter(probeSymbols::contains)
                        .collect(toImmutableList()),
                ImmutableList.of(),
                false,
                Optional.empty(),
                Optional.of(REPLICATED),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());

        // A data file can be in the table more than once with different partition values.
        // The join then also returns copies of the selected rows that do not satisfy the predicate.
        PlanNode selectedRows = predicate
                .<PlanNode>map(expression -> new FilterNode(idAllocator.getNextId(), join, expression))
                .orElse(join);
        PlanNode topNSource = project
                .map(node -> node.replaceChildren(ImmutableList.of(selectedRows)))
                .orElse(selectedRows);
        return Optional.of(topN.replaceChildren(ImmutableList.of(topNSource)));
    }

    /**
     * The expression of each sort symbol over the outputs of the table scan, in sort order
     */
    private static Map<Symbol, Expression> getSortKeys(OrderingScheme orderingScheme, Optional<ProjectNode> project)
    {
        return orderingScheme.orderBy().stream()
                .distinct()
                .collect(toImmutableMap(
                        Function.identity(),
                        symbol -> project
                                .map(node -> node.getAssignments().get(symbol))
                                .orElseGet(symbol::toSymbolReference)));
    }

    /**
     * Only Iceberg provides the row position column. Other connectors are not asked for it, because they may
     * not support listing the columns of a table handle after projections or queries were pushed into it.
     */
    private static boolean isIceberg(TableHandle table, Metadata metadata, Session session)
    {
        return metadata.listActiveCatalogs(session).stream()
                .anyMatch(catalog -> catalog.catalogHandle().equals(table.catalogHandle()) && catalog.connectorName().equals(ICEBERG_CONNECTOR));
    }

    private static Optional<ColumnHandle> getHiddenColumn(TableHandle table, Map<String, ColumnHandle> columnHandles, String name, Type type, Metadata metadata, Session session)
    {
        ColumnHandle columnHandle = columnHandles.get(name);
        if (columnHandle == null) {
            return Optional.empty();
        }
        // A regular column of the table can have the same name
        ColumnMetadata columnMetadata = metadata.getColumnMetadata(session, table, columnHandle);
        if (!columnMetadata.isHidden() || !columnMetadata.getType().equals(type)) {
            return Optional.empty();
        }
        return Optional.of(columnHandle);
    }

    private static TableScanNode addRowIds(TableScanNode scan, Symbol path, ColumnHandle pathColumn, Symbol rowPosition, ColumnHandle rowPositionColumn)
    {
        Map<Symbol, ColumnHandle> assignments = new LinkedHashMap<>(scan.getAssignments());
        assignments.put(path, pathColumn);
        assignments.put(rowPosition, rowPositionColumn);
        return new TableScanNode(
                scan.getId(),
                scan.getTable(),
                ImmutableList.copyOf(union(ImmutableSet.copyOf(scan.getOutputSymbols()), ImmutableSet.of(path, rowPosition))),
                assignments,
                scan.getEnforcedConstraint(),
                scan.getStatistics(),
                scan.isUpdateTarget(),
                scan.getUseConnectorNodePartitioning());
    }

    private static TableScanNode mapScan(TableScanNode scan, SymbolMapper mapper, PlanNodeIdAllocator idAllocator)
    {
        return new TableScanNode(
                idAllocator.getNextId(),
                scan.getTable(),
                mapper.map(scan.getOutputSymbols()),
                scan.getAssignments().entrySet().stream()
                        .collect(toImmutableMap(entry -> mapper.map(entry.getKey()), Entry::getValue)),
                scan.getEnforcedConstraint(),
                scan.getStatistics().map(statistics -> new PlanNodeStatsEstimate(
                        statistics.getOutputRowCount(),
                        statistics.getSymbolStatistics().entrySet().stream()
                                .collect(toImmutableMap(entry -> mapper.map(entry.getKey()), Entry::getValue)))),
                scan.isUpdateTarget(),
                scan.getUseConnectorNodePartitioning());
    }
}
